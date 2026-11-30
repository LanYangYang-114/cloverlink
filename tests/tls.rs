//! Local TLS integration for `mqtt::test_connection`.
//!
//! A minimal in-process MQTT peer accepts CONNECT, sends CONNACK, and waits for
//! DISCONNECT over a real TLS stream. Certificates are generated per test with
//! rcgen; no external broker, Home Assistant, power API, or fixed port is used.

use anyhow::{Context, Result, bail};
use cloverlink::{config::Config, mqtt};
use rcgen::{
    BasicConstraints, Certificate, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa,
    Issuer, KeyPair, KeyUsagePurpose,
};
use rustls::{
    ServerConfig,
    pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer},
};
use std::{
    fs, io,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpListener,
    task::JoinHandle,
};
use tokio_rustls::TlsAcceptor;

const TEST_TIMEOUT: Duration = Duration::from_secs(10);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_MQTT_PACKET: usize = 64 * 1024;

fn install_crypto_provider() {
    // Exactly one provider feature is enabled in the project (ring). Installing
    // it explicitly keeps the test independent of provider auto-selection and
    // makes any future second provider a hard, visible failure instead of an
    // ambiguous default.
    let _ = rustls::crypto::ring::default_provider().install_default();
}

struct TestCa {
    certificate: Certificate,
    issuer: Issuer<'static, KeyPair>,
}

impl TestCa {
    fn new(common_name: &str) -> Result<Self> {
        let mut params = CertificateParams::new(Vec::<String>::new())?;
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params
            .distinguished_name
            .push(DnType::CommonName, common_name);
        params.key_usages.push(KeyUsagePurpose::DigitalSignature);
        params.key_usages.push(KeyUsagePurpose::KeyCertSign);
        params.key_usages.push(KeyUsagePurpose::CrlSign);

        let key = KeyPair::generate()?;
        let certificate = params.self_signed(&key)?;
        Ok(Self {
            certificate,
            issuer: Issuer::new(params, key),
        })
    }

    fn issue_server(&self, server_name: &str) -> Result<(Certificate, KeyPair)> {
        let mut params = CertificateParams::new(vec![server_name.to_string()])?;
        params
            .distinguished_name
            .push(DnType::CommonName, server_name);
        params.use_authority_key_identifier_extension = true;
        params.key_usages.push(KeyUsagePurpose::DigitalSignature);
        params
            .extended_key_usages
            .push(ExtendedKeyUsagePurpose::ServerAuth);

        let key = KeyPair::generate()?;
        let certificate = params.signed_by(&key, &self.issuer)?;
        Ok((certificate, key))
    }

    fn write_pem(&self, directory: &Path) -> Result<PathBuf> {
        let path = directory.join("ca.pem");
        fs::write(&path, self.certificate.pem())?;
        Ok(path)
    }
}

fn server_config(certificate: &Certificate, key: KeyPair) -> Result<Arc<ServerConfig>> {
    let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der()));
    let config = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(vec![certificate.der().clone()], key)?;
    Ok(Arc::new(config))
}

struct TestServer {
    port: u16,
    tasks: Vec<JoinHandle<()>>,
}

impl Drop for TestServer {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

/// Bind an ephemeral port on IPv4 and, when available, the same port on IPv6.
///
/// `localhost` can resolve to either family. Binding both avoids a test result
/// that depends on resolver ordering; only the addressed listener accepts.
async fn start_server(config: Arc<ServerConfig>) -> Result<TestServer> {
    let ipv4 = TcpListener::bind(("127.0.0.1", 0)).await?;
    let port = ipv4.local_addr()?.port();
    let ipv6 = TcpListener::bind(("::1", port)).await.ok();

    let mut tasks = Vec::new();
    for listener in std::iter::once(ipv4).chain(ipv6) {
        let acceptor = TlsAcceptor::from(config.clone());
        tasks.push(tokio::spawn(async move {
            let Ok((tcp, _)) = listener.accept().await else {
                return;
            };
            let accepted = tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(tcp)).await;
            let Ok(Ok(mut stream)) = accepted else {
                // Certificate rejection tests end here by design.
                return;
            };
            let _ = serve_mqtt(&mut stream).await;
        }));
    }

    Ok(TestServer { port, tasks })
}

async fn serve_mqtt<S>(stream: &mut S) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (header, _connect) = tokio::time::timeout(HANDSHAKE_TIMEOUT, read_packet(stream))
        .await
        .context("MQTT CONNECT timeout")??;
    if header != 0x10 {
        bail!("expected MQTT CONNECT, got packet type {header:#04x}");
    }

    // CONNACK: session present = 0, return code = 0 (accepted).
    stream.write_all(&[0x20, 0x02, 0x00, 0x00]).await?;
    stream.flush().await?;

    loop {
        match tokio::time::timeout(HANDSHAKE_TIMEOUT, read_packet(stream)).await {
            Ok(Ok((0xE0, _))) => break, // DISCONNECT
            Ok(Ok((0xC0, _))) => {
                stream.write_all(&[0xD0, 0x00]).await?; // PINGRESP
                stream.flush().await?;
            }
            Ok(Ok(_)) => {}
            Ok(Err(_)) | Err(_) => break,
        }
    }
    Ok(())
}

async fn read_packet<S>(stream: &mut S) -> io::Result<(u8, Vec<u8>)>
where
    S: AsyncRead + Unpin,
{
    let header = stream.read_u8().await?;
    let mut size = 0usize;
    let mut multiplier = 1usize;
    for _ in 0..4 {
        let digit = stream.read_u8().await?;
        size += usize::from(digit & 0x7f) * multiplier;
        if digit & 0x80 == 0 {
            if size > MAX_MQTT_PACKET {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "oversized MQTT packet",
                ));
            }
            let mut body = vec![0u8; size];
            stream.read_exact(&mut body).await?;
            return Ok((header, body));
        }
        multiplier *= 128;
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        "invalid MQTT remaining length",
    ))
}

fn tls_config(port: u16, ca_file: &Path) -> Config {
    let mut config = Config::default();
    config.mqtt.host = "localhost".into();
    config.mqtt.port = port;
    config.mqtt.tls = true;
    config.mqtt.ca_file = Some(ca_file.to_path_buf());
    config.mqtt.keep_alive_secs = 5;
    config
}

async fn connect(config: &Config) -> Result<Result<(), anyhow::Error>> {
    tokio::time::timeout(TEST_TIMEOUT, mqtt::test_connection(config))
        .await
        .context("mqtt::test_connection exceeded its bound")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trusted_localhost_ca_completes_tls_mqtt_handshake() -> Result<()> {
    install_crypto_provider();

    let ca = TestCa::new("CloverLink trusted test CA")?;
    let (certificate, key) = ca.issue_server("localhost")?;
    let server = start_server(server_config(&certificate, key)?).await?;
    let directory = tempfile::tempdir()?;
    let ca_file = ca.write_pem(directory.path())?;

    connect(&tls_config(server.port, &ca_file))
        .await?
        .context("a server certificate issued by the configured CA must be accepted")?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn untrusted_certificate_is_rejected() -> Result<()> {
    install_crypto_provider();

    let trusted_ca = TestCa::new("CloverLink configured test CA")?;
    let untrusted_ca = TestCa::new("CloverLink untrusted test CA")?;
    let (certificate, key) = untrusted_ca.issue_server("localhost")?;
    let server = start_server(server_config(&certificate, key)?).await?;
    let directory = tempfile::tempdir()?;
    // Trust only a different CA; the presented chain must not validate.
    let ca_file = trusted_ca.write_pem(directory.path())?;

    let error = connect(&tls_config(server.port, &ca_file))
        .await?
        .expect_err("certificate signed by an unconfigured CA must be rejected");
    assert!(
        format!("{error:#}").contains("tls"),
        "expected a TLS verification failure, got: {error:#}"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hostname_mismatch_is_rejected() -> Result<()> {
    install_crypto_provider();

    let ca = TestCa::new("CloverLink hostname test CA")?;
    // Same trusted CA, but the certificate is not valid for `localhost`.
    let (certificate, key) = ca.issue_server("wrong.example")?;
    let server = start_server(server_config(&certificate, key)?).await?;
    let directory = tempfile::tempdir()?;
    let ca_file = ca.write_pem(directory.path())?;

    let error = connect(&tls_config(server.port, &ca_file))
        .await?
        .expect_err("a certificate for the wrong host must be rejected");
    assert!(
        format!("{error:#}").contains("tls"),
        "expected a TLS hostname verification failure, got: {error:#}"
    );
    Ok(())
}
