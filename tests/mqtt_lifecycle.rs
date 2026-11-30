//! A tiny deterministic MQTT peer, not a production broker. No host or power side effects.
use anyhow::{Context, Result, bail};
use cloverlink::{config::Config, ipc::Status, mqtt};
use std::{sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{RwLock, mpsc, watch},
};

async fn read_packet(stream: &mut TcpStream) -> Result<(u8, Vec<u8>)> {
    let header = stream.read_u8().await?;
    let mut size = 0usize;
    let mut multiplier = 1;
    for _ in 0..4 {
        let digit = stream.read_u8().await?;
        size += (digit as usize & 127) * multiplier;
        if digit < 128 {
            if size > 65536 {
                bail!("oversize packet");
            }
            let mut data = vec![0; size];
            stream.read_exact(&mut data).await?;
            return Ok((header, data));
        }
        multiplier *= 128;
    }
    bail!("invalid MQTT remaining length")
}
async fn write_packet(stream: &mut TcpStream, header: u8, data: &[u8]) -> Result<()> {
    let mut wire = vec![header];
    let mut size = data.len();
    loop {
        let digit = (size % 128) as u8;
        size /= 128;
        wire.push(digit | if size > 0 { 128 } else { 0 });
        if size == 0 {
            break;
        }
    }
    wire.extend_from_slice(data);
    stream.write_all(&wire).await?;
    Ok(())
}
#[derive(Debug)]
enum Seen {
    Connected,
    Online,
    Offline,
    Disconnected,
    Dropped,
}
async fn peer(
    mut stream: TcpStream,
    seen: mpsc::UnboundedSender<Seen>,
    ack_offline: bool,
) -> Result<()> {
    let (header, connect) = read_packet(&mut stream).await?;
    assert_eq!(header, 0x10);
    assert!(
        connect.windows(7).any(|w| w == b"offline"),
        "missing LWT offline"
    );
    write_packet(&mut stream, 0x20, &[0, 0]).await?;
    let _ = seen.send(Seen::Connected);
    loop {
        let (header, data) = match read_packet(&mut stream).await {
            Ok(p) => p,
            Err(_) => {
                let _ = seen.send(Seen::Dropped);
                return Ok(());
            }
        };
        match header >> 4 {
            3 => {
                let len = u16::from_be_bytes([data[0], data[1]]) as usize;
                let topic = std::str::from_utf8(&data[2..len + 2])?;
                let qos = (header >> 1) & 3;
                let payload = &data[len + 2 + if qos > 0 { 2 } else { 0 }..];
                let offline = topic.ends_with("/availability") && payload == b"offline";
                if qos == 1 && (!offline || ack_offline) {
                    write_packet(&mut stream, 0x40, &data[len + 2..len + 4]).await?;
                }
                if topic.ends_with("/availability") {
                    assert!(header & 1 != 0, "availability must be retained");
                    assert_eq!(qos, 1, "availability must be QoS 1");
                    if payload == b"online" {
                        let _ = seen.send(Seen::Online);
                    }
                    if offline {
                        let _ = seen.send(Seen::Offline);
                    }
                }
            }
            8 => {
                // Accept every requested subscription with QoS1.
                let mut pos = 2;
                let mut reply = data[..2].to_vec();
                while pos < data.len() {
                    let size = u16::from_be_bytes([data[pos], data[pos + 1]]) as usize;
                    pos += 3 + size;
                    reply.push(1);
                }
                write_packet(&mut stream, 0x90, &reply).await?;
            }
            12 => write_packet(&mut stream, 0xD0, &[]).await?,
            14 => {
                let _ = seen.send(Seen::Disconnected);
                return Ok(());
            }
            other => bail!("unexpected client MQTT packet {other}"),
        }
    }
}
async fn until(rx: &mut mpsc::UnboundedReceiver<Seen>, expected: fn(&Seen) -> bool) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(20), async {
        while let Some(event) = rx.recv().await {
            if expected(&event) {
                return Ok(());
            }
        }
        bail!("peer ended before expected event")
    })
    .await
    .context("MQTT lifecycle timed out")?
}
fn configuration(temp: &tempfile::TempDir, port: u16) -> Config {
    let mut config = Config::default();
    config.mqtt.port = port;
    config.mqtt.host = "127.0.0.1".into();
    config.device.data_dir = temp.path().join("private");
    cloverlink::identity::ensure_dir(&config.device.data_dir).unwrap();
    config
}
#[tokio::test]
async fn graceful_stop_awaits_offline_ack_before_disconnect() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let temp = tempfile::tempdir()?;
    let config = configuration(&temp, listener.local_addr()?.port());
    let (tx, mut rx) = mpsc::unbounded_channel();
    let broker = tokio::spawn(async move { peer(listener.accept().await?.0, tx, true).await });
    let (stop, stopped) = watch::channel(false);
    let status = Arc::new(RwLock::new(Status::default()));
    let agent = tokio::spawn(mqtt::run(
        config,
        "test_lifecycle".into(),
        status.clone(),
        stopped,
    ));
    until(&mut rx, |s| matches!(s, Seen::Online)).await?;
    tokio::time::timeout(Duration::from_secs(2), async {
        while !status.read().await.mqtt_connected {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    stop.send(true)?;
    until(&mut rx, |s| matches!(s, Seen::Offline)).await?;
    until(&mut rx, |s| matches!(s, Seen::Disconnected)).await?;
    tokio::time::timeout(Duration::from_secs(10), agent).await???;
    broker.await??;
    Ok(())
}
#[tokio::test]
async fn missing_offline_ack_drops_transport_without_disconnect() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let temp = tempfile::tempdir()?;
    let config = configuration(&temp, listener.local_addr()?.port());
    let (tx, mut rx) = mpsc::unbounded_channel();
    let broker = tokio::spawn(async move { peer(listener.accept().await?.0, tx, false).await });
    let (stop, stopped) = watch::channel(false);
    let agent = tokio::spawn(mqtt::run(
        config,
        "test_ack_timeout".into(),
        Arc::new(RwLock::new(Status::default())),
        stopped,
    ));
    until(&mut rx, |s| matches!(s, Seen::Online)).await?;
    stop.send(true)?;
    until(&mut rx, |s| matches!(s, Seen::Offline)).await?;
    let ending = tokio::time::timeout(Duration::from_secs(20), rx.recv())
        .await?
        .context("missing ending")?;
    assert!(
        matches!(ending, Seen::Dropped),
        "must not send DISCONNECT after unconfirmed offline, got {ending:?}"
    );
    tokio::time::timeout(Duration::from_secs(10), agent).await???;
    broker.await??;
    Ok(())
}
#[tokio::test]
async fn connection_loss_reconnects_and_republishes_ready() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let temp = tempfile::tempdir()?;
    let config = configuration(&temp, listener.local_addr()?.port());
    let (tx, mut rx) = mpsc::unbounded_channel();
    let first_tx = tx.clone();
    let (stop, stopped) = watch::channel(false);
    let agent = tokio::spawn(mqtt::run(
        config,
        "test_reconnect".into(),
        Arc::new(RwLock::new(Status::default())),
        stopped,
    ));
    let stream = listener.accept().await?.0;
    let first = tokio::spawn(peer(stream, first_tx, true));
    until(&mut rx, |s| matches!(s, Seen::Online)).await?;
    first.abort();
    let _ = first.await;
    let second = tokio::spawn(async move { peer(listener.accept().await?.0, tx, true).await });
    until(&mut rx, |s| matches!(s, Seen::Connected)).await?;
    until(&mut rx, |s| matches!(s, Seen::Online)).await?;
    stop.send(true)?;
    until(&mut rx, |s| matches!(s, Seen::Disconnected)).await?;
    tokio::time::timeout(Duration::from_secs(10), agent).await???;
    second.await??;
    Ok(())
}
#[tokio::test]
async fn authentication_probe_has_no_lwt_discovery_or_commands() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let temp = tempfile::tempdir()?;
    let config = configuration(&temp, listener.local_addr()?.port());
    let broker = tokio::spawn(async move {
        let mut stream = listener.accept().await?.0;
        let (header, connect) = read_packet(&mut stream).await?;
        assert_eq!(header, 0x10);
        assert_eq!(connect[7] & 4, 0, "probe must not set a will");
        assert!(!connect.windows(7).any(|w| w == b"offline"));
        write_packet(&mut stream, 0x20, &[0, 0]).await?;
        if let Ok(Ok((header, _))) =
            tokio::time::timeout(Duration::from_secs(3), read_packet(&mut stream)).await
        {
            assert_eq!(
                header, 0xE0,
                "probe must not publish/subscribe/control anything"
            );
        }
        Ok::<(), anyhow::Error>(())
    });
    mqtt::test_connection(&config).await?;
    broker.await??;
    Ok(())
}
#[tokio::test]
async fn authentication_rejection_is_a_failure() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let temp = tempfile::tempdir()?;
    let config = configuration(&temp, listener.local_addr()?.port());
    let broker = tokio::spawn(async move {
        let mut stream = listener.accept().await?.0;
        read_packet(&mut stream).await?;
        write_packet(&mut stream, 0x20, &[0, 5]).await?;
        Ok::<(), anyhow::Error>(())
    });
    assert!(
        tokio::time::timeout(Duration::from_secs(15), mqtt::test_connection(&config))
            .await?
            .is_err()
    );
    broker.await??;
    Ok(())
}
