//! Local-only, bounded IPC. Unix sockets verify the peer UID; Windows pipes use an explicit ACL.
use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader},
    sync::{RwLock, Semaphore, watch},
};

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Status {
    pub running: bool,
    pub mqtt_connected: bool,
    #[serde(default)]
    pub ip_address: Option<String>,
    pub notification_available: bool,
    pub uptime_secs: u64,
    pub last_error: Option<String>,
    pub device_id: String,
    #[cfg(target_os = "linux")]
    #[serde(default)]
    pub shutdown_authorization: Option<crate::platform::ShutdownAuthorization>,
}
#[derive(Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Request {
    Stats,
    Stop,
    Ping,
    Notify {
        title: String,
        message: String,
    },
    NotifyShutdown {
        reason: crate::localization::ShutdownReason,
    },
    NotifyRestart {
        reason: crate::localization::ShutdownReason,
    },
}
#[derive(Serialize, Deserialize)]
struct Reply {
    ok: bool,
    status: Option<Status>,
    error: Option<String>,
}

async fn read_line<S: AsyncRead + Unpin>(stream: &mut BufReader<S>) -> Result<Vec<u8>> {
    use tokio::io::AsyncReadExt;
    let mut data = Vec::new();
    stream.take(16385).read_until(b'\n', &mut data).await?;
    if data.len() > 16384 || data.last() != Some(&b'\n') {
        bail!("invalid IPC frame");
    }
    Ok(data)
}
async fn exchange<S: AsyncRead + AsyncWrite + Unpin>(stream: S, req: &Request) -> Result<Reply> {
    let mut stream = BufReader::new(stream);
    let mut data = serde_json::to_vec(req)?;
    data.push(b'\n');
    stream.write_all(&data).await?;
    stream.flush().await?;
    let data = read_line(&mut stream).await?;
    Ok(serde_json::from_slice(&data)?)
}
#[cfg(unix)]
fn socket_path(dir: &Path, companion: bool) -> PathBuf {
    dir.join(if companion {
        "notifier.sock"
    } else {
        "agent.sock"
    })
}

/// Panic/cancellation-safe cleanup for the exact Unix socket we bound. Never
/// unlink an unknown file or a replacement socket. Concurrent mutation by someone
/// with write access to the installation directory is outside the trust
/// boundary (metadata+unlink are not an atomic compare-and-delete operation).
#[cfg(unix)]
struct SocketGuard {
    path: PathBuf,
    device: u64,
    inode: u64,
}
#[cfg(unix)]
impl SocketGuard {
    fn new(path: PathBuf) -> Result<Self> {
        use std::os::unix::fs::{FileTypeExt, MetadataExt};
        let metadata = std::fs::symlink_metadata(&path)?;
        if !metadata.file_type().is_socket() {
            bail!("bound IPC path is not a socket");
        }
        Ok(Self {
            path,
            device: metadata.dev(),
            inode: metadata.ino(),
        })
    }
    fn cleanup(&self) -> Result<()> {
        use std::os::unix::fs::{FileTypeExt, MetadataExt};
        let metadata = match std::fs::symlink_metadata(&self.path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        if !metadata.file_type().is_socket()
            || metadata.dev() != self.device
            || metadata.ino() != self.inode
        {
            bail!("IPC socket path changed; refusing to unlink replacement");
        }
        std::fs::remove_file(&self.path)?;
        Ok(())
    }
}
#[cfg(unix)]
impl Drop for SocketGuard {
    fn drop(&mut self) {
        let _ = self.cleanup();
    }
}
#[cfg(unix)]
fn verify_unix_peer(stream: &tokio::net::UnixStream) -> Result<()> {
    // SAFETY: geteuid takes no arguments and has no preconditions.
    if stream.peer_cred()?.uid() != unsafe { libc::geteuid() } {
        bail!("local IPC peer is owned by another user");
    }
    Ok(())
}

#[cfg(windows)]
fn pipe_name(dir: &Path, companion: bool) -> String {
    use std::hash::{DefaultHasher, Hash, Hasher};
    let mut hash = DefaultHasher::new();
    dir.hash(&mut hash);
    format!(
        r"\\.\pipe\cloverlink-{:x}-{}",
        hash.finish(),
        if companion { "notifier" } else { "agent" }
    )
}
async fn request(dir: &Path, companion: bool, request: &Request) -> Result<Reply> {
    // IPC clients are read-only with respect to the installation directory. Only the
    // agent can initialize it; an offline `stats` must not create state.
    crate::identity::verify_dir(dir)?;
    tokio::time::timeout(Duration::from_secs(5), async {
        #[cfg(unix)]
        let stream = {
            let stream = tokio::net::UnixStream::connect(socket_path(dir, companion)).await?;
            verify_unix_peer(&stream)?;
            stream
        };
        #[cfg(windows)]
        let stream = {
            use windows_sys::Win32::Foundation::ERROR_PIPE_BUSY;
            let name = pipe_name(&dir.canonicalize()?, companion);
            loop {
                match tokio::net::windows::named_pipe::ClientOptions::new().open(&name) {
                    Ok(stream) => break stream,
                    // Another local request may be between accept and creating
                    // the next pipe instance. The enclosing timeout bounds retries.
                    Err(error) if error.raw_os_error() == Some(ERROR_PIPE_BUSY as i32) => {
                        tokio::time::sleep(Duration::from_millis(20)).await
                    }
                    Err(error) => return Err(error.into()),
                }
            }
        };
        #[cfg(windows)]
        crate::windows_security::verify_pipe_server(&stream)?;
        exchange(stream, request).await
    })
    .await?
}
pub async fn stats(dir: &Path) -> Result<Status> {
    let reply = request(dir, false, &Request::Stats).await?;
    reply
        .status
        .ok_or_else(|| anyhow::anyhow!("invalid status response"))
}
pub async fn stop(dir: &Path) -> Result<()> {
    let reply = request(dir, false, &Request::Stop).await?;
    if !reply.ok {
        bail!("stop rejected");
    }
    Ok(())
}
pub async fn notification_available(dir: &Path) -> bool {
    notification_readiness(dir).await.is_ok()
}
/// Read-only readiness probe with actionable errors; never sends user content.
pub async fn notification_readiness(dir: &Path) -> Result<()> {
    let reply = request(dir, true, &Request::Ping)
        .await
        .map_err(|error| anyhow::anyhow!("Notification IPC unavailable (check that CloverLink is running with notifications enabled for this desktop user): {error}"))?;
    if !reply.ok {
        bail!(
            "{}",
            reply
                .error
                .unwrap_or_else(|| "desktop notification prerequisites unavailable".into())
        );
    }
    Ok(())
}
pub async fn deliver_notification(dir: &Path, title: &str, message: &str) -> Result<()> {
    let reply = request(
        dir,
        true,
        &Request::Notify {
            title: title.into(),
            message: message.into(),
        },
    )
    .await?;
    if !reply.ok {
        bail!(
            "{}",
            reply
                .error
                .unwrap_or_else(|| "notification unavailable".into())
        );
    }
    Ok(())
}

/// Ask the notification endpoint to localize and render a reviewed notice.
pub async fn deliver_power_notification(
    dir: &Path,
    operation: crate::platform::PowerOperation,
    reason: crate::localization::ShutdownReason,
) -> Result<()> {
    let notice = match operation {
        crate::platform::PowerOperation::Shutdown => Request::NotifyShutdown { reason },
        crate::platform::PowerOperation::Restart => Request::NotifyRestart { reason },
    };
    let reply = request(dir, true, &notice).await?;
    if !reply.ok {
        bail!(
            "{}",
            reply
                .error
                .unwrap_or_else(|| "power notification unavailable".into())
        );
    }
    Ok(())
}
async fn handle<S: AsyncRead + AsyncWrite + Unpin>(
    stream: S,
    companion: bool,
    status: Arc<RwLock<Status>>,
    stop: watch::Sender<bool>,
) -> Result<()> {
    let mut stream = BufReader::new(stream);
    let frame = read_line(&mut stream).await?;
    let req: Request = serde_json::from_slice(&frame)?;
    let mut reply = Reply {
        ok: true,
        status: None,
        error: None,
    };
    let stop_requested = matches!(req, Request::Stop) && !companion;
    let restart_notice = matches!(req, Request::NotifyRestart { .. });
    match req {
        Request::Stats if !companion => {
            // Release the lock before the optional Linux system-bus query.
            let snapshot = status.read().await.clone();
            #[cfg(target_os = "linux")]
            let snapshot = {
                let mut snapshot = snapshot;
                if let Some(auth) = &mut snapshot.shutdown_authorization {
                    auth.inspect().await;
                }
                snapshot
            };
            reply.status = Some(snapshot);
        }
        Request::Stop if !companion => {}
        Request::Ping if companion => {
            if let Err(error) = crate::platform::notification_readiness().await {
                reply.ok = false;
                reply.error = Some(error.to_string());
            }
        }
        Request::Notify { title, message } if companion => {
            if title.is_empty() || title.len() > 256 || message.len() > 8192 {
                reply.ok = false;
                reply.error = Some("invalid notification size".into());
            } else if let Err(error) = crate::platform::notify_message(&title, &message).await {
                reply.ok = false;
                // Do not print the native error chain: a notification daemon or
                // library can include submitted title/body in its error text.
                tracing::warn!(
                    code = crate::platform::notification_error_code(&error),
                    "Desktop notification submission failed; user content omitted"
                );
                reply.error = Some(crate::platform::notification_error_description(&error));
                let mut state = status.write().await;
                state.notification_available = false;
                state.last_error = reply.error.clone();
            } else {
                tracing::debug!(
                    "Desktop API accepted notification submission; visibility and sound unconfirmed"
                );
            }
        }
        Request::NotifyShutdown { reason } | Request::NotifyRestart { reason } if companion => {
            let language = crate::localization::system_language();
            let message = if restart_notice {
                reason.restart_message(language)
            } else {
                reason.message(language)
            };
            if let Err(error) = crate::platform::notify_warning("CloverLink", message).await {
                reply.ok = false;
                tracing::warn!(
                    code = crate::platform::notification_error_code(&error),
                    "Power notification submission failed; user content omitted"
                );
                reply.error = Some(crate::platform::notification_error_description(&error));
            }
        }
        _ => {
            reply.ok = false;
            reply.error = Some("operation unavailable on this endpoint".into());
        }
    }
    let mut frame = serde_json::to_vec(&reply)?;
    frame.push(b'\n');
    let result = async {
        stream.write_all(&frame).await?;
        stream.flush().await
    }
    .await;
    if stop_requested {
        let _ = stop.send(true);
    }
    Ok(result?)
}
/// Combined desktop lifecycle. Both endpoints retain their original protocol
/// roles and security boundary; one stop signal tears down both listeners.
pub async fn serve_desktop(
    dir: PathBuf,
    status: Arc<RwLock<Status>>,
    stop: watch::Sender<bool>,
) -> Result<()> {
    // Do not cancel the sibling on the first error: signal it, then join so it
    // can release its listener/remove its Unix socket and MQTT can stop too.
    let agent_dir = dir.clone();
    let agent_status = status.clone();
    let agent_stop = stop.clone();
    let agent_signal = stop.clone();
    let companion_signal = stop.clone();
    let agent = async move {
        let result = serve(agent_dir, false, agent_status, agent_stop).await;
        if result.is_err() {
            agent_signal.send_replace(true);
        }
        result
    };
    let companion = async move {
        let result = serve(dir, true, status, stop).await;
        if result.is_err() {
            companion_signal.send_replace(true);
        }
        result
    };
    let (agent, companion) = tokio::join!(agent, companion);
    agent?;
    companion?;
    Ok(())
}
pub async fn serve(
    dir: PathBuf,
    companion: bool,
    status: Arc<RwLock<Status>>,
    stop: watch::Sender<bool>,
) -> Result<()> {
    crate::identity::ensure_dir(&dir)?;
    let mut stopped = stop.subscribe();
    let capacity = Arc::new(Semaphore::new(16));
    #[cfg(unix)]
    {
        let path = socket_path(&dir, companion);
        if path.exists() {
            // Caller owns the corresponding instance lock; only stale sockets are removed.
            use std::os::unix::fs::FileTypeExt;
            if !std::fs::symlink_metadata(&path)?.file_type().is_socket() {
                bail!("refusing to remove non-socket IPC path");
            }
            std::fs::remove_file(&path)?;
        }
        let listener = tokio::net::UnixListener::bind(&path)?;
        let socket_guard = SocketGuard::new(path)?;
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&socket_guard.path, std::fs::Permissions::from_mode(0o600))?;
        while !*stopped.borrow() {
            tokio::select! {
                _=stopped.changed()=>break,
                accepted=listener.accept()=> {
                    let (stream, _) = accepted?;
                    if verify_unix_peer(&stream).is_err() {
                        continue;
                    }
                    let status=status.clone(); let stop=stop.clone();
                    if let Ok(permit)=capacity.clone().try_acquire_owned() {
                        tokio::spawn(async move { let _permit=permit;let _=tokio::time::timeout(Duration::from_secs(10),handle(stream,companion,status,stop)).await; });
                    }
                }
            }
        }
        socket_guard.cleanup()?;
    }
    #[cfg(windows)]
    {
        let name = pipe_name(&dir.canonicalize()?, companion);
        let mut server = crate::windows_security::create_pipe(&name, true)?;
        while !*stopped.borrow() {
            tokio::select! {
                _=stopped.changed()=>break,
                result=server.connect()=> {
                    result?;
                    let next=crate::windows_security::create_pipe(&name,false)?;
                    let stream=std::mem::replace(&mut server,next);
                    let status=status.clone();let stop=stop.clone();
                    if let Ok(permit)=capacity.clone().try_acquire_owned() {
                        tokio::spawn(async move {let _permit=permit;let _=tokio::time::timeout(Duration::from_secs(10),handle(stream,companion,status,stop)).await;});
                    }
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[tokio::test]
    async fn socket_guard_cleans_bound_socket_on_task_panic() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("panic.sock");
        let bound = path.clone();
        let task: tokio::task::JoinHandle<()> = tokio::spawn(async move {
            let _listener = tokio::net::UnixListener::bind(&bound).unwrap();
            let _guard = SocketGuard::new(bound).unwrap();
            panic!("intentional listener panic to verify unwind cleanup");
        });
        assert!(task.await.unwrap_err().is_panic());
        assert!(!path.exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn socket_guard_never_unlinks_replacement_socket_or_regular_file() {
        for replace_with_socket in [false, true] {
            let temp = tempfile::tempdir().unwrap();
            let path = temp.path().join("replaced.sock");
            let _original = tokio::net::UnixListener::bind(&path).unwrap();
            let guard = SocketGuard::new(path.clone()).unwrap();
            std::fs::remove_file(&path).unwrap();
            let _replacement = if replace_with_socket {
                Some(tokio::net::UnixListener::bind(&path).unwrap())
            } else {
                std::fs::write(&path, b"not ours").unwrap();
                None
            };
            assert!(guard.cleanup().is_err());
            drop(guard);
            assert!(path.exists());
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn combined_desktop_stops_both_endpoints_with_one_agent_stop() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join("private");
        crate::identity::ensure_dir(&dir).unwrap();
        let status = Arc::new(RwLock::new(Status {
            running: true,
            ..Default::default()
        }));
        let (stop_tx, _) = watch::channel(false);
        let task = tokio::spawn(serve_desktop(dir.clone(), status, stop_tx));
        tokio::time::timeout(Duration::from_secs(2), async {
            while !socket_path(&dir, false).exists() || !socket_path(&dir, true).exists() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(stats(&dir).await.unwrap().running);
        // The Companion must not acquire Agent control privileges in combined mode.
        assert!(!request(&dir, true, &Request::Stop).await.unwrap().ok);
        stop(&dir).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(!socket_path(&dir, false).exists());
        assert!(!socket_path(&dir, true).exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn companion_listener_failure_stops_agent_without_deleting_unknown_file() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join("private");
        crate::identity::ensure_dir(&dir).unwrap();
        let blocked = socket_path(&dir, true);
        std::fs::write(&blocked, b"user-owned file, not a stale socket").unwrap();
        let (stop_tx, stop_rx) = watch::channel(false);
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            serve_desktop(
                dir.clone(),
                Arc::new(RwLock::new(Status::default())),
                stop_tx,
            ),
        )
        .await
        .unwrap();
        assert!(result.is_err());
        assert!(*stop_rx.borrow());
        assert!(!socket_path(&dir, false).exists());
        assert_eq!(
            std::fs::read(blocked).unwrap(),
            b"user-owned file, not a stale socket"
        );
    }

    #[tokio::test]
    async fn ordinary_notifications_cannot_bypass_companion_endpoint() {
        let (client, server) = tokio::io::duplex(4096);
        let (tx, _) = watch::channel(false);
        let handler = tokio::spawn(async move {
            handle(server, false, Arc::new(RwLock::new(Status::default())), tx)
                .await
                .unwrap();
        });
        let reply = exchange(
            client,
            &Request::Notify {
                title: "Test".into(),
                message: "Not delivered".into(),
            },
        )
        .await
        .unwrap();
        assert!(!reply.ok);
        handler.await.unwrap();
    }

    #[test]
    fn shutdown_notice_is_strict_semantic_data_not_arbitrary_text() {
        let request = Request::NotifyShutdown {
            reason: crate::localization::ShutdownReason::Mock,
        };
        assert_eq!(
            serde_json::to_value(request).unwrap(),
            serde_json::json!({"op":"notify_shutdown","reason":"mock"})
        );
        for raw in [
            r#"{"op":"notify_shutdown","reason":"arbitrary error"}"#,
            r#"{"op":"notify_shutdown","reason":"mock","message":"injected"}"#,
            r#"{"op":"notify_shutdown"}"#,
        ] {
            assert!(serde_json::from_str::<Request>(raw).is_err());
        }
    }

    #[tokio::test]
    async fn shutdown_notice_is_rejected_by_agent_endpoint() {
        let (client, server) = tokio::io::duplex(4096);
        let (tx, _) = watch::channel(false);
        let handler = tokio::spawn(async move {
            handle(server, false, Arc::new(RwLock::new(Status::default())), tx)
                .await
                .unwrap();
        });
        assert!(
            !exchange(
                client,
                &Request::NotifyShutdown {
                    reason: crate::localization::ShutdownReason::Mock
                }
            )
            .await
            .unwrap()
            .ok
        );
        handler.await.unwrap();
    }

    #[tokio::test]
    async fn bounded_frames() {
        let (mut sender, receiver) = tokio::io::duplex(20000);
        let writer = tokio::spawn(async move {
            sender.write_all(&vec![b'x'; 16385]).await.unwrap();
        });
        assert!(read_line(&mut BufReader::new(receiver)).await.is_err());
        writer.await.unwrap();
    }
    #[tokio::test]
    async fn stats_and_stop_are_real_ipc() {
        let (client, server) = tokio::io::duplex(4096);
        let status = Arc::new(RwLock::new(Status {
            running: true,
            mqtt_connected: true,
            device_id: "test".into(),
            ..Default::default()
        }));
        let (tx, mut rx) = watch::channel(false);
        let state = status.clone();
        let stop = tx.clone();
        let handler = tokio::spawn(async move {
            handle(server, false, state, stop).await.unwrap();
        });
        let reply = exchange(client, &Request::Stats).await.unwrap();
        assert!(reply.status.unwrap().mqtt_connected);
        handler.await.unwrap();
        let (client, server) = tokio::io::duplex(4096);
        let handler = tokio::spawn(async move {
            handle(server, false, status, tx).await.unwrap();
        });
        assert!(exchange(client, &Request::Stop).await.unwrap().ok);
        rx.changed().await.unwrap();
        assert!(*rx.borrow());
        handler.await.unwrap();
    }
    #[tokio::test]
    async fn wrong_endpoint_rejected() {
        let (client, server) = tokio::io::duplex(4096);
        let (tx, _) = watch::channel(false);
        let handler = tokio::spawn(async move {
            handle(server, true, Arc::new(RwLock::new(Status::default())), tx)
                .await
                .unwrap();
        });
        assert!(!exchange(client, &Request::Stop).await.unwrap().ok);
        handler.await.unwrap();
    }
}
