use crate::{config::Config, identity, ipc, mqtt};
use anyhow::{Context, Result};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{RwLock, watch};

/// One process per installation directory, in the logged-in user's desktop session.
pub async fn run_desktop(config: Config) -> Result<()> {
    crate::platform::require_desktop_session()?;
    run(config).await
}

async fn run(config: Config) -> Result<()> {
    let dir = config.device.data_dir.clone();
    let _lock = identity::InstanceLock::acquire(&dir)?;
    let notifications = config.notifications.enabled;
    // Preserve the existing notification lock while this endpoint is active.
    let _notification_lock = if notifications {
        Some(
            identity::InstanceLock::acquire_notifier(&dir)
                .context("notification endpoint already in use")?,
        )
    } else {
        None
    };
    if notifications {
        match crate::platform::notification_readiness().await {
            Ok(()) => tracing::info!("Desktop notification prerequisites ready"),
            Err(error) => tracing::warn!(%error, "Desktop notifications unavailable"),
        }
    }
    let id = identity::load_or_create(&dir, config.device.id.as_deref())?;
    let status = Arc::new(RwLock::new(ipc::Status {
        running: true,
        device_id: id.clone(),
        #[cfg(target_os = "linux")]
        shutdown_authorization: Some(crate::platform::ShutdownAuthorization::for_process(
            Some(&config.shutdown),
            true,
        )),
        ..Default::default()
    }));
    let (stop_tx, stop_rx) = watch::channel(false);
    let signal = stop_tx.clone();
    let signal_task = tokio::spawn(async move {
        #[cfg(unix)]
        {
            let mut term =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("SIGTERM handler");
            tokio::select! {_=tokio::signal::ctrl_c()=>{},_=term.recv()=>{}}
        }
        #[cfg(not(unix))]
        if let Err(error) = tokio::signal::ctrl_c().await {
            // Login startup may have no attached console. A missing handler
            // must not stop the agent; local IPC can still request shutdown.
            tracing::debug!(%error, "console stop signal unavailable");
            return;
        }
        let _ = signal.send(true);
    });
    let ipc_dir = dir.clone();
    let ipc_status = status.clone();
    let ipc_stop = stop_tx.clone();
    let mut ipc_task = tokio::spawn(async move {
        if notifications {
            ipc::serve_desktop(ipc_dir, ipc_status, ipc_stop).await
        } else {
            ipc::serve(ipc_dir, false, ipc_status, ipc_stop).await
        }
    });
    let tick_status = status.clone();
    let mut tick_stop = stop_rx.clone();
    let timer = tokio::spawn(async move {
        let begin = Instant::now();
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        loop {
            tokio::select! {_=tick_stop.changed()=>break,_=interval.tick()=>{tick_status.write().await.uptime_secs=begin.elapsed().as_secs();}}
        }
    });
    let mut ipc_joined = false;
    let mut mqtt_run = Box::pin(mqtt::run(config, id, status, stop_rx.clone()));
    let mut result = tokio::select! {
            result=&mut mqtt_run=>result,
            result=&mut ipc_task=> {
                ipc_joined = true;
                let requested=*stop_rx.borrow();
                match result.context("IPC task panicked").and_then(|r|r) {
                    Err(error)=>{
                        stop_tx.send_replace(true);
                        // Preserve the IPC failure, but give MQTT a bounded
                        // opportunity to publish offline/disconnect first.
                        if tokio::time::timeout(Duration::from_secs(5), &mut mqtt_run).await.is_err() {
                            tracing::warn!("MQTT graceful stop timed out after IPC failure; broker LWT must cover offline state");
                        }
                        Err(error)
                    },
                    Ok(()) if requested=>mqtt_run.await,
                    Ok(())=>Err(anyhow::anyhow!("IPC listener ended unexpectedly")),
                }
            },
    };
    stop_tx.send_replace(true);
    if !ipc_joined {
        let cleanup = match tokio::time::timeout(Duration::from_secs(3), &mut ipc_task).await {
            Ok(joined) => joined.context("IPC task panicked").and_then(|r| r),
            Err(_) => Err(anyhow::anyhow!("IPC listener cleanup timed out")),
        };
        // A role failure must not become a successful exit merely because MQTT
        // observed the shared stop signal first and shut down successfully.
        if result.is_ok() {
            result = cleanup;
        }
    }
    ipc_task.abort();
    timer.abort();
    signal_task.abort();
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn combined_launch_lock_failure_does_not_initialize_or_stop_existing_role() {
        for occupied_companion in [false, true] {
            let temp = tempfile::tempdir().unwrap();
            let dir = temp.path().join("private");
            let acquire_occupied = if occupied_companion {
                identity::InstanceLock::acquire_notifier
            } else {
                identity::InstanceLock::acquire
            };
            let existing = acquire_occupied(&dir).unwrap();
            let mut config = Config::default();
            config.notifications.enabled = true;
            config.device.data_dir = dir.clone();
            assert!(run(config).await.is_err());
            assert!(acquire_occupied(&dir).is_err());
            assert!(!dir.join("identity").exists());
            assert!(!dir.join("agent.sock").exists());
            assert!(!dir.join("notifier.sock").exists());
            if occupied_companion {
                assert!(identity::InstanceLock::acquire(&dir).is_ok());
            }
            drop(existing);
        }
    }

    #[tokio::test]
    async fn notifications_can_be_disabled_without_disabling_agent_control() {
        let tmp = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        config.device.data_dir = tmp.path().to_path_buf();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(tmp.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        config.notifications.enabled = false;
        config.mqtt.host = "127.0.0.1".into();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        config.mqtt.port = listener.local_addr().unwrap().port();
        let dir = config.device.data_dir.clone();
        let agent = tokio::spawn(run(config));
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(status) = ipc::stats(&dir).await {
                    assert!(status.running);
                    assert!(!status.notification_available);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert!(!dir.join("notifier.lock").exists());
        ipc::stop(&dir).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), agent)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[test]
    fn combined_roles_keep_both_existing_single_instance_boundaries() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join("private");
        let agent = identity::InstanceLock::acquire(&dir).unwrap();
        let companion = identity::InstanceLock::acquire_notifier(&dir).unwrap();
        assert!(identity::InstanceLock::acquire(&dir).is_err());
        assert!(identity::InstanceLock::acquire_notifier(&dir).is_err());
        drop(agent);
        // Releasing Agent must not release somebody else's Companion lock.
        assert!(identity::InstanceLock::acquire(&dir).is_ok());
        assert!(identity::InstanceLock::acquire_notifier(&dir).is_err());
        drop(companion);
        assert!(identity::InstanceLock::acquire_notifier(&dir).is_ok());
    }
}
