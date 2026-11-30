//! Isolated notify-rust wire regression. Only the child receives a temporary
//! fake bus address; no process-global environment writes and no desktop/power.
use super::*;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use zbus::zvariant::OwnedValue;

struct Hello;
#[zbus::interface(name = "org.freedesktop.DBus")]
impl Hello {
    fn hello(&self) -> &str {
        ":1.99"
    }
}

#[derive(Debug)]
struct Received {
    app: String,
    replacement: u32,
    icon: String,
    summary: String,
    body: String,
    actions: Vec<String>,
    hints: HashMap<String, OwnedValue>,
    timeout: i32,
}

struct FakeNotifications(Arc<Mutex<Vec<Received>>>);
#[zbus::interface(name = "org.freedesktop.Notifications")]
impl FakeNotifications {
    #[allow(clippy::too_many_arguments)]
    fn notify(
        &self,
        app: String,
        replacement: u32,
        icon: String,
        summary: String,
        body: String,
        actions: Vec<String>,
        hints: HashMap<String, OwnedValue>,
        timeout: i32,
    ) -> zbus::fdo::Result<u32> {
        if summary == "injected denial" {
            return Err(zbus::fdo::Error::AccessDenied(
                "injected daemon error".into(),
            ));
        }
        let mut received = self.0.lock().unwrap();
        received.push(Received {
            app,
            replacement,
            icon,
            summary,
            body,
            actions,
            hints,
            timeout,
        });
        Ok(100 + received.len() as u32)
    }
    // Deliberately no CloseNotification or replacement emulation.
}

#[tokio::test]
async fn library_child() {
    if std::env::var_os("CLOVERLINK_NOTIFY_TEST_CHILD").is_none() {
        return;
    }
    for (index, style) in [
        NotificationStyle::Information,
        NotificationStyle::Information,
        NotificationStyle::Message,
        NotificationStyle::Warning,
        NotificationStyle::Error,
    ]
    .into_iter()
    .enumerate()
    {
        let mut notice = validate_notification("wire test", "same text").unwrap();
        notice.style = style;
        let handle = build_desktop_notification(&notice)
            .show_async()
            .await
            .unwrap();
        assert_eq!(handle.id(), 101 + index as u32);
    }
    let notice = validate_notification("injected denial", "body").unwrap();
    let error = build_desktop_notification(&notice)
        .show_async()
        .await
        .unwrap_err();
    assert!(error.to_string().contains("AccessDenied"));
    assert!(error.to_string().contains("injected daemon error"));
}

#[tokio::test]
async fn notify_rust_show_sends_real_wire_types_new_ids_and_daemon_errors() {
    let temp = tempfile::tempdir().unwrap();
    let socket = temp.path().join("bus");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let received = Arc::new(Mutex::new(Vec::new()));
    let capture = received.clone();
    let server = tokio::spawn(async move {
        let mut connections = Vec::new();
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let connection = zbus::connection::Builder::unix_stream(stream)
                .server(zbus::Guid::generate())
                .unwrap()
                .p2p()
                .serve_at("/org/freedesktop/DBus", Hello)
                .unwrap()
                .serve_at(
                    "/org/freedesktop/Notifications",
                    FakeNotifications(capture.clone()),
                )
                .unwrap()
                .build()
                .await
                .unwrap();
            connections.push(connection);
        }
    });
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(15),
        tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "platform::notification_tests::library_child",
                "--nocapture",
            ])
            .env("CLOVERLINK_NOTIFY_TEST_CHILD", "1")
            .env(
                "DBUS_SESSION_BUS_ADDRESS",
                format!("unix:path={}", socket.display()),
            )
            .kill_on_drop(true)
            .output(),
    )
    .await;
    server.abort();
    let output = result
        .expect("isolated notify-rust call timed out")
        .unwrap();
    assert!(
        output.status.success(),
        "{} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let received = received.lock().unwrap();
    let expected = [
        ("dialog-information", "dialog-information"),
        ("dialog-information", "dialog-information"),
        ("mail-unread", "message-new-instant"),
        ("dialog-warning", "dialog-warning"),
        ("dialog-error", "dialog-error"),
    ];
    assert_eq!(received.len(), expected.len());
    for (notice, (icon, sound)) in received.iter().zip(expected) {
        assert_eq!(notice.app, "CloverLink");
        assert_eq!(notice.replacement, 0);
        assert_eq!(notice.summary, "wire test");
        assert_eq!(notice.body, "same text");
        assert!(notice.actions.is_empty());
        assert!(!notice.hints.contains_key("suppress-sound"));
        assert_eq!(notice.icon, icon);
        assert_eq!(
            notice.hints["sound-name"].value_signature().to_string(),
            "s"
        );
        assert_eq!(
            <&str>::try_from(&notice.hints["sound-name"]).unwrap(),
            sound
        );
        assert_eq!(notice.timeout, 5_000);
        assert!(!notice.hints.contains_key("urgency"));
    }
}
