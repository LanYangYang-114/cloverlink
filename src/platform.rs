//! Desktop notifications and guarded local power actions.

use anyhow::{Context, Result};
use std::future::Future;
use std::pin::Pin;

const MAX_NOTIFICATION_TITLE_BYTES: usize = 256;
const MAX_NOTIFICATION_BODY_BYTES: usize = 8192;
pub const WINDOWS_TOAST_APP_ID: &str = "CloverLink.Agent";

#[cfg(any(windows, test))]
#[path = "windows_toast_identity.rs"]
mod windows_toast_identity;

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Stable, machine-readable platform errors. `anyhow` chains keep the context,
/// while CLI code can downcast this type when it needs a specific message.
#[derive(Debug)]
pub enum PlatformError {
    Unsupported(&'static str),
    NoUserSession,
    InvalidNotification(&'static str),
    NotificationUnavailable(String),
    PermissionDenied(String),
    ShutdownInhibited(String),
    Windows(String),
}

impl std::fmt::Display for PlatformError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unsupported(what) => write!(f, "unsupported on this platform: {what}"),
            Self::NoUserSession => write!(
                f,
                "CloverLink must run in the current user's graphical desktop session"
            ),
            Self::InvalidNotification(reason) => write!(f, "invalid notification: {reason}"),
            Self::NotificationUnavailable(detail) => {
                write!(f, "notification service is unavailable: {detail}")
            }
            Self::PermissionDenied(detail) => write!(f, "permission denied: {detail}"),
            Self::ShutdownInhibited(detail) => write!(f, "power action inhibited: {detail}"),
            Self::Windows(detail) => write!(f, "Windows platform error: {detail}"),
        }
    }
}

impl std::error::Error for PlatformError {}

/// A read-only Linux authorization snapshot. `null` means it could not be
/// verified, not that the current user has been granted power-off permission.
#[cfg(target_os = "linux")]
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogindPowerPolicy {
    Allowed,
    AuthenticationRequired,
    Denied,
    Unsupported,
    Unknown,
}

#[cfg(target_os = "linux")]
impl LogindPowerPolicy {
    fn from_answer(answer: &str) -> Self {
        match answer {
            "yes" => Self::Allowed,
            "challenge" => Self::AuthenticationRequired,
            "no" => Self::Denied,
            "na" => Self::Unsupported,
            _ => Self::Unknown,
        }
    }
}

#[cfg(target_os = "linux")]
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct ShutdownAuthorization {
    pub checked_in_running_agent: bool,
    pub enabled: Option<bool>,
    pub mock: Option<bool>,
    pub logind: LogindPowerPolicy,
    pub authorized: Option<bool>,
}

#[cfg(target_os = "linux")]
impl ShutdownAuthorization {
    pub fn for_process(settings: Option<&crate::config::Shutdown>, running_agent: bool) -> Self {
        Self {
            checked_in_running_agent: running_agent,
            enabled: settings.map(|value| value.enabled),
            mock: settings.map(|value| value.mock),
            logind: LogindPowerPolicy::Unknown,
            authorized: None,
        }
    }

    pub async fn inspect(&mut self) {
        // The stats IPC deadline also bounds this read-only query. Never call
        // PowerOff or allow an interactive authentication dialog from stats.
        self.logind = match tokio::time::timeout(std::time::Duration::from_secs(2), async {
            let connection = zbus::Connection::system().await?;
            linux::can_power(&connection, PowerOperation::Shutdown).await
        })
        .await
        {
            Ok(Ok(policy)) => policy,
            _ => LogindPowerPolicy::Unknown,
        };
        self.authorized = self.effective_authorization();
    }

    fn effective_authorization(&self) -> Option<bool> {
        match (self.enabled, self.mock, self.logind) {
            (Some(false), _, _) | (_, Some(true), _) => Some(false),
            (
                _,
                _,
                LogindPowerPolicy::AuthenticationRequired
                | LogindPowerPolicy::Denied
                | LogindPowerPolicy::Unsupported,
            ) => Some(false),
            (Some(true), Some(false), LogindPowerPolicy::Allowed) => Some(true),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PowerOperation {
    Shutdown,
    Restart,
}

/// Request a system shutdown or restart. Mock mode never calls the OS. Real
/// requests require the current user's OS permissions.
/// API success acknowledges the request, not completion of the power action.
pub async fn request_power(operation: PowerOperation, mock: bool) -> Result<()> {
    power_with(operation, mock, &SystemPower).await
}

async fn power_with(
    operation: PowerOperation,
    mock: bool,
    backend: &dyn PowerBackend,
) -> Result<()> {
    if mock {
        // Deliberately do not call the backend: mock mode must be provably inert.
        return Ok(());
    }
    backend
        .request(operation)
        .await
        .context("system power request failed")
}

trait PowerBackend: Send + Sync {
    fn request(&self, operation: PowerOperation) -> BoxFuture<'_, Result<()>>;
}

struct SystemPower;

impl PowerBackend for SystemPower {
    fn request(&self, operation: PowerOperation) -> BoxFuture<'_, Result<()>> {
        Box::pin(platform_power(operation))
    }
}

#[cfg(target_os = "linux")]
async fn platform_power(operation: PowerOperation) -> Result<()> {
    linux::power(operation).await
}

#[cfg(windows)]
async fn platform_power(operation: PowerOperation) -> Result<()> {
    windows::power(operation)
}

#[cfg(not(any(target_os = "linux", windows)))]
async fn platform_power(_operation: PowerOperation) -> Result<()> {
    Err(PlatformError::Unsupported("system power-off").into())
}

/// Send a desktop notification from the current desktop session.
///
/// Linux uses only the current effective UID's session D-Bus
/// `org.freedesktop.Notifications` service (`/run/user/<uid>/bus`). A system
/// service, root process, or an environment pointing at another user's bus is
/// rejected; there is deliberately no logind session enumeration or UID
/// selection. Without the current UID's bus the function returns an explicit
/// "no active interactive user session" error rather than falling back to a
/// log line.
///
/// Windows uses notify-rust WinRT Toast after rejecting Session 0 and
/// requiring `WTSActive` with a real user name. The own AUMID's registration
/// prerequisites and presentation require native acceptance; see docs/deployment-guide.md.
///
/// User text is validated and then passed as typed API data. It is never sent
/// through a shell or command line.
pub async fn notify(title: &str, message: &str) -> Result<()> {
    notify_with(&SystemNotifier, title, message).await
}

/// Submit a normal notification received from Home Assistant over MQTT.
pub async fn notify_message(title: &str, message: &str) -> Result<()> {
    notify_with_style(&SystemNotifier, title, message, NotificationStyle::Message).await
}

/// Submit a warning-style power notice. Presentation is controlled by the desktop.
pub async fn notify_warning(title: &str, message: &str) -> Result<()> {
    notify_with_style(&SystemNotifier, title, message, NotificationStyle::Warning).await
}

/// Submit an error-style desktop notification, without performing any power action.
pub async fn notify_error(title: &str, message: &str) -> Result<()> {
    notify_with_style(&SystemNotifier, title, message, NotificationStyle::Error).await
}

async fn notify_with(backend: &dyn NotificationBackend, title: &str, message: &str) -> Result<()> {
    notify_with_style(backend, title, message, NotificationStyle::Information).await
}

async fn notify_with_style(
    backend: &dyn NotificationBackend,
    title: &str,
    message: &str,
    style: NotificationStyle,
) -> Result<()> {
    let mut notification = validate_notification(title, message)?;
    notification.style = style;
    backend
        .notify(&notification)
        .await
        .context("desktop notification failed")
}

/// Probe whether the implemented desktop notification path is currently
/// usable. This is intentionally stronger than "a D-Bus address exists".
///
/// * Linux: connects to the current UID's session bus and asks the bus daemon
///   `NameHasOwner("org.freedesktop.Notifications")`. A stale/other-user
///   environment address, a bus without a notification daemon, no session, or
///   a root/system process all return `false`.
/// * Windows: verifies that the current process's own session is non-zero,
///   `WTSActive`, and has a real user name, then checks this user's own
///   CloverLink.Agent identity registration. It never selects another user's
///   session or the active console. This does not check presentation policy.
///
/// This is read-only and never sends a notification. It is suitable for the
/// notification IPC availability ping. Failures are reported as `false`, not as a
/// claim that a notification was delivered.
pub async fn notification_available() -> bool {
    notification_readiness().await.is_ok()
}

/// Requires this process's own desktop context, never selects another account
/// or session.
pub fn require_desktop_session() -> Result<()> {
    #[cfg(target_os = "linux")]
    {
        if effective_uid()? == 0 {
            return Err(PlatformError::PermissionDenied(
                "run CloverLink as the desktop user, not as root".into(),
            )
            .into());
        }
        if !["WAYLAND_DISPLAY", "DISPLAY"]
            .iter()
            .any(|name| std::env::var_os(name).is_some_and(|value| !value.is_empty()))
        {
            return Err(PlatformError::NoUserSession.into());
        }
        linux::session_bus_address().map(|_| ())
    }
    #[cfg(windows)]
    {
        windows::require_desktop_session()
    }
    #[cfg(not(any(target_os = "linux", windows)))]
    {
        Err(PlatformError::Unsupported("desktop session").into())
    }
}

/// Read-only prerequisite check. Success is not proof of visible delivery,
/// enabled banners, sound, or absence of Do Not Disturb.
pub async fn notification_readiness() -> Result<()> {
    #[cfg(target_os = "linux")]
    {
        if linux::notification_available().await {
            Ok(())
        } else {
            Err(PlatformError::NotificationUnavailable(
                "current-user session bus or notification daemon unavailable".into(),
            )
            .into())
        }
    }
    #[cfg(windows)]
    {
        windows::notification_readiness()
    }
    #[cfg(not(any(target_os = "linux", windows)))]
    {
        Err(PlatformError::Unsupported("desktop notifications").into())
    }
}

/// Error diagnostics deliberately never expose library/native error text,
/// which may echo notification content. Known readiness errors are ours only.
pub fn notification_error_code(error: &anyhow::Error) -> &'static str {
    match error.downcast_ref::<PlatformError>() {
        Some(PlatformError::NoUserSession) => "notification_no_user_session",
        Some(PlatformError::InvalidNotification(_)) => "notification_invalid",
        Some(PlatformError::NotificationUnavailable(_)) => "notification_unavailable",
        Some(PlatformError::PermissionDenied(_)) => "notification_permission_denied",
        _ => "notification_submission_failed",
    }
}

pub fn notification_error_description(error: &anyhow::Error) -> String {
    format!(
        "{}: submission failed; check `cloverlink stats` and the desktop notification settings; visible presentation and sound are not confirmed",
        notification_error_code(error)
    )
}

/// Register only our own fixed, current-user identity. Never overwrites an
/// unknown registry key and never installs login startup.
#[cfg(windows)]
pub fn ensure_windows_toast_identity() -> Result<()> {
    windows::require_desktop_session()?;
    windows_toast_identity::register()
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Notification {
    title: String,
    message: String,
    style: NotificationStyle,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NotificationStyle {
    Information,
    Message,
    Warning,
    Error,
}

impl NotificationStyle {
    #[cfg(target_os = "linux")]
    fn linux_icon_and_sound(self) -> (&'static str, &'static str) {
        match self {
            Self::Information => ("dialog-information", "dialog-information"),
            Self::Message => ("mail-unread", "message-new-instant"),
            Self::Warning => ("dialog-warning", "dialog-warning"),
            Self::Error => ("dialog-error", "dialog-error"),
        }
    }
}

/// Resolve only this desktop user's bus before any runtime threads exist.
/// The executable binds this address once; notification delivery never mutates
/// the process environment or falls back to a different user/session.
#[cfg(target_os = "linux")]
pub fn notification_session_address() -> Result<String> {
    linux::session_bus_address()
}

#[cfg(any(target_os = "linux", windows))]
fn build_desktop_notification(notification: &Notification) -> notify_rust::Notification {
    let mut desktop = notify_rust::Notification::new();
    desktop
        .appname("CloverLink")
        .summary(&notification.title)
        .body(&notification.message)
        .timeout(notify_rust::Timeout::Milliseconds(5_000));
    #[cfg(target_os = "linux")]
    {
        let (icon, sound) = notification.style.linux_icon_and_sound();
        desktop.icon(icon).sound_name(sound);
    }
    #[cfg(windows)]
    desktop
        .app_id(WINDOWS_TOAST_APP_ID)
        .sound_name(match notification.style {
            NotificationStyle::Information => "Default",
            NotificationStyle::Message => "IM",
            NotificationStyle::Warning => "Mail",
            NotificationStyle::Error => "Reminder",
        });
    desktop
}

fn validate_notification(title: &str, message: &str) -> Result<Notification> {
    if title.trim().is_empty() {
        return Err(PlatformError::InvalidNotification("title must not be empty").into());
    }
    if message.trim().is_empty() {
        return Err(PlatformError::InvalidNotification("message must not be empty").into());
    }
    if title.len() > MAX_NOTIFICATION_TITLE_BYTES {
        return Err(PlatformError::InvalidNotification("title is too long").into());
    }
    if message.len() > MAX_NOTIFICATION_BODY_BYTES {
        return Err(PlatformError::InvalidNotification("message is too long").into());
    }
    let bad_char = |c: char| c.is_control() && !matches!(c, '\n' | '\r' | '\t');
    if title.chars().any(bad_char) || message.chars().any(bad_char) {
        return Err(
            PlatformError::InvalidNotification("control characters are not allowed").into(),
        );
    }
    Ok(Notification {
        title: title.to_owned(),
        message: message.to_owned(),
        style: NotificationStyle::Information,
    })
}

trait NotificationBackend: Send + Sync {
    fn notify<'a>(&'a self, notification: &'a Notification) -> BoxFuture<'a, Result<()>>;
}

struct SystemNotifier;

impl NotificationBackend for SystemNotifier {
    fn notify<'a>(&'a self, notification: &'a Notification) -> BoxFuture<'a, Result<()>> {
        Box::pin(platform_notify(notification))
    }
}

#[cfg(target_os = "linux")]
async fn platform_notify(notification: &Notification) -> Result<()> {
    linux_notify(notification).await
}

#[cfg(windows)]
async fn platform_notify(notification: &Notification) -> Result<()> {
    windows_notify(notification)
}

#[cfg(not(any(target_os = "linux", windows)))]
async fn platform_notify(_notification: &Notification) -> Result<()> {
    Err(PlatformError::Unsupported("desktop notification").into())
}

#[cfg(target_os = "linux")]
fn effective_uid() -> Result<u32> {
    let status = std::fs::read_to_string("/proc/self/status").context("cannot read process uid")?;
    let line = status
        .lines()
        .find(|line| line.starts_with("Uid:"))
        .ok_or_else(|| anyhow::anyhow!("cannot determine effective uid"))?;
    line.split_whitespace()
        .nth(2)
        .ok_or_else(|| anyhow::anyhow!("malformed /proc/self/status Uid line"))?
        .parse::<u32>()
        .context("invalid effective uid")
}

#[cfg(target_os = "linux")]
mod linux {
    use super::*;
    use std::time::Duration;

    pub(super) async fn power(operation: PowerOperation) -> Result<()> {
        let method = match operation {
            PowerOperation::Shutdown => "PowerOff",
            PowerOperation::Restart => "Reboot",
        };
        let connection = tokio::time::timeout(Duration::from_secs(5), zbus::Connection::system())
            .await
            .map_err(|_| anyhow::anyhow!("timed out connecting to the system D-Bus"))?
            .context("cannot connect to the system D-Bus")?;
        match tokio::time::timeout(Duration::from_secs(5), can_power(&connection, operation))
            .await
            .context("timed out checking logind power authorization")??
        {
            LogindPowerPolicy::Allowed => {}
            LogindPowerPolicy::AuthenticationRequired => {
                return Err(PlatformError::PermissionDenied(
                    "logind requires interactive authorization; review the desktop user's power policy".into(),
                ).into());
            }
            LogindPowerPolicy::Denied => {
                return Err(PlatformError::PermissionDenied(
                    "logind reports that this process may not perform the requested power action"
                        .into(),
                )
                .into());
            }
            LogindPowerPolicy::Unsupported | LogindPowerPolicy::Unknown => {
                return Err(PlatformError::Unsupported(
                    "logind does not support the requested power action",
                )
                .into());
            }
        }

        // interactive=false: never rely on an unseen polkit prompt.
        tokio::time::timeout(
            Duration::from_secs(10),
            connection.call_method(
                Some("org.freedesktop.login1"),
                "/org/freedesktop/login1",
                Some("org.freedesktop.login1.Manager"),
                method,
                &false,
            ),
        )
        .await
        .map_err(|_| anyhow::anyhow!("timed out calling logind {method}"))?
        .map_err(map_login1_error)?;
        // logind accepted the request; this is not proof that the power action completed.
        Ok(())
    }

    pub(super) async fn can_power(
        connection: &zbus::Connection,
        operation: PowerOperation,
    ) -> Result<LogindPowerPolicy> {
        let method = match operation {
            PowerOperation::Shutdown => "CanPowerOff",
            PowerOperation::Restart => "CanReboot",
        };
        let answer = connection
            .call_method(
                Some("org.freedesktop.login1"),
                "/org/freedesktop/login1",
                Some("org.freedesktop.login1.Manager"),
                method,
                &(),
            )
            .await
            .map_err(map_login1_error)?;
        let value: String = answer
            .body()
            .deserialize()
            .with_context(|| format!("invalid logind {method} reply"))?;
        Ok(LogindPowerPolicy::from_answer(&value))
    }

    fn map_login1_error(error: zbus::Error) -> anyhow::Error {
        if let zbus::Error::MethodError(name, detail, _) = &error {
            let detail = detail.clone().unwrap_or_default();
            return match name.as_str() {
                "org.freedesktop.login1.OperationInhibited" => {
                    PlatformError::ShutdownInhibited(detail).into()
                }
                "org.freedesktop.DBus.Error.AccessDenied"
                | "org.freedesktop.DBus.Error.InteractiveAuthorizationRequired" => {
                    PlatformError::PermissionDenied(detail).into()
                }
                "org.freedesktop.DBus.Error.ServiceUnknown" => {
                    PlatformError::Unsupported("logind is not available on the system bus").into()
                }
                _ => anyhow::anyhow!("logind error {name}: {detail}"),
            };
        }
        anyhow::Error::new(error).context("logind D-Bus call")
    }

    pub(super) fn session_bus_address() -> Result<String> {
        use std::os::unix::fs::{FileTypeExt, MetadataExt};
        let uid = effective_uid()?;
        let env_address = std::env::var("DBUS_SESSION_BUS_ADDRESS")
            .ok()
            .filter(|value| !value.trim().is_empty());
        let address = select_current_uid_bus(env_address, uid, |uid| {
            std::fs::symlink_metadata(format!("/run/user/{uid}/bus"))
                .is_ok_and(|meta| meta.file_type().is_socket())
        })?;
        let directory = std::fs::symlink_metadata(format!("/run/user/{uid}"))
            .context("cannot inspect current user runtime directory")?;
        let socket = std::fs::symlink_metadata(format!("/run/user/{uid}/bus"))
            .context("cannot inspect current user session bus socket")?;
        if !directory.is_dir()
            || directory.uid() != uid
            || directory.mode() & 0o022 != 0
            || !socket.file_type().is_socket()
            || socket.uid() != uid
        {
            return Err(PlatformError::PermissionDenied(
                "session bus socket/runtime directory must belong to this UID and not be redirected".into(),
            ).into());
        }
        Ok(address)
    }

    /// Only the current UID's own session bus is eligible. There is deliberately
    /// no logind session enumeration, UID override, or cross-user delivery.
    pub(super) fn select_current_uid_bus(
        env_address: Option<String>,
        uid: u32,
        bus_exists: impl Fn(u32) -> bool,
    ) -> Result<String> {
        if uid == 0 {
            return Err(PlatformError::PermissionDenied(
                "desktop notifications require a non-root desktop user".into(),
            )
            .into());
        }
        let expected_path = format!("/run/user/{uid}/bus");
        let expected_address = format!("unix:path={expected_path}");
        if let Some(address) = env_address {
            let address = address.trim();
            // No fallback addresses, alternate transports or path overrides.
            let suffix = address.strip_prefix(&expected_address);
            if suffix.is_some_and(|tail| {
                tail.is_empty()
                    || tail.strip_prefix(",guid=").is_some_and(|guid| {
                        !guid.is_empty() && guid.bytes().all(|c| c.is_ascii_hexdigit())
                    })
            }) {
                return Ok(address.to_owned());
            }
            return Err(PlatformError::NotificationUnavailable(format!(
                "DBUS_SESSION_BUS_ADDRESS does not point to the current uid ({uid}) session bus; cross-user notification is not supported"
            ))
            .into());
        }
        if !bus_exists(uid) {
            return Err(PlatformError::NoUserSession.into());
        }
        Ok(expected_address)
    }

    async fn connect_session() -> Result<zbus::Connection> {
        let address = session_bus_address()?;
        tokio::time::timeout(
            Duration::from_secs(5),
            zbus::connection::Builder::address(address.as_str())
                .context("invalid session D-Bus address")?
                .build(),
        )
        .await
        .map_err(|_| anyhow::anyhow!("timed out connecting to the session D-Bus"))?
        .context("cannot connect to the user session D-Bus")
    }

    pub(super) async fn notification_available() -> bool {
        let Ok(connection) = connect_session().await else {
            return false;
        };
        let reply = tokio::time::timeout(
            Duration::from_secs(3),
            connection.call_method(
                Some("org.freedesktop.DBus"),
                "/org/freedesktop/DBus",
                Some("org.freedesktop.DBus"),
                "NameHasOwner",
                &"org.freedesktop.Notifications",
            ),
        )
        .await;
        match reply {
            Ok(Ok(reply)) => reply.body().deserialize::<bool>().unwrap_or(false),
            _ => false,
        }
    }

    pub(super) async fn notify(notification: &Notification) -> Result<()> {
        // notify-rust opens Connection::session internally. Require the exact
        // validated address set at the single-threaded CLI entry point;
        // never let the library choose an implicit or other-user bus.
        let address = session_bus_address()?;
        if std::env::var("DBUS_SESSION_BUS_ADDRESS").ok().as_deref() != Some(&address) {
            return Err(PlatformError::NotificationUnavailable(
                "Desktop session bus was not bound before runtime startup".into(),
            )
            .into());
        }
        tokio::time::timeout(
            Duration::from_secs(5),
            build_desktop_notification(notification).show_async(),
        )
        .await
        .map_err(|_| anyhow::anyhow!("timed out sending the notification"))?
        .map_err(map_notification_error)?;
        // No close/update/reused IDs: the library handle is not daemon-owner
        // scoped. A stale ID must never close another application's banner.
        Ok(())
    }

    fn map_notification_error(error: notify_rust::error::Error) -> anyhow::Error {
        // 4.17 exposes no Error::kind/source accessor. Preserve the library
        // error rather than guessing security categories from Display text.
        anyhow::Error::new(error).context("notify-rust notification delivery")
    }
}

#[cfg(target_os = "linux")]
use linux::notify as linux_notify;

// ---------------------------------------------------------------------------
// Windows implementations
// ---------------------------------------------------------------------------

#[cfg(windows)]
mod windows {
    use super::*;
    use windows_sys::Win32::Foundation::{
        CloseHandle, ERROR_NOT_ALL_ASSIGNED, GetLastError, HANDLE,
    };
    use windows_sys::Win32::Security::{
        AdjustTokenPrivileges, LUID_AND_ATTRIBUTES, LookupPrivilegeValueW, SE_PRIVILEGE_ENABLED,
        TOKEN_ADJUST_PRIVILEGES, TOKEN_PRIVILEGES, TOKEN_QUERY,
    };
    use windows_sys::Win32::System::RemoteDesktop::{
        ProcessIdToSessionId, WTSActive, WTSConnectState, WTSFreeMemory,
        WTSQuerySessionInformationW, WTSUserName,
    };
    use windows_sys::Win32::System::Shutdown::{
        InitiateSystemShutdownExW, SHTDN_REASON_FLAG_PLANNED, SHTDN_REASON_MAJOR_APPLICATION,
        SHTDN_REASON_MINOR_OTHER,
    };
    use windows_sys::Win32::System::Threading::{
        GetCurrentProcess, GetCurrentProcessId, OpenProcessToken,
    };

    pub(super) fn power(operation: PowerOperation) -> Result<()> {
        enable_shutdown_privilege()?;
        let reason =
            SHTDN_REASON_FLAG_PLANNED | SHTDN_REASON_MAJOR_APPLICATION | SHTDN_REASON_MINOR_OTHER;
        let ok = unsafe {
            InitiateSystemShutdownExW(
                std::ptr::null(),
                std::ptr::null(),
                0,
                0,
                i32::from(operation == PowerOperation::Restart),
                reason,
            )
        };
        if ok == 0 {
            let error = std::io::Error::last_os_error();
            if error.raw_os_error() == Some(1314) {
                return Err(PlatformError::PermissionDenied(
                    "the desktop user lacks SeShutdownPrivilege; review the local account policy"
                        .into(),
                )
                .into());
            }
            return Err(error).context("InitiateSystemShutdownExW failed");
        }
        Ok(())
    }

    fn enable_shutdown_privilege() -> Result<()> {
        let mut token: HANDLE = std::ptr::null_mut();
        let ok = unsafe {
            OpenProcessToken(
                GetCurrentProcess(),
                TOKEN_ADJUST_PRIVILEGES | TOKEN_QUERY,
                &mut token,
            )
        };
        if ok == 0 {
            return Err(std::io::Error::last_os_error()).context("OpenProcessToken failed");
        }
        if token.is_null() {
            return Err(anyhow::anyhow!("OpenProcessToken returned a null token"));
        }
        let mut luid = windows_sys::Win32::Foundation::LUID {
            LowPart: 0,
            HighPart: 0,
        };
        let privilege: Vec<u16> = "SeShutdownPrivilege\0".encode_utf16().collect();
        let lookup =
            unsafe { LookupPrivilegeValueW(std::ptr::null(), privilege.as_ptr(), &mut luid) };
        if lookup == 0 {
            let error = std::io::Error::last_os_error();
            unsafe {
                CloseHandle(token);
            }
            return Err(error).context("LookupPrivilegeValueW(SeShutdownPrivilege) failed");
        }
        let new_state = TOKEN_PRIVILEGES {
            PrivilegeCount: 1,
            Privileges: [LUID_AND_ATTRIBUTES {
                Luid: luid,
                Attributes: SE_PRIVILEGE_ENABLED,
            }],
        };
        let adjusted = unsafe {
            AdjustTokenPrivileges(
                token,
                0,
                &new_state,
                0,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            )
        };
        let last_error = unsafe { GetLastError() };
        unsafe {
            CloseHandle(token);
        }
        if adjusted == 0 {
            return Err(std::io::Error::last_os_error()).context("AdjustTokenPrivileges failed");
        }
        if last_error == ERROR_NOT_ALL_ASSIGNED {
            return Err(PlatformError::PermissionDenied(
                "SeShutdownPrivilege is not held by this process token; the service account policy must grant it"
                    .into(),
            )
            .into());
        }
        Ok(())
    }

    pub(super) fn require_desktop_session() -> Result<()> {
        own_interactive_session().map(|_| ())
    }

    pub(super) fn notification_readiness() -> Result<()> {
        require_desktop_session()?;
        windows_toast_identity::check().map_err(|_| PlatformError::NotificationUnavailable(
            "CloverLink.Agent current-user Toast identity missing, conflicting or unreadable; run `cloverlink start` or `cloverlink install` from that desktop account with notifications enabled".into()).into())
    }

    /// The process's own session ID. This deliberately does not enumerate or
    /// choose other users' sessions or allow a process in Session 0.
    fn own_interactive_session() -> Result<u32> {
        crate::windows_security::require_desktop_user()?;
        let mut session_id: u32 = 0;
        let ok = unsafe { ProcessIdToSessionId(GetCurrentProcessId(), &mut session_id) };
        if ok == 0 {
            return Err(std::io::Error::last_os_error()).context("ProcessIdToSessionId failed");
        }
        if session_id == 0 {
            return Err(PlatformError::NoUserSession.into());
        }
        match session_connect_state(session_id) {
            Some(state) if state == WTSActive => {}
            _ => return Err(PlatformError::NoUserSession.into()),
        }
        if session_user(session_id).is_none_or(|user| user.trim().is_empty()) {
            return Err(PlatformError::NoUserSession.into());
        }
        Ok(session_id)
    }

    fn session_connect_state(session_id: u32) -> Option<i32> {
        let mut buffer: *mut u16 = std::ptr::null_mut();
        let mut bytes: u32 = 0;
        let ok = unsafe {
            WTSQuerySessionInformationW(
                std::ptr::null_mut(),
                session_id,
                WTSConnectState,
                &mut buffer,
                &mut bytes,
            )
        };
        if ok == 0 || buffer.is_null() {
            if !buffer.is_null() {
                unsafe {
                    WTSFreeMemory(buffer.cast());
                }
            }
            return None;
        }
        let state = unsafe {
            let value = *(buffer as *const i32);
            WTSFreeMemory(buffer.cast());
            value
        };
        Some(state)
    }

    fn session_user(session_id: u32) -> Option<String> {
        let mut buffer: *mut u16 = std::ptr::null_mut();
        let mut bytes: u32 = 0;
        let ok = unsafe {
            WTSQuerySessionInformationW(
                std::ptr::null_mut(),
                session_id,
                WTSUserName,
                &mut buffer,
                &mut bytes,
            )
        };
        if ok == 0 || buffer.is_null() {
            if !buffer.is_null() {
                unsafe {
                    WTSFreeMemory(buffer.cast());
                }
            }
            return None;
        }
        let units = (bytes as usize) / 2;
        let name = unsafe {
            let slice = std::slice::from_raw_parts(buffer, units);
            let len = slice.iter().position(|unit| *unit == 0).unwrap_or(units);
            let value = String::from_utf16_lossy(&slice[..len]);
            WTSFreeMemory(buffer.cast());
            value
        };
        Some(name)
    }

    pub(super) fn notify(notification: &Notification) -> Result<()> {
        notification_readiness()?;
        build_desktop_notification(notification)
            .show()
            .context("notify-rust Windows toast delivery (CloverLink.Agent AUMID required)")?;
        Ok(())
    }
}

#[cfg(windows)]
use windows::notify as windows_notify;

#[cfg(all(test, target_os = "linux"))]
#[path = "notification_tests.rs"]
mod notification_tests;

#[cfg(test)]
mod tests {
    #[test]
    fn notification_diagnostics_never_echo_library_content() {
        let error = anyhow::anyhow!("daemon echoed secret title and secret body");
        let message = super::notification_error_description(&error);
        assert!(!message.contains("secret title"));
        assert!(!message.contains("secret body"));
        assert!(message.contains("notification_submission_failed"));
        assert!(message.contains("not confirmed"));
    }

    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct MockPower {
        calls: AtomicUsize,
        fail: bool,
    }

    impl PowerBackend for MockPower {
        fn request(&self, _operation: PowerOperation) -> BoxFuture<'_, Result<()>> {
            Box::pin(async move {
                self.calls.fetch_add(1, Ordering::SeqCst);
                if self.fail {
                    Err(anyhow::anyhow!("injected power failure"))
                } else {
                    Ok(())
                }
            })
        }
    }

    #[tokio::test]
    async fn mock_restart_is_inert_and_skips_backend() {
        let backend = MockPower {
            calls: AtomicUsize::new(0),
            fail: true,
        };
        power_with(PowerOperation::Restart, true, &backend)
            .await
            .unwrap();
        assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn injected_power_failure_propagates() {
        let backend = MockPower {
            calls: AtomicUsize::new(0),
            fail: true,
        };
        let error = power_with(PowerOperation::Restart, false, &backend)
            .await
            .unwrap_err();
        assert!(format!("{error:#}").contains("injected power failure"));
        assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn injected_power_success_is_reported() {
        let backend = MockPower {
            calls: AtomicUsize::new(0),
            fail: false,
        };
        power_with(PowerOperation::Restart, false, &backend)
            .await
            .unwrap();
        assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
    }

    struct FailingNotifier {
        calls: AtomicUsize,
    }

    #[tokio::test]
    async fn notification_styles_and_identical_content_are_not_deduplicated() {
        struct Recorder(std::sync::Mutex<Vec<Notification>>);
        impl NotificationBackend for Recorder {
            fn notify<'a>(&'a self, notification: &'a Notification) -> BoxFuture<'a, Result<()>> {
                Box::pin(async move {
                    self.0.lock().unwrap().push(notification.clone());
                    Ok(())
                })
            }
        }
        let recorder = Recorder(std::sync::Mutex::new(Vec::new()));
        for _ in 0..2 {
            notify_with(&recorder, "title", "identical body")
                .await
                .unwrap();
        }
        notify_with_style(
            &recorder,
            "title",
            "shutdown failure",
            NotificationStyle::Warning,
        )
        .await
        .unwrap();
        let notices = recorder.0.lock().unwrap();
        assert_eq!(notices.len(), 3);
        assert_eq!(notices[0], notices[1]);
        assert_eq!(notices[0].style, NotificationStyle::Information);
        assert_eq!(notices[2].style, NotificationStyle::Warning);
    }

    impl NotificationBackend for FailingNotifier {
        fn notify<'a>(&'a self, _notification: &'a Notification) -> BoxFuture<'a, Result<()>> {
            Box::pin(async move {
                self.calls.fetch_add(1, Ordering::SeqCst);
                Err(anyhow::anyhow!("injected notification failure"))
            })
        }
    }

    #[tokio::test]
    async fn notification_validation_rejects_bad_text() {
        let notifier = FailingNotifier {
            calls: AtomicUsize::new(0),
        };
        for (title, message) in [
            ("", "body"),
            ("  ", "body"),
            ("title", ""),
            ("title", "bad\0text"),
            ("title", "bad\u{7f}text"),
        ] {
            assert!(notify_with(&notifier, title, message).await.is_err());
        }
        assert_eq!(notifier.calls.load(Ordering::SeqCst), 0);
        let too_long = "x".repeat(MAX_NOTIFICATION_TITLE_BYTES + 1);
        assert!(notify_with(&notifier, &too_long, "body").await.is_err());
    }

    #[tokio::test]
    async fn injected_notification_failure_propagates() {
        let notifier = FailingNotifier {
            calls: AtomicUsize::new(0),
        };
        let error = notify_with(&notifier, "title", "body").await.unwrap_err();
        assert!(format!("{error:#}").contains("injected notification failure"));
        assert_eq!(notifier.calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn session_selection_accepts_only_current_uid_bus() {
        let expected = "unix:path=/run/user/1000/bus";
        assert_eq!(
            linux::select_current_uid_bus(Some(expected.into()), 1000, |_| true).unwrap(),
            expected
        );
        assert_eq!(
            linux::select_current_uid_bus(Some(format!("{expected},guid=abc")), 1000, |_| true)
                .unwrap(),
            format!("{expected},guid=abc")
        );
        // Explicitly reject another user's bus, even if it exists.
        assert!(
            linux::select_current_uid_bus(
                Some("unix:path=/run/user/1001/bus".into()),
                1000,
                |_| true
            )
            .is_err()
        );
        assert!(
            linux::select_current_uid_bus(Some("unix:path=/tmp/other-bus".into()), 1000, |_| true)
                .is_err()
        );
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn session_selection_without_a_session_is_explicit_error() {
        let error = linux::select_current_uid_bus(None, 1000, |_| false).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("no active interactive user session")
        );
        assert!(linux::select_current_uid_bus(None, 0, |_| true).is_err());
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn session_selection_uses_standard_current_uid_bus() {
        assert_eq!(
            linux::select_current_uid_bus(None, 1000, |_| true).unwrap(),
            "unix:path=/run/user/1000/bus"
        );
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn session_selection_rejects_fallback_transports_and_parameter_overrides() {
        let expected = "unix:path=/run/user/1000/bus";
        for suffix in [
            ";unix:path=/run/user/1001/bus",
            ",path=/run/user/1001/bus",
            ",guid=abc;unix:path=/tmp/other",
            ",guid=",
            ",guid=not-hex",
            ",abstract=other",
        ] {
            assert!(
                linux::select_current_uid_bus(Some(format!("{expected}{suffix}")), 1000, |_| true)
                    .is_err()
            );
        }
    }

    #[test]
    #[cfg(windows)]
    fn windows_builder_uses_own_identity_and_library_platform_options() {
        for (style, sound) in [
            (NotificationStyle::Information, "Default"),
            (NotificationStyle::Message, "IM"),
            (NotificationStyle::Warning, "Mail"),
            (NotificationStyle::Error, "Reminder"),
        ] {
            let mut notice = validate_notification("title", "body").unwrap();
            notice.style = style;
            let desktop = build_desktop_notification(&notice);
            assert_eq!(desktop.appname, "CloverLink");
            assert_eq!(desktop.summary, "title");
            assert_eq!(desktop.body, "body");
            assert!(desktop.icon.is_empty());
            let debug = format!("{desktop:?}");
            assert!(debug.contains("CloverLink.Agent"));
            assert!(!debug.contains("PowerShell"));
            assert!(debug.contains(&format!("sound_name: Some({sound:?})")));
            assert_eq!(i32::from(desktop.timeout), 5_000);
            assert!(debug.contains("urgency: None"));
        }
    }

    #[test]
    fn notification_limits_and_newlines() {
        assert!(validate_notification("title", "line 1\nline 2").is_ok());
        assert!(validate_notification("title\twith tab", "body").is_ok());
        assert!(
            validate_notification("title", &"x".repeat(MAX_NOTIFICATION_BODY_BYTES + 1)).is_err()
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn effective_shutdown_requires_config_and_unprompted_logind_permission() {
        let mut state = ShutdownAuthorization {
            checked_in_running_agent: true,
            enabled: Some(true),
            mock: Some(false),
            logind: LogindPowerPolicy::Allowed,
            authorized: None,
        };
        for (raw, allowed) in [
            ("yes", Some(true)),
            ("challenge", Some(false)),
            ("no", Some(false)),
            ("na", Some(false)),
            ("unexpected", None),
        ] {
            state.logind = LogindPowerPolicy::from_answer(raw);
            assert_eq!(state.effective_authorization(), allowed);
        }
        state.logind = LogindPowerPolicy::Allowed;
        state.enabled = Some(false);
        assert_eq!(state.effective_authorization(), Some(false));
        state.enabled = Some(true);
        state.mock = Some(true);
        assert_eq!(state.effective_authorization(), Some(false));
        state.mock = Some(false);
        state.enabled = None;
        assert_eq!(state.effective_authorization(), None);
    }

    #[test]
    fn notification_validation_accepts_utf8() {
        let notification = validate_notification("提醒", "系统将在 60 秒后关机").unwrap();
        assert_eq!(notification.title, "提醒");
    }

    #[test]
    fn arc_mock_notifier_is_send_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<Arc<FailingNotifier>>();
    }
}
