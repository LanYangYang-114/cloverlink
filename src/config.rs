use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use std::{
    fs,
    path::{Path, PathBuf},
};

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub device: Device,
    pub mqtt: Mqtt,
    pub discovery: Discovery,
    pub shutdown: Shutdown,
    pub notifications: Notifications,
    pub logging: Logging,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Device {
    pub name: String,
    pub id: Option<String>,
    #[serde(skip)]
    pub data_dir: PathBuf,
    // Parse earlier configuration files without using their storage location.
    #[serde(rename = "data_dir", skip_serializing)]
    _legacy_data_dir: Option<PathBuf>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Mqtt {
    pub host: String,
    pub port: u16,
    pub username: Option<String>,
    // Deliberately not serializable: configuration dumps must never expose it.
    // Config/Mqtt intentionally do not implement Debug for the same reason.
    #[serde(skip_serializing)]
    pub password: Option<String>,
    pub password_file: Option<PathBuf>,
    pub tls: bool,
    pub ca_file: Option<PathBuf>,
    pub keep_alive_secs: u64,
    pub prefix: String,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Discovery {
    pub enabled: bool,
    pub prefix: String,
    pub birth_topic: String,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Shutdown {
    pub enabled: bool,
    pub restart_enabled: bool,
    pub mock: bool,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Notifications {
    pub enabled: bool,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Logging {
    pub level: String,
}
impl Default for Logging {
    fn default() -> Self {
        Self {
            level: "info".into(),
        }
    }
}

fn device_name_from_hostname(hostname: Option<&std::ffi::OsStr>) -> String {
    let name = hostname.and_then(std::ffi::OsStr::to_str).map(str::trim);
    match name {
        Some(name)
            if !name.is_empty() && name.len() <= 128 && !name.chars().any(char::is_control) =>
        {
            name.to_owned()
        }
        _ => "CloverLink".into(),
    }
}

fn default_device_name() -> String {
    device_name_from_hostname(hostname::get().ok().as_deref())
}

impl Default for Device {
    fn default() -> Self {
        Self {
            name: default_device_name(),
            id: None,
            data_dir: PathBuf::new(),
            _legacy_data_dir: None,
        }
    }
}
impl Default for Mqtt {
    fn default() -> Self {
        Self {
            host: "localhost".into(),
            port: 1883,
            username: None,
            password: None,
            password_file: None,
            tls: false,
            ca_file: None,
            keep_alive_secs: 20,
            prefix: "cloverlink".into(),
        }
    }
}
impl Default for Discovery {
    fn default() -> Self {
        Self {
            enabled: true,
            prefix: "homeassistant".into(),
            birth_topic: "homeassistant/status".into(),
        }
    }
}
impl Default for Shutdown {
    fn default() -> Self {
        Self {
            enabled: false,
            restart_enabled: false,
            mock: true,
        }
    }
}
impl Default for Notifications {
    fn default() -> Self {
        Self { enabled: true }
    }
}
pub fn executable_dir() -> Result<PathBuf> {
    let exe = std::env::current_exe().context("cannot determine executable location")?;
    let exe = exe
        .canonicalize()
        .context("cannot resolve executable location")?;
    Ok(exe
        .parent()
        .context("executable has no parent directory")?
        .to_path_buf())
}

pub fn valid_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
}
fn valid_topic(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && !value.contains(['#', '+', '\0'])
        && !value.starts_with('/')
        && !value.ends_with('/')
}
impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        Self::load_in(path, &executable_dir()?)
    }

    fn load_in(path: &Path, data_dir: &Path) -> Result<Self> {
        let text = fs::read_to_string(path).context("cannot read configuration")?;
        // TOML's Display includes the source line, which might contain a mistakenly
        // inlined password. Never echo configuration source into diagnostics.
        let mut config: Self = toml::from_str(&text).map_err(|error: toml::de::Error| {
            let line=error.span().map(|span|text[..span.start].bytes().filter(|b|*b==b'\n').count()+1).unwrap_or(1);
            anyhow::anyhow!("invalid configuration near line {line}; check field names and types (source suppressed)")
        })?;
        let path = path.canonicalize()?;
        let parent = path
            .parent()
            .context("configuration has no parent directory")?;
        config.device.data_dir = data_dir.to_path_buf();
        for file in [&mut config.mqtt.password_file, &mut config.mqtt.ca_file]
            .into_iter()
            .flatten()
        {
            if file.is_relative() {
                *file = parent.join(&*file);
            }
        }
        config.validate()?;
        Ok(config)
    }
    pub fn validate(&self) -> Result<()> {
        if !["off", "error", "warn", "info", "debug", "trace"]
            .contains(&self.logging.level.as_str())
        {
            bail!("logging.level must be off/error/warn/info/debug/trace");
        }
        if self.device.name.trim().is_empty() || self.device.name.len() > 128 {
            bail!("device.name must contain 1..128 bytes");
        }
        if self.device.id.as_deref().is_some_and(|id| !valid_id(id)) {
            bail!("invalid device.id");
        }
        if self.mqtt.host.is_empty() || self.mqtt.host.contains(['/', '\0']) || self.mqtt.port == 0
        {
            bail!("invalid MQTT host or port");
        }
        if !(5..=300).contains(&self.mqtt.keep_alive_secs) {
            bail!("mqtt.keep_alive_secs must be 5..300");
        }
        if !valid_topic(&self.mqtt.prefix)
            || !valid_topic(&self.discovery.prefix)
            || !valid_topic(&self.discovery.birth_topic)
        {
            bail!("invalid MQTT topic prefix/birth topic");
        }
        if self.mqtt.password.is_some() && self.mqtt.password_file.is_some() {
            bail!("mqtt.password and mqtt.password_file are mutually exclusive");
        }
        if (self.mqtt.password.is_some() || self.mqtt.password_file.is_some())
            && self.mqtt.username.is_none()
        {
            bail!("mqtt.password/password_file requires username");
        }
        if self.mqtt.ca_file.is_some() && !self.mqtt.tls {
            bail!("ca_file requires TLS");
        }
        Ok(())
    }
    pub fn password(&self) -> Result<Option<String>> {
        self.validate()?;
        if let Some(password) = &self.mqtt.password {
            return Ok(Some(password.clone()));
        }
        self.mqtt
            .password_file
            .as_ref()
            .map(|p| {
                check_password_file(p)?;
                let value = fs::read_to_string(p).context("cannot read MQTT password file")?;
                Ok(value.trim_end_matches(['\r', '\n']).to_owned())
            })
            .transpose()
    }
}
fn check_password_file(path: &Path) -> Result<()> {
    let metadata = fs::symlink_metadata(path).context("cannot inspect MQTT password file")?;
    if !metadata.file_type().is_file() {
        bail!("MQTT password file must be a regular file");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn default_valid() {
        Config::default().validate().unwrap();
    }
    #[test]
    fn inline_password_is_read_exactly_but_never_serialized() {
        let marker = "fictional-secret-password";
        let mut config: Config = toml::from_str(&format!(
            "[mqtt]\nusername = 'test-user'\npassword = '{marker}'\n"
        ))
        .unwrap();
        config.validate().unwrap();
        assert!(config.password().unwrap().as_deref() == Some(marker));
        assert!(!toml::to_string(&config).unwrap().contains(marker));
        assert!(!serde_json::to_string(&config).unwrap().contains(marker));
        config.mqtt.password = Some("  fictional-secret\r\n".into());
        assert!(config.password().unwrap().as_deref() == Some("  fictional-secret\r\n"));
        config.mqtt.password = Some(String::new());
        assert!(config.password().unwrap().as_deref() == Some(""));
    }

    #[test]
    fn credential_sources_require_username_and_reject_conflicts_without_echoing() {
        let mut config = Config::default();
        let marker = "fictional-secret-password";
        config.mqtt.password = Some(marker.into());
        let error = config.validate().unwrap_err().to_string();
        assert!(error.contains("requires username"));
        assert!(!error.contains(marker));
        config.mqtt.username = Some("test-user".into());
        config.mqtt.password_file = Some("missing-password-file".into());
        let error = config.password().unwrap_err().to_string();
        assert!(error.contains("mutually exclusive"));
        assert!(!error.contains(marker));
    }

    #[test]
    fn password_and_legacy_data_dir_load_without_directory_acl_checks() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("cloverlink.toml");
        fs::write(&path, "[device]\ndata_dir = 'legacy'\n[mqtt]\nusername = 'test-user'\npassword = 'fictional-secret-password'\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
        }
        let runtime = directory.path().join("runtime");
        let config = Config::load_in(&path, &runtime).unwrap();
        assert_eq!(config.device.data_dir, runtime);
        assert!(config.password().unwrap().as_deref() == Some("fictional-secret-password"));
        assert!(!toml::to_string(&config).unwrap().contains("data_dir"));
        assert!(!runtime.exists());
        assert!(!directory.path().join("legacy").exists());
    }

    #[test]
    fn bundled_template_has_no_credentials_and_loads() {
        let config: Config = toml::from_str(include_str!("../cloverlink.toml")).unwrap();
        config.validate().unwrap();
        assert!(config.mqtt.username.is_none());
        assert!(config.password().unwrap().is_none());
    }

    #[test]
    fn inline_password_parse_errors_suppress_source() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("cloverlink.toml");
        fs::write(&path, "[mqtt]\npassword = ['fictional-secret-password']\n").unwrap();
        let error = match Config::load(&path) {
            Ok(_) => panic!("invalid password type must fail"),
            Err(error) => format!("{error:#}"),
        };
        assert!(error.contains("source suppressed"));
        assert!(!error.contains("fictional-secret-password"));
    }

    #[test]
    fn legacy_password_file_can_be_read_with_inherited_permissions() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("password");
        fs::write(&path, "fictional-legacy-secret\r\n").unwrap();
        let mut config = Config::default();
        config.mqtt.username = Some("test-user".into());
        config.mqtt.password_file = Some(path);
        assert!(config.password().unwrap().as_deref() == Some("fictional-legacy-secret"));
        config.mqtt.password_file = Some(directory.path().to_path_buf());
        assert!(config.password().is_err());
    }
    #[test]
    fn device_name_defaults_to_system_hostname_and_allows_override() {
        let default: Config = toml::from_str("[device]\n").unwrap();
        assert_eq!(default.device.name, default_device_name());
        let custom: Config = toml::from_str("[device]\nname = 'Office PC'\n").unwrap();
        assert_eq!(custom.device.name, "Office PC");
        assert_eq!(custom.device.id, None);
        custom.validate().unwrap();
    }
    #[test]
    fn unusable_hostname_has_safe_fallback() {
        use std::ffi::OsStr;
        assert_eq!(
            device_name_from_hostname(Some(OsStr::new(" workstation "))),
            "workstation"
        );
        for value in [
            None,
            Some(OsStr::new("")),
            Some(OsStr::new("\n")),
            Some(OsStr::new("bad\0host")),
            Some(OsStr::new("bad\nhost")),
        ] {
            assert_eq!(device_name_from_hostname(value), "CloverLink");
        }
        assert_eq!(
            device_name_from_hostname(Some(OsStr::new(&"x".repeat(129)))),
            "CloverLink"
        );
    }
    #[test]
    fn logging_levels_are_bounded_and_default_is_serialized() {
        let mut config = Config::default();
        assert!(
            toml::to_string(&config)
                .unwrap()
                .contains("level = \"info\"")
        );
        for level in ["off", "error", "warn", "info", "debug", "trace"] {
            config.logging.level = level.into();
            config.validate().unwrap();
        }
        config.logging.level = "info,payload=trace".into();
        assert!(config.validate().is_err());
    }
    #[test]
    fn rejects_topics_and_ids() {
        let mut c = Config::default();
        c.device.id = Some("../../x".into());
        assert!(c.validate().is_err());
        c.device.id = None;
        c.mqtt.prefix = "a/#".into();
        assert!(c.validate().is_err());
    }
    #[test]
    fn unknown_fields_rejected() {
        assert!(toml::from_str::<Config>("typo = true").is_err());
    }
}
