//! First-run configuration: no credential arguments, logs, or overwrites.
use anyhow::{Context, Result, bail};
use cloverlink::{config::Config, identity};
use std::{
    io::{self, IsTerminal, Write},
    path::Path,
};

pub fn ask() -> Result<Config> {
    if !io::stdin().is_terminal() || !io::stderr().is_terminal() {
        bail!(
            "configuration not found; run CloverLink from a desktop terminal for setup, or provide an existing TOML file with `--config`"
        );
    }
    let mut config = Config::default();
    config.mqtt.host = prompt("MQTT broker host", Some("localhost"))?;
    config.mqtt.tls = match prompt("Use TLS? (yes/no)", Some("yes"))?
        .to_ascii_lowercase()
        .as_str()
    {
        "yes" | "y" => true,
        "no" | "n" => false,
        _ => bail!("expected yes or no"),
    };
    let default_port = if config.mqtt.tls { "8883" } else { "1883" };
    config.mqtt.port = prompt("MQTT port", Some(default_port))?
        .parse()
        .context("invalid MQTT port")?;
    if config.mqtt.tls {
        let ca = prompt(
            "Trusted CA PEM path (empty for default trusted roots)",
            None,
        )?;
        if !ca.is_empty() {
            config.mqtt.ca_file = Some(
                std::path::PathBuf::from(ca)
                    .canonicalize()
                    .context("cannot open CA file")?,
            );
        }
    }
    let name = prompt("MQTT username (empty for anonymous)", None)?;
    if !name.is_empty() {
        config.mqtt.username = Some(name);
        config.mqtt.password = Some(rpassword::prompt_password("MQTT password (hidden): ")?);
    }
    config.validate()?;
    Ok(config)
}

fn prompt(label: &str, default: Option<&str>) -> Result<String> {
    match default {
        Some(default) => eprint!("{label} [{default}]: "),
        None => eprint!("{label}: "),
    }
    io::stderr().flush()?;
    let mut line = String::new();
    if io::stdin().read_line(&mut line)? == 0 {
        bail!("setup cancelled before configuration was written");
    }
    let text = line.trim();
    Ok(if text.is_empty() {
        default.unwrap_or_default()
    } else {
        text
    }
    .into())
}

pub fn save(path: &Path, config: &Config) -> Result<()> {
    let mut text = toml::to_string_pretty(config)?;
    if let Some(password) = &config.mqtt.password {
        // Ordinary Config serialization deliberately omits passwords. Only
        // this configuration writer adds the secret, using TOML string escaping.
        let mut document: toml::Table = toml::from_str(&text)?;
        document
            .get_mut("mqtt")
            .and_then(toml::Value::as_table_mut)
            .context("missing MQTT table")?
            .insert("password".into(), toml::Value::String(password.clone()));
        text = toml::to_string_pretty(&document)
            .map_err(|_| anyhow::anyhow!("cannot encode configuration"))?;
    }
    if let Some(dir) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        identity::ensure_dir(dir)?;
    }
    let mut file = identity::create_private(path)
        .with_context(|| format!("cannot create configuration at {} (the folder must be writable and the file must not already exist)", path.display()))?;
    file.write_all(text.as_bytes())?;
    file.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn setup_preserves_escaped_password_and_never_overwrites() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("cloverlink.toml");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(tmp.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let mut config = Config::default();
        config.mqtt.username = Some("user".into());
        config.mqtt.password = Some("test only: \"'\\\t\n🟩".into());
        save(&path, &config).unwrap();
        assert_eq!(
            Config::load(&path).unwrap().mqtt.password,
            config.mqtt.password
        );
        assert!(save(&path, &Config::default()).is_err());
        assert_eq!(
            Config::load(&path).unwrap().mqtt.password,
            config.mqtt.password
        );
    }
}
