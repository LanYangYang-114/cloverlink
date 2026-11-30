//! Current-user desktop login registration. No service manager or elevation.
use anyhow::{Context, Result, bail};
use serde::Serialize;
#[cfg(any(target_os = "linux", test))]
use std::fs;
use std::{
    io::Write,
    path::{Path, PathBuf},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Registration {
    NotInstalled,
    Installed,
    ConflictingEntry,
}

pub fn status(config: &Path) -> Result<Registration> {
    let (exe, config) = paths(config)?;
    native::status(&exe, &config)
}

pub fn install(config: &Path) -> Result<()> {
    let (exe, config) = paths(config)?;
    native::install(&exe, &config)
}

/// Backup the exact managed launcher before deleting it, never touch an unknown entry.
pub fn uninstall(config: &Path) -> Result<Option<PathBuf>> {
    let (exe, config) = paths(config)?;
    native::uninstall(&exe, &config)
}

fn paths(config: &Path) -> Result<(PathBuf, PathBuf)> {
    let exe = std::env::current_exe()?.canonicalize()?;
    // Status and removal must not need a readable TOML file. Canonicalize the
    // nearest existing directory so the same path works after a file is removed.
    Ok((exe, resolve_path(&std::path::absolute(config)?)?))
}

fn resolve_path(path: &Path) -> Result<PathBuf> {
    match path.canonicalize() {
        Ok(path) => Ok(path),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let basename = path
                .file_name()
                .context("configuration path has no file name")?;
            let parent = path.parent().context("configuration path has no parent")?;
            Ok(resolve_path(parent)?.join(basename))
        }
        Err(error) => Err(error).context("cannot resolve configuration path"),
    }
}

fn backup(dir: &Path, suffix: &str, bytes: &[u8]) -> Result<PathBuf> {
    let path = dir.join(format!(
        "cloverlink-startup-{}.{}",
        uuid::Uuid::new_v4(),
        suffix
    ));
    let mut file = cloverlink::identity::create_private(&path)
        .with_context(|| format!("cannot create startup backup at {}", path.display()))?;
    file.write_all(bytes)?;
    file.sync_all()?;
    Ok(path)
}

#[cfg(any(target_os = "linux", test))]
fn desktop_command(exe: &str, config: &str) -> Result<String> {
    fn argument(path: &str) -> Result<String> {
        // Field-code expansion inside quoted arguments is undefined. Fail
        // closed rather than emitting a launcher that might change the path.
        if path.contains('%') || path.chars().any(char::is_control) {
            bail!("desktop startup paths must not contain percent or control characters");
        }
        let mut value = String::from("\"");
        for ch in path.chars() {
            if ['\\', '"', '$', '`'].contains(&ch) {
                value.push_str("\\\\");
            }
            if ch == '\\' {
                value.push('\\');
            }
            value.push(ch);
        }
        value.push('"');
        Ok(value)
    }
    if exe.contains('=') {
        bail!("desktop startup executable path must not contain an equal sign");
    }
    Ok(format!(
        "{} --config {} session",
        argument(exe)?,
        argument(config)?
    ))
}

#[cfg(any(target_os = "linux", test))]
fn file_status(path: &Path, expected: &[u8]) -> Result<Registration> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(Registration::NotInstalled);
        }
        Err(error) => return Err(error).context("cannot inspect desktop startup entry"),
    };
    if !metadata.file_type().is_file() || metadata.len() != expected.len() as u64 {
        return Ok(Registration::ConflictingEntry);
    }
    Ok(if fs::read(path)? == expected {
        Registration::Installed
    } else {
        Registration::ConflictingEntry
    })
}

#[cfg(any(target_os = "linux", test))]
fn create_entry(path: &Path, entry: &[u8]) -> Result<()> {
    use std::io::ErrorKind;
    match cloverlink::identity::create_private(path) {
        Ok(mut file) => {
            file.write_all(entry)?;
            file.sync_all()?;
            Ok(())
        }
        Err(error)
            if error
                .downcast_ref::<std::io::Error>()
                .is_some_and(|e| e.kind() == ErrorKind::AlreadyExists) =>
        {
            if file_status(path, entry)? != Registration::Installed {
                bail!("a different desktop startup entry exists; nothing was overwritten");
            }
            Ok(())
        }
        Err(error) => Err(error),
    }
}

#[cfg(any(target_os = "linux", test))]
fn remove_entry(path: &Path, entry: &[u8], dir: &Path) -> Result<Option<PathBuf>> {
    match file_status(path, entry)? {
        Registration::NotInstalled => return Ok(None),
        Registration::ConflictingEntry => {
            bail!("a different desktop startup entry exists; nothing was removed")
        }
        Registration::Installed => {}
    }
    let saved = backup(dir, "desktop.bak", entry)?;
    if file_status(path, entry)? != Registration::Installed {
        bail!("desktop startup entry changed after backup; nothing was removed");
    }
    fs::remove_file(path).context("could not remove the desktop startup entry; backup retained")?;
    Ok(Some(saved))
}

#[cfg(target_os = "linux")]
mod native {
    use super::*;

    fn entry(exe: &Path, config: &Path) -> Result<(PathBuf, String)> {
        let path = directories::BaseDirs::new()
            .context("current user configuration directory is unavailable")?
            .config_dir()
            .join("autostart/cloverlink.desktop");
        let exec = desktop_command(
            exe.to_str()
                .context("executable path must be UTF-8 for desktop startup")?,
            config
                .to_str()
                .context("configuration path must be UTF-8 for desktop startup")?,
        )?;
        Ok((
            path,
            format!(
                "[Desktop Entry]\nType=Application\nName=CloverLink\nExec={exec}\nTerminal=false\n"
            ),
        ))
    }
    pub(super) fn status(exe: &Path, config: &Path) -> Result<Registration> {
        let (path, contents) = entry(exe, config)?;
        file_status(&path, contents.as_bytes())
    }
    pub(super) fn install(exe: &Path, config: &Path) -> Result<()> {
        let (path, contents) = entry(exe, config)?;
        fs::create_dir_all(path.parent().context("invalid autostart path")?)?;
        create_entry(&path, contents.as_bytes())
    }
    pub(super) fn uninstall(exe: &Path, config: &Path) -> Result<Option<PathBuf>> {
        let (path, contents) = entry(exe, config)?;
        remove_entry(
            &path,
            contents.as_bytes(),
            exe.parent().context("executable has no parent directory")?,
        )
    }
}

#[cfg(any(windows, test))]
fn windows_command(exe: &str, config: &str) -> Result<Vec<u16>> {
    fn path(path: &str) -> Result<&str> {
        let path = path.strip_prefix(r"\\?\").unwrap_or(path);
        if path.contains(['"', '%']) || path.chars().any(char::is_control) || path.ends_with('\\') {
            bail!("desktop startup paths cannot be represented safely in the Windows Run key");
        }
        if !path.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
            || path.as_bytes().get(1..3) != Some(b":\\")
        {
            bail!("Windows desktop startup requires local drive paths");
        }
        Ok(path)
    }
    let cmd = format!("\"{}\" --config \"{}\" session", path(exe)?, path(config)?);
    let mut units: Vec<u16> = cmd.encode_utf16().collect();
    if units.len() >= 260 {
        bail!(
            "Windows desktop startup command is too long; use shorter executable/configuration paths"
        );
    }
    units.push(0);
    Ok(units)
}

#[cfg(any(windows, test))]
fn matching_value(expected: &[u16], size: u32, actual: &[u16]) -> bool {
    size as usize == std::mem::size_of_val(expected) && actual.starts_with(expected)
}

#[cfg(windows)]
mod native {
    use super::*;
    use std::{
        io,
        ptr::{null, null_mut},
    };
    use windows_sys::Win32::{
        Foundation::{ERROR_FILE_NOT_FOUND, ERROR_MORE_DATA, ERROR_SUCCESS},
        System::Registry::{
            HKEY, HKEY_CURRENT_USER, KEY_QUERY_VALUE, KEY_SET_VALUE, REG_SZ, RegCloseKey,
            RegCreateKeyExW, RegDeleteValueW, RegOpenKeyExW, RegQueryValueExW, RegSetValueExW,
        },
    };
    const RUN_PATH: &str = r"Software\Microsoft\Windows\CurrentVersion\Run";
    struct Key(HKEY);
    impl Drop for Key {
        fn drop(&mut self) {
            // SAFETY: this is an owned live registry handle.
            unsafe { RegCloseKey(self.0) };
        }
    }
    fn checked(code: u32) -> Result<()> {
        if code != ERROR_SUCCESS {
            return Err(io::Error::from_raw_os_error(code as i32)).context("current-user Run key");
        }
        Ok(())
    }
    fn wide(s: &str) -> Vec<u16> {
        s.encode_utf16().chain(Some(0)).collect()
    }
    fn command(exe: &Path, config: &Path) -> Result<Vec<u16>> {
        windows_command(
            exe.to_str().context("invalid executable path")?,
            config.to_str().context("invalid configuration path")?,
        )
    }
    fn open(write: bool, create: bool) -> Result<Option<Key>> {
        let path = wide(RUN_PATH);
        let mut handle = null_mut();
        let access = KEY_QUERY_VALUE | if write { KEY_SET_VALUE } else { 0 };
        // SAFETY: fixed NUL-terminated HKCU path, valid outputs; no ACL changes.
        let code = unsafe {
            if create {
                RegCreateKeyExW(
                    HKEY_CURRENT_USER,
                    path.as_ptr(),
                    0,
                    null(),
                    0,
                    access,
                    null(),
                    &mut handle,
                    null_mut(),
                )
            } else {
                RegOpenKeyExW(HKEY_CURRENT_USER, path.as_ptr(), 0, access, &mut handle)
            }
        };
        if !create && code == ERROR_FILE_NOT_FOUND {
            return Ok(None);
        }
        checked(code)?;
        Ok(Some(Key(handle)))
    }
    fn read(key: &Key, expected: &[u16]) -> Result<Registration> {
        let name = wide("CloverLink");
        let mut actual = [0u16; 260];
        let mut size = std::mem::size_of_val(&actual) as u32;
        let mut kind = 0;
        // SAFETY: live key and valid input/output buffers sized by `size`.
        let code = unsafe {
            RegQueryValueExW(
                key.0,
                name.as_ptr(),
                null(),
                &mut kind,
                actual.as_mut_ptr().cast(),
                &mut size,
            )
        };
        match code {
            ERROR_FILE_NOT_FOUND => Ok(Registration::NotInstalled),
            ERROR_SUCCESS if kind == REG_SZ && matching_value(expected, size, &actual) => {
                Ok(Registration::Installed)
            }
            ERROR_SUCCESS | ERROR_MORE_DATA => Ok(Registration::ConflictingEntry),
            _ => {
                checked(code)?;
                unreachable!()
            }
        }
    }
    pub(super) fn status(exe: &Path, config: &Path) -> Result<Registration> {
        let Some(key) = open(false, false)? else {
            return Ok(Registration::NotInstalled);
        };
        read(&key, &command(exe, config)?)
    }
    pub(super) fn install(exe: &Path, config: &Path) -> Result<()> {
        let command = command(exe, config)?;
        let key = open(true, true)?.context("cannot open current-user Run key")?;
        match read(&key, &command)? {
            Registration::Installed => Ok(()),
            Registration::ConflictingEntry => {
                bail!("a different CloverLink Run value exists; nothing was overwritten")
            }
            Registration::NotInstalled => {
                let name = wide("CloverLink");
                // SAFETY: live key, NUL-terminated value name and command buffer.
                checked(unsafe {
                    RegSetValueExW(
                        key.0,
                        name.as_ptr(),
                        0,
                        REG_SZ,
                        command.as_ptr().cast(),
                        std::mem::size_of_val(command.as_slice()) as u32,
                    )
                })
            }
        }
    }
    pub(super) fn uninstall(exe: &Path, config: &Path) -> Result<Option<PathBuf>> {
        let Some(key) = open(true, false)? else {
            return Ok(None);
        };
        let command = command(exe, config)?;
        match read(&key, &command)? {
            Registration::NotInstalled => return Ok(None),
            Registration::ConflictingEntry => {
                bail!("a different CloverLink Run value exists; nothing was removed")
            }
            Registration::Installed => {}
        }
        let text = String::from_utf16(&command[..command.len() - 1])?;
        let saved = backup(
            exe.parent().context("executable has no parent directory")?,
            "run.txt",
            text.as_bytes(),
        )?;
        if read(&key, &command)? != Registration::Installed {
            bail!("CloverLink Run value changed after backup; nothing was removed");
        }
        let name = wide("CloverLink");
        // SAFETY: live key; only the previously checked fixed value is removed.
        checked(unsafe { RegDeleteValueW(key.0, name.as_ptr()) })
            .context("startup backup retained")?;
        Ok(Some(saved))
    }
}

#[cfg(not(any(target_os = "linux", windows)))]
mod native {
    use super::*;
    pub(super) fn status(_: &Path, _: &Path) -> Result<Registration> {
        bail!("unsupported desktop platform")
    }
    pub(super) fn install(_: &Path, _: &Path) -> Result<()> {
        bail!("unsupported desktop platform")
    }
    pub(super) fn uninstall(_: &Path, _: &Path) -> Result<Option<PathBuf>> {
        bail!("unsupported desktop platform")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn desktop_entry_quotes_paths_and_rejects_field_codes() {
        assert_eq!(
            desktop_command("/home/user/a b", "/home/user/$a\\b").unwrap(),
            r#""/home/user/a b" --config "/home/user/\\$a\\\\b" session"#
        );
        for path in ["/a%f", "/a\nExec=bad"] {
            assert!(desktop_command("/bin/cloverlink", path).is_err());
        }
        assert!(desktop_command("/bin/a=b", "/tmp/config").is_err());
    }

    #[test]
    fn startup_record_is_idempotent_and_removed_only_after_backup() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("cloverlink.desktop");
        let install = tmp.path();
        let entry = b"expected";
        assert_eq!(
            file_status(&path, entry).unwrap(),
            Registration::NotInstalled
        );
        create_entry(&path, entry).unwrap();
        create_entry(&path, entry).unwrap();
        assert_eq!(file_status(&path, entry).unwrap(), Registration::Installed);
        assert!(create_entry(&path, b"changed!").is_err());
        assert!(remove_entry(&path, b"changed!", install).is_err());
        assert_eq!(fs::read_dir(install).unwrap().count(), 1);
        assert!(remove_entry(&path, entry, &install.join("missing")).is_err());
        assert_eq!(file_status(&path, entry).unwrap(), Registration::Installed);
        let file = remove_entry(&path, entry, install).unwrap().unwrap();
        assert_eq!(file.parent(), Some(install));
        assert_eq!(fs::read(file).unwrap(), entry);
        assert!(!path.exists());
        assert!(remove_entry(&path, entry, install).unwrap().is_none());
    }

    #[test]
    fn windows_paths_are_quoted_and_run_value_match_is_exact() {
        let cmd = windows_command(
            r"\\?\C:\Program Files\cloverlink.exe",
            r"D:\Home User\cloverlink.toml",
        )
        .unwrap();
        assert_eq!(
            String::from_utf16(&cmd[..cmd.len() - 1]).unwrap(),
            r#""C:\Program Files\cloverlink.exe" --config "D:\Home User\cloverlink.toml" session"#
        );
        let len = std::mem::size_of_val(cmd.as_slice()) as u32;
        assert!(matching_value(&cmd, len, &cmd));
        assert!(!matching_value(&cmd, len + 2, &cmd));
        assert!(!matching_value(&cmd, len, &vec![0; cmd.len()]));
        assert!(
            windows_command(r"C:\cloverlink.exe", &format!(r"D:\{}", "a".repeat(260))).is_err()
        );
        assert!(
            windows_command(
                r"C:\cloverlink.exe",
                r"\\?\UNC\server\share\cloverlink.toml"
            )
            .is_err()
        );
    }
}
