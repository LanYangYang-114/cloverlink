use anyhow::{Context, Result, bail};
use fs2::FileExt;
use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    path::Path,
};

pub fn ensure_dir(path: &Path) -> Result<()> {
    if fs::symlink_metadata(path).is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound) {
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(path)?;
        }
        #[cfg(not(unix))]
        fs::create_dir_all(path)?;
    }
    verify_dir(path)
}

pub fn verify_dir(path: &Path) -> Result<()> {
    let meta = fs::symlink_metadata(path)?;
    if !meta.is_dir() || meta.file_type().is_symlink() {
        bail!("runtime path must be a non-symlink directory");
    }
    Ok(())
}
pub fn create_private(path: &Path) -> Result<File> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    Ok(options.open(path)?)
}
fn existing_file(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_file() => Ok(true),
        Ok(_) => bail!("runtime path is not a regular file: {}", path.display()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}
pub fn load_or_create(dir: &Path, configured: Option<&str>) -> Result<String> {
    ensure_dir(dir)?;
    let path = dir.join("identity");
    let id = if existing_file(&path)? {
        fs::read_to_string(&path)?.trim().to_owned()
    } else {
        let id = configured
            .map(str::to_owned)
            .unwrap_or_else(|| uuid::Uuid::new_v4().simple().to_string());
        if !crate::config::valid_id(&id) {
            bail!("invalid device identity");
        }
        let mut f = create_private(&path)?;
        f.write_all(id.as_bytes())?;
        f.sync_all()?;
        id
    };
    if !crate::config::valid_id(&id) {
        bail!("invalid persisted device identity");
    }
    if configured.is_some_and(|v| v != id) {
        bail!(
            "configured identity differs from persisted identity; use the existing identity or a separate installation"
        );
    }
    Ok(id)
}
pub struct InstanceLock {
    _file: File,
}
impl InstanceLock {
    pub fn acquire(dir: &Path) -> Result<Self> {
        Self::acquire_named(dir, "agent.lock")
    }
    pub(crate) fn acquire_notifier(dir: &Path) -> Result<Self> {
        Self::acquire_named(dir, "notifier.lock")
    }
    fn acquire_named(dir: &Path, name: &str) -> Result<Self> {
        ensure_dir(dir)?;
        let path = dir.join(name);
        existing_file(&path)?;
        let mut options = OpenOptions::new();
        options.read(true).write(true).create(true).truncate(false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let file = options.open(path)?;
        file.try_lock_exclusive()
            .context("another instance is already running")?;
        Ok(Self { _file: file })
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn stable_and_exclusive() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join("private");
        let a = load_or_create(&dir, None).unwrap();
        assert_eq!(a, load_or_create(&dir, None).unwrap());
        assert!(load_or_create(&dir, Some("different")).is_err());
        let first = InstanceLock::acquire(&dir).unwrap();
        assert!(InstanceLock::acquire(&dir).is_err());
        drop(first);
        InstanceLock::acquire(&dir).unwrap();
    }
    #[cfg(unix)]
    #[test]
    fn accepts_existing_directory_without_changing_permissions() {
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join("broad");
        fs::create_dir(&dir).unwrap();
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
        ensure_dir(&dir).unwrap();
        load_or_create(&dir, None).unwrap();
        InstanceLock::acquire(&dir).unwrap();
        assert_eq!(
            fs::metadata(dir).unwrap().permissions().mode() & 0o777,
            0o755
        );
    }
    #[cfg(unix)]
    #[test]
    fn rejects_symlink_identity() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join("private");
        ensure_dir(&dir).unwrap();
        let other = temp.path().join("other");
        fs::write(&other, "unchanged").unwrap();
        std::os::unix::fs::symlink(&other, dir.join("identity")).unwrap();
        assert!(load_or_create(&dir, None).is_err());
        assert_eq!(fs::read_to_string(other).unwrap(), "unchanged");
    }
}
