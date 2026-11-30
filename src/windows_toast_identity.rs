//! Current-user unpackaged Toast identity registration. Never a sender or
//! compatibility backend. Only HKCU and our fixed AUMID are touched. No Shell,
//! history queries, elevation, autostart, executable activation or ACL changes.
#[cfg(windows)]
use anyhow::{Result, bail};
use std::collections::BTreeMap;

const DISPLAY_NAME: &str = "DisplayName";
const MARKER: &str = "CloverLink.ManagedIdentity";
const REG_STRING: u32 = 1;
type Values = BTreeMap<String, (u32, Vec<u8>)>;

fn string_value(value: &str) -> (u32, Vec<u8>) {
    (
        REG_STRING,
        value
            .encode_utf16()
            .chain(Some(0))
            .flat_map(u16::to_le_bytes)
            .collect(),
    )
}

fn expected_values() -> Values {
    BTreeMap::from([
        (DISPLAY_NAME.into(), string_value("CloverLink")),
        (MARKER.into(), string_value("1")),
    ])
}

fn managed_unchanged(values: &Values, subkeys: u32) -> bool {
    subkeys == 0 && *values == expected_values()
}

fn registered(values: &Values) -> bool {
    // A manually provisioned identity may legitimately have extra icon values;
    // it can be read for readiness, but is never overwritten.
    values.get(DISPLAY_NAME) == Some(&string_value("CloverLink"))
}

#[cfg(windows)]
mod native {
    use super::*;
    use std::{
        io,
        ptr::{null, null_mut},
    };
    use windows_sys::Win32::{
        Foundation::{ERROR_FILE_NOT_FOUND, ERROR_NO_MORE_ITEMS, ERROR_SUCCESS},
        System::Registry::{
            HKEY, HKEY_CURRENT_USER, KEY_QUERY_VALUE, KEY_SET_VALUE, REG_CREATED_NEW_KEY,
            RegCloseKey, RegCreateKeyExW, RegEnumValueW, RegOpenKeyExW, RegQueryInfoKeyW,
            RegSetValueExW,
        },
    };

    const KEY_PATH: &str = r"SOFTWARE\Classes\AppUserModelId\CloverLink.Agent";

    struct Key(HKEY);
    impl Drop for Key {
        fn drop(&mut self) {
            // SAFETY: this handle was successfully opened/created and is owned.
            unsafe {
                RegCloseKey(self.0);
            }
        }
    }
    fn wide(value: &str) -> Vec<u16> {
        value.encode_utf16().chain(Some(0)).collect()
    }
    fn checked(code: u32, operation: &str) -> Result<()> {
        if code != ERROR_SUCCESS {
            bail!(
                "{operation} for CloverLink.Agent failed: {}",
                io::Error::from_raw_os_error(code as i32)
            );
        }
        Ok(())
    }
    fn open() -> Result<Option<Key>> {
        let mut handle = null_mut();
        let path = wide(KEY_PATH);
        // SAFETY: fixed null-terminated path and valid output pointer. HKCU only.
        let code = unsafe {
            RegOpenKeyExW(
                HKEY_CURRENT_USER,
                path.as_ptr(),
                0,
                KEY_QUERY_VALUE,
                &mut handle,
            )
        };
        if code == ERROR_FILE_NOT_FOUND {
            return Ok(None);
        }
        checked(code, "RegOpenKeyExW")?;
        Ok(Some(Key(handle)))
    }
    fn snapshot(key: &Key) -> Result<(Values, u32)> {
        let mut subkeys = 0;
        // SAFETY: handle is live; unused optional outputs are null.
        checked(
            unsafe {
                RegQueryInfoKeyW(
                    key.0,
                    null_mut(),
                    null_mut(),
                    null(),
                    &mut subkeys,
                    null_mut(),
                    null_mut(),
                    null_mut(),
                    null_mut(),
                    null_mut(),
                    null_mut(),
                    null_mut(),
                )
            },
            "RegQueryInfoKeyW",
        )?;
        let mut values = Values::new();
        // Refuse unusually large/complex keys rather than importing or logging
        // their contents. Our identity has two small REG_SZ values.
        for index in 0..=32 {
            let mut name = [0u16; 256];
            let mut name_len = name.len() as u32;
            let mut data = [0u8; 4096];
            let mut data_len = data.len() as u32;
            let mut kind = 0;
            // SAFETY: bounded writable buffers, with their sizes passed in/out.
            let code = unsafe {
                RegEnumValueW(
                    key.0,
                    index,
                    name.as_mut_ptr(),
                    &mut name_len,
                    null(),
                    &mut kind,
                    data.as_mut_ptr(),
                    &mut data_len,
                )
            };
            if code == ERROR_NO_MORE_ITEMS {
                return Ok((values, subkeys));
            }
            checked(code, "RegEnumValueW (bounded identity inspection)")?;
            if index == 32 {
                bail!("CloverLink.Agent key contains too many values; refusing changes");
            }
            values.insert(
                String::from_utf16(&name[..name_len as usize])?,
                (kind, data[..data_len as usize].to_vec()),
            );
        }
        unreachable!()
    }
    pub(crate) fn check() -> Result<()> {
        let key = open()?.ok_or_else(|| {
            anyhow::anyhow!("CloverLink.Agent current-user Toast identity is not registered")
        })?;
        if !registered(&snapshot(&key)?.0) {
            bail!(
                "CloverLink.Agent current-user identity DisplayName is missing or conflicting; no changes made"
            );
        }
        Ok(())
    }
    pub(crate) fn register() -> Result<()> {
        if let Some(key) = open()? {
            let (values, _) = snapshot(&key)?;
            if registered(&values) {
                return Ok(());
            }
            bail!(
                "CloverLink.Agent exists with unknown or incomplete data; nothing was overwritten"
            );
        }
        let mut handle = null_mut();
        let mut disposition = 0;
        let path = wide(KEY_PATH);
        // SAFETY: fixed current-user path, valid outputs, default user ACL; no
        // security descriptor supplied and no existing permissions changed.
        checked(
            unsafe {
                RegCreateKeyExW(
                    HKEY_CURRENT_USER,
                    path.as_ptr(),
                    0,
                    null(),
                    0,
                    KEY_QUERY_VALUE | KEY_SET_VALUE,
                    null(),
                    &mut handle,
                    &mut disposition,
                )
            },
            "RegCreateKeyExW",
        )?;
        let key = Key(handle);
        if disposition != REG_CREATED_NEW_KEY {
            bail!("CloverLink.Agent identity appeared concurrently; refusing to overwrite it");
        }
        for (name, (kind, data)) in expected_values() {
            let name = wide(&name);
            // SAFETY: typed byte buffer and live newly-created writable key.
            checked(
                unsafe {
                    RegSetValueExW(
                        key.0,
                        name.as_ptr(),
                        0,
                        kind,
                        data.as_ptr(),
                        data.len() as u32,
                    )
                },
                "RegSetValueExW (NOT atomic: partial registration may remain at HKCU\\SOFTWARE\\Classes\\AppUserModelId\\CloverLink.Agent; inspect the exact key and remove only newly created DisplayName=CloverLink / CloverLink.ManagedIdentity=1 values; back up the existing key before fixing an incomplete registration)",
            )?;
        }
        let (values, subkeys) = snapshot(&key)?;
        if !managed_unchanged(&values, subkeys) {
            bail!(
                "Toast identity changed during installation; inspect it manually; no unknown data removed"
            );
        }
        Ok(())
    }
}

#[cfg(windows)]
pub(super) use native::{check, register};

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn newly_created_identity_must_have_exact_expected_values() {
        let expected = expected_values();
        assert!(managed_unchanged(&expected, 0));
        assert!(!managed_unchanged(&expected, 1));
        let mut unknown = expected.clone();
        unknown.insert("ForeignValue".into(), string_value("do not remove"));
        assert!(!managed_unchanged(&unknown, 0));
        let mut changed = expected.clone();
        changed.insert(DISPLAY_NAME.into(), string_value("Other App"));
        assert!(!managed_unchanged(&changed, 0));
        changed.insert(DISPLAY_NAME.into(), (3, vec![1, 2]));
        assert!(!managed_unchanged(&changed, 0));
        assert!(!managed_unchanged(
            &BTreeMap::from([(MARKER.into(), string_value("1"))]),
            0
        ));
        assert!(!managed_unchanged(&Values::new(), 0));
    }
    #[test]
    fn readiness_requires_identity_not_just_a_marker_or_session() {
        assert!(!registered(&Values::new()));
        assert!(!registered(&BTreeMap::from([(
            MARKER.into(),
            string_value("1")
        )])));
        let mut manual = BTreeMap::from([(DISPLAY_NAME.into(), string_value("CloverLink"))]);
        manual.insert("IconUri".into(), string_value("C:\\owned-icon.png"));
        assert!(registered(&manual));
        assert!(!managed_unchanged(&manual, 0));
    }
}
