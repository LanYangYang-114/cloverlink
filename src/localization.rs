//! Local, bounded shutdown notices. Render in the current desktop session.
use crate::platform::PlatformError;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Language {
    English,
    Chinese,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ShutdownReason {
    Mock,
    PermissionDenied,
    Inhibited,
    Unsupported,
    Cancelled,
    SystemFailure,
}

impl ShutdownReason {
    /// Only expose reviewed reasons, never arbitrary platform errors, paths,
    /// credentials or D-Bus responses on a potentially shared display.
    pub fn from_error(error: &anyhow::Error) -> Self {
        match error.downcast_ref::<PlatformError>() {
            Some(PlatformError::PermissionDenied(_)) => Self::PermissionDenied,
            Some(PlatformError::ShutdownInhibited(_)) => Self::Inhibited,
            Some(PlatformError::Unsupported(_)) => Self::Unsupported,
            _ => match error
                .downcast_ref::<std::io::Error>()
                .map(std::io::Error::kind)
            {
                Some(std::io::ErrorKind::PermissionDenied) => Self::PermissionDenied,
                Some(std::io::ErrorKind::Unsupported) => Self::Unsupported,
                _ => Self::SystemFailure,
            },
        }
    }

    pub fn restart_message(self, language: Language) -> &'static str {
        match (language, self) {
            (Language::Chinese, Self::Mock) => "已收到重启请求；模拟模式不会重启电脑。",
            (Language::Chinese, Self::PermissionDenied) => "未重启：当前用户没有非交互式重启权限。",
            (Language::Chinese, Self::Inhibited) => "未重启：系统或应用程序阻止了重启。",
            (Language::Chinese, Self::Unsupported) => "未重启：当前系统不支持此操作。",
            (Language::Chinese, Self::Cancelled) => "重启请求已取消：服务正在停止或连接已重置。",
            (Language::Chinese, Self::SystemFailure) => "未重启：系统处理重启请求时发生错误。",
            (Language::English, Self::Mock) => {
                "Restart requested. Simulation mode did not restart the computer."
            }
            (Language::English, Self::PermissionDenied) => {
                "Restart not performed: the current user lacks non-interactive restart permission."
            }
            (Language::English, Self::Inhibited) => {
                "Restart not performed: the system or an application blocked it."
            }
            (Language::English, Self::Unsupported) => {
                "Restart not performed: the system does not support this operation."
            }
            (Language::English, Self::Cancelled) => {
                "Restart cancelled: the service is stopping or the connection was reset."
            }
            (Language::English, Self::SystemFailure) => {
                "Restart not performed: the system encountered an error."
            }
        }
    }

    pub fn message(self, language: Language) -> &'static str {
        match (language, self) {
            (Language::Chinese, Self::Mock) => "未能执行关机指令，因为当前正处于模拟模式",
            (Language::Chinese, Self::PermissionDenied) => {
                "未能执行关机指令，因为当前账户没有关机权限或需要交互授权"
            }
            (Language::Chinese, Self::Inhibited) => {
                "未能执行关机指令，因为系统或其他应用正在阻止关机"
            }
            (Language::Chinese, Self::Unsupported) => {
                "未能执行关机指令，因为当前系统不支持此关机操作"
            }
            (Language::Chinese, Self::Cancelled) => {
                "未能执行关机指令，因为服务正在停止或连接已重置，请求已取消"
            }
            (Language::Chinese, Self::SystemFailure) => {
                "未能执行关机指令，因为系统处理关机请求时发生错误"
            }
            (Language::English, Self::Mock) => {
                "Could not execute the shutdown command because simulation mode is active"
            }
            (Language::English, Self::PermissionDenied) => {
                "Could not execute the shutdown command because the current account lacks shutdown permission or requires interactive authorization"
            }
            (Language::English, Self::Inhibited) => {
                "Could not execute the shutdown command because the system or another application is blocking shutdown"
            }
            (Language::English, Self::Unsupported) => {
                "Could not execute the shutdown command because this shutdown operation is not supported on the current system"
            }
            (Language::English, Self::Cancelled) => {
                "Could not execute the shutdown command because the service is stopping or the connection was reset; the request was cancelled"
            }
            (Language::English, Self::SystemFailure) => {
                "Could not execute the shutdown command because the system encountered an error processing the request"
            }
        }
    }
}

#[cfg(windows)]
pub fn system_language() -> Language {
    // The agent runs as the desktop user. LANGID's primary language is
    // sufficient here: every Chinese UI locale uses our Chinese messages.
    let language = unsafe { windows_sys::Win32::Globalization::GetUserDefaultUILanguage() };
    language_from_windows_id(language)
}

#[cfg(any(windows, test))]
fn language_from_windows_id(language: u16) -> Language {
    if language & 0x03ff == 0x0004 {
        Language::Chinese
    } else {
        Language::English
    }
}

#[cfg(not(windows))]
pub fn system_language() -> Language {
    let env_locale = ["LC_ALL", "LC_MESSAGES", "LANG"]
        .iter()
        .filter_map(|key| std::env::var(key).ok())
        .find(|value| !value.trim().is_empty());
    // User services sometimes lack locale environment variables. Read the
    // system setting as data, never source a shell file or inspect other users.
    let fallback = if env_locale.is_none() {
        std::fs::read_to_string("/etc/locale.conf")
            .ok()
            .and_then(|text| locale_conf_lang(&text))
    } else {
        None
    };
    let language = std::env::var("LANGUAGE").ok();
    language_from_locale(
        env_locale.as_deref().or(fallback.as_deref()),
        language.as_deref(),
    )
}

#[cfg(not(windows))]
fn locale_conf_lang(text: &str) -> Option<String> {
    text.lines().find_map(|line| {
        let (key, value) = line.trim().split_once('=')?;
        if key.trim() != "LANG" {
            return None;
        }
        let value = value.trim().trim_matches(['\'', '"']);
        (!value.is_empty()).then(|| value.to_owned())
    })
}

#[cfg(any(not(windows), test))]
fn language_from_locale(locale: Option<&str>, preferences: Option<&str>) -> Language {
    let locale = locale.unwrap_or("C").trim();
    let base = locale.split(['.', '@']).next().unwrap_or_default();
    // GNU LANGUAGE is ignored for the C/POSIX locale, including C.UTF-8.
    if base.eq_ignore_ascii_case("C") || base.eq_ignore_ascii_case("POSIX") {
        return Language::English;
    }
    if let Some(language) =
        preferences.and_then(|list| list.split(':').find_map(supported_language))
    {
        return language;
    }
    supported_language(locale).unwrap_or(Language::English)
}

#[cfg(any(not(windows), test))]
fn supported_language(locale: &str) -> Option<Language> {
    match locale.trim().split(['_', '-', '.', '@']).next()? {
        value if value.eq_ignore_ascii_case("zh") => Some(Language::Chinese),
        value if value.eq_ignore_ascii_case("en") => Some(Language::English),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn windows_ui_language_ids_select_chinese_or_english() {
        for id in [0x0804, 0x0404, 0x0c04, 0x1004, 0x1404] {
            assert_eq!(language_from_windows_id(id), Language::Chinese);
        }
        for id in [0x0409, 0x0809, 0x0407, 0] {
            assert_eq!(language_from_windows_id(id), Language::English);
        }
    }

    #[test]
    fn locale_selection_is_deterministic_without_mutating_environment() {
        for locale in ["zh_CN.UTF-8", "zh-TW", "ZH_hans", "zh_HK@variant"] {
            assert_eq!(language_from_locale(Some(locale), None), Language::Chinese);
        }
        for locale in [None, Some("en_US.UTF-8"), Some("de_DE.UTF-8"), Some("")] {
            assert_eq!(language_from_locale(locale, None), Language::English);
        }
        assert_eq!(
            language_from_locale(Some("en_US.UTF-8"), Some("fr:zh_CN:en")),
            Language::Chinese
        );
        assert_eq!(
            language_from_locale(Some("zh_CN"), Some("en:zh")),
            Language::English
        );
        for locale in ["C", "C.UTF-8", "POSIX"] {
            assert_eq!(
                language_from_locale(Some(locale), Some("zh_CN")),
                Language::English
            );
        }
    }

    #[cfg(not(windows))]
    #[test]
    fn locale_conf_is_parsed_as_data() {
        assert_eq!(
            locale_conf_lang("# comment\nLANG=\"zh_CN.UTF-8\"\n"),
            Some("zh_CN.UTF-8".into())
        );
        assert_eq!(locale_conf_lang("LC_TIME=zh_CN\nLANG=''"), None);
    }

    #[test]
    fn reviewed_reasons_are_bilingual_and_do_not_leak_error_details() {
        assert_eq!(
            ShutdownReason::Mock.message(Language::Chinese),
            "未能执行关机指令，因为当前正处于模拟模式"
        );
        let error = anyhow::Error::new(PlatformError::PermissionDenied(
            "secret/path/raw detail".into(),
        ))
        .context("wrapper");
        assert_eq!(
            ShutdownReason::from_error(&error),
            ShutdownReason::PermissionDenied
        );
        assert_eq!(
            ShutdownReason::from_error(&anyhow::anyhow!("secret/path")),
            ShutdownReason::SystemFailure
        );
        let os_error = anyhow::Error::new(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "private/path",
        ))
        .context("system request failed");
        assert_eq!(
            ShutdownReason::from_error(&os_error),
            ShutdownReason::PermissionDenied
        );
        for (error, reason) in [
            (
                PlatformError::ShutdownInhibited("private details".into()),
                ShutdownReason::Inhibited,
            ),
            (
                PlatformError::Unsupported("private details"),
                ShutdownReason::Unsupported,
            ),
            (
                PlatformError::Windows("private details".into()),
                ShutdownReason::SystemFailure,
            ),
        ] {
            assert_eq!(
                ShutdownReason::from_error(&anyhow::Error::new(error).context("outer")),
                reason
            );
        }
        for reason in [
            ShutdownReason::Mock,
            ShutdownReason::PermissionDenied,
            ShutdownReason::Inhibited,
            ShutdownReason::Unsupported,
            ShutdownReason::Cancelled,
            ShutdownReason::SystemFailure,
        ] {
            assert!(
                reason
                    .message(Language::Chinese)
                    .starts_with("未能执行关机指令，因为")
            );
            assert!(
                reason
                    .message(Language::English)
                    .starts_with("Could not execute the shutdown command because ")
            );
            assert!(!reason.message(Language::English).contains("secret/path"));
            let json = serde_json::to_string(&reason).unwrap();
            assert_eq!(
                serde_json::from_str::<ShutdownReason>(&json).unwrap(),
                reason
            );
        }
        assert!(serde_json::from_str::<ShutdownReason>("\"arbitrary error\"").is_err());
    }
}
