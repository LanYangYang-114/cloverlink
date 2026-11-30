//! CloverLink 安全命令协议（v1）。
//!
//! 本模块只负责命令的解析、校验、限速、去重与持久化准入，不执行任何电源或
//! 桌面操作，也不读取系统时钟。调用者提供 Unix 秒时间和去重文件路径，便于
//! 测试与集成。
//!
//! v1 命令是严格 JSON 对象：
//!
//! ```json
//! {"v":1,"request_id":"req-00000001","action":"shutdown","expires_at":1700000060}
//! {"v":1,"request_id":"req-00000002","action":"notify","expires_at":1700000060,
//!  "title":"CloverLink","message":"维护即将开始"}
//! ```
//!
//! 规则摘要：
//! - 版本必须为 `1`；字段类型固定；未知字段、重复字段、尾随数据一律拒绝。
//! - `request_id` 为 8～64 个 ASCII 字母、数字、`-` 或 `_`。
//! - `expires_at` 是 Unix 秒；已过期或超过 `Limits::max_validity_secs` 拒绝。
//! - `shutdown` 不允许携带 `title`/`message`；`notify` 必须带非空 `message`。
//! - MQTT retained 命令、超过大小上限的命令拒绝。
//! - 准入先持久化 `request_id` 去重记录，写入失败则拒绝执行。
//! - 去重记录有界、原子替换、Unix 下权限 0600，仅保留到命令有效期结束。
//!
//! 去重只能降低重复执行风险，不能提供绝对防重放保证：其有效性依赖调用者
//! 提供可靠的时间与持久化存储。

use serde::de::{self, MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// 当前协议版本。
pub const PROTOCOL_VERSION: u8 = 1;

const COMMAND_FIELDS: &[&str] = &[
    "v",
    "request_id",
    "action",
    "expires_at",
    "title",
    "message",
];

/// 稳定的拒绝/失败错误码。序列化后为 snake_case 字符串，供 MQTT 响应使用。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    /// MQTT retained 标志为真。
    Retained,
    /// 原始载荷超过 `Limits::max_payload_bytes`。
    TooLarge,
    /// JSON 语法错误、类型错误等。
    Malformed,
    /// 未知字段。
    UnknownField,
    /// 重复字段。
    DuplicateField,
    /// 缺少必需字段。
    MissingField,
    /// `v` 不是 1。
    UnsupportedVersion,
    /// `request_id` 缺失、过长、过短或字符非法。
    InvalidRequestId,
    /// `action` 不是 `shutdown` 或 `notify`。
    InvalidAction,
    /// `expires_at` 不是正整数。
    InvalidExpiry,
    /// 命令已过期。
    Expired,
    /// 有效期超过允许上限。
    ExpiryTooFar,
    /// `title` 不合法。
    InvalidTitle,
    /// `message` 不合法。
    InvalidMessage,
    /// 触发本地限速。
    RateLimited,
    /// 有效期内重复的 `request_id`。
    DuplicateRequest,
    /// 去重记录已满且不能淘汰未过期记录；命令必须拒绝。
    StoreFull,
    /// 去重记录无法写入；命令必须拒绝。
    PersistFailed,
    /// 去重记录文件损坏、权限不安全或不可读；按失败关闭处理。
    StoreCorrupt,
}

impl ErrorCode {
    /// 稳定的协议字符串（与 serde 序列化一致）。
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Retained => "retained",
            Self::TooLarge => "too_large",
            Self::Malformed => "malformed",
            Self::UnknownField => "unknown_field",
            Self::DuplicateField => "duplicate_field",
            Self::MissingField => "missing_field",
            Self::UnsupportedVersion => "unsupported_version",
            Self::InvalidRequestId => "invalid_request_id",
            Self::InvalidAction => "invalid_action",
            Self::InvalidExpiry => "invalid_expiry",
            Self::Expired => "expired",
            Self::ExpiryTooFar => "expiry_too_far",
            Self::InvalidTitle => "invalid_title",
            Self::InvalidMessage => "invalid_message",
            Self::RateLimited => "rate_limited",
            Self::DuplicateRequest => "duplicate_request",
            Self::StoreFull => "store_full",
            Self::PersistFailed => "persist_failed",
            Self::StoreCorrupt => "store_corrupt",
        }
    }
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// 协议拒绝或本地持久化错误。`code()` 可直接写入响应。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Error {
    code: ErrorCode,
    message: String,
}

impl Error {
    fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    /// 稳定错误码。
    pub fn code(&self) -> ErrorCode {
        self.code
    }

    /// 面向日志/诊断的说明，不保证稳定，不应作为协议字段。
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code.as_str(), self.message)
    }
}

impl std::error::Error for Error {}

/// 命令动作。只允许关机、重启和通知，绝不执行任意命令。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Action {
    Shutdown,
    Restart,
    Notify,
}

impl Action {
    /// 协议字符串。
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Shutdown => "shutdown",
            Self::Restart => "restart",
            Self::Notify => "notify",
        }
    }
}

impl<'de> Deserialize<'de> for Action {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct ActionVisitor;

        impl Visitor<'_> for ActionVisitor {
            type Value = Action;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("the string \"shutdown\", \"restart\", or \"notify\"")
            }

            fn visit_str<E>(self, value: &str) -> Result<Action, E>
            where
                E: de::Error,
            {
                match value {
                    "shutdown" => Ok(Action::Shutdown),
                    "restart" => Ok(Action::Restart),
                    "notify" => Ok(Action::Notify),
                    _ => Err(E::custom(format!("invalid action: {value}"))),
                }
            }
        }

        deserializer.deserialize_str(ActionVisitor)
    }
}

/// 校验通过的命令。字段是协议原文，但本类型只应由解析函数生成。
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Command {
    pub v: u8,
    pub request_id: String,
    pub action: Action,
    pub expires_at: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

impl Command {
    /// 构造 v1 命令；仍需调用 [`Command::validate`] 或经由解析入口校验。
    pub fn new(request_id: impl Into<String>, action: Action, expires_at: i64) -> Self {
        Self {
            v: PROTOCOL_VERSION,
            request_id: request_id.into(),
            action,
            expires_at,
            title: None,
            message: None,
        }
    }

    /// 附带通知文本。仅 `notify` 允许，且需通过校验。
    pub fn with_text(mut self, title: impl Into<String>, message: impl Into<String>) -> Self {
        self.title = Some(title.into());
        self.message = Some(message.into());
        self
    }

    /// 校验版本、ID、动作、有效期与文本。`now` 为调用者提供的 Unix 秒。
    pub fn validate(&self, now: i64, limits: &Limits) -> Result<(), Error> {
        if self.v != PROTOCOL_VERSION {
            return Err(Error::new(
                ErrorCode::UnsupportedVersion,
                format!("unsupported protocol version {}", self.v),
            ));
        }

        validate_request_id(&self.request_id, limits)?;

        if self.expires_at <= 0 {
            return Err(Error::new(
                ErrorCode::InvalidExpiry,
                "expires_at must be a positive Unix timestamp",
            ));
        }
        if self.expires_at <= now {
            return Err(Error::new(
                ErrorCode::Expired,
                format!("command expired at {} (now {})", self.expires_at, now),
            ));
        }
        if self.expires_at.saturating_sub(now) > limits.max_validity_secs {
            return Err(Error::new(
                ErrorCode::ExpiryTooFar,
                format!(
                    "expires_at is more than {} seconds in the future",
                    limits.max_validity_secs
                ),
            ));
        }

        match self.action {
            Action::Shutdown | Action::Restart => {
                if self.title.is_some() {
                    return Err(Error::new(
                        ErrorCode::InvalidTitle,
                        "power command must not carry a title",
                    ));
                }
                if self.message.is_some() {
                    return Err(Error::new(
                        ErrorCode::InvalidMessage,
                        "power command must not carry a message",
                    ));
                }
            }
            Action::Notify => {
                if let Some(title) = &self.title {
                    validate_text(
                        "title",
                        title,
                        limits.max_title_chars,
                        ErrorCode::InvalidTitle,
                        false,
                    )?;
                }
                match &self.message {
                    Some(message) => validate_text(
                        "message",
                        message,
                        limits.max_message_chars,
                        ErrorCode::InvalidMessage,
                        true,
                    )?,
                    None => {
                        return Err(Error::new(
                            ErrorCode::InvalidMessage,
                            "notify command requires a message",
                        ));
                    }
                }
            }
        }

        Ok(())
    }
}

impl<'de> Deserialize<'de> for Command {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct CommandVisitor;

        impl<'de> Visitor<'de> for CommandVisitor {
            type Value = Command;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a CloverLink v1 command object")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Command, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut version: Option<u8> = None;
                let mut request_id: Option<String> = None;
                let mut action: Option<Action> = None;
                let mut expires_at: Option<i64> = None;
                let mut title: Option<String> = None;
                let mut message: Option<String> = None;

                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "v" => {
                            if version.is_some() {
                                return Err(de::Error::duplicate_field("v"));
                            }
                            version = Some(map.next_value()?);
                        }
                        "request_id" => {
                            if request_id.is_some() {
                                return Err(de::Error::duplicate_field("request_id"));
                            }
                            request_id = Some(map.next_value()?);
                        }
                        "action" => {
                            if action.is_some() {
                                return Err(de::Error::duplicate_field("action"));
                            }
                            action = Some(map.next_value()?);
                        }
                        "expires_at" => {
                            if expires_at.is_some() {
                                return Err(de::Error::duplicate_field("expires_at"));
                            }
                            expires_at = Some(map.next_value()?);
                        }
                        "title" => {
                            if title.is_some() {
                                return Err(de::Error::duplicate_field("title"));
                            }
                            title = Some(map.next_value()?);
                        }
                        "message" => {
                            if message.is_some() {
                                return Err(de::Error::duplicate_field("message"));
                            }
                            message = Some(map.next_value()?);
                        }
                        other => {
                            return Err(de::Error::unknown_field(other, COMMAND_FIELDS));
                        }
                    }
                }

                Ok(Command {
                    v: version.ok_or_else(|| de::Error::missing_field("v"))?,
                    request_id: request_id.ok_or_else(|| de::Error::missing_field("request_id"))?,
                    action: action.ok_or_else(|| de::Error::missing_field("action"))?,
                    expires_at: expires_at.ok_or_else(|| de::Error::missing_field("expires_at"))?,
                    title,
                    message,
                })
            }
        }

        deserializer.deserialize_map(CommandVisitor)
    }
}

/// 协议限制。默认值见 [`Limits::default`]；调用者可按部署情况覆盖，但应保持
/// 安全上限不放宽到无界。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// 原始 JSON 字节上限。
    pub max_payload_bytes: usize,
    /// `expires_at - now` 的最大秒数。
    pub max_validity_secs: i64,
    /// `request_id` 最小字节数。
    pub min_request_id_len: usize,
    /// `request_id` 最大字节数。
    pub max_request_id_len: usize,
    /// 通知标题最大字符数。
    pub max_title_chars: usize,
    /// 通知正文最大字符数。
    pub max_message_chars: usize,
    /// 限速窗口内允许的命令数；0 表示拒绝所有命令。
    pub max_commands_per_window: usize,
    /// 限速窗口秒数，最小值按 1 处理。
    pub rate_window_secs: i64,
    /// 去重记录条数上限，最小值按 1 处理。
    pub dedup_capacity: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_payload_bytes: 4096,
            max_validity_secs: 300,
            min_request_id_len: 8,
            max_request_id_len: 64,
            max_title_chars: 200,
            max_message_chars: 2000,
            max_commands_per_window: 6,
            rate_window_secs: 60,
            dedup_capacity: 128,
        }
    }
}

/// 解析并校验命令。处理顺序：retained → 大小 → 严格 JSON → 语义校验。
///
/// `now` 和 `limits` 由调用者提供，本函数不读取系统时钟。
pub fn parse_command(
    raw: &[u8],
    retained: bool,
    now: i64,
    limits: &Limits,
) -> Result<Command, Error> {
    if retained {
        return Err(Error::new(
            ErrorCode::Retained,
            "retained command messages are not accepted",
        ));
    }
    if raw.len() > limits.max_payload_bytes {
        return Err(Error::new(
            ErrorCode::TooLarge,
            format!(
                "command payload is {} bytes (limit {})",
                raw.len(),
                limits.max_payload_bytes
            ),
        ));
    }

    let command: Command = serde_json::from_slice(raw).map_err(map_json_error)?;
    command.validate(now, limits)?;
    Ok(command)
}

/// [`parse_command`] 的字符串版本。
pub fn parse_command_str(
    raw: &str,
    retained: bool,
    now: i64,
    limits: &Limits,
) -> Result<Command, Error> {
    parse_command(raw.as_bytes(), retained, now, limits)
}

fn map_json_error(error: serde_json::Error) -> Error {
    let text = error.to_string();
    let code = if text.contains("unknown field") {
        ErrorCode::UnknownField
    } else if text.contains("duplicate field") {
        ErrorCode::DuplicateField
    } else if text.contains("missing field") {
        ErrorCode::MissingField
    } else if text.contains("invalid action") {
        ErrorCode::InvalidAction
    } else {
        ErrorCode::Malformed
    };
    Error::new(code, format!("invalid command JSON: {text}"))
}

fn validate_request_id(request_id: &str, limits: &Limits) -> Result<(), Error> {
    if request_id.len() < limits.min_request_id_len || request_id.len() > limits.max_request_id_len
    {
        return Err(Error::new(
            ErrorCode::InvalidRequestId,
            format!(
                "request_id must be {}..={} bytes",
                limits.min_request_id_len, limits.max_request_id_len
            ),
        ));
    }
    if !request_id
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
    {
        return Err(Error::new(
            ErrorCode::InvalidRequestId,
            "request_id may only contain ASCII letters, digits, '-' and '_'",
        ));
    }
    Ok(())
}

fn validate_text(
    field: &str,
    text: &str,
    max_chars: usize,
    code: ErrorCode,
    allow_line_breaks: bool,
) -> Result<(), Error> {
    if text.trim().is_empty() {
        return Err(Error::new(code, format!("{field} must not be empty")));
    }
    if text.chars().count() > max_chars {
        return Err(Error::new(
            code,
            format!("{field} exceeds {max_chars} characters"),
        ));
    }

    let has_forbidden_control = text.chars().any(|character| {
        if allow_line_breaks && matches!(character, '\n' | '\r' | '\t') {
            false
        } else {
            character.is_control()
        }
    });
    if has_forbidden_control {
        let hint = if allow_line_breaks {
            " (only newline, carriage return and tab are allowed)"
        } else {
            ""
        };
        return Err(Error::new(
            code,
            format!("{field} must not contain control characters{hint}"),
        ));
    }
    Ok(())
}

/// 固定窗口限速器。所有判断使用调用者传入的 `now`，不读系统时钟。
#[derive(Debug, Clone)]
pub struct RateLimiter {
    window_secs: i64,
    max_events: usize,
    events: VecDeque<i64>,
}

impl RateLimiter {
    /// `window_secs` 小于 1 时按 1 处理；`max_events` 为 0 时始终拒绝。
    pub fn new(window_secs: i64, max_events: usize) -> Self {
        Self {
            window_secs: window_secs.max(1),
            max_events,
            events: VecDeque::new(),
        }
    }

    /// 记录一次事件；未超限返回 `true`。仅成功记录会占用名额。
    pub fn check_and_record(&mut self, now: i64) -> bool {
        while let Some(&oldest) = self.events.front() {
            if now.saturating_sub(oldest) >= self.window_secs {
                self.events.pop_front();
            } else {
                break;
            }
        }
        if self.events.len() >= self.max_events {
            return false;
        }
        self.events.push_back(now);
        true
    }

    /// 当前窗口内已记录的事件数。
    pub fn len(&self) -> usize {
        self.events.len()
    }

    /// 是否没有已记录事件。
    pub fn is_empty(&self) -> bool {
        self.events.is_empty()
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoreFile {
    v: u8,
    entries: Vec<StoreEntry>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoreEntry {
    request_id: String,
    expires_at: i64,
}

/// 有界的持久化去重记录。记录在命令有效期结束后失效；已满时不会淘汰任何
/// 未过期记录，而是以 [`ErrorCode::StoreFull`] 失败关闭。
///
/// 每次新增记录都会以临时文件 + 原子替换写盘；Unix 下文件权限为 0600。
/// 写入失败返回 [`ErrorCode::PersistFailed`]，内存状态不变，调用者必须拒绝命令。
///
/// 存储文件必须是普通文件，不允许符号链接；
/// 父目录必须是私有、非符号链接的目录。不满足时返回 [`ErrorCode::StoreCorrupt`]，
/// **不会** chmod、覆盖或删除现有文件来“修复”权限。
#[derive(Debug)]
pub struct DedupStore {
    path: PathBuf,
    capacity: usize,
    entries: BTreeMap<String, i64>,
}

impl DedupStore {
    /// 打开（或延迟创建）去重文件。文件不存在视为空；损坏、权限不安全或不可读
    /// 时失败关闭。已有记录全部保留，不会因容量调整而淘汰未过期记录。
    pub fn open(path: impl Into<PathBuf>, capacity: usize) -> Result<Self, Error> {
        let path = path.into();
        let capacity = capacity.max(1);
        validate_store_paths(&path)?;

        let mut entries = BTreeMap::new();

        match fs::symlink_metadata(&path) {
            Ok(metadata) => {
                if metadata.len() > MAX_STORE_BYTES {
                    return Err(Error::new(
                        ErrorCode::StoreCorrupt,
                        "dedup store exceeds its size bound",
                    ));
                }

                let data = fs::read(&path).map_err(|error| {
                    Error::new(
                        ErrorCode::StoreCorrupt,
                        format!("cannot read dedup store {}: {error}", path.display()),
                    )
                })?;
                let file: StoreFile = serde_json::from_slice(&data).map_err(|error| {
                    Error::new(
                        ErrorCode::StoreCorrupt,
                        format!("cannot parse dedup store {}: {error}", path.display()),
                    )
                })?;
                if file.v != 1 {
                    return Err(Error::new(
                        ErrorCode::StoreCorrupt,
                        format!("unsupported dedup store version {}", file.v),
                    ));
                }

                for entry in file.entries {
                    if entry.request_id.is_empty() || entry.request_id.len() > 256 {
                        return Err(Error::new(
                            ErrorCode::StoreCorrupt,
                            "dedup store contains an invalid request_id",
                        ));
                    }
                    if entries.insert(entry.request_id, entry.expires_at).is_some() {
                        return Err(Error::new(
                            ErrorCode::StoreCorrupt,
                            "dedup store contains a duplicate request_id",
                        ));
                    }
                }
            }
            Err(error) if is_not_found(&error) => {}
            Err(error) => {
                return Err(Error::new(
                    ErrorCode::StoreCorrupt,
                    format!("cannot inspect dedup store {}: {error}", path.display()),
                ));
            }
        }

        // 不调用任何淘汰逻辑：即使文件记录数超过当前 capacity，也保留所有记录，
        // 由 reserve 在清理过期记录后判断是否已满。
        Ok(Self {
            path,
            capacity,
            entries,
        })
    }

    /// 去重文件路径。
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// 当前记录条数（含已过期但尚未清理的记录）。
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// 是否没有任何记录。
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// 记录的条数上限。
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// `request_id` 是否仍在有效期内。
    pub fn contains(&self, request_id: &str, now: i64) -> bool {
        self.entries
            .get(request_id)
            .is_some_and(|expires_at| *expires_at > now)
    }

    /// 移除所有已过期记录（仅内存；随下次成功写入落盘）。
    pub fn purge_expired(&mut self, now: i64) {
        self.entries.retain(|_, expires_at| *expires_at > now);
    }

    /// 在有效期内保留 `request_id`；重复返回 [`ErrorCode::DuplicateRequest`]。
    ///
    /// 先清理已过期记录；若清理后仍达到容量上限，返回 [`ErrorCode::StoreFull`]
    /// 并且不淘汰任何未过期记录。只有写入磁盘成功后才会更新内存；写入失败返回
    /// [`ErrorCode::PersistFailed`]，并且不会把该 ID 视为已记录。
    pub fn reserve(&mut self, request_id: &str, expires_at: i64, now: i64) -> Result<(), Error> {
        self.purge_expired(now);
        if self.entries.contains_key(request_id) {
            return Err(Error::new(
                ErrorCode::DuplicateRequest,
                format!("request_id already used: {request_id}"),
            ));
        }
        if self.entries.len() >= self.capacity {
            return Err(Error::new(
                ErrorCode::StoreFull,
                format!(
                    "dedup store is full ({} of {} records); refusing to evict unexpired request_id",
                    self.entries.len(),
                    self.capacity
                ),
            ));
        }

        let mut next = self.entries.clone();
        next.insert(request_id.to_owned(), expires_at);

        self.save(&next)?;
        self.entries = next;
        Ok(())
    }

    fn save(&self, entries: &BTreeMap<String, i64>) -> Result<(), Error> {
        let file = StoreFile {
            v: 1,
            entries: entries
                .iter()
                .map(|(request_id, expires_at)| StoreEntry {
                    request_id: request_id.clone(),
                    expires_at: *expires_at,
                })
                .collect(),
        };
        let bytes = serde_json::to_vec(&file).map_err(|error| {
            Error::new(
                ErrorCode::PersistFailed,
                format!("cannot encode dedup store: {error}"),
            )
        })?;
        atomic_write(&self.path, &bytes)
    }
}

const MAX_STORE_BYTES: u64 = 1024 * 1024;

fn parent_dir(path: &Path) -> &Path {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    }
}

fn is_not_found(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::NotFound
}

/// 检查存储路径本身及其父目录是否安全。文件/目录不存在是允许的（延迟创建），
/// 但已存在的对象必须满足限制，绝不修复权限。
fn validate_store_paths(path: &Path) -> Result<(), Error> {
    validate_parent_dir(parent_dir(path))?;

    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            if metadata.file_type().is_symlink() {
                return Err(Error::new(
                    ErrorCode::StoreCorrupt,
                    format!("dedup store must not be a symlink: {}", path.display()),
                ));
            }
            if !metadata.is_file() {
                return Err(Error::new(
                    ErrorCode::StoreCorrupt,
                    format!("dedup store is not a regular file: {}", path.display()),
                ));
            }
        }
        Err(error) if is_not_found(&error) => {}
        Err(error) => {
            return Err(Error::new(
                ErrorCode::StoreCorrupt,
                format!("cannot inspect dedup store {}: {error}", path.display()),
            ));
        }
    }

    Ok(())
}

fn validate_parent_dir(parent: &Path) -> Result<(), Error> {
    match fs::symlink_metadata(parent) {
        Ok(metadata) => {
            if metadata.file_type().is_symlink() {
                return Err(Error::new(
                    ErrorCode::StoreCorrupt,
                    format!(
                        "dedup store parent must not be a symlink: {}",
                        parent.display()
                    ),
                ));
            }
            if !metadata.is_dir() {
                return Err(Error::new(
                    ErrorCode::StoreCorrupt,
                    format!(
                        "dedup store parent is not a directory: {}",
                        parent.display()
                    ),
                ));
            }
            Ok(())
        }
        Err(error) if is_not_found(&error) => Ok(()),
        Err(error) => Err(Error::new(
            ErrorCode::StoreCorrupt,
            format!(
                "cannot inspect dedup store parent {}: {error}",
                parent.display()
            ),
        )),
    }
}

fn ensure_parent_dir(path: &Path) -> Result<(), Error> {
    let parent = parent_dir(path);
    match fs::symlink_metadata(parent) {
        Ok(_) => validate_parent_dir(parent),
        Err(error) if is_not_found(&error) => {
            let mut builder = fs::DirBuilder::new();
            builder.recursive(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(0o700);
            }
            builder.create(parent).map_err(persist_error)?;
            validate_parent_dir(parent)
        }
        Err(error) => Err(Error::new(
            ErrorCode::StoreCorrupt,
            format!(
                "cannot inspect dedup store parent {}: {error}",
                parent.display()
            ),
        )),
    }
}

fn persist_error(error: io::Error) -> Error {
    Error::new(
        ErrorCode::PersistFailed,
        format!("dedup store write failed: {error}"),
    )
}

fn persist_path_error(error: Error) -> Error {
    Error::new(
        ErrorCode::PersistFailed,
        format!("unsafe dedup store path: {}", error.message()),
    )
}

fn atomic_write(path: &Path, bytes: &[u8]) -> Result<(), Error> {
    ensure_parent_dir(path).map_err(persist_path_error)?;
    validate_store_paths(path).map_err(persist_path_error)?;

    let parent = parent_dir(path);
    let base = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("dedup");
    let temp = parent.join(temp_name(base));

    let mut created = false;
    let result = write_temp(&temp, bytes, &mut created).and_then(|()| replace_file(&temp, path));
    // 只清理本函数成功创建的临时文件，绝不删除同名的既有对象。
    if result.is_err() && created {
        let _ = fs::remove_file(&temp);
    }
    result
}

fn temp_name(base: &str) -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let sequence = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!(".{base}.{}.{}.tmp", std::process::id(), sequence)
}

fn write_temp(path: &Path, bytes: &[u8], created: &mut bool) -> Result<(), Error> {
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }

    let mut file = options.open(path).map_err(persist_error)?;
    *created = true;
    file.write_all(bytes).map_err(persist_error)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        // 只收紧本函数刚创建的临时文件；绝不对调用者已有文件执行 chmod。
        file.set_permissions(fs::Permissions::from_mode(0o600))
            .map_err(persist_error)?;
    }
    file.sync_all().map_err(persist_error)?;
    drop(file);
    Ok(())
}

#[cfg(not(windows))]
fn replace_file(temp: &Path, path: &Path) -> Result<(), Error> {
    fs::rename(temp, path).map_err(persist_error)?;

    #[cfg(unix)]
    if let Some(directory) = path.parent().and_then(|parent| fs::File::open(parent).ok()) {
        let _ = directory.sync_all();
    }
    Ok(())
}

#[cfg(windows)]
fn replace_file(temp: &Path, path: &Path) -> Result<(), Error> {
    use std::os::windows::ffi::OsStrExt;

    const MOVEFILE_REPLACE_EXISTING: u32 = 0x0000_0001;
    const MOVEFILE_WRITE_THROUGH: u32 = 0x0000_0008;

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn MoveFileExW(
            existing_file_name: *const u16,
            new_file_name: *const u16,
            flags: u32,
        ) -> i32;
    }

    let from: Vec<u16> = temp
        .as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    let to: Vec<u16> = path
        .as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();

    // SAFETY: 两个路径缓冲区均以 NUL 结尾，并在调用期间保持有效；
    // MoveFileExW 只读取它们。标志要求替换现有文件并写穿到磁盘。
    let result = unsafe {
        MoveFileExW(
            from.as_ptr(),
            to.as_ptr(),
            MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
        )
    };
    if result == 0 {
        Err(persist_error(io::Error::last_os_error()))
    } else {
        Ok(())
    }
}

/// 命令准入器：解析校验 → 有效期去重检查 → 限速 → 持久化预留。
///
/// 重复命令在限速前返回，因此客户端重试不会耗尽限速名额。只有持久化预留
/// 成功后才返回 `Ok`，调用者可据此执行动作。
#[derive(Debug)]
pub struct CommandGuard {
    limits: Limits,
    limiter: RateLimiter,
    dedup: DedupStore,
}

impl CommandGuard {
    /// 打开去重存储并创建准入器。去重文件损坏时失败关闭。
    pub fn open(path: impl Into<PathBuf>, limits: Limits) -> Result<Self, Error> {
        let dedup = DedupStore::open(path, limits.dedup_capacity)?;
        let limiter = RateLimiter::new(
            limits.rate_window_secs.max(1),
            limits.max_commands_per_window,
        );
        Ok(Self {
            limits,
            limiter,
            dedup,
        })
    }

    /// 生效的限制。
    pub fn limits(&self) -> &Limits {
        &self.limits
    }

    /// 去重记录条数（含尚未清理的过期记录）。
    pub fn dedup_len(&self) -> usize {
        self.dedup.len()
    }

    /// `request_id` 是否在有效期内已被接受。
    pub fn is_known_request(&self, request_id: &str, now: i64) -> bool {
        self.dedup.contains(request_id, now)
    }

    /// 准入原始字节命令。`retained` 来自 MQTT 标志，`now` 为 Unix 秒。
    pub fn admit(&mut self, raw: &[u8], retained: bool, now: i64) -> Result<Command, Error> {
        let command = parse_command(raw, retained, now, &self.limits)?;

        if self.dedup.contains(&command.request_id, now) {
            return Err(Error::new(
                ErrorCode::DuplicateRequest,
                format!("request_id already used: {}", command.request_id),
            ));
        }
        if !self.limiter.check_and_record(now) {
            return Err(Error::new(
                ErrorCode::RateLimited,
                "too many commands in the current window",
            ));
        }

        self.dedup
            .reserve(&command.request_id, command.expires_at, now)?;
        Ok(command)
    }

    /// 准入字符串命令。
    pub fn admit_str(&mut self, raw: &str, retained: bool, now: i64) -> Result<Command, Error> {
        self.admit(raw.as_bytes(), retained, now)
    }
}

/// 响应状态。`accepted` 只表示已接受，不代表机器已关机。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    Accepted,
    Succeeded,
    Failed,
}

/// 发往日 MQTT response 主题的最小响应对象。
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Response {
    pub v: u8,
    pub request_id: String,
    pub status: Status,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<ErrorCode>,
}

impl Response {
    fn new(request_id: impl Into<String>, status: Status, code: Option<ErrorCode>) -> Self {
        Self {
            v: PROTOCOL_VERSION,
            request_id: request_id.into(),
            status,
            code,
        }
    }

    /// 已接受（尚未完成）。
    pub fn accepted(request_id: impl Into<String>) -> Self {
        Self::new(request_id, Status::Accepted, None)
    }

    /// 已完成。
    pub fn succeeded(request_id: impl Into<String>) -> Self {
        Self::new(request_id, Status::Succeeded, None)
    }

    /// 失败，附带稳定错误码。未知 `request_id` 时调用者可传空字符串。
    pub fn failed(request_id: impl Into<String>, code: ErrorCode) -> Self {
        Self::new(request_id, Status::Failed, Some(code))
    }

    /// 序列化为 JSON 字符串。
    pub fn to_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::time::{SystemTime, UNIX_EPOCH};

    const NOW: i64 = 1_700_000_000;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new() -> Self {
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let sequence = COUNTER.fetch_add(1, Ordering::Relaxed);
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|duration| duration.as_nanos())
                .unwrap_or(0);
            let path = std::env::temp_dir().join(format!(
                "cloverlink-protocol-{}-{sequence}-{nanos}",
                std::process::id()
            ));
            fs::create_dir_all(&path).expect("create temp dir");
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(&path, fs::Permissions::from_mode(0o700))
                    .expect("chmod temp dir");
            }
            Self(path)
        }

        fn join(&self, name: &str) -> PathBuf {
            self.0.join(name)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn shutdown_raw(id: &str, expires_at: i64) -> Vec<u8> {
        serde_json::to_vec(&json!({
            "v": 1,
            "request_id": id,
            "action": "shutdown",
            "expires_at": expires_at,
        }))
        .expect("encode test command")
    }

    fn notify_raw(id: &str, expires_at: i64, title: &str, message: &str) -> Vec<u8> {
        serde_json::to_vec(&json!({
            "v": 1,
            "request_id": id,
            "action": "notify",
            "expires_at": expires_at,
            "title": title,
            "message": message,
        }))
        .expect("encode test command")
    }

    fn code_of(result: Result<Command, Error>) -> ErrorCode {
        result.expect_err("command should be rejected").code()
    }

    fn write_private(path: &Path, bytes: &[u8]) {
        fs::write(path, bytes).expect("write private file");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(path, fs::Permissions::from_mode(0o600))
                .expect("chmod private file");
        }
    }

    #[test]
    fn parses_restart_and_rejects_notification_fields() {
        let command = Command::new("req-00000001", Action::Restart, NOW + 60);
        let raw = serde_json::to_vec(&command).unwrap();
        assert_eq!(
            parse_command(&raw, false, NOW, &Limits::default()).unwrap(),
            command
        );
        let raw = serde_json::to_vec(&command.with_text("title", "body")).unwrap();
        assert!(parse_command(&raw, false, NOW, &Limits::default()).is_err());
    }

    #[test]
    fn parses_valid_shutdown() {
        let command = parse_command(
            &shutdown_raw("req-00000001", NOW + 60),
            false,
            NOW,
            &Limits::default(),
        )
        .expect("valid command");
        assert_eq!(command.v, 1);
        assert_eq!(command.request_id, "req-00000001");
        assert_eq!(command.action, Action::Shutdown);
        assert_eq!(command.expires_at, NOW + 60);
        assert_eq!(command.title, None);
        assert_eq!(command.message, None);
    }

    #[test]
    fn parses_valid_notify_without_title() {
        let raw = serde_json::to_vec(&json!({
            "v": 1,
            "request_id": "req-00000002",
            "action": "notify",
            "expires_at": NOW + 60,
            "message": "hello",
        }))
        .expect("encode");
        let command = parse_command(&raw, false, NOW, &Limits::default()).expect("valid");
        assert_eq!(command.action, Action::Notify);
        assert_eq!(command.title, None);
        assert_eq!(command.message.as_deref(), Some("hello"));
    }

    #[test]
    fn accepts_multibyte_text_by_character_count() {
        let limits = Limits {
            max_payload_bytes: 8192,
            ..Limits::default()
        };
        let message = "关".repeat(2000);
        let raw = notify_raw("req-00000003", NOW + 60, "提示", &message);
        let command = parse_command(&raw, false, NOW, &limits).expect("valid");
        assert_eq!(command.message.as_deref(), Some(message.as_str()));
    }

    #[test]
    fn rejects_retained_command() {
        let result = parse_command(
            &shutdown_raw("req-00000001", NOW + 60),
            true,
            NOW,
            &Limits::default(),
        );
        assert_eq!(code_of(result), ErrorCode::Retained);
    }

    #[test]
    fn rejects_oversized_payload() {
        let limits = Limits {
            max_payload_bytes: 32,
            ..Limits::default()
        };
        let result = parse_command(&shutdown_raw("req-00000001", NOW + 60), false, NOW, &limits);
        assert_eq!(code_of(result), ErrorCode::TooLarge);
    }

    #[test]
    fn rejects_unknown_field() {
        let raw = br#"{"v":1,"request_id":"req-00000001","action":"shutdown","expires_at":1700000060,"retain":true}"#;
        let result = parse_command(raw, false, NOW, &Limits::default());
        assert_eq!(code_of(result), ErrorCode::UnknownField);
    }

    #[test]
    fn rejects_duplicate_field() {
        let raw = br#"{"v":1,"request_id":"req-00000001","action":"shutdown","action":"shutdown","expires_at":1700000060}"#;
        let result = parse_command(raw, false, NOW, &Limits::default());
        assert_eq!(code_of(result), ErrorCode::DuplicateField);
    }

    #[test]
    fn rejects_unsupported_version() {
        let raw =
            br#"{"v":2,"request_id":"req-00000001","action":"shutdown","expires_at":1700000060}"#;
        let result = parse_command(raw, false, NOW, &Limits::default());
        assert_eq!(code_of(result), ErrorCode::UnsupportedVersion);
    }

    #[test]
    fn rejects_malformed_json() {
        for raw in [
            &b""[..],
            b"not json",
            b"[]",
            b"{}",
            br#"{"v":1,"request_id":"req-00000001","action":"shutdown","expires_at":"soon"}"#,
            br#"{"v":1,"request_id":"req-00000001","action":"shutdown","expires_at":1700000060} trailing"#,
            br#"{"v":1,"request_id":"req-00000001","action":"shutdown","expires_at":1700000060,"title":null}"#,
        ] {
            let result = parse_command(raw, false, NOW, &Limits::default());
            assert!(
                matches!(
                    code_of(result),
                    ErrorCode::Malformed | ErrorCode::MissingField
                ),
                "raw: {}",
                String::from_utf8_lossy(raw)
            );
        }
    }

    #[test]
    fn rejects_missing_required_field() {
        let raw = br#"{"v":1,"request_id":"req-00000001","action":"shutdown"}"#;
        let result = parse_command(raw, false, NOW, &Limits::default());
        assert_eq!(code_of(result), ErrorCode::MissingField);
    }

    #[test]
    fn rejects_invalid_request_id() {
        for id in [
            "short",
            "req-0000000/",
            "req 0000001",
            "请求请求请求请求请求",
            &"a".repeat(65),
        ] {
            let result = parse_command(&shutdown_raw(id, NOW + 60), false, NOW, &Limits::default());
            assert_eq!(
                code_of(result),
                ErrorCode::InvalidRequestId,
                "request_id: {id}"
            );
        }
    }

    #[test]
    fn rejects_invalid_action() {
        let raw =
            br#"{"v":1,"request_id":"req-00000001","action":"reboot","expires_at":1700000060}"#;
        let result = parse_command(raw, false, NOW, &Limits::default());
        assert_eq!(code_of(result), ErrorCode::InvalidAction);
    }

    #[test]
    fn rejects_invalid_expiry() {
        for expires_at in [0_i64, -1, i64::MIN] {
            let result = parse_command(
                &shutdown_raw("req-00000001", expires_at),
                false,
                NOW,
                &Limits::default(),
            );
            assert_eq!(
                code_of(result),
                ErrorCode::InvalidExpiry,
                "expires_at: {expires_at}"
            );
        }
    }

    #[test]
    fn rejects_expired_command() {
        for expires_at in [NOW - 1, NOW] {
            let result = parse_command(
                &shutdown_raw("req-00000001", expires_at),
                false,
                NOW,
                &Limits::default(),
            );
            assert_eq!(code_of(result), ErrorCode::Expired);
        }
    }

    #[test]
    fn rejects_expiry_too_far() {
        let limits = Limits::default();
        let accepted = parse_command(
            &shutdown_raw("req-00000001", NOW + limits.max_validity_secs),
            false,
            NOW,
            &limits,
        );
        assert!(accepted.is_ok());

        let result = parse_command(
            &shutdown_raw("req-00000002", NOW + limits.max_validity_secs + 1),
            false,
            NOW,
            &limits,
        );
        assert_eq!(code_of(result), ErrorCode::ExpiryTooFar);
    }

    #[test]
    fn rejects_shutdown_with_text() {
        let with_title = serde_json::to_vec(&json!({
            "v": 1,
            "request_id": "req-00000001",
            "action": "shutdown",
            "expires_at": NOW + 60,
            "title": "bye",
        }))
        .expect("encode");
        assert_eq!(
            code_of(parse_command(&with_title, false, NOW, &Limits::default())),
            ErrorCode::InvalidTitle
        );

        let with_message = serde_json::to_vec(&json!({
            "v": 1,
            "request_id": "req-00000001",
            "action": "shutdown",
            "expires_at": NOW + 60,
            "message": "bye",
        }))
        .expect("encode");
        assert_eq!(
            code_of(parse_command(&with_message, false, NOW, &Limits::default())),
            ErrorCode::InvalidMessage
        );
    }

    #[test]
    fn rejects_invalid_notify_text() {
        let missing = serde_json::to_vec(&json!({
            "v": 1,
            "request_id": "req-00000001",
            "action": "notify",
            "expires_at": NOW + 60,
            "title": "title",
        }))
        .expect("encode");
        assert_eq!(
            code_of(parse_command(&missing, false, NOW, &Limits::default())),
            ErrorCode::InvalidMessage
        );

        let empty = notify_raw("req-00000002", NOW + 60, "title", "   ");
        assert_eq!(
            code_of(parse_command(&empty, false, NOW, &Limits::default())),
            ErrorCode::InvalidMessage
        );

        let nul = notify_raw("req-00000003", NOW + 60, "title", "line\0break");
        assert_eq!(
            code_of(parse_command(&nul, false, NOW, &Limits::default())),
            ErrorCode::InvalidMessage
        );

        let bell = notify_raw("req-00000006", NOW + 60, "title", "line\u{7}break");
        assert_eq!(
            code_of(parse_command(&bell, false, NOW, &Limits::default())),
            ErrorCode::InvalidMessage
        );

        // 标题仍拒绝全部控制字符。
        let title_newline = notify_raw("req-00000007", NOW + 60, "bad\ntitle", "message");
        assert_eq!(
            code_of(parse_command(
                &title_newline,
                false,
                NOW,
                &Limits::default()
            )),
            ErrorCode::InvalidTitle
        );

        let long_title = notify_raw("req-00000004", NOW + 60, &"t".repeat(201), "message");
        assert_eq!(
            code_of(parse_command(&long_title, false, NOW, &Limits::default())),
            ErrorCode::InvalidTitle
        );

        let long_message = notify_raw("req-00000005", NOW + 60, "title", &"m".repeat(2001));
        assert_eq!(
            code_of(parse_command(&long_message, false, NOW, &Limits::default())),
            ErrorCode::InvalidMessage
        );
    }

    #[test]
    fn notify_allows_standard_line_breaks_and_tabs() {
        let message = "第一行\r\n第二行\t第三列";
        let command = parse_command(
            &notify_raw("req-00000006", NOW + 60, "标题", message),
            false,
            NOW,
            &Limits::default(),
        )
        .expect("line breaks and tabs are allowed in message");
        assert_eq!(command.message.as_deref(), Some(message));
    }

    #[test]
    fn payload_byte_limit_bounds_large_cjk_message() {
        let message = "关".repeat(1400);
        let raw = notify_raw("req-00000008", NOW + 60, "标题", &message);
        assert!(raw.len() > 4096);
        assert_eq!(
            code_of(parse_command(&raw, false, NOW, &Limits::default())),
            ErrorCode::TooLarge
        );
    }

    #[test]
    fn rate_limiter_window_and_burst() {
        let mut limiter = RateLimiter::new(60, 2);
        assert!(limiter.check_and_record(NOW));
        assert!(limiter.check_and_record(NOW));
        assert!(!limiter.check_and_record(NOW));
        assert_eq!(limiter.len(), 2);
        assert!(limiter.check_and_record(NOW + 60));
    }

    #[test]
    fn rate_limits_after_burst() {
        let dir = TempDir::new();
        let limits = Limits {
            max_commands_per_window: 2,
            rate_window_secs: 60,
            ..Limits::default()
        };
        let mut guard = CommandGuard::open(dir.join("dedup.json"), limits).expect("guard");

        for index in 0..2 {
            let raw = shutdown_raw(&format!("req-{index:08}"), NOW + 60);
            assert!(guard.admit(&raw, false, NOW).is_ok());
        }
        let rejected = guard.admit(&shutdown_raw("req-00000009", NOW + 60), false, NOW);
        assert_eq!(code_of(rejected), ErrorCode::RateLimited);

        let later = guard.admit(&shutdown_raw("req-00000010", NOW + 120), false, NOW + 60);
        assert!(later.is_ok());
    }

    #[test]
    fn duplicate_does_not_consume_rate_token() {
        let dir = TempDir::new();
        let limits = Limits {
            max_commands_per_window: 2,
            rate_window_secs: 60,
            ..Limits::default()
        };
        let mut guard = CommandGuard::open(dir.join("dedup.json"), limits).expect("guard");
        let first = shutdown_raw("req-00000001", NOW + 60);

        assert!(guard.admit(&first, false, NOW).is_ok());
        for _ in 0..3 {
            assert_eq!(
                code_of(guard.admit(&first, false, NOW)),
                ErrorCode::DuplicateRequest
            );
        }
        assert!(
            guard
                .admit(&shutdown_raw("req-00000002", NOW + 60), false, NOW)
                .is_ok()
        );
        assert_eq!(
            code_of(guard.admit(&shutdown_raw("req-00000003", NOW + 60), false, NOW)),
            ErrorCode::RateLimited
        );
    }

    #[test]
    fn dedup_persists_across_reopen() {
        let dir = TempDir::new();
        let path = dir.join("dedup.json");
        let raw = shutdown_raw("req-00000001", NOW + 60);

        {
            let mut guard = CommandGuard::open(&path, Limits::default()).expect("guard");
            assert!(guard.admit(&raw, false, NOW).is_ok());
            assert!(guard.is_known_request("req-00000001", NOW));
        }

        let mut guard = CommandGuard::open(&path, Limits::default()).expect("reopen");
        assert!(guard.is_known_request("req-00000001", NOW));
        assert_eq!(
            code_of(guard.admit(&raw, false, NOW)),
            ErrorCode::DuplicateRequest
        );
    }

    #[test]
    fn dedup_entry_expires_with_command() {
        let dir = TempDir::new();
        let path = dir.join("dedup.json");
        let mut guard = CommandGuard::open(&path, Limits::default()).expect("guard");

        assert!(
            guard
                .admit(&shutdown_raw("req-00000001", NOW + 60), false, NOW)
                .is_ok()
        );
        assert!(guard.is_known_request("req-00000001", NOW));

        let after_expiry = NOW + 61;
        assert!(!guard.is_known_request("req-00000001", after_expiry));
        assert!(
            guard
                .admit(
                    &shutdown_raw("req-00000001", after_expiry + 60),
                    false,
                    after_expiry
                )
                .is_ok()
        );
    }

    #[test]
    fn dedup_full_rejects_without_evicting() {
        let dir = TempDir::new();
        let path = dir.join("dedup.json");
        let limits = Limits {
            dedup_capacity: 2,
            max_commands_per_window: 10,
            ..Limits::default()
        };
        let mut guard = CommandGuard::open(&path, limits).expect("guard");

        let first = shutdown_raw("req-00000001", NOW + 60);
        let second = shutdown_raw("req-00000002", NOW + 60);
        assert!(guard.admit(&first, false, NOW).is_ok());
        assert!(guard.admit(&second, false, NOW).is_ok());

        assert_eq!(
            code_of(guard.admit(&shutdown_raw("req-00000003", NOW + 60), false, NOW)),
            ErrorCode::StoreFull
        );
        assert_eq!(guard.dedup_len(), 2);

        // 未过期记录仍然保留，重放同一 ID 仍被拒绝。
        assert_eq!(
            code_of(guard.admit(&first, false, NOW)),
            ErrorCode::DuplicateRequest
        );
        assert!(guard.is_known_request("req-00000001", NOW));
        assert!(guard.is_known_request("req-00000002", NOW));
        assert!(!guard.is_known_request("req-00000003", NOW));

        drop(guard);
        let mut store = DedupStore::open(&path, 2).expect("reopen store");
        assert_eq!(store.len(), 2);
        assert!(store.contains("req-00000001", NOW));
        assert!(store.contains("req-00000002", NOW));
        assert!(!store.contains("req-00000003", NOW));
        assert_eq!(
            store
                .reserve("req-00000003", NOW + 60, NOW)
                .expect_err("full store must reject")
                .code(),
            ErrorCode::StoreFull
        );
        assert_eq!(store.len(), 2);
    }

    #[test]
    fn full_store_accepts_after_records_expire() {
        let dir = TempDir::new();
        let path = dir.join("dedup.json");
        let limits = Limits {
            dedup_capacity: 2,
            max_commands_per_window: 10,
            ..Limits::default()
        };
        let mut guard = CommandGuard::open(&path, limits).expect("guard");

        assert!(
            guard
                .admit(&shutdown_raw("req-00000001", NOW + 10), false, NOW)
                .is_ok()
        );
        assert!(
            guard
                .admit(&shutdown_raw("req-00000002", NOW + 10), false, NOW)
                .is_ok()
        );
        assert_eq!(
            code_of(guard.admit(&shutdown_raw("req-00000003", NOW + 10), false, NOW)),
            ErrorCode::StoreFull
        );

        let later = NOW + 11;
        assert!(
            guard
                .admit(&shutdown_raw("req-00000003", later + 60), false, later)
                .is_ok()
        );
        assert!(!guard.is_known_request("req-00000001", later));
        assert!(guard.is_known_request("req-00000003", later));
    }

    #[test]
    fn over_capacity_store_keeps_all_unexpired_records() {
        let dir = TempDir::new();
        let path = dir.join("dedup.json");

        {
            let limits = Limits {
                dedup_capacity: 3,
                max_commands_per_window: 10,
                ..Limits::default()
            };
            let mut guard = CommandGuard::open(&path, limits).expect("guard");
            for index in 0..3 {
                assert!(
                    guard
                        .admit(
                            &shutdown_raw(&format!("req-{index:08}"), NOW + 100 + index as i64),
                            false,
                            NOW,
                        )
                        .is_ok()
                );
            }
        }

        // 以更小的 capacity 重开：不得淘汰任何未过期记录。
        let mut store = DedupStore::open(&path, 2).expect("reopen store");
        assert_eq!(store.len(), 3);
        for index in 0..3 {
            assert!(store.contains(&format!("req-{index:08}"), NOW));
        }
        assert_eq!(
            store
                .reserve("req-00000009", NOW + 60, NOW)
                .expect_err("full store must reject")
                .code(),
            ErrorCode::StoreFull
        );
        assert_eq!(store.len(), 3);
    }

    #[test]
    fn write_failure_rejects_command() {
        let dir = TempDir::new();
        let path = dir.join("dedup.json");
        let mut guard = CommandGuard::open(&path, Limits::default()).expect("guard opens");

        // 模拟存储路径在 open 之后被替换为不可安全替换的目录。
        fs::create_dir(&path).expect("create conflicting directory");
        let result = guard.admit(&shutdown_raw("req-00000001", NOW + 60), false, NOW);
        assert_eq!(code_of(result), ErrorCode::PersistFailed);
        assert!(guard.dedup_len() == 0);
        assert!(path.is_dir());
    }

    #[test]
    fn parent_file_fails_closed() {
        let dir = TempDir::new();
        let blocker = dir.join("not-a-directory");
        fs::write(&blocker, b"blocker").expect("write blocker");
        let error = CommandGuard::open(blocker.join("dedup.json"), Limits::default())
            .expect_err("must fail closed");
        assert_eq!(error.code(), ErrorCode::StoreCorrupt);
    }

    #[test]
    fn corrupt_store_fails_closed() {
        let dir = TempDir::new();
        let path = dir.join("dedup.json");
        write_private(&path, b"not json");
        let error = CommandGuard::open(&path, Limits::default()).expect_err("must fail closed");
        assert_eq!(error.code(), ErrorCode::StoreCorrupt);

        write_private(&path, br#"{"v":2,"entries":[]}"#);
        let error = CommandGuard::open(&path, Limits::default()).expect_err("must fail closed");
        assert_eq!(error.code(), ErrorCode::StoreCorrupt);
    }

    #[test]
    fn store_has_no_temp_files() {
        let dir = TempDir::new();
        let path = dir.join("dedup.json");
        let mut guard = CommandGuard::open(&path, Limits::default()).expect("guard");
        for index in 0..3 {
            assert!(
                guard
                    .admit(
                        &shutdown_raw(&format!("req-{index:08}"), NOW + 60),
                        false,
                        NOW,
                    )
                    .is_ok()
            );
        }

        let leftovers: Vec<_> = fs::read_dir(&dir.0)
            .expect("read temp dir")
            .filter_map(|entry| entry.ok())
            .filter(|entry| entry.file_name().to_string_lossy().ends_with(".tmp"))
            .collect();
        assert!(leftovers.is_empty(), "temporary files left behind");
    }

    #[cfg(unix)]
    #[test]
    fn new_store_file_permissions_are_0600() {
        use std::os::unix::fs::PermissionsExt;

        let dir = TempDir::new();
        let path = dir.join("dedup.json");
        let mut guard = CommandGuard::open(&path, Limits::default()).expect("guard");
        assert!(
            guard
                .admit(&shutdown_raw("req-00000001", NOW + 60), false, NOW)
                .is_ok()
        );

        let mode = fs::metadata(&path).expect("metadata").permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }

    #[cfg(unix)]
    #[test]
    fn existing_parent_dir_is_usable_without_chmod() {
        use std::os::unix::fs::PermissionsExt;

        let dir = TempDir::new();
        let shared = dir.join("shared");
        fs::create_dir(&shared).expect("create shared dir");
        fs::set_permissions(&shared, fs::Permissions::from_mode(0o755)).expect("chmod shared");

        let path = shared.join("dedup.json");
        let mut guard = CommandGuard::open(&path, Limits::default()).expect("guard");
        assert!(
            guard
                .admit(&shutdown_raw("req-00000001", NOW + 60), false, NOW)
                .is_ok()
        );
        drop(guard);
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
        CommandGuard::open(&path, Limits::default()).expect("reopen existing store");
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o644
        );
        let mode = fs::metadata(&shared)
            .expect("metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o755, "existing parent must not be chmod'ed");
    }

    #[cfg(unix)]
    #[test]
    fn symlinked_store_file_rejected() {
        use std::os::unix::fs::symlink;

        let dir = TempDir::new();
        let target = dir.join("target.json");
        write_private(&target, br#"{"v":1,"entries":[]}"#);
        let link = dir.join("dedup.json");
        symlink(&target, &link).expect("create symlink");

        let error = DedupStore::open(&link, 128).expect_err("must reject symlink");
        assert_eq!(error.code(), ErrorCode::StoreCorrupt);
        assert!(error.message().contains("symlink"));
        assert!(target.exists());
    }

    #[cfg(unix)]
    #[test]
    fn symlinked_parent_dir_rejected() {
        use std::os::unix::fs::symlink;

        let dir = TempDir::new();
        let real = dir.join("real");
        fs::create_dir(&real).expect("create real dir");
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&real, fs::Permissions::from_mode(0o700)).expect("chmod real");
        let link = dir.join("link");
        symlink(&real, &link).expect("create symlink");

        let error = CommandGuard::open(link.join("dedup.json"), Limits::default())
            .expect_err("must reject symlinked parent");
        assert_eq!(error.code(), ErrorCode::StoreCorrupt);
        assert!(error.message().contains("parent"));
    }

    #[test]
    fn missing_parent_dirs_created_private() {
        let dir = TempDir::new();
        let nested = dir.join("nested");
        let parent = nested.join("deeper");
        let path = parent.join("dedup.json");

        let mut guard =
            CommandGuard::open(&path, Limits::default()).expect("guard with missing parent");
        assert!(!parent.exists(), "open must not create directories");
        assert!(
            guard
                .admit(&shutdown_raw("req-00000001", NOW + 60), false, NOW)
                .is_ok()
        );
        assert!(path.is_file());

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let parent_mode = fs::metadata(&parent)
                .expect("parent metadata")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(parent_mode, 0o700);
            let file_mode = fs::metadata(&path)
                .expect("file metadata")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(file_mode, 0o600);
        }
    }

    #[test]
    fn serializes_command_and_response() {
        let command = Command::new("req-00000001", Action::Shutdown, 1_700_000_060);
        assert_eq!(
            serde_json::to_string(&command).expect("serialize"),
            r#"{"v":1,"request_id":"req-00000001","action":"shutdown","expires_at":1700000060}"#
        );

        let notify = Command::new("req-00000002", Action::Notify, 1_700_000_060)
            .with_text("CloverLink", "hello");
        let encoded = serde_json::to_string(&notify).expect("serialize");
        assert!(encoded.contains(r#""action":"notify""#));
        assert!(encoded.contains(r#""title":"CloverLink""#));
        assert!(encoded.contains(r#""message":"hello""#));

        let response = Response::failed("req-00000001", ErrorCode::Expired);
        assert_eq!(
            response.to_json().expect("serialize response"),
            r#"{"v":1,"request_id":"req-00000001","status":"failed","code":"expired"}"#
        );
        assert_eq!(
            serde_json::to_string(&Response::accepted("req-00000002")).expect("serialize"),
            r#"{"v":1,"request_id":"req-00000002","status":"accepted"}"#
        );
        assert_eq!(
            Response::failed("req-00000003", ErrorCode::StoreFull)
                .to_json()
                .expect("serialize response"),
            r#"{"v":1,"request_id":"req-00000003","status":"failed","code":"store_full"}"#
        );
    }
}
