//! Windows-only security helpers for the local IPC endpoint.
//!
//! The local IPC design trusts the calling account, not the machine: a named
//! pipe is created with an explicit, protected DACL that grants access only to
//! the current process token's user SID and to SYSTEM. Remote pipe clients are
//! rejected by the pipe itself. No default DACL is used and no administrator
//! privilege is required.
//!
//! The module provides:
//!
//! * [`create_pipe`] creates a named pipe server with that private DACL.
//! * [`verify_pipe_server`] checks, from the client side, that the pipe server
//!   process runs under the same account. This prevents a same-name pipe
//!   squatter from receiving notification content.
//!
//! Required `windows-sys` features (0.61): `Win32_Foundation`,
//! `Win32_Security`, `Win32_Security_Authorization`, `Win32_System_Pipes` and
//! `Win32_System_Threading`.
//!
//! `create_pipe` and token/process queries use only the current process and
//! objects owned by it, so they do not require elevation.
#![cfg(windows)]

use anyhow::{Context, Result, bail};
use std::{
    ffi::{OsStr, c_void},
    io,
    mem::size_of,
    os::windows::{
        ffi::OsStrExt,
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
    },
    ptr::null_mut,
    slice,
};
use tokio::net::windows::named_pipe::{NamedPipeClient, NamedPipeServer, ServerOptions};
use windows_sys::{
    Win32::{
        Foundation::{
            ERROR_ACCESS_DENIED, ERROR_INSUFFICIENT_BUFFER, HANDLE, INVALID_HANDLE_VALUE, LocalFree,
        },
        Security::Authorization::{
            ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW,
            SDDL_REVISION_1,
        },
        Security::{
            ACL, EqualSid, GetSecurityDescriptorControl, GetSecurityDescriptorDacl,
            GetTokenInformation, IsValidSid, PSECURITY_DESCRIPTOR, PSID, SE_DACL_PROTECTED,
            SECURITY_ATTRIBUTES, TOKEN_QUERY, TOKEN_USER, TokenUser,
        },
        System::{
            Pipes::GetNamedPipeServerProcessId,
            Threading::{
                GetCurrentProcess, OpenProcess, OpenProcessToken, PROCESS_QUERY_LIMITED_INFORMATION,
            },
        },
    },
    core::{BOOL, PWSTR},
};

/// Well-known SIDs that may be granted access to private objects.
const SYSTEM_SID: &str = "S-1-5-18";
const LOCAL_PIPE_PREFIX: &str = r"\\.\pipe\";

/// Owns a `LocalAlloc`-allocated block returned by a Win32 API.
struct LocalMemory(*mut c_void);

impl LocalMemory {
    fn new(ptr: *mut c_void, what: &str) -> Result<Self> {
        if ptr.is_null() {
            bail!("{what} returned a null allocation");
        }
        Ok(Self(ptr))
    }
}

impl Drop for LocalMemory {
    fn drop(&mut self) {
        // LocalFree returns null on success or the original pointer on failure.
        // Either way the block must not be freed again.
        unsafe {
            let _ = LocalFree(self.0);
        }
    }
}

/// A `TOKEN_USER` copied out of a token. The SID lives in `_storage`, which is
/// word-aligned and remains stable for the lifetime of this value.
struct TokenUserInfo {
    _storage: Vec<usize>,
}

impl TokenUserInfo {
    fn sid(&self) -> PSID {
        // SAFETY: GetTokenInformation wrote a TOKEN_USER into this allocation
        // and the storage is at least as large as the reported byte length.
        unsafe { (*(self._storage.as_ptr().cast::<TOKEN_USER>())).User.Sid }
    }
}

fn owned_handle(raw: HANDLE, what: &str) -> Result<OwnedHandle> {
    if raw.is_null() || raw == INVALID_HANDLE_VALUE {
        bail!("{what} returned an invalid handle");
    }
    // SAFETY: callers pass a freshly opened, owned kernel handle and transfer
    // ownership to OwnedHandle, which closes it exactly once.
    Ok(unsafe { OwnedHandle::from_raw_handle(raw) })
}

fn open_process_token(process: HANDLE) -> Result<OwnedHandle> {
    let mut token: HANDLE = null_mut();
    // SAFETY: `process` is a live process handle; `token` is a valid out pointer.
    let ok = unsafe { OpenProcessToken(process, TOKEN_QUERY, &mut token) };
    if ok == 0 {
        bail!("OpenProcessToken failed: {}", io::Error::last_os_error());
    }
    owned_handle(token, "OpenProcessToken")
}

fn current_process_token() -> Result<OwnedHandle> {
    // GetCurrentProcess returns a pseudo-handle that must not be closed.
    // SAFETY: no arguments and the pseudo-handle is always valid for this call.
    let process = unsafe { GetCurrentProcess() };
    open_process_token(process).context("cannot open the current process token")
}

fn token_user(token: HANDLE) -> Result<TokenUserInfo> {
    let mut len: u32 = 0;
    // SAFETY: a null buffer with length 0 is the documented size query.
    let ok = unsafe { GetTokenInformation(token, TokenUser, null_mut(), 0, &mut len) };
    if ok == 0 {
        let error = io::Error::last_os_error();
        if error.raw_os_error() != Some(ERROR_INSUFFICIENT_BUFFER as i32) {
            return Err(error).context("GetTokenInformation(TokenUser) size query failed");
        }
    }
    if len == 0 {
        bail!("GetTokenInformation(TokenUser) reported an empty token user");
    }

    let word = size_of::<usize>();
    let words = (len as usize).div_ceil(word);
    let mut storage = vec![0usize; words];
    // SAFETY: the buffer is at least `len` bytes, word-aligned, and the length
    // passed to the API is the same number reported by the size query.
    let ok = unsafe {
        GetTokenInformation(token, TokenUser, storage.as_mut_ptr().cast(), len, &mut len)
    };
    if ok == 0 {
        bail!(
            "GetTokenInformation(TokenUser) failed: {}",
            io::Error::last_os_error()
        );
    }
    Ok(TokenUserInfo { _storage: storage })
}

fn current_user_info() -> Result<TokenUserInfo> {
    let token = current_process_token()?;
    token_user(token.as_raw_handle())
}

/// Even an explicitly session-attached SYSTEM/service process must not act as
/// a desktop user. No token impersonation, logon or cross-SID selection occurs.
pub fn require_desktop_user() -> Result<()> {
    let user = current_user_info()?;
    let sid = sid_to_string(user.sid())?;
    if service_sid(&sid) {
        bail!(
            "desktop notifications/identity installation require the logged-in user's own account; SYSTEM and service accounts are not allowed"
        );
    }
    Ok(())
}

fn service_sid(sid: &str) -> bool {
    matches!(sid, "S-1-5-18" | "S-1-5-19" | "S-1-5-20") || sid.starts_with("S-1-5-80-")
}

/// Converts a SID into its canonical string form. The result buffer is owned by
/// a `LocalMemory` guard and freed before returning.
fn sid_to_string(sid: PSID) -> Result<String> {
    if sid.is_null() {
        bail!("cannot format a null SID");
    }
    // SAFETY: the pointer is a SID supplied by a security descriptor or token.
    if unsafe { IsValidSid(sid) } == 0 {
        bail!("cannot format an invalid SID");
    }

    let mut raw: PWSTR = null_mut();
    // SAFETY: `raw` is a valid out pointer; the API allocates the string.
    let ok = unsafe { ConvertSidToStringSidW(sid, &mut raw) };
    if ok == 0 {
        bail!(
            "ConvertSidToStringSidW failed: {}",
            io::Error::last_os_error()
        );
    }
    let guard = LocalMemory::new(raw.cast(), "ConvertSidToStringSidW")?;

    // SAFETY: success guarantees a null-terminated UTF-16 string. Bound the walk
    // defensively; a valid SID string is far shorter than this limit.
    let mut len = 0usize;
    while len < 1024 && unsafe { *raw.add(len) } != 0 {
        len += 1;
    }
    if len == 1024 {
        bail!("ConvertSidToStringSidW returned an unterminated string");
    }
    // SAFETY: `len` code units were checked to be inside the allocation.
    let value = String::from_utf16_lossy(unsafe { slice::from_raw_parts(raw, len) });
    drop(guard);
    Ok(value)
}

/// Builds the protected DACL used for private named pipes. Only the current
/// user and SYSTEM receive access; the DACL is protected so it cannot inherit
/// additional entries.
fn private_pipe_sddl(current_user_sid: &str) -> String {
    if current_user_sid == SYSTEM_SID {
        "D:P(A;;GA;;;SY)".to_string()
    } else {
        format!("D:P(A;;GA;;;{current_user_sid})(A;;GA;;;SY)")
    }
}

/// Converts SDDL into an allocated security descriptor and proves that it
/// carries a non-default DACL before it is handed to `CreateNamedPipeW`.
fn security_descriptor_from_sddl(sddl: &str) -> Result<LocalMemory> {
    let wide: Vec<u16> = OsStr::new(sddl).encode_wide().chain(Some(0)).collect();
    let mut descriptor: PSECURITY_DESCRIPTOR = null_mut();
    // SAFETY: `wide` is null-terminated, `descriptor` is a valid out pointer and
    // a null size pointer is accepted by this API.
    let ok = unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            wide.as_ptr(),
            SDDL_REVISION_1,
            &mut descriptor,
            null_mut(),
        )
    };
    if ok == 0 {
        bail!(
            "ConvertStringSecurityDescriptorToSecurityDescriptorW failed: {}",
            io::Error::last_os_error()
        );
    }
    let descriptor = LocalMemory::new(
        descriptor,
        "ConvertStringSecurityDescriptorToSecurityDescriptorW",
    )?;

    let mut dacl_present: BOOL = 0;
    let mut dacl: *mut ACL = null_mut();
    let mut dacl_defaulted: BOOL = 0;
    // SAFETY: `descriptor` points to a valid absolute security descriptor.
    let ok = unsafe {
        GetSecurityDescriptorDacl(
            descriptor.0,
            &mut dacl_present,
            &mut dacl,
            &mut dacl_defaulted,
        )
    };
    if ok == 0 {
        bail!(
            "GetSecurityDescriptorDacl failed: {}",
            io::Error::last_os_error()
        );
    }
    if dacl_present == 0 || dacl.is_null() {
        bail!("generated pipe security descriptor has no DACL");
    }
    if dacl_defaulted != 0 {
        bail!("generated pipe security descriptor uses a defaulted DACL");
    }

    let mut control: u16 = 0;
    let mut revision: u32 = 0;
    // SAFETY: same descriptor as above; out pointers are valid.
    let ok = unsafe { GetSecurityDescriptorControl(descriptor.0, &mut control, &mut revision) };
    if ok == 0 {
        bail!(
            "GetSecurityDescriptorControl failed: {}",
            io::Error::last_os_error()
        );
    }
    if control & SE_DACL_PROTECTED == 0 {
        bail!("generated pipe security descriptor does not have a protected DACL");
    }

    Ok(descriptor)
}

/// Creates a named pipe server with an explicit private DACL.
///
/// The pipe's security descriptor grants `GENERIC_ALL` only to the current
/// process token's user SID and to SYSTEM. It is a protected DACL (`D:P`), so no
/// default or inherited entries are added. `PIPE_REJECT_REMOTE_CLIENTS` is
/// enabled, which refuses remote clients even if they could authenticate.
///
/// `name` must be a full local pipe name such as
/// `\\.\pipe\cloverlink-agent`. `first` controls
/// `FILE_FLAG_FIRST_PIPE_INSTANCE`; use `true` when creating the first instance
/// so an existing squatter makes creation fail instead of being joined.
///
/// This calls `ServerOptions::create_with_security_attributes_raw` and must run
/// inside a Tokio runtime with I/O enabled. It does not require administrator
/// rights: the current process token is queried with `TOKEN_QUERY` and the pipe
/// is created by the caller's own account.
pub fn create_pipe(name: &str, first: bool) -> Result<NamedPipeServer> {
    if !name.starts_with(LOCAL_PIPE_PREFIX) {
        bail!("named pipe name must start with {LOCAL_PIPE_PREFIX}");
    }
    if name.len() == LOCAL_PIPE_PREFIX.len() {
        bail!("named pipe name is empty after the local pipe prefix");
    }
    if name.contains('\0') {
        bail!("named pipe name contains a NUL character");
    }

    let current_user = current_user_info()?;
    let current_user_sid = sid_to_string(current_user.sid())?;
    let sddl = private_pipe_sddl(&current_user_sid);
    let descriptor = security_descriptor_from_sddl(&sddl)?;

    let mut attributes = SECURITY_ATTRIBUTES {
        nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: descriptor.0,
        bInheritHandle: 0,
    };

    let mut options = ServerOptions::new();
    options
        .first_pipe_instance(first)
        .reject_remote_clients(true);

    // SAFETY: `attributes` is a valid SECURITY_ATTRIBUTES whose DACL stays
    // allocated until after CreateNamedPipeW has copied it into the pipe object.
    let server = unsafe {
        options.create_with_security_attributes_raw(
            OsStr::new(name),
            (&mut attributes as *mut SECURITY_ATTRIBUTES).cast::<c_void>(),
        )
    }
    .with_context(|| format!("cannot create named pipe {name} with a private DACL"))?;

    // `descriptor` drops here, freeing the LocalAlloc block. The kernel keeps its
    // own copy of the security descriptor for the pipe.
    Ok(server)
}

/// Verifies that the server end of an opened named pipe runs under the same user
/// account as the current process.
///
/// Call this immediately after `ClientOptions::open` and before sending any
/// request or secret. It:
///
/// 1. asks the pipe for its server process ID (`GetNamedPipeServerProcessId`),
/// 2. opens that process with `PROCESS_QUERY_LIMITED_INFORMATION`,
/// 3. reads the server process token's user SID (`OpenProcessToken` +
///    `GetTokenInformation(TokenUser)`), and
/// 4. compares it with the current process token's user SID (`EqualSid`).
///
/// Same-account IPC is the current trust boundary. A different account, an
/// unreadable server process, or any query failure is rejected with a clear
/// error; this function never treats a failed check as success. It cannot detect
/// a malicious process running in the same account, which is outside this
/// module's security boundary.
pub fn verify_pipe_server(pipe: &NamedPipeClient) -> Result<()> {
    let handle = pipe.as_raw_handle();
    if handle.is_null() {
        bail!("named pipe client has an invalid handle");
    }

    let mut server_pid: u32 = 0;
    // SAFETY: `handle` is a live named pipe client handle and `server_pid` is a
    // valid out pointer.
    let ok = unsafe { GetNamedPipeServerProcessId(handle, &mut server_pid) };
    if ok == 0 {
        bail!(
            "GetNamedPipeServerProcessId failed: {}",
            io::Error::last_os_error()
        );
    }
    if server_pid == 0 {
        bail!("named pipe reports server process ID 0");
    }

    // SAFETY: no handle inheritance; the returned handle is owned by us.
    let process = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, server_pid) };
    if process.is_null() {
        let error = io::Error::last_os_error();
        if error.raw_os_error() == Some(ERROR_ACCESS_DENIED as i32) {
            bail!(
                "cannot query named pipe server process {server_pid}: access denied; \
                 it may run under another account (cross-account IPC is not permitted)"
            );
        }
        bail!("cannot open named pipe server process {server_pid}: {error}");
    }
    let process = owned_handle(process, "OpenProcess")?;

    let server_token = open_process_token(process.as_raw_handle())
        .with_context(|| format!("cannot open token of named pipe server process {server_pid}"))?;
    let server_user = token_user(server_token.as_raw_handle()).with_context(|| {
        format!("cannot read user SID of named pipe server process {server_pid}")
    })?;
    let current_user = current_user_info()?;

    // SAFETY: both SIDs come from valid TOKEN_USER buffers that are still alive.
    if unsafe { EqualSid(server_user.sid(), current_user.sid()) } == 0 {
        let server_sid = sid_to_string(server_user.sid())
            .unwrap_or_else(|_| "<unreadable server SID>".to_owned());
        let current_sid = sid_to_string(current_user.sid())
            .unwrap_or_else(|_| "<unreadable current SID>".to_owned());
        bail!(
            "named pipe server (pid {server_pid}) runs as {server_sid}, but the current user is \
             {current_sid}; cross-account IPC is not permitted"
        );
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn service_tokens_are_never_desktop_users() {
        for sid in ["S-1-5-18", "S-1-5-19", "S-1-5-20", "S-1-5-80-123-456"] {
            assert!(service_sid(sid));
        }
        assert!(!service_sid("S-1-5-21-111-222-333-1001"));
    }

    #[test]
    fn sddl_grants_only_current_user_and_system() {
        let current = "S-1-5-21-111-222-333-1001";
        let sddl = private_pipe_sddl(current);
        assert!(sddl.starts_with("D:P"));
        assert!(sddl.contains("(A;;GA;;;SY)"));
        assert!(sddl.contains(&format!("(A;;GA;;;{current})")));
        for forbidden in ["WD", "BU", "AU", "S-1-1-0", "S-1-5-32-545", "S-1-5-11"] {
            assert!(
                !sddl.contains(forbidden),
                "SDDL contains {forbidden}: {sddl}"
            );
        }
    }

    #[test]
    fn sddl_does_not_duplicate_system() {
        assert_eq!(private_pipe_sddl(SYSTEM_SID), "D:P(A;;GA;;;SY)");
    }

    #[test]
    fn pipe_name_requires_local_prefix() {
        let error = create_pipe("cloverlink", true).unwrap_err();
        assert!(error.to_string().contains(r"\\.\pipe\"));
    }

    #[test]
    fn current_user_sid_is_canonical() {
        let user = current_user_info().unwrap();
        let sid = sid_to_string(user.sid()).unwrap();
        assert!(sid.starts_with("S-1-"));
        assert_eq!(sid, sid_to_string(user.sid()).unwrap());
    }

    #[tokio::test]
    async fn pipe_is_created_and_server_is_same_account() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let name = format!(
            r"\\.\pipe\cloverlink-windows-security-test-{}-{unique}",
            std::process::id()
        );
        let _server = create_pipe(&name, true).unwrap();
        let client = tokio::net::windows::named_pipe::ClientOptions::new()
            .open(&name)
            .unwrap();
        verify_pipe_server(&client).unwrap();
    }
}
