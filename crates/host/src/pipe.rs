use std::{
    io,
    os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle},
    ptr::null_mut,
};
use tokio::net::windows::named_pipe::{
    ClientOptions, NamedPipeClient, NamedPipeServer, ServerOptions,
};
use windows_sys::Win32::{
    Foundation::{HANDLE, LocalFree},
    Security::{
        Authorization::{
            ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW,
        },
        GetTokenInformation, SECURITY_ATTRIBUTES, TOKEN_QUERY, TOKEN_USER, TokenUser,
    },
    System::{
        Pipes::GetNamedPipeServerProcessId,
        Threading::{
            GetCurrentProcess, OpenProcess, OpenProcessToken, PROCESS_QUERY_LIMITED_INFORMATION,
        },
    },
};
fn current_user_sid() -> io::Result<String> {
    // SAFETY: this pseudo handle needs no cleanup.
    sid(unsafe { GetCurrentProcess() })
}
fn sid(process: HANDLE) -> io::Result<String> {
    let mut raw = null_mut();
    // SAFETY: `GetCurrentProcess` returns the current process pseudo-handle and `&mut raw` receives an owned token handle.
    if unsafe { OpenProcessToken(process, TOKEN_QUERY, &mut raw) } == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `OpenProcessToken` succeeded, transferring sole ownership of `raw` to `OwnedHandle`.
    let token = unsafe { OwnedHandle::from_raw_handle(raw) };
    let mut needed = 0u32;
    // SAFETY: Null buffer query writes the required `TOKEN_USER` byte size into `needed`.
    unsafe {
        GetTokenInformation(token.as_raw_handle(), TokenUser, null_mut(), 0, &mut needed);
    }
    if needed == 0 {
        return Err(io::Error::last_os_error());
    }
    let mut memory = vec![0usize; (needed as usize).div_ceil(size_of::<usize>())];
    // SAFETY: `memory` is `usize`-aligned and at least `needed` bytes long.
    if unsafe {
        GetTokenInformation(
            token.as_raw_handle(),
            TokenUser,
            memory.as_mut_ptr().cast(),
            needed,
            &mut needed,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `GetTokenInformation(TokenUser)` succeeded and initialized `TOKEN_USER` at the start of `memory`.
    let user = unsafe { &*memory.as_ptr().cast::<TOKEN_USER>() };
    let mut text = null_mut();
    // SAFETY: `user.User.Sid` points into initialized `memory` and `&mut text` receives a `LocalAlloc` UTF-16 string.
    if unsafe { ConvertSidToStringSidW(user.User.Sid, &mut text) } == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `text` is a NUL-terminated UTF-16 string allocated by `ConvertSidToStringSidW` and freed once with `LocalFree`.
    let sid = unsafe {
        let mut length = 0;
        while *text.add(length) != 0 {
            length += 1;
        }
        let value =
            String::from_utf16(std::slice::from_raw_parts(text, length)).map_err(io::Error::other);
        LocalFree(text.cast());
        value?
    };
    Ok(sid)
}

pub fn pipe_name() -> io::Result<String> {
    Ok(format!(
        r"\\.\pipe\MyGOHarness.Service.{}",
        current_user_sid()?
    ))
}

fn secure_pipe(name: &str, first: bool) -> io::Result<NamedPipeServer> {
    let sid = current_user_sid()?;
    let sddl = format!("D:P(A;;GA;;;{sid})")
        .encode_utf16()
        .chain([0])
        .collect::<Vec<_>>();
    let mut descriptor = null_mut();
    // SAFETY: `sddl` is NUL-terminated UTF-16 and `&mut descriptor` receives a `LocalAlloc` security descriptor.
    if unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl.as_ptr(),
            1,
            &mut descriptor,
            null_mut(),
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    let mut attrs = SECURITY_ATTRIBUTES {
        nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: descriptor,
        bInheritHandle: 0,
    };
    // SAFETY: `attrs` points to a valid `SECURITY_ATTRIBUTES` with `descriptor` alive across pipe creation.
    let result = unsafe {
        ServerOptions::new()
            .first_pipe_instance(first)
            .reject_remote_clients(true)
            .create_with_security_attributes_raw(
                name,
                (&mut attrs as *mut SECURITY_ATTRIBUTES).cast(),
            )
    };
    // SAFETY: `descriptor` was allocated by `ConvertStringSecurityDescriptorToSecurityDescriptorW` and is freed once here.
    unsafe {
        LocalFree(descriptor);
    }
    result
}
pub struct Listener(String, tokio::sync::Mutex<NamedPipeServer>);
impl Listener {
    pub fn bind(name: &std::path::Path) -> io::Result<Self> {
        let name = name.to_str().ok_or(io::ErrorKind::InvalidInput)?;
        Ok(Self(name.into(), secure_pipe(name, true)?.into()))
    }
    pub async fn accept(&self) -> io::Result<(NamedPipeServer, ())> {
        let mut pipe = self.1.lock().await;
        pipe.connect().await?;
        Ok((
            std::mem::replace(&mut *pipe, secure_pipe(&self.0, false)?),
            (),
        ))
    }
}
pub fn client() -> io::Result<NamedPipeClient> {
    let pipe = ClientOptions::new().open(pipe_name()?)?;
    let mut pid = 0;
    // SAFETY: query a connected pipe; only adopt the process handle on success.
    let process = unsafe {
        if GetNamedPipeServerProcessId(pipe.as_raw_handle(), &mut pid) == 0 {
            return Err(io::Error::last_os_error());
        }
        let raw = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid);
        if raw.is_null() {
            return Err(io::Error::last_os_error());
        }
        OwnedHandle::from_raw_handle(raw)
    };
    if sid(process.as_raw_handle())? != current_user_sid()? {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    Ok(pipe)
}
