use std::{
    env,
    ffi::{OsStr, OsString, c_void},
    fs::{self, File, OpenOptions},
    io::{self, Seek, SeekFrom, Write},
    mem::size_of,
    os::windows::{
        ffi::{OsStrExt, OsStringExt},
        fs::OpenOptionsExt,
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
        process::CommandExt,
    },
    path::{Path, PathBuf},
    process::{Command, Stdio},
    ptr::{null, null_mut},
    sync::OnceLock,
};

use windows_sys::{
    Win32::{
        Foundation::{ERROR_FILE_NOT_FOUND, ERROR_SUCCESS, WAIT_ABANDONED, WAIT_OBJECT_0},
        Globalization::{CSTR_EQUAL, CompareStringOrdinal},
        Security::{GetTokenInformation, TOKEN_ELEVATION, TOKEN_QUERY, TokenElevation},
        Storage::FileSystem::{
            DELETE, FILE_DISPOSITION_FLAG_DELETE, FILE_DISPOSITION_FLAG_POSIX_SEMANTICS,
            FILE_DISPOSITION_INFO_EX, FileDispositionInfoEx, SetFileInformationByHandle,
        },
        System::{
            Com::{
                CLSCTX_INPROC_SERVER, COINIT_APARTMENTTHREADED, CoCreateInstance, CoInitializeEx,
                CoTaskMemFree, CoUninitialize,
            },
            Registry::{
                HKEY, HKEY_CURRENT_USER, KEY_QUERY_VALUE, KEY_SET_VALUE, REG_DWORD, REG_EXPAND_SZ,
                REG_OPTION_NON_VOLATILE, REG_SZ, RegCloseKey, RegCreateKeyExW, RegDeleteValueW,
                RegOpenKeyExW, RegQueryValueExW, RegSetValueExW,
            },
            Threading::{
                CreateMutexW, GetCurrentProcess, OpenProcessToken, ReleaseMutex,
                WaitForSingleObject,
            },
        },
        UI::{
            Shell::{FOLDERID_Desktop, FOLDERID_Programs, SHGetKnownFolderPath},
            WindowsAndMessaging::{
                HWND_BROADCAST, SMTO_ABORTIFHUNG, SendMessageTimeoutW, WM_SETTINGCHANGE,
            },
        },
    },
    core::GUID,
};

const APP_KEY: &str = "Software\\MyGo Harness";
const LAUNCHER_VALUE: &str = "Launcher";
const PATH_ADDED_VALUE: &str = "LauncherPathAdded";
const ENV_KEY: &str = "Environment";
const LINK_NAME: &str = "MyGo Harness.lnk";
const CREATE_NO_WINDOW: u32 = 0x08000000;

// Keep a share-delete handle so an already running tray can reinstall itself
// after its original executable path has been removed by another process.
static CURRENT_IMAGE: OnceLock<File> = OnceLock::new();

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Scope {
    User,
    System,
}

impl Scope {
    pub fn check(self) -> io::Result<()> {
        match self {
            Self::User => Ok(()),
            Self::System => {
                let mut token = null_mut();
                if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) } == 0 {
                    return Err(io::Error::last_os_error());
                }
                let token = unsafe { OwnedHandle::from_raw_handle(token) };
                let mut elevation = TOKEN_ELEVATION::default();
                let mut length = 0;
                if unsafe {
                    GetTokenInformation(
                        token.as_raw_handle(),
                        TokenElevation,
                        (&mut elevation as *mut TOKEN_ELEVATION).cast(),
                        size_of::<TOKEN_ELEVATION>() as u32,
                        &mut length,
                    )
                } == 0
                {
                    return Err(io::Error::last_os_error());
                }
                if elevation.TokenIsElevated == 0 {
                    Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "--system requires an elevated administrator; user installation is available without --system",
                    ))
                } else {
                    Err(io::Error::new(
                        io::ErrorKind::Unsupported,
                        "Windows system installation and SCM services are not supported in this version; omit --system for the user service",
                    ))
                }
            }
        }
    }

    pub fn binary(self) -> io::Result<PathBuf> {
        self.check()?;
        Ok(local_data()?.join("bin").join("mygo.exe"))
    }
}

pub(crate) fn local_data() -> io::Result<PathBuf> {
    env::var_os("LOCALAPPDATA")
        .map(PathBuf::from)
        .filter(|p| p.is_absolute())
        .map(|p| p.join("MyGo Harness"))
        .ok_or_else(|| io::Error::other("LOCALAPPDATA must be an absolute path"))
}

pub(crate) fn wide(value: &OsStr) -> Vec<u16> {
    value.encode_wide().chain(Some(0)).collect()
}

fn reg_error(code: u32) -> io::Error {
    io::Error::from_raw_os_error(code as i32)
}

pub(crate) struct Key(HKEY);

impl Key {
    pub(crate) fn open(path: &str, write: bool, create: bool) -> io::Result<Option<Self>> {
        let mut key = null_mut();
        let flags = KEY_QUERY_VALUE | if write { KEY_SET_VALUE } else { 0 };
        let path = wide(OsStr::new(path));
        let result = unsafe {
            if create {
                RegCreateKeyExW(
                    HKEY_CURRENT_USER,
                    path.as_ptr(),
                    0,
                    null_mut(),
                    REG_OPTION_NON_VOLATILE,
                    flags,
                    null(),
                    &mut key,
                    null_mut(),
                )
            } else {
                RegOpenKeyExW(HKEY_CURRENT_USER, path.as_ptr(), 0, flags, &mut key)
            }
        };
        match result {
            ERROR_SUCCESS => Ok(Some(Self(key))),
            ERROR_FILE_NOT_FOUND if !create => Ok(None),
            code => Err(reg_error(code)),
        }
    }

    pub(crate) fn read(&self, name: &str) -> io::Result<Option<(u32, Vec<u8>)>> {
        let name = wide(OsStr::new(name));
        let mut kind = 0;
        let mut len = 0u32;
        let result = unsafe {
            RegQueryValueExW(
                self.0,
                name.as_ptr(),
                null(),
                &mut kind,
                null_mut(),
                &mut len,
            )
        };
        if result == ERROR_FILE_NOT_FOUND {
            return Ok(None);
        }
        if result != ERROR_SUCCESS {
            return Err(reg_error(result));
        }
        if len > 1_048_576 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "registry value is too large",
            ));
        }
        let mut bytes = vec![0; len as usize];
        let result = unsafe {
            RegQueryValueExW(
                self.0,
                name.as_ptr(),
                null(),
                &mut kind,
                bytes.as_mut_ptr(),
                &mut len,
            )
        };
        if result != ERROR_SUCCESS {
            return Err(reg_error(result));
        }
        bytes.truncate(len as usize);
        Ok(Some((kind, bytes)))
    }

    pub(crate) fn string(&self, name: &str) -> io::Result<Option<(u32, OsString)>> {
        let Some((kind, bytes)) = self.read(name)? else {
            return Ok(None);
        };
        if !matches!(kind, REG_SZ | REG_EXPAND_SZ) || bytes.len() % 2 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("registry {name} is not a string"),
            ));
        }
        let mut words: Vec<u16> = bytes
            .chunks_exact(2)
            .map(|b| u16::from_ne_bytes([b[0], b[1]]))
            .collect();
        if words.last() == Some(&0) {
            words.pop();
        }
        if words.contains(&0) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("registry {name} contains NUL"),
            ));
        }
        Ok(Some((kind, OsString::from_wide(&words))))
    }

    pub(crate) fn set_string(&self, name: &str, value: &OsStr, kind: u32) -> io::Result<()> {
        let words = wide(value);
        let bytes =
            unsafe { std::slice::from_raw_parts(words.as_ptr().cast::<u8>(), words.len() * 2) };
        self.set(name, kind, bytes)
    }

    pub(crate) fn set(&self, name: &str, kind: u32, bytes: &[u8]) -> io::Result<()> {
        let name = wide(OsStr::new(name));
        let result = unsafe {
            RegSetValueExW(
                self.0,
                name.as_ptr(),
                0,
                kind,
                bytes.as_ptr(),
                bytes.len() as u32,
            )
        };
        if result == ERROR_SUCCESS {
            Ok(())
        } else {
            Err(reg_error(result))
        }
    }

    pub(crate) fn delete(&self, name: &str) -> io::Result<bool> {
        let name = wide(OsStr::new(name));
        match unsafe { RegDeleteValueW(self.0, name.as_ptr()) } {
            ERROR_SUCCESS => Ok(true),
            ERROR_FILE_NOT_FOUND => Ok(false),
            code => Err(reg_error(code)),
        }
    }
}

impl Drop for Key {
    fn drop(&mut self) {
        unsafe {
            RegCloseKey(self.0);
        }
    }
}

pub fn launcher_installed() -> io::Result<bool> {
    Ok(Key::open(APP_KEY, false, false)?
        .map(|key| key.read(LAUNCHER_VALUE))
        .transpose()?
        .flatten()
        .is_some_and(|(kind, data)| kind == REG_DWORD && data == 1u32.to_ne_bytes()))
}

pub(crate) fn same_path(a: &OsStr, b: &OsStr) -> bool {
    let norm = |s: &OsStr| -> Vec<u16> {
        let mut v: Vec<_> = s.encode_wide().collect();
        if v.len() >= 2 && v.first() == Some(&(b'"' as u16)) && v.last() == Some(&(b'"' as u16)) {
            v.remove(0);
            v.pop();
        }
        while matches!(v.last(), Some(47 | 92)) {
            v.pop();
        }
        v
    };
    let (a, b) = (norm(a), norm(b));
    unsafe {
        CompareStringOrdinal(a.as_ptr(), a.len() as i32, b.as_ptr(), b.len() as i32, 1)
            == CSTR_EQUAL
    }
}

fn change_path(dir: &Path, add: bool) -> io::Result<bool> {
    let dir = dir.as_os_str();
    if dir.encode_wide().any(|c| matches!(c, 0 | 34 | 59)) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "installation directory cannot be represented in PATH",
        ));
    }
    let Some(key) = Key::open(ENV_KEY, true, add)? else {
        return Ok(false);
    };
    let (kind, current) = key
        .string("Path")?
        .unwrap_or((REG_EXPAND_SZ, OsString::new()));
    let words: Vec<_> = current.encode_wide().collect();
    let entries: Vec<_> = words
        .split(|c| *c == b';' as u16)
        .map(OsString::from_wide)
        .collect();
    let exists = entries.iter().any(|e| same_path(e, dir));
    if exists == add {
        return Ok(false);
    }
    let mut kept: Vec<_> = entries
        .into_iter()
        .filter(|entry| !same_path(entry, dir))
        .collect();
    if add {
        if kept.len() == 1 && kept[0].is_empty() {
            kept.clear();
        }
        kept.push(dir.to_os_string());
    }
    let mut result = OsString::new();
    for (i, entry) in kept.iter().enumerate() {
        if i > 0 {
            result.push(";");
        }
        result.push(entry);
    }
    key.set_string("Path", &result, kind)?;
    let environment = wide(OsStr::new("Environment"));
    unsafe {
        SendMessageTimeoutW(
            HWND_BROADCAST,
            WM_SETTINGCHANGE,
            0,
            environment.as_ptr() as isize,
            SMTO_ABORTIFHUNG,
            5000,
            null_mut(),
        );
    }
    Ok(true)
}

struct ComObject(*mut c_void);
impl Drop for ComObject {
    fn drop(&mut self) {
        unsafe {
            let table = *(self.0 as *mut *const *const c_void);
            let release: unsafe extern "system" fn(*mut c_void) -> u32 =
                std::mem::transmute(*table.add(2));
            release(self.0);
        }
    }
}
fn hresult(result: i32) -> io::Result<()> {
    if result < 0 {
        Err(io::Error::other(format!(
            "Windows shell error 0x{:08x}",
            result as u32
        )))
    } else {
        Ok(())
    }
}

fn known_folder(id: &GUID) -> io::Result<PathBuf> {
    let mut ptr = null_mut();
    hresult(unsafe { SHGetKnownFolderPath(id, 0, null_mut(), &mut ptr) })?;
    if ptr.is_null() {
        return Err(io::Error::other("Windows returned an empty folder path"));
    }
    let path = unsafe {
        let mut len = 0;
        while *ptr.add(len) != 0 {
            len += 1;
        }
        let path = PathBuf::from(OsString::from_wide(std::slice::from_raw_parts(ptr, len)));
        CoTaskMemFree(ptr.cast());
        path
    };
    Ok(path)
}

fn shortcut_paths() -> io::Result<[PathBuf; 2]> {
    let init = unsafe { CoInitializeEx(null(), COINIT_APARTMENTTHREADED as u32) };
    if init < 0 && init as u32 != 0x80010106 {
        hresult(init)?;
    }
    let result = (|| {
        Ok([
            known_folder(&FOLDERID_Desktop)?.join(LINK_NAME),
            known_folder(&FOLDERID_Programs)?.join(LINK_NAME),
        ])
    })();
    if init >= 0 {
        unsafe {
            CoUninitialize();
        }
    }
    result
}

fn create_shortcut(path: &Path, target: &Path) -> io::Result<()> {
    const CLSID_SHELL_LINK: GUID = GUID::from_u128(0x00021401_0000_0000_c000_000000000046);
    const IID_SHELL_LINK_W: GUID = GUID::from_u128(0x000214f9_0000_0000_c000_000000000046);
    const IID_PERSIST_FILE: GUID = GUID::from_u128(0x0000010b_0000_0000_c000_000000000046);
    let init = unsafe { CoInitializeEx(null(), COINIT_APARTMENTTHREADED as u32) };
    // RPC_E_CHANGED_MODE means the caller has already initialized COM with another model.
    if init < 0 && init as u32 != 0x80010106 {
        hresult(init)?;
    }
    let result = (|| {
        let mut link = null_mut();
        hresult(unsafe {
            CoCreateInstance(
                &CLSID_SHELL_LINK,
                null_mut(),
                CLSCTX_INPROC_SERVER,
                &IID_SHELL_LINK_W,
                &mut link,
            )
        })?;
        let link = ComObject(link);
        unsafe {
            let table = *(link.0 as *mut *const *const c_void);
            let set_path: unsafe extern "system" fn(*mut c_void, *const u16) -> i32 =
                std::mem::transmute(*table.add(20));
            let set_work: unsafe extern "system" fn(*mut c_void, *const u16) -> i32 =
                std::mem::transmute(*table.add(9));
            let set_show: unsafe extern "system" fn(*mut c_void, i32) -> i32 =
                std::mem::transmute(*table.add(15));
            hresult(set_path(link.0, wide(target.as_os_str()).as_ptr()))?;
            if let Some(parent) = target.parent() {
                hresult(set_work(link.0, wide(parent.as_os_str()).as_ptr()))?;
            }
            hresult(set_show(link.0, 7))?;
            let query: unsafe extern "system" fn(
                *mut c_void,
                *const GUID,
                *mut *mut c_void,
            ) -> i32 = std::mem::transmute(*table);
            let mut persist = null_mut();
            hresult(query(link.0, &IID_PERSIST_FILE, &mut persist))?;
            let persist = ComObject(persist);
            let table = *(persist.0 as *mut *const *const c_void);
            let save: unsafe extern "system" fn(*mut c_void, *const u16, i32) -> i32 =
                std::mem::transmute(*table.add(6));
            hresult(save(persist.0, wide(path.as_os_str()).as_ptr(), 1))
        }
    })();
    if init >= 0 {
        unsafe {
            CoUninitialize();
        }
    }
    result
}

fn old_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(".old");
    name.into()
}

pub(crate) struct OperationLock(OwnedHandle);
impl Drop for OperationLock {
    fn drop(&mut self) {
        unsafe {
            ReleaseMutex(self.0.as_raw_handle());
        }
    }
}
fn named_lock(kind: &str, dest: &Path) -> io::Result<OperationLock> {
    // The binary's parent remains present across update renames. Resolve only the
    // parent, so replacing the file cannot change the lock name. Service locking
    // uses its stable configured path even before installation creates the parent.
    let normalized = if kind == "Binary" {
        dest.parent()
            .zip(dest.file_name())
            .and_then(|(parent, name)| fs::canonicalize(parent).ok().map(|dir| dir.join(name)))
            .unwrap_or_else(|| dest.to_path_buf())
    } else {
        dest.to_path_buf()
    };
    let normalized = normalized.as_os_str().to_string_lossy().to_lowercase();
    let bytes: Vec<u8> = normalized
        .encode_utf16()
        .flat_map(u16::to_le_bytes)
        .collect();
    let name = wide(OsStr::new(&format!(
        r"Global\MyGOHarness.{kind}.{}",
        blake3::hash(&bytes).to_hex()
    )));
    let handle = unsafe { CreateMutexW(null(), 0, name.as_ptr()) };
    if handle.is_null() {
        return Err(io::Error::last_os_error());
    }
    let handle = unsafe { OwnedHandle::from_raw_handle(handle) };
    match unsafe { WaitForSingleObject(handle.as_raw_handle(), 30_000) } {
        WAIT_OBJECT_0 | WAIT_ABANDONED => Ok(OperationLock(handle)),
        _ => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "timed out waiting for another binary operation",
        )),
    }
}

pub(crate) fn service_lock(scope: Scope) -> io::Result<OperationLock> {
    named_lock("Service", &scope.binary()?)
}

pub(crate) fn binary_lock(dest: &Path) -> io::Result<OperationLock> {
    named_lock("Binary", dest)
}

pub fn replace_binary(temp: &Path, dest: &Path) -> io::Result<()> {
    let _lock = binary_lock(dest)?;
    let old = old_path(dest);
    // Preserve and recover the previous image if an earlier rollback was interrupted.
    if !dest.try_exists()? && old.try_exists()? {
        fs::rename(&old, dest)?;
    }
    match fs::remove_file(&old) {
        Ok(()) => (),
        Err(e) if e.kind() == io::ErrorKind::NotFound => (),
        Err(e) => return Err(e),
    }
    let had_old = match fs::rename(dest, &old) {
        Ok(()) => true,
        Err(e) if e.kind() == io::ErrorKind::NotFound => false,
        Err(e) => return Err(e),
    };
    if let Err(error) = fs::rename(temp, dest) {
        if had_old && let Err(rollback) = fs::rename(&old, dest) {
            return Err(io::Error::other(format!(
                "replacement failed: {error}; rollback failed: {rollback}; previous executable remains at {}",
                old.display()
            )));
        }
        return Err(error);
    }
    // Windows can keep the old image locked until its processes exit.
    if had_old && fs::remove_file(&old).is_err() {
        let _ = unlink_running_binary(&old);
    }
    Ok(())
}

pub fn cleanup_old() {
    let current = env::current_exe().ok();
    if let Some(path) = current.as_ref()
        && let Ok(file) = File::open(path)
    {
        let _ = CURRENT_IMAGE.set(file);
    }
    let installed = Scope::User.binary().ok();
    for path in [current.as_ref(), installed.as_ref()].into_iter().flatten() {
        if let Ok(_lock) = binary_lock(path)
            && path.try_exists().unwrap_or(false)
        {
            let old = old_path(path);
            if fs::remove_file(&old).is_err() {
                let _ = unlink_running_binary(&old);
            }
        }
    }
    if let Some(path) = installed
        && let Ok(_lock) = binary_lock(&path)
        && let Some(dir) = path.parent()
        && let Ok(entries) = fs::read_dir(dir)
    {
        for entry in entries.flatten() {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name.starts_with(".mygo-uninstall-")
                && name.ends_with(".old")
                && entry.file_type().is_ok_and(|kind| kind.is_file())
            {
                let _ = fs::remove_file(entry.path());
            }
        }
    }
}

pub(crate) fn ensure_binary(scope: Scope) -> io::Result<()> {
    let dest = scope.binary()?;
    let current = env::current_exe()?;
    if same_path(current.as_os_str(), dest.as_os_str()) && dest.try_exists()? {
        return Ok(());
    }
    let mut source = match File::open(&current) {
        Ok(file) => file,
        Err(error) => match CURRENT_IMAGE.get() {
            Some(file) => file.try_clone()?,
            None => return Err(error),
        },
    };
    source.seek(SeekFrom::Start(0))?;
    let dir = dest
        .parent()
        .ok_or_else(|| io::Error::other("invalid executable path"))?;
    fs::create_dir_all(dir)?;
    let mut temporary = tempfile::Builder::new()
        .prefix(".mygo-")
        .suffix(".tmp")
        .tempfile_in(dir)?;
    io::copy(&mut source, &mut temporary)?;
    temporary.flush()?;
    temporary.as_file().sync_all()?;
    replace_binary(temporary.path(), &dest)?;
    Ok(())
}

pub fn install(scope: Scope) -> io::Result<()> {
    scope.check()?;
    let _lock = service_lock(scope)?;
    let already_installed = launcher_installed()?;
    let paths = shortcut_paths()?;
    if !already_installed {
        for path in &paths {
            if path.try_exists()? {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "a MyGo Harness shortcut already exists; remove or rename it before installing",
                ));
            }
        }
    }
    ensure_binary(scope)?;
    let binary = scope.binary()?;
    let mut path_added = false;
    let result: io::Result<()> = (|| {
        for path in &paths {
            create_shortcut(path, &binary)?;
        }
        path_added = change_path(binary.parent().unwrap(), true)?;
        let key = Key::open(APP_KEY, true, true)?.unwrap();
        let previously_added = key
            .read(PATH_ADDED_VALUE)?
            .is_some_and(|(kind, data)| kind == REG_DWORD && data == 1u32.to_ne_bytes());
        key.set(
            PATH_ADDED_VALUE,
            REG_DWORD,
            &(u32::from(path_added || previously_added)).to_ne_bytes(),
        )?;
        key.set(LAUNCHER_VALUE, REG_DWORD, &1u32.to_ne_bytes())?;
        Ok(())
    })();
    if result.is_err() && !already_installed {
        for path in &paths {
            let _ = fs::remove_file(path);
        }
        if path_added {
            let _ = change_path(binary.parent().unwrap(), false);
        }
        if let Ok(Some(key)) = Key::open(APP_KEY, true, false) {
            let _ = key.delete(PATH_ADDED_VALUE);
            let _ = key.delete(LAUNCHER_VALUE);
        }
    }
    result?;
    println!("installed launcher at {}", binary.display());
    Ok(())
}

fn unlink_running_binary(path: &Path) -> io::Result<()> {
    let file = OpenOptions::new().access_mode(DELETE).open(path)?;
    let flags = FILE_DISPOSITION_INFO_EX {
        Flags: FILE_DISPOSITION_FLAG_DELETE | FILE_DISPOSITION_FLAG_POSIX_SEMANTICS,
    };
    if unsafe {
        SetFileInformationByHandle(
            file.as_raw_handle(),
            FileDispositionInfoEx,
            (&flags as *const FILE_DISPOSITION_INFO_EX).cast(),
            size_of::<FILE_DISPOSITION_INFO_EX>() as u32,
        )
    } == 0
    {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

pub(crate) fn remove_binary(scope: Scope) -> io::Result<()> {
    let binary = scope.binary()?;
    let _lock = binary_lock(&binary)?;
    match fs::symlink_metadata(&binary) {
        Ok(meta) if meta.is_file() => (),
        Ok(_) => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "installed executable is not a regular file",
            ));
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    }
    if unlink_running_binary(&binary).is_ok() {
        return Ok(());
    }
    // Give this removal a unique name so it can never delete an updater's rollback file.
    let mut tombstone = tempfile::Builder::new()
        .prefix(".mygo-uninstall-")
        .suffix(".old")
        .tempfile_in(binary.parent().unwrap())?
        .into_temp_path();
    fs::remove_file(&tombstone)?;
    let helper = tempfile::Builder::new()
        .prefix("mygo-remove-")
        .suffix(".vbs")
        .tempfile()?;
    let (mut file, path) = helper.keep().map_err(|e| e.error)?;
    let script = b"On Error Resume Next\r\nSet f = CreateObject(\"Scripting.FileSystemObject\")\r\nDo While f.FileExists(WScript.Arguments(0))\r\n f.DeleteFile WScript.Arguments(0), True\r\n If f.FileExists(WScript.Arguments(0)) Then WScript.Sleep 1000\r\nLoop\r\nf.DeleteFile WScript.ScriptFullName, True\r\n";
    if let Err(error) = file.write_all(script) {
        let _ = fs::remove_file(&path);
        return Err(error);
    }
    drop(file);
    if let Err(error) = fs::rename(&binary, &tombstone) {
        let _ = fs::remove_file(&path);
        return Err(error);
    }
    // A regular delete may wait for open image handles, but this unique name
    // leaves the installation path immediately available for reinstalling.
    if fs::remove_file(&tombstone).is_ok() {
        let _ = fs::remove_file(&path);
        return Ok(());
    }
    let result = Command::new(
        env::var_os("SystemRoot")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(r"C:\Windows"))
            .join("System32\\wscript.exe"),
    )
    .creation_flags(CREATE_NO_WINDOW)
    .args([
        OsStr::new("//B"),
        OsStr::new("//Nologo"),
        path.as_os_str(),
        tombstone.as_os_str(),
    ])
    .stdin(Stdio::null())
    .stdout(Stdio::null())
    .stderr(Stdio::null())
    .spawn();
    if let Err(error) = result {
        let _ = fs::remove_file(&path);
        if let Err(rollback) = fs::rename(&tombstone, &binary) {
            tombstone.disable_cleanup(true);
            return Err(io::Error::other(format!(
                "could not start removal helper: {error}; restore failed: {rollback}; executable remains at {}",
                tombstone.display()
            )));
        }
        return Err(error);
    }
    // The helper owns deletion of the renamed executable after all images close.
    tombstone.disable_cleanup(true);
    Ok(())
}

pub fn remove_launcher(scope: Scope) -> io::Result<()> {
    scope.check()?;
    let _lock = service_lock(scope)?;
    remove_launcher_locked(scope)
}

pub(crate) fn remove_launcher_locked(scope: Scope) -> io::Result<()> {
    scope.check()?;
    let binary = scope.binary()?;
    if let Some(key) = Key::open(APP_KEY, true, false)? {
        if launcher_installed()? {
            for path in shortcut_paths()? {
                match fs::remove_file(path) {
                    Ok(()) => (),
                    Err(e) if e.kind() == io::ErrorKind::NotFound => (),
                    Err(e) => return Err(e),
                }
            }
            if key
                .read(PATH_ADDED_VALUE)?
                .is_some_and(|(kind, data)| kind == REG_DWORD && data == 1u32.to_ne_bytes())
            {
                change_path(binary.parent().unwrap(), false)?;
            }
            key.delete(PATH_ADDED_VALUE)?;
            key.delete(LAUNCHER_VALUE)?;
        }
    }
    if !crate::service::is_installed(scope)? {
        remove_binary(scope)?;
    }
    println!("uninstalled launcher");
    Ok(())
}
