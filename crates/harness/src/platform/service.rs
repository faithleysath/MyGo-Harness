use std::{
    io,
    process::{Command, Stdio},
};

#[cfg(target_os = "macos")]
pub fn app_launch(args: &[String]) -> bool {
    use std::{io::IsTerminal, os::unix::process::parent_id};
    (matches!(args,[arg] if arg.starts_with("-psn_"))
        || (args.is_empty()
            && !io::stdin().is_terminal()
            && !io::stdout().is_terminal()
            && parent_id() == 1))
        && std::env::current_exe()
            .is_ok_and(|p| p.ends_with("MyGo Harness.app/Contents/MacOS/mygo"))
}

pub fn start() -> io::Result<()> {
    let exe = std::env::current_exe()?;
    #[cfg(target_os = "macos")]
    if exe == super::home()?.join("Applications/MyGo Harness.app/Contents/MacOS/mygo") {
        let target = format!(
            "gui/{}/{}",
            rustix::process::geteuid().as_raw(),
            super::BUNDLE_ID
        );
        if Command::new("/bin/launchctl")
            .args(["kickstart", &target])
            .stderr(Stdio::null())
            .status()?
            .success()
        {
            return Ok(());
        }
    }
    let mut cmd = Command::new(exe);
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        cmd.creation_flags(0x08000000);
    }
    cmd.arg("daemon")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    Ok(())
}

#[cfg(target_os = "macos")]
pub fn open(url: &str) -> io::Result<()> {
    use std::{
        ffi::{c_char, c_void},
        ptr,
    };
    type Ref = *const c_void;
    unsafe extern "C" {
        fn dlopen(path: *const c_char, mode: i32) -> *mut c_void;
        fn dlsym(handle: *mut c_void, name: *const c_char) -> *mut c_void;
    }
    // SAFETY: CoreServices reexports LaunchServices and depends on CoreFoundation.
    // Resolve the documented C signatures and keep the image loaded until launcher exit.
    unsafe {
        let image = dlopen(
            c"/System/Library/Frameworks/CoreServices.framework/CoreServices".as_ptr(),
            1,
        );
        if image.is_null() {
            return Err(io::Error::other("CoreServices unavailable"));
        }
        let create = dlsym(image, c"CFURLCreateWithBytes".as_ptr());
        let release = dlsym(image, c"CFRelease".as_ptr());
        let open = dlsym(image, c"LSOpenCFURLRef".as_ptr());
        if create.is_null() || release.is_null() || open.is_null() {
            return Err(io::Error::other("LaunchServices unavailable"));
        }
        let create: unsafe extern "C" fn(Ref, *const u8, isize, u32, Ref) -> Ref =
            std::mem::transmute(create);
        let release: unsafe extern "C" fn(Ref) = std::mem::transmute(release);
        let open: unsafe extern "C" fn(Ref, *mut Ref) -> i32 = std::mem::transmute(open);
        let value = create(
            ptr::null(),
            url.as_ptr(),
            url.len() as isize,
            0x08000100,
            ptr::null(),
        );
        if !value.is_null() {
            let status = open(value, ptr::null_mut());
            release(value);
            if status == 0 {
                return Ok(());
            }
        }
    }
    Err(io::Error::other("cannot open browser"))
}

#[cfg(windows)]
pub fn open(url: &str) -> io::Result<()> {
    #[link(name = "shell32")]
    unsafe extern "system" {
        fn ShellExecuteW(
            hwnd: isize,
            operation: *const u16,
            file: *const u16,
            args: *const u16,
            dir: *const u16,
            show: i32,
        ) -> isize;
    }
    let file: Vec<_> = url.encode_utf16().chain([0]).collect();
    let null = std::ptr::null();
    // SAFETY: file is a live NUL-terminated wide string; optional arguments are null.
    if unsafe { ShellExecuteW(0, null, file.as_ptr(), null, null, 1) } > 32 {
        Ok(())
    } else {
        Err(io::Error::other("cannot open browser"))
    }
}
#[cfg(all(unix, not(target_os = "macos")))]
pub fn open(url: &str) -> io::Result<()> {
    if Command::new("xdg-open")
        .arg(url)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()?
        .success()
    {
        Ok(())
    } else {
        Err(io::Error::other("cannot open browser"))
    }
}
