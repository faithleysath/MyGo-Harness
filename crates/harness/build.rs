fn main() {
    println!("cargo:rerun-if-env-changed=MYGO_WEBUI_PREBUILT");
    if std::env::var_os("MYGO_WEBUI_PREBUILT").as_deref() == Some(std::ffi::OsStr::new("1")) {
        for asset in ["index.html", "app.js.gz", "app.css.gz"] {
            let path = format!("src/webui/{asset}");
            println!("cargo:rerun-if-changed={path}");
            assert!(
                std::fs::metadata(path).is_ok_and(|m| m.is_file() && m.len() > 0),
                "missing prebuilt WebUI asset"
            );
        }
        return;
    }
    println!("cargo:rerun-if-changed=../../web/src");
    println!("cargo:rerun-if-changed=../../web/build.mjs");
    println!("cargo:rerun-if-changed=../../web/package.json");
    println!("cargo:rerun-if-changed=../../web/bun.lock");
    if !std::process::Command::new("bun")
        .args(["run", "build"])
        .current_dir("../../web")
        .status()
        .expect("bun is required to build WebUI")
        .success()
    {
        panic!("WebUI build failed")
    }
}
