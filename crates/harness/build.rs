fn main() {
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
