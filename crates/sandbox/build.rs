use mygo_build_tools::write_lz4;
use std::{env, path::Path, process::Command};

fn main() {
    let out = env::var_os("OUT_DIR").expect("Cargo OUT_DIR");
    let out_dir = Path::new(&out);
    let files = ["bootstrap.js", "decoder.js", "webapi.js"];
    println!("cargo::rerun-if-env-changed=MYGO_CODEMODE_DIR");
    if let Some(prebuilt) = env::var_os("MYGO_CODEMODE_DIR") {
        let dir = Path::new("../..").join(prebuilt);
        for file in files {
            let src = dir.join(file);
            println!("cargo::rerun-if-changed={}", src.display());
            let bytes = std::fs::read(&src).unwrap_or_else(|err| {
                panic!("read prebuilt codemode script {}: {err}", src.display())
            });
            write_lz4(&out_dir.join(format!("{file}.lz4")), &bytes);
        }
        return;
    }
    for file in files {
        println!("cargo::rerun-if-changed=js/{file}");
    }
    println!("cargo::rerun-if-changed=../../scripts/minify-codemode.mjs");
    let mut minified = false;
    if env::var("PROFILE").as_deref() == Ok("release") {
        match Command::new("bun")
            .arg("../../scripts/minify-codemode.mjs")
            .arg(&out)
            .status()
        {
            Ok(status) if status.success() => minified = true,
            Ok(status) => panic!("Bun could not minify codemode scripts: {status}"),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                println!("cargo::warning=Bun unavailable; embedding original codemode scripts");
            }
            Err(err) => panic!("starting Bun: {err}"),
        }
    }
    for file in files {
        let raw_path = if minified {
            out_dir.join(file)
        } else {
            Path::new("js").join(file)
        };
        let bytes = std::fs::read(&raw_path)
            .unwrap_or_else(|err| panic!("read codemode script {}: {err}", raw_path.display()));
        write_lz4(&out_dir.join(format!("{file}.lz4")), &bytes);
    }
}
