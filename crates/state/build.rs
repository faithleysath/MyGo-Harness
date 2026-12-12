use mygo_build_tools::{minify_sql, write_lz4};
use std::{env, path::PathBuf};

fn main() {
    let out_dir = PathBuf::from(env::var_os("OUT_DIR").expect("Cargo OUT_DIR"));
    println!("cargo::rerun-if-changed=schema.sql");
    let schema = std::fs::read_to_string("schema.sql").expect("read schema.sql");
    write_lz4(
        &out_dir.join("schema.sql.lz4"),
        minify_sql(&schema).as_bytes(),
    );

    if env::var_os("CARGO_CFG_WINDOWS").is_some() {
        // WinSQLite uses stdcall on x86. rusqlite needs the standard C ABI there.
        let library = if env::var("CARGO_CFG_TARGET_ARCH").as_deref() == Ok("x86") {
            "sqlite3"
        } else {
            "winsqlite3"
        };
        println!("cargo::rustc-link-lib=dylib={library}");
    }
}
