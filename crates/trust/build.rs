use std::{env, path::PathBuf};

fn main() {
    println!("cargo::rerun-if-changed=src/bip39_english.txt");
    let out = PathBuf::from(env::var_os("OUT_DIR").expect("Cargo OUT_DIR"));
    let words = std::fs::read("src/bip39_english.txt").expect("read src/bip39_english.txt");
    mygo_build_tools::write_lz4(&out.join("bip39_english.txt.lz4"), &words);
}
