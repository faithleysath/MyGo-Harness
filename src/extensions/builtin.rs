use std::sync::OnceLock;

const BUILTIN_PACK_LZ4: &[u8] =
    include_bytes!(concat!(env!("OUT_DIR"), "/builtin_extensions.lz4"));

fn blob() -> &'static [u8] {
    static BLOB: OnceLock<Box<[u8]>> = OnceLock::new();
    BLOB.get_or_init(|| crate::decompress_asset(BUILTIN_PACK_LZ4).into_boxed_slice())
}

pub struct BuiltinExtFile {
    pub path: &'static str,
    range: (usize, usize),
}

impl BuiltinExtFile {
    pub fn content(&self) -> &'static [u8] {
        &blob()[self.range.0..self.range.1]
    }
}

pub struct BuiltinExtension {
    pub id: &'static str,
    manifest_range: (usize, usize),
    pub files: &'static [BuiltinExtFile],
}

impl BuiltinExtension {
    pub fn manifest_json(&self) -> &'static str {
        std::str::from_utf8(&blob()[self.manifest_range.0..self.manifest_range.1])
            .expect("embedded builtin manifest must be valid UTF-8")
    }
}

include!(concat!(env!("OUT_DIR"), "/builtin_extensions.rs"));

pub fn find_builtin(id: &str) -> Option<&'static BuiltinExtension> {
    BUILTIN_EXTENSIONS.iter().find(|b| b.id == id)
}
