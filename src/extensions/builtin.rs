pub struct BuiltinExtFile {
    pub path: &'static str,
    pub content: &'static [u8],
}

pub struct BuiltinExtension {
    pub id: &'static str,
    pub manifest_json: &'static str,
    pub files: &'static [BuiltinExtFile],
}

pub const BUILTIN_EXTENSIONS: &[BuiltinExtension] = &[
    BuiltinExtension {
        id: "compaction",
        manifest_json: include_str!("../../extensions/compaction/manifest.json"),
        files: &[
            BuiltinExtFile {
                path: "lib.js",
                content: include_bytes!("../../extensions/compaction/lib.js"),
            },
            BuiltinExtFile {
                path: "tools.js",
                content: include_bytes!("../../extensions/compaction/tools.js"),
            },
            BuiltinExtFile {
                path: "hooks.js",
                content: include_bytes!("../../extensions/compaction/hooks.js"),
            },
        ],
    },
    BuiltinExtension {
        id: "node-awareness",
        manifest_json: include_str!("../../extensions/node-awareness/manifest.json"),
        files: &[BuiltinExtFile {
            path: "hooks.js",
            content: include_bytes!("../../extensions/node-awareness/hooks.js"),
        }],
    },
    BuiltinExtension {
        id: "graceful-migration",
        manifest_json: include_str!("../../extensions/graceful-migration/manifest.json"),
        files: &[
            BuiltinExtFile {
                path: "tools.js",
                content: include_bytes!("../../extensions/graceful-migration/tools.js"),
            },
            BuiltinExtFile {
                path: "hooks.js",
                content: include_bytes!("../../extensions/graceful-migration/hooks.js"),
            },
            BuiltinExtFile {
                path: "routes.js",
                content: include_bytes!("../../extensions/graceful-migration/routes.js"),
            },
            BuiltinExtFile {
                path: "ui/index.html",
                content: include_bytes!("../../extensions/graceful-migration/ui/index.html"),
            },
        ],
    },
    BuiltinExtension {
        id: "creator-mode",
        manifest_json: include_str!("../../extensions/creator-mode/manifest.json"),
        files: &[BuiltinExtFile {
            path: "tools.js",
            content: include_bytes!("../../extensions/creator-mode/tools.js"),
        }],
    },
];

pub fn find_builtin(id: &str) -> Option<&'static BuiltinExtension> {
    BUILTIN_EXTENSIONS.iter().find(|b| b.id == id)
}
