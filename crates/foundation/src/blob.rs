pub const MAX_BLOB_BYTES: usize = 50 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct ResolvedBlobRef {
    pub hash: [u8; 32],
    pub byte_len: i64,
    pub mime_type: String,
    pub filename: String,
}

/// Public input handles. Cluster transfers use the content hash directly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BlobOwnerKind {
    Revision,
    RecordPart,
    TempUpload,
}

impl BlobOwnerKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Revision => "revision",
            Self::RecordPart => "record_part",
            Self::TempUpload => "temp_upload",
        }
    }
}

impl std::str::FromStr for BlobOwnerKind {
    type Err = &'static str;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw {
            "revision" => Ok(Self::Revision),
            "record_part" => Ok(Self::RecordPart),
            "temp_upload" => Ok(Self::TempUpload),
            _ => Err("invalid media source kind"),
        }
    }
}
