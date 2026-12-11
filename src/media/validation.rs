use crate::{Error, Result};

pub(super) fn filename(raw: &str, mime: &str) -> String {
    let basename = raw.trim().rsplit(['/', '\\']).next().unwrap_or("");
    let mut name = String::new();
    for ch in basename
        .trim_matches('.')
        .trim()
        .chars()
        .filter(|c| !c.is_control())
    {
        if name.len() + ch.len_utf8() > 200 {
            break;
        }
        name.push(ch);
    }
    let trimmed = name.trim_matches([' ', '.']);
    if !trimmed.is_empty() {
        return trimmed.to_owned();
    }
    let ext = match mime {
        "image/png" => "png",
        "image/jpeg" => "jpg",
        "image/gif" => "gif",
        "image/webp" => "webp",
        "image/svg+xml" => "svg",
        "audio/mpeg" | "audio/mp3" => "mp3",
        "audio/wav" | "audio/x-wav" => "wav",
        "video/mp4" => "mp4",
        "video/webm" => "webm",
        "application/pdf" => "pdf",
        "text/csv" => "csv",
        "text/tab-separated-values" => "tsv",
        "text/markdown" => "md",
        "text/plain" => "txt",
        "application/json" => "json",
        "application/zip" => "zip",
        _ => "bin",
    };
    format!("upload.{ext}")
}

fn svg(prefix: &[u8]) -> bool {
    let mut data = prefix
        .strip_prefix(b"\xef\xbb\xbf")
        .unwrap_or(prefix)
        .trim_ascii_start();
    while data.starts_with(b"<?") || data.starts_with(b"<!--") {
        let end: &[u8] = if data.starts_with(b"<?") {
            b"?>"
        } else {
            b"-->"
        };
        let Some(pos) = data.windows(end.len()).position(|w| w == end) else {
            return false;
        };
        data = data[pos + end.len()..].trim_ascii_start();
    }
    data.strip_prefix(b"<svg")
        .and_then(|rest| rest.first())
        .is_some_and(|c| c.is_ascii_whitespace() || matches!(*c, b'>' | b'/'))
}

fn text_prefix(bytes: &[u8]) -> bool {
    bytes.starts_with(b"\xff\xfe")
        || bytes.starts_with(b"\xfe\xff")
        || !bytes.contains(&0)
            && std::str::from_utf8(bytes)
                .err()
                .is_none_or(|e| e.error_len().is_none())
}

pub(super) fn check_signature(mime: &str, bytes: &[u8]) -> Result<()> {
    let riff = |kind: &[u8]| bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(kind);
    let ftyp = bytes.get(4..8) == Some(b"ftyp") && bytes.len() >= 12;
    let brand = |brands: &[&[u8]]| {
        ftyp && (brands.contains(&&bytes[8..12]) || {
            let size = u32::from_be_bytes(bytes[..4].try_into().unwrap()) as usize;
            bytes.get(16..size.min(bytes.len())).is_some_and(|b| {
                b.as_chunks::<4>()
                    .0
                    .iter()
                    .any(|brand| brands.contains(&brand.as_slice()))
            })
        })
    };
    let ebml = bytes.starts_with(b"\x1a\x45\xdf\xa3");
    let mpeg_audio = bytes.starts_with(b"ID3")
        || bytes.len() >= 4
            && bytes[0] == 0xff
            && bytes[1] & 0xe0 == 0xe0
            && bytes[1] & 0x18 != 0x08
            && bytes[1] & 0x06 != 0
            && !matches!(bytes[2] & 0xf0, 0 | 0xf0)
            && bytes[2] & 0x0c != 0x0c;
    let valid = match mime {
        "image/png" | "image/apng" => bytes.starts_with(b"\x89PNG\r\n\x1a\n"),
        "image/jpeg" => bytes.starts_with(b"\xff\xd8\xff"),
        "image/gif" => bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a"),
        "image/webp" => riff(b"WEBP"),
        "image/svg+xml" => svg(bytes),
        "image/bmp" | "image/x-ms-bmp" => bytes.starts_with(b"BM"),
        "image/tiff" => bytes.starts_with(b"II*\0") || bytes.starts_with(b"MM\0*"),
        "image/vnd.microsoft.icon" | "image/x-icon" => bytes.starts_with(b"\0\0\x01\0"),
        "image/avif" => brand(&[b"avif", b"avis"]),
        "image/heic" | "image/heif" => {
            brand(&[b"heic", b"heix", b"mif1", b"msf1", b"hevc", b"hevx"])
        }
        "audio/mpeg" | "audio/mp3" => mpeg_audio,
        "audio/wav" | "audio/x-wav" | "audio/vnd.wave" | "audio/wave" => riff(b"WAVE"),
        "audio/flac" | "audio/x-flac" => bytes.starts_with(b"fLaC"),
        "audio/ogg" | "audio/opus" | "video/ogg" | "application/ogg" => bytes.starts_with(b"OggS"),
        "audio/aac" => {
            bytes.starts_with(b"ADIF")
                || bytes.len() >= 2 && bytes[0] == 0xff && bytes[1] & 0xf6 == 0xf0
        }
        "audio/midi" | "audio/x-midi" => bytes.starts_with(b"MThd"),
        "audio/aiff" | "audio/x-aiff" => {
            bytes.starts_with(b"FORM") && matches!(bytes.get(8..12), Some(b"AIFF" | b"AIFC"))
        }
        "audio/mp4" | "audio/x-m4a" | "video/mp4" | "video/quicktime" | "video/3gpp" => ftyp,
        "audio/webm" | "video/webm" | "video/x-matroska" => ebml,
        "video/avi" | "video/x-msvideo" => riff(b"AVI "),
        "video/mpeg" => matches!(bytes.get(..4), Some(b"\0\0\x01\xba" | b"\0\0\x01\xb3")),
        "application/pdf" => bytes.starts_with(b"%PDF-"),
        "application/zip" => matches!(
            bytes.get(..4),
            Some(b"PK\x03\x04" | b"PK\x05\x06" | b"PK\x07\x08")
        ),
        "application/gzip" | "application/x-gzip" => bytes.starts_with(b"\x1f\x8b"),
        "application/json" | "application/xml" | "application/xhtml+xml" => text_prefix(bytes),
        _ if mime.starts_with("text/") => text_prefix(bytes),
        _ if mime.starts_with("image/")
            || mime.starts_with("audio/")
            || mime.starts_with("video/") =>
        {
            false
        }
        _ => true,
    };
    if valid {
        Ok(())
    } else {
        Err(Error::bad(format!(
            "bytes do not have a recognized signature for {mime}"
        )))
    }
}
