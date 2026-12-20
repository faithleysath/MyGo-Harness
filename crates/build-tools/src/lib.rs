use std::path::Path;

pub fn minify_json(input: &str) -> String {
    let mut out = String::with_capacity(input.len() / 2);
    let mut in_string = false;
    let mut escaped = false;
    for ch in input.chars() {
        if in_string {
            out.push(ch);
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_string = false;
            }
        } else if ch == '"' {
            in_string = true;
            out.push(ch);
        } else if !ch.is_ascii_whitespace() {
            out.push(ch);
        }
    }
    assert!(!in_string, "unterminated JSON string in src/openapi.json");
    out
}

pub fn minify_sql(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut in_string = false;
    for line in input.lines() {
        let mut clean = String::new();
        let bytes = line.as_bytes();
        let mut i = 0;
        while i < bytes.len() {
            if in_string {
                let ch = line[i..].chars().next().unwrap();
                clean.push(ch);
                i += ch.len_utf8();
                if ch == '\'' {
                    if i < bytes.len() && bytes[i] == b'\'' {
                        clean.push('\'');
                        i += 1;
                    } else {
                        in_string = false;
                    }
                }
            } else if bytes[i] == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
                break;
            } else {
                let ch = line[i..].chars().next().unwrap();
                if ch == '\'' {
                    in_string = true;
                }
                clean.push(ch);
                i += ch.len_utf8();
            }
        }
        let trimmed = if in_string {
            clean.as_str()
        } else {
            clean.trim()
        };
        if !trimmed.is_empty() || in_string {
            out.push_str(trimmed);
            out.push('\n');
        }
    }
    assert!(!in_string, "unterminated SQL string literal in schema.sql");
    out
}

fn lz4_compress(src: &[u8]) -> Vec<u8> {
    const HASH_BITS: usize = 16;
    const HASH_SIZE: usize = 1 << HASH_BITS;
    const MAX_PROBES: usize = 64;
    let hash4 = |b: &[u8]| -> usize {
        let v = u32::from_le_bytes([b[0], b[1], b[2], b[3]]);
        (v.wrapping_mul(2_654_435_761) >> (32 - HASH_BITS)) as usize
    };
    let n = src.len();
    let mut out = Vec::with_capacity(n / 2 + 16);
    out.extend_from_slice(&u32::try_from(n).expect("asset <= 4 GiB").to_le_bytes());
    if n == 0 {
        return out;
    }
    let mut head = vec![u32::MAX; HASH_SIZE];
    let mut prev = vec![u32::MAX; n];
    let insert = |pos: usize, head: &mut [u32], prev: &mut [u32]| {
        if pos + 4 <= n {
            let h = hash4(&src[pos..pos + 4]);
            prev[pos] = head[h];
            head[h] = pos as u32;
        }
    };
    let find_best = |pos: usize, head: &[u32], prev: &[u32]| -> (usize, usize) {
        if pos + 4 > n {
            return (0, 0);
        }
        let mut cur = head[hash4(&src[pos..pos + 4])];
        let (mut best_len, mut best_off) = (0usize, 0usize);
        let max_ml = n - pos;
        let mut probes = 0usize;
        while cur != u32::MAX && probes < MAX_PROBES {
            let p = cur as usize;
            let off = pos - p;
            if off > 65535 {
                break;
            }
            if src[p..p + 4] == src[pos..pos + 4] {
                let mut ml = 4;
                while ml < max_ml && src[p + ml] == src[pos + ml] {
                    ml += 1;
                }
                if ml > best_len {
                    best_len = ml;
                    best_off = off;
                    if ml >= 270 {
                        break;
                    }
                }
            }
            cur = prev[p];
            probes += 1;
        }
        (best_len, best_off)
    };
    let push_ext = |out: &mut Vec<u8>, mut rem: usize| {
        while rem >= 255 {
            out.push(255);
            rem -= 255;
        }
        out.push(rem as u8);
    };

    let mut i = 0usize;
    let mut anchor = 0usize;
    while i + 4 <= n {
        let (mut best_len, mut best_off) = find_best(i, &head, &prev);
        insert(i, &mut head, &mut prev);
        if best_len >= 4 {
            // 1-step lazy match: if i+1 finds a strictly longer match, defer emitting by 1 byte.
            if i + 5 <= n {
                let (next_len, next_off) = find_best(i + 1, &head, &prev);
                if next_len > best_len + 1 {
                    i += 1;
                    insert(i, &mut head, &mut prev);
                    best_len = next_len;
                    best_off = next_off;
                }
            }
            let lit_len = i - anchor;
            let ml_code = best_len - 4;
            out.push(((lit_len.min(15) as u8) << 4) | (ml_code.min(15) as u8));
            if lit_len >= 15 {
                push_ext(&mut out, lit_len - 15);
            }
            out.extend_from_slice(&src[anchor..i]);
            out.extend_from_slice(&(best_off as u16).to_le_bytes());
            if ml_code >= 15 {
                push_ext(&mut out, ml_code - 15);
            }
            for j in (i + 1)..(i + best_len).min(n.saturating_sub(3)) {
                insert(j, &mut head, &mut prev);
            }
            i += best_len;
            anchor = i;
        } else {
            i += 1;
        }
    }
    let lit_len = n - anchor;
    out.push((lit_len.min(15) as u8) << 4);
    if lit_len >= 15 {
        push_ext(&mut out, lit_len - 15);
    }
    out.extend_from_slice(&src[anchor..n]);
    out
}

pub fn write_lz4(path: &Path, raw: &[u8]) {
    let compressed = lz4_compress(raw);
    assert_eq!(
        u32::from_le_bytes(compressed[..4].try_into().unwrap()) as usize,
        raw.len(),
        "LZ4 length mismatch for {}",
        path.display()
    );
    assert_eq!(
        mygo_foundation::decompress_asset(&compressed),
        raw,
        "LZ4 round-trip failed for {}",
        path.display()
    );
    std::fs::write(path, compressed)
        .unwrap_or_else(|err| panic!("write {}: {err}", path.display()));
}
