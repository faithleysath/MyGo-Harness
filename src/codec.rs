pub(crate) fn decompress_asset(src: &[u8]) -> Vec<u8> {
    let raw_len = u32::from_le_bytes(src[..4].try_into().unwrap()) as usize;
    let mut out = Vec::with_capacity(raw_len);
    let mut i = 4usize;
    while i < src.len() {
        let token = src[i];
        i += 1;
        let mut lit_len = (token >> 4) as usize;
        if lit_len == 15 {
            loop {
                let b = src[i] as usize;
                i += 1;
                lit_len += b;
                if b != 255 {
                    break;
                }
            }
        }
        out.extend_from_slice(&src[i..i + lit_len]);
        i += lit_len;
        if i >= src.len() {
            break;
        }
        let offset = u16::from_le_bytes([src[i], src[i + 1]]) as usize;
        i += 2;
        let mut match_len = (token & 0x0f) as usize + 4;
        if (token & 0x0f) == 15 {
            loop {
                let b = src[i] as usize;
                i += 1;
                match_len += b;
                if b != 255 {
                    break;
                }
            }
        }
        let start = out.len() - offset;
        for j in 0..match_len {
            let b = out[start + j];
            out.push(b);
        }
    }
    debug_assert_eq!(out.len(), raw_len);
    out
}

pub(crate) fn decompress_asset_str(src: &[u8]) -> String {
    String::from_utf8(decompress_asset(src)).expect("embedded asset must be valid UTF-8")
}
