//! Pinned V8 150.4 noncompressed RO image comparison. See read-only-serializer.cc:326
//! (writes only four encoded bytes of a tagged slot), read-only-deserializer.cc:119
//! (overwrites the entire slot), and deserializer.cc:679 (reassigns mutable SFI IDs).
//! RO SFIs remain byte-identical. Only the mutable SFI counter may increase before snapshotting;
//! restore reassigns those IDs starting above the unchanged RO SFIs, so the base counter is safe.

fn u30(data: &[u8], at: &mut usize) -> Result<u32, String> {
    let first = *data.get(*at).ok_or("truncated RO uint30")?;
    let width = usize::from(first & 3) + 1;
    let bytes = data.get(*at..*at + width).ok_or("truncated RO uint30")?;
    let mut word = [0; 4];
    word[..width].copy_from_slice(bytes);
    *at += width;
    Ok(u32::from_le_bytes(word) >> 2)
}

fn layout(
    data: &[u8],
    tagged: usize,
    roots: usize,
) -> Result<(Vec<std::ops::Range<usize>>, std::ops::Range<usize>, u32), String> {
    let mut at = 8;
    let mut pages = Vec::new();
    let mut ignored = Vec::new();
    loop {
        let op = *data.get(at).ok_or("truncated RO image")?;
        at += 1;
        match op {
            0 => {
                if u30(data, &mut at)? as usize != pages.len() {
                    return Err("invalid RO page index".into());
                }
                pages.push(u30(data, &mut at)? as usize);
            }
            2 => {
                let page = u30(data, &mut at)? as usize;
                let offset = u30(data, &mut at)? as usize;
                let size = u30(data, &mut at)? as usize;
                if size % tagged != 0
                    || offset
                        .checked_add(size)
                        .filter(|n| *n <= *pages.get(page).unwrap_or(&0))
                        .is_none()
                {
                    return Err("invalid RO segment bounds".into());
                }
                let start = at;
                at = at.checked_add(size).ok_or("RO segment overflow")?;
                if data.get(at) != Some(&3) {
                    return Err("missing RO relocation bitmap".into());
                }
                at += 1;
                let slots = size / tagged;
                let bitmap_len = slots.div_ceil(8);
                let bitmap = data.get(at..at + bitmap_len).ok_or("truncated RO bitmap")?;
                for i in 0..slots {
                    if bitmap[i / 8] & (1 << (i % 8)) != 0 && tagged == 8 {
                        ignored.push(start + i * tagged + 4..start + (i + 1) * tagged);
                    }
                }
                at += bitmap_len;
            }
            4 => {
                at = at
                    .checked_add(roots.checked_mul(4).ok_or("RO roots overflow")?)
                    .ok_or("RO roots overflow")?;
                if data.get(at) != Some(&5) {
                    return Err("invalid RO finalize marker".into());
                }
                at += 1;
                let start = at;
                let counter = u30(data, &mut at)?;
                if data
                    .get(at..)
                    .is_none_or(|tail| tail.len() < 3 || tail.iter().any(|b| *b != 0x0a))
                {
                    return Err("unsupported RO trailer".into());
                }
                return Ok((ignored, start..at, counter));
            }
            _ => return Err("unsupported RO image opcode".into()),
        }
    }
}

pub(super) fn equivalent(base: &[u8], service: &[u8], roots: usize) -> Result<(), String> {
    if !cfg!(all(target_pointer_width = "64", target_endian = "little")) || base.len() != service.len() {
        return Err("unsupported RO image size or platform".into());
    }
    let (ignored, counter, base_id) = layout(base, 8, roots)?;
    let (other_ignored, other_counter, service_id) = layout(service, 8, roots)?;
    if layout(base, 4, roots).is_ok() || layout(service, 4, roots).is_ok() {
        return Err("ambiguous RO tagged-slot width".into());
    }
    if ignored != other_ignored || counter != other_counter || service_id < base_id {
        return Err("incompatible RO relocation metadata or SFI counter".into());
    }
    let mut from = 0;
    for range in ignored.iter().chain(std::iter::once(&counter)) {
        if range.start < from || base[from..range.start] != service[from..range.start] {
            return Err("different meaningful RO bytes".into());
        }
        from = range.end;
    }
    if base[from..] != service[from..] {
        return Err("different RO trailer".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> Vec<u8> {
        // Size64 distinguishes the 8-bit (tagged8) and 16-bit (tagged4) bitmaps.
        let mut data = vec![0; 8];
        data.extend_from_slice(&[0, 0, 1, 1, 2, 0, 0, 1, 1]);
        data.extend_from_slice(&[0; 64]);
        data.extend_from_slice(&[3, 1, 4, 5, 20, 10, 10, 10]);
        data
    }

    #[test]
    fn only_overwritten_high_words_and_increasing_same_width_counter_are_accepted() {
        let base = fixture();
        let mut candidate = base.clone();
        candidate[21..25].copy_from_slice(&[9; 4]);
        candidate[85] = 24;
        assert!(equivalent(&base, &candidate, 0).is_ok());
        for at in [0, 10, 17, 25, 81, 82, 83, 84, 86] {
            let mut bad = candidate.clone();
            bad[at] ^= 1;
            assert!(equivalent(&base, &bad, 0).is_err(), "byte {at}");
        }
        candidate[85] = 16;
        assert!(equivalent(&base, &candidate, 0).is_err(), "counter cannot decrease");
        assert!(equivalent(&base, &base[..base.len() - 1], 0).is_err(), "length");
    }
}

pub(super) fn fletcher32(data: &[u8]) -> u32 {
    let (mut a, mut b) = (0u32, 0u32);
    for byte in data {
        a = (a + u32::from(*byte)) % 65535;
        b = (b + a) % 65535;
    }
    (b << 16) | a
}
