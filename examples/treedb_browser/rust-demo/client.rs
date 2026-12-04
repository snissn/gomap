// Rust owns the database requests; JavaScript just bridges the asynchronous
// browser Worker mailboxes of the two independently compiled Wasm modules.
#[repr(u32)]
#[derive(Clone, Copy)]
pub enum Op {
    Open,
    Set,
    Get,
    Batch,
    Scan,
    Delete,
    Restart,
    Checkpoint,
    Close,
}

#[link(wasm_import_module = "treedb_worker")]
extern "C" {
    fn request(
        op: u32,
        first: *const u8,
        first_len: u32,
        second: *const u8,
        second_len: u32,
    ) -> i32;
}

pub fn send(op: Op, first: &[u8], second: &[u8]) -> bool {
    // The import copies both slices synchronously before returning. It does
    // not retain a Wasm pointer or invoke a reentrant Rust completion.
    unsafe {
        request(
            op as u32,
            first.as_ptr(),
            first.len() as u32,
            second.as_ptr(),
            second.len() as u32,
        ) == 1
    }
}

pub fn encode_pairs(out: &mut [u8], rows: &[(&[u8], &[u8])]) -> Option<usize> {
    fn write(out: &mut [u8], pos: &mut usize, bytes: &[u8]) -> Option<()> {
        let end = pos.checked_add(bytes.len())?;
        out.get_mut(*pos..end)?.copy_from_slice(bytes);
        *pos = end;
        Some(())
    }
    let mut pos = 0;
    write(
        out,
        &mut pos,
        &u32::try_from(rows.len()).ok()?.to_le_bytes(),
    )?;
    for (key, value) in rows {
        write(out, &mut pos, &u32::try_from(key.len()).ok()?.to_le_bytes())?;
        write(
            out,
            &mut pos,
            &u32::try_from(value.len()).ok()?.to_le_bytes(),
        )?;
        write(out, &mut pos, key)?;
        write(out, &mut pos, value)?;
    }
    Some(pos)
}

pub fn pairs_match(mut data: &[u8], expected: &[(&[u8], &[u8])]) -> bool {
    fn take_u32(data: &mut &[u8]) -> Option<usize> {
        let (header, rest) = data.split_at_checked(4)?;
        *data = rest;
        Some(u32::from_le_bytes(header.try_into().ok()?) as usize)
    }
    if take_u32(&mut data) != Some(expected.len()) {
        return false;
    }
    for &(key, value) in expected {
        if take_u32(&mut data) != Some(key.len()) || take_u32(&mut data) != Some(value.len()) {
            return false;
        }
        if !data.starts_with(key) {
            return false;
        }
        data = &data[key.len()..];
        if !data.starts_with(value) {
            return false;
        }
        data = &data[value.len()..];
    }
    data.is_empty()
}
