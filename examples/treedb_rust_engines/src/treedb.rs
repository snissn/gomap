// The benchmark executable links the optional Go archive built with the
// treedb_rust_bench overlay. See bench_extension.go for private extra exports.
use std::{ffi::c_char, io, num::NonZeroU64, os::unix::ffi::OsStrExt, path::Path};

use crate::{Engine, Op, Result};

const KEY_BYTES: usize = 8;
const NARROW_VALUE_BYTES: usize = 128;
const WIDE_VALUE_BYTES: usize = 4096;
const MAX_MUTATIONS: usize = 1024;
const MAX_SCAN_ROWS: usize = 64;
const MAX_IO: usize = 16 << 20;
const OP_READ: u32 = 0;
const OP_WRITE: u32 = 1;
const SET: u8 = 0;
const DELETE: u8 = 1;
const STATUS_MISSING: i32 = -1;

extern "C" {
    fn tdb_open(path: *const c_char, path_len: u32) -> u64;
    fn tdb_close(handle: u64) -> i32;
    fn tdb_io(
        handle: u64,
        op: u32,
        count: u32,
        key_bytes: u32,
        value_bytes: u32,
        keys: *const u8,
        values: *mut u8,
    ) -> i32;
    fn tdb_scan8x128(
        handle: u64,
        start: *const u8,
        max_rows: u32,
        keys: *mut u8,
        values: *mut u8,
    ) -> i32;
    fn tdb_bench_mutate(
        handle: u64,
        count: u32,
        value_bytes: u32,
        flags: *const u8,
        keys: *const u8,
        values: *const u8,
    ) -> i32;
    fn tdb_bench_scan(
        handle: u64,
        start: *const u8,
        max_rows: u32,
        keys: *mut u8,
        values: *mut u8,
    ) -> i32;
    fn tdb_bench_checkpoint(handle: u64) -> i32;
}

pub struct TreeDb {
    handle: Option<NonZeroU64>,
    value_bytes: usize,
}

fn invalid(why: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, why)
}

fn ffi_error(operation: &str, status: i32) -> io::Error {
    io::Error::other(format!(
        "TreeDB {operation}: unexpected FFI status {status}"
    ))
}

fn ack(operation: &str, status: i32) -> Result<()> {
    if status == 0 {
        Ok(())
    } else {
        Err(ffi_error(operation, status).into())
    }
}

impl TreeDb {
    pub fn open(path: impl AsRef<Path>, value_bytes: usize) -> Result<Self> {
        if !matches!(value_bytes, NARROW_VALUE_BYTES | WIDE_VALUE_BYTES) {
            return Err(invalid("TreeDB benchmark values must be 128 or 4096 bytes").into());
        }
        let path = path.as_ref();
        let raw = path.as_os_str().as_bytes();
        if raw.is_empty() || raw.len() > 4096 || raw.contains(&0) {
            return Err(invalid("invalid TreeDB store path").into());
        }
        // The stock API takes native path bytes and an explicit length, not a
        // C string, so a non-UTF-8 Linux path survives the boundary unchanged.
        let handle = NonZeroU64::new(unsafe { tdb_open(raw.as_ptr().cast(), raw.len() as u32) })
            .ok_or_else(|| io::Error::other(format!("TreeDB open failed: {}", path.display())))?;
        Ok(Self {
            handle: Some(handle),
            value_bytes,
        })
    }

    fn live_handle(&self) -> Result<u64> {
        self.handle
            .map(NonZeroU64::get)
            .ok_or_else(|| invalid("TreeDB handle was closed").into())
    }

    fn close_inner(&mut self) -> Result<()> {
        if let Some(handle) = self.handle.take() {
            ack("close", unsafe { tdb_close(handle.get()) })?;
        }
        Ok(())
    }
}

impl Engine for TreeDb {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        if key.len() != KEY_BYTES {
            return Err(invalid("TreeDB benchmark keys must be 8 bytes").into());
        }
        let mut value = vec![0; self.value_bytes];
        let status = unsafe {
            tdb_io(
                self.live_handle()?,
                OP_READ,
                1,
                KEY_BYTES as u32,
                self.value_bytes as u32,
                key.as_ptr(),
                value.as_mut_ptr(),
            )
        };
        if status == STATUS_MISSING {
            Ok(None)
        } else if status == self.value_bytes as i32 {
            Ok(Some(value))
        } else {
            Err(ffi_error("get", status).into())
        }
    }

    fn write(&self, ops: &[Op<'_>]) -> Result<()> {
        if ops.is_empty() {
            return Ok(());
        }
        let count = ops.len();
        if count > MAX_MUTATIONS || count * (KEY_BYTES + self.value_bytes) > MAX_IO {
            return Err(invalid("TreeDB write exceeds benchmark bounds").into());
        }
        let handle = self.live_handle()?;
        if let [Op::Set(key, value)] = ops {
            if key.len() != KEY_BYTES || value.len() != self.value_bytes {
                return Err(invalid("wrong TreeDB benchmark record width").into());
            }
            // The stock API rejects overlap even for reads from each input.
            // Normally these borrowed slices are disjoint; pack the rare
            // aliased case below instead of rejecting a valid Rust borrow.
            let k = key.as_ptr() as usize;
            let v = value.as_ptr() as usize;
            if k >= v + value.len() || v >= k + key.len() {
                return ack("stock set", unsafe {
                    tdb_io(
                        handle,
                        OP_WRITE,
                        1,
                        KEY_BYTES as u32,
                        self.value_bytes as u32,
                        key.as_ptr(),
                        value.as_ptr().cast_mut(),
                    )
                });
            }
        }
        if let [Op::Delete(key)] = ops {
            if key.len() != KEY_BYTES {
                return Err(invalid("wrong TreeDB benchmark record width").into());
            }
            return ack("benchmark delete", unsafe {
                tdb_bench_mutate(
                    handle,
                    1,
                    self.value_bytes as u32,
                    &DELETE,
                    key.as_ptr(),
                    std::ptr::null(),
                )
            });
        }
        let has_delete = ops.iter().any(|op| matches!(op, Op::Delete(_)));
        let has_set = ops.iter().any(|op| matches!(op, Op::Set(_, _)));
        let mut flags = Vec::with_capacity(if has_delete { count } else { 0 });
        let mut keys = Vec::with_capacity(count * KEY_BYTES);
        let mut values = Vec::with_capacity(if has_set { count * self.value_bytes } else { 0 });
        for op in ops {
            match op {
                Op::Set(key, value)
                    if key.len() == KEY_BYTES && value.len() == self.value_bytes =>
                {
                    if has_delete {
                        flags.push(SET);
                    }
                    keys.extend_from_slice(key);
                    values.extend_from_slice(value);
                }
                Op::Delete(key) if key.len() == KEY_BYTES => {
                    flags.push(DELETE);
                    keys.extend_from_slice(key);
                    if has_set {
                        values.resize(values.len() + self.value_bytes, 0);
                    }
                }
                _ => return Err(invalid("wrong TreeDB benchmark record width").into()),
            }
        }
        if has_delete {
            ack("benchmark delete/mixed batch", unsafe {
                tdb_bench_mutate(
                    handle,
                    count as u32,
                    self.value_bytes as u32,
                    flags.as_ptr(),
                    keys.as_ptr(),
                    if has_set {
                        values.as_ptr()
                    } else {
                        std::ptr::null()
                    },
                )
            })
        } else {
            ack("stock put batch", unsafe {
                tdb_io(
                    handle,
                    OP_WRITE,
                    count as u32,
                    KEY_BYTES as u32,
                    self.value_bytes as u32,
                    keys.as_ptr(),
                    values.as_mut_ptr(),
                )
            })
        }
    }

    fn scan(&self, start: &[u8], max: usize) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        if start.len() != KEY_BYTES {
            return Err(invalid("TreeDB scan start must be 8 bytes").into());
        }
        let cap = max.min(MAX_SCAN_ROWS);
        if cap == 0 {
            return Ok(Vec::new());
        }
        let handle = self.live_handle()?;
        let mut keys = vec![0; cap * KEY_BYTES];
        let mut values = vec![0; cap * self.value_bytes];
        let count = unsafe {
            match self.value_bytes {
                NARROW_VALUE_BYTES => tdb_scan8x128(
                    handle,
                    start.as_ptr(),
                    cap as u32,
                    keys.as_mut_ptr(),
                    values.as_mut_ptr(),
                ),
                WIDE_VALUE_BYTES => tdb_bench_scan(
                    handle,
                    start.as_ptr(),
                    cap as u32,
                    keys.as_mut_ptr(),
                    values.as_mut_ptr(),
                ),
                _ => unreachable!("constructor verifies width"),
            }
        };
        if count < 0 || count as usize > cap {
            return Err(ffi_error("scan", count).into());
        }
        Ok(keys
            .chunks_exact(KEY_BYTES)
            .zip(values.chunks_exact(self.value_bytes))
            .take(count as usize)
            .map(|(k, v)| (k.to_vec(), v.to_vec()))
            .collect())
    }

    fn settle(&self) -> Result<()> {
        ack("benchmark checkpoint", unsafe {
            tdb_bench_checkpoint(self.live_handle()?)
        })
    }

    fn close(mut self: Box<Self>) -> Result<()> {
        self.close_inner()
    }
}

impl Drop for TreeDb {
    fn drop(&mut self) {
        // The trait's explicit close reports the actual result when called.
        let _ = self.close_inner();
    }
}
