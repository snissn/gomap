// The *same* code is compiled by rustc for native and wasm32. No JS-side loop.
#[cfg(target_arch = "wasm32")]
#[link(wasm_import_module = "treedb")]
extern "C" {
    fn tdb_io(
        handle: u64,
        op: u32,
        batch_size: u32,
        key_bytes: u32,
        value_bytes: u32,
        keys: *const u8,
        values: *mut u8,
    ) -> i32;
}
#[cfg(not(target_arch = "wasm32"))]
extern "C" {
    fn tdb_io(
        handle: u64,
        op: u32,
        batch_size: u32,
        key_bytes: u32,
        value_bytes: u32,
        keys: *const u8,
        values: *mut u8,
    ) -> i32;
    fn tdb_scan8x128(
        handle: u64,
        start_key: *const u8,
        max_rows: u32,
        keys: *mut u8,
        values: *mut u8,
    ) -> i32;
    fn tdb_open(path: *const u8, path_len: u32) -> u64;
    fn tdb_close(handle: u64) -> i32;
    fn tdb_go_heap_stats(allocated_bytes: *mut u64, allocated_objects: *mut u64);
    fn tdb_verify(handle: u64) -> i32;
}

const KEY_COUNT: usize = 16384;
const KEY_BYTES: usize = 8;
const VALUE_BYTES: usize = 128;

const OP_READ: u32 = 0;
const OP_WRITE: u32 = 1;
const OP_NOOP: u32 = 2;

struct Buffers {
    keys: Vec<u8>,
    vals: Vec<u8>,
    out: Vec<u8>,
}

thread_local! {
    static BUFFERS: std::cell::RefCell<Buffers> = std::cell::RefCell::new(Buffers {
        keys: vec![],
        vals: vec![],
        out: vec![],
    });
}

#[no_mangle]
pub extern "C" fn setup(rev: u32) {
    BUFFERS.with(|cell| {
        let mut buf = cell.borrow_mut();
        buf.keys = vec![0; KEY_COUNT * KEY_BYTES];
        buf.vals = vec![0; KEY_COUNT * VALUE_BYTES];
        buf.out = vec![0; 1024 * VALUE_BYTES];
        for i in 0..KEY_COUNT {
            let id = (i * 40503) & (KEY_COUNT - 1);
            buf.keys[i * KEY_BYTES..(i + 1) * KEY_BYTES]
                .copy_from_slice(&(id as u64).to_be_bytes());
            for j in 0..VALUE_BYTES {
                buf.vals[i * VALUE_BYTES + j] = (id * 17 + j * 13 + (id >> 8)) as u8;
            }
            buf.vals[i * VALUE_BYTES] ^= rev as u8;
        }
    });
}

#[no_mangle]
pub extern "C" fn run(handle: u64, op: u32, batch_size: u32, total_keys: u32) -> i64 {
    if op > OP_NOOP
        || batch_size == 0
        || batch_size > 1024
        || KEY_COUNT % batch_size as usize != 0
        || total_keys % batch_size != 0
    {
        return -100;
    }
    BUFFERS.with(|cell| {
        let mut buf = cell.borrow_mut();
        if buf.keys.len() < KEY_COUNT * KEY_BYTES
            || buf.vals.len() < KEY_COUNT * VALUE_BYTES
            || buf.out.len() < batch_size as usize * VALUE_BYTES
        {
            return -101;
        }
        if op == OP_NOOP {
            buf.out[..batch_size as usize * VALUE_BYTES].fill(0);
        }
        let mut checksum: i64 = 0;
        for i in (0..total_keys as usize).step_by(batch_size as usize) {
            let start_idx = i & (KEY_COUNT - 1);
            let val_ptr = if op == OP_WRITE {
                unsafe { buf.vals.as_mut_ptr().add(start_idx * VALUE_BYTES) }
            } else {
                buf.out.as_mut_ptr()
            };
            let rc = unsafe {
                tdb_io(
                    handle,
                    op,
                    batch_size,
                    KEY_BYTES as u32,
                    VALUE_BYTES as u32,
                    buf.keys.as_ptr().add(start_idx * KEY_BYTES),
                    val_ptr,
                )
            };
            if op == OP_READ || op == OP_NOOP {
                if rc != (batch_size as usize * VALUE_BYTES) as i32 {
                    return -1000 + rc as i64;
                }
                for j in 0..batch_size as usize {
                    checksum +=
                        buf.out[j * VALUE_BYTES] as i64 + buf.out[(j + 1) * VALUE_BYTES - 1] as i64;
                }
            } else if rc != 0 {
                return -2000 + rc as i64;
            }
        }
        checksum
    })
}

#[cfg(not(target_arch = "wasm32"))]
struct Db(u64);

#[cfg(not(target_arch = "wasm32"))]
impl Db {
    fn close(mut self) -> i32 {
        let handle = std::mem::replace(&mut self.0, 0);
        unsafe { tdb_close(handle) }
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn heap_totals() -> (u64, u64) {
    let mut bytes = 0;
    let mut objects = 0;
    unsafe { tdb_go_heap_stats(&mut bytes, &mut objects) };
    (bytes, objects)
}

#[cfg(not(target_arch = "wasm32"))]
impl Drop for Db {
    fn drop(&mut self) {
        if self.0 != 0 {
            let _ = unsafe { tdb_close(self.0) };
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn main() {
    let args: Vec<_> = std::env::args().collect();
    let db_path = args[1].as_bytes();
    let db = Db(unsafe { tdb_open(db_path.as_ptr(), db_path.len() as u32) });
    assert_ne!(db.0, 0);
    if args[2] == "verify" {
        let start_key = 250u64.to_be_bytes();
        let mut keys = [0u8; KEY_BYTES * 7];
        let mut vals = [0u8; VALUE_BYTES * 7];
        assert_eq!(
            unsafe {
                tdb_scan8x128(
                    db.0,
                    start_key.as_ptr(),
                    7,
                    keys.as_mut_ptr(),
                    vals.as_mut_ptr(),
                )
            },
            7
        );
        for i in 0..7 {
            let id = 250 + i;
            assert_eq!(
                &keys[KEY_BYTES * i..KEY_BYTES * (i + 1)],
                &(id as u64).to_be_bytes()
            );
            for j in 0..VALUE_BYTES {
                assert_eq!(
                    vals[VALUE_BYTES * i + j],
                    (id * 17 + j * 13 + (id >> 8)) as u8
                );
            }
        }
        assert_eq!(unsafe { tdb_verify(db.0) }, KEY_COUNT as i32);
        assert_eq!(db.close(), 0);
        return;
    }
    if args[2] == "errors" {
        let empty_key = b"empty-key";
        let missing_key = b"no-such-key";
        let mut empty_val = [0u8; 1];
        let mut small_buf = [0u8; 2];
        let first_key = 0u64.to_be_bytes();
        unsafe {
            assert_eq!(
                tdb_io(
                    db.0,
                    OP_READ,
                    1,
                    missing_key.len() as u32,
                    2,
                    missing_key.as_ptr(),
                    small_buf.as_mut_ptr()
                ),
                -1
            );
            assert_eq!(
                tdb_io(
                    db.0,
                    OP_READ,
                    1,
                    KEY_BYTES as u32,
                    2,
                    first_key.as_ptr(),
                    small_buf.as_mut_ptr()
                ),
                -2
            );
            assert_eq!(
                tdb_io(
                    db.0,
                    OP_WRITE,
                    1,
                    empty_key.len() as u32,
                    0,
                    empty_key.as_ptr(),
                    empty_val.as_mut_ptr()
                ),
                0
            );
            assert_eq!(
                tdb_io(
                    db.0,
                    OP_READ,
                    1,
                    empty_key.len() as u32,
                    2,
                    empty_key.as_ptr(),
                    small_buf.as_mut_ptr()
                ),
                0
            );
            assert_eq!(
                tdb_io(
                    u64::MAX,
                    OP_READ,
                    1,
                    KEY_BYTES as u32,
                    2,
                    first_key.as_ptr(),
                    small_buf.as_mut_ptr()
                ),
                -3
            );
            let mut overlap = [0u8; 256];
            let ptr = overlap.as_mut_ptr();
            assert_eq!(
                tdb_io(
                    db.0,
                    OP_READ,
                    1,
                    KEY_BYTES as u32,
                    VALUE_BYTES as u32,
                    ptr as *const u8,
                    ptr
                ),
                -3
            );
            assert_eq!(
                tdb_io(
                    db.0,
                    OP_READ,
                    1,
                    KEY_BYTES as u32,
                    VALUE_BYTES as u32,
                    ptr as *const u8,
                    ptr.add(4)
                ),
                -3
            );
            assert_eq!(
                tdb_io(
                    db.0,
                    OP_WRITE,
                    1,
                    KEY_BYTES as u32,
                    VALUE_BYTES as u32,
                    ptr.add(4) as *const u8,
                    ptr
                ),
                -3
            );
        };
        assert_eq!(db.close(), 0);
        return;
    }
    let op: u32 = args[3].parse().unwrap();
    let batch_size: u32 = args[4].parse().unwrap();
    let total_keys: u32 = args[5].parse().unwrap();
    let exit_without_close =
        std::env::var_os("EXIT_WITHOUT_CLOSE").as_deref() == Some(std::ffi::OsStr::new("1"));
    let warmup_writes = !exit_without_close
        && std::env::var_os("WARMUP_WRITES").as_deref() == Some(std::ffi::OsStr::new("1"));
    let rev: u32 = if op == OP_WRITE {
        std::env::var("REV").unwrap_or("0".into()).parse().unwrap()
    } else {
        0
    };
    if op == OP_WRITE && warmup_writes {
        // Warm up WAL/memtable buffers using baseline (rev=0) bytes on 0..batch_size-1 so the
        // timed pass genuinely writes rev-XORed bytes and VerifyChanges stays exact.
        setup(0);
        assert_eq!(run(db.0, OP_WRITE, batch_size, batch_size), 0);
    }
    setup(rev);
    if op == OP_READ {
        assert!(run(db.0, OP_READ, batch_size, KEY_COUNT as u32) > 0);
    } else if op == OP_NOOP {
        assert_eq!(run(db.0, OP_NOOP, batch_size, KEY_COUNT as u32), 0);
    }
    let (bytes_before, objects_before) = heap_totals();
    let start = std::time::Instant::now();
    let checksum = run(db.0, op, batch_size, total_keys);
    let elapsed_ns = start.elapsed().as_nanos();
    assert!(checksum >= 0, "status {}", checksum);
    let (bytes_after, objects_after) = heap_totals();
    println!(
        "{},{},{},{}",
        elapsed_ns,
        checksum,
        bytes_after - bytes_before,
        objects_after - objects_before
    );
    if exit_without_close {
        std::process::exit(23)
    }
    assert_eq!(db.close(), 0);
}

// Browser adapter: JS awaits fetch; Rust owns the key and output buffers and checks every byte.
#[cfg(target_arch = "wasm32")]
#[no_mangle]
pub extern "C" fn keys_at(start_idx: u32) -> *const u8 {
    if start_idx as usize >= KEY_COUNT {
        return std::ptr::null();
    }
    BUFFERS.with(|cell| {
        let buf = cell.borrow();
        if buf.keys.len() < KEY_COUNT * KEY_BYTES {
            return std::ptr::null();
        }
        unsafe { buf.keys.as_ptr().add(start_idx as usize * KEY_BYTES) }
    })
}

#[cfg(target_arch = "wasm32")]
#[no_mangle]
pub extern "C" fn result_ptr() -> *mut u8 {
    BUFFERS.with(|cell| {
        let mut buf = cell.borrow_mut();
        if buf.out.len() < 1024 * VALUE_BYTES {
            return std::ptr::null_mut();
        }
        buf.out.as_mut_ptr()
    })
}

#[cfg(target_arch = "wasm32")]
#[no_mangle]
pub extern "C" fn check_rows(start_idx: u32, batch_size: u32) -> i32 {
    if batch_size > 1024
        || (start_idx as usize) > KEY_COUNT
        || (batch_size as usize) > KEY_COUNT - (start_idx as usize)
    {
        return -1;
    }
    BUFFERS.with(|cell| {
        let buf = cell.borrow();
        if buf.out.len() < batch_size as usize * VALUE_BYTES
            || buf.vals.len() < (start_idx as usize + batch_size as usize) * VALUE_BYTES
        {
            return -1;
        }
        if buf.out[..batch_size as usize * VALUE_BYTES]
            != buf.vals
                [start_idx as usize * VALUE_BYTES..(start_idx + batch_size) as usize * VALUE_BYTES]
        {
            return -1;
        }
        let mut checksum = 0;
        for j in 0..batch_size as usize {
            checksum += buf.out[j * VALUE_BYTES] as i32 + buf.out[(j + 1) * VALUE_BYTES - 1] as i32;
        }
        checksum
    })
}

// Exercise the actual Wasm import against malformed requests before any timing.
#[cfg(target_arch = "wasm32")]
#[no_mangle]
pub extern "C" fn boundary_smoke() -> i32 {
    BUFFERS.with(|cell| {
        let mut buf = cell.borrow_mut();
        if buf.keys.len() < KEY_COUNT * KEY_BYTES || buf.out.len() < 1024 * VALUE_BYTES {
            return -1;
        }
        let keys_ptr = buf.keys.as_ptr();
        let out_ptr = buf.out.as_mut_ptr();
        unsafe {
            if tdb_io(
                55,
                OP_READ,
                1,
                KEY_BYTES as u32,
                VALUE_BYTES as u32,
                keys_ptr,
                out_ptr,
            ) != -3
            {
                return 1;
            }
            if tdb_io(1, OP_READ, 1024, 4096, 1048576, keys_ptr, out_ptr) != -3 {
                return 2;
            }
            if tdb_io(
                1,
                OP_READ,
                1,
                KEY_BYTES as u32,
                VALUE_BYTES as u32,
                usize::MAX as *const u8,
                out_ptr,
            ) != -3
            {
                return 3;
            }
            if tdb_io(
                1,
                OP_READ,
                1,
                KEY_BYTES as u32,
                VALUE_BYTES as u32,
                out_ptr,
                out_ptr,
            ) != -3
            {
                return 4;
            }
        }
        0
    })
}
