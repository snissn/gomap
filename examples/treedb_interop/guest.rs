// The *same* code is compiled by rustc for native and wasm32. No JS-side loop.
#[cfg(target_arch = "wasm32")]
#[link(wasm_import_module = "treedb")]
extern "C" {
    fn tdb_io(h: u64, op: u32, n: u32, kw: u32, vw: u32, k: *const u8, v: *mut u8) -> i32;
}
#[cfg(not(target_arch = "wasm32"))]
extern "C" {
    fn tdb_io(h: u64, op: u32, n: u32, kw: u32, vw: u32, k: *const u8, v: *mut u8) -> i32;
    fn tdb_scan8x128(h: u64, start: *const u8, max: u32, k: *mut u8, v: *mut u8) -> i32;
    fn tdb_open(p: *const u8, n: u32) -> u64;
    fn tdb_close(h: u64) -> i32;
    fn tdb_go_heap_stats(bytes: *mut u64, objects: *mut u64);
    fn tdb_verify(h: u64) -> i32;
}
const N: usize = 16384;
const K: usize = 8;
const V: usize = 128;
struct Buf {
    keys: Vec<u8>,
    vals: Vec<u8>,
    out: Vec<u8>,
}
thread_local! {static B:std::cell::RefCell<Buf>=std::cell::RefCell::new(Buf{keys:vec![],vals:vec![],out:vec![]});}
#[no_mangle]
pub extern "C" fn setup(rev: u32) {
    B.with(|c| {
        let mut b = c.borrow_mut();
        b.keys = vec![0; N * K];
        b.vals = vec![0; N * V];
        b.out = vec![0; 1024 * V];
        for i in 0..N {
            let id = (i * 40503) & (N - 1);
            b.keys[i * K..(i + 1) * K].copy_from_slice(&(id as u64).to_be_bytes());
            for j in 0..V {
                b.vals[i * V + j] = (id * 17 + j * 13 + (id >> 8)) as u8;
            }
            b.vals[i * V] ^= rev as u8;
        }
    });
}
#[no_mangle]
pub extern "C" fn run(h: u64, op: u32, b: u32, total: u32) -> i64 {
    if (op > 2) || b == 0 || b > 1024 || N % b as usize != 0 || total % b != 0 {
        return -100;
    }
    B.with(|c| {
        let mut buf = c.borrow_mut();
        if buf.keys.len() < N * K || buf.vals.len() < N * V || buf.out.len() < b as usize * V {
            return -101;
        }
        if op == 2 {
            buf.out[..b as usize * V].fill(0);
        }
        let mut sum: i64 = 0;
        for i in (0..total as usize).step_by(b as usize) {
            let s = i & (N - 1);
            let p = if op == 1 {
                unsafe { buf.vals.as_mut_ptr().add(s * V) }
            } else {
                buf.out.as_mut_ptr()
            };
            let rc = unsafe {
                tdb_io(
                    h,
                    op,
                    b,
                    K as u32,
                    V as u32,
                    buf.keys.as_ptr().add(s * K),
                    p,
                )
            };
            if op == 0 || op == 2 {
                if rc != (b as usize * V) as i32 {
                    return -1000 + rc as i64;
                };
                for j in 0..b as usize {
                    sum += buf.out[j * V] as i64 + buf.out[(j + 1) * V - 1] as i64;
                }
            } else if rc != 0 {
                return -2000 + rc as i64;
            }
        }
        sum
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
    let mut b = 0;
    let mut o = 0;
    unsafe { tdb_go_heap_stats(&mut b, &mut o) };
    (b, o)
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
    let a: Vec<_> = std::env::args().collect();
    let p = a[1].as_bytes();
    let h = Db(unsafe { tdb_open(p.as_ptr(), p.len() as u32) });
    assert_ne!(h.0, 0);
    if a[2] == "verify" {
        let start = 250u64.to_be_bytes();
        let mut keys = [0u8; 8 * 7];
        let mut vals = [0u8; 128 * 7];
        assert_eq!(
            unsafe { tdb_scan8x128(h.0, start.as_ptr(), 7, keys.as_mut_ptr(), vals.as_mut_ptr()) },
            7
        );
        for i in 0..7 {
            let id = 250 + i;
            assert_eq!(&keys[8 * i..8 * i + 8], &(id as u64).to_be_bytes());
            for j in 0..128 {
                assert_eq!(vals[128 * i + j], (id * 17 + j * 13 + (id >> 8)) as u8);
            }
        }
        assert_eq!(unsafe { tdb_verify(h.0) }, N as i32);
        assert_eq!(h.close(), 0);
        return;
    }
    if a[2] == "errors" {
        let k = b"empty-key";
        let m = b"no-such-key";
        let mut empty = [0u8; 1];
        let mut buf = [0u8; 2];
        let first = 0u64.to_be_bytes();
        unsafe {
            assert_eq!(
                tdb_io(h.0, 0, 1, m.len() as u32, 2, m.as_ptr(), buf.as_mut_ptr()),
                -1
            );
            assert_eq!(
                tdb_io(h.0, 0, 1, 8, 2, first.as_ptr(), buf.as_mut_ptr()),
                -2
            );
            assert_eq!(
                tdb_io(h.0, 1, 1, k.len() as u32, 0, k.as_ptr(), empty.as_mut_ptr()),
                0
            );
            assert_eq!(
                tdb_io(h.0, 0, 1, k.len() as u32, 2, k.as_ptr(), buf.as_mut_ptr()),
                0
            );
            assert_eq!(
                tdb_io(u64::MAX, 0, 1, 8, 2, first.as_ptr(), buf.as_mut_ptr()),
                -3
            );
            let mut overlap = [0u8; 256];
            let p = overlap.as_mut_ptr();
            assert_eq!(tdb_io(h.0, 0, 1, 8, 128, p as *const u8, p), -3);
            assert_eq!(tdb_io(h.0, 0, 1, 8, 128, p as *const u8, p.add(4)), -3);
            assert_eq!(tdb_io(h.0, 1, 1, 8, 128, p.add(4) as *const u8, p), -3);
        };
        assert_eq!(h.close(), 0);
        return;
    }
    let op: u32 = a[3].parse().unwrap();
    let b: u32 = a[4].parse().unwrap();
    let total: u32 = a[5].parse().unwrap();
    let exit_without_close =
        std::env::var_os("EXIT_WITHOUT_CLOSE").as_deref() == Some(std::ffi::OsStr::new("1"));
    let warmup_writes = !exit_without_close
        && std::env::var_os("WARMUP_WRITES").as_deref() == Some(std::ffi::OsStr::new("1"));
    let rev: u32 = if op == 1 {
        std::env::var("REV").unwrap_or("0".into()).parse().unwrap()
    } else {
        0
    };
    if op == 1 && warmup_writes {
        // Warm up WAL/memtable buffers using baseline (rev=0) bytes on 0..b-1 so the timed
        // pass genuinely writes rev-XORed bytes and VerifyChanges stays exact.
        setup(0);
        assert_eq!(run(h.0, 1, b, b), 0);
    }
    setup(rev);
    if op == 0 {
        assert!(run(h.0, 0, b, N as u32) > 0);
    } else if op == 2 {
        assert_eq!(run(h.0, 2, b, N as u32), 0);
    }
    let (b0, o0) = heap_totals();
    let t = std::time::Instant::now();
    let val = run(h.0, op, b, total);
    let ns = t.elapsed().as_nanos();
    assert!(val >= 0, "status {}", val);
    let (b1, o1) = heap_totals();
    println!("{},{},{},{}", ns, val, b1 - b0, o1 - o0);
    if exit_without_close {
        std::process::exit(23)
    }
    assert_eq!(h.close(), 0);
}

// Browser adapter: JS awaits fetch; Rust owns the key and output buffers and checks every byte.
#[cfg(target_arch = "wasm32")]
#[no_mangle]
pub extern "C" fn keys_at(s: u32) -> *const u8 {
    if s as usize >= N {
        return std::ptr::null();
    }
    B.with(|a| {
        let d = a.borrow();
        if d.keys.len() < N * K {
            return std::ptr::null();
        }
        unsafe { d.keys.as_ptr().add(s as usize * K) }
    })
}
#[cfg(target_arch = "wasm32")]
#[no_mangle]
pub extern "C" fn result_ptr() -> *mut u8 {
    B.with(|a| {
        let mut d = a.borrow_mut();
        if d.out.len() < 1024 * V {
            return std::ptr::null_mut();
        }
        d.out.as_mut_ptr()
    })
}
#[cfg(target_arch = "wasm32")]
#[no_mangle]
pub extern "C" fn check_rows(s: u32, b: u32) -> i32 {
    if b > 1024 || (s as usize) > N || (b as usize) > N - (s as usize) {
        return -1;
    }
    B.with(|a| {
        let d = a.borrow();
        if d.out.len() < b as usize * V || d.vals.len() < (s as usize + b as usize) * V {
            return -1;
        }
        if d.out[..b as usize * V] != d.vals[s as usize * V..(s + b) as usize * V] {
            return -1;
        };
        let mut sum = 0;
        for j in 0..b as usize {
            sum += d.out[j * V] as i32 + d.out[(j + 1) * V - 1] as i32
        }
        sum
    })
}

// Exercise the actual Wasm import against malformed requests before any timing.
#[cfg(target_arch = "wasm32")]
#[no_mangle]
pub extern "C" fn boundary_smoke() -> i32 {
    B.with(|a| {
        let mut r = a.borrow_mut();
        if r.keys.len() < N * K || r.out.len() < 1024 * V {
            return -1;
        }
        let k = r.keys.as_ptr();
        let o = r.out.as_mut_ptr();
        unsafe {
            if tdb_io(55, 0, 1, 8, 128, k, o) != -3 {
                return 1;
            }
            if tdb_io(1, 0, 1024, 4096, 1048576, k, o) != -3 {
                return 2;
            }
            if tdb_io(1, 0, 1, 8, 128, usize::MAX as *const u8, o) != -3 {
                return 3;
            }
            if tdb_io(1, 0, 1, 8, 128, o, o) != -3 {
                return 4;
            }
        }
        0
    })
}
