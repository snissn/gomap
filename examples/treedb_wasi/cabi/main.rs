//! Linux native Rust benchmark against the unmodified public GoMap example C ABI.
use std::ffi::{c_char, OsStr};
use std::fs;
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::time::Instant;

const KEY: usize = 8;
const VALUE: usize = 128;
const BATCH: usize = 64;
const READ: u32 = 0;
const WRITE: u32 = 1;
const NOOP: u32 = 2;

extern "C" {
    fn tdb_open(path: *const c_char, path_len: u32) -> u64;
    fn tdb_close(handle: u64) -> i32;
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
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

fn check(name: &str, expected: i32, actual: i32) -> io::Result<()> {
    if actual == expected {
        Ok(())
    } else {
        Err(io::Error::other(format!(
            "{name} returned {actual}, expected {expected}"
        )))
    }
}

struct Db(u64);
impl Db {
    fn open(path: &Path) -> io::Result<Self> {
        let bytes = path.as_os_str().as_bytes();
        if bytes.is_empty() || bytes.len() > 4096 || bytes.contains(&0) {
            return Err(invalid("DB path must contain 1..4096 bytes and no NUL"));
        }
        // The Go entry point accepts an explicit length and copies path bytes.
        let handle = unsafe { tdb_open(bytes.as_ptr().cast(), bytes.len() as u32) };
        if handle == 0 {
            Err(io::Error::other(format!(
                "tdb_open failed for {}",
                path.display()
            )))
        } else {
            Ok(Self(handle))
        }
    }

    fn close(mut self) -> io::Result<()> {
        let handle = std::mem::take(&mut self.0);
        check("tdb_close", 0, unsafe { tdb_close(handle) })
    }

    fn io(&self, op: u32, keys: &[u8], values: &mut [u8]) -> io::Result<()> {
        let rows = keys.len() / KEY;
        if !matches!(rows, 1 | BATCH) || keys.len() != rows * KEY || values.len() != rows * VALUE {
            return Err(invalid("unexpected fixed-width IO buffers"));
        }
        // Both buffers remain live and disjoint for the call. Go never retains
        // either, and only OpRead writes the values buffer.
        let rc = unsafe {
            tdb_io(
                self.0,
                op,
                rows as u32,
                KEY as u32,
                VALUE as u32,
                keys.as_ptr(),
                values.as_mut_ptr(),
            )
        };
        let expected = if op == WRITE { 0 } else { values.len() as i32 };
        check(
            match op {
                READ => "tdb_io/read",
                WRITE => "tdb_io/sync-write",
                NOOP => "tdb_io/noop",
                _ => "tdb_io",
            },
            expected,
            rc,
        )
    }

    fn scan64(
        &self,
        start: &[u8; KEY],
        keys: &mut [u8; KEY * BATCH],
        values: &mut [u8; VALUE * BATCH],
    ) -> io::Result<()> {
        // ABI reads the inclusive start and writes at most BATCH fixed rows.
        let rc = unsafe {
            tdb_scan8x128(
                self.0,
                start.as_ptr(),
                BATCH as u32,
                keys.as_mut_ptr(),
                values.as_mut_ptr(),
            )
        };
        check("tdb_scan8x128", BATCH as i32, rc)
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        if self.0 != 0 {
            // Normal success path checks close explicitly before reporting.
            unsafe { tdb_close(self.0) };
        }
    }
}

fn key(id: usize) -> [u8; KEY] {
    (id as u64).to_be_bytes()
}

fn value(id: usize) -> [u8; VALUE] {
    std::array::from_fn(|j| (id * 17 + j * 29 + 7) as u8)
}

fn measure(requests: usize, mut call: impl FnMut(usize) -> io::Result<()>) -> io::Result<Phase> {
    let mut ns = Vec::with_capacity(requests);
    let start = Instant::now();
    for i in 0..requests {
        let before = Instant::now();
        call(i)?;
        ns.push(before.elapsed().as_nanos());
    }
    Ok(Phase {
        elapsed_ns: start.elapsed().as_nanos(),
        ns,
    })
}

struct Phase {
    elapsed_ns: u128,
    ns: Vec<u128>,
}

impl Phase {
    fn json(&self, rows_per_request: usize) -> String {
        let requests = self.ns.len();
        let operations = requests * rows_per_request;
        let mut sorted = self.ns.clone();
        sorted.sort_unstable();
        let q = |p: usize| sorted[(requests * p).div_ceil(100) - 1] as f64 / 1e3;
        let ops = operations as f64 * 1e9 / self.elapsed_ns.max(1) as f64;
        format!(
            r#"{{"operations":{operations},"requests":{requests},"elapsed_ms":{:.6},"ops_per_second":{ops:.3},"p50_us":{:.3},"p95_us":{:.3},"p99_us":{:.3}}}"#,
            ms(self.elapsed_ns),
            q(50),
            q(95),
            q(99),
        )
    }
}

fn ms(ns: u128) -> f64 {
    ns as f64 / 1e6
}

fn record_count(argument: &OsStr) -> io::Result<usize> {
    let n = argument.to_str().and_then(|s| s.parse::<usize>().ok());
    match n {
        Some(n) if (BATCH..=65536).contains(&n) && n.is_power_of_two() => Ok(n),
        _ => Err(invalid(
            "record count must be a power of two from 64 to 65536",
        )),
    }
}

fn run(root: &Path, n: usize) -> io::Result<()> {
    let info = fs::symlink_metadata(root)?;
    if !info.is_dir() || info.permissions().mode() & 0o077 != 0 || root.read_dir()?.next().is_some()
    {
        return Err(invalid(
            "expected a fresh, empty, existing private benchmark root",
        ));
    }
    let dbpath = root.canonicalize()?.join("db");
    let mut keys = Vec::with_capacity(KEY * 2 * n);
    let mut values = Vec::with_capacity(VALUE * 2 * n);
    for id in 0..2 * n {
        keys.extend_from_slice(&key(id));
        values.extend_from_slice(&value(id));
    }
    let point_index: Vec<_> = (0..n).map(|i| (i * 405 + 131) & (n - 1)).collect();
    let mut read_keys = Vec::with_capacity(KEY * n);
    let mut want_reads = Vec::with_capacity(VALUE * n);
    for &k in &point_index {
        read_keys.extend_from_slice(&keys[KEY * k..KEY * (k + 1)]);
        want_reads.extend_from_slice(&values[VALUE * k..VALUE * (k + 1)]);
    }

    let start = Instant::now();
    let db = Db::open(&dbpath)?;
    let open_ns = start.elapsed().as_nanos();
    let set = measure(n, |i| {
        db.io(
            WRITE,
            &keys[KEY * i..KEY * (i + 1)],
            &mut values[VALUE * i..VALUE * (i + 1)],
        )
    })?;
    let batch = measure(n / BATCH, |i| {
        let lo = n + i * BATCH;
        let hi = lo + BATCH;
        db.io(
            WRITE,
            &keys[KEY * lo..KEY * hi],
            &mut values[VALUE * lo..VALUE * hi],
        )
    })?;

    // tdb_close + tdb_open is the explicitly matched materialization
    // boundary. The baseline C API has no checkpoint function.
    let start = Instant::now();
    db.close()?;
    let db = Db::open(&dbpath)?;
    let reopen_ns = start.elapsed().as_nanos();

    let mut got_point = [0; VALUE];
    let mut read_point = |i: usize| {
        db.io(READ, &read_keys[KEY * i..KEY * (i + 1)], &mut got_point)?;
        if got_point != want_reads[VALUE * i..VALUE * (i + 1)] {
            return Err(io::Error::other(format!(
                "point request {i} returned the wrong value for key {}",
                point_index[i]
            )));
        }
        Ok(())
    };
    for i in 0..n {
        read_point(i)?;
    }
    let get = measure(n, read_point)?;

    let mut got_batch = [0; VALUE * BATCH];
    let mut read_batch = |i: usize| {
        let lo = i * BATCH;
        let hi = lo + BATCH;
        db.io(READ, &read_keys[KEY * lo..KEY * hi], &mut got_batch)?;
        if got_batch != want_reads[VALUE * lo..VALUE * hi] {
            let j = got_batch
                .chunks_exact(VALUE)
                .zip(want_reads[VALUE * lo..VALUE * hi].chunks_exact(VALUE))
                .position(|(actual, expected)| actual != expected)
                .unwrap_or(0);
            return Err(io::Error::other(format!(
                "batch get {i} returned the wrong value for row {j}, key {}",
                point_index[lo + j]
            )));
        }
        Ok(())
    };
    for i in 0..n / BATCH {
        read_batch(i)?;
    }
    let get_batch = measure(n / BATCH, read_batch)?;

    let mut scan_keys = [0; KEY * BATCH];
    let mut scan_values = [0; VALUE * BATCH];
    let scan = measure(n / BATCH, |i| {
        let lo = n + i * BATCH;
        let hi = lo + BATCH;
        db.scan64(&key(lo), &mut scan_keys, &mut scan_values)?;
        if scan_keys != keys[KEY * lo..KEY * hi] || scan_values != values[VALUE * lo..VALUE * hi] {
            let j = (0..BATCH)
                .find(|&j| {
                    let id = lo + j;
                    scan_keys[KEY * j..KEY * (j + 1)] != keys[KEY * id..KEY * (id + 1)]
                        || scan_values[VALUE * j..VALUE * (j + 1)]
                            != values[VALUE * id..VALUE * (id + 1)]
                })
                .unwrap_or(0);
            let actual_key =
                u64::from_be_bytes(scan_keys[KEY * j..KEY * (j + 1)].try_into().unwrap());
            return Err(io::Error::other(format!(
                "scan request {i} row {j}: expected key {}, got {actual_key}; incorrect key or value",
                lo + j,
            )));
        }
        Ok(())
    })?;

    let mut noop_buffer = [0; VALUE];
    let noop = measure(n, |i| {
        db.io(NOOP, &keys[KEY * i..KEY * (i + 1)], &mut noop_buffer)
    })?;
    if noop_buffer != [0; VALUE] {
        return Err(io::Error::other("tdb_io/noop wrote to output"));
    }
    let start = Instant::now();
    db.close()?;
    let close_ns = start.elapsed().as_nanos();

    println!(
        concat!(
            r#"{{"records":{},"value_bytes":{},"batch_size":{},"startup_ms":0,"open_ms":{:.6},"reopen_ms":{:.6},"close_ms":{:.6},"#,
            r#""set_sync":{},"write_sync_batch":{},"get":{},"get_batch":{},"scan64":{},"noop":{},"#,
            r#""point_write_call_ns":{:?},"batch_write_call_ns":{:?},"point_read_call_ns":{:?},"batch_read_call_ns":{:?},"scan_call_ns":{:?},"noop_call_ns":{:?}}}"#,
        ),
        n,
        VALUE,
        BATCH,
        ms(open_ns),
        ms(reopen_ns),
        ms(close_ns),
        set.json(1),
        batch.json(BATCH),
        get.json(1),
        get_batch.json(BATCH),
        scan.json(BATCH),
        noop.json(1),
        set.ns,
        batch.ns,
        get.ns,
        get_batch.ns,
        scan.ns,
        noop.ns,
    );
    Ok(())
}

fn main() {
    let mut args = std::env::args_os().skip(1);
    let result = match (args.next(), args.next(), args.next()) {
        (Some(root), Some(n), None) => record_count(&n).and_then(|n| run(Path::new(&root), n)),
        _ => Err(invalid("usage: treedb-cabi-bench <fresh-private-root> <n>")),
    };
    if let Err(err) = result {
        eprintln!("treedb-cabi-bench: {err}");
        std::process::exit(1);
    }
}
