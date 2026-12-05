#[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
compile_error!("this native TreeDB WASI example currently targets Linux x86_64");

use std::{
    env,
    ffi::{c_char, c_int, c_void, CStr, CString, OsStr},
    fs::{File, OpenOptions},
    io::{self, Read, Write},
    os::{
        fd::{AsRawFd, FromRawFd},
        unix::{ffi::OsStrExt, fs::MetadataExt, fs::OpenOptionsExt},
    },
    path::Path,
    ptr::NonNull,
    thread,
    time::{Duration, Instant},
};

const O_DIRECTORY: c_int = 0o200000;
const O_NOFOLLOW: c_int = 0o400000;
const O_CLOEXEC: c_int = 0o2000000;
const LOCK_EX: c_int = 2;
const LOCK_NB: c_int = 4;
const RETRY_BUSY_STATUS: i32 = 2;
const MAX_RESULT: usize = 8 * 1024 * 1024;
const MAX_MODULE: u64 = 128 * 1024 * 1024;

#[repr(C)]
struct RawSession {
    _opaque: [u8; 0],
}

extern "C" {
    fn geteuid() -> u32;
    fn flock(fd: c_int, operation: c_int) -> c_int;
    fn openat(dirfd: c_int, pathname: *const c_char, flags: c_int, ...) -> c_int;
    fn tdb_host_new(
        root: *const c_char,
        wasm: *const u8,
        len: usize,
        env: *mut c_void,
        error: *mut c_char,
        error_cap: usize,
    ) -> *mut RawSession;
    fn tdb_host_free(session: *mut RawSession);
    fn tdb_host_request(
        session: *mut RawSession,
        op: i32,
        input: *const u8,
        input_len: usize,
        output: *mut u8,
        output_cap: usize,
        output_len: *mut usize,
        error: *mut c_char,
        error_cap: usize,
    ) -> c_int;
}

struct Lease {
    root: File,
}

fn invalid(why: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, why)
}

impl Lease {
    fn acquire(path: &Path) -> io::Result<Self> {
        let root = OpenOptions::new()
            .read(true)
            .custom_flags(O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC)
            .open(path)?;
        let meta = root.metadata()?;
        if !meta.is_dir() || meta.uid() != unsafe { geteuid() } || meta.mode() & 0o077 != 0 {
            return Err(invalid(
                "preopen root must be an owned private directory, mode 0700",
            ));
        }
        if unsafe { flock(root.as_raw_fd(), LOCK_EX | LOCK_NB) } != 0 {
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::WouldBlock {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "TreeDB preopen lease busy",
                ));
            }
            return Err(error);
        }
        // The held directory descriptor, not a writable lock file pathname,
        // owns this Linux flock until Rust or the kernel closes it.
        Ok(Self { root })
    }

    fn preopen_path(&self) -> CString {
        // Bind Wasmtime to the *exact already leased directory*: a rename or
        // replacement of the user's original pathname can't move this lease.
        CString::new(format!("/proc/self/fd/{}", self.root.as_raw_fd())).unwrap()
    }

    fn sync_directory(&self, path: &[u8]) -> io::Result<()> {
        if path == b"/" {
            return self.root.sync_all();
        }
        if !(path == b"/db" || path.starts_with(b"/db/")) {
            return Err(invalid("directory sync outside /db"));
        }
        let mut parent = None::<File>;
        // Each component is opened relative to its still-owned parent. No
        // component can be a symlink, "..", or OS-absolute pathname.
        for component in path[1..].split(|b| *b == b'/') {
            if component.is_empty() || component == b"." || component == b".." {
                return Err(invalid("invalid directory sync path"));
            }
            let name =
                CString::new(component).map_err(|_| invalid("NUL in directory sync path"))?;
            let base = parent.as_ref().unwrap_or(&self.root);
            let fd = unsafe {
                openat(
                    base.as_raw_fd(),
                    name.as_ptr(),
                    O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC,
                )
            };
            if fd < 0 {
                return Err(io::Error::last_os_error());
            }
            // openat returned a fresh fd and transferred its ownership to us.
            parent = Some(unsafe { File::from_raw_fd(fd) });
        }
        parent
            .ok_or_else(|| invalid("missing sync target"))?
            .sync_all()
    }
}

#[no_mangle]
extern "C" fn tdb_rust_lease_present(env: *mut c_void) -> i32 {
    // A non-null callback env is issued only after successful acquisition
    // and remains live until after the Wasmtime store has been destroyed.
    i32::from(!env.is_null())
}

#[no_mangle]
extern "C" fn tdb_rust_sync_directory(env: *mut c_void, path: *const u8, len: usize) -> i32 {
    if env.is_null() || path.is_null() || len == 0 || len > 4096 {
        return -1;
    }
    // C validated the Wasmtime memory view. It remains stable for this
    // synchronous, non-reentrant callback; no borrowed bytes escape it.
    let lease = unsafe { &*env.cast::<Lease>() };
    let bytes = unsafe { std::slice::from_raw_parts(path, len) };
    if lease.sync_directory(bytes).is_ok() {
        0
    } else {
        -1
    }
}

#[repr(i32)]
#[derive(Clone, Copy, Debug)]
enum Operation {
    Open,
    Set,
    Get,
    Batch,
    Scan,
    Delete,
    Checkpoint,
    Close,
    Echo = 8,
    ReadFixedBatch = 9,
    ScanCount = 10,
}

struct TreeDB {
    session: NonNull<RawSession>,
    _lease: Box<Lease>,
    out: Vec<u8>,
}

fn c_error(error: &[c_char]) -> String {
    // Every shim error buffer starts zeroed and ends NUL-terminated.
    unsafe { CStr::from_ptr(error.as_ptr()) }
        .to_string_lossy()
        .into_owned()
}

impl TreeDB {
    fn load(module: &Path, root: &Path) -> io::Result<Self> {
        let mut lease = Box::new(Lease::acquire(root)?);
        let file = File::open(module)?;
        if file.metadata()?.len() > MAX_MODULE {
            return Err(invalid("Wasm module exceeds demo limit"));
        }
        let mut wasm = Vec::new();
        file.take(MAX_MODULE + 1).read_to_end(&mut wasm)?;
        if wasm.len() as u64 > MAX_MODULE {
            return Err(invalid("Wasm module exceeds demo limit"));
        }
        let preopen = lease.preopen_path();
        let mut error = [0 as c_char; 4096];
        let session = unsafe {
            tdb_host_new(
                preopen.as_ptr(),
                wasm.as_ptr(),
                wasm.len(),
                (&mut *lease as *mut Lease).cast(),
                error.as_mut_ptr(),
                error.len(),
            )
        };
        let session = NonNull::new(session).ok_or_else(|| {
            io::Error::other(format!("instantiate TreeDB reactor: {}", c_error(&error)))
        })?;
        Ok(Self {
            session,
            _lease: lease,
            out: vec![0; MAX_RESULT],
        })
    }

    fn call(&mut self, op: Operation, input: &[u8]) -> io::Result<Option<&[u8]>> {
        let mut n = 0;
        let mut error = [0 as c_char; 4096];
        let status = unsafe {
            tdb_host_request(
                self.session.as_ptr(),
                op as i32,
                input.as_ptr(),
                input.len(),
                self.out.as_mut_ptr(),
                self.out.len(),
                &mut n,
                error.as_mut_ptr(),
                error.len(),
            )
        };
        match status {
            0 if n <= self.out.len() => Ok(Some(&self.out[..n])),
            1 if matches!(op, Operation::Get) => Ok(None),
            _ => Err(io::Error::other(format!("{op:?}: {}", c_error(&error)))),
        }
    }

    fn ack(&mut self, op: Operation, args: &[u8]) -> io::Result<()> {
        match self.call(op, args)? {
            Some([]) => Ok(()),
            _ => Err(io::Error::other(format!("{op:?}: invalid ACK payload"))),
        }
    }

    fn open(&mut self) -> io::Result<String> {
        let value = self
            .call(Operation::Open, &[])?
            .ok_or_else(|| invalid("missing open ACK"))?;
        Ok(String::from_utf8_lossy(value).into_owned())
    }

    fn set(&mut self, key: &[u8], value: &[u8]) -> io::Result<()> {
        let mut args = Vec::new();
        put_pair(&mut args, key, value)?;
        self.ack(Operation::Set, &args)
    }

    fn batch(&mut self, entries: &[(&[u8], &[u8])]) -> io::Result<()> {
        let mut args = Vec::new();
        put_count(&mut args, entries.len())?;
        for &(key, value) in entries {
            put_pair(&mut args, key, value)?;
        }
        self.ack(Operation::Batch, &args)
    }

    fn expect_get(&mut self, key: &[u8], expected: Option<&[u8]>) -> io::Result<()> {
        let value = self.call(Operation::Get, key)?;
        if value == expected {
            Ok(())
        } else {
            Err(io::Error::other(format!(
                "get {key:?}: expected length {:?}, got length {:?}",
                expected.map(<[u8]>::len),
                value.map(<[u8]>::len)
            )))
        }
    }

    fn expect_scan(
        &mut self,
        start: &[u8],
        end: &[u8],
        expected: &[(&[u8], &[u8])],
    ) -> io::Result<()> {
        let mut args = Vec::new();
        put_pair(&mut args, start, end)?;
        self.expect_scan_frame(Operation::Scan, &args, expected)
    }

    fn expect_scan_frame(
        &mut self,
        op: Operation,
        args: &[u8],
        expected: &[(&[u8], &[u8])],
    ) -> io::Result<()> {
        let result = self.call(op, args)?.ok_or_else(|| invalid("bad scan"))?;
        let mut expected_frame = Vec::new();
        put_count(&mut expected_frame, expected.len())?;
        for &(key, val) in expected {
            put_pair(&mut expected_frame, key, val)?;
        }
        if result == expected_frame {
            Ok(())
        } else {
            let offset = result
                .iter()
                .zip(&expected_frame)
                .position(|(a, b)| a != b)
                .unwrap_or_else(|| result.len().min(expected_frame.len()));
            let end0 = result.len().min(offset + 12);
            let end1 = expected_frame.len().min(offset + 12);
            Err(io::Error::other(format!(
                "scan: expected {} exact rows in {} bytes, got {} bytes; first mismatch at byte {offset}, expected {:02x?}, got {:02x?}",
                expected.len(),
                expected_frame.len(),
                result.len(),
                &expected_frame[offset..end1],
                &result[offset..end0]
            )))
        }
    }
}

impl Drop for TreeDB {
    fn drop(&mut self) {
        // Explicit Close is tested by normal commands. Drop only tears down
        // the runtime. SIGKILL test intentionally bypasses both.
        unsafe { tdb_host_free(self.session.as_ptr()) };
    }
}

fn put_count(buf: &mut Vec<u8>, count: usize) -> io::Result<()> {
    let n = u32::try_from(count).map_err(|_| invalid("value exceeds ABI length"))?;
    buf.extend_from_slice(&n.to_le_bytes());
    Ok(())
}

fn put_pair(buf: &mut Vec<u8>, a: &[u8], b: &[u8]) -> io::Result<()> {
    put_count(buf, a.len())?;
    put_count(buf, b.len())?;
    buf.extend_from_slice(a);
    buf.extend_from_slice(b);
    Ok(())
}

const A: &[u8] = b"\x31\x00a";
const B: &[u8] = b"\x31\x00b";
const C: &[u8] = b"\x31\x00c";
const D: &[u8] = b"\x31\x00d";
const E: &[u8] = b"\x31\x00e";
const INITIAL: &[u8] = b"before\x00\xff";
const UPDATED: &[u8] = b"after\x01\x00\xfe";
const REMOVE: &[u8] = b"delete-me\x80";
const BOUND: &[u8] = b"excluded";

fn verify(db: &mut TreeDB, large: &[u8]) -> io::Result<()> {
    db.expect_get(A, Some(UPDATED))?;
    db.expect_get(B, Some(b""))?;
    db.expect_get(C, Some(large))?;
    db.expect_get(D, None)?;
    db.expect_get(E, Some(BOUND))?;
    db.expect_scan(A, E, &[(A, UPDATED), (B, b""), (C, large)])?;
    Ok(())
}

fn write(db: &mut TreeDB, large: &[u8]) -> io::Result<()> {
    for key in [A, B, C, D, E] {
        db.expect_get(key, None)?;
    }
    db.set(A, INITIAL)?;
    db.expect_get(A, Some(INITIAL))?;
    db.batch(&[(A, UPDATED), (B, b""), (C, large), (D, REMOVE), (E, BOUND)])?;
    db.expect_scan(A, E, &[(A, UPDATED), (B, b""), (C, large), (D, REMOVE)])?;
    db.ack(Operation::Delete, D)?;
    verify(db, large)
}

const BENCH_BATCH: usize = 64;
const BENCH_VALUE: usize = 128;

struct BenchRecord {
    point_key: [u8; 8],
    batch_key: [u8; 8],
    point_value: [u8; BENCH_VALUE],
    batch_value: [u8; BENCH_VALUE],
}

fn bench_sizes(sample: Option<&OsStr>) -> io::Result<usize> {
    let n = if let Some(value) = sample {
        value
            .to_str()
            .and_then(|v| v.parse::<usize>().ok())
            .ok_or_else(|| invalid("invalid bench records"))?
    } else {
        1024
    };
    if !n.is_power_of_two() || !(BENCH_BATCH..=65536).contains(&n) {
        return Err(invalid(
            "bench records must be a power of 2 from 64 to 65536",
        ));
    }
    Ok(n)
}

fn bench_phase(
    count: usize,
    mut operation: impl FnMut(usize) -> io::Result<()>,
) -> io::Result<(u128, Vec<u128>)> {
    let mut calls = Vec::with_capacity(count);
    let start = Instant::now();
    for i in 0..count {
        let call = Instant::now();
        operation(i)?;
        calls.push(call.elapsed().as_nanos());
    }
    Ok((start.elapsed().as_nanos(), calls))
}

fn as_ms(ns: u128) -> f64 {
    ns as f64 / 1e6
}

fn phase_summary(operations: usize, total_ns: u128, calls: &[u128]) -> String {
    let requests = calls.len();
    let mut sorted = calls.to_vec();
    sorted.sort_unstable();
    let q = |p: usize| sorted[(requests * p).div_ceil(100) - 1] as f64 / 1e3;
    let ops = operations as f64 * 1e9 / total_ns.max(1) as f64;
    format!(
        r#"{{"operations":{operations},"requests":{requests},"elapsed_ms":{:.6},"ops_per_second":{ops:.3},"p50_us":{:.3},"p95_us":{:.3},"p99_us":{:.3}}}"#,
        as_ms(total_ns),
        q(50),
        q(95),
        q(99),
    )
}

fn bench(
    db: &mut TreeDB,
    n: usize,
    do_echo: bool,
    startup_ns: u128,
    open_ns: u128,
) -> io::Result<()> {
    let records: Vec<_> = (0..n)
        .map(|i| BenchRecord {
            point_key: (i as u64).to_be_bytes(),
            batch_key: ((n + i) as u64).to_be_bytes(),
            point_value: std::array::from_fn(|j| (i * 17 + j * 29 + 7) as u8),
            batch_value: std::array::from_fn(|j| ((n + i) * 17 + j * 29 + 7) as u8),
        })
        .collect();
    let (point_writes_ns, point_write_call_ns) = bench_phase(n, |i| {
        db.set(&records[i].point_key, &records[i].point_value)
    })?;
    let mut pairs: [(&[u8], &[u8]); BENCH_BATCH] = [(&[], &[]); BENCH_BATCH];
    let (batch_writes_ns, batch_write_call_ns) = bench_phase(n / BENCH_BATCH, |batch| {
        for (j, pair) in pairs.iter_mut().enumerate() {
            let r = &records[batch * BENCH_BATCH + j];
            *pair = (&r.batch_key, &r.batch_value);
        }
        db.batch(&pairs)
    })?;
    // Materialize the writes and reopen the engine with a clean read path.
    // The compiled module and Wasmtime instance stay live across both calls.
    let time = Instant::now();
    db.ack(Operation::Close, &[])?;
    db.ack(Operation::Open, &[])?;
    let reopen_ns = time.elapsed().as_nanos();
    let point_index = |i: usize| i.wrapping_mul(405).wrapping_add(131) & (n - 1);
    for i in 0..n {
        let r = &records[point_index(i)];
        db.expect_get(&r.point_key, Some(&r.point_value))?;
    }
    let (point_reads_ns, point_read_call_ns) = bench_phase(n, |i| {
        let r = &records[point_index(i)];
        db.expect_get(&r.point_key, Some(&r.point_value))
    })?;
    // One snapshot per request; share the single-read permutation and verify
    // every fixed-width value in request order.
    let mut get_batch = |batch: usize| -> io::Result<()> {
        let base = batch * BENCH_BATCH;
        let mut packed_keys = [0; BENCH_BATCH * 8];
        for (j, key) in packed_keys.chunks_exact_mut(8).enumerate() {
            key.copy_from_slice(&records[point_index(base + j)].point_key);
        }
        let result = db
            .call(Operation::ReadFixedBatch, &packed_keys)?
            .ok_or_else(|| invalid("missing fixed-batch response"))?;
        if result.len() != BENCH_BATCH * BENCH_VALUE {
            return Err(invalid("wrong fixed-batch response length"));
        }
        for (j, value) in result.chunks_exact(BENCH_VALUE).enumerate() {
            let i = point_index(base + j);
            if value != records[i].point_value {
                return Err(io::Error::other(format!(
                    "fixed-batch value mismatch at key {i}"
                )));
            }
        }
        Ok(())
    };
    for batch in 0..n / BENCH_BATCH {
        get_batch(batch)?;
    }
    let (batch_reads_ns, batch_read_call_ns) = bench_phase(n / BENCH_BATCH, get_batch)?;
    let (scan_ns, scan_call_ns) = bench_phase(n / BENCH_BATCH, |batch| {
        let base = batch * BENCH_BATCH;
        for (j, pair) in pairs.iter_mut().enumerate() {
            let r = &records[base + j];
            *pair = (&r.batch_key, &r.batch_value);
        }
        db.expect_scan_frame(Operation::ScanCount, &records[base].batch_key, &pairs)
    })?;
    let echo = if do_echo {
        let (ns, calls) = bench_phase(n, |i| {
            let sent = &records[i].point_value;
            if db.call(Operation::Echo, sent)? == Some(sent.as_slice()) {
                Ok(())
            } else {
                Err(io::Error::other("echo response differs from request"))
            }
        })?;
        let summary = phase_summary(n, ns, &calls);
        format!(r#""echo_ns":{ns},"echo_call_ns":{calls:?},"echo":{summary}"#)
    } else {
        String::from(r#""echo":null"#)
    };
    let time = Instant::now();
    db.ack(Operation::Close, &[])?;
    let close_ns = time.elapsed().as_nanos();
    let set_sync = phase_summary(n, point_writes_ns, &point_write_call_ns);
    let write_sync_batch = phase_summary(n, batch_writes_ns, &batch_write_call_ns);
    let get = phase_summary(n, point_reads_ns, &point_read_call_ns);
    let get_batch = phase_summary(n, batch_reads_ns, &batch_read_call_ns);
    let scan64 = phase_summary(n, scan_ns, &scan_call_ns);
    println!(
        r#"{{"records":{n},"value_bytes":{BENCH_VALUE},"batch_size":{BENCH_BATCH},"startup_ns":{startup_ns},"open_ns":{open_ns},"point_writes_ns":{point_writes_ns},"batch_writes_ns":{batch_writes_ns},"point_reads_ns":{point_reads_ns},"batch_reads_ns":{batch_reads_ns},"scan_ns":{scan_ns},"reopen_ns":{reopen_ns},"close_ns":{close_ns},"startup_ms":{:.6},"open_ms":{:.6},"reopen_ms":{:.6},"close_ms":{:.6},"set_sync":{set_sync},"write_sync_batch":{write_sync_batch},"get":{get},"get_batch":{get_batch},"scan64":{scan64},"point_write_call_ns":{point_write_call_ns:?},"batch_write_call_ns":{batch_write_call_ns:?},"point_read_call_ns":{point_read_call_ns:?},"batch_read_call_ns":{batch_read_call_ns:?},"scan_call_ns":{scan_call_ns:?},{echo}}}"#,
        as_ms(startup_ns),
        as_ms(open_ns),
        as_ms(reopen_ns),
        as_ms(close_ns),
    );
    Ok(())
}

fn usage(exec: &OsStr) -> io::Error {
    invalid(&format!(
        "usage: {} <guest.wasm> <private-root-dir> write [--hold] | verify | probe | bench [records] [--echo]",
        exec.to_string_lossy()
    ))
}

fn run() -> io::Result<()> {
    let args: Vec<_> = env::args_os().collect();
    if !(4..=6).contains(&args.len()) {
        return Err(usage(&args[0]));
    }
    let command = args[3].as_os_str().as_bytes();
    let hold = args.len() == 5 && command == b"write" && args[4] == "--hold";
    let root = Path::new(&args[2]);
    let bench_options = if command == b"bench" {
        let mut rest = &args[4..];
        let echo = rest.last().is_some_and(|arg| arg == "--echo");
        if echo {
            rest = &rest[..rest.len() - 1];
        }
        if rest.len() > 1 || root.join("db").exists() {
            return Err(invalid(
                "bench requires a fresh private root and optional records/echo",
            ));
        }
        Some((bench_sizes(rest.first().map(|arg| arg.as_os_str()))?, echo))
    } else {
        if (args.len() != 4 && !hold) || !matches!(command, b"write" | b"verify" | b"probe") {
            return Err(usage(&args[0]));
        }
        None
    };
    let startup = Instant::now();
    let mut db = TreeDB::load(Path::new(&args[1]), root)?;
    let startup_ns = startup.elapsed().as_nanos();
    let open = Instant::now();
    let profile = db.open()?;
    let open_ns = open.elapsed().as_nanos();
    if command == b"probe" {
        db.ack(Operation::Close, &[])?;
        println!("ABI_PROBE_OK profile={profile}");
        return Ok(());
    }

    if !profile.is_empty() {
        return Err(invalid(
            "expected an empty open ACK from the TreeDB WASI reactor",
        ));
    }
    if let Some((n, echo)) = bench_options {
        return bench(&mut db, n, echo, startup_ns, open_ns);
    }
    let large: Vec<_> = (0..5201).map(|i| (i * 29 + 7) as u8).collect();
    if command == b"write" {
        write(&mut db, &large)?;
        if hold {
            // The parent test reliably kills only after the three acknowledged
            // mutation requests. No checkpoint or close is sent in this mode.
            let mut stdout = io::stdout().lock();
            writeln!(
                stdout,
                "ACK pid={} sync_requests=3 wal=required-by-guest",
                std::process::id()
            )?;
            stdout.flush()?;
            drop(stdout);
            loop {
                thread::sleep(Duration::from_secs(60));
            }
        }
    } else {
        verify(&mut db, &large)?;
    }
    db.ack(Operation::Checkpoint, &[])?;
    db.ack(Operation::Close, &[])?;
    println!("PASS {}", String::from_utf8_lossy(command));
    Ok(())
}

fn main() {
    if let Err(error) = run() {
        eprintln!("treedb-rust-wasi: {error}");
        std::process::exit(if error.kind() == io::ErrorKind::WouldBlock {
            RETRY_BUSY_STATUS
        } else {
            1
        });
    }
}
