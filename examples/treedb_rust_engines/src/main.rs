#[cfg(feature = "native-peers")]
mod adapters;
#[cfg(feature = "treedb-cabi")]
mod treedb;

#[cfg(any(
    all(feature = "native-peers", feature = "treedb-cabi"),
    not(any(feature = "native-peers", feature = "treedb-cabi"))
))]
compile_error!("select exactly one of native-peers or treedb-cabi");

use serde::Serialize;
use std::{
    collections::BTreeMap,
    error::Error,
    fs,
    io::{self, Write},
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::Path,
    time::{Duration, Instant},
};

pub type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

#[derive(Clone, Copy)]
pub enum Op<'a> {
    Set(&'a [u8], &'a [u8]),
    Delete(&'a [u8]),
}

pub type Rows = Vec<(Vec<u8>, Vec<u8>)>;

pub trait Engine {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>>;
    fn write(&self, ops: &[Op<'_>]) -> Result<()>;
    fn scan(&self, start: &[u8], max: usize) -> Result<Rows>;
    fn settle(&self) -> Result<()>;
    fn close(self: Box<Self>) -> Result<()> {
        Ok(())
    }
}

const BATCH: usize = 64;
const READS: usize = 90;
const UPSERTS: usize = 8;
type Oracle = Vec<Option<u32>>;

fn fail(message: impl Into<String>) -> Box<dyn Error + Send + Sync> {
    io::Error::other(message.into()).into()
}

fn engine(name: &str, root: &Path, _width: usize) -> Result<Box<dyn Engine>> {
    Ok(match name {
        #[cfg(feature = "treedb-cabi")]
        "treedb" => Box::new(treedb::TreeDb::open(root, _width)?),
        #[cfg(feature = "native-peers")]
        "redb" => Box::new(adapters::Redb::open(root)?),
        #[cfg(feature = "native-peers")]
        "fjall" => Box::new(adapters::Fjall::open(root)?),
        _ => return Err(fail(format!("unknown engine {name}"))),
    })
}

fn key(i: usize) -> [u8; 8] {
    (i as u64).to_be_bytes()
}

fn mix(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

// The same deterministic, incompressible-looking data from a fixed state tuple.
fn value(i: usize, version: u32, width: usize) -> Vec<u8> {
    let seed = ((i as u64) << 32) | u64::from(version);
    let mut v = vec![0; width];
    for (word, bytes) in v.chunks_exact_mut(8).enumerate() {
        let mask = (word as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        bytes.copy_from_slice(&mix(seed ^ mask).to_le_bytes());
    }
    v
}

fn ns(d: Duration) -> u64 {
    u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)
}

#[derive(Serialize)]
struct Phase {
    requests: usize,
    acknowledged: usize,
    rows: usize,
    errors: usize,
    elapsed_ns: u64,
    call_ns: Vec<u64>,
    engine_rows_per_s: f64,
    wall_rows_per_s: f64,
    p50_us: f64,
    p99_us: f64,
}

struct PhaseWriter {
    start: Instant,
    calls: Vec<u64>,
    rows: usize,
}

impl PhaseWriter {
    fn new() -> Self {
        Self {
            start: Instant::now(),
            calls: Vec::new(),
            rows: 0,
        }
    }

    fn call<T>(&mut self, rows: usize, f: impl FnOnce() -> Result<T>) -> Result<T> {
        let start = Instant::now();
        let v = f()?;
        self.calls.push(ns(start.elapsed()));
        self.rows += rows;
        Ok(v)
    }

    fn finish(self) -> Phase {
        let elapsed = ns(self.start.elapsed());
        let mut sorted = self.calls.clone();
        sorted.sort_unstable();
        let q = |p: usize| sorted[(p * sorted.len()).div_ceil(100) - 1] as f64 / 1e3;
        let sum: u64 = self.calls.iter().sum();
        Phase {
            requests: self.calls.len(),
            acknowledged: self.calls.len(),
            rows: self.rows,
            errors: 0,
            elapsed_ns: elapsed,
            p50_us: q(50),
            p99_us: q(99),
            engine_rows_per_s: self.rows as f64 * 1e9 / sum.max(1) as f64,
            wall_rows_per_s: self.rows as f64 * 1e9 / elapsed.max(1) as f64,
            call_ns: self.calls,
        }
    }
}

fn verify_point(got: Option<Vec<u8>>, id: usize, state: Option<u32>, width: usize) -> Result<()> {
    match (got, state) {
        (Some(actual), Some(v)) if actual == value(id, v, width) => Ok(()),
        (None, None) => Ok(()),
        _ => Err(fail(format!(
            "point mismatch at id {id}; expected {state:?}"
        ))),
    }
}

fn verify_rows(
    rows: Rows,
    expected: impl Iterator<Item = (usize, u32)>,
    width: usize,
) -> Result<()> {
    let mut actual = rows.into_iter();
    for (id, ver) in expected {
        match actual.next() {
            Some((k, v)) if k == key(id) && v == value(id, ver, width) => {}
            _ => {
                return Err(fail(format!(
                    "scan result mismatch at id {id}, generation {ver}"
                )))
            }
        }
    }
    if actual.next().is_some() {
        return Err(fail("scan returned extra rows"));
    }
    Ok(())
}

fn verify_all(db: &dyn Engine, state: &Oracle, width: usize) -> Result<()> {
    let live: Vec<_> = state
        .iter()
        .enumerate()
        .filter_map(|(i, v)| v.map(|v| (i, v)))
        .collect();
    for group in live.chunks(BATCH) {
        verify_rows(
            db.scan(&key(group[0].0), group.len())?,
            group.iter().copied(),
            width,
        )?;
    }
    if !db.scan(&key(state.len()), BATCH)?.is_empty() {
        return Err(fail("unexpected scan suffix"));
    }
    for (id, version) in state.iter().enumerate() {
        if version.is_none() {
            verify_point(db.get(&key(id))?, id, *version, width)?;
        }
    }
    Ok(())
}

#[derive(Serialize)]
struct Boundary {
    label: &'static str,
    settle_ns: u64,
    close_ns: u64,
    reopen_ns: u64,
    verified_live: usize,
    verified_misses: usize,
    closed_disk: Size,
}

#[derive(Default, Serialize)]
struct Size {
    apparent: u64,
    allocated: u64,
    files: usize,
}

fn disk(path: &Path) -> Result<Size> {
    let mut total = Size::default();
    let mut paths = vec![path.to_owned()];
    while let Some(path) = paths.pop() {
        for entry in fs::read_dir(path)? {
            let p = entry?;
            let t = p.file_type()?;
            if t.is_dir() {
                paths.push(p.path());
            } else if t.is_file() {
                let m = p.metadata()?;
                total.apparent += m.len();
                total.allocated += m.blocks() * 512;
                total.files += 1;
            }
        }
    }
    Ok(total)
}

fn reopen(
    db: Box<dyn Engine>,
    name: &str,
    root: &Path,
    width: usize,
    label: &'static str,
    state: &Oracle,
) -> Result<(Box<dyn Engine>, Boundary)> {
    let now = Instant::now();
    db.settle()?;
    let settle_ns = ns(now.elapsed());
    let now = Instant::now();
    db.close()?;
    let close_ns = ns(now.elapsed());
    let closed_disk = disk(root)?;
    let now = Instant::now();
    let d = engine(name, root, width)?;
    let reopen_ns = ns(now.elapsed());
    verify_all(d.as_ref(), state, width)?;
    let verified_live = state.iter().filter(|v| v.is_some()).count();
    Ok((
        d,
        Boundary {
            label,
            settle_ns,
            close_ns,
            reopen_ns,
            verified_live,
            verified_misses: state.len() - verified_live,
            closed_disk,
        },
    ))
}

fn mem_kib(key: &str) -> Result<u64> {
    let status = fs::read_to_string("/proc/self/status")?;
    status
        .lines()
        .find_map(|s| s.strip_prefix(key))
        .and_then(|s| s.split_whitespace().next())
        .and_then(|s| s.parse::<u64>().ok())
        .ok_or_else(|| fail(format!("missing memory field {key}")))
}

#[derive(Serialize)]
struct Report<'a> {
    engine: &'a str,
    initial_records: usize,
    value_bytes: usize,
    single_update_ops: usize,
    delete_ops: usize,
    mixed_ops: usize,
    scan_rows_per_request: usize,
    open_ns: u64,
    phases: BTreeMap<&'static str, Phase>,
    boundaries: Vec<Boundary>,
    mixed_counts: [usize; 3],
    reopened_current_rss_kib: u64,
    process_peak_rss_kib: u64,
}

fn run<'a>(
    name: &'a str,
    root: &Path,
    n: usize,
    width: usize,
    singles: usize,
    mixed: usize,
) -> Result<Report<'a>> {
    if !n.is_power_of_two() || n < 128 || n > 1 << 20 || n % BATCH != 0 {
        return Err(fail("records must be a power of two from 128 to 1048576"));
    }
    if !matches!(width, 128 | 4096) || singles == 0 || singles > n || mixed == 0 || mixed % 2 != 0 {
        return Err(fail(
            "use width 128 or 4096, 1..=n singles, and an even nonzero mixed count",
        ));
    }
    let meta = fs::symlink_metadata(root)?;
    if !meta.is_dir() || meta.permissions().mode() & 0o077 != 0 || root.read_dir()?.next().is_some()
    {
        return Err(fail(
            "run requires a fresh empty mode-0700 private store root",
        ));
    }
    let mut phases = BTreeMap::new();
    let open = Instant::now();
    let db = engine(name, root, width)?;
    let open_ns = ns(open.elapsed());
    let mut state = vec![Some(0); n];
    let mut p = PhaseWriter::new();
    for lo in (0..n).step_by(BATCH) {
        let keys: Vec<_> = (lo..lo + BATCH).map(key).collect();
        let vals: Vec<_> = (lo..lo + BATCH).map(|i| value(i, 0, width)).collect();
        let ops: Vec<_> = keys
            .iter()
            .zip(vals.iter())
            .map(|(k, v)| Op::Set(k, v))
            .collect();
        p.call(BATCH, || db.write(&ops))?;
    }
    phases.insert("load64", p.finish());
    let (db, after_load) = reopen(db, name, root, width, "after-load", &state)?;
    let perm = |i: usize| (i.wrapping_mul(405).wrapping_add(131)) & (n - 1);
    for i in 0..n {
        let id = perm(i);
        verify_point(db.get(&key(id))?, id, state[id], width)?;
    }
    let mut p = PhaseWriter::new();
    for i in 0..n {
        let id = perm(i);
        let got = p.call(1, || db.get(&key(id)))?;
        verify_point(got, id, state[id], width)?;
    }
    phases.insert("get", p.finish());
    let mut p = PhaseWriter::new();
    for _ in 0..2 {
        for lo in (0..n).step_by(BATCH) {
            let rows = p.call(BATCH, || db.scan(&key(lo), BATCH))?;
            verify_rows(rows, (lo..lo + BATCH).map(|i| (i, 0)), width)?;
        }
    }
    phases.insert("scan64", p.finish());
    let mut p = PhaseWriter::new();
    for i in 0..singles {
        let id = perm(i);
        let val = value(id, 1, width);
        p.call(1, || db.write(&[Op::Set(&key(id), &val)]))?;
        state[id] = Some(1);
    }
    phases.insert("set_sync", p.finish());
    let mut p = PhaseWriter::new();
    for lo in (0..n / 2).step_by(BATCH) {
        let keys: Vec<_> = (lo..lo + BATCH).map(key).collect();
        let vals: Vec<_> = (lo..lo + BATCH).map(|i| value(i, 2, width)).collect();
        let ops: Vec<_> = keys
            .iter()
            .zip(vals.iter())
            .map(|(k, v)| Op::Set(k, v))
            .collect();
        p.call(BATCH, || db.write(&ops))?;
        state[lo..lo + BATCH].fill(Some(2));
    }
    phases.insert("update64", p.finish());
    let delete_ops = singles.min(n / 8).max(1);
    let mut p = PhaseWriter::new();
    for id in 0..delete_ops {
        p.call(1, || db.write(&[Op::Delete(&key(id))]))?;
        state[id] = None;
        verify_point(db.get(&key(id))?, id, None, width)?;
    }
    phases.insert("delete_sync", p.finish());
    let mut p = PhaseWriter::new();
    for lo in (n / 2..n / 2 + n / 8).step_by(BATCH) {
        if lo + BATCH > n {
            return Err(fail("invalid mixed batch region"));
        }
        let keys: Vec<_> = (lo..lo + BATCH).map(key).collect();
        let vals: Vec<_> = (lo..lo + BATCH).map(|i| value(i, 3, width)).collect();
        let ops: Vec<_> = keys
            .iter()
            .zip(vals.iter())
            .enumerate()
            .map(|(j, (k, v))| {
                if j % 2 == 0 {
                    Op::Set(k, v)
                } else {
                    Op::Delete(k)
                }
            })
            .collect();
        p.call(BATCH, || db.write(&ops))?;
        for j in 0..BATCH {
            state[lo + j] = (j % 2 == 0).then_some(3);
        }
    }
    phases.insert("mixed_atomic64", p.finish());
    let (mut db, after_mutations) = reopen(db, name, root, width, "after-mutations", &state)?;
    let mut boundaries = vec![after_load, after_mutations];
    let mut counts = [0, 0, 0];
    for (part, phase) in ["mixed_1", "mixed_2"].into_iter().enumerate() {
        let mut p = PhaseWriter::new();
        for j in 0..mixed / 2 {
            let i = part * (mixed / 2) + j;
            let id = mix(i as u64 + 0x2cf3_90bf) as usize & (n - 1);
            let choice = (mix(i as u64 + 0x6c8e_9cf5) % 100) as usize;
            let k = key(id);
            if choice < READS {
                let got = p.call(1, || db.get(&k))?;
                verify_point(got, id, state[id], width)?;
                counts[0] += 1;
            } else if choice < READS + UPSERTS {
                let ver = 4 + u32::try_from(i)?;
                let new = value(id, ver, width);
                p.call(1, || db.write(&[Op::Set(&k, &new)]))?;
                state[id] = Some(ver);
                counts[1] += 1;
            } else {
                p.call(1, || db.write(&[Op::Delete(&k)]))?;
                state[id] = None;
                counts[2] += 1;
            }
        }
        phases.insert(phase, p.finish());
        let (fresh, boundary) = reopen(db, name, root, width, phase, &state)?;
        db = fresh;
        boundaries.push(boundary);
    }
    let reopened_current_rss_kib = mem_kib("VmRSS:")?;
    let process_peak_rss_kib = mem_kib("VmHWM:")?;
    db.close()?;
    Ok(Report {
        engine: name,
        initial_records: n,
        value_bytes: width,
        single_update_ops: singles,
        delete_ops,
        mixed_ops: mixed,
        scan_rows_per_request: BATCH,
        open_ns,
        phases,
        boundaries,
        mixed_counts: counts,
        reopened_current_rss_kib,
        process_peak_rss_kib,
    })
}

fn main() {
    if let Err(e) = cli() {
        eprintln!("rust engine benchmark failed (no successful report): {e}");
        std::process::exit(1);
    }
}

fn crash_oracle() -> Oracle {
    let mut state = vec![None; 64];
    for id in 0..64 {
        state[id] = (id % 2 == 0).then_some(1);
    }
    state[0] = None;
    state[3] = Some(2);
    state
}

fn crash_cli(command: &str, name: &str, root: &Path, width: usize) -> Result<()> {
    if !matches!(width, 128 | 4096) {
        return Err(fail("invalid crash fixture width"));
    }
    match command {
        "crash-write" => {
            let meta = fs::symlink_metadata(root)?;
            if !meta.is_dir()
                || meta.permissions().mode() & 0o077 != 0
                || root.read_dir()?.next().is_some()
            {
                return Err(fail(
                    "crash writer requires a fresh empty private directory",
                ));
            }
            let db = engine(name, root, width)?;
            let keys: Vec<_> = (0..64).map(key).collect();
            let vals: Vec<_> = (0..64).map(|id| value(id, 0, width)).collect();
            let ops: Vec<_> = keys.iter().zip(&vals).map(|(k, v)| Op::Set(k, v)).collect();
            db.write(&ops)?;
            let vals: Vec<_> = (0..64).map(|id| value(id, 1, width)).collect();
            let ops: Vec<_> = keys
                .iter()
                .zip(&vals)
                .enumerate()
                .map(|(id, (k, v))| {
                    if id % 2 == 0 {
                        Op::Set(k, v)
                    } else {
                        Op::Delete(k)
                    }
                })
                .collect();
            db.write(&ops)?;
            db.write(&[Op::Delete(&key(0))])?;
            db.write(&[Op::Set(&key(3), &value(3, 2, width))])?;
            println!("ACK {} 4", std::process::id());
            io::stdout().flush()?;
            loop {
                std::thread::sleep(Duration::from_secs(60));
            }
        }
        "crash-verify" => {
            let db = engine(name, root, width)?;
            verify_all(db.as_ref(), &crash_oracle(), width)?;
            db.close()?;
            println!("recovered");
            Ok(())
        }
        _ => Err(fail("invalid crash fixture command")),
    }
}

fn cli() -> Result<()> {
    let args: Vec<_> = std::env::args_os().collect();
    if args.len() == 5 && matches!(args[1].to_str(), Some("crash-write" | "crash-verify")) {
        return crash_cli(
            args[1].to_str().unwrap(),
            args[2]
                .to_str()
                .ok_or_else(|| fail("expected engine name"))?,
            Path::new(&args[3]),
            args[4]
                .to_str()
                .ok_or_else(|| fail("expected integer width"))?
                .parse()?,
        );
    }
    if args.len() != 7 {
        return Err(fail("usage: treedb-rust-engine-bench ENGINE FRESH_PRIVATE_ROOT RECORDS WIDTH SINGLE_UPDATES MIXED_OPS"));
    }
    let parse = |i: usize| -> Result<usize> {
        Ok(args[i]
            .to_str()
            .ok_or_else(|| fail("expected UTF-8 integer"))?
            .parse()?)
    };
    let report = run(
        args[1]
            .to_str()
            .ok_or_else(|| fail("expected engine name"))?,
        Path::new(&args[2]),
        parse(3)?,
        parse(4)?,
        parse(5)?,
        parse(6)?,
    )?;
    let mut out = io::stdout().lock();
    serde_json::to_writer(&mut out, &report)?;
    writeln!(out)?;
    Ok(())
}
