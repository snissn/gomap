#![no_std]

mod client;
use client::{encode_pairs, pairs_match, send, Op};
use core::{panic::PanicInfo, ptr::addr_of_mut, slice::from_raw_parts};

const CAP: usize = 24 * 1024;
const DONE: i32 = 1;
const CONTINUE: i32 = 0;
const NOT_FOUND: i32 = 1;
const OK: i32 = 0;
const PROFILE: &[u8] = b"wal_on_sync";
const A: &[u8] = b"\x31\x00a";
const B: &[u8] = b"\x31\x00b";
const C: &[u8] = b"\x31\x00c";
const D: &[u8] = b"\x31\x00d";
const E: &[u8] = b"\x31\x00e";
const INITIAL: &[u8] = b"before\x00\xff";
const UPDATED: &[u8] = b"after\x01\x00\xfe";
const REMOVE: &[u8] = b"delete-me\x80";
const EXCLUSIVE_BOUND: &[u8] = b"excluded";

static mut INBOX: [u8; CAP] = [0; CAP];
static mut STEP: i32 = -1;

const fn large() -> [u8; 5201] {
    let mut data = [0; 5201];
    let mut i = 0;
    while i < data.len() {
        data[i] = (i * 29 + 7) as u8;
        i += 1;
    }
    data
}
static LARGE: [u8; 5201] = large();

#[panic_handler]
fn panic(_: &PanicInfo) -> ! {
    core::arch::wasm32::unreachable()
}

#[no_mangle]
pub extern "C" fn response_ptr() -> *mut u8 {
    addr_of_mut!(INBOX).cast()
}

#[no_mangle]
pub extern "C" fn response_cap() -> u32 {
    CAP as u32
}

fn submit(step: i32) -> i32 {
    // The JS bridge permits one request in flight and never calls complete
    // synchronously from the import. This is a single JS-thread demo.
    unsafe {
        STEP = step;
    }
    let sent = match step {
        0 | 9 => send(Op::Open, b"", b""),
        1 => send(Op::Set, A, INITIAL),
        2 | 10 => send(Op::Get, A, b""),
        3 => {
            let mut wire = [0u8; 6 * 1024];
            let rows = [
                (A, UPDATED),
                (B, b"".as_slice()),
                (C, LARGE.as_slice()),
                (D, REMOVE),
                (E, EXCLUSIVE_BOUND),
            ];
            let Some(n) = encode_pairs(&mut wire, &rows) else {
                return -1 - step;
            };
            send(Op::Batch, &wire[..n], b"")
        }
        4 | 11 => send(Op::Get, B, b""),
        5 | 14 => send(Op::Scan, A, E),
        6 => send(Op::Delete, D, b""),
        7 | 13 => send(Op::Get, D, b""),
        8 => send(Op::Restart, b"", b""),
        12 => send(Op::Get, C, b""),
        15 => send(Op::Checkpoint, b"", b""),
        16 => send(Op::Close, b"", b""),
        17 => return DONE,
        _ => return -1 - step,
    };
    if sent {
        CONTINUE
    } else {
        -1 - step
    }
}

#[no_mangle]
pub extern "C" fn start() -> i32 {
    if unsafe { STEP } != -1 {
        return -100;
    }
    submit(0)
}

#[no_mangle]
pub extern "C" fn complete(status: i32, len: u32) -> i32 {
    let step = unsafe { STEP };
    if !(0..=16).contains(&step) || len as usize > CAP {
        return -100;
    }
    let data = unsafe { from_raw_parts(response_ptr(), len as usize) };
    let correct = match step {
        0 | 9 => status == OK && data == PROFILE,
        1 | 3 | 6 | 8 | 15 | 16 => status == OK && data.is_empty(),
        2 => status == OK && data == INITIAL,
        4 | 11 => status == OK && data.is_empty(),
        5 => status == OK && pairs_match(data, &[(A, UPDATED), (B, b""), (C, &LARGE), (D, REMOVE)]),
        7 | 13 => status == NOT_FOUND && data.is_empty(),
        10 => status == OK && data == UPDATED,
        12 => status == OK && data == LARGE,
        14 => status == OK && pairs_match(data, &[(A, UPDATED), (B, b""), (C, &LARGE)]),
        _ => false,
    };
    if correct {
        submit(step + 1)
    } else {
        -1 - step
    }
}
