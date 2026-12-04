#!/usr/bin/env python3
"""Exact bytes, clean process reopen, exclusive lease and forced writer kill."""
import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import selectors
import shutil
import signal
import subprocess
import sys
import tempfile


def run(binary, wasm, root, *args):
    return subprocess.run(
        [binary, wasm, str(root), *args],
        capture_output=True, text=True, timeout=120,
    )


def physical_files(root):
    return {str(path.relative_to(root)): path.stat().st_size
            for path in (root / "db").rglob("*") if path.is_file()}


def successful(result, prefix, root):
    if result.returncode or not result.stdout.startswith(prefix):
        raise RuntimeError(
            f"expected {prefix!r}; exit={result.returncode}; "
            f"stdout={result.stdout!r}; stderr={result.stderr!r}; "
            f"native_files={physical_files(root)!r}"
        )
    print(result.stdout.strip(), file=sys.stderr, flush=True)
    return result.stdout.strip()


def read_ack(writer):
    with selectors.DefaultSelector() as selector:
        selector.register(writer.stdout, selectors.EVENT_READ)
        if not selector.select(timeout=120):
            raise RuntimeError("writer did not reach ACK within 120 s")
        line = writer.stdout.readline().strip()
    if not line.startswith(f"ACK pid={writer.pid} sync_requests=3 ") or writer.poll() is not None:
        raise RuntimeError(f"wrong writer ACK {line!r} or writer already exited")
    return line


@contextmanager
def suite_directory(base, preserve_on_failure):
    root = Path(tempfile.mkdtemp(prefix="treedb-rust-wasi-", dir=base)).resolve()
    preserve = False
    try:
        yield root
    except BaseException:
        preserve = preserve_on_failure
        if preserve:
            print(f"Preserved failing fixture: {root}", file=sys.stderr, flush=True)
        raise
    finally:
        if not preserve:
            shutil.rmtree(root)


def run_suite(binary, wasm, base, preserve_on_failure=False):
    host = str(Path(binary).resolve(strict=True))
    guest = str(Path(wasm).resolve(strict=True))
    with suite_directory(base, preserve_on_failure) as root:
        clean, crash = root / "clean", root / "crash"
        clean.mkdir(mode=0o700)
        crash.mkdir(mode=0o700)
        clean_write = successful(run(host, guest, clean, "write"), "PASS write", clean)
        clean_reopened = successful(run(host, guest, clean, "verify"), "PASS verify", clean)
        writer = subprocess.Popen(
            [host, guest, str(crash), "write", "--hold"],
            cwd=root, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        try:
            ack = read_ack(writer)
            print(ack, file=sys.stderr, flush=True)
            competing = run(host, guest, crash, "verify")
            if competing.returncode != 2 or "lease busy" not in competing.stderr:
                raise RuntimeError(f"competing host did not fail closed: {competing!r}")
            # We own this child and its fresh store, and verify its self-identified
            # PID above. No process enumeration, guessed PID, or live DB target.
            assert writer.poll() is None
            writer.send_signal(signal.SIGKILL)
            status = writer.wait(timeout=15)
            if status != -signal.SIGKILL:
                raise RuntimeError(f"writer did not exit via SIGKILL: {status}")
        except Exception:
            if writer.poll() is None:
                writer.kill()
            out, err = writer.communicate(timeout=15)
            print(json.dumps({"writer_debug_stdout": out, "writer_debug_stderr": err}))
            raise
        finally:
            writer.stdout.close()
            writer.stderr.close()

        files = physical_files(crash)
        if not any(size > 0 and path.startswith("db/wal/") for path, size in files.items()):
            raise RuntimeError(f"no byte-bearing WAL after SIGKILL: {files!r}")
        reopened = successful(run(host, guest, crash, "verify"), "PASS verify", crash)
        return {
            "clean_write": clean_write, "clean_process_reopen": clean_reopened,
            "durable_ack": ack, "second_process_lease_rejected": True, "exit_signal": -status,
            "native_files_before_recovery": files, "crash_process_reopen": reopened,
            "normal_and_abrupt_cases_checked_exact_bytes": True,
        }


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("host")
    cli.add_argument("wasm")
    cli.add_argument("--tmpdir", default=os.environ.get("TMPDIR"))
    cli.add_argument("--preserve-on-failure", action="store_true")
    args = cli.parse_args()
    print(json.dumps(run_suite(args.host, args.wasm, args.tmpdir, args.preserve_on_failure), sort_keys=True))
