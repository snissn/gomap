"""Standalone disposable PostgreSQL cluster and synchronous libpq helpers."""

from contextlib import contextmanager
import ctypes as C
import ctypes.util
import os
from pathlib import Path
import secrets
import shlex
import shutil
import socket
import struct
import subprocess
import tempfile
import time

I64 = struct.Struct("!q")
ROW_FIELDS = struct.Struct("!hiqiq")
PG_COMMAND_OK, PG_TUPLES_OK, PG_COPY_IN = 1, 2, 4


class PGError(RuntimeError):
    pass


class LibPQ:
    def __init__(self):
        name = os.environ.get("LIBPQ") or ctypes.util.find_library("pq")
        if not name:
            raise RuntimeError("install libpq or set LIBPQ=/path/to/libpq.so")
        self.lib = C.CDLL(name)
        p, s, i = C.c_void_p, C.c_char_p, C.c_int
        strings = C.POINTER(s)
        sig = {
            "PQconnectdbParams": (p, [strings, strings, i]),
            "PQstatus": (i, [p]),
            "PQerrorMessage": (s, [p]),
            "PQfinish": (None, [p]),
            "PQsendQuery": (i, [p, s]),
            "PQgetResult": (p, [p]),
            "PQexecParams": (p, [p, s, i, p, strings, p, p, i]),
            "PQresultStatus": (i, [p]),
            "PQresultErrorMessage": (s, [p]),
            "PQcmdStatus": (s, [p]),
            "PQcmdTuples": (s, [p]),
            "PQgetvalue": (s, [p, i, i]),
            "PQgetisnull": (i, [p, i, i]),
            "PQntuples": (i, [p]),
            "PQnfields": (i, [p]),
            "PQclear": (None, [p]),
        }
        for fn_name, (result, args) in sig.items():
            fn = getattr(self.lib, fn_name)
            fn.restype, fn.argtypes = result, args


class Conn:
    def __init__(self, pq, port, password):
        self.pq = pq.lib
        attrs = {
            "host": b"127.0.0.1",
            "port": str(port).encode(),
            "user": b"treedb_harness",
            "password": password.encode(),
            "dbname": b"postgres",
            "connect_timeout": b"2",
            "application_name": b"treedb-fdw-harness",
        }
        chars = C.c_char_p * (len(attrs) + 1)
        self.raw = self.pq.PQconnectdbParams(
            chars(*(k.encode() for k in attrs)),
            chars(*attrs.values()),
            0,
        )
        if not self.raw:
            raise PGError("libpq could not allocate connection")
        if self.pq.PQstatus(self.raw) != 0:
            msg = self.pq.PQerrorMessage(self.raw)
            self.close()
            raise PGError(msg.decode(errors="replace").strip())

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def close(self):
        if self.raw:
            self.pq.PQfinish(self.raw)
            self.raw = None

    def query(self, sql, *params):
        args = (C.c_char_p * len(params))(*(str(x).encode() for x in params))
        res = self.pq.PQexecParams(
            self.raw, sql.encode(), len(params), None, args, None, None, 0
        )
        if not res:
            raise PGError(
                self.pq.PQerrorMessage(self.raw).decode(errors="replace").strip()
            )
        try:
            status = self.pq.PQresultStatus(res)
            if status not in (PG_COMMAND_OK, PG_TUPLES_OK):
                raise PGError(
                    self.pq.PQresultErrorMessage(res).decode(errors="replace").strip()
                )
            cmd = self.pq.PQcmdStatus(res).decode(errors="replace")
            count = int(self.pq.PQcmdTuples(res) or 0)
            fields = range(self.pq.PQnfields(res))
            rows = [
                tuple(
                    None
                    if self.pq.PQgetisnull(res, row, col)
                    else self.pq.PQgetvalue(res, row, col)
                    for col in fields
                )
                for row in range(self.pq.PQntuples(res))
            ]
            return cmd, count, rows
        finally:
            self.pq.PQclear(res)

    def send_commit(self):
        if self.pq.PQsendQuery(self.raw, b"COMMIT") != 1:
            raise PGError(
                self.pq.PQerrorMessage(self.raw).decode(errors="replace").strip()
            )

    def commit_received(self):
        committed = False
        while res := self.pq.PQgetResult(self.raw):
            try:
                if (
                    self.pq.PQresultStatus(res) == PG_COMMAND_OK
                    and self.pq.PQcmdStatus(res) == b"COMMIT"
                ):
                    committed = True
            finally:
                self.pq.PQclear(res)
        return committed

    def scalar(self, sql):
        rows = self.query(sql)[2]
        if len(rows) != 1 or len(rows[0]) != 1 or rows[0][0] is None:
            raise RuntimeError(f"expected one non-null scalar from {sql!r}: {rows!r}")
        return rows[0][0]


class Cluster:
    """Disposable private PostgreSQL cluster; never attaches to an existing server."""

    def __init__(self, args, label):
        self.args = args
        self.label = label
        if os.geteuid() == 0:
            raise RuntimeError("initdb must run as an unprivileged user")
        pgconfig = shutil.which("pg_config")
        bindir = args.pg_bindir
        if bindir is None and pgconfig:
            bindir = subprocess.check_output([pgconfig, "--bindir"], text=True).strip()
        if bindir is None:
            raise RuntimeError("provide --pg-bindir containing initdb and pg_ctl")
        self.bindir = Path(bindir).resolve(strict=True)
        self.env = {k: v for k, v in os.environ.items() if not k.startswith("PG")}
        self.env["LC_ALL"] = "C"
        self.pq = LibPQ()
        self.tmp = None

    def pg(self, utility, *args):
        result = subprocess.run(
            [str(self.bindir / utility), *map(str, args)],
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            env=self.env,
            timeout=90,
        )
        if result.returncode:
            raise RuntimeError(f"{utility}: {result.stdout.strip()}")

    def __enter__(self):
        try:
            self.tmp = tempfile.TemporaryDirectory(
                prefix="treedb-pg-", dir=self.args.work_dir
            )
            self.work = Path(self.tmp.name)
            self.data = self.work / "data"
            self.log = self.work / "postgres.log"
            with socket.socket(socket.AF_INET) as probe:
                probe.bind(("127.0.0.1", 0))
                self.port = probe.getsockname()[1]
            self.password = secrets.token_urlsafe(32)
            pwfile = self.work / "pg-password"
            fd = os.open(pwfile, os.O_WRONLY | os.O_EXCL | os.O_CREAT, 0o600)
            with os.fdopen(fd, "w") as password_file:
                password_file.write(self.password + "\n")
            extra = ["-L", self.args.pg_sharedir] if self.args.pg_sharedir else []
            try:
                self.pg(
                    "initdb",
                    "-D",
                    self.data,
                    "-U",
                    "treedb_harness",
                    "--auth=scram-sha-256",
                    f"--pwfile={pwfile}",
                    "--no-locale",
                    "--encoding=UTF8",
                    *extra,
                )
            finally:
                pwfile.unlink()
            cfg = [
                "-p",
                str(self.port),
                "-c",
                "listen_addresses=127.0.0.1",
                "-c",
                "unix_socket_directories=",
                "-c",
                "fsync=on",
                "-c",
                "synchronous_commit=on",
                "-c",
                "full_page_writes=on",
                "-c",
                "restart_after_crash=on",
                "-c",
                "statement_timeout=60000",
                "-c",
                "bytea_output=hex",
                "-c",
                "timezone=UTC",
            ]
            self.pg(
                "pg_ctl",
                "-D",
                self.data,
                "-l",
                self.log,
                "-w",
                "-t",
                "30",
                "-o",
                shlex.join(cfg),
                "start",
            )
            with self.connection() as db:
                if db.scalar("SHOW data_directory") != os.fsencode(self.data):
                    raise RuntimeError(
                        "server data directory must be the new disposable cluster"
                    )
                durable = tuple(
                    db.scalar("SHOW " + g)
                    for g in ("fsync", "synchronous_commit", "full_page_writes")
                )
                if durable != (b"on", b"on", b"on"):
                    raise RuntimeError(f"unexpected durability settings: {durable!r}")
            return self
        except BaseException:
            self.__exit__(None, None, None)
            raise

    def __exit__(self, *_):
        stop_error = None
        try:
            if self.tmp and (self.data / "postmaster.pid").exists():
                self.pg(
                    "pg_ctl",
                    "-D",
                    self.data,
                    "-w",
                    "-t",
                    "30",
                    "-m",
                    "immediate",
                    "stop",
                )
        except BaseException as error:
            stop_error = error
            self.tmp._finalizer.detach()
        finally:
            if self.tmp and self.log.is_file():
                shutil.copyfile(
                    self.log, self.args.output / f"{self.label}.postgres.log"
                )
            if not stop_error and self.tmp:
                self.tmp.cleanup()
        if stop_error:
            raise RuntimeError(
                f"private cluster cleanup failed; preserved {self.data}"
            ) from stop_error

    @contextmanager
    def connection(self):
        with Conn(self.pq, self.port, self.password) as db:
            yield db

    def postmaster(self):
        return int((self.data / "postmaster.pid").read_text().splitlines()[0])

    def recovery(self, pid, log_offset):
        deadline = time.monotonic() + 45
        expected = f"server process (PID {pid}) was terminated by signal 9".encode()
        last_error = None
        while time.monotonic() < deadline:
            with self.log.open("rb") as handle:
                handle.seek(log_offset)
                part = handle.read()
            hit = part.find(expected)
            if (
                hit >= 0
                and b"database system is ready to accept connections" in part[hit:]
            ):
                try:
                    with self.connection() as db:
                        if db.scalar("SELECT pg_is_in_recovery()") == b"f":
                            return
                except PGError as error:
                    last_error = error
            time.sleep(0.04)
        raise RuntimeError(
            f"no completed crash recovery logged for private backend {pid}: {last_error}"
        )


class Binary:
    """Binary-protocol libpq helper for prepared execution and binary COPY."""

    def __init__(self, conn):
        self.conn, self.pq = conn, conn.pq
        ptr, cs, ii = C.c_void_p, C.c_char_p, C.c_int
        sigs = {
            "PQprepare": (ptr, [ptr, cs, cs, ii, C.POINTER(C.c_uint)]),
            "PQexecPrepared": (
                ptr,
                [ptr, cs, ii, C.POINTER(cs), C.POINTER(ii), C.POINTER(ii), ii],
            ),
            "PQgetlength": (ii, [ptr, ii, ii]),
            "PQputCopyData": (ii, [ptr, cs, ii]),
            "PQputCopyEnd": (ii, [ptr, cs]),
            "PQexec": (ptr, [ptr, cs]),
        }
        for name, (ret, args) in sigs.items():
            fn = getattr(self.pq, name)
            fn.restype, fn.argtypes = ret, args
        # Other harness calls still need PQgetvalue as a c_char_p text wrapper.
        self.value = C.CFUNCTYPE(ptr, ptr, ii, ii)(
            C.cast(self.pq.PQgetvalue, ptr).value
        )

    def check(self, result, wanted):
        if not result:
            raise PGError(self.pq.PQerrorMessage(self.conn.raw).decode(errors="replace"))
        if self.pq.PQresultStatus(result) != wanted:
            raise PGError(self.pq.PQresultErrorMessage(result).decode(errors="replace"))

    def timed_execute(self, name, args):
        name = name.encode()
        n = len(args)
        values = (C.c_char_p * n)(*args)
        lengths = (C.c_int * n)(*map(len, args))
        fmts = (C.c_int * n)(*([1] * n))
        t = time.perf_counter_ns()
        result = self.pq.PQexecPrepared(
            self.conn.raw, name, n, values, lengths, fmts, 1
        )
        return result, time.perf_counter_ns() - t

    def bytes_at(self, res, row, col):
        if self.pq.PQgetisnull(res, row, col):
            raise ValueError("unexpected SQL NULL")
        return C.string_at(
            self.value(res, row, col), self.pq.PQgetlength(res, row, col)
        )

    def copy(self, table, row_ids, buckets, payloads):
        packet = bytearray(b"PGCOPY\n\xff\r\n\0" + b"\0" * 8)
        for k in row_ids:
            v = payloads(k)
            packet.extend(ROW_FIELDS.pack(3, 8, k, 8, k % buckets))
            packet.extend(struct.pack("!i", len(v)))
            packet.extend(v)
        packet.extend(b"\xff\xff")
        packet = bytes(packet)
        res = self.pq.PQexec(
            self.conn.raw, f"COPY {table} FROM STDIN (FORMAT binary)".encode()
        )
        try:
            self.check(res, PG_COPY_IN)
        finally:
            if res:
                self.pq.PQclear(res)
        if self.pq.PQputCopyData(self.conn.raw, packet, len(packet)) != 1:
            raise PGError("libpq COPY write failed")
        if self.pq.PQputCopyEnd(self.conn.raw, None) != 1:
            raise PGError("libpq COPY end failed")
        res = self.pq.PQgetResult(self.conn.raw)
        try:
            self.check(res, PG_COMMAND_OK)
            if self.pq.PQcmdStatus(res) != f"COPY {len(row_ids)}".encode():
                raise ValueError("incomplete COPY seed")
        finally:
            if res:
                self.pq.PQclear(res)
        unexpected = self.pq.PQgetResult(self.conn.raw)
        if unexpected:
            self.pq.PQclear(unexpected)
            raise PGError("unexpected extra COPY result")
