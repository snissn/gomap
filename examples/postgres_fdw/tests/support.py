"""Local, disposable PostgreSQL and synchronous libpq for the FDW test drivers."""

from contextlib import contextmanager
import ctypes as C
import ctypes.util
import os
from pathlib import Path
import secrets
import shlex
import shutil
import socket
import subprocess
import tempfile
import time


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
        for name, (result, args) in sig.items():
            fn = getattr(self.lib, name)
            fn.restype, fn.argtypes = result, args


class Conn:
    def __init__(self, pq, port, password):
        self.pq = pq.lib
        attrs = {
            "host": b"127.0.0.1", "port": str(port).encode(), "user": b"treedb_harness",
            "password": password.encode(),
            "dbname": b"postgres", "connect_timeout": b"2",
            "application_name": b"treedb-fdw-harness",
        }
        chars = C.c_char_p * (len(attrs) + 1)
        self.raw = self.pq.PQconnectdbParams(chars(*(k.encode() for k in attrs)),
                                             chars(*attrs.values()), 0)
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
        res = self.pq.PQexecParams(self.raw, sql.encode(), len(params), None,
                                   args, None, None, 0)
        if not res:
            raise PGError(self.pq.PQerrorMessage(self.raw).decode(errors="replace").strip())
        try:
            status = self.pq.PQresultStatus(res)
            if status not in (1, 2):  # PGRES_COMMAND_OK, PGRES_TUPLES_OK
                raise PGError(self.pq.PQresultErrorMessage(res).decode(errors="replace").strip())
            cmd = self.pq.PQcmdStatus(res).decode()
            count = int(self.pq.PQcmdTuples(res) or 0)
            fields = range(self.pq.PQnfields(res))
            rows = [
                tuple(None if self.pq.PQgetisnull(res, row, col)
                      else self.pq.PQgetvalue(res, row, col) for col in fields)
                for row in range(self.pq.PQntuples(res))
            ]
            return cmd, count, rows
        finally:
            self.pq.PQclear(res)

    def send_commit(self):
        if self.pq.PQsendQuery(self.raw, b"COMMIT") != 1:
            raise PGError(self.pq.PQerrorMessage(self.raw).decode(errors="replace").strip())

    def commit_received(self):
        committed = False
        while res := self.pq.PQgetResult(self.raw):
            try:
                if self.pq.PQresultStatus(res) == 1 and self.pq.PQcmdStatus(res) == b"COMMIT":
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
    """Never attaches to an existing PostgreSQL server or database directory."""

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
        result = subprocess.run([str(self.bindir / utility), *map(str, args)],
                                text=True, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, env=self.env, timeout=90)
        if result.returncode:
            raise RuntimeError(f"{utility}: {result.stdout.strip()}")

    def __enter__(self):
        try:
            self.tmp = tempfile.TemporaryDirectory(prefix="treedb-pg-", dir=self.args.work_dir)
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
                self.pg("initdb", "-D", self.data, "-U", "treedb_harness",
                        "--auth=scram-sha-256", f"--pwfile={pwfile}",
                        "--no-locale", "--encoding=UTF8", *extra)
            finally:
                pwfile.unlink()
            cfg = [
                "-p", str(self.port), "-c", "listen_addresses=127.0.0.1",
                "-c", "unix_socket_directories=",
                "-c", "fsync=on", "-c", "synchronous_commit=on",
                "-c", "full_page_writes=on", "-c", "restart_after_crash=on",
                "-c", "statement_timeout=60000", "-c", "bytea_output=hex",
                "-c", "timezone=UTC",
            ]
            self.pg("pg_ctl", "-D", self.data, "-l", self.log, "-w", "-t", "30",
                    "-o", shlex.join(cfg), "start")
            with self.connection() as db:
                if db.scalar("SHOW data_directory") != os.fsencode(self.data):
                    raise RuntimeError("server data directory must be the new disposable cluster")
                durable = tuple(db.scalar("SHOW " + g) for g in
                                ("fsync", "synchronous_commit", "full_page_writes"))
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
                self.pg("pg_ctl", "-D", self.data, "-w", "-t", "30", "-m", "immediate", "stop")
        except BaseException as error:
            # Do not unlink a live cluster's files. Keep temp metadata for diagnosis.
            stop_error = error
            self.tmp._finalizer.detach()
        finally:
            if self.tmp and self.log.is_file():
                shutil.copyfile(self.log, self.args.output / f"{self.label}.postgres.log")
            if not stop_error:
                if self.tmp:
                    self.tmp.cleanup()
        if stop_error:
            raise RuntimeError(f"private cluster cleanup failed; preserved {self.data}") from stop_error

    @contextmanager
    def connection(self):
        pid = None
        try:
            with Conn(self.pq, self.port, self.password) as db:
                if getattr(self.args, "ownership", "transaction") == "session":
                    pid = int(db.scalar("SELECT pg_backend_pid()"))
                yield db
        finally:
            if pid is not None:
                # PQfinish writes Terminate, but the server may not have exited
                # yet. Wait outside the timed cell before another lease attempt.
                until = time.monotonic() + 5
                proc = Path(f"/proc/{pid}")
                while proc.exists() and time.monotonic() < until:
                    time.sleep(.003)
                if proc.exists():
                    raise RuntimeError(f"test backend {pid} did not exit after disconnect")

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
            if hit >= 0 and b"database system is ready to accept connections" in part[hit:]:
                try:
                    with self.connection() as db:
                        if db.scalar("SELECT pg_is_in_recovery()") == b"f":
                            return
                except PGError as error:
                    last_error = error
            time.sleep(0.04)
        raise RuntimeError(f"no completed crash recovery logged for private backend {pid}: {last_error}")


def common_args(parser):
    parser.add_argument("--pg-bindir", type=Path,
                        help="PostgreSQL 17 binaries; defaults to pg_config --bindir")
    parser.add_argument("--pg-sharedir", type=Path, help="optional initdb -L")
    parser.add_argument("--work-dir", type=Path, default=Path("/tmp"),
                        help="scratch filesystem for generated disposable PGDATA")
    parser.add_argument("--ownership", choices=("transaction", "session"), default="transaction",
                        help="TreeDB store lease; session mode requires dedicated single client")
    parser.add_argument("--output", type=Path, required=True,
                        help="new directory for results, oracle data and server logs")


def fix_paths(args):
    # libpq must not inherit hostaddr, service, options or other PG overrides.
    for key in tuple(os.environ):
        if key.startswith("PG"):
            del os.environ[key]
    args.work_dir = args.work_dir.resolve(strict=True)
    if not args.work_dir.is_dir():
        raise ValueError("--work-dir must be a directory")
    args.output = args.output.resolve()
    args.output.mkdir()


def create_tables(db, native=True, foreign=True, ownership="transaction"):
    schema = "id bigint NOT NULL, bucket bigint NOT NULL, payload bytea NOT NULL"
    if native:
        db.query(f"CREATE TABLE heap_t ({schema}, PRIMARY KEY (id))")
        db.query("CREATE INDEX heap_t_bucket_id ON heap_t (bucket, id)")
    if foreign:
        db.query("CREATE EXTENSION treedb_fdw")
        db.query("CREATE SERVER s FOREIGN DATA WRAPPER treedb_fdw")
        opts = "store 'bench'"
        if ownership == "session":
            opts += ", ownership 'session'"
        db.query(f"CREATE FOREIGN TABLE foreign_t ({schema}) SERVER s OPTIONS ({opts})")
