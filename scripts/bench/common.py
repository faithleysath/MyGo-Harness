"""Shared lifecycle, deterministic ledger fixtures, timing and correctness checks."""

import contextlib
import hashlib
import http.client
import json
import math
import os
from pathlib import Path
import shutil
import signal
import socket
import sqlite3
import statistics
import struct
import sys
import subprocess
import time

ROOT = Path(__file__).resolve().parent
MIB = 1024**2
clock = time.perf_counter_ns
LIVE = set()
STARTED = []
BASE_TIME = 1700000000000
RATES = dict(input="1.25", cache_read="0.25", cache_write="2", cache_write_1h="3", output="4")
TIER = dict(up_to_input_tokens=None, rates=RATES)
BOOK = dict(timezone="UTC", versions=[dict(effective_from=0, default_tiers=[TIER])])
SNAP = dict(
    timezone="UTC", effective_from=0, period_index=None, period=None, tiers=[TIER], matched_tier_index=0
)
OPEN_USAGE = dict(
    input_tokens=100, input_tokens_details=dict(cached_tokens=20, cache_write_tokens=0), output_tokens=8
)
ANTH_USAGE = dict(
    input_tokens=80,
    cache_read_input_tokens=20,
    cache_creation_input_tokens=3,
    cache_creation=dict(ephemeral_5m_input_tokens=0, ephemeral_1h_input_tokens=3),
    output_tokens=8,
)
OPEN_COST = 80 * 1250 + 20 * 250 + 8 * 4000
ANTH_COST = OPEN_COST + 3 * 3000


def check(ok, message):
    if not ok:
        raise AssertionError(message)


def eq(actual, expected, label):
    if actual != expected:

        def brief(x):
            return repr(x)[:550]

        raise AssertionError(f"{label}: got {brief(actual)}, expected {brief(expected)}")


def dump(x):
    return json.dumps(x, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def ms(start, end=None):
    return ((clock() if end is None else end) - start) / 1e6


def tid(prefix, n):
    # A fixed UUIDv7 millisecond, variant and version; the suffix orders fixture records.
    alphabet = "0123456789abcdefghjkmnpqrstvwxyz"
    value = (BASE_TIME << 80) | (7 << 76) | (2 << 62) | n
    return prefix + "_" + "".join(alphabet[(value >> i) & 31] for i in range(125, -1, -5))


MODEL = tid("mdl", 1)
ANTH_MODEL = tid("mdl", 2)


def blocks(s):
    return [dict(type="text", text=s)]


def msg(s):
    return dict(type="message", role="user", content=blocks(s))


def sized(tag, size):
    check(len(tag.encode("ascii")) <= size, "fixture tag size")
    return tag + ("0123456789abcdef" * ((size - len(tag) + 15) // 16))[: size - len(tag)]


def metric(samples, work=1, unit="requests", **details):
    check(samples and all(v > 0 for v in samples), "positive timing samples required")
    values = sorted(samples)
    return dict(
        samples_ms=[round(x, 6) for x in samples],
        n=len(values),
        median_ms=round(statistics.median(values), 6),
        p95_ms=round(values[math.ceil(0.95 * len(values)) - 1], 6),
        throughput_per_s=round(1000 * len(values) * work / sum(values), 3),
        throughput_unit=unit + "/s",
        units_per_sample=work,
        **details,
    )


def repeat(n, op, validate, work=1, unit="requests", **details):
    samples = []
    for i in range(n + 1):
        t = clock()
        value = op(i)
        elapsed = ms(t)
        validate(value, i)
        if i:
            samples.append(elapsed)
    return metric(samples, work, unit, **details)


class Daemon:
    def __init__(self, env, name):
        self.env = env
        self.home = env.root / name
        self.home.mkdir(mode=0o700, exist_ok=True)
        self.db = self.home / "mygo.sqlite3"
        self.sock = self.home / "api.sock"
        self.proc = None
        self.http = None
        self.token = None
        self.port = None
        self.node = None

    def start(self, profile=False):
        check(self.proc is None, "daemon already started")
        args = [
            str(self.env.binary),
            "daemon",
            "--foreground",
            "--listen",
            "127.0.0.1:0",
            "--unix-socket",
            str(self.sock),
            "--cluster-local",
            "--cluster-bind",
            "127.0.0.1:0",
        ]
        child_env = os.environ.copy()
        for k in list(child_env):
            if k.lower() in ("http_proxy", "https_proxy", "all_proxy") or k.startswith(
                ("MYGO_", "IROH_", "RUST_LOG")
            ):
                del child_env[k]
        child_env.update(HOME=str(self.home), TMPDIR=str(self.home), NO_PROXY="*", no_proxy="*")
        if profile:
            loader = "DYLD_INSERT_LIBRARIES" if sys.platform == "darwin" else "LD_PRELOAD"
            child_env.update(
                {loader: str(self.env.observer), "MYGO_BENCH_SQL_PROFILE": str(self.home / "phase.events")}
            )
        with (self.home / "daemon.log").open("ab") as log:
            t = clock()
            self.proc = subprocess.Popen(
                args,
                cwd=self.home,
                env=child_env,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=log,
                start_new_session=True,
            )
        LIVE.add(self)
        STARTED.append(self.proc.pid)
        deadline = time.monotonic() + 12
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(
                    "daemon exited during startup: "
                    + (self.home / "daemon.log").read_text(errors="replace")[-1400:]
                )
            try:
                with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
                    sock.settimeout(2)
                    sock.connect(str(self.sock))
                    sock.sendall(b"GET /_runtime HTTP/1.0\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                    with http.client.HTTPResponse(sock) as response:
                        response.begin()
                        eq(response.status, 200, "Unix discovery")
                        info = json.load(response)
                break
            except (FileNotFoundError, ConnectionRefusedError):
                time.sleep(0.001)
        else:
            raise TimeoutError("daemon readiness timeout")
        eq(info["pid"], self.proc.pid, "private socket PID")
        host, port = info["listen"].rsplit(":", 1)
        eq(host, "127.0.0.1", "loopback HTTP")
        self.port, self.token = int(port), info["token"]
        self.http = self.connection()
        runtime = self.get("/runtime")
        elapsed = ms(t)
        eq(runtime["storage"]["journal_mode"], "wal", "daemon WAL")
        self.node = runtime["node_id"]
        return elapsed

    def connection(self, timeout=45):
        return http.client.HTTPConnection("127.0.0.1", self.port, timeout=timeout)

    def raw(self, method, path, body=None, status=200, headers=None):
        headers = dict(headers or {}, Authorization="Bearer " + self.token)
        if body is not None and not isinstance(body, bytes):
            headers["Content-Type"] = "application/json"
            body = dump(body).encode()
        self.http.request(method, path, body=body, headers=headers)
        with self.http.getresponse() as response:
            data = response.read()
            if response.status != status:
                raise AssertionError(
                    f"{method} {path}: HTTP {response.status}, expected {status}: {data[:500]!r}"
                )
            return data

    def api(self, method, path, body=None, status=200, headers=None):
        data = self.raw(method, path, body, status, headers)
        return json.loads(data) if data else None

    def get(self, path):
        return self.api("GET", path)

    def stop(self):
        if self.http:
            self.http.close()
            self.http = None
        if self.proc is not None:
            p = self.proc
            if p.poll() is None:
                p.send_signal(signal.SIGTERM)
                try:
                    p.wait(timeout=6)
                except subprocess.TimeoutExpired:
                    os.killpg(p.pid, signal.SIGKILL)
            p.wait(timeout=3)
            self.proc = self.token = None
            LIVE.discard(self)

    @contextlib.contextmanager
    def sql(self):
        check(self.proc is None, "offline SQLite connection requires stopped exclusive daemon")
        with contextlib.closing(sqlite3.connect(str(self.db))) as db:
            db.executescript("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA fullfsync=ON;")
            eq(
                [
                    db.execute("pragma " + k).fetchone()[0]
                    for k in ("journal_mode", "synchronous", "fullfsync")
                ],
                ["wal", 2, 1],
                "fixture durability",
            )
            with db:
                yield db
            busy, _, _ = db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
            eq(busy, 0, "fixture checkpoint")

    def clone(self, target):
        wal = Path(str(self.db) + "-wal")
        check(
            self.proc is None and (not wal.exists() or wal.stat().st_size == 0), "clone needs checkpointed DB"
        )
        other = Daemon(self.env, target)
        shutil.copyfile(self.db, other.db)
        other.node = self.node
        return other


class Env:
    def __init__(self, binary, root, mock):
        self.binary, self.root, self.mock = binary, root, mock
        self.observer = root / ("sql-observer.dylib" if sys.platform == "darwin" else "sql-observer.so")
        compiler = shutil.which("rustc")
        check(compiler is not None, "rustc is needed for the isolated SQLite phase observer")
        subprocess.run(
            [
                compiler,
                "--edition=2024",
                "--crate-type=cdylib",
                "-C",
                "opt-level=2",
                "-C",
                "panic=abort",
                str(ROOT / "sql_profile.rs"),
                "-o",
                str(self.observer),
            ],
            check=True,
            cwd=root,
            env=dict(os.environ, TMPDIR=str(root)),
        )
        self.empty = Daemon(self, "empty")
        self.empty.start(profile=True)
        self.empty.stop()
        settings = {key: value for _, key, value in read_profile(self.empty)}
        live_wsf = [settings.get(k) for k in "WSF"]
        check(
            live_wsf in ([1, 2, 1], [1, 1, 0]),
            f"live SQLite connection WAL/(FULL|NORMAL) expected [1,2,1] or [1,1,0], got {live_wsf}",
        )
        version = settings["L"]
        self.sqlite_live = dict(
            version=f"{version // 1000000}.{version // 1000 % 1000}.{version % 1000}",
            journal_mode="wal",
            synchronous=settings.get("S"),
            fullfsync=settings.get("F"),
        )
        with self.empty.sql() as c:
            for n, protocol in enumerate(("openai-responses", "anthropic-messages"), 1):
                provider, model = tid("prv", n), tid("mdl", n)
                stamp = f"{BASE_TIME:016x}:{n:08x}:{self.empty.node}"
                c.execute(
                    "INSERT INTO llm_providers(id,name,name_ts,base_url,endpoint_ts,protocol,protocol_ts,sync_rev) VALUES(?,?,?,?,?,?,?,?)",
                    (provider, protocol, stamp, mock.url, stamp, protocol, stamp, n),
                )
                c.execute(
                    "INSERT INTO llm_models(id,provider_id,model_key,identity_ts,input_modalities,input_modalities_ts,reasoning_efforts,cache_ttls,cache_ttls_ts,pricing,pricing_ts,sync_rev) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        model,
                        provider,
                        "bench-" + protocol,
                        stamp,
                        '["text","image"]',
                        stamp,
                        "[]",
                        '["1h"]' if n == 2 else "[]",
                        stamp,
                        dump(BOOK),
                        stamp,
                        n + 2,
                    ),
                )
            c.execute("UPDATE local_node SET catalog_rev=4")
        self.calls_fixture = None

    def new(self, name):
        return self.empty.clone(name)


class Tree:
    """Bulk-load production facts and corresponding materialized projections while offline."""

    def __init__(self, c, number, origin, model=MODEL, status="idle"):
        self.c, self.num, self.origin = c, number, origin
        self.sid, self.seq, self.count = tid("ses", number), 0, 0
        self.head, self.depth = None, 0
        self.stamp = f"{BASE_TIME:016x}:{number:08x}:{origin}"
        rev = c.execute("UPDATE local_node SET catalog_rev=catalog_rev+1 RETURNING catalog_rev").fetchone()[0]
        c.execute(
            "INSERT INTO sessions(id,title,title_ts,created_at,updated_at,status,status_ts,model_id,selection_ts,active_head_ts,cache_ttl,sync_rev) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                self.sid,
                "session-" + str(number),
                self.stamp,
                BASE_TIME,
                BASE_TIME,
                status,
                self.stamp,
                model,
                self.stamp,
                self.stamp,
                "1h" if model == ANTH_MODEL else None,
                rev,
            ),
        )

    def item(self, kind, payload, target=None, call=None, key=None, task=None):
        self.count += 1
        iid = tid("itm", self.num * 100000 + self.count)
        self.seq += 1
        self.c.execute(
            "INSERT INTO items(id,session_id,kind,payload,target_id,llm_call_id,idempotency_key,codemode_call_item_id,origin_node_id,origin_seq) VALUES(?,?,?,?,?,?,?,?,?,?)",
            (iid, self.sid, kind, dump(payload), target, call, key, task, self.origin, self.seq),
        )
        return iid

    def node(self, iid, parent=None, depth=None, active=True):
        depth = self.depth + 1 if depth is None else depth
        if active:
            parent = self.head
        nid = "ctx" + iid[3:]
        self.seq += 1
        self.c.execute(
            "INSERT INTO context_nodes VALUES(?,?,?,?,?,?,?)",
            (nid, self.sid, parent, depth, iid, self.origin, self.seq),
        )
        if active:
            self.c.execute("INSERT INTO active_context VALUES(?,?,?,?)", (self.sid, depth, nid, iid))
            self.head, self.depth = nid, depth
        return nid

    def leaf(self, nid):
        self.c.execute(
            "INSERT INTO session_leaves SELECT session_id,id,depth,item_id,origin_node_id FROM context_nodes WHERE id=?",
            (nid,),
        )

    def prune(self, nid):
        self.seq += 1
        self.c.execute(
            "INSERT INTO pruned_context_nodes VALUES(?,?,?,?)", (nid, self.sid, self.origin, self.seq)
        )

    def finish(self):
        if self.head:
            self.leaf(self.head)
            self.c.execute("UPDATE sessions SET active_head=? WHERE id=?", (self.head, self.sid))
        if self.seq:
            self.c.execute(
                "INSERT INTO sync_vectors VALUES(?,?,?)", ("session:" + self.sid, self.origin, self.seq)
            )


def enqueue(d, sid, text, key=None, status=201):
    return d.api(
        "POST",
        f"/sessions/{sid}/messages",
        dict(content=blocks(text)),
        status,
        {"Idempotency-Key": key} if key else None,
    )["id"]


def new_session(d):
    return d.api("POST", "/sessions", dict(model_id=MODEL), 201)["id"]


def sse(d, sid):
    conn = d.connection()
    try:
        conn.request(
            "GET",
            f"/sessions/{sid}/events",
            headers={"Authorization": "Bearer " + d.token, "Accept": "text/event-stream"},
        )
        with conn.getresponse() as resp:
            eq(resp.status, 200, "SSE status")
            check(resp.getheader("content-type", "").startswith("text/event-stream"), "SSE MIME")
            kind, lines = None, []
            while True:
                line = resp.readline()
                if not line:
                    raise EOFError("SSE closed before completion")
                line = line.rstrip(b"\r\n")
                if not line:
                    if lines:
                        yield kind, b"\n".join(lines)
                    kind, lines = None, []
                elif line.startswith(b"event:"):
                    kind = line[6:].strip().decode()
                elif line.startswith(b"data:"):
                    lines.append(line[5:].removeprefix(b" "))
    finally:
        conn.close()


def read_profile(daemon):
    data = (daemon.home / "phase.events").read_bytes()
    return [(ns, chr(tag), value) for ns, tag, value in struct.iter_unpack("=QQQ", data)]


def clean_all():
    for daemon in list(LIVE):
        daemon.stop()
