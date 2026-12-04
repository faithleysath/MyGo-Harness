"""Storage, read API, real TCP fan-out, and resident footprint workloads."""

from concurrent.futures import ThreadPoolExecutor
import contextlib
import json
from pathlib import Path
import shutil
import statistics
import threading
import time

from common import (
    BASE_TIME,
    MIB,
    MODEL,
    SNAP,
    Tree,
    blocks,
    check,
    clock,
    dump,
    enqueue,
    eq,
    metric,
    ms,
    msg,
    new_session,
    repeat,
    sha,
    sized,
    sse,
    tid,
)
from mock_llm import turn, ANSWER


def calls_fixture(env):
    if env.calls_fixture:
        return env.calls_fixture
    d = env.new("calls-seed")
    with d.sql() as c:
        sids = [Tree(c, i + 1, d.node).sid for i in range(200)]

        # Repeated distributions span sessions and the high end of the time range.
        def rows():
            for i in range(50000):
                cached = 10 + i % 13
                cost = (100 - cached) * 1250 + cached * 250 + 8 * 4000
                usage = dict(
                    input_tokens=100,
                    input_tokens_details=dict(cached_tokens=cached, cache_write_tokens=0),
                    output_tokens=8,
                )
                yield (
                    tid("cal", i + 1),
                    sids[i % 200],
                    MODEL,
                    BASE_TIME + i,
                    BASE_TIME + i + 25,
                    "succeeded",
                    dump(usage),
                    100 - cached,
                    cached,
                    0,
                    8,
                    dump(SNAP),
                    cost,
                    d.node,
                    i + 1,
                )

        c.executemany(
            "INSERT INTO llm_calls(id,session_id,model_id,started_at,finished_at,status,raw_usage,input_uncached_tokens,cache_read_tokens,cache_write_tokens,output_tokens,pricing_snapshot,cost_nano_usd,origin_node_id,origin_seq) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            rows(),
        )
        c.execute("INSERT INTO sync_vectors VALUES(?,?,?)", ("calls", d.node, 50000))
    env.calls_fixture = d
    return d


def startup_recovery(env):
    template = calls_fixture(env).clone("recovery-seed")
    cid = tid("cal", 50000)
    with template.sql() as c:
        c.execute(
            "UPDATE llm_calls SET status='in_flight',finished_at=NULL,raw_usage=NULL,input_uncached_tokens=NULL,cache_read_tokens=NULL,cache_write_tokens=NULL,output_tokens=NULL,cost_nano_usd=NULL WHERE id=?",
            (cid,),
        )

    def run(i):
        d = template.clone("recovery-" + str(i))
        try:
            duration = d.start()
            call = d.get("/calls/" + cid)
            eq(
                (call["status"], call["error_summary"], call["origin_node_id"]),
                ("interrupted", "daemon restarted", d.node),
                "recovery status",
            )
            eq(
                d.get("/runtime")["storage"]["rows"],
                dict(sessions=200, items=0, llm_calls=50000, attachments=0),
                "recovery fixture counts",
            )
            d.stop()
            with d.sql() as c:
                eq(
                    dict(c.execute("SELECT status,count(*) FROM llm_calls GROUP BY status")),
                    {"interrupted": 1, "succeeded": 49999},
                    "exact persisted recovery",
                )
                eq(
                    c.execute("SELECT origin_seq FROM llm_calls WHERE id=?", (cid,)).fetchone(),
                    (50001,),
                    "recovered call vector",
                )
            return duration
        finally:
            d.stop()
            shutil.rmtree(d.home)

    return {
        "process_to_http_ready": metric(
            [t for i in range(16) for t in [run(i)] if i],
            1,
            "starts",
            warmup=1,
            definition="fresh foreground process to complete authenticated GET /runtime, OS file cache uncontrolled",
        )
    }


def calls_api_and_summary(env):
    d = calls_fixture(env).clone("calls-api")
    d.start()
    sid = tid("ses", 197)
    indexes = list(range(196, 50000, 200))

    def validate(rows, expected):
        eq([r["id"] for r in rows], [tid("cal", i + 1) for i in expected], "ordered call IDs")
        for row, i in zip(rows, expected):
            cached = 10 + i % 13
            eq(
                (
                    row["session_id"],
                    row["started_at"],
                    row["status"],
                    row["cache_saved_nano_usd"],
                    row["cost_nano_usd"],
                    row["pricing_snapshot"],
                    row["raw_usage"]["input_tokens_details"]["cached_tokens"],
                ),
                (
                    tid("ses", i % 200 + 1),
                    BASE_TIME + i,
                    "succeeded",
                    cached * 1000,
                    (100 - cached) * 1250 + cached * 250 + 32000,
                    SNAP,
                    cached,
                ),
                "call content",
            )

    def read_case(path, fn):
        return repeat(27, lambda _: d.raw("GET", path), lambda raw, _: fn(json.loads(raw)))

    out = {
        "session_page": read_case(f"/calls?session_id={sid}&limit=50", lambda x: validate(x, indexes[:50]))
    }
    cached = sum(10 + i % 13 for i in indexes)
    cost = (25000 - cached) * 1250 + cached * 250 + 250 * 32000

    def summary(x):
        eq(
            [
                x[k]
                for k in (
                    "call_count",
                    "succeeded_count",
                    "failed_count",
                    "unpriced_succeeded_count",
                    "input_uncached_tokens",
                    "cache_read_tokens",
                    "output_tokens",
                    "cost_nano_usd",
                    "cache_saved_nano_usd",
                )
            ],
            [250, 250, 0, 0, 25000 - cached, cached, 2000, cost, cached * 1000],
            "independent exact charge and savings",
        )

    out["summary"] = read_case(f"/calls/summary?session_id={sid}", summary)
    out["summary"].update(
        cost_nano_usd=cost, cache_savings_nano_usd=cached * 1000, api_savings_field="cache_saved_nano_usd"
    )
    lo, hi = 49933, 49971
    out["narrow_time_window"] = read_case(
        f"/calls?since={BASE_TIME + lo}&until={BASE_TIME + hi}&limit=50",
        lambda x: validate(x, range(lo, hi + 1)),
    )
    out["narrow_time_window"].update(inclusive_rows=hi - lo + 1, query_keys=["since", "until"])
    d.stop()
    return out


def messages_with_withdrawals(env):
    d = env.new("withdrawals")
    with d.sql() as c:
        tree = Tree(c, 501, d.node)
        for i in range(2000):
            item = tree.item("user_message", msg("old" + str(i)))
            tree.item("withdrawal", {}, target=item)
        expected = []
        alias_ids = []
        for i in range(100):
            payload = msg("active-" + str(i))
            # Four aliases share keys with earlier canonical queued or included rows.
            key = "k" + str(i if i < 96 else i - 4)
            iid = tree.item("user_message", payload, key=key)
            if i % 3 == 0 and i < 96:
                tree.node(iid)
            elif i < 96:
                c.execute("INSERT INTO pending_inputs VALUES(?,?,'user_message')", (tree.sid, iid))
                expected.append(dict(id=iid, content=payload["content"], status="queued"))
            else:
                alias_ids.append(iid)
        tree.finish()
        eq(
            c.execute("SELECT count(*) FROM items WHERE kind='withdrawal'").fetchone(),
            (2000,),
            "withdrawal fixture",
        )
    sid = tree.sid
    d.start()
    path = f"/sessions/{sid}/messages"

    def validate(raw, _):
        eq(json.loads(raw), expected[:50], "ordered deduplicated queue and content")

    out = {"queued_page": repeat(15, lambda _: d.raw("GET", path + "?status=queued&limit=50"), validate)}
    eq(d.get(path + "?status=queued&limit=200"), expected, "all canonical queued messages")
    for j, alias in enumerate(alias_ids):
        r = d.get(path + "?id=" + alias)
        eq(
            (r[0]["id"], r[0]["status"]),
            (alias, "included" if (92 + j) % 3 == 0 else "queued"),
            "alias status",
        )
    creates = []
    replays = []
    ids = []
    for i in range(32):
        text = "replay payload " + str(i)
        key = "bench-write-" + str(i)
        t = clock()
        mid = enqueue(d, sid, text, key)
        a = ms(t)
        t = clock()
        replay = enqueue(d, sid, text, key, 200)
        b = ms(t)
        eq(mid, replay, "idempotent response ID")
        eq(
            d.get(path + "?id=" + mid),
            [dict(id=mid, status="queued", content=blocks(text))],
            "replayed payload",
        )
        ids.append(mid)
        if i:
            creates.append(a)
            replays.append(b)
    eq(len(set(ids)), len(ids), "fresh keys create unique IDs")
    d.stop()
    with d.sql() as c:
        eq(
            c.execute(
                "SELECT count(*),count(DISTINCT idempotency_key) FROM items WHERE idempotency_key LIKE 'bench-write-%'"
            ).fetchone(),
            (32, 32),
            "one durable row per replay pair",
        )
    out.update(post_new_201=metric(creates), post_replay_200=metric(replays))
    return out


def pruned_append_and_branch_switch(env):
    d = env.new("pruned")
    with d.sql() as c:
        tr = Tree(c, 600, d.node)
        for i in range(4096):
            tr.node(tr.item("user_message", msg(f"main {i}")))
            if i == 4087:
                prefix = tr.head
        main = tr.head
        sibling = prefix
        for i in range(8):
            sibling = tr.node(tr.item("user_message", msg(f"sibling {i}")), sibling, 4089 + i, False)
        tr.leaf(sibling)
        deleted = tr.node(tr.item("user_message", msg("pruned")), prefix, 4089, False)
        tr.prune(deleted)
        tr.finish()
    d.start()
    sid = tr.sid

    def switch(i):
        return d.api("PATCH", f"/sessions/{sid}", dict(active_head=sibling if i % 2 == 0 else main))

    def validate(a, i):
        head = sibling if i % 2 == 0 else main
        eq(a["active_head"], head, "switched head")
        eq({b["head_id"] for b in a["branches"]}, {main, sibling}, "only live leaves")
        tail = d.get(f"/sessions/{sid}/context?tail=true&limit=9")
        eq(
            [r["position"] for r in tail],
            list(range(4088, 4097)),
            "common prefix and switched suffix positions",
        )
        eq(
            (tail[0]["item_id"], tail[-1]["item_id"]),
            ("itm" + prefix[3:], "itm" + head[3:]),
            "switched context tip and LCA",
        )
        eq(
            d.get(f"/sessions/{sid}/diagnostics")["context_breakdown"]["total_items"],
            4096,
            "materialized active length",
        )

    out = {"switch_siblings": repeat(20, switch, validate)}
    untouched = main  # sample index 20 ends on sibling
    times = []
    for i in range(12):
        r = turn(d, sid, [ANSWER], prompt="append-" + str(i))
        if i:
            times.append(r["with_enqueue"])
        state = d.get(f"/sessions/{sid}")
        leaves = {b["head_id"]: b for b in state["branches"]}
        eq(set(leaves), {state["active_head"], untouched}, "appended leaf and untouched sibling")
        eq(leaves[state["active_head"]]["depth"], 4096 + 2 * (i + 1), "two appended nodes")
        tail = d.get(f"/sessions/{sid}/context?tail=true&limit=2")
        eq(
            (tail[0]["item_id"], tail[-1]["item_id"]),
            (r["mid"], leaves[state["active_head"]]["last_item_id"]),
            "new message and answer leaf",
        )
    out["enqueue_through_answer"] = metric(times, 1, "turns")
    d.stop()
    with d.sql() as c:
        eq(
            c.execute(
                "SELECT count(*),max(position) FROM active_context WHERE session_id=?", (sid,)
            ).fetchone(),
            (4120, 4120),
            "persisted active chain",
        )
        eq(
            set(
                c.execute("SELECT head_id,depth,last_item_id FROM session_leaves WHERE session_id=?", (sid,))
            ),
            {(b["head_id"], b["depth"], b["last_item_id"]) for b in leaves.values()},
            "persisted leaves",
        )
        eq(
            c.execute("SELECT context_node_id FROM pruned_context_nodes").fetchall(),
            [(deleted,)],
            "pruned side branch retained",
        )
    return out


def sessions_runtime_diagnostics_history(env):
    d = env.new("read-api")
    expected = {}
    digests = []
    history_ids = []
    with d.sql() as c:
        for i in range(200):
            tr = Tree(c, 1000 + i, d.node)
            heads = []
            if i == 1:
                hist_sid = tr.sid
                for j in range(200):
                    text = sized("history-%03d/" % j, 32768)
                    item = tr.item("user_message", msg(text))
                    tr.node(item)
                    history_ids.append(item)
                    digests.append(sha(text.encode()))
                root = tid("ctx", tr.num * 100000 + 1)
            else:
                root = tr.node(tr.item("user_message", msg("root")))
                tr.node(tr.item("user_message", msg("active")))
            n = 100 if i == 0 else 1
            base = root
            depth = 2
            if i == 0:
                diag_sid = tr.sid
                lca = root
                for k in range(1024):
                    base = tr.node(tr.item("user_message", msg("shared" + str(k))), base, depth, False)
                    depth += 1
            for j in range(n):
                side = tr.node(tr.item("user_message", msg("branch" + str(j))), base, depth, False)
                tr.leaf(side)
                heads.append(side)
            tr.finish()
            expected[tr.sid] = (tr.head, set(heads + [tr.head]))
        count = c.execute("SELECT count(*) FROM items").fetchone()[0]
    d.start()

    def sessions(raw, _):
        rows = json.loads(raw)
        eq([r["id"] for r in rows], sorted(expected), "all sessions in order")
        for r in rows:
            eq(
                (r["active_head"], {b["head_id"] for b in r["branches"]}),
                expected[r["id"]],
                "all branch heads",
            )

    out = {"sessions_200": repeat(25, lambda _: d.raw("GET", "/sessions?limit=200"), sessions)}

    def runtime(raw, _):
        x = json.loads(raw)
        eq(
            (x["node_id"], x["storage"]["rows"], x["storage"]["journal_mode"]),
            (d.node, dict(sessions=200, items=count, llm_calls=0, attachments=0), "wal"),
            "read-only storage counters",
        )

    def database_fingerprint():
        files = [d.db, Path(str(d.db) + "-wal")]
        return [sha(p.read_bytes()) if p.exists() else None for p in files]

    before = database_fingerprint()
    out["runtime_readonly"] = repeat(20, lambda _: d.raw("GET", "/runtime"), runtime)
    eq(database_fingerprint(), before, "runtime reads leave DB and WAL bytes unchanged")

    def diag(raw, _):
        x = json.loads(raw)
        branches = x["dag"]["branches"]
        active = [b for b in branches if b["is_active"]]
        eq(
            (len(branches), len(active), active[0]["head_id"], x["context_breakdown"]["total_items"]),
            (101, 1, expected[diag_sid][0], 2),
            "diagnostic branch counts",
        )
        eq({b["head_id"] for b in branches}, expected[diag_sid][1], "diagnostic branch IDs")
        for b in branches:
            if not b["is_active"]:
                eq(
                    (b["lca_node_id"], b["lca_depth"], b["ahead"], b["behind"]),
                    (lca, 1, 1025, 1),
                    "inactive shared path LCA",
                )

    out["diagnostics_100_leaves"] = repeat(
        21, lambda _: d.raw("GET", f"/sessions/{diag_sid}/diagnostics"), diag
    )
    for endpoint, key in [("history", "id"), ("context", "item_id")]:

        def verify(raw, _):
            rows = json.loads(raw)
            eq([r[key] for r in rows], history_ids, f"{endpoint} ordered 200 rows")
            eq(
                [sha(r["payload"]["content"][0]["text"].encode()) for r in rows],
                digests,
                f"{endpoint} all 200 hashes",
            )
            if key == "item_id":
                eq([r["position"] for r in rows], list(range(1, 201)), "context positions")

        out[endpoint + "_200x32KiB"] = repeat(
            21,
            lambda _: d.raw("GET", f"/sessions/{hist_sid}/{endpoint}?limit=200"),
            verify,
            200 * 32768 / MIB,
            "MiB",
        )
    d.stop()
    return out


def sse_fanout_64(env):
    d = env.new("fanout")
    d.start()
    sid = new_session(d)
    readers = 64
    batches = 22
    per_batch = 6
    ready = threading.Barrier(readers + 1, timeout=15)
    drained = [threading.Barrier(readers + 1, timeout=20) for _ in range(batches)]
    messages = [[sized(f"event/{b}/{j}/", 16384) for j in range(per_batch)] for b in range(batches)]

    def listen():
        received = []
        timings = []
        try:
            with contextlib.closing(sse(d, sid)) as stream:
                eq(next(stream)[0], "ready", "fan-out ready")
                ready.wait()
                for i in range(batches):
                    frames = [next(stream) for _ in range(per_batch)]
                    timings.append(clock())
                    batch = []
                    for j, (kind, data) in enumerate(frames):
                        eq(kind, "item.saved", "no gaps, recovery frames, or unexpected events")
                        row = json.loads(data)
                        eq(
                            (row["kind"], row["payload"]["content"]),
                            ("user_message", blocks(messages[i][j])),
                            "subscriber payload bytes and order",
                        )
                        batch.append((row["id"], sha(data)))
                    received.append(batch)
                    drained[i].wait()
                kind, data = next(stream)
                eq(
                    (kind, json.loads(data)["payload"]["content"]),
                    ("item.saved", blocks("fanout-fence")),
                    "no extra or missing final frames",
                )
            return timings, received
        except BaseException:
            ready.abort()
            for b in drained:
                b.abort()
            raise

    starts = []
    ids = []
    with ThreadPoolExecutor(max_workers=readers) as pool:
        futures = [pool.submit(listen) for _ in range(readers)]
        try:
            ready.wait()
            eq(d.get("/runtime")["pools"]["sse"]["session_subscribers"], 64, "64 live subscriptions")
            for i in range(batches):
                starts.append(clock())
                ids.append([enqueue(d, sid, m) for m in messages[i]])
                drained[i].wait()
            enqueue(d, sid, "fanout-fence")
        except BaseException:
            ready.abort()
            for b in drained:
                b.abort()
            for f in futures:
                if f.done() and f.exception() and not isinstance(f.exception(), threading.BrokenBarrierError):
                    raise f.exception()
            raise
        reports = [f.result() for f in futures]
    reference = reports[0][1]
    eq([[r[0] for r in b] for b in reference], ids, "published IDs and subscriber order")
    for _, events in reports:
        eq(events, reference, "all event bytes identical on 64 connections")
    samples = [ms(starts[i], max(r[0][i] for r in reports)) for i in range(1, batches)]
    d.stop()
    return {
        "all_64_complete": metric(
            samples,
            readers * per_batch,
            "deliveries",
            clients=64,
            events_per_batch=per_batch,
            body_bytes=16384,
            stream_sha256=sha(dump(reference).encode()),
            body_sha256=sha("".join(t for batch in messages for t in batch).encode()),
            definition="first POST send to last reader receiving the sixth complete frame",
        )
    }


def footprint(env):
    idle = []
    hot = []
    cooled = []
    times = []
    payload = bytes(range(256)) * (16 * MIB // 256)
    expected_hash = sha(payload)
    for i in range(8):
        d = env.new(f"rss-{i}")
        d.start()

        def rss():
            rt = d.get("/runtime")
            eq(rt["process"]["pid"], d.proc.pid, "RSS process identity")
            n = rt["process"]["rss_bytes"]
            check(isinstance(n, int) and n > 0, "resident counter available")
            return n

        eq(
            d.get("/runtime")["storage"]["rows"],
            dict(sessions=0, items=0, llm_calls=0, attachments=0),
            "idle RSS fixture",
        )
        a = rss()
        t = clock()
        att = d.api("POST", "/attachments", payload, 201, {"Content-Type": "image/png"})
        downloaded = d.raw("GET", "/attachments/" + att["id"])
        duration = ms(t)
        eq((len(downloaded), sha(downloaded)), (16 * MIB, expected_hash), "16 MiB footprint transfer")
        del downloaded
        b = rss()
        d.api("DELETE", "/attachments/" + att["id"], status=204)
        eq(d.get("/runtime")["storage"]["rows"]["attachments"], 0, "release attachment")
        time.sleep(2)
        c = rss()
        d.stop()
        if i:
            idle.append(a)
            hot.append(b)
            cooled.append(c)
            times.append(duration)
    return {
        "upload_download_16MiB": metric(
            times,
            32,
            "MiB",
            binary_bytes=env.binary.stat().st_size,
            idle_rss_bytes=int(statistics.median(idle)),
            after_transfer_rss_bytes=int(statistics.median(hot)),
            released_2s_rss_bytes=int(statistics.median(cooled)),
            idle_rss_samples_bytes=idle,
            after_transfer_samples_bytes=hot,
            released_2s_samples_bytes=cooled,
            rss_source="authenticated /runtime process.rss_bytes, same PID per pair",
        )
    }
