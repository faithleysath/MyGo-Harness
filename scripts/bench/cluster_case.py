"""Two independently initialized nodes. Verify replicated facts/projections in both directions."""

import hashlib
import json
import shutil
import time
from common import (
    Daemon,
    MIB,
    Tree,
    blocks,
    check,
    dump,
    enqueue,
    eq,
    metric,
    ms,
    msg,
    read_profile,
    repeat,
    sha,
    sized,
)


def session_data(a, profile):
    n = 6 if profile else 8
    kinds = (["inline", "chunks"] if profile else ["deep", "inline", "chunks"]) * n
    kinds += [] if profile else ["small"] * (100 - len(kinds))
    sessions = []
    with a.sql() as c:
        for j, kind in enumerate(kinds):
            tr = Tree(c, 2000 + j, a.node)
            if kind == "deep":
                for i in range(4095):
                    tr.node(tr.item("user_message", msg(f"chain-{i}")))
                    if i == 4087:
                        prefix = tr.head
                side = tr.node(tr.item("user_message", msg("removed side")), prefix, 4089, False)
                tr.prune(side)
            elif kind in ("inline", "chunks"):
                size, rows = (131072, 128) if kind == "inline" else (MIB, 16)
                overhead = len(dump(msg("")).encode())
                for i in range(rows):
                    body = msg(sized(f"{kind}/{j}/{i}/", size - overhead))
                    iid = tr.item("user_message", body)
                    tr.node(iid)
            else:
                tr.node(tr.item("user_message", msg("tracked-" + str(j))))
            tr.finish()
            sessions.append((tr.sid, kind, tr.head, tr.depth))
        has_hot = bool(
            c.execute(
                "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='sync_hot_sessions'"
            ).fetchone()
        )
        if has_hot:
            c.execute(
                "INSERT INTO sync_hot_sessions(session_id,last_active_at,dirty) SELECT id,updated_at,0 FROM sessions"
            )
        else:
            c.execute("INSERT INTO watched_sessions SELECT id FROM sessions")
    return sessions


def peer_ready(node, other):
    end = time.monotonic() + 12
    while time.monotonic() < end:
        data = node.get("/cluster")
        eq(data["self"]["local_only"], True, "public relay/discovery disabled")
        if any(p["node_id"] == other.node and p["online"] for p in data["peers"]):
            return
        time.sleep(0.015)
    raise TimeoutError("loopback peers did not come online")


def db_equality(a, b, sessions, reverse=None):
    with a.sql() as c:
        c.execute("PRAGMA temp_store=MEMORY")  # Only the offline verifier uses temporary EXCEPT B-trees.
        c.execute("ATTACH DATABASE ? AS other", (str(b.db),))
        comparisons = {}

        def compare(table, cols="*"):
            for left, right in [("main", "other"), ("other", "main")]:
                q = f"SELECT {cols} FROM {left}.{table} EXCEPT SELECT {cols} FROM {right}.{table} LIMIT 1"
                row = c.execute(q).fetchone()
                check(
                    row is None,
                    f"{table} differs in {left} minus {right}: " + str(row[:1] if row else "")[:150],
                )
            comparisons[table] = c.execute("SELECT count(*) FROM " + table).fetchone()[0]

        has_hot = bool(
            c.execute(
                "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='sync_hot_sessions'"
            ).fetchone()
        )
        tables = [
            "items",
            "context_nodes",
            "pruned_context_nodes",
            "active_context",
            "session_leaves",
            "sync_vectors",
            "pending_inputs",
            "turn_settled",
            "invalidated_warnings",
            "item_attachments",
            "attachments",
            "llm_calls",
        ]
        if has_hot:
            tables.append("attachment_blobs")
        else:
            tables.append("watched_sessions")
        for table in tables:
            compare(table)
        for table in ("sessions", "llm_models", "llm_providers"):
            cols = [
                row[1]
                for row in c.execute("pragma table_info(" + table + ")")
                if row[1] not in ("sync_rev", "api_key")
            ]
            compare(table, ",".join(cols))
        eq(comparisons["sessions"], len(sessions), "replicated sessions count")
        for sid, kind, head, depth in sessions:
            expected = 4096 if kind == "deep" else depth
            extra = int(reverse is not None and reverse[0] == sid)
            eq(
                c.execute("SELECT count(*) FROM items WHERE session_id=?", (sid,)).fetchone(),
                (expected + extra,),
                "source and replica item population",
            )
            eq(
                c.execute("SELECT count(*) FROM context_nodes WHERE session_id=?", (sid,)).fetchone(),
                (expected,),
                "node population",
            )
            eq(
                c.execute(
                    "SELECT count(*),max(position) FROM active_context WHERE session_id=?", (sid,)
                ).fetchone(),
                (depth, depth),
                "complete active projection",
            )
            eq(
                c.execute(
                    "SELECT head_id,depth,last_item_id FROM session_leaves WHERE session_id=?", (sid,)
                ).fetchall(),
                [(head, depth, "itm" + head[3:])],
                "only live leaf",
            )
            eq(
                c.execute("SELECT count(*) FROM pruned_context_nodes WHERE session_id=?", (sid,)).fetchone(),
                (int(kind == "deep"),),
                "pruned branch fact",
            )
            if kind in ("inline", "chunks"):
                size = 131072 if kind == "inline" else MIB
                eq(
                    c.execute(
                        "SELECT count(*),min(length(CAST(payload AS BLOB))),max(length(CAST(payload AS BLOB))) FROM items WHERE session_id=?",
                        (sid,),
                    ).fetchone(),
                    (depth, size, size),
                    "exact serialized large payload sizes",
                )
        if reverse:
            sid, iid, text = reverse
            for db in ("main", "other"):
                row = c.execute(
                    f"SELECT payload,origin_node_id FROM {db}.items WHERE id=? AND session_id=?", (iid, sid)
                ).fetchone()
                eq(
                    (json.loads(row[0])["content"], row[1]),
                    (blocks(text), b.node),
                    "reverse origin and payload",
                )
        digest = hashlib.sha256()
        for left, right in zip(
            c.execute("SELECT id,payload FROM main.items ORDER BY id"),
            c.execute("SELECT id,payload FROM other.items ORDER BY id"),
        ):
            eq(left, right, "ordered payload digest input")
            digest.update(left[0].encode())
            digest.update(left[1].encode())
        return dict(bidirectional_except_counts=comparisons, ordered_items_sha256=digest.hexdigest())


def phase_times(a, b, windows):
    source = read_profile(a)
    dest = read_profile(b)
    meta = []
    chunk = []
    detail = {"inline": [], "chunks": []}
    for kind, start, end in windows:
        src = [(t, tag) for t, tag, _ in source if start <= t <= end]
        applies = [t for t, tag, _ in dest if start <= t <= end and tag == "A"]
        starts = [t for t, tag in src if tag == "M"]
        ends = [t for t, tag in src if tag == "m"]
        eq(len(starts), len(ends), "export metadata SQL start/end pairs")
        check(len(starts) > 0, "metadata query trace")
        elapsed = sum(ms(first, last) for first, last in zip(starts, ends))
        check(elapsed > 0, "measured export metadata time")
        chunks = [t for t, tag in src if tag == "C"]
        if kind == "inline":
            eq(chunks, [], "128 KiB items transfer inline without GetItemPayloadChunk")
            check(len(applies) > 1, "multipart inline pages")
            detail[kind].append(dict(metadata_ms=elapsed, delta_pages=len(applies), chunk_requests=0))
            meta.append(elapsed)
        else:
            check(len(chunks) in (16, 64), "16 × (1×2MiB or 4×256KiB) chunk requests")
            per_item = len(chunks) // 16
            fetches = []
            previous = start
            for applied in applies:
                page_chunks = [t for t in chunks if previous < t < applied]
                if page_chunks:
                    eq(len(page_chunks), per_item, "one complete 1 MiB item per chunked delta page")
                    fetches.append(ms(page_chunks[0], applied))
                previous = applied
            eq(len(fetches), 16, "observed every chunked page at apply boundary")
            chunk.append(sum(fetches))
            detail[kind].append(
                dict(
                    metadata_ms=elapsed,
                    chunk_window_ms=sum(fetches),
                    delta_pages=len(applies),
                    chunk_requests=len(chunks),
                )
            )
    return {
        "inline_metadata_sql": metric(
            meta[1:],
            128,
            "items",
            profile_replay=True,
            phase_samples=detail["inline"][1:],
            definition="sum of source-side candidate metadata SELECT intervals over all pages, SQLite trace on separate real sync runs",
        ),
        "chunk_transfer_window": metric(
            chunk[1:],
            16,
            "MiB",
            profile_replay=True,
            phase_samples=detail["chunks"][1:],
            definition="sum across items: source first chunk rowid lookup to receiver apply savepoint, includes chunk reads, QUIC, hash verification and receiver scheduling",
        ),
    }


def run_pair(env, profile):
    suffix = "profile" if profile else "primary"
    a = env.new("source-" + suffix)
    b = Daemon(env, "replica-" + suffix)
    sessions = session_data(a, profile)
    a.start(profile)
    b.start(profile)
    check(a.node != b.node, "independently generated cluster identities")
    invite = a.api("POST", "/cluster/invite", {})["invite"]
    joined = b.api("POST", "/cluster/join", {"invite": invite})
    eq((joined["joined"], joined["peer"]["node_id"]), (True, a.node), "actual cluster join")
    peer_ready(a, b)
    peer_ready(b, a)
    sync = lambda node, body: node.api("POST", "/cluster/sync", body)
    eq(sync(b, {})["peers_queried"], 1, "warm catalog sync")
    crpc = b.get("/runtime")["pools"]["cluster_rpc"]
    final_v1 = "hot_sync_sessions" in crpc
    hot_key = "hot_sync_sessions" if final_v1 else "watched_sessions"
    eq(
        crpc[hot_key],
        0,
        "replica initially has no watched/hot session",
    )
    eq(b.get("/runtime")["storage"]["rows"]["items"], 0, "zero replica content before first cold pull")
    timings = {"deep": [], "inline": [], "chunks": []}
    windows = []
    received_items = 0
    coalesced = 0
    for sid, kind, head, depth in sessions:
        if not final_v1:
            check(not b.get(f"/sessions/{sid}/watch")["watched"], "first pull targets unwatched cold content")
        eq(
            b.get("/runtime")["storage"]["rows"]["items"],
            received_items,
            "cold input absent at request start",
        )
        start = time.clock_gettime_ns(time.CLOCK_MONOTONIC)
        x = sync(b, {"session_id": sid})
        end = time.clock_gettime_ns(time.CLOCK_MONOTONIC)
        eq(x["peers_queried"], 1, "one online sync peer")
        check(x["sessions_updated"] in (0, 1), "single-session pull")
        # A periodic poll may acquire the per-session lock after this request first marks it watched.
        # In either case all expected facts must arrive between trigger and acknowledgement.
        coalesced += int(x["sessions_updated"] == 0)
        received_items += 4096 if kind == "deep" else depth
        eq(
            b.get("/runtime")["storage"]["rows"]["items"],
            received_items,
            "all newly pulled items present at acknowledgement",
        )
        if kind in timings:
            timings[kind].append(ms(start, end))
            windows.append((kind, start, end))
        state = b.get(f"/sessions/{sid}")
        eq(
            [(br["head_id"], br["depth"]) for br in state["branches"]],
            [(head, depth)],
            "replica complete branch",
        )
        if kind == "deep":
            diag = b.get(f"/sessions/{sid}/diagnostics")
            eq(
                (diag["dag"]["pruned_roots_count"], diag["context_breakdown"]["total_items"]),
                (1, 4095),
                "pruned replica view",
            )
        if kind in ("inline", "chunks"):
            page = b.get(f"/sessions/{sid}/context?limit=200")
            eq(len(page), depth, "replica payload count")
            size = 131072 if kind == "inline" else MIB
            j = int(state["title"].removeprefix("session-")) - 2000
            expected = [
                sha(dump(msg(sized(f"{kind}/{j}/{i}/", size - len(dump(msg("")))))).encode())
                for i in range(depth)
            ]
            eq(
                [sha(dump(row["payload"]).encode()) for row in page],
                expected,
                "all large items match independent SHA-256 fixtures",
            )
        replay = sync(b, {"session_id": sid})
        eq((replay["peers_queried"], replay["sessions_updated"]), (1, 0), "idempotent sync replay")
    out = {}
    reverse = None
    if not profile:
        eq(
            b.get("/runtime")["pools"]["cluster_rpc"][hot_key],
            64 if final_v1 else 100,
            "caught-up hot/watch set",
        )

        def empty(result, _):
            eq(
                result,
                dict(peers_queried=1, catalog_rows_updated=0, sessions_updated=0),
                "empty survey queried one online peer",
            )

        out["empty_100_watches"] = repeat(25, lambda _: sync(b, {}), empty, 100, "session_checks")
        reverse_sid = sessions[-1][0]
        text = "reverse-origin witness"
        iid = enqueue(b, reverse_sid, text, "reverse-probe")
        reverse = (reverse_sid, iid, text)
        sync(a, {"session_id": reverse_sid})
        eq(
            a.get(f"/sessions/{reverse_sid}/messages?id={iid}"),
            [dict(id=iid, content=blocks(text), status="queued")],
            "reverse-origin fact replicated",
        )
        out["deep_pruned"] = metric(timings["deep"][1:], 8193, "facts", items=4096, nodes=4096, prunes=1)
        out["payload_128x128KiB"] = metric(
            timings["inline"][1:], 16, "MiB", serialized_item_bytes=131072, delivery="inline pages"
        )
        out["payload_16x1MiB"] = metric(
            timings["chunks"][1:],
            16,
            "MiB",
            serialized_item_bytes=MIB,
            delivery="GetItemPayloadChunk",
            chunk_bytes=262144,
        )
    a.stop()
    b.stop()
    if profile:
        out.update(phase_times(a, b, windows))
    proof = db_equality(a, b, sessions, reverse)
    proof["coalesced_periodic_pulls"] = coalesced
    for entry in out.values():
        entry["consistency_proof"] = proof
    shutil.rmtree(a.home)
    shutil.rmtree(b.home)
    return out


def cluster_two_node_sync(env):
    result = run_pair(env, False)
    result.update(run_pair(env, True))
    return result
