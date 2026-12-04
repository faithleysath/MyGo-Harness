"""Model wire contracts, six real QuickJS workloads, and queue delivery barriers."""

import base64
import contextlib
import json
import shutil
import threading
import time
from common import (
    ANTH_COST,
    ANTH_MODEL,
    BASE_TIME,
    MIB,
    MODEL,
    OPEN_COST,
    OPEN_USAGE,
    Tree,
    blocks,
    check,
    clock,
    dump,
    enqueue,
    eq,
    metric,
    ms,
    new_session,
    read_profile,
    sha,
    sse,
    tid,
)
from mock_llm import turn, ANSWER, strict


def history_pair(i):
    cid = f"h{i}"
    args = {"code": f"return {i}"}
    return (
        dict(type="function_call", call_id=cid, name="codemode", arguments=dump(args)),
        dict(type="function_call_output", call_id=cid, output=str(i)),
    )


def seed_pairs(d, c, number, anthropic):
    model = ANTH_MODEL if anthropic else MODEL
    tr = Tree(c, number, d.node, model, "paused")
    for i in range(3000):
        fc, fo = history_pair(i)
        cid = tid("cal", number * 10000 + i)
        c.execute(
            "INSERT INTO llm_calls(id,session_id,model_id,input_end_position,input_head,started_at,finished_at,status,origin_node_id,origin_seq) VALUES(?,?,?,?,?,?,?,'succeeded',?,?)",
            (
                cid,
                tr.sid,
                model,
                2 * i,
                tr.head,
                BASE_TIME + i,
                BASE_TIME + i + 1,
                d.node,
                (number - 701) * 3000 + i + 1,
            ),
        )
        iid = tr.item("function_call", fc, call=cid)
        tr.node(iid)
        tr.node(tr.item("function_call_output", fo, target=iid))
    tr.finish()
    eq(
        c.execute("SELECT count(*) FROM active_context WHERE session_id=?", (tr.sid,)).fetchone(),
        (6000,),
        "long active context",
    )
    return tr.sid


def unpack(output, status="succeeded"):
    info = json.loads(output[0]["text"])
    eq(info["status"], status, "tool result " + str(info.get("error", "")))
    return output[1:]


def verify_tool(output, expected):
    parts = unpack(output)
    eq(len(parts), 1, "single text tool result")
    eq(parts[0]["type"], "text", "tool result type")
    eq(json.loads(parts[0]["text"]), expected, "script return value")


def anthropic_wire(result, prompt):
    # Construct historical application-level input independently, and check every physical byte
    # of the unchanged 3,000-pair prefix across the first wire body and the three warm ones.
    history = []
    for i in range(3000):
        history.extend(
            [
                (
                    "assistant",
                    dict(type="tool_use", id=f"h{i}", name="codemode", input={"code": f"return {i}"}),
                ),
                ("user", dict(type="tool_result", tool_use_id=f"h{i}", content=str(i))),
            ]
        )
    cc = dict(type="ephemeral", ttl="1h")
    prefix_hashes = []
    hashes = []
    sizes = []
    for ix, rec in enumerate(result["records"]):
        raw = rec["raw"]
        body = json.loads(raw)
        eq(body["system"][0]["cache_control"], cc, "1h system breakpoint")
        eq(body["stream"], True, "Anthropic streaming")
        blocks_flat = [(m["role"], dict(b)) for m in body["messages"] for b in m["content"]]
        marks = []
        for j, (_, block) in enumerate(blocks_flat):
            if "cache_control" in block:
                eq(block.pop("cache_control"), cc, "exact Anthropic cache_control")
                marks.append(j)
        # Last historical call consumed through pair 2998, before it produced pair 2999.
        previous = 5997 if ix == 0 else 6000 + 2 * (ix - 1)
        eq(marks, [previous, 6000 + 2 * ix], "previous and current logical breakpoint positions")
        eq(raw.count(b'"cache_control"'), 3, "three physical cache marks")
        suffix = b',"cache_control":{"type":"ephemeral","ttl":"1h"}'
        eq(raw.count(suffix), 2, "exact dynamic breakpoint bytes")
        clean = raw.replace(suffix, b"")
        start = clean.index(b',"messages":[') + len(b',"messages":[')
        stop = clean.index(b'{"type":"text","text":"' + prompt.encode(), start)
        prefix_hashes.append(sha(clean[start:stop]))
        eq(blocks_flat[:6000], history, "all Anthropic historical calls/results by role and content")
        expected_tail = [("user", {"type": "text", "text": prompt})]
        for j in range(ix):
            cid = f"b{j}_0"
            expected_tail.extend(
                [
                    (
                        "assistant",
                        dict(
                            type="tool_use",
                            id=cid,
                            name="codemode",
                            input={"code": f"return {100 + j}", "label": None},
                        ),
                    ),
                    ("user", dict(type="tool_result", tool_use_id=cid, content=result["outputs"][cid])),
                ]
            )
        eq(blocks_flat[6000:], expected_tail, "full evolving Anthropic suffix")
        check(len(raw) < 2 * MIB and not rec["chunked"], "WireMemo fixture fits in a collected body")
        hashes.append(sha(raw))
        sizes.append(len(raw))
    eq(len(set(prefix_hashes)), 1, "identical raw warm history bytes after removing cache marks")
    return dict(
        cache_control_count=[3] * 4,
        previous_positions=[5998, 6001, 6003, 6005],
        current_positions=[6001, 6003, 6005, 6007],
        history_wire_sha256=prefix_hashes[0],
        request_sha256=hashes,
        request_bytes=sizes,
    )


def agent_tool_loop_long_session(env):
    template = env.new("tool-history")
    with template.sql() as c:
        sids = [seed_pairs(template, c, 701, False), seed_pairs(template, c, 702, True)]
        c.execute("INSERT INTO sync_vectors VALUES(?,?,?)", ("calls", template.node, 6000))
    out = {}
    historical = [v for i in range(3000) for v in history_pair(i)]
    for anth, sid in zip((False, True), sids):
        name = "anthropic" if anth else "responses"
        total = []
        resume = []
        first = []
        timings = []
        wire = []
        builds = []
        groups = [[f"return {100 + i}"] for i in range(3 if anth else 5)]
        if not anth:
            groups[0] = [f"return {1000 + j}" for j in range(4)]
        steps = groups + [ANSWER]
        prompt = "resume-" + name
        for i in range(12):
            d = template.clone(f"loop-{name}-{i}")
            d.start(profile=anth and i == 0)
            r = turn(d, sid, steps, anth, prompt)
            for j, codes in enumerate(groups):
                for k, code in enumerate(codes):
                    verify_tool(r["outputs"][f"b{j}_{k}"], int(code.split()[-1]))
            if anth:
                proof = anthropic_wire(r, prompt)
            else:
                for step, rec in enumerate(r["records"]):
                    body = json.loads(rec["raw"])
                    eq(body["prompt_cache_key"], sid, "Responses cache key")
                    eq(body["input"][1:6001], historical, "6,000 Responses history rows")
                    eq(
                        body["input"][6001]["content"],
                        [{"type": "input_text", "text": prompt}],
                        "user input on wire",
                    )
                    suffix = body["input"][6002:]
                    pos = 0
                    for j, codes in enumerate(groups[:step]):
                        for k, code in enumerate(codes):
                            item = suffix[pos]
                            pos += 1
                            eq(
                                (item["type"], item["name"], item["call_id"], json.loads(item["arguments"])),
                                ("function_call", "codemode", f"b{j}_{k}", {"code": code, "label": None}),
                                "ordered sibling call",
                            )
                        for k in range(len(codes)):
                            item = suffix[pos]
                            pos += 1
                            cid = f"b{j}_{k}"
                            eq(
                                (item["type"], item["call_id"], item["output"]),
                                (
                                    "function_call_output",
                                    cid,
                                    [dict(type="input_text", text=b["text"]) for b in r["outputs"][cid]],
                                ),
                                "ordered sibling receipt",
                            )
                    eq(pos, len(suffix), "complete Responses suffix")
                proof = dict(
                    request_bytes=[len(rec["raw"]) for rec in r["records"]],
                    request_sha256=[sha(rec["raw"]) for rec in r["records"]],
                )
            if anth and i == 0:
                cursors = []
                for _, event, value in read_profile(d):
                    if event == "B":
                        cursors.append(None)
                    elif event == "H" and cursors and cursors[-1] is None:
                        cursors[-1] = value
                eq(cursors, [0, 6001, 6003, 6005], "WireMemo warm requests start reading at the saved prefix")
            if i:
                total.append(r["total"])
                resume.append(r["resume"])
                first.append(r["to_upstream"])
                timings.append(r["steps"])
                wire.append(proof)
                builds.append([call["metrics"]["build_ms"] for call in r["calls"]])
            d.stop()
            shutil.rmtree(d.home)
        out[name + "_total"] = metric(
            total,
            len(steps),
            "steps",
            historical_tool_pairs=3000,
            cost_nano_usd_per_turn=len(steps) * (ANTH_COST if anth else OPEN_COST),
            wire=wire,
            daemon_build_ms=builds,
            definition="PUT /run send through complete idle SSE notice",
        )
        out[name + "_resume_ack"] = metric(
            resume,
            1,
            "resumes",
            definition="cold PUT /run through acknowledgement, includes validation, recovery and transaction",
        )
        out[name + "_first_request"] = metric(
            first, 1, "resumes", definition="cold PUT /run through complete body at mock"
        )
        for j in range(len(steps)):
            out[f"{name}_step_{j + 1}"] = metric(
                [row[j] for row in timings],
                1,
                "steps",
                definition="full upstream body arrival to next full body or final idle SSE",
            )
        if anth:
            out["anthropic_warm_prefix_step"] = metric(
                [x for row in timings for x in row[:-1]],
                1,
                "steps",
                definition="three upstream-to-upstream intervals that each build the next request from a verified warm prefix",
                observed_first_history_cursor_per_call=cursors,
                expected_prefix_bytes_verified=True,
            )
    # Isolate the synchronous validation inside PUT without adding tracing to any primary timing.
    phases = {"responses": [], "anthropic": []}
    for i in range(12):
        d = template.clone(f"resume-validation-{i}")
        d.start(profile=True)
        for anth, sid in zip((False, True), sids):
            name = "anthropic" if anth else "responses"
            offset = len(read_profile(d))
            turn(d, sid, [ANSWER], anth, "resume-" + name)
            events = read_profile(d)[offset:]
            first_call = next(j for j, (_, tag, _) in enumerate(events) if tag == "B")
            markers = [(t, tag) for t, tag, _ in events[:first_call] if tag in ("V", "v")]
            eq(
                [tag for _, tag in markers[:2]],
                ["V", "v"],
                "first resumed history validation before LLM call",
            )
            if i:
                phases[name].append(ms(markers[0][0], markers[1][0]))
        d.stop()
        shutil.rmtree(d.home)
    for name, samples in phases.items():
        out[name + "_resume_validation"] = metric(
            samples,
            1,
            "validations",
            profile_replay=True,
            definition="first active-history validation SELECT start through completion of pending-input validation, including unpublished receipt checks and row decoding",
        )
    return out


def short_burst(env):
    d = env.new("short")
    d.start()
    bursts = []
    singles = []
    for rep in range(14):
        sid = new_session(d)
        mock = env.mock
        mock.plan([["return 7"], ANSWER] * 12)
        receipts = []
        answers = []
        received = []
        states = []
        with contextlib.closing(sse(d, sid)) as stream:
            eq(next(stream)[0], "ready", "short burst SSE barrier")
            start = clock()
            for j in range(12):
                enqueue(d, sid, f"independent short turn {j}")
                d.api("PUT", f"/sessions/{sid}/run", {})
                for kind, raw in stream:
                    at = clock()
                    if kind == "item.saved":
                        row = json.loads(raw)
                        if row["kind"] == "function_call_output":
                            receipts.append(row)
                            received.append(at)
                        if row["kind"] == "assistant_message":
                            answers.append(row["payload"]["content"][0]["text"])
                    elif kind == "session.status":
                        state = json.loads(raw)
                        states.append(state["status"])
                        check(state["status"] != "paused", state["reason"])
                        if state["status"] == "idle":
                            break
            elapsed = ms(start, at)
        eq(states, ["running", "idle"] * 12, "12 independent run lifecycles")
        eq(answers, [ANSWER] * 12, "12 final answers")
        eq(len(receipts), 12, "one durable tool receipt per script")
        eq(len(mock.records), 24, "two model steps per short turn")
        eq(mock.errors, [], "short burst upstream errors")
        times = []
        for j, receipt in enumerate(receipts):
            payload = receipt["payload"]
            eq(payload["call_id"], f"b{2 * j}_0", "distinct script receipt")
            verify_tool(payload["output"], 7)
            times.append(ms(mock.records[2 * j]["dispatch"], received[j]))
        for r in mock.records:
            strict(json.loads(r["raw"]))
        calls = d.get(f"/calls?session_id={sid}&limit=50")
        eq(len(calls), 24, "durable short burst call count")
        for j, call in enumerate(calls):
            eq(
                (call["status"], call["upstream_response_id"], call["cost_nano_usd"], call["raw_usage"]),
                ("succeeded", f"response_{j}", OPEN_COST, OPEN_USAGE),
                "short burst settlement",
            )
        if rep:
            bursts.append(elapsed)
            singles.extend(times)
    d.stop()
    return {
        "codemode_short_burst": metric(
            bursts,
            12,
            "scripts",
            scripts_per_burst=12,
            definition="12 serial independent user turns, each with identical return 7 source and final answer",
        ),
        "codemode_short_single": metric(
            singles,
            1,
            "scripts",
            definition="dispatch of the tool call by mock to receipt of its committed result over SSE",
        ),
    }


def single_workload(env, name):
    d = env.new(name)
    fixture = d.home / "fs-fixture"
    probe = "mygo-local-file\n"
    fixture.write_text(probe)
    if name == "codemode_local_fs_256peers":
        with d.sql() as c:
            # RFC 8032 base-point multiples give 256 distinct Ed25519 public keys without network peers.
            p = 2**255 - 19
            d_curve = -121665 * pow(121666, -1, p) % p
            bx = 15112221349535400772501151409588531511454012693041857206046113283949847762202
            by = 4 * pow(5, -1, p) % p
            x, y = 0, 1
            peers = []
            for i in range(256):
                product = d_curve * bx * by * x * y % p
                x, y = (
                    (x * by + y * bx) * pow(1 + product, -1, p) % p,
                    (y * by + x * bx) * pow(1 - product, -1, p) % p,
                )
                key = (y | ((x & 1) << 255)).to_bytes(32, "little").hex()
                peers.append((key, f"peer-{i}", "macos", "aarch64"))
            c.executemany("INSERT INTO cluster_peers(node_id,name,os,arch) VALUES(?,?,?,?)", peers)
    d.start()
    node = "cluster.node(" + dump(d.node) + ")"
    count = 1
    unit = "scripts"
    validation = []
    if name == "codemode_encode_into":
        code = "const s='aB09'.repeat(262144); const dst=new Uint8Array(s.length); const {read,written}=new TextEncoder().encodeInto(s,dst); return {read,written,bytes:[dst[0],dst[1],dst[4098],dst[dst.length-1]]};"
        expected = dict(read=MIB, written=MIB, bytes=[97, 66, 48, 57])
        unit = "MiB"
    elif name == "codemode_mygo_request":
        code = (
            "const n="
            + node
            + "; let ok=0; for(let i=0;i<20;i++){const r=await n.mygo.request('/runtime'); const b=await r.json(); if(r.status===200 && b.node_id==="
            + dump(d.node)
            + " && b.storage.journal_mode==='wal') ok++;} return ok;"
        )
        expected = 20
        count = 20
        unit = "internal_requests"
    elif name == "codemode_local_fs_256peers":
        eq(len(d.get("/cluster")["peers"]), 256, "offline peer population")
        code = (
            "const n="
            + node
            + "; const path="
            + dump(str(fixture))
            + "; let ok=0; for(let i=0;i<25;i++){const s=await n.fs.stat(path); const text=await n.fs.read(path,'utf8'); if(s.type==='file' && s.size==="
            + str(len(probe))
            + " && text==="
            + dump(probe)
            + ") ok++;} return ok;"
        )
        expected = 25
        count = 50
        unit = "fs_ops"
    else:
        code = "const data=new Uint8Array(16*1024*1024); data.fill(90); data[0]=137; data[data.length-1]=33; return [{type:'text',text:'p'.repeat(1024*1024)},{type:'image',mime_type:'image/png',data}];"
        media = bytes([137]) + b"Z" * (16 * MIB - 2) + bytes([33])
        expected_hash = sha(media)
        count = 17
        unit = "MiB"
    times = []
    e2e = []
    receipts = []
    for i in range(10 if name != "codemode_large_preview" else 8):
        sid = new_session(d)
        r = turn(d, sid, [[code], ANSWER])
        output = r["outputs"]["b0_0"]
        if name == "codemode_large_preview":
            clipped, attachment = unpack(output, "output_too_large")
            preview = (
                "p" * 2048
                + "\n... [output preview only: omitted 1044480 bytes of 1048576 total] ...\n"
                + "p" * 2048
            )
            eq(clipped, dict(type="text", text=preview), "exact foreground preview bytes")
            eq(attachment["type"], "image", "preview preserves media block")
            aid = attachment["attachment_id"]
            downloaded = d.raw("GET", "/attachments/" + aid)
            eq(
                (len(downloaded), sha(downloaded)),
                (16 * MIB, expected_hash),
                "complete stored media downloaded",
            )
            body = json.loads(r["records"][1]["raw"])
            parts = next(z["output"] for z in body["input"] if z.get("type") == "function_call_output")
            eq(parts[1]["text"], preview, "preview delivered to model")
            url = parts[2]["image_url"]
            prefix = "data:image/png;base64,"
            check(url.startswith(prefix), "wire media MIME")
            eq(
                sha(base64.b64decode(url[len(prefix) :], validate=True)),
                expected_hash,
                "full wire media digest",
            )
            validation.append((sid, aid))
        else:
            verify_tool(output, expected)
        if i:
            times.append(r["steps"][0])
            e2e.append(r["total"])
            receipts.append(ms(r["records"][0]["dispatch"], r["receipt_times"]["b0_0"]))
    d.stop()
    if validation:
        with d.sql() as c:
            has_blobs = bool(
                c.execute(
                    "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='attachment_blobs'"
                ).fetchone()
            )
            sql = (
                "SELECT a.byte_len,b.data,ia.session_id FROM attachments a JOIN attachment_blobs b ON b.content_hash=a.content_hash JOIN item_attachments ia ON ia.attachment_id=a.id WHERE a.id=?"
                if has_blobs
                else "SELECT a.byte_len,a.data,ia.session_id FROM attachments a JOIN item_attachments ia ON ia.attachment_id=a.id WHERE a.id=?"
            )
            for sid, aid in validation:
                row = c.execute(sql, (aid,)).fetchone()
                eq(
                    (row[0], sha(row[1]), row[2]),
                    (16 * MIB, expected_hash, sid),
                    "offline media bytes and owning session",
                )
    out = {
        name: metric(
            times,
            count,
            unit,
            full_turn_samples_ms=e2e,
            receipt_samples_ms=receipts,
            definition="model receives tool request through next complete model input, including result and media upload",
        )
    }
    if name == "codemode_large_preview":
        out["codemode_large_preview_receipt"] = metric(
            receipts,
            count,
            unit,
            definition="mock tool dispatch through durable preview receipt over SSE, before next model upload",
        )
    return out


def wait_until(fn, label, deadline=20):
    end = time.monotonic() + deadline
    while time.monotonic() < end:
        value = fn()
        if value:
            return value
        time.sleep(0.005)
    raise TimeoutError("timeout waiting for " + label)


def emit_queue(env):
    d = env.new("emits")
    d.start()
    mock = env.mock
    batch = []
    individual = []
    durable = []
    for rep in range(6):
        sid = new_session(d)
        # Fifteen real background producers fill 120 slots. Hold the model at its second request so no consumer drains them.
        scripts = []
        for j in range(16):
            which = "fill" if j < 15 else "measure"
            js = f"const n=cluster.node({dump(d.node)}); await task.detach(); const gate=async(p)=>{{const r=await n.http.request({dump(mock.url)}+p); if(r.status!==200) throw Error('gate');}}; await gate('/{which}'); "
            js += f"for(let i=0;i<8;i++){{const tag='{j}/'+i+'/'; await session.emit(tag+'Q'.repeat(65536-tag.length));}} await gate('/release'); return 8;"
            scripts.append(js)
        mock.plan([scripts, ANSWER, ANSWER])
        mock.gates = {"/v1/" + k: threading.Event() for k in ("fill", "measure", "release")}
        hold = threading.Event()
        mock.response_gates = {1: hold}

        def pending():
            return d.get(f"/sessions/{sid}/diagnostics")["state_machine"]["pending_codemode_events"]

        try:
            enqueue(d, sid, "fill queue")
            d.api("PUT", f"/sessions/{sid}/run", {})

            def waiting():
                state = d.get(f"/sessions/{sid}")
                check(state["status"] != "paused", state["last_error"])
                return len(mock.records) == 2

            wait_until(waiting, "all detach receipts published")
            mock.gates["/v1/fill"].set()
            wait_until(lambda: len(pending()) == 120, "120 pending message events")
            with contextlib.closing(sse(d, sid)) as stream:
                eq(next(stream)[0], "ready", "measured subscriber ready")
                t = clock()
                mock.gates["/v1/measure"].set()
                arrivals = []
                ids = []
                while len(arrivals) < 8:
                    kind, data = next(stream)
                    at = clock()
                    if kind != "item.saved":
                        continue
                    row = json.loads(data)
                    p = row["payload"]
                    if row["kind"] != "codemode_event" or p["event"] != "message":
                        continue
                    k = len(arrivals)
                    tag = f"15/{k}/"
                    eq(
                        (p["sequence"], p["notify"], p["content"]),
                        (k + 1, True, blocks(tag + "Q" * (65536 - len(tag)))),
                        "measured event bytes/sequence",
                    )
                    ids.append(row["id"])
                    arrivals.append(at)
            q = pending()
            eq(
                (len(q), len(set(e["id"] for e in q)), set(ids).issubset({e["id"] for e in q})),
                (128, 128, True),
                "128 committed pending message events",
            )
            if rep:
                batch.append(ms(t, arrivals[-1]))
                individual.extend(ms(a, b) for a, b in zip([t] + arrivals[:-1], arrivals))
            mock.gates["/v1/release"].set()
            wait_until(
                lambda: d.get("/runtime")["pools"]["codemode_tasks"]["active"] == 0,
                "16 completed background producers",
            )
            hold.set()
            wait_until(lambda: d.get(f"/sessions/{sid}")["status"] == "idle", "queue delivered to model")
            eq(mock.errors, [], "queue upstream errors")
            eq(len(mock.records), 3, "drain turn count")
            wire = json.loads(mock.records[-1]["raw"])
            text_events = []
            for row in wire["input"]:
                if row.get("role") == "user":
                    text_events.extend(
                        b["text"]
                        for b in row["content"]
                        if b.get("type") == "input_text" and len(b["text"]) == 65536
                    )
            expected = []
            for j in range(16):
                for k in range(8):
                    tag = f"{j}/{k}/"
                    expected.append(tag + "Q" * (65536 - len(tag)))
            eq(
                sorted(sha(x.encode()) for x in text_events),
                sorted(sha(x.encode()) for x in expected),
                "all 128 distinct 64 KiB events on model wire",
            )
            eq(pending(), [], "queue drained")
            durable.append(sid)
            calls = d.get(f"/calls?session_id={sid}")
            eq(len(calls), 3, "queue model call count")
            for j, call in enumerate(calls):
                eq(
                    (call["upstream_response_id"], call["status"], call["cost_nano_usd"], call["raw_usage"]),
                    (f"response_{j}", "succeeded", OPEN_COST, OPEN_USAGE),
                    "queue model settlement",
                )
        finally:
            for gate in mock.gates.values():
                gate.set()
            hold.set()
    d.stop()
    with d.sql() as c:
        for sid in durable:
            eq(
                c.execute(
                    "SELECT count(*),count(DISTINCT i.id),count(DISTINCT i.codemode_call_item_id) FROM items i JOIN active_context ac ON ac.item_id=i.id WHERE ac.session_id=? AND i.kind='codemode_event' AND json_extract(i.payload,'$.event')='message'",
                    (sid,),
                ).fetchone(),
                (128, 128, 16),
                "durable delivered queue",
            )
            eq(
                c.execute("SELECT count(*) FROM pending_inputs WHERE session_id=?", (sid,)).fetchone(),
                (0,),
                "no undelivered events",
            )
            completed = c.execute(
                "SELECT payload FROM items WHERE session_id=? AND kind='codemode_event' AND json_extract(payload,'$.event')='completed'",
                (sid,),
            ).fetchall()
            eq(len(completed), 16, "16 completed producers")
            for (raw,) in completed:
                verify_tool(json.loads(raw)["content"], 8)
    return {
        "codemode_emit_queue": metric(
            batch,
            8,
            "events",
            pending_before=120,
            pending_after=128,
            event_bytes=65536,
            definition="release one background producer to complete eighth SSE delivery at full queue",
        ),
        "codemode_emit_interval": metric(
            individual,
            1,
            "events",
            definition="elapsed between consecutive delivered event frames; first includes release",
        ),
    }


def codemode_workloads(env):
    out = {}
    for name in (
        "codemode_short_burst",
        "codemode_encode_into",
        "codemode_large_preview",
        "codemode_mygo_request",
        "codemode_local_fs_256peers",
        "codemode_emit_queue",
    ):
        if name not in env.code_ids:
            continue
        print("  " + name, flush=True)
        if name == "codemode_short_burst":
            out.update(short_burst(env))
        elif name == "codemode_emit_queue":
            out.update(emit_queue(env))
        else:
            out.update(single_workload(env, name))
    return out
