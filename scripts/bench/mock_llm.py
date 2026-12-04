"""Immediate loopback SSE upstream. Validate captured wire bytes after the timed turn."""

import contextlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading

from common import ANTH_USAGE, ANTH_COST, OPEN_USAGE, OPEN_COST, check, eq, clock, ms, dump, sse, enqueue

ANSWER = "benchmark complete ✓"


def frames(step, anthropic, index):
    final = isinstance(step, str)
    rid = f"response_{index}"
    tools = [] if final else [(f"b{index}_{j}", {"code": code, "label": None}) for j, code in enumerate(step)]
    events = []

    def event(kind, **fields):
        events.append(dict(type=kind, **fields))

    if anthropic:
        event("message_start", message=dict(id=rid, usage=ANTH_USAGE))
        content = (
            [dict(type="text", text=step)]
            if final
            else [dict(type="tool_use", id=cid, name="codemode", input=args) for cid, args in tools]
        )
        for j, block in enumerate(content):
            event("content_block_start", index=j, content_block=block)
            event("content_block_stop", index=j)
        event(
            "message_delta",
            delta=dict(stop_reason="end_turn" if final else "tool_use"),
            usage=dict(output_tokens=8),
        )
        event("message_stop")
    else:
        content = (
            [dict(type="message", role="assistant", content=[dict(type="output_text", text=step)])]
            if final
            else [
                dict(type="function_call", call_id=cid, name="codemode", arguments=dump(args))
                for cid, args in tools
            ]
        )
        for j, block in enumerate(content):
            event("response.output_item.added", output_index=j, item=block)
            if final:
                event("response.output_text.delta", output_index=j, delta=step)
            event("response.output_item.done", output_index=j, item=block)
        event("response.completed", response=dict(id=rid, usage=OPEN_USAGE))
    return b"".join(("event: " + e["type"] + "\ndata: " + dump(e) + "\n\n").encode() for e in events)


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True

    def log_message(self, *args):
        pass

    def reply(self, status, data, mime):
        self.send_response(status)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def read_body(self):
        if self.headers.get("Transfer-Encoding", "").lower() != "chunked":
            return self.rfile.read(int(self.headers["Content-Length"]))
        parts = []
        while True:
            line = self.rfile.readline()
            size = int(line.split(b";")[0].strip(), 16)
            if not size:
                while self.rfile.readline() not in (b"\r\n", b"\n", b""):
                    pass
                return b"".join(parts)
            parts.append(self.rfile.read(size))
            eq(self.rfile.read(2), b"\r\n", "HTTP request chunk terminator")

    def do_GET(self):
        mock = self.server.owner
        gate = mock.gates.get(self.path)
        if gate and gate.wait(35):
            self.reply(200, b"ok", "text/plain")
        else:
            self.reply(404, b"unknown or expired benchmark gate", "text/plain")

    def do_POST(self):
        mock = self.server.owner
        try:
            raw = self.read_body()
            at = clock()
            with mock.lock:
                idx = len(mock.records)
                eq(self.path, "/v1/messages" if mock.anthropic else "/v1/responses", "upstream route")
                check(idx < len(mock.replies), "unexpected extra model call")
                record = {
                    "received": at,
                    "raw": raw,
                    "chunked": self.headers.get("Transfer-Encoding", "").lower() == "chunked",
                }
                mock.records.append(record)
                gate = mock.response_gates.get(idx)
                reply = mock.replies[idx]
            if gate:
                check(gate.wait(40), "benchmark reply gate timed out")
            record["dispatch"] = clock()
            self.reply(200, reply, "text/event-stream")
        except Exception as exc:
            mock.errors.append(str(exc))
            self.reply(400, b"mock contract error", "text/plain")


class Mock:
    def __enter__(self):
        class Server(ThreadingHTTPServer):
            daemon_threads = True
            request_queue_size = 64

        self.http = Server(("127.0.0.1", 0), Handler)
        self.http.owner = self
        self.url = f"http://127.0.0.1:{self.http.server_port}/v1"
        self.lock = threading.Lock()
        self.gates = {}
        self.response_gates = {}
        self.thread = threading.Thread(target=self.http.serve_forever, args=(0.05,), daemon=True)
        self.thread.start()
        return self

    def plan(self, steps, anthropic=False):
        with self.lock:
            self.errors = []
            self.anthropic = anthropic
            self.records = []
            self.replies = [frames(step, anthropic, i) for i, step in enumerate(steps)]
            self.gates = {}
            self.response_gates = {}

    def __exit__(self, *exc):
        for e in list(self.gates.values()) + list(self.response_gates.values()):
            e.set()
        self.http.shutdown()
        self.http.server_close()
        self.thread.join()


def strict(body):
    eq(body["store"], False, "stateless Responses")
    eq(body["stream"], True, "streaming Responses")
    eq(body["include"], ["reasoning.encrypted_content"], "replay include")
    defs = {tool["name"]: tool for tool in body["tools"]}
    eq(set(defs), {"codemode", "codemode_wait"}, "strict tool names")
    for name, required in [("codemode", ["code", "label"]), ("codemode_wait", ["trigger_code"])]:
        tool = defs[name]
        p = tool["parameters"]
        eq(
            (tool["strict"], p["type"], p["additionalProperties"], p["required"], set(p["properties"])),
            (True, "object", False, required, set(required)),
            "strict schema for " + name,
        )
        optional = p["properties"][required[-1]]
        eq(optional["anyOf"], [{"type": "string"}, {"type": "null"}], "nullable optional property")
    eq(defs["codemode"]["parameters"]["properties"]["code"]["type"], "string", "required code type")


def turn(d, sid, steps, anthropic=False, prompt="benchmark input", callback=None, configure=None):
    mock = d.env.mock
    mock.plan(steps, anthropic)
    if configure:
        configure(mock)
    with contextlib.closing(sse(d, sid)) as stream:
        eq(next(stream)[0], "ready", "SSE subscription barrier")
        before = clock()
        mid = enqueue(d, sid, prompt)
        start = clock()
        response = d.api("PUT", f"/sessions/{sid}/run", {})
        ack = clock()
        eq(response["status"], "running", "resume acknowledged")
        if callback:
            callback(mock)
        saved = []
        receipt_times = {}
        states = []
        for kind, data in stream:
            at = clock()
            if kind == "item.saved":
                row = json.loads(data)
                saved.append(row)
                if row["kind"] == "function_call_output":
                    receipt_times[row["payload"]["call_id"]] = at
            elif kind == "session.status":
                state = json.loads(data)
                states.append(state["status"])
                check(state["status"] != "paused", f"agent paused: {state['reason']} {mock.errors}")
                if state["status"] == "idle":
                    break
            elif kind == "stream.resync":
                raise AssertionError("lost turn SSE events")
        end = clock()
    eq(states, ["running", "idle"], "turn status transitions")
    eq(mock.errors, [], "upstream contract")
    records = mock.records
    eq(len(records), len(steps), "upstream step count")
    answers = [r["payload"]["content"][0]["text"] for r in saved if r["kind"] == "assistant_message"]
    eq(answers[-1:], steps[-1:], "persisted answer notice")
    tail = d.get(f"/sessions/{sid}/context?tail=true&limit=1")
    eq(tail[0]["payload"]["content"][0]["text"], steps[-1], "durable answer")
    ids = sorted({row["llm_call_id"] for row in saved if row["llm_call_id"]})
    eq(len(ids), len(steps), "distinct LLM call IDs")
    calls = d.get("/calls?ids=" + ",".join(ids))
    eq(len(calls), len(steps), "durable call count")
    cost = ANTH_COST if anthropic else OPEN_COST
    expected_usage = ANTH_USAGE if anthropic else OPEN_USAGE
    for i, (c, r) in enumerate(zip(calls, records)):
        eq(
            (
                c["id"],
                c["session_id"],
                c["status"],
                c["upstream_response_id"],
                c["cost_nano_usd"],
                c["cache_saved_nano_usd"],
                c["raw_usage"],
                c["retry_count"],
            ),
            (ids[i], sid, "succeeded", f"response_{i}", cost, 20000, expected_usage, 0),
            "exact call settlement",
        )
        eq(c["request_bytes"], len(r["raw"]), "wire byte count")
        if not anthropic:
            strict(json.loads(r["raw"]))
    outputs = [r["payload"] for r in saved if r["kind"] == "function_call_output"]
    expected_ids = [
        f"b{i}_{j}" for i, step in enumerate(steps) if isinstance(step, list) for j in range(len(step))
    ]
    eq(sorted(r["call_id"] for r in outputs), sorted(expected_ids), "one receipt per tool invocation")
    # Step i owns response i, tool execution and durable writes through arrival of request i+1.
    boundaries = [r["received"] for r in records] + [end]
    return dict(
        total=ms(start, end),
        with_enqueue=ms(before, end),
        resume=ms(start, ack),
        to_upstream=ms(start, records[0]["received"]),
        steps=[ms(a, b) for a, b in zip(boundaries, boundaries[1:])],
        records=records,
        outputs={r["call_id"]: r["output"] for r in outputs},
        receipt_times=receipt_times,
        calls=calls,
        saved=saved,
        mid=mid,
    )
