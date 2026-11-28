"""End-to-end checks against a running stack (used by CI). Standard library only."""

from __future__ import annotations

import json
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8088"


def call(method: str, path: str, body: dict | None = None, headers: dict | None = None):
    req = urllib.request.Request(
        BASE + path, method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"content-type": "application/json", **(headers or {})},
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            raw = r.read().decode()
            return r.status, dict(r.headers), raw
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), e.read().decode()


def check(name: str, cond: bool, detail: str = "") -> None:
    print(f"{'PASS' if cond else 'FAIL'}  {name} {detail}")
    if not cond:
        sys.exit(1)


def main() -> None:
    status, _, body = call("GET", "/healthz")
    check("gateway healthy", status == 200, body)

    key = {"x-api-key": f"smoke-{time.time_ns()}"}
    prompt = f"What is a write ahead log {time.time_ns()}?"
    s1, h1, b1 = call("POST", "/v1/chat", {"prompt": prompt, "max_tokens": 8}, key)
    # With real embeddings the number doesn't change the meaning, so an earlier
    # run's answer may legitimately come back as a semantic hit.
    check("chat answered (miss or semantic hit)",
          s1 == 200 and json.loads(b1)["cache"] in ("miss", "semantic"), b1[:120])
    check("routed to small", json.loads(b1)["model"] == "small")
    check("rate-limit header", "x-ratelimit-remaining" in {k.lower() for k in h1})
    time.sleep(0.3)  # cache write is async
    s2, _, b2 = call("POST", "/v1/chat", {"prompt": prompt.upper(), "max_tokens": 8}, key)
    check("exact cache hit on normalised prompt", s2 == 200 and json.loads(b2)["cache"] == "exact", b2[:120])

    s3, _, b3 = call("POST", "/v1/chat", {"prompt": "Design a news feed system", "max_tokens": 8}, key)
    check("complex prompt routed to large", s3 == 200 and json.loads(b3)["model"] == "large", b3[:120])

    s4, _, b4 = call("POST", "/v1/chat", {"prompt": "stream test words", "max_tokens": 3, "stream": True}, key)
    events = [line for line in b4.splitlines() if line.startswith("data: ")]
    parsed = [json.loads(e[6:]) for e in events[:-1]] if events else []
    check("streaming SSE (meta, tokens, done, [DONE])",
          s4 == 200 and events[-1] == "data: [DONE]" and "meta" in parsed[0]
          and any("token" in p for p in parsed) and parsed[-1].get("done") is True, str(len(events)))

    doc_text = ("Raft is a consensus algorithm that elects a leader which replicates a log to followers. " * 30)
    s5, _, b5 = call("POST", "/v1/documents", {"title": "Raft", "text": doc_text}, key)
    check("document accepted (202)", s5 == 202, b5)
    job_id = json.loads(b5)["job_id"]
    deadline = time.time() + 30
    job = {}
    while time.time() < deadline:
        job = json.loads(call("GET", f"/v1/jobs/{job_id}")[2])
        if job["status"] in ("done", "failed"):
            break
        time.sleep(0.3)
    check("async ingestion completed", job.get("status") == "done", str(job))

    s6, _, b6 = call("POST", "/v1/rag", {"question": "How does Raft elect a leader?", "top_k": 2}, key)
    rag = json.loads(b6)
    check("rag retrieves the ingested doc", s6 == 200 and rag["sources"][0]["title"] == "Raft", b6[:200])

    # Concurrent burst well beyond capacity (burst 100 + 50/s refill), so the
    # result doesn't depend on how fast the machine is.
    burst_key = {"x-api-key": f"burst-{time.time_ns()}"}
    with ThreadPoolExecutor(max_workers=50) as pool:
        codes = list(pool.map(
            lambda _: call("POST", "/v1/chat", {"prompt": prompt, "max_tokens": 8}, burst_key)[0], range(300)
        ))
    check("rate limiter returns 429 past the burst", codes.count(429) > 0, f"429s={codes.count(429)}")

    # ---- priority tiers + distributed tracing
    s7, h7, _ = call("POST", "/v1/chat", {"prompt": "What is a reverse proxy?", "max_tokens": 8},
                     {"x-api-key": "paid-smoke"})
    headers = {k.lower(): v for k, v in h7.items()}
    check("paid key recognised as paid tier", s7 == 200 and headers.get("x-tier") == "paid", str(headers.get("x-tier")))
    trace_id = headers.get("x-trace-id")
    check("response carries a trace id", bool(trace_id), str(trace_id))
    if trace_id and call("GET", "/jaeger/api/services")[0] == 200:
        spans = []
        for _ in range(10):  # spans are exported in batches
            time.sleep(0.5)
            st, _, tb = call("GET", f"/jaeger/api/traces/{trace_id}")
            if st == 200:
                spans = json.loads(tb)["data"][0]["spans"]
                if any(sp["operationName"] == "cache lookup" for sp in spans):
                    break
        names = {sp["operationName"] for sp in spans}
        check("trace has gateway spans in Jaeger", {"rate limit", "cache lookup"} <= names, str(sorted(names))[:120])
        doc = {"title": "Trace test", "text": "Tracing crosses queues. " * 20}
        _, dh, _ = call("POST", "/v1/documents", doc, key)
        doc_trace = {k.lower(): v for k, v in dh.items()}.get("x-trace-id")
        worker_spans = []
        for _ in range(16):
            time.sleep(0.5)
            st, _, tb = call("GET", f"/jaeger/api/traces/{doc_trace}")
            if st == 200:
                data = json.loads(tb)["data"][0]
                service = lambda sp: data["processes"][sp["processID"]]["serviceName"]  # noqa: E731
                worker_spans = [sp for sp in data["spans"] if service(sp) == "worker"]
                if worker_spans:
                    break
        check("ingestion trace continues into the worker (across the queue)",
              bool(worker_spans), str(len(worker_spans)))

    print("\nall smoke checks passed")


if __name__ == "__main__":
    main()
