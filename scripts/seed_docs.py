"""Load a small system-design knowledge base through the async ingestion API.

Usage: python scripts/seed_docs.py [--base-url http://localhost:8088]
Standard library only.
"""

from __future__ import annotations

import argparse
import json
import time
import urllib.request

DOCS = {
    "Load Balancing": """
A load balancer distributes incoming requests across a pool of servers so no single
server becomes a bottleneck. Round robin sends each request to the next server in turn
and works well when requests cost about the same. Least connections sends each request
to the server with the fewest in-flight requests, which is better when request duration
varies widely, as it does for LLM inference where one request can take 50 ms and another
20 seconds. Layer 4 load balancers route on IP and port; layer 7 load balancers understand
HTTP and can route on path, headers or cookies. Health checks remove failed servers from
rotation. Sticky sessions pin a client to one server but hurt even distribution, so
stateless application servers with shared state in Redis or a database are preferred.
""",
    "Caching Strategies": """
Caching stores the results of expensive work so repeated requests are served from memory.
Cache-aside means the application checks the cache first and on a miss reads the database
and populates the cache. Write-through writes to the cache and the database together.
Every cache needs an eviction policy such as LRU and a TTL to bound staleness. A cache
stampede happens when a popular key expires and thousands of requests miss at once and
all hit the backend; request coalescing (single-flight) lets one request recompute the
value while the others wait for its result. For LLM applications a semantic cache matches
prompts by embedding similarity rather than exact text, so paraphrased questions reuse an
answer. The similarity threshold trades hit rate against the risk of returning a wrong answer.
""",
    "Database Replication and Sharding": """
Replication copies data from a primary database to read replicas. Writes go to the primary
and reads can be spread across replicas, which scales read-heavy workloads, but asynchronous
replication introduces replication lag so a user may not immediately read their own write.
Sharding partitions data across multiple databases by a shard key so each shard holds a
subset of rows and handles a subset of writes. Naive modulo sharding remaps almost every key
when a shard is added. Consistent hashing places shards and keys on a hash ring with virtual
nodes so adding a shard moves only about one over N of the keys. A bad shard key creates hot
shards; choose keys with high cardinality and even access patterns.
""",
    "Rate Limiting": """
Rate limiting protects services from abuse and overload by capping how many requests a client
may make. The token bucket algorithm refills tokens at a steady rate up to a burst capacity and
each request spends a token, allowing short bursts while enforcing an average rate. The sliding
window log is exact but stores every timestamp. In a distributed system with many gateway replicas
the counters must live in shared storage such as Redis, and the read-modify-write must be atomic,
which a Lua script provides. Rejected requests should receive HTTP 429 with a Retry-After header.
For LLM APIs, limits are often expressed in tokens per minute as well as requests per minute because
request cost varies with prompt and output length.
""",
    "Circuit Breakers and Graceful Degradation": """
A circuit breaker stops calling a dependency that is failing so the dependency can recover and the
caller does not waste threads and time on doomed requests. In the closed state calls pass through and
failures are counted. After a threshold of consecutive failures the breaker opens and calls fail fast.
After a recovery timeout the breaker becomes half-open and lets a small number of probe requests
through; success closes it and failure opens it again. Graceful degradation means serving a reduced
experience instead of an error, for example falling back from a large language model to a smaller and
cheaper model, serving a cached answer, or disabling a non-critical feature. Degraded responses should
be labelled and should not be cached as if they were full-quality answers.
""",
    "Message Queues and Async Processing": """
Message queues decouple producers from consumers so slow work happens in the background and traffic
spikes are absorbed by the queue instead of overwhelming downstream services. Kafka, SQS, RabbitMQ and
Redis Streams are common choices. Consumer groups let several workers share a stream so each message is
processed by one worker. At-least-once delivery means a message is acknowledged only after processing
succeeds, so a crash causes redelivery; consumers must therefore be idempotent, for example by using a
unique job id. Messages that fail repeatedly are moved to a dead-letter queue for inspection rather than
retried forever. The API returns 202 Accepted with a job id that clients poll for status.
""",
    "LLM Inference Serving": """
Serving large language models is dominated by GPU memory bandwidth. Generation has two phases. Prefill
processes the whole prompt in parallel and determines time to first token. Decode generates one token per
step for every sequence in the batch and determines time per output token. Because each decode step must
read all model weights, batching many sequences together greatly increases tokens per second. Static
batching waits for the longest sequence in a batch to finish, wasting GPU slots. Continuous batching, also
called iteration-level scheduling and used by vLLM and TGI, lets finished sequences leave and new sequences
join after every step. Each sequence stores attention keys and values in the KV cache, and KV-cache memory,
not compute, usually limits how many requests can run concurrently. PagedAttention reduces KV-cache waste.
""",
    "Retrieval Augmented Generation": """
Retrieval augmented generation grounds a language model in private or fresh data. Documents are split into
overlapping chunks, each chunk is converted into an embedding vector, and the vectors are stored in a vector
database such as pgvector, Pinecone or Milvus. At query time the question is embedded and an approximate
nearest neighbour search, for example with an HNSW index, returns the most similar chunks, which are placed in
the prompt as context. Chunk size trades precision against context. Retrieval quality is measured with recall
at k, and answers should cite their sources. Ingestion is usually asynchronous because embedding large documents
is slow, and re-ingestion must be idempotent so retries do not create duplicate chunks.
""",
    "Model Routing and Cost Optimization": """
Model routing sends each request to the cheapest model that can answer it well. Simple factual questions and
short rewrites go to a small fast model, while multi-step reasoning, system design and code generation go to a
large model. A router can be a heuristic based on prompt length and keywords or a trained classifier. Because a
large model can cost ten to fifty times more per token, routing most traffic to a small model and caching repeated
answers are the two biggest levers for reducing LLM spend. Teams track cost per request, tokens per request and the
share of traffic served by each model, and they set budgets and alerts on estimated spend.
""",
}


def post(url: str, payload: dict) -> dict:
    req = urllib.request.Request(
        url, data=json.dumps(payload).encode(), headers={"content-type": "application/json"}
    )
    with urllib.request.urlopen(req, timeout=10) as r:
        return json.loads(r.read())


def get(url: str) -> dict:
    with urllib.request.urlopen(url, timeout=10) as r:
        return json.loads(r.read())


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://localhost:8088")
    args = parser.parse_args()

    jobs = {}
    for title, text in DOCS.items():
        resp = post(f"{args.base_url}/v1/documents", {"title": title, "text": " ".join(text.split())})
        jobs[resp["job_id"]] = title
        print(f"queued   {title:<45} job={resp['job_id']}")

    deadline = time.time() + 60
    pending = set(jobs)
    while pending and time.time() < deadline:
        for job_id in list(pending):
            status = get(f"{args.base_url}/v1/jobs/{job_id}")
            if status["status"] in ("done", "failed"):
                pending.discard(job_id)
                print(f"{status['status']:<8} {jobs[job_id]:<45} chunks={status.get('chunks', '-')} "
                      f"worker={status.get('worker', '-')}")
        time.sleep(0.3)
    if pending:
        raise SystemExit(f"{len(pending)} jobs did not finish in time")


if __name__ == "__main__":
    main()
