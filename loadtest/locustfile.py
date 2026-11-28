"""Interactive load test. Watch Grafana (localhost:3001) while it runs.

    pip install locust==2.32.4
    locust -f loadtest/locustfile.py --host http://localhost:8088
"""

import random

from locust import HttpUser, between, task

TOPICS = [
    "load balancer", "consistent hashing", "sharding", "read replica", "circuit breaker",
    "token bucket", "message queue", "vector database", "kv cache", "continuous batching",
]
TEMPLATES = ["What is {t}?", "Explain {t}", "Describe {t} briefly"]
COMPLEX = [
    "Design a URL shortener for 100M users",
    "Compare Kafka and RabbitMQ trade-offs",
    "Design the architecture of a ride-sharing backend",
]
QUESTIONS = [
    "How does continuous batching improve throughput?",
    "What is a cache stampede and how is it prevented?",
    "How do consumer groups work in a message queue?",
]


class ApiUser(HttpUser):
    wait_time = between(0.2, 1.0)

    def on_start(self):
        self.client.headers["x-api-key"] = f"locust-{random.randint(0, 50)}"

    @task(6)
    def simple_chat(self):
        prompt = random.choice(TEMPLATES).format(t=random.choice(TOPICS))
        self.client.post("/v1/chat", json={"prompt": prompt, "max_tokens": 48}, name="/v1/chat simple")

    @task(2)
    def complex_chat(self):
        self.client.post("/v1/chat", json={"prompt": random.choice(COMPLEX), "max_tokens": 96},
                         name="/v1/chat complex")

    @task(2)
    def rag(self):
        self.client.post("/v1/rag", json={"question": random.choice(QUESTIONS), "top_k": 3})

    @task(1)
    def streaming(self):
        with self.client.post("/v1/chat", json={"prompt": "stream a short answer", "max_tokens": 32,
                                                "stream": True}, stream=True, name="/v1/chat stream") as r:
            for _ in r.iter_lines():
                pass
