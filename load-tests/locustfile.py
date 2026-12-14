import os
import random
from datetime import datetime, timezone

from locust import FastHttpUser, task, constant_throughput


class SmartMetricsUser(FastHttpUser):

    wait_time = constant_throughput(
        float(os.getenv("REQUESTS_PER_USER", "5"))
    )

    connection_timeout = 5.0
    network_timeout = 10.0

    @task(8)
    def ingest_metric(self):
        cpu = random.uniform(48.0, 52.0)
        rps = random.uniform(980.0, 1020.0)

        if random.random() < 0.05:
            cpu = random.uniform(90.0, 99.0)
            rps = random.uniform(2800.0, 3200.0)

        payload = {
            "timestamp": datetime.now(
                timezone.utc
            ).isoformat(),
            "cpu": round(cpu, 2),
            "rps": round(rps, 2),
        }

        with self.client.post(
            "/ingest",
            json=payload,
            name="POST /ingest",
            catch_response=True,
        ) as response:
            if response.status_code != 200:
                response.failure(
                    f"HTTP {response.status_code}"
                )

    @task(2)
    def analyze_metric(self):
        with self.client.get(
            "/analyze",
            name="GET /analyze",
            catch_response=True,
        ) as response:
            if response.status_code != 200:
                response.failure(
                    f"HTTP {response.status_code}"
                )
