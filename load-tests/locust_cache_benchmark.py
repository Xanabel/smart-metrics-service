import os

from locust import FastHttpUser, task, constant_throughput


CACHE_MODE = os.getenv("CACHE_MODE", "on")

if CACHE_MODE not in ("on", "off"):
    raise ValueError("CACHE_MODE must be on or off")

EXPECTED_HEADER = (
    "HIT" if CACHE_MODE == "on" else "BYPASS"
)

EXPECTED_SEQUENCE = int(
    os.environ["EXPECTED_SEQUENCE"]
)


class CacheBenchmarkUser(FastHttpUser):

    wait_time = constant_throughput(
        float(os.getenv("REQUESTS_PER_USER", "5"))
    )

    connection_timeout = 5.0
    network_timeout = 10.0

    @task
    def analyze_metric(self):
        with self.client.get(
            f"/analyze?cache={CACHE_MODE}",
            name=f"GET /analyze [{EXPECTED_HEADER}]",
            catch_response=True,
        ) as response:

            if response.status_code != 200:
                response.failure(
                    f"HTTP {response.status_code}"
                )
                return

            actual_header = response.headers.get(
                "X-Cache", ""
            )

            if actual_header != EXPECTED_HEADER:
                response.failure(
                    f"Unexpected X-Cache: {actual_header}"
                )
                return

            try:
                result = response.json()
            except ValueError:
                response.failure("Invalid JSON response")
                return

            if result.get("sequence") != EXPECTED_SEQUENCE:
                response.failure("Unexpected sequence")
                return

            if result.get("window_size") != 50:
                response.failure("Invalid window size")
                return

            if result.get("window_ready") is not True:
                response.failure("Window is not ready")
                return

            response.success()
