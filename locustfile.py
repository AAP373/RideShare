"""
simulation/locust/locustfile.py

High-scale load simulation for the ride-sharing platform.

Two actor populations:
  - SimulatedDriver: maintains a persistent WebSocket, streams location every 4s,
                     listens for incoming ride offers.
  - SimulatedRider:  issues REST booking requests with idempotency keys,
                     polls for ride status updates.

Run:
  locust -f locustfile.py \
    --headless \
    -u 5000 \           # total users (drivers + riders combined)
    -r 75 \             # spawn rate (users/second)
    --run-time 10m \
    --host https://api.rideshare-capstone.local

Scaling profiles (from architecture document):
  Profile         Drivers    Riders    Spawn   Target throughput
  ─────────────────────────────────────────────────────────────
  Baseline          1,500      500       15     375 pings/s
  Surge Peak       15,000    4,500       75   3,750 pings/s
  Extreme Stress   40,000   15,000      200  10,000 pings/s
"""

from __future__ import annotations

import json
import math
import random
import time
import uuid
from typing import Optional

from locust import HttpUser, between, events, task
from locust.env import Environment

# locust-plugins provides WebSocket user support via gevent-websocket
try:
    from locust_plugins.users.socketio import SocketIOUser  # type: ignore
    WS_AVAILABLE = True
except ImportError:
    WS_AVAILABLE = False
    import warnings
    warnings.warn("locust-plugins not installed — SimulatedDriver will be skipped")

# ---------------------------------------------------------------------------
# Geographic constants — New York City metropolitan area
# ---------------------------------------------------------------------------
NYC_LAT       =  40.7128
NYC_LNG       = -74.0060
CITY_RADIUS   =  0.045   # ~5 km radius in degrees (approx for this latitude)
EARTH_RADIUS  =  6_378_137.0

# ---------------------------------------------------------------------------
# Driver WebSocket simulation
# ---------------------------------------------------------------------------
if WS_AVAILABLE:
    class SimulatedDriver(SocketIOUser):
        """
        Simulates a driver mobile app:
          - Establishes a persistent WSS connection to the WebSocket manager.
          - Emits a GPS telemetry ping every 4 seconds on a random bearing.
          - Listens for inbound RIDE_OFFER messages and auto-accepts (for testing).
        """
        wait_time = between(3.8, 4.2)   # ping interval ≈ 4s
        host      = "wss://api.rideshare-capstone.local"

        def on_start(self) -> None:
            self.driver_id = str(uuid.uuid4())
            self.lat       = NYC_LAT + random.uniform(-CITY_RADIUS, CITY_RADIUS)
            self.lng       = NYC_LNG + random.uniform(-CITY_RADIUS, CITY_RADIUS)
            self.bearing   = random.uniform(0, 360)

            self.connect(
                f"/ws/driver?driver_id={self.driver_id}",
                headers={"Authorization": f"Bearer {self._mock_token()}"},
            )

            # Register offer listener
            self.on_message = self._handle_server_message

        @task
        def stream_telemetry(self) -> None:
            """
            Compute next position along current bearing, apply a small random
            turn, then emit the telemetry frame.
            """
            speed_mps = random.uniform(5.0, 15.0)   # 18–54 km/h
            dt        = 4.0                          # seconds
            distance  = speed_mps * dt               # metres travelled

            # Equirectangular position update
            d_lat = (distance * math.cos(math.radians(self.bearing))) / EARTH_RADIUS
            d_lng = (distance * math.sin(math.radians(self.bearing))) / (
                EARTH_RADIUS * math.cos(math.radians(self.lat))
            )

            self.lat     = self.lat + math.degrees(d_lat)
            self.lng     = self.lng + math.degrees(d_lng)
            self.bearing = (self.bearing + random.uniform(-15, 15)) % 360

            # Clamp to city bounds
            self.lat = max(NYC_LAT - CITY_RADIUS, min(NYC_LAT + CITY_RADIUS, self.lat))
            self.lng = max(NYC_LNG - CITY_RADIUS, min(NYC_LNG + CITY_RADIUS, self.lng))

            payload = {
                "driver_id":       self.driver_id,
                "timestamp":       int(time.time() * 1000),
                "latitude":        round(self.lat, 6),
                "longitude":       round(self.lng, 6),
                "speed_kph":       round(speed_mps * 3.6, 1),
                "bearing":         round(self.bearing, 1),
                "accuracy_metres": round(random.uniform(3.0, 12.0), 1),
            }
            self.send(json.dumps(payload), name="telemetry_ping")

        def _handle_server_message(self, message: str) -> None:
            """Auto-accept any ride offer received during load testing."""
            try:
                data = json.loads(message)
            except json.JSONDecodeError:
                return

            if data.get("type") == "RIDE_OFFER":
                # Simulate realistic 2–5 second human response time
                time.sleep(random.uniform(2.0, 5.0))
                self.send(json.dumps({
                    "type":    "OFFER_RESPONSE",
                    "ride_id": data["ride_id"],
                    "action":  "ACCEPT",
                }), name="offer_accept")

        @staticmethod
        def _mock_token() -> str:
            """In load tests, the gateway accepts a pre-shared test bearer token."""
            return "LOCUST_TEST_TOKEN"


# ---------------------------------------------------------------------------
# Rider HTTP simulation
# ---------------------------------------------------------------------------
class SimulatedRider(HttpUser):
    """
    Simulates a rider mobile app:
      - Submits ride booking requests with unique idempotency keys.
      - Polls for ride status (simulates app polling every 3 seconds).
      - Optionally cancels rides with a 5% probability.
    """
    wait_time = between(15, 45)   # riders request rides every 15–45s
    host      = "https://api.rideshare-capstone.local"

    def on_start(self) -> None:
        self.rider_id        = str(uuid.uuid4())
        self.active_ride_id: Optional[str] = None

    @task(weight=10)
    def request_ride(self) -> None:
        """Main task: book a ride from a random pickup to a random dropoff."""
        if self.active_ride_id:
            return   # don't book while a ride is in progress

        idempotency_key = str(uuid.uuid4())

        payload = {
            "rider_id":    self.rider_id,
            "pickup_lat":  round(NYC_LAT + random.uniform(-CITY_RADIUS, CITY_RADIUS), 6),
            "pickup_lng":  round(NYC_LNG + random.uniform(-CITY_RADIUS, CITY_RADIUS), 6),
            "dropoff_lat": round(NYC_LAT + random.uniform(-CITY_RADIUS, CITY_RADIUS), 6),
            "dropoff_lng": round(NYC_LNG + random.uniform(-CITY_RADIUS, CITY_RADIUS), 6),
            "vehicle_type": random.choice(["economy", "standard", "premium"]),
        }

        with self.client.post(
            "/api/v1/rides",
            json=payload,
            headers={
                "Content-Type":        "application/json",
                "X-Idempotency-Key":   idempotency_key,
                "Authorization":       "Bearer LOCUST_TEST_TOKEN",
            },
            catch_response=True,
            name="POST /api/v1/rides",
        ) as resp:
            if resp.status_code == 201:
                self.active_ride_id = resp.json().get("ride_id")
                resp.success()
            elif resp.status_code == 409:
                # Duplicate idempotency key — expected in retry scenarios
                resp.success()
            else:
                resp.failure(f"Unexpected status {resp.status_code}")

    @task(weight=3)
    def poll_ride_status(self) -> None:
        """Simulate the app polling for ride status updates."""
        if not self.active_ride_id:
            return

        with self.client.get(
            f"/api/v1/rides/{self.active_ride_id}",
            headers={"Authorization": "Bearer LOCUST_TEST_TOKEN"},
            catch_response=True,
            name="GET /api/v1/rides/{id}",
        ) as resp:
            if resp.status_code == 200:
                status = resp.json().get("status")
                if status in ("COMPLETED", "CANCELLED"):
                    self.active_ride_id = None  # ride over
                resp.success()
            else:
                resp.failure(f"Status poll failed: {resp.status_code}")

    @task(weight=1)
    def cancel_ride(self) -> None:
        """5% of riders cancel an in-progress ride (simulates real-world churn)."""
        if not self.active_ride_id or random.random() > 0.05:
            return

        with self.client.delete(
            f"/api/v1/rides/{self.active_ride_id}",
            headers={"Authorization": "Bearer LOCUST_TEST_TOKEN"},
            catch_response=True,
            name="DELETE /api/v1/rides/{id}",
        ) as resp:
            if resp.status_code in (200, 204, 409):
                self.active_ride_id = None
                resp.success()
            else:
                resp.failure(f"Cancel failed: {resp.status_code}")


# ---------------------------------------------------------------------------
# Custom Locust event hooks for extended metrics
# ---------------------------------------------------------------------------
@events.request.add_listener
def on_request(request_type, name, response_time, response_length,
               exception, context, **kwargs):
    """
    Custom hook: log P99 breaches to a separate file for post-run analysis.
    In production, wire this to a Prometheus pushgateway instead.
    """
    if response_time and response_time > 500:
        pass  # would log to slow-request log in production


@events.test_start.add_listener
def on_test_start(environment: Environment, **kwargs):
    print(f"\n{'='*60}")
    print("Ride-Sharing Platform Load Test Started")
    print(f"Target: {environment.host}")
    print(f"{'='*60}\n")


@events.test_stop.add_listener
def on_test_stop(environment: Environment, **kwargs):
    stats = environment.runner.stats
    print(f"\n{'='*60}")
    print("Load Test Complete — Summary")
    print(f"  Total requests : {stats.total.num_requests:,}")
    print(f"  Total failures : {stats.total.num_failures:,}")
    print(f"  Median latency : {stats.total.median_response_time:.1f} ms")
    print(f"  P95 latency    : {stats.total.get_response_time_percentile(0.95):.1f} ms")
    print(f"  P99 latency    : {stats.total.get_response_time_percentile(0.99):.1f} ms")
    print(f"  Failure rate   : {stats.total.fail_ratio * 100:.2f}%")
    print(f"{'='*60}\n")
