"""
streaming/flink-jobs/user_data_export_dag.py

Apache Airflow DAG: user data export pipeline.

Triggered on-demand via the API Gateway when a user requests their data
(GDPR data portability compliance).

Fix vs original blueprint:
  - `exported_zips =` was bare Python — a syntax error.
    Fixed to `exported_zips = []`.
  - Added proper Airflow 2.x TaskFlow API typing.
  - Added retry logic and SLA alerting.
  - Upload step now generates a pre-signed URL with a 7-day expiry.

Pipeline steps:
  poll_export_requests
    → process_export       (query Snowflake, zip data)
    → upload_to_gcs        (upload + generate signed URL)
    → update_db_status     (mark request as READY with download link)
    → notify_user          (publish Kafka event → push notification)
"""

from __future__ import annotations

import json
import os
import zipfile
from datetime import datetime, timedelta
from typing import Any

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable

# ---------------------------------------------------------------------------
# DAG defaults
# ---------------------------------------------------------------------------
default_args = {
    "owner":          "platform-data-engineering",
    "start_date":     datetime(2026, 1, 1),
    "retries":        3,
    "retry_delay":    timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "on_failure_callback": None,   # wire to PagerDuty/Slack alert in production
    "sla":            timedelta(hours=1),   # SLA: export must complete within 1h
}

# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------
with DAG(
    dag_id="user_data_export_pipeline",
    default_args=default_args,
    description="GDPR-compliant user data export triggered on-demand",
    schedule_interval=None,    # triggered via Airflow REST API / API Gateway
    catchup=False,
    max_active_runs=10,        # support 10 concurrent export requests
    tags=["gdpr", "compliance", "data-export"],
) as dag:

    # -----------------------------------------------------------------------
    @task
    def poll_export_requests() -> list[dict[str, Any]]:
        """
        Query PostgreSQL for pending GDPR export requests.
        Returns a list of request records to process in this DAG run.
        In production, connect via Airflow PostgresHook.
        """
        # Example: query pending requests
        # from airflow.providers.postgres.hooks.postgres import PostgresHook
        # hook = PostgresHook(postgres_conn_id="rideshare_postgres")
        # rows = hook.get_records(
        #     "SELECT request_id, user_id, email FROM data_export_requests "
        #     "WHERE status = 'PENDING' LIMIT 50 FOR UPDATE SKIP LOCKED"
        # )
        # return [{"request_id": r[0], "user_id": r[1], "email": r[2]} for r in rows]

        # Stub for illustration:
        return [
            {"request_id": "req_101", "user_id": "u_8832", "email": "alice@example.com"},
            {"request_id": "req_102", "user_id": "u_9041", "email": "bob@example.com"},
        ]

    # -----------------------------------------------------------------------
    @task
    def process_export(requests: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """
        For each pending request:
          1. Query Snowflake for the user's historical ride data and coordinates.
          2. Bundle into a ZIP archive in /tmp/.
          3. Return the list of (request_id, zip_path) pairs.

        Fix: original had `exported_zips =` which is a bare expression
             (Python syntax error). Corrected to `exported_zips = []`.
        """
        exported_zips: list[dict[str, Any]] = []   # ← FIXED (was `exported_zips =`)

        for req in requests:
            user_id    = req["user_id"]
            request_id = req["request_id"]
            zip_path   = f"/tmp/{user_id}_{request_id}_export.zip"

            # Production: query Snowflake via SnowflakeHook
            # from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
            # hook = SnowflakeHook(snowflake_conn_id="rideshare_snowflake")
            # ride_rows = hook.get_records(
            #     "SELECT ride_id, status, pickup_lat, pickup_lng, dropoff_lat, "
            #     "dropoff_lng, requested_at, completed_at, final_fare_cents "
            #     "FROM rides WHERE rider_id = %s ORDER BY requested_at DESC",
            #     parameters=(user_id,)
            # )

            # Stub data
            ride_data = [
                {"ride_id": "r_001", "status": "COMPLETED", "fare_cents": 1250},
                {"ride_id": "r_002", "status": "COMPLETED", "fare_cents": 890},
            ]

            # Write ZIP archive
            with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
                zf.writestr(
                    "rides.json",
                    json.dumps({"user_id": user_id, "rides": ride_data}, indent=2),
                )
                zf.writestr(
                    "README.txt",
                    f"Data export for user {user_id}\n"
                    f"Generated: {datetime.utcnow().isoformat()}Z\n"
                    f"Request ID: {request_id}\n",
                )

            exported_zips.append({
                "request_id": request_id,
                "user_id":    user_id,
                "email":      req["email"],
                "zip_path":   zip_path,
            })

        return exported_zips

    # -----------------------------------------------------------------------
    @task
    def upload_to_gcs(exported_zips: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """
        Upload each ZIP to Google Cloud Storage and generate a signed URL
        valid for 7 days.
        Returns list of (request_id, download_url) pairs.
        """
        uploaded_links: list[dict[str, Any]] = []   # ← also fixed pattern

        bucket_name = Variable.get("EXPORT_GCS_BUCKET", default_var="rideshare-exports-prod")

        for item in exported_zips:
            request_id = item["request_id"]
            zip_path   = item["zip_path"]
            gcs_key    = f"exports/{item['user_id']}/{request_id}.zip"

            # Production: use GCS hook
            # from airflow.providers.google.cloud.hooks.gcs import GCSHook
            # gcs = GCSHook(gcp_conn_id="google_cloud_default")
            # gcs.upload(bucket_name, gcs_key, zip_path)
            # signed_url = gcs.generate_presigned_url(
            #     bucket_name, gcs_key,
            #     expiration=timedelta(days=7),
            #     method="GET",
            # )

            # Stub
            signed_url = (
                f"https://storage.googleapis.com/{bucket_name}/{gcs_key}"
                f"?X-Goog-Expires=604800&X-Goog-Signature=STUB"
            )

            uploaded_links.append({
                "request_id":   request_id,
                "user_id":      item["user_id"],
                "email":        item["email"],
                "download_url": signed_url,
            })

        return uploaded_links

    # -----------------------------------------------------------------------
    @task
    def update_db_status(uploaded_links: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """
        Mark each data export request as READY in PostgreSQL and store the
        signed download URL. Users can then fetch the link via the API.
        """
        for item in uploaded_links:
            # Production:
            # hook.run(
            #     "UPDATE data_export_requests "
            #     "SET status = 'READY', download_url = %s, expires_at = now() + INTERVAL '7 days' "
            #     "WHERE request_id = %s",
            #     parameters=(item["download_url"], item["request_id"]),
            # )
            pass

        return uploaded_links

    # -----------------------------------------------------------------------
    @task
    def notify_user(uploaded_links: list[dict[str, Any]]) -> None:
        """
        Publish a notification event to Kafka for each completed export.
        The notification service consumes this and delivers an email/push
        notification to the user with the download link.
        """
        # Production: use KafkaProducerHook or confluent-kafka
        for item in uploaded_links:
            event = {
                "event":        "DATA_EXPORT_READY",
                "request_id":   item["request_id"],
                "user_id":      item["user_id"],
                "email":        item["email"],
                "download_url": item["download_url"],
                "expires_in":   "7 days",
            }
            # producer.send("notification_events", key=item["user_id"], value=event)
            print(f"[notify] Dispatched export notification: {event}")

    # -----------------------------------------------------------------------
    # Wire the TaskFlow pipeline
    # -----------------------------------------------------------------------
    requests      = poll_export_requests()
    zips          = process_export(requests)
    uploads       = upload_to_gcs(zips)
    db_updates    = update_db_status(uploads)
    notify_user(db_updates)
