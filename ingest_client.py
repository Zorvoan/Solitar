#!/usr/bin/env python3
"""
Example client for the Datapoint ingestion API.

The client talks ONLY to the HTTPS API (POST /api/v1/ingest) using a bearer
token. It has no database driver, no database credentials and no way to read,
change or delete stored data: the token only permits submitting new records.

Configuration comes from environment variables (optionally loaded from a .env
file next to this script, see .env.example):

    INGEST_API_URL      Full URL of the ingest endpoint, e.g. https://dash.example.com/api/v1/ingest
    INGEST_API_TOKEN    API token issued in the dashboard (Administration -> API clients)
    INGEST_SOURCE       Source name sent with every record (default: python_client_01)
    INGEST_TIMEOUT      Seconds to wait for connect/read (default: 10)
    INGEST_MAX_RETRIES  Retries after the first attempt for transient failures (default: 5)
    INGEST_CA_BUNDLE    Optional path to a CA bundle for private/self-signed certificates

Examples:

    python ingest_client.py                                  # send one sample reading
    python ingest_client.py --data '{"temperature": 21.3}'   # send custom JSON data
    python ingest_client.py --count 10 --interval 5          # send 10 readings, 5 s apart
    python ingest_client.py --event-id r-1 --timestamp 2026-12-08T10:00:00Z   # idempotent single send
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import random
import sys
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import requests

log = logging.getLogger("ingest_client")

# Status codes worth retrying: the request may succeed later without changes.
RETRYABLE_STATUS = {408, 425, 429, 500, 502, 503, 504}
MAX_BACKOFF_SECONDS = 10.0


class ConfigError(Exception):
    """Missing or invalid configuration."""


class IngestError(Exception):
    """The API rejected the record, or it could not be delivered."""

    def __init__(self, message: str, status: int | None = None, code: str | None = None):
        super().__init__(message)
        self.status = status
        self.code = code


@dataclass(frozen=True)
class Config:
    url: str
    token: str
    source: str
    timeout: float
    max_retries: int
    verify: bool | str

    @classmethod
    def from_env(cls) -> "Config":
        url = os.environ.get("INGEST_API_URL", "").strip()
        token = os.environ.get("INGEST_API_TOKEN", "").strip()

        if not url:
            raise ConfigError("INGEST_API_URL is not set.")
        if not token:
            raise ConfigError("INGEST_API_TOKEN is not set.")

        parsed = urlparse(url)
        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            raise ConfigError(f"INGEST_API_URL is not a valid http(s) URL: {url!r}")
        if parsed.scheme == "http" and parsed.hostname not in ("localhost", "127.0.0.1", "::1"):
            # Sending a bearer token over plain HTTP exposes it to anyone on the network.
            raise ConfigError("Refusing to send the API token over plain HTTP to a non-local host. Use https://.")

        try:
            timeout = float(os.environ.get("INGEST_TIMEOUT", "2"))
            max_retries = int(os.environ.get("INGEST_MAX_RETRIES", "1"))
        except ValueError as exc:
            raise ConfigError(f"INGEST_TIMEOUT / INGEST_MAX_RETRIES must be numbers: {exc}") from exc

        ca_bundle = os.environ.get("INGEST_CA_BUNDLE", "").strip()

        return cls(
            url=url,
            token=token,
            source=os.environ.get("INGEST_SOURCE", "python_client_01").strip() or "python_client_01",
            timeout=max(1.0, timeout),
            max_retries=max(0, max_retries),
            verify=ca_bundle or True,
        )


class IngestClient:
    """Sends records to POST /api/v1/ingest with retries and exponential backoff."""

    def __init__(self, config: Config, session: requests.Session | None = None):
        self.config = config
        self.session = session or requests.Session()
        self.session.headers.update(
            {
                "Authorization": f"Bearer {config.token}",
                "Content-Type": "application/json",
                "Accept": "application/json",
                "User-Agent": "datapoint-python-client/1.0",
            }
        )

    def send(self, data: dict[str, Any], timestamp: datetime | None = None, event_id: str | None = None) -> dict[str, Any]:
        """
        Submit one record and return the API response body.

        The same event_id is reused for every retry of this record, so if a
        response is lost after the server stored the record, the retry is
        recognised as a duplicate instead of being stored twice.
        """
        if not isinstance(data, dict) or not data:
            raise ValueError("data must be a non-empty dict")

        timestamp = timestamp or datetime.now(timezone.utc)
        if timestamp.tzinfo is None:
            raise ValueError("timestamp must be timezone-aware")

        payload = {
            "source": self.config.source,
            "timestamp": timestamp.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "event_id": event_id or str(uuid.uuid4()),
            "data": data,
        }
        body = json.dumps(payload, allow_nan=False, separators=(",", ":"))

        attempts = self.config.max_retries + 1
        for attempt in range(1, attempts + 1):
            try:
                response = self.session.post(
                    self.config.url,
                    data=body.encode("utf-8"),
                    timeout=(min(self.config.timeout, 10.0), self.config.timeout),
                    verify=self.config.verify,
                    allow_redirects=False,  # never forward the token to another location
                )
            except requests.exceptions.SSLError as exc:
                # Certificate problems will not fix themselves; do not retry.
                raise IngestError(f"TLS/SSL error: {exc}") from exc
            except (requests.exceptions.ConnectionError, requests.exceptions.Timeout) as exc:
                if attempt == attempts:
                    raise IngestError(f"Could not reach the API after {attempts} attempts: {exc}") from exc
                delay = self._backoff(attempt)
                log.warning("Attempt %d/%d failed (%s). Retrying in %.1f s.", attempt, attempts, type(exc).__name__, delay)
                time.sleep(delay)
                continue

            if response.status_code in (200, 201):
                return self._json(response)

            error_code, message = self._error_details(response)

            if response.status_code in RETRYABLE_STATUS and attempt < attempts:
                delay = self._retry_after(response) or self._backoff(attempt)
                log.warning(
                    "Attempt %d/%d got HTTP %d (%s). Retrying in %.1f s.",
                    attempt, attempts, response.status_code, error_code or "error", delay,
                )
                time.sleep(delay)
                continue

            if 300 <= response.status_code < 400:
                message = f"Unexpected redirect to {response.headers.get('Location')!r}; check INGEST_API_URL (https?)."

            raise IngestError(message, status=response.status_code, code=error_code)

        raise IngestError("Retries exhausted.")  # pragma: no cover - loop always returns or raises

    @staticmethod
    def _backoff(attempt: int) -> float:
        """Exponential backoff with jitter: random(0.5, min(cap, 2^attempt)) seconds."""
        return random.uniform(0.5, min(MAX_BACKOFF_SECONDS, 2.0 ** attempt))

    @staticmethod
    def _retry_after(response: requests.Response) -> float | None:
        value = response.headers.get("Retry-After")
        if value and value.isdigit():
            return min(MAX_BACKOFF_SECONDS, float(value))
        return None

    @staticmethod
    def _json(response: requests.Response) -> dict[str, Any]:
        try:
            body = response.json()
        except ValueError:
            return {}
        return body if isinstance(body, dict) else {}

    def _error_details(self, response: requests.Response) -> tuple[str | None, str]:
        body = self._json(response)
        error = body.get("error") if isinstance(body.get("error"), dict) else {}
        code = error.get("code")
        message = error.get("message") or f"HTTP {response.status_code}"

        fields = (error.get("details") or {}).get("fields") if isinstance(error.get("details"), dict) else None
        if isinstance(fields, dict):
            problems = "; ".join(f"{name}: {' '.join(msgs)}" for name, msgs in fields.items())
            message = f"{message} {problems}"

        request_id = body.get("request_id") or response.headers.get("X-Request-Id")
        if request_id:
            message = f"{message} (request_id={request_id})"

        return code, message


def load_dotenv_file(path: Path) -> None:
    """Minimal .env loader (KEY=VALUE lines). Real environment variables win."""
    if not path.is_file():
        return
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key, value = key.strip(), value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        os.environ.setdefault(key, value)


def sample_reading() -> dict[str, Any]:
    """Example sensor reading. Replace with your real data source."""
    return {
        "temperature": round(random.uniform(18.0, 28.0), 1),
        "humidity": round(random.uniform(30.0, 70.0), 1),
        "status": "online",
        "value": random.randint(100, 200),
    }


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Send data to the Datapoint ingestion API.")
    parser.add_argument("--data", help="JSON object to send as 'data' (default: a sample sensor reading)")
    parser.add_argument("--event-id", help="Idempotency key for a single record (default: random UUID per record)")
    parser.add_argument("--timestamp", help="ISO 8601 timestamp with timezone for a single record (default: now)")
    parser.add_argument("--count", type=int, default=1, help="Number of records to send (default: 1)")
    parser.add_argument("--interval", type=float, default=5.0, help="Seconds between records when --count > 1")
    parser.add_argument("--env-file", default=str(Path(__file__).with_name(".env")), help="Optional .env file to load")
    parser.add_argument("-v", "--verbose", action="store_true", help="Verbose logging")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(sys.argv[1:] if argv is None else argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if not args.verbose:
        logging.getLogger("urllib3").setLevel(logging.WARNING)

    load_dotenv_file(Path(args.env_file))

    try:
        config = Config.from_env()
    except ConfigError as exc:
        print(f"Configuration error: {exc}", file=sys.stderr)
        return 2

    custom_data: dict[str, Any] | None = None
    if args.data:
        try:
            custom_data = json.loads(args.data)
        except json.JSONDecodeError as exc:
            print(f"--data is not valid JSON: {exc}", file=sys.stderr)
            return 2
        if not isinstance(custom_data, dict) or not custom_data:
            print("--data must be a non-empty JSON object, e.g. '{\"temperature\": 21.5}'", file=sys.stderr)
            return 2

    if (args.event_id or args.timestamp) and args.count > 1:
        print("--event-id and --timestamp can only be used with --count 1.", file=sys.stderr)
        return 2

    timestamp: datetime | None = None
    if args.timestamp:
        try:
            timestamp = datetime.fromisoformat(args.timestamp.replace("Z", "+00:00"))
        except ValueError:
            timestamp = None
        if timestamp is None or timestamp.tzinfo is None:
            print("--timestamp must be ISO 8601 with a timezone, e.g. 2026-12-08T12:00:00Z", file=sys.stderr)
            return 2

    client = IngestClient(config)
    failures = 0

    for i in range(max(1, args.count)):
        data = custom_data if custom_data is not None else sample_reading()
        try:
            result = client.send(data, timestamp=timestamp, event_id=args.event_id)
        except IngestError as exc:
            failures += 1
            label = " ".join(part for part in (f"HTTP {exc.status}" if exc.status else "", exc.code or "") if part)
            print(f"ERROR  {label + ': ' if label else ''}{exc}", file=sys.stderr)
            if exc.status in (401, 403):
                # Authentication/authorisation problems will not fix themselves.
                return 1
        else:
            state = "Stored" if result.get("status") == "created" else "Already stored (duplicate)"
            print(f"OK     {state}: id={result.get('id')} event_id={result.get('event_id')} received_at={result.get('received_at')}")

        if i < args.count - 1:
            time.sleep(max(0.0, args.interval))

    return 1 if failures else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        print("\nInterrupted.", file=sys.stderr)
        sys.exit(130)
