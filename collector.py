#!/usr/bin/env python3
"""Local Frigate GenAI collector.

Features:
- API polling for /api/events and /api/review (minimum guaranteed ingest path)
- Optional MQTT ingest when paho-mqtt is installed and MQTT is configured
- SQLite-backed dedup + checkpoints
- Sinks: stdout/file JSONL, Loki push API, Influx line protocol HTTP
- Safety-first defaults: DRY_RUN=true and no sink endpoints by default
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import logging
import os
import pathlib
import re
import signal
import sqlite3
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Any

try:
    import paho.mqtt.client as mqtt  # type: ignore

    PAHO_AVAILABLE = True
except Exception:  # noqa: BLE001
    mqtt = None
    PAHO_AVAILABLE = False


LOGGER = logging.getLogger("frigate_genai_collector")


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return str(raw).strip().lower() in {"1", "true", "yes", "y", "on"}


def _to_iso(ts: float | None) -> str | None:
    if ts is None:
        return None
    return dt.datetime.fromtimestamp(float(ts), tz=dt.timezone.utc).isoformat()


def _sanitize_tag(value: str) -> str:
    x = re.sub(r"[^a-zA-Z0-9_\-.]", "_", value.strip())
    return x or "unknown"


def _escape_influx_string(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"')


def _collect_strings(obj: Any, out: list[str], depth: int = 0, max_items: int = 300) -> None:
    if len(out) >= max_items or depth > 12:
        return
    if isinstance(obj, str):
        out.append(obj[:500])
        return
    if isinstance(obj, dict):
        for k, v in obj.items():
            out.append(str(k)[:200])
            _collect_strings(v, out, depth + 1, max_items)
            if len(out) >= max_items:
                break
        return
    if isinstance(obj, list):
        for it in obj:
            _collect_strings(it, out, depth + 1, max_items)
            if len(out) >= max_items:
                break


def _stable_payload_hash(payload: Any) -> str:
    stable = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(stable.encode("utf-8")).hexdigest()


def extract_litter_waste_status(payload: Any) -> str | None:
    """Extract litter_waste_status token from Frigate payload.

    Supports:
    - key form: litter_waste_status: dirty
    - token form: litter_waste_status=dirty
    - compact token form: litter_waste_status_dirty
    """

    def _from_tree(node: Any, depth: int = 0) -> str | None:
        if depth > 12:
            return None
        if isinstance(node, dict):
            for k, v in node.items():
                if str(k).strip().lower() == "litter_waste_status":
                    if isinstance(v, (str, int, float, bool)):
                        return str(v)
                nested = _from_tree(v, depth + 1)
                if nested:
                    return nested
        elif isinstance(node, list):
            for item in node:
                nested = _from_tree(item, depth + 1)
                if nested:
                    return nested
        return None

    direct = _from_tree(payload)
    if direct:
        return direct

    strings: list[str] = []
    _collect_strings(payload, strings)

    regexes = [
        re.compile(r"litter[_\s-]*waste[_\s-]*status\s*[:=]\s*([A-Za-z0-9_.-]+)", re.IGNORECASE),
        re.compile(r"litter[_\s-]*waste[_\s-]*status[_\s-]([A-Za-z0-9_.-]+)", re.IGNORECASE),
    ]
    for text in strings:
        for rx in regexes:
            m = rx.search(text)
            if m:
                return m.group(1)
    return None


def extract_identities(payload: Any) -> list[str]:
    """Extract identity-like names from payload without hardcoded person/cat names.

    Sources (best-effort):
    - explicit token forms, e.g. `cat_identity=alice`, `identity: bob`, `name=charlie`
    - structured identity fields, e.g. `sub_labels`, `cats`, `identities`, `names`
    - compact single-token `sub_label` values (e.g. "cat_a")
    """

    token_rx = re.compile(r"(?:cat_?identity|identity|name)\s*[:=]\s*([A-Za-z0-9_\-.]+)", re.IGNORECASE)

    def _clean(value: str) -> str | None:
        x = value.strip().strip("\"' ,.;:[](){}")
        if not x:
            return None
        if len(x) > 64:
            return None
        return x

    identities_map: dict[str, str] = {}

    def _add(value: str) -> None:
        cleaned = _clean(value)
        if not cleaned:
            return
        k = cleaned.lower()
        # Prefer a cased representation if we have one.
        if k not in identities_map or (identities_map[k].islower() and not cleaned.islower()):
            identities_map[k] = cleaned

    def _extract_from_value(key: str, value: Any) -> None:
        k = key.strip().lower()
        if isinstance(value, str):
            # explicit token capture from any string field
            for m in token_rx.finditer(value):
                _add(m.group(1))

            # structured identity fields may contain a direct short token
            if k in {"sub_label", "name"}:
                single = _clean(value)
                if single and re.fullmatch(r"[A-Za-z0-9_\-.]+", single):
                    _add(single)
            return

        if isinstance(value, list):
            if k in {"sub_labels", "cats", "identities", "names"}:
                for item in value:
                    if isinstance(item, str):
                        for m in token_rx.finditer(item):
                            _add(m.group(1))
                        direct = _clean(item)
                        if direct and re.fullmatch(r"[A-Za-z0-9_\-.]+", direct):
                            _add(direct)
            return

    def _walk(node: Any, depth: int = 0) -> None:
        if depth > 12:
            return
        if isinstance(node, dict):
            for key, val in node.items():
                _extract_from_value(str(key), val)
                _walk(val, depth + 1)
        elif isinstance(node, list):
            for item in node:
                _walk(item, depth + 1)

    _walk(payload)
    return sorted(identities_map.values(), key=str.lower)


def extract_cat_identities(payload: Any) -> list[str]:
    """Backward-compatible alias for older callers/tests."""
    return extract_identities(payload)


@dataclass
class Config:
    frigate_url: str = os.getenv("FRIGATE_URL", "http://127.0.0.1:5000")
    dry_run: bool = _env_bool("DRY_RUN", True)

    enable_api_poll: bool = _env_bool("ENABLE_API_POLL", True)
    poll_interval_sec: float = float(os.getenv("POLL_INTERVAL_SEC", "30"))
    lookback_sec: float = float(os.getenv("LOOKBACK_SEC", "600"))
    api_limit: int = int(os.getenv("API_LIMIT", "200"))
    checkpoint_overlap_sec: float = float(os.getenv("CHECKPOINT_OVERLAP_SEC", "2"))
    reconcile_window_sec: float = float(os.getenv("RECONCILE_WINDOW_SEC", "0"))

    enable_mqtt: bool = _env_bool("ENABLE_MQTT", False)
    mqtt_host: str | None = os.getenv("MQTT_HOST")
    mqtt_port: int = int(os.getenv("MQTT_PORT", "1883"))
    mqtt_username: str | None = os.getenv("MQTT_USERNAME")
    mqtt_password: str | None = os.getenv("MQTT_PASSWORD")
    mqtt_topics: str = os.getenv("MQTT_TOPICS", "frigate/events,frigate/reviews")

    sqlite_path: str = os.getenv("SQLITE_PATH", "./state/collector_state.db")

    output_stdout: bool = _env_bool("OUTPUT_STDOUT", True)
    output_file_path: str | None = os.getenv("OUTPUT_FILE_PATH")

    loki_url: str | None = os.getenv("LOKI_URL")
    loki_auth_header: str | None = os.getenv("LOKI_AUTH_HEADER")
    loki_tenant_id: str | None = os.getenv("LOKI_TENANT_ID")

    influx_url: str | None = os.getenv("INFLUX_URL")
    influx_token: str | None = os.getenv("INFLUX_TOKEN")

    log_level: str = os.getenv("LOG_LEVEL", "INFO")

    @classmethod
    def from_args(cls, args: argparse.Namespace) -> "Config":
        cfg = cls()

        if args.frigate_url:
            cfg.frigate_url = args.frigate_url
        if args.dry_run is not None:
            cfg.dry_run = args.dry_run
        if args.poll_interval_sec is not None:
            cfg.poll_interval_sec = args.poll_interval_sec
        if args.lookback_sec is not None:
            cfg.lookback_sec = args.lookback_sec
        if args.api_limit is not None:
            cfg.api_limit = args.api_limit
        if args.reconcile_window_sec is not None:
            cfg.reconcile_window_sec = args.reconcile_window_sec
        if args.sqlite_path:
            cfg.sqlite_path = args.sqlite_path
        if args.output_file_path is not None:
            cfg.output_file_path = args.output_file_path
        if args.no_stdout:
            cfg.output_stdout = False
        if args.loki_url is not None:
            cfg.loki_url = args.loki_url
        if args.influx_url is not None:
            cfg.influx_url = args.influx_url
        if args.enable_mqtt:
            cfg.enable_mqtt = True
        if args.disable_mqtt:
            cfg.enable_mqtt = False
        if args.mqtt_host is not None:
            cfg.mqtt_host = args.mqtt_host
        if args.log_level:
            cfg.log_level = args.log_level

        return cfg


class StateStore:
    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        pathlib.Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(db_path, check_same_thread=False)
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.lock = threading.Lock()
        self._init_schema()

    def _init_schema(self) -> None:
        with self.conn:
            self.conn.execute(
                """
                CREATE TABLE IF NOT EXISTS processed (
                    dedup_key TEXT PRIMARY KEY,
                    source TEXT NOT NULL,
                    raw_id TEXT,
                    event_time REAL,
                    seen_at REAL NOT NULL
                )
                """
            )
            self.conn.execute(
                """
                CREATE TABLE IF NOT EXISTS checkpoints (
                    name TEXT PRIMARY KEY,
                    value REAL NOT NULL,
                    updated_at REAL NOT NULL
                )
                """
            )
            self.conn.execute("CREATE INDEX IF NOT EXISTS idx_processed_seen_at ON processed(seen_at)")

    def is_processed(self, dedup_key: str) -> bool:
        with self.lock:
            row = self.conn.execute("SELECT 1 FROM processed WHERE dedup_key = ?", (dedup_key,)).fetchone()
            return row is not None

    def mark_processed(self, dedup_key: str, source: str, raw_id: str | None, event_time: float | None) -> None:
        now = time.time()
        with self.lock, self.conn:
            self.conn.execute(
                """
                INSERT OR IGNORE INTO processed (dedup_key, source, raw_id, event_time, seen_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (dedup_key, source, raw_id, event_time, now),
            )

    def get_checkpoint(self, name: str) -> float | None:
        with self.lock:
            row = self.conn.execute("SELECT value FROM checkpoints WHERE name = ?", (name,)).fetchone()
            return float(row[0]) if row else None

    def set_checkpoint(self, name: str, value: float) -> None:
        with self.lock, self.conn:
            self.conn.execute(
                """
                INSERT INTO checkpoints (name, value, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(name) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
                """,
                (name, float(value), time.time()),
            )

    def close(self) -> None:
        self.conn.close()


class Collector:
    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.state = StateStore(cfg.sqlite_path)
        self.stop_event = threading.Event()
        self._mqtt_client = None
        self._output_file_handle = None

        if cfg.output_file_path:
            pathlib.Path(cfg.output_file_path).parent.mkdir(parents=True, exist_ok=True)
            self._output_file_handle = open(cfg.output_file_path, "a", encoding="utf-8")

    def close(self) -> None:
        if self._mqtt_client is not None:
            try:
                self._mqtt_client.loop_stop()
                self._mqtt_client.disconnect()
            except Exception:  # noqa: BLE001
                pass
        if self._output_file_handle:
            self._output_file_handle.close()
        self.state.close()

    def _http_get_json(self, url: str, timeout: float = 15.0) -> Any:
        req = urllib.request.Request(url, headers={"Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8", errors="replace"))

    def _http_post(self, url: str, body: bytes, headers: dict[str, str] | None = None, timeout: float = 10.0) -> tuple[int, str]:
        req = urllib.request.Request(url=url, method="POST", data=body, headers=headers or {})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            code = getattr(resp, "status", 200)
            text = resp.read().decode("utf-8", errors="replace")[:500]
            return int(code), text

    def _guess_event_time(self, raw: dict[str, Any]) -> float | None:
        for key in ("start_time", "end_time", "frame_time", "event_time", "time", "timestamp"):
            val = raw.get(key)
            if isinstance(val, (int, float)):
                return float(val)
            if isinstance(val, str):
                try:
                    return float(val)
                except ValueError:
                    continue
        return None

    def _extract_raw_id(self, raw: dict[str, Any]) -> str | None:
        for key in ("id", "event_id", "review_id"):
            if raw.get(key):
                return str(raw[key])
        return None

    def _dedup_key(self, source: str, raw: dict[str, Any]) -> str:
        raw_id = self._extract_raw_id(raw)
        digest = _stable_payload_hash(raw)
        if raw_id:
            # include content hash so same id with updated payload is emitted again
            return f"{source}:{raw_id}:{digest[:16]}"
        return f"{source}:sha256:{digest}"

    def _normalize_record(self, source: str, ingest_path: str, raw: dict[str, Any]) -> dict[str, Any]:
        event_time = self._guess_event_time(raw)
        data = raw.get("data") if isinstance(raw.get("data"), dict) else {}
        cat_identities = extract_cat_identities(raw)
        litter_status = extract_litter_waste_status(raw)

        camera = raw.get("camera")
        label = raw.get("label")
        sub_label = raw.get("sub_label")
        zones_raw = raw.get("zones") if isinstance(raw.get("zones"), list) else None
        zones_data = data.get("zones") if isinstance(data.get("zones"), list) else None
        zones = zones_raw if zones_raw is not None else (zones_data or [])

        description = data.get("description") if isinstance(data.get("description"), str) else None
        metadata = data.get("metadata") if isinstance(data.get("metadata"), dict) else None

        return {
            "id": self._dedup_key(source, raw),
            "source": source,
            "ingest_path": ingest_path,
            "raw_id": self._extract_raw_id(raw),
            "event_time": event_time,
            "event_time_iso": _to_iso(event_time),
            "ingested_at": _to_iso(time.time()),
            "camera": str(camera) if camera is not None else None,
            "label": str(label) if label is not None else None,
            "sub_label": str(sub_label) if sub_label is not None else None,
            "zones": [str(z) for z in zones],
            "cat_identities": cat_identities,
            "cat_identity": cat_identities[0] if len(cat_identities) == 1 else None,
            "litter_waste_status": litter_status,
            "has_clip": bool(raw.get("has_clip")) if "has_clip" in raw else None,
            "has_snapshot": bool(raw.get("has_snapshot")) if "has_snapshot" in raw else None,
            # carry GenAI-rich fields explicitly for downstream sinks/search
            "description": description,
            "metadata": metadata,
            "raw_data": data if data else None,
        }

    def _emit_stdout_file(self, record: dict[str, Any]) -> None:
        line = json.dumps(record, ensure_ascii=False)
        if self.cfg.output_stdout:
            print(line, flush=True)
        if self._output_file_handle:
            self._output_file_handle.write(line + "\n")
            self._output_file_handle.flush()

    def _emit_loki(self, record: dict[str, Any]) -> None:
        if not self.cfg.loki_url:
            return

        payload = {
            "streams": [
                {
                    "stream": {
                        "job": "frigate_genai_collector",
                        "source": _sanitize_tag(str(record.get("source") or "unknown")),
                        "camera": _sanitize_tag(str(record.get("camera") or "unknown")),
                    },
                    "values": [
                        [
                            str(int(time.time_ns())),
                            json.dumps(record, ensure_ascii=False),
                        ]
                    ],
                }
            ]
        }
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")

        if self.cfg.dry_run:
            LOGGER.info("[DRY_RUN] Loki payload skipped (%s bytes)", len(body))
            return

        headers = {"Content-Type": "application/json"}
        if self.cfg.loki_auth_header:
            if ":" in self.cfg.loki_auth_header:
                k, v = self.cfg.loki_auth_header.split(":", 1)
                headers[k.strip()] = v.strip()
        if self.cfg.loki_tenant_id:
            headers["X-Scope-OrgID"] = self.cfg.loki_tenant_id

        code, _ = self._http_post(self.cfg.loki_url, body=body, headers=headers)
        LOGGER.debug("Loki push status=%s", code)

    def _emit_influx(self, record: dict[str, Any]) -> None:
        if not self.cfg.influx_url:
            return

        event_time = record.get("event_time")
        ts_ns = int(float(event_time) * 1_000_000_000) if isinstance(event_time, (int, float)) else int(time.time_ns())

        tags = {
            "source": _sanitize_tag(str(record.get("source") or "unknown")),
            "camera": _sanitize_tag(str(record.get("camera") or "unknown")),
            "label": _sanitize_tag(str(record.get("label") or "unknown")),
            "cat_identity": _sanitize_tag(str(record.get("cat_identity") or "none")),
            "litter_waste_status": _sanitize_tag(str(record.get("litter_waste_status") or "none")),
        }
        tag_str = ",".join(f"{k}={v}" for k, v in tags.items())

        fields = ["count=1i"]
        if record.get("sub_label"):
            fields.append(f"sub_label=\"{_escape_influx_string(str(record['sub_label']))}\"")

        description = record.get("description")
        metadata = record.get("metadata") if isinstance(record.get("metadata"), dict) else None

        if isinstance(description, str) and description:
            fields.append("has_genai_description=1i")
            fields.append(f"genai_description_len={len(description)}i")
        else:
            fields.append("has_genai_description=0i")

        if metadata:
            fields.append("has_genai_metadata=1i")
            title = metadata.get("title")
            short_summary = metadata.get("shortSummary")
            confidence = metadata.get("confidence")
            threat_level = metadata.get("potential_threat_level")
            if isinstance(title, str) and title:
                fields.append(f"review_title=\"{_escape_influx_string(title[:300])}\"")
            if isinstance(short_summary, str) and short_summary:
                fields.append(f"review_short_summary=\"{_escape_influx_string(short_summary[:500])}\"")
            if isinstance(confidence, (int, float)):
                fields.append(f"review_confidence={float(confidence)}")
            if isinstance(threat_level, (int, float)):
                fields.append(f"review_threat_level={int(threat_level)}i")
        else:
            fields.append("has_genai_metadata=0i")

        line = f"frigate_genai,{tag_str} {','.join(fields)} {ts_ns}"
        body = line.encode("utf-8")

        if self.cfg.dry_run:
            LOGGER.info("[DRY_RUN] Influx payload skipped (%s bytes)", len(body))
            return

        headers = {"Content-Type": "text/plain; charset=utf-8"}
        if self.cfg.influx_token:
            headers["Authorization"] = f"Token {self.cfg.influx_token}"

        code, _ = self._http_post(self.cfg.influx_url, body=body, headers=headers)
        LOGGER.debug("Influx write status=%s", code)

    def _emit_record(self, record: dict[str, Any]) -> None:
        self._emit_stdout_file(record)
        self._emit_loki(record)
        self._emit_influx(record)

    def _process_payload(self, source: str, ingest_path: str, raw: Any) -> tuple[int, int]:
        """Process payload item/list and return (processed, deduped)."""
        processed = 0
        deduped = 0

        items: list[dict[str, Any]]
        if isinstance(raw, list):
            items = [x for x in raw if isinstance(x, dict)]
        elif isinstance(raw, dict):
            items = [raw]
        else:
            LOGGER.warning("Unsupported payload type from %s: %s", ingest_path, type(raw).__name__)
            return processed, deduped

        for item in items:
            key = self._dedup_key(source, item)
            if self.state.is_processed(key):
                deduped += 1
                continue

            record = self._normalize_record(source=source, ingest_path=ingest_path, raw=item)
            self._emit_record(record)
            self.state.mark_processed(
                dedup_key=key,
                source=source,
                raw_id=record.get("raw_id"),
                event_time=record.get("event_time"),
            )
            processed += 1

        return processed, deduped

    def _fetch_api_items(self, endpoint: str, after_ts: float) -> list[dict[str, Any]]:
        url = (
            f"{self.cfg.frigate_url.rstrip('/')}{endpoint}"
            f"?after={urllib.parse.quote(f'{after_ts:.3f}')}&limit={self.cfg.api_limit}"
        )
        try:
            payload = self._http_get_json(url)
            if isinstance(payload, list):
                return [x for x in payload if isinstance(x, dict)]
            LOGGER.warning("%s returned non-list payload: %s", endpoint, type(payload).__name__)
        except urllib.error.HTTPError as e:
            body = e.read().decode("utf-8", errors="replace")[:200]
            LOGGER.error("API %s failed HTTP %s: %s", endpoint, e.code, body)
        except Exception as e:  # noqa: BLE001
            LOGGER.error("API %s failed: %s", endpoint, e)
        return []

    def poll_api_once(self) -> dict[str, Any]:
        if not self.cfg.enable_api_poll:
            return {"processed": 0, "deduped": 0, "errors": ["api_poll_disabled"]}

        now_ts = time.time()
        events_after = self.state.get_checkpoint("api_events_after")
        reviews_after = self.state.get_checkpoint("api_reviews_after")
        if events_after is None:
            events_after = now_ts - self.cfg.lookback_sec
        if reviews_after is None:
            reviews_after = now_ts - self.cfg.lookback_sec

        total_processed = 0
        total_deduped = 0

        events = self._fetch_api_items("/api/events", events_after)
        reviews = self._fetch_api_items("/api/review", reviews_after)

        # For compatibility with versions that use /api/reviews
        if not reviews:
            reviews = self._fetch_api_items("/api/reviews", reviews_after)

        # Optional reconciliation window to catch late GenAI updates for existing IDs.
        # This intentionally re-queries recent history; dedup by payload hash prevents duplicates.
        reconcile_events: list[dict[str, Any]] = []
        reconcile_reviews: list[dict[str, Any]] = []
        if self.cfg.reconcile_window_sec > 0:
            reconcile_after = now_ts - self.cfg.reconcile_window_sec
            reconcile_events = self._fetch_api_items("/api/events", reconcile_after)
            reconcile_reviews = self._fetch_api_items("/api/review", reconcile_after)
            if not reconcile_reviews:
                reconcile_reviews = self._fetch_api_items("/api/reviews", reconcile_after)

        max_event_ts = events_after
        max_review_ts = reviews_after

        process_events = events + reconcile_events
        process_reviews = reviews + reconcile_reviews

        process_events.sort(key=lambda x: self._guess_event_time(x) or 0.0)
        process_reviews.sort(key=lambda x: self._guess_event_time(x) or 0.0)

        p, d = self._process_payload(source="frigate_event", ingest_path="api.events", raw=process_events)
        total_processed += p
        total_deduped += d
        for item in events:
            t = self._guess_event_time(item)
            if t is not None:
                max_event_ts = max(max_event_ts, t)

        p, d = self._process_payload(source="frigate_review", ingest_path="api.review", raw=process_reviews)
        total_processed += p
        total_deduped += d
        for item in reviews:
            t = self._guess_event_time(item)
            if t is not None:
                max_review_ts = max(max_review_ts, t)

        self.state.set_checkpoint("api_events_after", max(events_after, max_event_ts - self.cfg.checkpoint_overlap_sec))
        self.state.set_checkpoint("api_reviews_after", max(reviews_after, max_review_ts - self.cfg.checkpoint_overlap_sec))

        return {
            "processed": total_processed,
            "deduped": total_deduped,
            "fetched_events": len(events),
            "fetched_reviews": len(reviews),
            "reconcile_fetched_events": len(reconcile_events),
            "reconcile_fetched_reviews": len(reconcile_reviews),
            "events_after": events_after,
            "reviews_after": reviews_after,
        }

    def _mqtt_on_connect(self, client: Any, userdata: Any, flags: Any, rc: int) -> None:  # noqa: ANN401
        del userdata, flags
        LOGGER.info("MQTT connected rc=%s", rc)
        topics = [x.strip() for x in self.cfg.mqtt_topics.split(",") if x.strip()]
        for topic in topics:
            client.subscribe(topic)
            LOGGER.info("MQTT subscribed topic=%s", topic)

    def _mqtt_on_message(self, client: Any, userdata: Any, msg: Any) -> None:  # noqa: ANN401
        del client, userdata
        try:
            payload = json.loads(msg.payload.decode("utf-8", errors="replace"))
        except Exception as e:  # noqa: BLE001
            LOGGER.warning("MQTT non-JSON payload on %s: %s", msg.topic, e)
            return

        source = "frigate_review" if "review" in msg.topic.lower() else "frigate_event"
        processed, deduped = self._process_payload(source=source, ingest_path=f"mqtt:{msg.topic}", raw=payload)
        LOGGER.info("MQTT topic=%s processed=%s deduped=%s", msg.topic, processed, deduped)

    def start_mqtt_if_enabled(self) -> None:
        if not self.cfg.enable_mqtt:
            return
        if not PAHO_AVAILABLE:
            LOGGER.warning("ENABLE_MQTT=true but paho-mqtt is not installed. MQTT disabled.")
            return
        if not self.cfg.mqtt_host:
            LOGGER.warning("ENABLE_MQTT=true but MQTT_HOST is empty. MQTT disabled.")
            return

        assert mqtt is not None  # for type checkers
        client = mqtt.Client()
        if self.cfg.mqtt_username:
            client.username_pw_set(self.cfg.mqtt_username, self.cfg.mqtt_password)

        client.on_connect = self._mqtt_on_connect
        client.on_message = self._mqtt_on_message

        client.connect(self.cfg.mqtt_host, self.cfg.mqtt_port, keepalive=30)
        client.loop_start()
        self._mqtt_client = client

    def run(self, once: bool) -> None:
        self.start_mqtt_if_enabled()

        if once:
            stats = self.poll_api_once()
            LOGGER.info("One-shot poll done: %s", stats)
            return

        while not self.stop_event.is_set():
            started = time.time()
            stats = self.poll_api_once()
            LOGGER.info("Poll done: %s", stats)
            spent = time.time() - started
            sleep_for = max(0.5, self.cfg.poll_interval_sec - spent)
            self.stop_event.wait(timeout=sleep_for)


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Local Frigate GenAI collector")
    p.add_argument("--once", action="store_true", help="Run one polling cycle and exit")
    p.add_argument("--frigate-url", default=None)
    p.add_argument("--dry-run", dest="dry_run", action="store_true", help="Enable dry-run mode")
    p.add_argument("--no-dry-run", dest="dry_run", action="store_false", help="Disable dry-run mode")
    p.set_defaults(dry_run=None)

    p.add_argument("--poll-interval-sec", type=float, default=None)
    p.add_argument("--lookback-sec", type=float, default=None)
    p.add_argument("--api-limit", type=int, default=None)
    p.add_argument("--reconcile-window-sec", type=float, default=None)

    p.add_argument("--sqlite-path", default=None)
    p.add_argument("--output-file-path", default=None)
    p.add_argument("--no-stdout", action="store_true")

    p.add_argument("--loki-url", default=None)
    p.add_argument("--influx-url", default=None)

    p.add_argument("--enable-mqtt", action="store_true")
    p.add_argument("--disable-mqtt", action="store_true")
    p.add_argument("--mqtt-host", default=None)

    p.add_argument("--log-level", default=None)
    return p


def main() -> int:
    args = build_arg_parser().parse_args()
    cfg = Config.from_args(args)

    logging.basicConfig(
        level=getattr(logging, cfg.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )

    collector = Collector(cfg)

    def _handle_sig(signum: int, frame: Any) -> None:  # noqa: ANN401
        del frame
        LOGGER.info("Received signal %s, shutting down...", signum)
        collector.stop_event.set()

    signal.signal(signal.SIGINT, _handle_sig)
    signal.signal(signal.SIGTERM, _handle_sig)

    try:
        collector.run(once=args.once)
    finally:
        collector.close()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
