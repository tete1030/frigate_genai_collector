#!/usr/bin/env python3
from __future__ import annotations

import json
import pathlib
import tempfile
import threading
import unittest
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import collector


class _MockFrigateAndSinkHandler(BaseHTTPRequestHandler):
    server_version = "MockFrigate/0.1"

    def _json(self, payload: object, code: int = 200) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:  # noqa: N802
        parsed = urllib.parse.urlparse(self.path)
        qs = urllib.parse.parse_qs(parsed.query)
        after = float(qs.get("after", ["0"])[0])

        if parsed.path == "/api/events":
            payload = [x for x in self.server.events if float(x.get("start_time", 0)) > after]  # type: ignore[attr-defined]
            self._json(payload)
            return

        if parsed.path in {"/api/review", "/api/reviews"}:
            payload = [x for x in self.server.reviews if float(x.get("start_time", 0)) > after]  # type: ignore[attr-defined]
            self._json(payload)
            return

        self._json({"error": "not found", "path": parsed.path}, code=404)

    def do_POST(self) -> None:  # noqa: N802
        content_len = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(content_len)

        if self.path.startswith("/loki/api/v1/push"):
            self.server.loki_posts.append(body.decode("utf-8", errors="replace"))  # type: ignore[attr-defined]
            self.send_response(204)
            self.end_headers()
            return

        if self.path.startswith("/api/v2/write"):
            self.server.influx_posts.append(body.decode("utf-8", errors="replace"))  # type: ignore[attr-defined]
            self.send_response(204)
            self.end_headers()
            return

        self.send_response(404)
        self.end_headers()

    def log_message(self, format: str, *args: object) -> None:  # noqa: A003
        return


class LocalValidationTests(unittest.TestCase):
    def setUp(self) -> None:
        root = pathlib.Path(__file__).resolve().parent.parent
        self.events = json.loads((root / "sample_data" / "events.json").read_text(encoding="utf-8"))
        self.reviews = json.loads((root / "sample_data" / "reviews.json").read_text(encoding="utf-8"))

        server = ThreadingHTTPServer(("127.0.0.1", 0), _MockFrigateAndSinkHandler)
        server.events = self.events
        server.reviews = self.reviews
        server.loki_posts = []
        server.influx_posts = []

        self.server = server
        self.thread = threading.Thread(target=server.serve_forever, daemon=True)
        self.thread.start()

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.server.server_address[1]}"

    def test_parser_helpers(self) -> None:
        payload = {
            "sub_label": "identity=alpha litter_waste_status=dirty",
            "identities": ["beta"],
        }
        self.assertEqual(collector.extract_litter_waste_status(payload), "dirty")
        self.assertEqual(collector.extract_cat_identities(payload), ["alpha", "beta"])

    def test_end_to_end_with_mock_sinks_and_dedup(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_path = pathlib.Path(td) / "collector.db"
            out_path = pathlib.Path(td) / "collector.jsonl"

            cfg = collector.Config(
                frigate_url=self.base_url,
                dry_run=False,
                enable_api_poll=True,
                poll_interval_sec=1,
                lookback_sec=10_000_000_000,
                api_limit=100,
                checkpoint_overlap_sec=2,
                enable_mqtt=False,
                sqlite_path=str(db_path),
                output_stdout=False,
                output_file_path=str(out_path),
                loki_url=f"{self.base_url}/loki/api/v1/push",
                influx_url=f"{self.base_url}/api/v2/write?org=local&bucket=collector&precision=ns",
            )

            c = collector.Collector(cfg)
            first = c.poll_api_once()
            second = c.poll_api_once()
            c.close()

            self.assertEqual(first["processed"], 3)
            self.assertGreaterEqual(first["deduped"], 1)
            self.assertEqual(second["processed"], 0)
            self.assertGreaterEqual(second["deduped"], 3)

            lines = [json.loads(x) for x in out_path.read_text(encoding="utf-8").splitlines() if x.strip()]
            self.assertEqual(len(lines), 3)

            by_id = {x["raw_id"]: x for x in lines}
            self.assertEqual(by_id["event-001"]["litter_waste_status"], "dirty")
            self.assertEqual(by_id["event-001"]["cat_identity"], "entity_alpha")
            self.assertIn("litter_waste_status=dirty", by_id["event-001"]["description"])
            self.assertEqual(by_id["event-002"]["litter_waste_status"], "clean")
            self.assertEqual(by_id["event-002"]["cat_identity"], "entity_beta")
            self.assertEqual(by_id["review-101"]["litter_waste_status"], "full")
            self.assertEqual(by_id["review-101"]["cat_identity"], "Entity_Alpha")
            self.assertEqual(by_id["review-101"]["metadata"]["title"], "Night review")

            self.assertEqual(len(self.server.loki_posts), 3)
            self.assertEqual(len(self.server.influx_posts), 3)

    def test_reconcile_window_captures_late_update_for_old_event(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_path = pathlib.Path(td) / "collector.db"
            out_path = pathlib.Path(td) / "collector.jsonl"

            cfg = collector.Config(
                frigate_url=self.base_url,
                dry_run=False,
                enable_api_poll=True,
                poll_interval_sec=1,
                lookback_sec=10_000_000_000,
                api_limit=100,
                checkpoint_overlap_sec=2,
                reconcile_window_sec=10_000_000_000,
                enable_mqtt=False,
                sqlite_path=str(db_path),
                output_stdout=False,
                output_file_path=str(out_path),
                loki_url=f"{self.base_url}/loki/api/v1/push",
                influx_url=f"{self.base_url}/api/v2/write?org=local&bucket=collector&precision=ns",
            )

            c = collector.Collector(cfg)
            first = c.poll_api_once()

            # mutate an older event id that would normally fall behind checkpoint
            for item in self.server.events:  # type: ignore[attr-defined]
                if item.get("id") == "event-001":
                    item["zones"] = ["zone_a", "zone_c"]
                    item.setdefault("data", {})["description"] = "entity_alpha updated in zone_c"

            second = c.poll_api_once()
            c.close()

            self.assertGreaterEqual(first["processed"], 3)
            # reconcile window should emit update for the same raw id
            self.assertGreaterEqual(second["processed"], 1)

            rows = [json.loads(x) for x in out_path.read_text(encoding="utf-8").splitlines() if x.strip()]
            event1_rows = [r for r in rows if r.get("raw_id") == "event-001"]
            self.assertGreaterEqual(len(event1_rows), 2)
            self.assertTrue(any("zone_c" in (r.get("zones") or []) for r in event1_rows))
            self.assertTrue(any((r.get("description") or "").find("zone_c") >= 0 for r in event1_rows))

    def test_dry_run_does_not_post_to_remote_sinks(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_path = pathlib.Path(td) / "collector.db"
            out_path = pathlib.Path(td) / "collector.jsonl"

            cfg = collector.Config(
                frigate_url=self.base_url,
                dry_run=True,
                enable_api_poll=True,
                poll_interval_sec=1,
                lookback_sec=10_000_000_000,
                api_limit=100,
                enable_mqtt=False,
                sqlite_path=str(db_path),
                output_stdout=False,
                output_file_path=str(out_path),
                loki_url=f"{self.base_url}/loki/api/v1/push",
                influx_url=f"{self.base_url}/api/v2/write?org=local&bucket=collector&precision=ns",
            )

            c = collector.Collector(cfg)
            first = c.poll_api_once()
            c.close()

            self.assertEqual(first["processed"], 3)
            self.assertEqual(len(self.server.loki_posts), 0)
            self.assertEqual(len(self.server.influx_posts), 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
