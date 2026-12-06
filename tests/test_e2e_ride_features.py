"""End-to-end tests covering full M1-M7 pipeline, CLI commands, HTTP dispatch, and live ThreadingHTTPServer."""

from __future__ import annotations

import io
import json
import tempfile
import threading
import unittest
import urllib.request
from contextlib import redirect_stdout
from pathlib import Path

from ride_eta_features.api import ApiContext, create_server, dispatch
from ride_eta_features.cli import main as cli_main
from ride_eta_features.core.watermark_wal_db import project_root_dir


class TestEndToEndRideFeatures(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = str(Path(self.tmpdir.name) / "e2e.sqlite3")
        self.export_dir = str(Path(self.tmpdir.name) / "exports")

    def tearDown(self) -> None:
        self.tmpdir.cleanup()

    def _run_cli(self, argv: list[str]) -> dict:
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli_main(argv)
        self.assertEqual(code, 0)
        return json.loads(buf.getvalue())

    def test_cli_demo_and_lineage_inspection(self) -> None:
        """CLI demo runs normal sample stream, persists WAL lineage, and lineage command lists it."""
        demo_out = self._run_cli(["--db", self.db_path, "demo", "--export-dir", self.export_dir])
        self.assertEqual(demo_out["status"], "ok")
        self.assertEqual(demo_out["journal_mode"], "wal")
        self.assertTrue(demo_out["manifest"]["conservation"]["conservation_ok"])
        self.assertTrue(demo_out["invariance_audit"]["passed"])
        run_id = demo_out["manifest"]["run_id"]

        lin_list = self._run_cli(["--db", self.db_path, "lineage"])
        self.assertEqual(lin_list["run_count"], 1)

        export_file = str(Path(self.tmpdir.name) / "cli_exported.json")
        lin_one = self._run_cli(["--db", self.db_path, "lineage", "--run-id", run_id, "--export-path", export_file])
        self.assertEqual(lin_one["status"], "ok")
        self.assertTrue(Path(export_file).is_file())

    def test_cli_degraded_exercises_all_traps_end_to_end(self) -> None:
        """CLI degraded validates version conflict, quarantine reasons, Welford offset, OOD rejection, and invariance."""
        out = self._run_cli(["--db", self.db_path, "degraded", "--export-dir", self.export_dir])
        self.assertEqual(out["status"], "ok")
        self.assertTrue(out["manifest"]["conservation"]["conservation_ok"])
        self.assertFalse(out["version_overlap_guard"]["accepted"])
        self.assertEqual(out["version_overlap_guard"]["status"], "CONFLICT_BLOCKED")
        self.assertGreaterEqual(out["empty_positive_buckets"], 1)
        self.assertIn("FUTURE_TIMESTAMP_LEAK", out["quarantine_reasons"])
        self.assertIn("FUTURE_COMPLETION_LEAK", out["quarantine_reasons"])
        ood_entry = out["ood_zone_resolution"]
        self.assertTrue(ood_entry["backfill"]["ood_rejected"])
        self.assertEqual(
            ood_entry["admission"]["decision"],
            "EXIT_DISPATCH",
            "OOD tunnel must not keep dispatching even with a prior fallback feature",
        )
        self.assertEqual(ood_entry["admission"]["reason"], "OOD_MAHALANOBIS_REJECTED")
        self.assertEqual(out["timed_out_zone_resolution"]["backfill"]["tier"], "CITY_GLOBAL_PRIOR")
        self.assertEqual(out["timed_out_zone_resolution"]["admission"]["decision"], "EXIT_DISPATCH")
        self.assertEqual(
            out["timed_out_zone_resolution"]["admission"]["reason"],
            "PRIOR_CONFIDENCE_FLOOR_SHORTFALL",
        )
        self.assertTrue(out["invariance_audit"]["passed"])

    def test_cli_watermark_and_pack_commands(self) -> None:
        """CLI watermark and pack subcommands emit clean structured JSON."""
        wm_out = self._run_cli(["--db", self.db_path, "watermark"])
        self.assertEqual(wm_out["command"], "watermark")
        self.assertTrue(wm_out["gate_summary"]["conservation_ok"])
        self.assertIn("zone_cbd_01", wm_out["persisted_watermarks"])

        # Fresh DB so the earlier watermark seeding does not turn the pack window sparse.
        pack_db = str(Path(self.tmpdir.name) / "pack.sqlite3")
        pack_out = self._run_cli(["--db", pack_db, "pack"])
        self.assertEqual(pack_out["command"], "pack")
        admission = pack_out["dispatch_admission"]
        self.assertEqual(admission["realtime_count"], 4)
        self.assertEqual(admission["prior_count"], 1)
        self.assertEqual(admission["exited_count"], 1)
        self.assertEqual(pack_out["packed_batch"]["batch_size"], 5)
        self.assertEqual(admission["exited_request_ids"], ["disp_006"])
        self.assertTrue(pack_out["invariance_audit"]["passed"])

    def test_http_dispatch_all_endpoints_and_conflict_handling(self) -> None:
        """In-process dispatch serves /healthz, /routes, /api/* endpoints and returns 409 on version overlap."""
        ctx = ApiContext(db_path=self.db_path, export_dir=self.export_dir)
        try:
            code, health = dispatch("GET", "/healthz", context=ctx)
            self.assertEqual(code, 200)
            self.assertEqual(health["status"], "ok")

            code, routes_body = dispatch("GET", "/routes", context=ctx)
            self.assertEqual(code, 200)
            self.assertGreaterEqual(len(routes_body["routes"]), 10)

            code, run_body = dispatch("POST", "/api/pipeline/run", payload={"mode": "degraded"}, context=ctx)
            self.assertEqual(code, 200)
            self.assertTrue(run_body["manifest"]["conservation"]["conservation_ok"])

            code, wm_body = dispatch("GET", "/api/watermarks", context=ctx)
            self.assertEqual(code, 200)
            self.assertGreater(len(wm_body["watermarks"]), 0)

            code, qr_body = dispatch("GET", "/api/quarantine?limit=50", context=ctx)
            self.assertEqual(code, 200)
            self.assertGreater(qr_body["count"], 0)

            versions_doc = json.loads(
                (project_root_dir() / "sample_data" / "transform_versions.json").read_text(encoding="utf-8")
            )
            code, conflict_body = dispatch(
                "POST",
                "/api/versions/register",
                payload={"version": versions_doc["conflict_candidate"], "reject_overlap": True},
                context=ctx,
            )
            self.assertEqual(code, 409)
            self.assertEqual(conflict_body["status"], "CONFLICT_BLOCKED")

            code, runs_body = dispatch("GET", "/api/lineage/runs", context=ctx)
            self.assertEqual(code, 200)
            self.assertEqual(runs_body["count"], 1)

            code, admit_body = dispatch("POST", "/api/dispatch/admit", payload={"batch_id": "api_admit"}, context=ctx)
            self.assertEqual(code, 200)
            admission = admit_body["dispatch_admission"]
            self.assertEqual(admission["exited_count"], 1)
            self.assertEqual(admission["exited_request_ids"], ["disp_006"])
            # The earlier /api/pipeline/run already sealed this same window, so this admit call replays.
            self.assertTrue(admission["sealed_existing"])
            self.assertEqual(admission["new_receipt_count"], 0)
            self.assertEqual(admission["replayed_receipt_count"], 6)
            self.assertEqual(admission["capacity_units_consumed"], 0)

            code, receipts_body = dispatch("GET", "/api/dispatch/receipts?limit=50", context=ctx)
            self.assertEqual(code, 200)
            self.assertEqual(receipts_body["receipt_count"], 6)

            code, late_body = dispatch("GET", "/api/dispatch/late-arrivals?limit=50", context=ctx)
            self.assertEqual(code, 200)
            # Replayed degraded stream re-delivers events the sealed window already consumed;
            # those are not new late evidence, so nothing is appended and no receipt is rewritten.
            self.assertEqual(late_body["count"], 0)
        finally:
            ctx.close()

    def test_live_threading_http_server_roundtrip(self) -> None:
        """Live ThreadingHTTPServer handles real HTTP GET /healthz and POST /api/dispatch/pack."""
        server = create_server(host="127.0.0.1", port=0, db_path=self.db_path, export_dir=self.export_dir)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz", timeout=3) as resp:
                self.assertEqual(resp.status, 200)
                health = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(health["service"], "ride_eta_features")

            req = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/dispatch/pack",
                data=json.dumps({"batch_id": "live_http_batch"}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=5) as resp:
                self.assertEqual(resp.status, 200)
                body = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(body["packed_batch"]["batch_id"], "live_http_batch")
                self.assertTrue(body["invariance_audit"]["passed"])
        finally:
            server.shutdown()
            server.server_close()
            server.api_context.close()


if __name__ == "__main__":
    unittest.main()
