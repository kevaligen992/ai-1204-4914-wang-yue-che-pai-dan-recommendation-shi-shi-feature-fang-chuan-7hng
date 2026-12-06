"""Unit tests for M8 dispatch_admission: zone rulings, three-way receipts, sealing, and idempotency."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from ride_eta_features.core.watermark_wal_db import WatermarkWalStore, project_root_dir
from ride_eta_features.dispatch_admission.contracts import (
    AdmissionDecision,
    AdmissionReason,
    ReceiptStatus,
)
from ride_eta_features.dispatch_admission.service import DispatchAdmissionService
from ride_eta_features.dispatch_batch_packer.contracts import DispatchFeatureRequest
from ride_eta_features.dispatch_batch_packer.service import DispatchBatchPackerService
from ride_eta_features.ride_feature_lineage.service import RideFeatureLineageService
from ride_eta_features.zone_prior_backfill.contracts import (
    BackfillBatchResult,
    BackfillTier,
    CalibrationSummary,
    ResolvedZoneFeature,
)


def _read_sample(name: str) -> dict:
    return json.loads((project_root_dir() / "sample_data" / name).read_text(encoding="utf-8"))


def _resolved(
    zone_id: str,
    tier: BackfillTier,
    confidence: float,
    ood: bool = False,
    ood_reason: str = "IN_DISTRIBUTION",
    valid_events: int = 3,
) -> ResolvedZoneFeature:
    means = (1.2, 60.0, 200.0, 0.0, 30.0)
    return ResolvedZoneFeature(
        zone_id=zone_id,
        district_id="dist_test",
        version_id="v2.0",
        config_fingerprint="fp_v2",
        tier=tier,
        prior_source_key="zone:" + zone_id,
        feature_vector=means,
        reference_means=means,
        reference_stds=(0.15, 14.0, 32.0, 0.12, 5.2),
        raw_confidence=0.8,
        calibrated_confidence=confidence,
        ood_distance=12.0 if ood else 0.2,
        ood_rejected=ood,
        ood_reason=ood_reason,
        valid_event_count=valid_events,
    )


def _backfill(*items: ResolvedZoneFeature) -> BackfillBatchResult:
    return BackfillBatchResult(
        calibration=CalibrationSummary(1.0, 0.0, 0.0, 0.0, 0.0, 0),
        resolved_zones={z.zone_id: z for z in items},
        live_zone_count=sum(1 for z in items if z.tier is BackfillTier.LIVE_FRESH),
        backfilled_zone_count=sum(1 for z in items if z.tier is not BackfillTier.LIVE_FRESH),
        ood_rejected_count=sum(1 for z in items if z.ood_rejected),
    )


def _request(request_id: str, origin: str, target: str = "zone_dst") -> DispatchFeatureRequest:
    return DispatchFeatureRequest(
        request_id=request_id,
        driver_id="drv_" + request_id,
        zone_id=origin,
        target_zone_id=target,
        route_detour_km=1.0,
        trajectory_steps=((1.2, 60.0, 200.0, 0.0, 30.0),),
    )


class TestZoneAdmissionRuling(unittest.TestCase):
    """Rulings differentiate realtime, prior-with-evidence, and hard exit."""

    def setUp(self) -> None:
        self.service = DispatchAdmissionService(store=WatermarkWalStore(":memory:"))
        self.window_start = 1733300300.0
        self.window_end = 1733300600.0

    def _rule(self, *items: ResolvedZoneFeature) -> dict[str, Any]:
        return self.service.classify_zones(_backfill(*items), self.window_start, self.window_end, fleet_seal=False)

    def test_fresh_in_distribution_is_realtime(self) -> None:
        rulings = self._rule(_resolved("zone_live", BackfillTier.LIVE_FRESH, 0.72))
        self.assertEqual(rulings["zone_live"].decision, AdmissionDecision.LIVE_REALTIME)
        self.assertEqual(rulings["zone_live"].reason, AdmissionReason.LIVE_FRESH_IN_DISTRIBUTION)

    def test_sparse_and_regional_prior_keep_dispatching_with_pre_fill(self) -> None:
        rulings = self._rule(
            _resolved("zone_sparse", BackfillTier.BLENDED_SPARSE_ZONE, 0.63),
            _resolved("zone_timeslot", BackfillTier.ZONE_TIMESLOT_PRIOR, 0.60),
            _resolved("zone_district", BackfillTier.DISTRICT_PRIOR, 0.58),
        )
        for zone_id, reason in (
            ("zone_sparse", AdmissionReason.SPARSE_WITH_PRIOR),
            ("zone_timeslot", AdmissionReason.PRIOR_TIMED_OUT_IN_DISTRIBUTION),
            ("zone_district", AdmissionReason.PRIOR_TIMED_OUT_IN_DISTRIBUTION),
        ):
            self.assertEqual(rulings[zone_id].decision, AdmissionDecision.PRIOR_BACKFILL)
            self.assertEqual(rulings[zone_id].reason, reason)
            self.assertTrue(rulings[zone_id].packable)

    def test_city_fallback_is_not_equivalent_to_regional_prior(self) -> None:
        """"A city-global prior must clear a stricter floor than a regional prior."""
        rulings = self._rule(_resolved("zone_city", BackfillTier.CITY_GLOBAL_PRIOR, 0.53))
        self.assertEqual(rulings["zone_city"].decision, AdmissionDecision.EXIT_DISPATCH)
        self.assertEqual(rulings["zone_city"].reason, AdmissionReason.PRIOR_CONFIDENCE_FLOOR_SHORTFALL)
        self.assertFalse(rulings["zone_city"].packable)

    def test_city_fallback_can_be_admitted_when_confidence_is_strong(self) -> None:
        rulings = self._rule(_resolved("zone_city_ok", BackfillTier.CITY_GLOBAL_PRIOR, 0.60))
        self.assertEqual(rulings["zone_city_ok"].decision, AdmissionDecision.PRIOR_BACKFILL)
        self.assertEqual(rulings["zone_city_ok"].reason, AdmissionReason.CITY_FALLBACK_PRIOR_ADMITTED)

    def test_ood_mahalanobis_and_physical_bounds_must_exit(self) -> None:
        rulings = self._rule(
            _resolved("zone_ood_m", BackfillTier.LIVE_FRESH, 0.05, True, "OOD_MAHALANOBIS_THRESHOLD_EXCEEDED"),
            _resolved(
                "zone_ood_p",
                BackfillTier.OOD_REJECTED_FALLBACK,
                0.05,
                True,
                "OOD_PHYSICAL_BOUNDS_SPEED_OUT_OF_BOUNDS",
            ),
            _resolved("zone_ood_empty", BackfillTier.OOD_REJECTED_FALLBACK, 0.05, True, "OOD_MAHALANOBIS_AND_X", 0),
        )
        self.assertEqual(rulings["zone_ood_m"].reason, AdmissionReason.OOD_MAHALANOBIS_REJECTED)
        self.assertEqual(rulings["zone_ood_p"].reason, AdmissionReason.OOD_PHYSICAL_BOUNDS_REJECTED)
        self.assertEqual(rulings["zone_ood_empty"].reason, AdmissionReason.OOD_AND_TIMED_OUT_NO_TRUST)
        for zone_id in ("zone_ood_m", "zone_ood_p", "zone_ood_empty"):
            self.assertEqual(rulings[zone_id].decision, AdmissionDecision.EXIT_DISPATCH)

    def test_confidence_floor_fails_closed(self) -> None:
        rulings = self._rule(_resolved("zone_weak", BackfillTier.ZONE_TIMESLOT_PRIOR, 0.40))
        self.assertEqual(rulings["zone_weak"].decision, AdmissionDecision.EXIT_DISPATCH)
        self.assertEqual(rulings["zone_weak"].reason, AdmissionReason.PRIOR_CONFIDENCE_FLOOR_SHORTFALL)

    def test_rule_config_flips_city_fallback_and_ood_policy(self) -> None:
        strict = DispatchAdmissionService(
            store=WatermarkWalStore(":memory:"),
            policy_section={
                "allow_city_fallback_when_region_missing": False,
                "reject_ood_signal": True,
            },
        )
        rulings = strict.classify_zones(
            _backfill(_resolved("zone_city", BackfillTier.CITY_GLOBAL_PRIOR, 0.95)),
            self.window_start,
            self.window_end,
            fleet_seal=False,
        )
        self.assertEqual(rulings["zone_city"].reason, AdmissionReason.CITY_FALLBACK_WITHOUT_REGIONAL_COVERAGE)
        self.assertEqual(rulings["zone_city"].decision, AdmissionDecision.EXIT_DISPATCH)


class TestDispatchReceiptIdempotency(unittest.TestCase):
    """Sealed windows with three-way receipts and idempotent request replay."""

    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmpdir.name) / "admission.sqlite3"
        self.store = WatermarkWalStore(self.db_path)
        self.admission = DispatchAdmissionService(self.store)
        self.packer = DispatchBatchPackerService()
        self.window_start = 1733300300.0
        self.window_end = 1733300600.0
        self.stream_id = "stream_admission_test"
        self.cutoff = 1733300600.0
        self.zones = _backfill(
            _resolved("zone_live", BackfillTier.LIVE_FRESH, 0.72),
            _resolved("zone_prior", BackfillTier.ZONE_TIMESLOT_PRIOR, 0.60),
            _resolved("zone_city", BackfillTier.CITY_GLOBAL_PRIOR, 0.40),
            _resolved("zone_dst", BackfillTier.LIVE_FRESH, 0.70),
        )
        self._settle_live_windows()

    def _settle_live_windows(self) -> None:
        """Live zones need a persisted watermark near cutoff to count as settled windows."""
        from ride_eta_features.trip_watermark_gate.service import TripWatermarkGateService

        TripWatermarkGateService(self.store).seed_watermarks(
            {"zone_live": self.window_end - 20.0, "zone_dst": self.window_end - 20.0},
            allowed_lateness_sec=45.0,
        )

    def tearDown(self) -> None:
        self.store.close()
        self.tmpdir.cleanup()

    def _run(self, batch_id: str, requests: list[DispatchFeatureRequest], zones: BackfillBatchResult | None = None):
        blobs = zones or self.zones
        plan = self.admission.plan(
            batch_id=batch_id,
            stream_id=self.stream_id,
            request_cutoff_ts=self.cutoff,
            window_start=self.window_start,
            window_end=self.window_end,
            backfill_result=blobs,
            requests=requests,
        )
        admitted = self.admission.admitted_zone_features(blobs, plan.zone_rulings)
        packable = [r for r in requests if r.request_id in set(plan.packable_request_ids)]
        packed = self.packer.pack_requests(batch_id, packable, admitted)
        report = self.admission.finalize(
            plan=plan,
            stream_id=self.stream_id,
            request_cutoff_ts=self.cutoff,
            window_start=self.window_start,
            window_end=self.window_end,
            packed_items=packed.items,
            version_id="v2.0",
            config_fingerprint="fp_v2",
        )
        return packed, report

    def test_receipt_exposes_three_distinct_decisions(self) -> None:
        reqs = [
            _request("req_live", "zone_live"),
            _request("req_prior", "zone_prior"),
            _request("req_city", "zone_city"),
        ]
        packed, report = self._run("batch_a", reqs)
        by_request = {r.request_id: r for r in report.receipts}

        self.assertEqual(by_request["req_live"].status, ReceiptStatus.ACCEPTED)
        self.assertEqual(by_request["req_live"].decision, AdmissionDecision.LIVE_REALTIME)
        self.assertEqual(by_request["req_live"].capacity_units, 1)

        self.assertEqual(by_request["req_prior"].status, ReceiptStatus.ACCEPTED)
        self.assertEqual(by_request["req_prior"].decision, AdmissionDecision.PRIOR_BACKFILL)
        self.assertEqual(by_request["req_prior"].capacity_units, 1)

        self.assertEqual(by_request["req_city"].status, ReceiptStatus.EXITED)
        self.assertEqual(by_request["req_city"].decision, AdmissionDecision.EXIT_DISPATCH)
        self.assertEqual(by_request["req_city"].capacity_units, 0)
        self.assertIsNone(by_request["req_city"].dispatch_score)

        self.assertEqual(report.realtime_count, 1)
        self.assertEqual(report.prior_count, 1)
        self.assertEqual(report.exited_count, 1)
        self.assertEqual(report.capacity_units_consumed, 2)
        self.assertEqual(packed.batch_size, 2)
        self.assertEqual(set(report.packable_request_ids), {"req_live", "req_prior"})
        self.assertEqual(set(report.exited_request_ids), {"req_city"})

    def test_retry_same_request_id_does_not_duplicate_receipts_or_capacity(self) -> None:
        reqs = [_request("req_live", "zone_live"), _request("req_prior", "zone_prior")]
        _, first = self._run("batch_first", reqs)
        first_capacity = first.capacity_units_consumed
        _, second = self._run("batch_retry", reqs)

        self.assertTrue(second.sealed_existing)
        self.assertEqual(second.new_receipt_count, 0)
        self.assertEqual(second.replayed_receipt_count, 2)
        self.assertEqual(second.capacity_units_consumed, 0)
        self.assertNotEqual(second.capacity_units_consumed, first_capacity)
        persisted = self.admission.list_receipts()
        self.assertEqual(len(persisted), 2, "retry must not create a second receipt row")
        for row in persisted:
            self.assertNotEqual(row["replayed"], True)

        # The replayed verdicts come back exactly as originally issued.
        replay_scores = {r.request_id: r.dispatch_score for r in second.receipts}
        original_scores = {r.request_id: r.dispatch_score for r in first.receipts}
        self.assertEqual(replay_scores, original_scores)

    def test_duplicate_request_id_inside_one_payload_collapses(self) -> None:
        reqs = [
            _request("req_live", "zone_live"),
            _request("req_live", "zone_live"),
            _request("req_prior", "zone_prior"),
        ]
        plan = self.admission.plan(
            batch_id="batch_dup",
            stream_id=self.stream_id,
            request_cutoff_ts=self.cutoff,
            window_start=self.window_start,
            window_end=self.window_end,
            backfill_result=self.zones,
            requests=reqs,
        )
        admitted = self.admission.admitted_zone_features(self.zones, plan.zone_rulings)
        deduped = self.admission.filter_packable_requests(reqs, plan.packable_request_ids)
        packed = self.packer.pack_requests("batch_dup", deduped, admitted)
        report = self.admission.finalize(
            plan=plan,
            stream_id=self.stream_id,
            request_cutoff_ts=self.cutoff,
            window_start=self.window_start,
            window_end=self.window_end,
            packed_items=packed.items,
        )
        statuses = [(r.request_id, r.replayed, r.capacity_units) for r in report.receipts]
        self.assertEqual(statuses, [("req_live", False, 1), ("req_prior", False, 1)])
        self.assertEqual(report.duplicate_request_ids, ("req_live",))
        self.assertEqual(report.capacity_units_consumed, 2)
        self.assertEqual(packed.batch_size, 2)

    def test_sealed_rulings_do_not_flip_when_zone_evidence_changes(self) -> None:
        """Once sealed, a later drifting batch cannot re-rule the same window."""
        reqs = [_request("req_live", "zone_live")]
        _, first = self._run("batch_seal_1", reqs)
        self.assertEqual(first.zone_rulings["zone_live"].decision, AdmissionDecision.LIVE_REALTIME)

        drifted = _backfill(_resolved("zone_live", BackfillTier.OOD_REJECTED_FALLBACK, 0.02, True, "OOD_MAHALANOBIS"))
        _, second = self._run("batch_seal_2", [_request("req_other", "zone_live")], zones=drifted)
        self.assertTrue(second.sealed_existing)
        self.assertEqual(second.zone_rulings["zone_live"].decision, AdmissionDecision.LIVE_REALTIME)
        self.assertEqual(second.receipts[0].decision, AdmissionDecision.LIVE_REALTIME)

    def test_distorted_target_zone_blocks_request_instead_of_rerouting(self) -> None:
        """A request whose destination zone exited must exit too; silently rerouting to origin is unsafe."""
        zones = _backfill(
            _resolved("zone_live", BackfillTier.LIVE_FRESH, 0.72),
            _resolved("zone_ood_tunnel", BackfillTier.OOD_REJECTED_FALLBACK, 0.05, True, "OOD_MAHALANOBIS"),
        )
        packed, report = self._run(
            "batch_target",
            [_request("req_to_ood", "zone_live", "zone_ood_tunnel")],
            zones=zones,
        )
        receipt = report.receipts[0]
        self.assertEqual(receipt.status, ReceiptStatus.EXITED)
        self.assertEqual(receipt.decision, AdmissionDecision.EXIT_DISPATCH)
        self.assertEqual(receipt.reason, AdmissionReason.TARGET_ZONE_DISTORTED)
        self.assertIsNone(receipt.target_zone_id)
        self.assertEqual(receipt.target_zone_decision, AdmissionDecision.EXIT_DISPATCH)
        self.assertEqual(packed.batch_size, 0)
        self.assertEqual(report.capacity_units_consumed, 0)

    def test_exited_receipt_is_idempotent_too(self) -> None:
        reqs = [_request("req_city", "zone_city")]
        _, first = self._run("batch_exit_1", reqs)
        _, second = self._run("batch_exit_2", reqs)
        self.assertEqual(len(first.receipts), 1)
        self.assertEqual(len(second.receipts), 1)
        self.assertEqual(second.replayed_receipt_count, 1)
        self.assertEqual(second.receipts[0].status, ReceiptStatus.EXITED)


class TestLateArrivalIsolation(unittest.TestCase):
    """Late data for an already sealed window is rejected, not written back into receipts."""

    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmpdir.name) / "late.sqlite3"
        self.store = WatermarkWalStore(self.db_path)
        self.admission = DispatchAdmissionService(self.store)
        self.packer = DispatchBatchPackerService()
        self.window_start = 1733300300.0
        self.window_end = 1733300600.0
        self.cutoff = 1733300600.0
        self.stream_id = "stream_late_test"
        self.zones = _backfill(_resolved("zone_live", BackfillTier.LIVE_FRESH, 0.72))
        self.requests = [_request("req_late", "zone_live")]

    def tearDown(self) -> None:
        self.store.close()
        self.tmpdir.cleanup()

    def _run(self, batch_id: str, with_late: bool):
        from ride_eta_features.trip_watermark_gate.service import TripWatermarkGateService

        gate = TripWatermarkGateService(self.store)
        events = [
            {
                "event_id": "evt_on_time",
                "driver_id": "d1",
                "order_id": "o1",
                "zone_id": "zone_live",
                "district_id": "dist_test",
                "event_type": "gps_ping",
                "event_ts": 1733300580.0,
                "ingest_ts": 1733300581.0,
                "completion_ts": None,
                "surge_ratio": 1.2,
                "driver_wait_sec": 60.0,
                "pickup_eta_sec": 200.0,
                "supply_demand_gap": 0.0,
                "cruising_speed_kmh": 30.0,
            }
        ]
        if with_late:
            events.append(
                {
                    "event_id": "evt_late_backfill",
                    "driver_id": "d2",
                    "order_id": "o2",
                    "zone_id": "zone_live",
                    "district_id": "dist_test",
                    "event_type": "gps_ping",
                    "event_ts": 1733300330.0,
                    "ingest_ts": 1733300800.0,
                    "completion_ts": None,
                    "surge_ratio": 9.9,
                    "driver_wait_sec": 900.0,
                    "pickup_eta_sec": 5000.0,
                    "supply_demand_gap": -2.0,
                    "cruising_speed_kmh": 260.0,
                }
            )
        gate_result = gate.gate_stream(
            events=events,
            request_cutoff_ts=self.cutoff,
            window_sec=300.0,
            allowed_lateness_sec=45.0,
        )
        plan = self.admission.plan(
            batch_id=batch_id,
            stream_id=self.stream_id,
            request_cutoff_ts=self.cutoff,
            window_start=self.window_start,
            window_end=self.window_end,
            backfill_result=self.zones,
            requests=self.requests,
            evidence_event_ids=[e["event_id"] for e in events],
        )
        admitted = self.admission.admitted_zone_features(self.zones, plan.zone_rulings)
        packed = self.packer.pack_requests(batch_id, self.requests, admitted)
        report = self.admission.finalize(
            plan=plan,
            stream_id=self.stream_id,
            request_cutoff_ts=self.cutoff,
            window_start=self.window_start,
            window_end=self.window_end,
            packed_items=packed.items,
            gate_result=gate_result,
            version_id="v2.0",
            config_fingerprint="fp_v2",
            evidence_event_ids=[e["event_id"] for e in events],
        )
        return packed, report

    def test_late_batch_does_not_rewrite_issued_receipt(self) -> None:
        packed_first, first = self._run("late_batch_1", with_late=False)
        original = first.receipts[0]
        _, second = self._run("late_batch_2", with_late=True)
        replay = next(r for r in second.receipts if r.request_id == "req_late")

        self.assertTrue(second.sealed_existing)
        self.assertEqual(replay.receipt_id, original.receipt_id)
        self.assertEqual(replay.dispatch_score, original.dispatch_score)
        self.assertEqual(replay.fused_feature_vector, original.fused_feature_vector)
        self.assertEqual(replay.decision, original.decision)
        self.assertEqual(second.capacity_units_consumed, 0)
        self.assertEqual(packed_first.batch_size, 1)

        late = second.late_arrival_report
        self.assertGreaterEqual(late["record_count"], 1)
        self.assertIn("affected_request_ids", late)
        self.assertIn("req_late", late["affected_request_ids"])
        persisted_late = self.admission.list_late_arrivals()
        self.assertTrue(any(row["event_id"] == "evt_late_backfill" for row in persisted_late))
        self.assertEqual(
            self.store.table_counts()["dispatch_receipts"],
            1,
            "late data must not mint a second receipt for the same window",
        )


class TestPipelineAdmissionIntegration(unittest.TestCase):
    """End-to-end pipeline wires rulings into the packed batch and lineage manifest."""

    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmpdir.name) / "pipeline.sqlite3"
        self.store = WatermarkWalStore(self.db_path)
        self.service = RideFeatureLineageService(self.store)
        self.priors = _read_sample("zone_historical_priors.json")
        self.versions = _read_sample("transform_versions.json")
        self.stream = _read_sample("trip_stream_degraded.json")
        self.requests = _read_sample("dispatch_requests.json")["requests"] + [
            {
                "request_id": "disp_ood_007",
                "driver_id": "drv_8201",
                "zone_id": "zone_ood_tunnel",
                "target_zone_id": "zone_cbd_01",
                "route_detour_km": 2.2,
                "trajectory_steps": [[9.8, 840.0, 5400.0, -2.4, 265.0], [10.2, 880.0, 5600.0, -2.55, 272.0]],
            }
        ]

    def tearDown(self) -> None:
        self.store.close()
        self.tmpdir.cleanup()

    def test_degraded_pipeline_exits_ood_and_city_fallback_requests(self) -> None:
        result = self.service.execute_pipeline(
            stream_payload=self.stream,
            priors_payload=self.priors,
            versions_payload=self.versions,
            requests_payload=self.requests,
            batch_id="admission_e2e",
        )
        admission = result.admission_summary
        decisions = {z: r["decision"] for z, r in admission["zone_rulings"].items()}
        self.assertEqual(decisions["zone_ood_tunnel"], "EXIT_DISPATCH")
        self.assertEqual(decisions["zone_surge_const"], "EXIT_DISPATCH")
        self.assertEqual(decisions["zone_empty_dock"], "EXIT_DISPATCH")

        receipts = {r["request_id"]: r for r in admission["receipts"]}
        self.assertEqual(receipts["disp_ood_007"]["decision"], "EXIT_DISPATCH")
        self.assertEqual(receipts["disp_006"]["decision"], "EXIT_DISPATCH")
        self.assertEqual(receipts["disp_001"]["decision"], "PRIOR_BACKFILL")
        self.assertEqual(result.packed_batch["batch_size"], 5)
        self.assertNotIn(
            "disp_ood_007",
            {item["request_id"] for item in result.packed_batch["items"]},
        )
        self.assertEqual(result.manifest.exited_zone_count, 3)
        self.assertEqual(result.manifest.admission_exited_count, 2)
        self.assertTrue(result.manifest.batch_invariance_passed)

    def test_pipeline_retry_reuses_receipts_and_keeps_capacity(self) -> None:
        first = self.service.execute_pipeline(
            stream_payload=self.stream,
            priors_payload=self.priors,
            versions_payload=self.versions,
            requests_payload=self.requests,
            batch_id="retry_one",
        )
        second = self.service.execute_pipeline(
            stream_payload=self.stream,
            priors_payload=self.priors,
            versions_payload=None,
            requests_payload=self.requests,
            batch_id="retry_two",
        )
        self.assertFalse(first.admission_summary["sealed_existing"])
        self.assertTrue(second.admission_summary["sealed_existing"])
        self.assertEqual(second.admission_summary["new_receipt_count"], 0)
        self.assertEqual(second.admission_summary["capacity_units_consumed"], 0)
        self.assertEqual(second.packed_batch["batch_size"], 0)
        self.assertEqual(
            self.store.table_counts()["dispatch_receipts"],
            len(first.admission_summary["receipts"]),
        )
        self.assertEqual(first.manifest.admission_capacity_units, 5)
        self.assertEqual(second.manifest.admission_capacity_units, 0)


if __name__ == "__main__":
    unittest.main()
