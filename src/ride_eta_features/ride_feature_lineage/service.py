"""Public facade service orchestrating cross-module lineage verification and end-to-end feature execution."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from typing import Any, Sequence

from ride_eta_features.core.watermark_wal_db import WatermarkWalStore, load_policy
from ride_eta_features.delayed_ping_isolator.service import DelayedPingIsolatorService
from ride_eta_features.dispatch_admission.contracts import (
    AdmissionBatchReport,
    AdmissionDecision,
)
from ride_eta_features.dispatch_admission.service import DispatchAdmissionService
from ride_eta_features.dispatch_batch_packer.contracts import BatchInvarianceAudit
from ride_eta_features.dispatch_batch_packer.service import DispatchBatchPackerService
from ride_eta_features.ride_feature_lineage.contracts import (
    LineageRunManifest,
    PipelineExecutionResult,
)
from ride_eta_features.ride_feature_lineage.lineage_ledger import LineageLedgerEngine
from ride_eta_features.rolling_supply_encoder.service import RollingSupplyEncoderService
from ride_eta_features.transform_ver_router.contracts import TransformVersionSpec
from ride_eta_features.transform_ver_router.service import TransformVersionRouterService
from ride_eta_features.trip_watermark_gate.service import TripWatermarkGateService
from ride_eta_features.zone_prior_backfill.contracts import PriorTable
from ride_eta_features.zone_prior_backfill.service import ZonePriorBackfillService


class RideFeatureLineageService:
    """Coordinates M1..M6 via public service facades and persists verified lineage manifests."""

    def __init__(
        self,
        store: WatermarkWalStore,
        policy: dict[str, Any] | None = None,
    ) -> None:
        self._store = store
        self._policy = policy if policy is not None else load_policy()
        wm_cfg = self._policy.get("watermark", {})
        router_cfg = self._policy.get("transform_router", {})
        enc_cfg = self._policy.get("rolling_encoder", {})

        self.watermark_gate = TripWatermarkGateService(
            store=store,
            default_allowed_lateness_sec=float(wm_cfg.get("allowed_lateness_sec", 45.0)),
        )
        self.isolator = DelayedPingIsolatorService(store=store)
        self.version_router = TransformVersionRouterService(
            store=store,
            default_family=str(router_cfg.get("default_family", "dispatch_supply_eta")),
        )
        self.supply_encoder = RollingSupplyEncoderService(
            store=store,
            default_eps=float(enc_cfg.get("variance_eps", 1e-6)),
            min_valid_events_fresh=int(enc_cfg.get("min_valid_events_fresh", 3)),
            max_freshness_lag_sec=float(enc_cfg.get("max_freshness_lag_sec", 120.0)),
        )
        self.prior_backfill = ZonePriorBackfillService(
            policy_section=self._policy.get("prior_backfill", {}),
        )
        self.batch_packer = DispatchBatchPackerService(
            policy_section=self._policy.get("batch_packer", {}),
        )
        admission_cfg = dict(self._policy.get("dispatch_admission", {}) or {})
        admission_cfg.setdefault(
            "reject_ood_signal",
            bool(self._policy.get("prior_backfill", {}).get("reject_ood_signal_on_dispatch", True)),
        )
        self.admission_rule_config = admission_cfg
        self.dispatch_admission = DispatchAdmissionService(
            store=store,
            policy_section=admission_cfg,
            allowed_lateness_sec=float(wm_cfg.get("allowed_lateness_sec", 45.0)),
        )
        self._ledger = LineageLedgerEngine(store=store)

    def execute_pipeline(
        self,
        stream_payload: dict[str, Any],
        priors_payload: dict[str, Any] | PriorTable,
        versions_payload: dict[str, Any] | None,
        requests_payload: Sequence[dict[str, Any]],
        batch_id: str = "dispatch_batch",
        export_dir: str | Path | None = None,
        use_cache: bool = True,
    ) -> PipelineExecutionResult:
        """Run full cross-module pipeline: version route -> watermark gate -> quarantine -> encode -> backfill -> pack -> lineage."""
        cutoff = float(stream_payload["request_cutoff_ts"])
        window_sec = float(stream_payload.get("window_sec", 300.0))
        allowed_lateness = float(stream_payload.get("allowed_lateness_sec", 45.0))
        stream_id = str(stream_payload.get("stream_id", "stream_ad_hoc"))

        if versions_payload is not None:
            self.version_router.register_catalog(
                versions=versions_payload.get("versions", []),
                dag_edges=versions_payload.get("dag_edges"),
            )
            family = str(versions_payload.get("family", "dispatch_supply_eta"))
        else:
            family = str(self._policy.get("transform_router", {}).get("default_family", "dispatch_supply_eta"))

        active_version = self.version_router.resolve_active(at_ts=cutoff, family=family)
        if active_version is None:
            active_version = self.version_router.register_version(
                TransformVersionSpec(
                    version_id="v_default_runtime",
                    family=family,
                    code_version="1.0.0",
                    effective_from=cutoff - 86400.0,
                    effective_to=cutoff + 86400.0,
                    params={"window_sec": window_sec, "variance_eps": 1e-6, "clip_zscore": 5.0},
                )
            ).version

        gate_result = self.watermark_gate.gate_stream(
            events=stream_payload.get("events", []),
            request_cutoff_ts=cutoff,
            window_sec=window_sec,
            allowed_lateness_sec=allowed_lateness,
            initial_watermarks=stream_payload.get("initial_watermarks"),
            persist_watermark=True,
        )
        isolator_report = self.isolator.quarantine_from_gate(gate_result)

        prior_table = (
            priors_payload
            if isinstance(priors_payload, PriorTable)
            else PriorTable.from_dict(priors_payload)
        )
        req_zones = {str(r["zone_id"]) for r in requests_payload} | {
            str(r.get("target_zone_id", r["zone_id"])) for r in requests_payload
        }
        stream_zones = {d.event.zone_id for d in gate_result.all_decisions}
        target_zones = sorted(req_zones | stream_zones)

        encoding_result = self.supply_encoder.encode_from_gate(
            gate_result=gate_result,
            version=active_version,
            target_zones=target_zones,
            zone_to_district=prior_table.zone_to_district,
            use_cache=use_cache,
        )
        backfill_result = self.prior_backfill.resolve_from_encoding(encoding_result, prior_table)

        window = gate_result.window
        evidence_ids = [d.event.event_id for d in gate_result.all_decisions]
        admission_plan = self.dispatch_admission.plan(
            batch_id=batch_id,
            stream_id=stream_id,
            request_cutoff_ts=cutoff,
            window_start=window.window_start,
            window_end=window.window_end,
            backfill_result=backfill_result,
            requests=requests_payload,
            evidence_event_ids=evidence_ids,
        )

        admitted_zones = self.dispatch_admission.admitted_zone_features(
            backfill_result, admission_plan.zone_rulings
        )
        packable_requests = self.dispatch_admission.filter_packable_requests(
            requests_payload, admission_plan.packable_request_ids
        )
        packed_batch = self.batch_packer.pack_requests(batch_id, packable_requests, admitted_zones)
        invariance_audit = self._audit_invariance(batch_id, packable_requests, admitted_zones)

        admission_report = self.dispatch_admission.finalize(
            plan=admission_plan,
            stream_id=stream_id,
            request_cutoff_ts=cutoff,
            window_start=window.window_start,
            window_end=window.window_end,
            packed_items=packed_batch.items,
            gate_result=gate_result,
            version_id=active_version.version_id,
            config_fingerprint=active_version.config_fingerprint,
            evidence_event_ids=evidence_ids,
        )
        backfill_view = self._admitted_backfill_view(backfill_result, admission_report)

        manifest: LineageRunManifest = self._ledger.build_and_persist_manifest(
            stream_id=stream_id,
            active_version=active_version,
            gate_result=gate_result,
            isolator_report=isolator_report,
            encoding_result=encoding_result,
            backfill_result=backfill_view,
            packed_batch=packed_batch,
            invariance_audit=invariance_audit,
            admission_report=admission_report,
            export_dir=export_dir,
        )

        return PipelineExecutionResult(
            manifest=manifest,
            gate_summary=gate_result.summary_dict(),
            isolator_summary=isolator_report.to_dict(),
            encoding_summary=encoding_result.to_dict(),
            backfill_summary=backfill_view.to_dict(),
            packed_batch=packed_batch.to_dict(),
            invariance_audit=invariance_audit.to_dict(),
            admission_summary=admission_report.to_dict(),
            zone_dossier=self.zone_admission_dossier(backfill_result, admission_report),
        )

    @staticmethod
    def _admitted_backfill_view(
        backfill_result: Any,
        admission_report: AdmissionBatchReport,
    ) -> Any:
        """Expose only packable zones in the stage summary, keeping counts consistent with receipts."""
        admitted = {
            zone_id: resolved
            for zone_id, resolved in backfill_result.resolved_zones.items()
            if zone_id in admission_report.zone_rulings
            and admission_report.zone_rulings[zone_id].decision is not AdmissionDecision.EXIT_DISPATCH
        }
        live = sum(1 for r in admitted.values() if r.tier.value == "LIVE_FRESH")
        return replace(
            backfill_result,
            resolved_zones=admitted,
            live_zone_count=live,
            backfilled_zone_count=len(admitted) - live,
            ood_rejected_count=sum(1 for r in admitted.values() if r.ood_rejected),
        )

    def _audit_invariance(self, batch_id: str, requests: Sequence[Any], zones: dict[str, Any]) -> Any:
        if not requests:
            return BatchInvarianceAudit(
                batch_size=0,
                padded_seq_len=0,
                atol=self.batch_packer.invariance_atol,
                max_vector_abs_diff=0.0,
                max_score_abs_diff=0.0,
                passed=True,
            )
        return self.batch_packer.verify_invariance(batch_id, requests, zones)

    def zone_admission_dossier(
        self,
        backfill_result: Any,
        admission_report: AdmissionBatchReport,
    ) -> dict[str, Any]:
        """Full per-zone evidence: raw backfill tier plus the dispatch admission verdict."""
        return {
            zone_id: {
                "backfill": backfill_result.resolved_zones[zone_id].to_dict(),
                "admission": (
                    None
                    if zone_id not in admission_report.zone_rulings
                    else admission_report.zone_rulings[zone_id].to_dict()
                ),
            }
            for zone_id in sorted(backfill_result.resolved_zones)
        }

    def get_run(self, run_id: str) -> dict[str, Any] | None:
        return self._ledger.get_run(run_id)

    def list_runs(self, limit: int = 50) -> list[dict[str, Any]]:
        return self._ledger.list_runs(limit=limit)

    def export_run(self, run_id: str, output_path: str | Path) -> Path:
        return self._ledger.export_run_atomic(run_id, output_path)
