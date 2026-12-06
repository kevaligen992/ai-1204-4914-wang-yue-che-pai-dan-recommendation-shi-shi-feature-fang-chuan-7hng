"""Public facade service for dispatch admission adjudication and idempotent receipts."""

from __future__ import annotations

from typing import Any, Sequence

from ride_eta_features.core.watermark_wal_db import WatermarkWalStore
from ride_eta_features.dispatch_admission.admission_engine import DispatchAdmissionEngine
from ride_eta_features.dispatch_admission.contracts import (
    AdmissionBatchReport,
    AdmissionDecision,
    AdmissionPlan,
    DispatchReceipt,
    ZoneAdmissionRuling,
    ZoneAdmissionRuleConfig,
)
from ride_eta_features.zone_prior_backfill.contracts import (
    BackfillBatchResult,
    ResolvedZoneFeature,
)


class DispatchAdmissionService:
    """Public service deciding which zones keep dispatching and sealing per-request receipts."""

    def __init__(
        self,
        store: WatermarkWalStore,
        policy_section: dict[str, Any] | None = None,
        allowed_lateness_sec: float = 45.0,
    ) -> None:
        self._store = store
        self._rules = ZoneAdmissionRuleConfig.from_dict(policy_section)
        self._engine = DispatchAdmissionEngine(
            store, rules=self._rules, allowed_lateness_sec=allowed_lateness_sec
        )

    @property
    def rules_fingerprint(self) -> str:
        return self._engine.rules_fingerprint

    def classify_zones(
        self,
        backfill_result: BackfillBatchResult,
        window_start: float,
        window_end: float,
        fleet_seal: bool = True,
    ) -> dict[str, ZoneAdmissionRuling]:
        """Adjudicate every resolved zone for one cutoff window without persisting anything."""
        return self._engine.build_zone_rulings(
            backfill_result.resolved_zones,
            window_start,
            window_end,
            fleet_seal=fleet_seal,
        )

    def plan(
        self,
        batch_id: str,
        stream_id: str,
        request_cutoff_ts: float,
        window_start: float,
        window_end: float,
        backfill_result: BackfillBatchResult | dict[str, ResolvedZoneFeature],
        requests: Sequence[Any],
        evidence_event_ids: Sequence[str] = (),
    ) -> AdmissionPlan:
        """Classify unique requests before packing; replays reuse already-issued receipts."""
        resolved = (
            backfill_result.resolved_zones
            if isinstance(backfill_result, BackfillBatchResult)
            else backfill_result
        )
        return self._engine.plan(
            batch_id=batch_id,
            stream_id=stream_id,
            request_cutoff_ts=request_cutoff_ts,
            window_start=window_start,
            window_end=window_end,
            resolved_zones=resolved,
            requests=requests,
            evidence_event_ids=evidence_event_ids,
        )

    def finalize(
        self,
        plan: AdmissionPlan,
        stream_id: str,
        request_cutoff_ts: float,
        window_start: float,
        window_end: float,
        packed_items: Sequence[Any] | dict[str, Any],
        gate_result: Any = None,
        version_id: str = "",
        config_fingerprint: str = "",
        evidence_event_ids: Sequence[str] = (),
    ) -> AdmissionBatchReport:
        """Persist receipts and the window seal; late data never rewrites issued receipts."""
        if isinstance(packed_items, dict):
            items = packed_items
        else:
            items = {str(getattr(item, "request_id")): item for item in packed_items}
        return self._engine.finalize(
            plan=plan,
            stream_id=stream_id,
            request_cutoff_ts=request_cutoff_ts,
            window_start=window_start,
            window_end=window_end,
            packed_items=items,
            gate_result=gate_result,
            version_id=version_id,
            config_fingerprint=config_fingerprint,
            evidence_event_ids=evidence_event_ids,
        )

    @staticmethod
    def filter_packable_requests(requests: Sequence[Any], packable_request_ids: Sequence[str]) -> list[Any]:
        """Keep only first-occurrence packable requests so a duplicate id cannot occupy two slots."""
        allowed = set(packable_request_ids)
        out: list[Any] = []
        seen: set[str] = set()
        for raw in requests:
            rid = DispatchAdmissionService._request_id(raw)
            if rid in seen or rid not in allowed:
                continue
            seen.add(rid)
            out.append(raw)
        return out

    @staticmethod
    def _request_id(raw: Any) -> str:
        if isinstance(raw, str):
            return raw
        if isinstance(raw, dict):
            return str(raw["request_id"])
        return str(getattr(raw, "request_id"))

    def admitted_zone_features(
        self,
        backfill_result: BackfillBatchResult,
        rulings: dict[str, ZoneAdmissionRuling],
    ) -> dict[str, ResolvedZoneFeature]:
        """Return only zones ruled packable; exited zones are withheld from packing entirely."""
        admitted = {
            zone_id: backfill_result.resolved_zones[zone_id]
            for zone_id in sorted(backfill_result.resolved_zones)
            if zone_id in rulings and rulings[zone_id].decision is not AdmissionDecision.EXIT_DISPATCH
        }
        return admitted

    def list_receipts(self, request_id: str | None = None, limit: int = 100) -> list[dict[str, Any]]:
        return self._engine.list_receipts(request_id=request_id, limit=limit)

    def list_seals(self, limit: int = 50) -> list[dict[str, Any]]:
        return self._engine.list_seals(limit=limit)

    def list_late_arrivals(self, limit: int = 100) -> list[dict[str, Any]]:
        return self._engine.list_late_arrivals(limit=limit)

    def get_receipt(
        self,
        request_id: str,
        stream_id: str,
        request_cutoff_ts: float,
        window_start: float,
        window_end: float,
    ) -> DispatchReceipt | None:
        """Fetch the already-issued receipt for one request in one sealed window, if any."""
        window_base = self._engine.window_base_id(
            stream_id, request_cutoff_ts, window_start, window_end
        )
        return self._engine.find_receipt(request_id, window_base)
