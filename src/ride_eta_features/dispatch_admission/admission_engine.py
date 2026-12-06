"""Zone admission adjudication, sealed-window receipts, and request-id idempotency engine."""

from __future__ import annotations

import json
from dataclasses import replace
from typing import Any, Iterable, Sequence

from ride_eta_features.core.watermark_wal_db import WatermarkWalStore, canonical_digest
from ride_eta_features.dispatch_admission.contracts import (
    AdmissionBatchReport,
    AdmissionDecision,
    AdmissionPlan,
    AdmissionReason,
    DispatchReceipt,
    LateArrivalRecord,
    LateArrivalReport,
    PendingReceipt,
    ReceiptStatus,
    ZoneAdmissionRuling,
    ZoneAdmissionRuleConfig,
)
from ride_eta_features.trip_watermark_gate.contracts import WatermarkGateBatchResult
from ride_eta_features.zone_prior_backfill.contracts import (
    BackfillTier,
    ResolvedZoneFeature,
)

_REGIONAL_PRIOR_TIERS: frozenset[BackfillTier] = frozenset(
    {
        BackfillTier.ZONE_TIMESLOT_PRIOR,
        BackfillTier.DISTRICT_PRIOR,
    }
)


class DispatchAdmissionEngine:
    """Rules which timed-out or abnormal zones may dispatch on realtime, prior, or exit."""

    def __init__(
        self,
        store: WatermarkWalStore,
        rules: ZoneAdmissionRuleConfig | None = None,
        allowed_lateness_sec: float = 45.0,
    ) -> None:
        self._store = store
        self._rules = rules or ZoneAdmissionRuleConfig()
        self._allowed_lateness = float(allowed_lateness_sec)

    @property
    def rules(self) -> ZoneAdmissionRuleConfig:
        return self._rules

    @property
    def rules_fingerprint(self) -> str:
        return canonical_digest(self._rules.to_dict())

    @staticmethod
    def window_base_id(stream_id: str, request_cutoff_ts: float, window_start: float, window_end: float) -> str:
        """Stable identity of one stream's cutoff window; receipts may never cross this boundary."""
        digest = canonical_digest(
            {
                "stream_id": stream_id,
                "request_cutoff_ts": request_cutoff_ts,
                "window_start": window_start,
                "window_end": window_end,
            }
        )
        return f"win_{digest[:20]}"

    @staticmethod
    def _classify(
        resolved: ResolvedZoneFeature,
        rules: ZoneAdmissionRuleConfig,
    ) -> tuple[AdmissionDecision, AdmissionReason]:
        """Classify one resolved zone into realtime, prior-with-evidence, or exit."""
        if resolved.ood_rejected and rules.reject_ood_signal:
            if resolved.valid_event_count == 0:
                return AdmissionDecision.EXIT_DISPATCH, AdmissionReason.OOD_AND_TIMED_OUT_NO_TRUST
            if "MAHALANOBIS" in resolved.ood_reason:
                return AdmissionDecision.EXIT_DISPATCH, AdmissionReason.OOD_MAHALANOBIS_REJECTED
            return AdmissionDecision.EXIT_DISPATCH, AdmissionReason.OOD_PHYSICAL_BOUNDS_REJECTED

        tier = resolved.tier if isinstance(resolved.tier, BackfillTier) else BackfillTier(str(resolved.tier))

        # City-global fallback is deliberately NOT equivalent to a regional prior.
        if tier is BackfillTier.CITY_GLOBAL_PRIOR:
            if not rules.allow_city_fallback_when_region_missing:
                return AdmissionDecision.EXIT_DISPATCH, AdmissionReason.CITY_FALLBACK_WITHOUT_REGIONAL_COVERAGE
            # City-global coverage is weaker than regional evidence: it must clear its own floor.
            if resolved.calibrated_confidence < rules.min_city_prior_confidence:
                return AdmissionDecision.EXIT_DISPATCH, AdmissionReason.PRIOR_CONFIDENCE_FLOOR_SHORTFALL
            return AdmissionDecision.PRIOR_BACKFILL, AdmissionReason.CITY_FALLBACK_PRIOR_ADMITTED

        if tier in _REGIONAL_PRIOR_TIERS:
            if resolved.calibrated_confidence < rules.min_regional_prior_confidence:
                return AdmissionDecision.EXIT_DISPATCH, AdmissionReason.PRIOR_CONFIDENCE_FLOOR_SHORTFALL
            return AdmissionDecision.PRIOR_BACKFILL, AdmissionReason.PRIOR_TIMED_OUT_IN_DISTRIBUTION

        if tier is BackfillTier.BLENDED_SPARSE_ZONE:
            if not rules.allow_sparse_blended or resolved.calibrated_confidence < rules.min_regional_prior_confidence:
                return AdmissionDecision.EXIT_DISPATCH, AdmissionReason.PRIOR_CONFIDENCE_FLOOR_SHORTFALL
            return AdmissionDecision.PRIOR_BACKFILL, AdmissionReason.SPARSE_WITH_PRIOR

        if tier is BackfillTier.LIVE_FRESH:
            return AdmissionDecision.LIVE_REALTIME, AdmissionReason.LIVE_FRESH_IN_DISTRIBUTION
        # OOD_REJECTED_FALLBACK with rejection disabled, or unknown tier: fail closed on dispatch.
        return AdmissionDecision.EXIT_DISPATCH, AdmissionReason.OOD_AND_TIMED_OUT_NO_TRUST

    def _zone_watermark(self, zone_id: str) -> float | None:
        """Persisted watermark is the only durable evidence that the zone's window has settled."""
        with self._store.connection() as conn:
            row = conn.execute(
                "SELECT watermark_ts FROM zone_watermarks WHERE zone_id = ?",
                (zone_id,),
            ).fetchone()
        return None if row is None else float(row["watermark_ts"])

    def build_zone_rulings(
        self,
        resolved_zones: dict[str, ResolvedZoneFeature],
        window_start: float,
        window_end: float,
        now_ts: float | None = None,
        fleet_seal: bool = True,
    ) -> dict[str, ZoneAdmissionRuling]:
        """Derive immutable per-zone rulings from resolved backfill features for one window.

        Live freshness at ruling time is taken from the persisted rolling window settlement for
        this exact window (``zone_watermarks.watermark_ts >= window_end - allowed_lateness``),
        never from replayed arrivals, so a late-arriving batch cannot promote or demote a zone.
        """
        stamp = self._store.now_ts() if now_ts is None else float(now_ts)
        rules_fp = self.rules_fingerprint
        rulings: dict[str, ZoneAdmissionRuling] = {}
        for zone_id in sorted(resolved_zones):
            resolved = resolved_zones[zone_id]
            decision, reason = self._classify(resolved, self._rules)
            tier = resolved.tier if isinstance(resolved.tier, BackfillTier) else BackfillTier(str(resolved.tier))
            if decision is AdmissionDecision.LIVE_REALTIME and fleet_seal:
                settled_wm = self._zone_watermark(zone_id)
                # Live admission requires the zone's own window to be settled; replayed arrivals
                # into an already-cut window must not be treated as fresh real-time evidence.
                if settled_wm is None or settled_wm < float(window_end) - float(self._allowed_lateness):
                    decision, reason = AdmissionDecision.EXIT_DISPATCH, AdmissionReason.LIVE_UNSETTLED_WINDOW
            rulings[zone_id] = ZoneAdmissionRuling(
                zone_id=zone_id,
                district_id=resolved.district_id,
                window_start=float(window_start),
                window_end=float(window_end),
                decision=decision,
                reason=reason,
                prior_source_key=resolved.prior_source_key,
                zone_tier=tier.value,
                ood_rejected=resolved.ood_rejected,
                calibrated_confidence=float(resolved.calibrated_confidence),
                valid_event_count=int(resolved.valid_event_count),
                feature_vector=tuple(float(v) for v in resolved.feature_vector),
                reference_means=tuple(float(v) for v in resolved.reference_means),
                reference_stds=tuple(float(v) for v in resolved.reference_stds),
                version_id=resolved.version_id,
                config_fingerprint=resolved.config_fingerprint,
                rules_fingerprint=rules_fp,
                ruled_at=stamp,
            )
        return rulings

    def rulings_to_resolved(self, rulings: dict[str, ZoneAdmissionRuling]) -> dict[str, ResolvedZoneFeature]:
        """Reconstruct packer-facing resolved features from sealed rulings."""
        out: dict[str, ResolvedZoneFeature] = {}
        for zone_id, ruling in rulings.items():
            out[zone_id] = ResolvedZoneFeature(
                zone_id=zone_id,
                district_id=ruling.district_id,
                version_id=ruling.version_id,
                config_fingerprint=ruling.config_fingerprint,
                tier=BackfillTier(ruling.zone_tier),
                prior_source_key=ruling.prior_source_key,
                feature_vector=ruling.feature_vector,
                reference_means=ruling.reference_means,
                reference_stds=ruling.reference_stds,
                raw_confidence=0.0,
                calibrated_confidence=ruling.calibrated_confidence,
                ood_distance=0.0,
                ood_rejected=ruling.ood_rejected,
                ood_reason=ruling.reason.value,
                valid_event_count=ruling.valid_event_count,
            )
        return out

    # ------------------------------------------------------------------ persistence

    def _load_seal(self, window_base_id: str) -> dict[str, Any] | None:
        with self._store.connection() as conn:
            row = conn.execute(
                """
                SELECT seal_id, window_start, window_end, request_cutoff_ts, stream_id,
                       version_id, config_fingerprint, rules_fingerprint, sealed_at, rulings_json
                FROM dispatch_window_seals
                WHERE window_base_id = ?
                """,
                (window_base_id,),
            ).fetchone()
        if row is None:
            return None
        return {
            "seal_id": str(row["seal_id"]),
            "window_start": float(row["window_start"]),
            "window_end": float(row["window_end"]),
            "request_cutoff_ts": float(row["request_cutoff_ts"]),
            "stream_id": str(row["stream_id"]),
            "version_id": str(row["version_id"]),
            "config_fingerprint": str(row["config_fingerprint"]),
            "rules_fingerprint": str(row["rules_fingerprint"]),
            "sealed_at": float(row["sealed_at"]),
            "payload": json.loads(str(row["rulings_json"])),
        }

    def _persist_seal(
        self,
        window_base_id: str,
        stream_id: str,
        request_cutoff_ts: float,
        rulings: dict[str, ZoneAdmissionRuling],
        window_start: float,
        window_end: float,
        evidence_event_ids: Sequence[str],
        version_id: str,
        config_fingerprint: str,
    ) -> str:
        seal_id = f"seal_{canonical_digest({'window_base_id': window_base_id})[:20]}"
        now_ts = self._store.now_ts()
        payload = {
            "rulings": [r.to_dict() for r in rulings.values()],
            "evidence_event_ids": sorted(set(evidence_event_ids)),
        }
        with self._store.connection() as conn:
            conn.execute(
                """
                INSERT OR IGNORE INTO dispatch_window_seals (
                    seal_id, window_base_id, window_start, window_end, request_cutoff_ts,
                    stream_id, version_id, config_fingerprint, rules_fingerprint,
                    sealed_at, rulings_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    seal_id,
                    window_base_id,
                    window_start,
                    window_end,
                    float(request_cutoff_ts),
                    stream_id,
                    version_id,
                    config_fingerprint,
                    self.rules_fingerprint,
                    now_ts,
                    json.dumps(payload, sort_keys=True, ensure_ascii=False),
                ),
            )
        return seal_id

    def find_receipt(self, request_id: str, window_base_id: str) -> DispatchReceipt | None:
        with self._store.connection() as conn:
            row = conn.execute(
                """
                SELECT payload_json
                FROM dispatch_receipts
                WHERE request_id = ? AND window_base_id = ?
                """,
                (request_id, window_base_id),
            ).fetchone()
        if row is None:
            return None
        return DispatchReceipt.from_dict(json.loads(str(row["payload_json"])))

    def _persist_receipt(self, receipt: DispatchReceipt, window_base_id: str, seal_id: str) -> None:
        payload = receipt.to_dict()
        payload["replayed"] = False
        with self._store.connection() as conn:
            conn.execute(
                """
                INSERT OR IGNORE INTO dispatch_receipts (
                    receipt_id, request_id, window_base_id, seal_id, batch_id,
                    decision, status, capacity_units, recorded_at, payload_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    receipt.receipt_id,
                    receipt.request_id,
                    window_base_id,
                    seal_id,
                    receipt.batch_id,
                    receipt.decision.value,
                    receipt.status.value,
                    receipt.capacity_units,
                    receipt.recorded_at,
                    json.dumps(payload, sort_keys=True, ensure_ascii=False),
                ),
            )

    def _window_receipts(self, window_base_id: str) -> list[DispatchReceipt]:
        with self._store.connection() as conn:
            rows = conn.execute(
                "SELECT payload_json FROM dispatch_receipts WHERE window_base_id = ? ORDER BY request_id",
                (window_base_id,),
            ).fetchall()
        return [DispatchReceipt.from_dict(json.loads(str(r["payload_json"]))) for r in rows]

    def _persist_late(
        self,
        window_base_id: str,
        records: Iterable[LateArrivalRecord],
    ) -> None:
        now_ts = self._store.now_ts()
        with self._store.connection() as conn:
            for rec in records:
                late_id = f"late_{canonical_digest({'stream': rec.stream_id, 'event': rec.event_id, 'reason': rec.reason_code})[:20]}"
                conn.execute(
                    """
                    INSERT OR IGNORE INTO late_arrivals (
                        late_id, stream_id, event_id, zone_id, window_base_id,
                        payload_json, recorded_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        late_id,
                        rec.stream_id,
                        rec.event_id,
                        rec.zone_id,
                        window_base_id,
                        json.dumps(rec.to_dict(), sort_keys=True, ensure_ascii=False),
                        now_ts,
                    ),
                )

    # ------------------------------------------------------------------ planning

    @staticmethod
    def _request_triplet(raw: Any) -> tuple[str, str, str]:
        if isinstance(raw, str):
            return raw, raw, raw
        if isinstance(raw, dict):
            request_id = str(raw["request_id"])
            zone_id = str(raw["zone_id"])
            target = str(raw.get("target_zone_id", zone_id))
            return request_id, zone_id, target
        request_id = str(getattr(raw, "request_id"))
        zone_id = str(getattr(raw, "zone_id"))
        target = str(getattr(raw, "target_zone_id", zone_id))
        return request_id, zone_id, target

    def plan(
        self,
        batch_id: str,
        stream_id: str,
        request_cutoff_ts: float,
        window_start: float,
        window_end: float,
        resolved_zones: dict[str, ResolvedZoneFeature],
        requests: Sequence[Any],
        evidence_event_ids: Sequence[str] = (),
    ) -> AdmissionPlan:
        """Freeze or reuse zone rulings and classify every unique request before packing."""
        window_base = self.window_base_id(stream_id, request_cutoff_ts, window_start, window_end)
        seal = self._load_seal(window_base)
        sealed_existing = seal is not None

        if sealed_existing:
            assert seal is not None
            rulings = {
                raw["zone_id"]: ZoneAdmissionRuling.from_record(raw)
                for raw in seal["payload"].get("rulings", [])
            }
        else:
            rulings = self.build_zone_rulings(resolved_zones, window_start, window_end)

        seen: set[str] = set()
        pending: list[PendingReceipt] = []
        replays: list[DispatchReceipt] = []
        exited: list[str] = []
        packable: list[str] = []
        duplicates: list[str] = []
        now_ts = self._store.now_ts()

        for raw in requests:
            request_id, origin_zone, target_zone = self._request_triplet(raw)
            if request_id in seen:
                # A repeated request id must never punch a second capacity slot.
                duplicates.append(request_id)
                existing = self.find_receipt(request_id, window_base)
                if existing is not None:
                    replays.append(replace(existing, replayed=True, capacity_units=0))
                continue
            seen.add(request_id)

            existing = self.find_receipt(request_id, window_base)
            if existing is not None:
                replays.append(replace(existing, replayed=True, capacity_units=0))
                continue

            if origin_zone not in rulings:
                pending.append(
                    PendingReceipt(
                        request_id=request_id,
                        original_zone_id=origin_zone,
                        effective_zone_id=origin_zone,
                        decision=AdmissionDecision.EXIT_DISPATCH,
                        reason=AdmissionReason.MISSING_ZONE_FEATURE,
                        zone_tier="",
                        calibrated_confidence=0.0,
                        ood_rejected=False,
                        fallback_applied=False,
                        routing_target_zone_id=None,
                        target_zone_decision=None,
                        target_zone_tier="",
                    )
                )
                exited.append(request_id)
                continue

            origin_ruling = rulings[origin_zone]
            if origin_ruling.decision is AdmissionDecision.EXIT_DISPATCH:
                pending.append(
                    PendingReceipt(
                        request_id=request_id,
                        original_zone_id=origin_zone,
                        effective_zone_id=origin_zone,
                        decision=AdmissionDecision.EXIT_DISPATCH,
                        reason=origin_ruling.reason,
                        zone_tier=origin_ruling.zone_tier,
                        calibrated_confidence=origin_ruling.calibrated_confidence,
                        ood_rejected=origin_ruling.ood_rejected,
                        fallback_applied=False,
                        routing_target_zone_id=None,
                        target_zone_decision=None,
                        target_zone_tier="",
                    )
                )
                exited.append(request_id)
                continue

            target_ruling = rulings.get(target_zone)
            # A distorted destination zone must not receive a driver: exit rather than route silently.
            target_block_reason: AdmissionReason | None = None
            if target_zone != origin_zone:
                if target_ruling is None:
                    target_block_reason = AdmissionReason.MISSING_ZONE_FEATURE
                elif target_ruling.decision is AdmissionDecision.EXIT_DISPATCH:
                    target_block_reason = AdmissionReason.TARGET_ZONE_DISTORTED
                elif (
                    target_ruling.decision is AdmissionDecision.PRIOR_BACKFILL
                    and not self._rules.allow_prior_target_zone
                ):
                    target_block_reason = AdmissionReason.TARGET_ZONE_DISTORTED

            if target_block_reason is not None:
                pending.append(
                    PendingReceipt(
                        request_id=request_id,
                        original_zone_id=origin_zone,
                        effective_zone_id=origin_zone,
                        decision=AdmissionDecision.EXIT_DISPATCH,
                        reason=target_block_reason,
                        zone_tier=origin_ruling.zone_tier,
                        calibrated_confidence=origin_ruling.calibrated_confidence,
                        ood_rejected=origin_ruling.ood_rejected,
                        fallback_applied=False,
                        routing_target_zone_id=None,
                        target_zone_decision=None if target_ruling is None else target_ruling.decision,
                        target_zone_tier="" if target_ruling is None else target_ruling.zone_tier,
                    )
                )
                exited.append(request_id)
                continue

            pending.append(
                PendingReceipt(
                    request_id=request_id,
                    original_zone_id=origin_zone,
                    effective_zone_id=origin_zone,
                    decision=origin_ruling.decision,
                    reason=origin_ruling.reason,
                    zone_tier=origin_ruling.zone_tier,
                    calibrated_confidence=origin_ruling.calibrated_confidence,
                    ood_rejected=origin_ruling.ood_rejected,
                    fallback_applied=origin_ruling.decision is AdmissionDecision.PRIOR_BACKFILL,
                    routing_target_zone_id=target_zone,
                    target_zone_decision=None if target_ruling is None else target_ruling.decision,
                    target_zone_tier="" if target_ruling is None else target_ruling.zone_tier,
                )
            )
            packable.append(request_id)

        return AdmissionPlan(
            batch_id=batch_id,
            window_base_id=window_base,
            window_start=window_start,
            window_end=window_end,
            rules_fingerprint=self.rules_fingerprint,
            sealed_existing=sealed_existing,
            zone_rulings=rulings,
            pending=tuple(pending),
            replay_receipts=tuple(replays),
            packable_request_ids=tuple(packable),
            exited_request_ids=tuple(exited),
            duplicate_request_ids=tuple(duplicates),
        )

    def _receipt_id(self, request_id: str, batch_id: str, now_ts: float) -> str:
        digest = canonical_digest({"request_id": request_id, "batch_id": batch_id, "at": now_ts})
        return f"rcpt_{digest[:20]}"

    # ------------------------------------------------------------------ finalizing

    def finalize(
        self,
        plan: AdmissionPlan,
        packed_items: dict[str, Any],
        stream_id: str,
        request_cutoff_ts: float,
        window_start: float,
        window_end: float,
        gate_result: WatermarkGateBatchResult | None = None,
        version_id: str = "",
        config_fingerprint: str = "",
        evidence_event_ids: Sequence[str] = (),
    ) -> AdmissionBatchReport:
        """Seal the window, persist first-pass receipts, and never rewrite already-issued results."""
        window_base = plan.window_base_id
        now_ts = self._store.now_ts()
        if plan.sealed_existing:
            seal = self._load_seal(window_base)
        else:
            self._persist_seal(
                window_base_id=window_base,
                stream_id=stream_id,
                request_cutoff_ts=request_cutoff_ts,
                rulings=plan.zone_rulings,
                window_start=window_start,
                window_end=window_end,
                evidence_event_ids=evidence_event_ids,
                version_id=version_id,
                config_fingerprint=config_fingerprint,
            )
            seal = self._load_seal(window_base)
        seal_id = str(seal["seal_id"]) if seal else f"seal_{canonical_digest({'w': window_base})[:20]}"

        receipts: list[DispatchReceipt] = list(plan.replay_receipts)
        new_count = 0
        capacity = 0

        for pending in plan.pending:
            ruling = plan.zone_rulings.get(pending.effective_zone_id)
            fp = ruling.config_fingerprint if ruling else config_fingerprint
            if pending.decision is AdmissionDecision.EXIT_DISPATCH:
                receipt = self._build_receipt(
                    pending=pending,
                    batch_id=plan.batch_id,
                    window_start=window_start,
                    window_end=window_end,
                    status=ReceiptStatus.EXITED,
                    packed=None,
                    now_ts=now_ts,
                    config_fingerprint=fp,
                )
                receipts.append(receipt)
                self._persist_receipt(receipt, window_base, seal_id)
                new_count += 1
                continue

            packed = packed_items.get(pending.request_id)
            if packed is None:
                downgraded = replace(pending, decision=AdmissionDecision.EXIT_DISPATCH, reason=AdmissionReason.MISSING_ZONE_FEATURE)
                receipt = self._build_receipt(
                    pending=downgraded,
                    batch_id=plan.batch_id,
                    window_start=window_start,
                    window_end=window_end,
                    status=ReceiptStatus.EXITED,
                    packed=None,
                    now_ts=now_ts,
                    config_fingerprint=fp,
                )
                receipts.append(receipt)
                self._persist_receipt(receipt, window_base, seal_id)
                new_count += 1
                continue

            receipt = self._build_receipt(
                pending=pending,
                batch_id=plan.batch_id,
                window_start=window_start,
                window_end=window_end,
                status=ReceiptStatus.ACCEPTED,
                packed=packed,
                now_ts=now_ts,
                config_fingerprint=fp,
            )
            receipts.append(receipt)
            self._persist_receipt(receipt, window_base, seal_id)
            new_count += 1
            capacity += 1

        late_report = self._record_late_arrivals(
            stream_id=stream_id,
            window_base_id=window_base,
            request_cutoff_ts=request_cutoff_ts,
            window_start=window_start,
            window_end=window_end,
            gate_result=gate_result,
            sealed_existing=plan.sealed_existing,
        )

        merged: dict[str, DispatchReceipt] = {}
        for receipt in receipts:
            merged[receipt.request_id] = receipt
        ordered = tuple(merged[k] for k in sorted(merged))
        realtime = sum(
            1 for r in ordered
            if r.status is ReceiptStatus.ACCEPTED and r.decision is AdmissionDecision.LIVE_REALTIME
        )
        prior = sum(
            1 for r in ordered
            if r.status is ReceiptStatus.ACCEPTED and r.decision is AdmissionDecision.PRIOR_BACKFILL
        )
        exited = sum(1 for r in ordered if r.status is ReceiptStatus.EXITED)
        packable = tuple(
            r.request_id for r in ordered if r.status is ReceiptStatus.ACCEPTED and not r.replayed
        )

        return AdmissionBatchReport(
            batch_id=plan.batch_id,
            window_base_id=window_base,
            window_start=float(window_start),
            window_end=float(window_end),
            rules_fingerprint=self.rules_fingerprint,
            sealed_existing=plan.sealed_existing,
            new_receipt_count=new_count,
            replayed_receipt_count=len(plan.replay_receipts),
            realtime_count=realtime,
            prior_count=prior,
            exited_count=exited,
            capacity_units_consumed=capacity,
            receipts=ordered,
            zone_rulings=plan.zone_rulings,
            packable_request_ids=packable,
            exited_request_ids=tuple(r.request_id for r in ordered if r.status is ReceiptStatus.EXITED),
            duplicate_request_ids=plan.duplicate_request_ids,
            late_arrival_report=late_report.to_dict(),
        )

    def _build_receipt(
        self,
        pending: PendingReceipt,
        batch_id: str,
        window_start: float,
        window_end: float,
        status: ReceiptStatus,
        packed: Any,
        now_ts: float,
        config_fingerprint: str,
    ) -> DispatchReceipt:
        packed_score = None if packed is None else float(getattr(packed, "dispatch_score"))
        packed_vec = () if packed is None else tuple(float(v) for v in getattr(packed, "fused_feature_vector"))
        return DispatchReceipt(
            receipt_id=self._receipt_id(pending.request_id, batch_id, now_ts),
            request_id=pending.request_id,
            batch_id=batch_id,
            window_start=float(window_start),
            window_end=float(window_end),
            status=status,
            decision=pending.decision,
            replayed=False,
            capacity_units=1 if status is ReceiptStatus.ACCEPTED else 0,
            original_zone_id=pending.original_zone_id,
            effective_zone_id=pending.effective_zone_id,
            effective_decision=pending.decision,
            target_zone_id=pending.routing_target_zone_id,
            target_zone_decision=pending.target_zone_decision,
            target_zone_tier=pending.target_zone_tier,
            reason=pending.reason,
            zone_tier=pending.zone_tier,
            calibrated_confidence=pending.calibrated_confidence,
            ood_rejected=pending.ood_rejected,
            fallback_applied=pending.fallback_applied,
            dispatch_score=packed_score,
            fused_feature_vector=packed_vec,
            config_fingerprint=config_fingerprint,
            rules_fingerprint=self.rules_fingerprint,
            recorded_at=now_ts,
        )

    def _record_late_arrivals(
        self,
        stream_id: str,
        window_base_id: str,
        request_cutoff_ts: float,
        window_start: float,
        window_end: float,
        gate_result: WatermarkGateBatchResult | None,
        sealed_existing: bool,
    ) -> LateArrivalReport:
        """Persist evidence of late data arriving after a window's receipts were sealed."""
        affected = tuple(sorted(r.request_id for r in self._window_receipts(window_base_id)))
        if gate_result is None:
            return LateArrivalReport(
                stream_id=stream_id,
                request_cutoff_ts=request_cutoff_ts,
                window_start=window_start,
                window_end=window_end,
                affected_request_ids=affected,
            )

        records: list[LateArrivalRecord] = []
        if sealed_existing:
            seal = self._load_seal(window_base_id)
            baseline = set((seal or {}).get("payload", {}).get("evidence_event_ids", []))
            for decision in gate_result.late_decisions:
                ev = decision.event
                if ev.event_id in baseline:
                    # Already consumed by the sealed run; replaying it is not new late evidence.
                    continue
                if window_start <= ev.event_ts < window_end:
                    records.append(
                        LateArrivalRecord(
                            stream_id=stream_id,
                            event_id=ev.event_id,
                            zone_id=ev.zone_id,
                            event_ts=ev.event_ts,
                            ingest_ts=ev.ingest_ts,
                            window_start=window_start,
                            window_end=window_end,
                            late_by_sec=round(max(0.0, decision.effective_watermark_ts - ev.event_ts), 6),
                            reason_code=decision.reason_code,
                        )
                    )
            for ev in gate_result.valid_events:
                if ev.event_id not in baseline:
                    records.append(
                        LateArrivalRecord(
                            stream_id=stream_id,
                            event_id=ev.event_id,
                            zone_id=ev.zone_id,
                            event_ts=ev.event_ts,
                            ingest_ts=ev.ingest_ts,
                            window_start=window_start,
                            window_end=window_end,
                            late_by_sec=0.0,
                            reason_code="LATE_EVENT_AFTER_SEAL",
                        )
                    )
            self._persist_late(window_base_id, records)

        counts: dict[str, int] = {}
        for rec in records:
            counts[rec.reason_code] = counts.get(rec.reason_code, 0) + 1
        return LateArrivalReport(
            stream_id=stream_id,
            request_cutoff_ts=request_cutoff_ts,
            window_start=window_start,
            window_end=window_end,
            affected_request_ids=affected,
            record_count=len(records),
            reason_counts=counts,
            records=tuple(records),
        )

    # ------------------------------------------------------------------ read-side

    def list_receipts(self, request_id: str | None = None, limit: int = 100) -> list[dict[str, Any]]:
        clauses = "WHERE request_id = ?" if request_id else ""
        params: tuple[Any, ...] = (request_id,) if request_id else ()
        with self._store.connection() as conn:
            rows = conn.execute(
                f"""
                SELECT payload_json FROM dispatch_receipts
                {clauses}
                ORDER BY recorded_at DESC, request_id ASC
                LIMIT ?
                """,
                params + (max(1, int(limit)),),
            ).fetchall()
        return [json.loads(str(r["payload_json"])) for r in rows]

    def list_seals(self, limit: int = 50) -> list[dict[str, Any]]:
        with self._store.connection() as conn:
            rows = conn.execute(
                """
                SELECT seal_id, window_base_id, window_start, window_end, request_cutoff_ts,
                       stream_id, version_id, config_fingerprint, rules_fingerprint, sealed_at
                FROM dispatch_window_seals
                ORDER BY sealed_at DESC, seal_id ASC
                LIMIT ?
                """,
                (max(1, int(limit)),),
            ).fetchall()
        return [dict(r) for r in rows]

    def list_late_arrivals(self, limit: int = 100) -> list[dict[str, Any]]:
        with self._store.connection() as conn:
            rows = conn.execute(
                "SELECT payload_json FROM late_arrivals ORDER BY recorded_at DESC LIMIT ?",
                (max(1, int(limit)),),
            ).fetchall()
        return [json.loads(str(r["payload_json"])) for r in rows]
