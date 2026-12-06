"""Data contracts for dispatch admission rulings, sealed receipts, and request-id idempotency."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from enum import Enum
from typing import Any


class AdmissionDecision(str, Enum):
    """Dispatch eligibility class for one zone at one request-cutoff time window."""

    LIVE_REALTIME = "LIVE_REALTIME"
    PRIOR_BACKFILL = "PRIOR_BACKFILL"
    EXIT_DISPATCH = "EXIT_DISPATCH"


class AdmissionReason(str, Enum):
    """Explicit audit reason code attached to a zone admission ruling or receipt."""

    LIVE_FRESH_IN_DISTRIBUTION = "LIVE_FRESH_IN_DISTRIBUTION"
    LIVE_UNSETTLED_WINDOW = "LIVE_UNSETTLED_WINDOW"
    SPARSE_WITH_PRIOR = "SPARSE_WITH_PRIOR"
    PRIOR_TIMED_OUT_IN_DISTRIBUTION = "PRIOR_TIMED_OUT_IN_DISTRIBUTION"
    CITY_FALLBACK_PRIOR_ADMITTED = "CITY_FALLBACK_PRIOR_ADMITTED"
    PRIOR_CONFIDENCE_FLOOR_SHORTFALL = "PRIOR_CONFIDENCE_FLOOR_SHORTFALL"
    OOD_MAHALANOBIS_REJECTED = "OOD_MAHALANOBIS_REJECTED"
    OOD_PHYSICAL_BOUNDS_REJECTED = "OOD_PHYSICAL_BOUNDS_REJECTED"
    OOD_AND_TIMED_OUT_NO_TRUST = "OOD_AND_TIMED_OUT_NO_TRUST"
    CITY_FALLBACK_WITHOUT_REGIONAL_COVERAGE = "CITY_FALLBACK_WITHOUT_REGIONAL_COVERAGE"
    MISSING_ZONE_FEATURE = "MISSING_ZONE_FEATURE"
    TARGET_ZONE_DISTORTED = "TARGET_ZONE_DISTORTED"


class ReceiptStatus(str, Enum):
    """Lifecycle status of a per-request dispatch receipt."""

    ACCEPTED = "ACCEPTED"
    EXITED = "EXITED"


@dataclass(frozen=True)
class ZoneAdmissionRuleConfig:
    """Policy knobs controlling which abnormal zones may still dispatch with prior features."""

    min_regional_prior_confidence: float = 0.55
    min_city_prior_confidence: float = 0.58
    reject_ood_signal: bool = True
    allow_city_fallback_when_region_missing: bool = True
    allow_sparse_blended: bool = True
    allow_prior_target_zone: bool = True

    @classmethod
    def from_dict(cls, raw: dict[str, Any] | None) -> "ZoneAdmissionRuleConfig":
        cfg = raw or {}
        return cls(
            min_regional_prior_confidence=float(cfg.get("min_regional_prior_confidence", 0.55)),
            min_city_prior_confidence=float(cfg.get("min_city_prior_confidence", 0.58)),
            reject_ood_signal=bool(cfg.get("reject_ood_signal", True)),
            allow_city_fallback_when_region_missing=bool(
                cfg.get("allow_city_fallback_when_region_missing", True)
            ),
            allow_sparse_blended=bool(cfg.get("allow_sparse_blended", True)),
            allow_prior_target_zone=bool(cfg.get("allow_prior_target_zone", True)),
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class ZoneAdmissionRuling:
    """Immutable zone classification bound to the request-cutoff window and its input evidence."""

    zone_id: str
    district_id: str
    window_start: float
    window_end: float
    decision: AdmissionDecision
    reason: AdmissionReason
    prior_source_key: str
    zone_tier: str
    ood_rejected: bool
    calibrated_confidence: float
    valid_event_count: int
    feature_vector: tuple[float, float, float, float, float]
    reference_means: tuple[float, float, float, float, float]
    reference_stds: tuple[float, float, float, float, float]
    version_id: str
    config_fingerprint: str
    rules_fingerprint: str
    ruled_at: float

    @property
    def packable(self) -> bool:
        return self.decision is not AdmissionDecision.EXIT_DISPATCH

    def to_dict(self) -> dict[str, Any]:
        return {
            "zone_id": self.zone_id,
            "district_id": self.district_id,
            "window_start": self.window_start,
            "window_end": self.window_end,
            "decision": self.decision.value,
            "reason": self.reason.value,
            "prior_source_key": self.prior_source_key,
            "zone_tier": self.zone_tier,
            "ood_rejected": self.ood_rejected,
            "calibrated_confidence": self.calibrated_confidence,
            "valid_event_count": self.valid_event_count,
            "feature_vector": list(self.feature_vector),
            "reference_means": list(self.reference_means),
            "reference_stds": list(self.reference_stds),
            "version_id": self.version_id,
            "config_fingerprint": self.config_fingerprint,
            "rules_fingerprint": self.rules_fingerprint,
            "ruled_at": self.ruled_at,
        }

    @classmethod
    def from_record(cls, raw: dict[str, Any]) -> "ZoneAdmissionRuling":
        return cls(
            zone_id=str(raw["zone_id"]),
            district_id=str(raw.get("district_id", "")),
            window_start=float(raw["window_start"]),
            window_end=float(raw["window_end"]),
            decision=AdmissionDecision(str(raw["decision"])),
            reason=AdmissionReason(str(raw["reason"])),
            prior_source_key=str(raw["prior_source_key"]),
            zone_tier=str(raw["zone_tier"]),
            ood_rejected=bool(raw["ood_rejected"]),
            calibrated_confidence=float(raw["calibrated_confidence"]),
            valid_event_count=int(raw["valid_event_count"]),
            feature_vector=tuple(float(v) for v in raw["feature_vector"]),
            reference_means=tuple(float(v) for v in raw["reference_means"]),
            reference_stds=tuple(float(v) for v in raw["reference_stds"]),
            version_id=str(raw["version_id"]),
            config_fingerprint=str(raw["config_fingerprint"]),
            rules_fingerprint=str(raw["rules_fingerprint"]),
            ruled_at=float(raw["ruled_at"]),
        )


@dataclass(frozen=True)
class PendingReceipt:
    """First-pass admission verdict awaiting dispatch score and fused vector from packing."""

    request_id: str
    original_zone_id: str
    effective_zone_id: str
    decision: AdmissionDecision
    reason: AdmissionReason
    zone_tier: str
    calibrated_confidence: float
    ood_rejected: bool
    fallback_applied: bool
    routing_target_zone_id: str | None
    target_zone_decision: AdmissionDecision | None
    target_zone_tier: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "original_zone_id": self.original_zone_id,
            "effective_zone_id": self.effective_zone_id,
            "decision": self.decision.value,
            "reason": self.reason.value,
            "zone_tier": self.zone_tier,
            "calibrated_confidence": self.calibrated_confidence,
            "ood_rejected": self.ood_rejected,
            "fallback_applied": self.fallback_applied,
            "routing_target_zone_id": self.routing_target_zone_id,
            "target_zone_decision": None if self.target_zone_decision is None else self.target_zone_decision.value,
            "target_zone_tier": self.target_zone_tier,
        }


@dataclass(frozen=True)
class DispatchReceipt:
    """Per-request receipt distinguishing realtime, prior, and exited dispatch outcomes."""

    receipt_id: str
    request_id: str
    batch_id: str
    window_start: float
    window_end: float
    status: ReceiptStatus
    decision: AdmissionDecision
    replayed: bool
    capacity_units: int
    original_zone_id: str
    effective_zone_id: str
    effective_decision: AdmissionDecision
    target_zone_id: str | None
    target_zone_decision: AdmissionDecision | None
    target_zone_tier: str
    reason: AdmissionReason
    zone_tier: str
    calibrated_confidence: float
    ood_rejected: bool
    fallback_applied: bool
    dispatch_score: float | None
    fused_feature_vector: tuple[float, ...]
    config_fingerprint: str
    rules_fingerprint: str
    recorded_at: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "receipt_id": self.receipt_id,
            "request_id": self.request_id,
            "batch_id": self.batch_id,
            "window_start": self.window_start,
            "window_end": self.window_end,
            "status": self.status.value,
            "decision": self.decision.value,
            "replayed": self.replayed,
            "capacity_units": self.capacity_units,
            "original_zone_id": self.original_zone_id,
            "effective_zone_id": self.effective_zone_id,
            "effective_decision": self.effective_decision.value,
            "target_zone_id": self.target_zone_id,
            "target_zone_decision": None if self.target_zone_decision is None else self.target_zone_decision.value,
            "target_zone_tier": self.target_zone_tier,
            "reason": self.reason.value,
            "zone_tier": self.zone_tier,
            "calibrated_confidence": self.calibrated_confidence,
            "ood_rejected": self.ood_rejected,
            "fallback_applied": self.fallback_applied,
            "dispatch_score": self.dispatch_score,
            "fused_feature_vector": list(self.fused_feature_vector),
            "config_fingerprint": self.config_fingerprint,
            "rules_fingerprint": self.rules_fingerprint,
            "recorded_at": self.recorded_at,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "DispatchReceipt":
        target_decision = raw.get("target_zone_decision")
        return cls(
            receipt_id=str(raw["receipt_id"]),
            request_id=str(raw["request_id"]),
            batch_id=str(raw["batch_id"]),
            window_start=float(raw["window_start"]),
            window_end=float(raw["window_end"]),
            status=ReceiptStatus(str(raw["status"])),
            decision=AdmissionDecision(str(raw["decision"])),
            replayed=bool(raw.get("replayed", False)),
            capacity_units=int(raw.get("capacity_units", 0)),
            original_zone_id=str(raw["original_zone_id"]),
            effective_zone_id=str(raw["effective_zone_id"]),
            effective_decision=AdmissionDecision(str(raw["effective_decision"])),
            target_zone_id=None if raw.get("target_zone_id") is None else str(raw["target_zone_id"]),
            target_zone_decision=(
                None if target_decision is None else AdmissionDecision(str(target_decision))
            ),
            target_zone_tier=str(raw.get("target_zone_tier", "")),
            reason=AdmissionReason(str(raw["reason"])),
            zone_tier=str(raw["zone_tier"]),
            calibrated_confidence=float(raw["calibrated_confidence"]),
            ood_rejected=bool(raw["ood_rejected"]),
            fallback_applied=bool(raw["fallback_applied"]),
            dispatch_score=None if raw.get("dispatch_score") is None else float(raw["dispatch_score"]),
            fused_feature_vector=tuple(float(v) for v in (raw.get("fused_feature_vector") or ())),
            config_fingerprint=str(raw["config_fingerprint"]),
            rules_fingerprint=str(raw["rules_fingerprint"]),
            recorded_at=float(raw["recorded_at"]),
        )


@dataclass(frozen=True)
class AdmissionPlan:
    """Two-phase admission plan: packable subset plus pending receipts and idempotent replays."""

    batch_id: str
    window_base_id: str
    window_start: float
    window_end: float
    rules_fingerprint: str
    sealed_existing: bool
    zone_rulings: dict[str, ZoneAdmissionRuling] = field(default_factory=dict)
    pending: tuple[PendingReceipt, ...] = field(default_factory=tuple)
    replay_receipts: tuple[DispatchReceipt, ...] = field(default_factory=tuple)
    packable_request_ids: tuple[str, ...] = field(default_factory=tuple)
    exited_request_ids: tuple[str, ...] = field(default_factory=tuple)
    duplicate_request_ids: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "window_base_id": self.window_base_id,
            "window_start": self.window_start,
            "window_end": self.window_end,
            "rules_fingerprint": self.rules_fingerprint,
            "sealed_existing": self.sealed_existing,
            "zone_rulings": {z: v.to_dict() for z, v in sorted(self.zone_rulings.items())},
            "pending": [p.to_dict() for p in self.pending],
            "replay_receipts": [r.to_dict() for r in self.replay_receipts],
            "packable_request_ids": list(self.packable_request_ids),
            "exited_request_ids": list(self.exited_request_ids),
            "duplicate_request_ids": list(self.duplicate_request_ids),
        }


@dataclass(frozen=True)
class AdmissionBatchReport:
    """Aggregate admission result for one request batch at one sealed time window."""

    batch_id: str
    window_base_id: str
    window_start: float
    window_end: float
    rules_fingerprint: str
    sealed_existing: bool
    new_receipt_count: int
    replayed_receipt_count: int
    realtime_count: int
    prior_count: int
    exited_count: int
    capacity_units_consumed: int
    receipts: tuple[DispatchReceipt, ...] = field(default_factory=tuple)
    zone_rulings: dict[str, ZoneAdmissionRuling] = field(default_factory=dict)
    packable_request_ids: tuple[str, ...] = field(default_factory=tuple)
    exited_request_ids: tuple[str, ...] = field(default_factory=tuple)
    duplicate_request_ids: tuple[str, ...] = field(default_factory=tuple)
    late_arrival_report: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "window_base_id": self.window_base_id,
            "window_start": self.window_start,
            "window_end": self.window_end,
            "rules_fingerprint": self.rules_fingerprint,
            "sealed_existing": self.sealed_existing,
            "new_receipt_count": self.new_receipt_count,
            "replayed_receipt_count": self.replayed_receipt_count,
            "realtime_count": self.realtime_count,
            "prior_count": self.prior_count,
            "exited_count": self.exited_count,
            "capacity_units_consumed": self.capacity_units_consumed,
            "receipts": [r.to_dict() for r in self.receipts],
            "zone_rulings": {z: v.to_dict() for z, v in sorted(self.zone_rulings.items())},
            "packable_request_ids": list(self.packable_request_ids),
            "exited_request_ids": list(self.exited_request_ids),
            "duplicate_request_ids": list(self.duplicate_request_ids),
            "late_arrival_report": dict(self.late_arrival_report),
        }


@dataclass(frozen=True)
class LateArrivalRecord:
    """Audit record of telemetry arriving after its time window receipts were sealed."""

    stream_id: str
    event_id: str
    zone_id: str
    event_ts: float
    ingest_ts: float
    window_start: float
    window_end: float
    late_by_sec: float
    reason_code: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class LateArrivalReport:
    """Rejected-late-arrival evidence bound to the already-issued receipts of the same window."""

    stream_id: str
    request_cutoff_ts: float
    window_start: float
    window_end: float
    affected_request_ids: tuple[str, ...] = field(default_factory=tuple)
    record_count: int = 0
    reason_counts: dict[str, int] = field(default_factory=dict)
    records: tuple[LateArrivalRecord, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "stream_id": self.stream_id,
            "request_cutoff_ts": self.request_cutoff_ts,
            "window_start": self.window_start,
            "window_end": self.window_end,
            "affected_request_ids": list(self.affected_request_ids),
            "record_count": self.record_count,
            "reason_counts": dict(self.reason_counts),
            "records": [r.to_dict() for r in self.records],
        }
