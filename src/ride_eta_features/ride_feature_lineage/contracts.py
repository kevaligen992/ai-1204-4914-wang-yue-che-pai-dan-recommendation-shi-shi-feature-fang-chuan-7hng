"""Data contracts for cross-module feature lineage manifests and conservation verification."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass(frozen=True)
class ConservationCheck:
    """Exact event conservation balance across watermark gate, quarantine isolator, and encoder."""

    ingested_total: int
    valid_encoded: int
    quarantined_late: int
    future_blocked: int
    out_of_window: int
    quarantined_persisted: int
    conservation_ok: bool
    discrepancy: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class LineageRunManifest:
    """Complete auditable manifest binding watermarks, operator version, quarantine, backfill, and batch checksum."""

    run_id: str
    stream_id: str
    request_cutoff_ts: float
    active_version_id: str
    config_fingerprint: str
    conservation: ConservationCheck
    zone_watermarks: dict[str, float] = field(default_factory=dict)
    quarantine_reason_counts: dict[str, int] = field(default_factory=dict)
    empty_positive_bucket_count: int = 0
    cache_hits: int = 0
    cache_misses: int = 0
    cache_invalidations: int = 0
    live_zone_count: int = 0
    backfilled_zone_count: int = 0
    ood_rejected_count: int = 0
    admitted_zone_count: int = 0
    exited_zone_count: int = 0
    batch_id: str = ""
    batch_size: int = 0
    batch_checksum: str = ""
    batch_invariance_passed: bool = True
    max_batch_invariance_diff: float = 0.0
    admission_window_base_id: str = ""
    admission_sealed_existing: bool = False
    admission_new_receipt_count: int = 0
    admission_replayed_receipt_count: int = 0
    admission_duplicate_request_ids: tuple[str, ...] = ()
    admission_realtime_count: int = 0
    admission_prior_count: int = 0
    admission_exited_count: int = 0
    admission_capacity_units: int = 0
    exited_zone_ids: tuple[str, ...] = ()
    late_arrival_count: int = 0
    export_path: str | None = None
    created_at: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "stream_id": self.stream_id,
            "request_cutoff_ts": self.request_cutoff_ts,
            "active_version_id": self.active_version_id,
            "config_fingerprint": self.config_fingerprint,
            "conservation": self.conservation.to_dict(),
            "zone_watermarks": dict(self.zone_watermarks),
            "quarantine_reason_counts": dict(self.quarantine_reason_counts),
            "empty_positive_bucket_count": self.empty_positive_bucket_count,
            "cache_hits": self.cache_hits,
            "cache_misses": self.cache_misses,
            "cache_invalidations": self.cache_invalidations,
            "live_zone_count": self.live_zone_count,
            "backfilled_zone_count": self.backfilled_zone_count,
            "ood_rejected_count": self.ood_rejected_count,
            "admitted_zone_count": self.admitted_zone_count,
            "exited_zone_count": self.exited_zone_count,
            "batch_id": self.batch_id,
            "batch_size": self.batch_size,
            "batch_checksum": self.batch_checksum,
            "batch_invariance_passed": self.batch_invariance_passed,
            "max_batch_invariance_diff": self.max_batch_invariance_diff,
            "admission_window_base_id": self.admission_window_base_id,
            "admission_sealed_existing": self.admission_sealed_existing,
            "admission_new_receipt_count": self.admission_new_receipt_count,
            "admission_replayed_receipt_count": self.admission_replayed_receipt_count,
            "admission_duplicate_request_ids": list(self.admission_duplicate_request_ids),
            "admission_realtime_count": self.admission_realtime_count,
            "admission_prior_count": self.admission_prior_count,
            "admission_exited_count": self.admission_exited_count,
            "admission_capacity_units": self.admission_capacity_units,
            "exited_zone_ids": list(self.exited_zone_ids),
            "late_arrival_count": self.late_arrival_count,
            "export_path": self.export_path,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class PipelineExecutionResult:
    """End-to-end execution bundle combining lineage manifest with stage summaries and packed batch."""

    manifest: LineageRunManifest
    gate_summary: dict[str, Any]
    isolator_summary: dict[str, Any]
    encoding_summary: dict[str, Any]
    backfill_summary: dict[str, Any]
    packed_batch: dict[str, Any]
    invariance_audit: dict[str, Any]
    admission_summary: dict[str, Any] = field(default_factory=dict)
    zone_dossier: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "manifest": self.manifest.to_dict(),
            "gate_summary": self.gate_summary,
            "isolator_summary": self.isolator_summary,
            "encoding_summary": self.encoding_summary,
            "backfill_summary": self.backfill_summary,
            "packed_batch": self.packed_batch,
            "invariance_audit": self.invariance_audit,
            "admission_summary": self.admission_summary,
            "zone_dossier": self.zone_dossier,
        }
