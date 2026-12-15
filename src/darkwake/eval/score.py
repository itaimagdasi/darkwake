"""Score a run against the ground truth (DESIGN §8, point 3). Pure.

An alert **matches** a truth item when the type and the vessel(s) are equal, the event-time
intervals overlap, and the starts are within ``tol_ms`` (5 min). Per detector:

* **recall**: injected targets matched / targets;
* **precision**: of the alerts *on injected vessels*, the share that matches a target. An
  alert on a vessel the injection never touched is real data the engine found by itself,
  with no label: it is counted (``unscored_alerts``) but is neither right nor wrong here;
* **decoy false-positive rate**: decoys matched by any alert / decoys;
* **latency**: event-time delay from the start of an anomaly to its first alert, over matched
  targets (p50, p95, max). It includes the wait the design asks for (``T_GAP``, ``T_MIN``, the
  confirmation fix, ``ALLOWED_LATENESS``); ``floor_ms`` says how much of it is by design.

Attribution: a gap or teleport alert belongs to its vessel; a rendezvous alert belongs to the
injection when it involves the synthetic vessel.
"""

import math
from collections.abc import Collection, Mapping
from dataclasses import dataclass

from darkwake.domain.events import AnomalyEvent, AnomalyType, JsonValue
from darkwake.eval.truth import GroundTruth, TruthItem

DEFAULT_TOL_MS = 5 * 60_000
INF = 1 << 62


def matches(event: AnomalyEvent, item: TruthItem, tol_ms: int = DEFAULT_TOL_MS) -> bool:
    if (
        event.type is not item.type
        or event.mmsi != item.mmsi
        or event.other_mmsi != item.other_mmsi
    ):
        return False
    if abs(event.start_ts_ms - item.start_ts_ms) > tol_ms:
        return False
    end = INF if event.end_ts_ms is None else event.end_ts_ms  # still open: not over yet
    return event.start_ts_ms <= item.end_ts_ms + tol_ms and item.start_ts_ms - tol_ms <= end


def _percentile(sorted_values: list[int], q: float) -> int | None:
    if not sorted_values:
        return None
    return sorted_values[min(len(sorted_values) - 1, math.ceil(q * len(sorted_values)) - 1)]


@dataclass(frozen=True, slots=True)
class DetectorScore:
    type: AnomalyType
    targets: int
    decoys: int
    matched_targets: int
    alerts_on_injected: int
    true_alerts: int
    decoys_flagged: int
    unscored_alerts: int
    latency_ms: tuple[int, ...]  # one per matched target, sorted

    @property
    def recall(self) -> float | None:
        return self.matched_targets / self.targets if self.targets else None

    @property
    def precision(self) -> float | None:
        return self.true_alerts / self.alerts_on_injected if self.alerts_on_injected else None

    @property
    def decoy_fpr(self) -> float | None:
        return self.decoys_flagged / self.decoys if self.decoys else None

    def to_json(self, floor_ms: int | None = None) -> dict[str, JsonValue]:
        lat = list(self.latency_ms)
        return {
            "targets": self.targets,
            "decoys": self.decoys,
            "matched_targets": self.matched_targets,
            "recall": self.recall,
            "alerts_on_injected": self.alerts_on_injected,
            "true_alerts": self.true_alerts,
            "precision": self.precision,
            "decoys_flagged": self.decoys_flagged,
            "decoy_fpr": self.decoy_fpr,
            "unscored_alerts": self.unscored_alerts,
            "latency_p50_ms": _percentile(lat, 0.5),
            "latency_p95_ms": _percentile(lat, 0.95),
            "latency_max_ms": lat[-1] if lat else None,
            "latency_floor_ms": floor_ms,
        }


def score_type(
    type_: AnomalyType,
    truth: GroundTruth,
    events: Mapping[str, AnomalyEvent],
    emitted_at_ms: Mapping[str, int],
    tol_ms: int = DEFAULT_TOL_MS,
) -> DetectorScore:
    items = truth.of_type(type_)
    targets = [i for i in items if i.is_target]
    decoys = [i for i in items if not i.is_target]
    subjects: Collection[int] = {i.subject for i in items}
    alerts = sorted((e for e in events.values() if e.type is type_), key=lambda e: e.key)

    def on_injected(e: AnomalyEvent) -> bool:
        return e.mmsi in subjects or (e.other_mmsi is not None and e.other_mmsi in subjects)

    scored = [e for e in alerts if on_injected(e)]
    matched: dict[int, int] = {}  # target index -> first (earliest) emission
    flagged: set[int] = set()
    true_alerts = 0
    for e in scored:
        hit = False
        for n, t in enumerate(targets):
            if matches(e, t, tol_ms):
                hit = True
                emitted = emitted_at_ms[e.key]
                matched[n] = min(matched.get(n, emitted), emitted)
        true_alerts += hit
        flagged.update(n for n, d in enumerate(decoys) if matches(e, d, tol_ms))
    latency = sorted(max(0, matched[n] - targets[n].start_ts_ms) for n in matched)
    return DetectorScore(
        type=type_,
        targets=len(targets),
        decoys=len(decoys),
        matched_targets=len(matched),
        alerts_on_injected=len(scored),
        true_alerts=true_alerts,
        decoys_flagged=len(flagged),
        unscored_alerts=len(alerts) - len(scored),
        latency_ms=tuple(latency),
    )


def score_all(
    truth: GroundTruth,
    events: Mapping[str, AnomalyEvent],
    emitted_at_ms: Mapping[str, int],
    tol_ms: int = DEFAULT_TOL_MS,
) -> dict[AnomalyType, DetectorScore]:
    return {t: score_type(t, truth, events, emitted_at_ms, tol_ms) for t in AnomalyType}


def event_signature(e: AnomalyEvent) -> tuple[str, str, int, int | None]:
    """What "the same event" means for the disorder check: identity, state, and end time."""
    return (e.key, e.status.value, e.start_ts_ms, e.end_ts_ms)


def event_set_diff(
    a: Mapping[str, AnomalyEvent], b: Mapping[str, AnomalyEvent]
) -> tuple[list[str], list[str], list[str]]:
    """(only in a, only in b, in both but different), as event keys, sorted."""
    only_a = sorted(a.keys() - b.keys())
    only_b = sorted(b.keys() - a.keys())
    changed = sorted(
        k for k in a.keys() & b.keys() if event_signature(a[k]) != event_signature(b[k])
    )
    return only_a, only_b, changed
