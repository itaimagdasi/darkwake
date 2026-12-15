"""Ground truth of an injected replay (DESIGN §8): what was planted, and what must stay quiet.

Two kinds of items. A *target* is an anomaly the engine must report. A *decoy* looks like
one but must not be reported: a single-fix GPS outlier (the confirmation logic's test), a
vessel pair that parts before ``T_MIN``, a pair that stays just outside ``D``.

``subject`` is the vessel an alert is attributed to when computing precision: the vessel
the injection changed (the synthetic one for a rendezvous). An alert on any other vessel is
real data the engine found by itself; with no label it can be neither right nor wrong
(§8, first paragraph), so it is reported separately and not counted here.

Pure: no I/O. (The JSON form is plain data; reading and writing files is the shell's job.)
"""

from dataclasses import dataclass, field
from typing import Final

from darkwake.domain.events import AnomalyType, JsonValue

DECOY_GLITCH: Final = "glitch"
DECOY_SHORT_STAY: Final = "short_stay"
DECOY_WIDE_STAY: Final = "wide_stay"
TRUTH_VERSION: Final = 1


@dataclass(frozen=True, slots=True)
class TruthItem:
    type: AnomalyType
    mmsi: int
    start_ts_ms: int
    end_ts_ms: int
    subject: int
    other_mmsi: int | None = None  # RENDEZVOUS only, mmsi < other_mmsi
    decoy: str | None = None  # None = a target

    def __post_init__(self) -> None:
        if self.end_ts_ms < self.start_ts_ms:
            raise ValueError("end precedes start")
        if self.other_mmsi is not None and self.other_mmsi <= self.mmsi:
            raise ValueError("other_mmsi must be greater than mmsi")
        if (self.other_mmsi is not None) != (self.type is AnomalyType.RENDEZVOUS):
            raise ValueError("only RENDEZVOUS has a second vessel")

    @property
    def is_target(self) -> bool:
        return self.decoy is None

    def to_json(self) -> dict[str, JsonValue]:
        return {
            "type": self.type.value,
            "mmsi": self.mmsi,
            "other_mmsi": self.other_mmsi,
            "start_ts_ms": self.start_ts_ms,
            "end_ts_ms": self.end_ts_ms,
            "subject": self.subject,
            "decoy": self.decoy,
        }

    @classmethod
    def from_json(cls, data: dict[str, JsonValue]) -> "TruthItem":
        other = data["other_mmsi"]
        decoy = data["decoy"]
        return cls(
            type=AnomalyType(str(data["type"])),
            mmsi=int(str(data["mmsi"])),
            start_ts_ms=int(str(data["start_ts_ms"])),
            end_ts_ms=int(str(data["end_ts_ms"])),
            subject=int(str(data["subject"])),
            other_mmsi=None if other is None else int(str(other)),
            decoy=None if decoy is None else str(decoy),
        )


@dataclass(frozen=True, slots=True)
class GroundTruth:
    seed: int
    items: tuple[TruthItem, ...]
    meta: dict[str, JsonValue] = field(default_factory=dict)

    def of_type(self, type_: AnomalyType) -> tuple[TruthItem, ...]:
        return tuple(i for i in self.items if i.type is type_)

    def to_json(self) -> dict[str, JsonValue]:
        return {
            "v": TRUTH_VERSION,
            "seed": self.seed,
            "meta": self.meta,
            "items": [i.to_json() for i in self.items],
        }

    @classmethod
    def from_json(cls, data: dict[str, JsonValue]) -> "GroundTruth":
        if data.get("v") != TRUTH_VERSION:
            raise ValueError(f"ground truth v={data.get('v')!r}, need {TRUTH_VERSION}")
        items = data["items"]
        meta = data["meta"]
        assert isinstance(items, list)
        assert isinstance(meta, dict)
        return cls(
            seed=int(str(data["seed"])),
            items=tuple(TruthItem.from_json(i) for i in items if isinstance(i, dict)),
            meta=meta,
        )
