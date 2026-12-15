import { describe, expect, it } from "vitest";
import { flaggedMmsis, recentCount, replaySpeed, upsertEvent } from "./logic";
import type { AnomalyEvent } from "./types";

const ev = (id: string, start: string, over: Partial<AnomalyEvent> = {}): AnomalyEvent => ({
  id, type: "DARK_GAP", status: "OPEN", mmsi: 1, other_mmsi: null,
  start_ts: start, end_ts: null, score: 0.5, lat: 56, lon: 11, ...over,
});

describe("upsertEvent", () => {
  it("replaces a repeated id instead of duplicating it (at-least-once delivery)", () => {
    const open = ev("a", "2026-01-01T00:00:00Z");
    const closed = ev("a", "2026-01-01T00:00:00Z", { status: "CLOSED" });
    const list = upsertEvent(upsertEvent([], open), closed);
    expect(list).toHaveLength(1);
    expect(list[0]?.status).toBe("CLOSED");
  });
  it("keeps newest first and bounded", () => {
    let list: AnomalyEvent[] = [];
    for (let i = 0; i < 5; i++) list = upsertEvent(list, ev(`e${i}`, `2026-01-01T00:0${i}:00Z`), 3);
    expect(list.map((e) => e.id)).toEqual(["e4", "e3", "e2"]);
  });
});

describe("flaggedMmsis", () => {
  it("flags both ships of an open rendezvous and ignores closed events", () => {
    const set = flaggedMmsis([
      ev("a", "t", { type: "RENDEZVOUS", mmsi: 10, other_mmsi: 20 }),
      ev("b", "t", { status: "CLOSED", mmsi: 30 }),
    ]);
    expect([...set].sort()).toEqual([10, 20]);
  });
});

describe("replaySpeed", () => {
  it("is event time over wall time", () => expect(replaySpeed(0, 200_000, 2_000)).toBe(100));
  it("is unknown when the clock went backwards or no time passed", () => {
    expect(replaySpeed(5, 4, 1000)).toBeNull();
    expect(replaySpeed(0, 1, 0)).toBeNull();
  });
});

describe("recentCount", () => {
  it("counts only the last minute", () => expect(recentCount([0, 70_000, 119_000], 120_000)).toBe(2));
});
