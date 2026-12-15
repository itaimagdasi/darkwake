// Pure helpers, kept apart from React and the map so they can be tested without a browser.
import type { AnomalyEvent } from "./types";

/** Insert or replace by id (delivery is at-least-once), newest start first, bounded. */
export function upsertEvent(list: AnomalyEvent[], e: AnomalyEvent, max = 200): AnomalyEvent[] {
  const next = [e, ...list.filter((x) => x.id !== e.id)];
  next.sort((a, b) => (a.start_ts < b.start_ts ? 1 : a.start_ts > b.start_ts ? -1 : a.id < b.id ? 1 : -1));
  return next.slice(0, max);
}

/** MMSIs of vessels involved in an anomaly that is still open. */
export function flaggedMmsis(events: AnomalyEvent[]): Set<number> {
  const out = new Set<number>();
  for (const e of events) {
    if (e.status !== "OPEN") continue;
    out.add(e.mmsi);
    if (e.other_mmsi !== null) out.add(e.other_mmsi);
  }
  return out;
}

/** Event-seconds per wall-second between two clock readings; null when it cannot be told. */
export function replaySpeed(prevEventMs: number, eventMs: number, wallMs: number): number | null {
  if (wallMs <= 0 || eventMs < prevEventMs) return null;
  return (eventMs - prevEventMs) / wallMs;
}

/** Arrival times (wall ms) within the last minute: the live events-per-minute figure. */
export function recentCount(arrivals: number[], now: number, windowMs = 60_000): number {
  return arrivals.filter((t) => now - t <= windowMs).length;
}
