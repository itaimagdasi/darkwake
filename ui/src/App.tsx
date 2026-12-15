import { useEffect, useRef, useState } from "react";
import { fetchEvent, fetchTrack, fetchVessels, openFeed } from "./api";
import { flaggedMmsis, recentCount, replaySpeed, upsertEvent } from "./logic";
import { MapView, TYPE_COLOR } from "./MapView";
import type { AnomalyEvent, EventDetail, Vessel } from "./types";

const POLL_MS = 2000;

export function App() {
  const [vessels, setVessels] = useState<Vessel[]>([]);
  const [events, setEvents] = useState<AnomalyEvent[]>([]);
  const [clock, setClock] = useState<string | null>(null);
  const [speed, setSpeed] = useState<number | null>(null);
  const [perMin, setPerMin] = useState(0);
  const [live, setLive] = useState(false);
  const [detail, setDetail] = useState<EventDetail | null>(null);
  const [tracks, setTracks] = useState<GeoJSON.Feature[]>([]);
  const bbox = useRef<string | null>(null);
  const arrivals = useRef<number[]>([]);
  const lastClock = useRef<{ event: number; wall: number } | null>(null);

  // Alert feed: snapshot on connect, then live open/close frames.
  useEffect(
    () =>
      openFeed(
        (f) => {
          const { op, ...event } = f;
          if (op === "open") arrivals.current.push(Date.now());
          setEvents((list) => upsertEvent(list, event));
        },
        setLive,
      ),
    [],
  );

  // Map dots and replay clock: poll the latest position of every vessel in view.
  useEffect(() => {
    const tick = async () => {
      setPerMin(recentCount(arrivals.current, Date.now()));
      if (!bbox.current) return;
      try {
        const r = await fetchVessels(bbox.current);
        setVessels(r.vessels);
        if (r.as_of) {
          const event = Date.parse(r.as_of);
          const wall = Date.now();
          const prev = lastClock.current;
          if (prev) setSpeed(replaySpeed(prev.event, event, wall - prev.wall));
          lastClock.current = { event, wall };
          setClock(r.as_of);
        }
      } catch { /* API restarting: keep the last picture */ }
    };
    const t = window.setInterval(tick, POLL_MS);
    void tick();
    return () => window.clearInterval(t);
  }, []);

  const select = async (id: string) => {
    const d = await fetchEvent(id);
    const mmsis = d.other_mmsi === null ? [d.mmsi] : [d.mmsi, d.other_mmsi];
    const found = await Promise.all(mmsis.map(fetchTrack));
    setDetail(d);
    setTracks(found.filter((t): t is GeoJSON.Feature => t !== null));
  };

  return (
    <div className="app">
      <header>
        <b>DarkWake</b>
        <span>replay clock <code>{clock ? clock.slice(0, 19).replace("T", " ") + "Z" : "—"}</code></span>
        <span>speed <code>{speed === null ? "—" : `${speed.toFixed(0)}×`}</code></span>
        <span>alerts/min <code>{perMin}</code></span>
        <span className={live ? "ok" : "bad"}>{live ? "● live" : "○ reconnecting"}</span>
      </header>
      <MapView
        vessels={vessels}
        flagged={flaggedMmsis(events)}
        events={events}
        detail={detail}
        tracks={tracks}
        onBounds={(b) => (bbox.current = b)}
        onSelect={(id) => void select(id)}
      />
      <aside>
        <h2>Alerts</h2>
        {events.length === 0 && <p className="muted">Waiting for alerts…</p>}
        {events.map((e) => (
          <button key={e.id} className={e.id === detail?.id ? "alert sel" : "alert"} onClick={() => void select(e.id)}>
            <i style={{ background: TYPE_COLOR[e.type] }} />
            <span>
              <b>{e.type.replace("_", " ")}</b> {e.status === "OPEN" ? "" : "· closed"}
              <small>
                {e.mmsi}{e.other_mmsi ? ` + ${e.other_mmsi}` : ""} · {e.start_ts.slice(5, 16).replace("T", " ")}
              </small>
            </span>
          </button>
        ))}
      </aside>
    </div>
  );
}
