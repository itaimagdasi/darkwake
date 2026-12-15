import type { AnomalyEvent, EventDetail, VesselsResponse } from "./types";

// nginx (container) and the Vite dev server both serve the API under /api.
const BASE = "/api";

async function getJson<T>(path: string): Promise<T> {
  const r = await fetch(BASE + path);
  if (!r.ok) throw new Error(`${path}: HTTP ${r.status}`);
  return (await r.json()) as T;
}

export const fetchVessels = (bbox: string) => getJson<VesselsResponse>(`/vessels?bbox=${bbox}`);
export const fetchEvent = (id: string) => getJson<EventDetail>(`/events/${id}`);

/** A vessel's whole track; null when it has no fixes. */
export async function fetchTrack(mmsi: number): Promise<GeoJSON.Feature | null> {
  const r = await fetch(`${BASE}/vessels/${mmsi}/track`);
  return r.ok ? ((await r.json()) as GeoJSON.Feature) : null;
}

export type WsFrame = AnomalyEvent & { op: "snapshot" | "open" | "close" };

/** Live feed with automatic reconnect. Returns a function that stops it. */
export function openFeed(onFrame: (f: WsFrame) => void, onState: (live: boolean) => void): () => void {
  let ws: WebSocket | null = null;
  let timer: number | undefined;
  let stopped = false;
  const connect = () => {
    const scheme = location.protocol === "https:" ? "wss" : "ws";
    ws = new WebSocket(`${scheme}://${location.host}${BASE}/ws/events`);
    ws.onopen = () => onState(true);
    ws.onmessage = (m) => onFrame(JSON.parse(m.data as string) as WsFrame);
    ws.onclose = () => {
      onState(false);
      // The server sends a fresh snapshot on every connect, so reconnecting loses nothing.
      if (!stopped) timer = window.setTimeout(connect, 1500);
    };
  };
  connect();
  return () => {
    stopped = true;
    window.clearTimeout(timer);
    ws?.close();
  };
}
