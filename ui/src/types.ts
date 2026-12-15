export type EventType = "DARK_GAP" | "TELEPORT" | "RENDEZVOUS";

/** One anomaly as REST and WebSocket describe it. */
export interface AnomalyEvent {
  id: string;
  type: EventType;
  status: "OPEN" | "CLOSED";
  mmsi: number;
  other_mmsi: number | null;
  start_ts: string;
  end_ts: string | null;
  score: number;
  lat: number;
  lon: number;
}

export interface Vessel {
  mmsi: number;
  lat: number;
  lon: number;
  sog_kn: number | null;
}

export interface VesselsResponse {
  as_of: string | null;
  vessels: Vessel[];
  truncated: boolean;
}

export interface EventDetail extends AnomalyEvent {
  geometry: GeoJSON.Geometry;
  hex: GeoJSON.Polygon | null;
}
