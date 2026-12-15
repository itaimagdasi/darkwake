import * as maplibregl from "maplibre-gl";
import type { GeoJSONSource, MapMouseEvent, StyleSpecification } from "maplibre-gl";
import "maplibre-gl/dist/maplibre-gl.css";
import workerUrl from "maplibre-gl/dist/maplibre-gl-worker.mjs?worker&url";
import { useEffect, useRef } from "react";
import type { AnomalyEvent, EventDetail, Vessel } from "./types";

// MapLibre v6 needs the bundler to say where its worker file is.
maplibregl.setWorkerUrl(workerUrl);

// Carto's dark basemap needs no key; override with VITE_BASEMAP_STYLE. Offline, the map
// still works on a plain dark background (the data layers do not depend on tiles).
const BASEMAP = import.meta.env.VITE_BASEMAP_STYLE ?? "https://basemaps.cartocdn.com/gl/dark-matter-gl-style/style.json";
const BLANK: StyleSpecification = {
  version: 8,
  sources: {},
  layers: [{ id: "bg", type: "background", paint: { "background-color": "#0b1117" } }],
};

export const TYPE_COLOR = { DARK_GAP: "#f5a524", TELEPORT: "#d946ef", RENDEZVOUS: "#22d3ee" } as const;
const EMPTY: GeoJSON.FeatureCollection = { type: "FeatureCollection", features: [] };

interface Props {
  vessels: Vessel[];
  flagged: Set<number>;
  events: AnomalyEvent[];
  detail: EventDetail | null;
  tracks: GeoJSON.Feature[];
  onBounds: (bbox: string) => void;
  onSelect: (id: string) => void;
}

export function MapView({ vessels, flagged, events, detail, tracks, onBounds, onSelect }: Props) {
  const box = useRef<HTMLDivElement>(null);
  const map = useRef<maplibregl.Map | null>(null);
  const ready = useRef(false);
  const latest = useRef({ vessels, flagged, events, detail, tracks });
  latest.current = { vessels, flagged, events, detail, tracks };
  const onSelectRef = useRef(onSelect);
  onSelectRef.current = onSelect;

  const push = () => {
    const m = map.current;
    if (!m || !ready.current) return;
    const { vessels, flagged, events, detail, tracks } = latest.current;
    const set = (id: string, data: GeoJSON.FeatureCollection) => (m.getSource(id) as GeoJSONSource).setData(data);
    set("vessels", {
      type: "FeatureCollection",
      features: vessels.map((v) => ({
        type: "Feature",
        properties: { red: flagged.has(v.mmsi) ? 1 : 0 },
        geometry: { type: "Point", coordinates: [v.lon, v.lat] },
      })),
    });
    set("events", {
      type: "FeatureCollection",
      features: events.map((e) => ({
        type: "Feature",
        properties: { id: e.id, type: e.type, open: e.status === "OPEN" ? 1 : 0 },
        geometry: { type: "Point", coordinates: [e.lon, e.lat] },
      })),
    });
    set("tracks", { type: "FeatureCollection", features: tracks });
    set("detail", {
      type: "FeatureCollection",
      features: detail
        ? [
            { type: "Feature", properties: { kind: "geometry" }, geometry: detail.geometry },
            ...(detail.hex ? [{ type: "Feature" as const, properties: { kind: "hex" }, geometry: detail.hex }] : []),
          ]
        : [],
    });
  };

  useEffect(() => {
    let cancelled = false;
    const m = new maplibregl.Map({
      container: box.current!,
      style: BASEMAP,
      center: [11.2, 56.0],
      zoom: 6.3,
      attributionControl: { compact: true },
    });
    map.current = m;
    const bounds = () => {
      const b = m.getBounds();
      const c = (n: number, lo: number, hi: number) => Math.min(hi, Math.max(lo, n)).toFixed(4);
      onBounds([c(b.getWest(), -180, 180), c(b.getSouth(), -90, 90), c(b.getEast(), -180, 180), c(b.getNorth(), -90, 90)].join(","));
    };
    // Basemap straight from the style URL; if it cannot be loaded (offline), fall back to a
    // plain dark background. Our layers go on top of whichever style ends up in place.
    m.on("error", () => { if (!ready.current) m.setStyle(BLANK); });
    m.on("style.load", () => {
      if (cancelled || m.getSource("vessels")) return;
      for (const id of ["tracks", "detail", "vessels", "events"]) m.addSource(id, { type: "geojson", data: EMPTY });
      m.addLayer({ id: "detail-hex", type: "fill", source: "detail", filter: ["==", ["get", "kind"], "hex"],
        paint: { "fill-color": TYPE_COLOR.RENDEZVOUS, "fill-opacity": 0.25, "fill-outline-color": TYPE_COLOR.RENDEZVOUS } });
      m.addLayer({ id: "detail-line", type: "line", source: "detail",
        filter: ["all", ["==", ["get", "kind"], "geometry"], ["==", ["geometry-type"], "LineString"]],
        paint: { "line-color": TYPE_COLOR.DARK_GAP, "line-width": 2, "line-dasharray": [2, 2] } });
      m.addLayer({ id: "tracks", type: "line", source: "tracks", paint: { "line-color": "#e5e7eb", "line-width": 2, "line-opacity": 0.85 } });
      m.addLayer({ id: "vessels", type: "circle", source: "vessels",
        paint: { "circle-radius": ["case", ["==", ["get", "red"], 1], 5, 3],
          "circle-color": ["case", ["==", ["get", "red"], 1], "#ff4d4f", "#8b95a5"] } });
      m.addLayer({ id: "events", type: "circle", source: "events",
        paint: { "circle-radius": 8, "circle-stroke-width": 2, "circle-stroke-color": "#fff",
          "circle-opacity": ["case", ["==", ["get", "open"], 1], 1, 0.45],
          "circle-color": ["match", ["get", "type"], "DARK_GAP", TYPE_COLOR.DARK_GAP, "TELEPORT", TYPE_COLOR.TELEPORT, TYPE_COLOR.RENDEZVOUS] } });
      m.on("click", "events", (ev: MapMouseEvent & { features?: GeoJSON.Feature[] }) => {
        const id = ev.features?.[0]?.properties?.id as string | undefined;
        if (id) onSelectRef.current(id);
      });
      m.on("mouseenter", "events", () => (m.getCanvas().style.cursor = "pointer"));
      m.on("mouseleave", "events", () => (m.getCanvas().style.cursor = ""));
      m.on("moveend", bounds);
      ready.current = true;
      bounds();
      push();
    });
    return () => {
      cancelled = true;
      ready.current = false;
      m.remove();
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps -- the map is created once
  }, []);

  useEffect(push, [vessels, flagged, events, detail, tracks]);

  // Fly to whatever the user selected.
  useEffect(() => {
    if (detail) map.current?.flyTo({ center: [detail.lon, detail.lat], zoom: Math.max(map.current.getZoom(), 9.5), duration: 900 });
  }, [detail]);

  return <div ref={box} className="map" />;
}
