import "maplibre-gl/dist/maplibre-gl.css";
import maplibregl from "maplibre-gl";

// --- Zoom reminder overlay ---
const zoomOverlay = document.createElement("div");
zoomOverlay.id = "zoom-reminder";
zoomOverlay.textContent = "Zoom in to see land parcels";
Object.assign(zoomOverlay.style, {
  position: "absolute",
  top: "60px",
  left: "50%",
  transform: "translateX(-50%)",
  background: "rgba(0,0,0,0.7)",
  color: "#fff",
  padding: "8px 16px",
  borderRadius: "4px",
  fontSize: "14px",
  zIndex: "10",
  pointerEvents: "none",
  transition: "opacity 0.3s",
});
document.body.appendChild(zoomOverlay);

// --- Loading status bar ---
const statusBar = document.createElement("div");
statusBar.id = "loading-status";
Object.assign(statusBar.style, {
  position: "absolute",
  bottom: "8px",
  left: "50%",
  transform: "translateX(-50%)",
  background: "rgba(0,0,0,0.7)",
  color: "#fff",
  padding: "6px 14px",
  borderRadius: "4px",
  fontSize: "13px",
  zIndex: "10",
  pointerEvents: "none",
  display: "flex",
  alignItems: "center",
  gap: "8px",
  opacity: "0",
  transition: "opacity 0.3s",
});
document.body.appendChild(statusBar);

// --- Simplification control ---
const controlPanel = document.createElement("div");
controlPanel.id = "simplify-control";
Object.assign(controlPanel.style, {
  position: "absolute",
  top: "10px",
  right: "50px",
  background: "rgba(0,0,0,0.7)",
  color: "#fff",
  padding: "8px 14px",
  borderRadius: "4px",
  fontSize: "13px",
  zIndex: "10",
  display: "flex",
  alignItems: "center",
  gap: "8px",
});
const sliderLabel = document.createElement("label");
sliderLabel.textContent = "Simplify:";
const slider = document.createElement("input");
Object.assign(slider, { type: "range", min: "0", max: "4", step: "0.1", value: "0.3" });
slider.style.width = "120px";
const valueLabel = document.createElement("span");
valueLabel.style.minWidth = "50px";

let vwFactor = Math.round(Math.pow(10, parseFloat(slider.value)));
valueLabel.textContent = vwFactor.toLocaleString();  // default: 10^0.3 ≈ 2

controlPanel.append(sliderLabel, slider, valueLabel);
document.body.appendChild(controlPanel);

// --- Layer toggle controls ---
const layerControl = document.createElement("div");
layerControl.id = "layer-control";
Object.assign(layerControl.style, {
  position: "absolute",
  top: "10px",
  left: "10px",
  background: "rgba(0,0,0,0.7)",
  color: "#fff",
  padding: "8px 14px",
  borderRadius: "4px",
  fontSize: "13px",
  zIndex: "10",
  display: "flex",
  flexDirection: "column",
  gap: "6px",
});

// Terrain row
const terrainRow = document.createElement("div");
Object.assign(terrainRow.style, { display: "flex", alignItems: "center", gap: "8px" });
const terrainCheckbox = document.createElement("input");
terrainCheckbox.type = "checkbox";
terrainCheckbox.id = "terrain-toggle";
terrainCheckbox.checked = true;
const terrainLabel = document.createElement("label");
terrainLabel.htmlFor = "terrain-toggle";
terrainLabel.textContent = "Terrain";
const opacitySlider = document.createElement("input");
Object.assign(opacitySlider, { type: "range", min: "0", max: "1", step: "0.05", value: "0.5" });
opacitySlider.style.width = "80px";
terrainRow.append(terrainCheckbox, terrainLabel, opacitySlider);

// Parcels row
const parcelsRow = document.createElement("div");
Object.assign(parcelsRow.style, { display: "flex", alignItems: "center", gap: "8px" });
const parcelsCheckbox = document.createElement("input");
parcelsCheckbox.type = "checkbox";
parcelsCheckbox.id = "parcels-toggle";
parcelsCheckbox.checked = true;
const parcelsLabel = document.createElement("label");
parcelsLabel.htmlFor = "parcels-toggle";
parcelsLabel.textContent = "Parcels";
parcelsRow.append(parcelsCheckbox, parcelsLabel);

layerControl.append(terrainRow, parcelsRow);
document.body.appendChild(layerControl);

// Simple CSS spinner
const style = document.createElement("style");
style.textContent = `
  @keyframes spin { to { transform: rotate(360deg); } }
  .tile-spinner {
    width: 14px; height: 14px;
    border: 2px solid rgba(255,255,255,0.3);
    border-top-color: #fff;
    border-radius: 50%;
    animation: spin 0.8s linear infinite;
  }
`;
document.head.appendChild(style);

const map = new maplibregl.Map({
  container: "map",
  style: {
    version: 8,
    sources: {
      osm: {
        type: "raster",
        tiles: ["https://tile.openstreetmap.org/{z}/{x}/{y}.png"],
        tileSize: 256,
        attribution: "&copy; OpenStreetMap contributors",
      },
      terrainDem: {
        type: "raster-dem",
        tiles: [window.location.origin + "/api/terrain/{z}/{x}/{y}.png"],
        tileSize: 256,
        minzoom: 8,
        maxzoom: 14,  // tiles exist up to z=14; MapLibre overzooms beyond
        encoding: "mapbox",
      },
      parcels: {
        type: "vector",
        tiles: [window.location.origin + `/api/tiles/{z}/{x}/{y}.pbf?vw=${vwFactor}`],
        minzoom: 13,
        maxzoom: 16,
      },
    },
    layers: [
      {
        id: "osm-basemap",
        type: "raster",
        source: "osm",
      },
      {
        id: "terrain-hillshade",
        type: "hillshade",
        source: "terrainDem",
        paint: {
          "hillshade-exaggeration": 0.5,
          "hillshade-shadow-color": "#473B24",
          "hillshade-highlight-color": "#FFFFFF",
          "hillshade-accent-color": "#D6C5A8",
        },
      },
      {
        id: "parcels-fill",
        type: "fill",
        source: "parcels",
        "source-layer": "parcels",
        minzoom: 13,
        paint: {
          "fill-color": "#3388ff",
          "fill-opacity": 0.3,
        },
      },
      {
        id: "parcels-outline",
        type: "line",
        source: "parcels",
        "source-layer": "parcels",
        minzoom: 13,
        paint: {
          "line-color": "#3388ff",
          "line-width": 1,
        },
      },
    ],
  },
  center: [-1.5, 53.0], // UK center
  zoom: 6,
});

map.addControl(new maplibregl.NavigationControl());

// Hillshade-only by default (no 3D terrain — avoids camera issues at high zoom)

// --- Zoom reminder logic ---
const PARCELS_MINZOOM = 13;

function updateZoomReminder() {
  zoomOverlay.style.opacity = map.getZoom() < PARCELS_MINZOOM ? "1" : "0";
}
map.on("zoom", updateZoomReminder);
updateZoomReminder();

// --- Tile loading tracker ---
let loading = false;

function updateStatusBar() {
  if (loading) {
    statusBar.innerHTML = `<span class="tile-spinner"></span> Loading tiles…`;
    statusBar.style.opacity = "1";
  } else {
    statusBar.style.opacity = "0";
  }
}

map.on("dataloading", (e) => {
  if (e.sourceId === "parcels") {
    loading = true;
    updateStatusBar();
  }
});

map.on("idle", () => {
  loading = false;
  updateStatusBar();
});

// --- Click popup for parcel info ---
const popup = new maplibregl.Popup({ closeButton: true, closeOnClick: true });

map.on("click", "parcels-fill", (e) => {
  const feature = e.features[0];
  if (!feature) return;
  const id = feature.properties.inspire_id || "Unknown";
  popup.setLngLat(e.lngLat).setHTML(`<strong>${id}</strong><br><em>Loading elevation…</em>`).addTo(map);

  fetch(`${window.location.origin}/api/parcel/${encodeURIComponent(id)}/elevation`)
    .then((r) => r.json())
    .then((data) => {
      if (data.error) {
        popup.setHTML(`<strong>${id}</strong><br><em>${data.error}</em>`);
        return;
      }
      const e = data.elevation;
      popup.setHTML(
        `<strong>${id}</strong>` +
        `<table style="margin-top:6px;font-size:12px;border-collapse:collapse">` +
        `<tr><td style="padding:1px 8px 1px 0;color:#888">Elevation</td>` +
        `<td>${e.min}–${e.max}m (avg ${e.mean}m)</td></tr>` +
        `<tr><td style="padding:1px 8px 1px 0;color:#888">REM</td>` +
        `<td>${data.rem.min}–${data.rem.mean}m (flood proxy)</td></tr>` +
        `<tr><td style="padding:1px 8px 1px 0;color:#888">Slope</td>` +
        `<td>${data.slope_deg.min}–${data.slope_deg.max}° (avg ${data.slope_deg.mean}°)</td></tr>` +
        `<tr><td style="padding:1px 8px 1px 0;color:#888">Aspect</td>` +
        `<td>${data.aspect_deg}°</td></tr>` +
        `<tr><td style="padding:1px 8px 1px 0;color:#888">Grid points</td>` +
        `<td>${data.point_count}</td></tr>` +
        `</table>`
      );
    })
    .catch(() => {
      popup.setHTML(`<strong>${id}</strong><br><em>Failed to load elevation</em>`);
    });
});

map.on("mouseenter", "parcels-fill", () => {
  map.getCanvas().style.cursor = "pointer";
});
map.on("mouseleave", "parcels-fill", () => {
  map.getCanvas().style.cursor = "";
});

// --- Parcels toggle handler ---
parcelsCheckbox.addEventListener("change", () => {
  const vis = parcelsCheckbox.checked ? "visible" : "none";
  map.setLayoutProperty("parcels-fill", "visibility", vis);
  map.setLayoutProperty("parcels-outline", "visibility", vis);
});

// --- Terrain toggle + opacity handler ---
terrainCheckbox.addEventListener("change", () => {
  map.setLayoutProperty(
    "terrain-hillshade",
    "visibility",
    terrainCheckbox.checked ? "visible" : "none"
  );
});

opacitySlider.addEventListener("input", () => {
  map.setPaintProperty("terrain-hillshade", "hillshade-exaggeration", parseFloat(opacitySlider.value));
});

// --- Simplification slider handler ---
slider.addEventListener("input", () => {
  vwFactor = Math.round(Math.pow(10, parseFloat(slider.value)));
  valueLabel.textContent = vwFactor.toLocaleString();
  const source = map.getSource("parcels");
  if (source) {
    source.setTiles([window.location.origin + `/api/tiles/{z}/{x}/{y}.pbf?vw=${vwFactor}`]);
  }
});
