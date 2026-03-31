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
Object.assign(slider, { type: "range", min: "0", max: "4", step: "0.1", value: "3.7" });
slider.style.width = "120px";
const valueLabel = document.createElement("span");
valueLabel.style.minWidth = "50px";

let vwFactor = Math.round(Math.pow(10, parseFloat(slider.value)));
valueLabel.textContent = vwFactor.toLocaleString();

controlPanel.append(sliderLabel, slider, valueLabel);
document.body.appendChild(controlPanel);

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
  popup.setLngLat(e.lngLat).setHTML(`<strong>${id}</strong>`).addTo(map);
});

map.on("mouseenter", "parcels-fill", () => {
  map.getCanvas().style.cursor = "pointer";
});
map.on("mouseleave", "parcels-fill", () => {
  map.getCanvas().style.cursor = "";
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
