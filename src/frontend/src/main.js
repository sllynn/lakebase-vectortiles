import "maplibre-gl/dist/maplibre-gl.css";
import maplibregl from "maplibre-gl";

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
        tiles: [window.location.origin + "/api/tiles/{z}/{x}/{y}.pbf"],
        minzoom: 0,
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
