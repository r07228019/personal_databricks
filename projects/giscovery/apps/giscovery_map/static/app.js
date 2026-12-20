// giscovery map frontend: MapLibre GL JS (ESM build, pinned) with a top bar (place search, basemap), a layer sidebar
// (drag to reorder, context menu per layer), legend, feature popups and an attribute table docked under the map.
// Layer definitions come from /api/catalog (layers.json on the server); layer data from /api/layers/<id>.
import * as maplibregl from 'https://unpkg.com/maplibre-gl@6.22.0/dist/maplibre-gl.mjs';
import { AttributeTable } from './attribute-table.js';
import { ContextMenu } from './context-menu.js';
import { bindSortHandle, isSorting } from './sortable.js';

const GLYPHS = 'https://tiles.openfreemap.org/fonts/{fontstack}/{range}.pbf';
const FONT = ['Noto Sans Regular'];
const NLSC_ATTRIBUTION = '<a href="https://maps.nlsc.gov.tw/" target="_blank" rel="noopener">© 內政部國土測繪中心</a>';
const OSM_ATTRIBUTION = '© <a href="https://www.openstreetmap.org/copyright" target="_blank" rel="noopener">OpenStreetMap</a> contributors';
const OSM_TILES = 'https://tile.openstreetmap.org/{z}/{x}/{y}.png';
// Rudy map online tiles: https://rudymap.tw/developers (attribution text from https://tiles.rudymap.tw/tilejson)
const RUDY_TILES = 'https://tiles.rudymap.tw/latest/{z}/{x}/{y}@2x.png';
const RUDY_MIN_ZOOM = 7; // tile zoom; the server answers 400 outside zoom 7-18
const RUDY_MAX_ZOOM = 18;
// MapLibre fetches 256 px raster tiles one zoom level above the map zoom, so map zoom 6 already uses z7 tiles
const RUDY_MIN_MAP_ZOOM = RUDY_MIN_ZOOM - 1;
const RUDY_ATTRIBUTION =
  'Map: <a href="https://rudymap.tw/" target="_blank" rel="noopener">Rudy (MOI.OSM Taiwan TOPO)</a> | ' +
  `${OSM_ATTRIBUTION} | Contours: Taiwan MOI, JAXA AW3D30`;
const EMPTY = { type: 'FeatureCollection', features: [] };
const MAX_POPUP_FEATURES = 5;
const PREFS_KEY = 'giscovery-map-prefs';
// Default stacking inside a category (until the user drags): points above lines above polygons
const FAMILY_RANK = { point: 0, line: 1, polygon: 2 };
// Inline icons (stroke = currentColor, sized by CSS)
const ICON_CHEVRON = '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="m6 9 6 6 6-6"/></svg>';
const ICON_EXTENT = '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M15 3h6v6"/><path d="M9 21H3v-6"/><path d="M21 3l-7 7"/><path d="M3 21l7-7"/></svg>';
const ICON_PAN = '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="m5 9-3 3 3 3"/><path d="m9 5 3-3 3 3"/><path d="m15 19-3 3-3-3"/><path d="m19 9 3 3-3 3"/><path d="M2 12h20"/><path d="M12 2v20"/></svg>';
const ICON_TABLE = '<svg viewBox="0 0 24 24" aria-hidden="true"><rect x="3" y="3" width="18" height="18" rx="2"/><path d="M3 9h18"/><path d="M3 15h18"/><path d="M9 3v18"/></svg>';
const ICON_RESET = '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M3 12a9 9 0 1 0 9-9 9.75 9.75 0 0 0-6.74 2.74L3 8"/><path d="M3 3v5h5"/></svg>';
const ICON_SUN = '<svg viewBox="0 0 24 24" aria-hidden="true"><circle cx="12" cy="12" r="4"/><path d="M12 2v2"/><path d="M12 20v2"/><path d="m4.93 4.93 1.41 1.41"/><path d="m17.66 17.66 1.41 1.41"/><path d="M2 12h2"/><path d="M20 12h2"/><path d="m6.34 17.66-1.41 1.41"/><path d="m19.07 4.93-1.41 1.41"/></svg>';
const ICON_MOON = '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M12 3a6 6 0 0 0 9 9 9 9 0 1 1-9-9Z"/></svg>';
const ICON_MONITOR = '<svg viewBox="0 0 24 24" aria-hidden="true"><rect x="2" y="3" width="20" height="14" rx="2"/><path d="M8 21h8"/><path d="M12 17v4"/></svg>';
const ICON_GRIP = '<svg viewBox="0 0 24 24" aria-hidden="true"><circle cx="9" cy="6" r="1"/><circle cx="15" cy="6" r="1"/><circle cx="9" cy="12" r="1"/><circle cx="15" cy="12" r="1"/><circle cx="9" cy="18" r="1"/><circle cx="15" cy="18" r="1"/></svg>';

function rasterStyle(tiles, attribution, maxzoom) {
  // Raster basemaps still need glyphs for the cluster count labels
  return {
    version: 8,
    glyphs: GLYPHS,
    sources: { basemap: { type: 'raster', tiles: [tiles], tileSize: 256, maxzoom, attribution } },
    layers: [{ id: 'basemap', type: 'raster', source: 'basemap' }],
  };
}

function rudyStyle() {
  // Rudy map only serves tile zoom 7-18; OSM fills in below that and MapLibre overzooms past 18.
  // The @2x tiles are 512 px, drawn at tileSize 256 so they stay sharp on high-DPI screens.
  return {
    version: 8,
    glyphs: GLYPHS,
    sources: {
      osm: { type: 'raster', tiles: [OSM_TILES], tileSize: 256, maxzoom: 19, attribution: OSM_ATTRIBUTION },
      basemap: {
        type: 'raster',
        tiles: [RUDY_TILES],
        tileSize: 256,
        minzoom: RUDY_MIN_ZOOM,
        maxzoom: RUDY_MAX_ZOOM,
        attribution: RUDY_ATTRIBUTION,
      },
    },
    layers: [
      { id: 'osm-low-zoom', type: 'raster', source: 'osm', maxzoom: RUDY_MIN_MAP_ZOOM },
      { id: 'basemap', type: 'raster', source: 'basemap', minzoom: RUDY_MIN_MAP_ZOOM },
    ],
  };
}

const DEFAULT_BASEMAP = 'osm';
const BASEMAPS = [
  { id: 'osm', title: 'OpenStreetMap 標準圖', style: rasterStyle(OSM_TILES, OSM_ATTRIBUTION, 19) },
  { id: 'openfreemap', title: 'OpenFreeMap（向量）', style: 'https://tiles.openfreemap.org/styles/liberty' },
  { id: 'rudy', title: '魯地圖（登山地形圖）', style: rudyStyle() },
  {
    id: 'nlsc-emap',
    title: '臺灣通用電子地圖',
    style: rasterStyle('https://wmts.nlsc.gov.tw/wmts/EMAP/default/GoogleMapsCompatible/{z}/{y}/{x}', NLSC_ATTRIBUTION, 19),
  },
  {
    id: 'nlsc-photo',
    title: '正射影像（國土測繪中心）',
    style: rasterStyle('https://wmts.nlsc.gov.tw/wmts/PHOTO2/default/GoogleMapsCompatible/{z}/{y}/{x}', NLSC_ATTRIBUTION, 19),
  },
];

const prefs = loadPrefs();
const state = {
  categories: [],
  layers: [],
  categoryOn: new Map(),
  layerOn: new Map(),
  data: new Map(), // layer id -> GeoJSON FeatureCollection
  loading: new Set(),
  errors: new Map(), // layer id -> message from a failed /api/layers request
  selected: [], // [{source, id}] highlighted by the open popup
};

// ---------- preferences (basemap, toggles, collapsed categories, layer order and table height survive a reload) ----------

// Layer order: ids top-first; layers keyed by category id (a function declaration, as loadPrefs runs before this line)
function emptyOrder() {
  return { categories: [], layers: {} };
}

function loadPrefs() {
  const defaults = { categories: {}, layers: {}, collapsed: {}, order: emptyOrder(), tableHeight: null };
  try {
    return { ...defaults, ...JSON.parse(localStorage.getItem(PREFS_KEY) || '{}') };
  } catch {
    return defaults;
  }
}

function savePrefs() {
  // Before the catalog has loaded the toggles are still empty; keep the saved ones (e.g. a theme change that early)
  if (state.layers.length) {
    prefs.categories = Object.fromEntries(state.categoryOn);
    prefs.layers = Object.fromEntries(state.layerOn);
  }
  try {
    localStorage.setItem(PREFS_KEY, JSON.stringify(prefs));
  } catch {
    // storage may be unavailable (private mode); preferences are optional
  }
}

// ---------- map ----------

const initialBasemap = BASEMAPS.find((b) => b.id === (prefs.basemap || DEFAULT_BASEMAP));
const map = new maplibregl.Map({
  container: 'map',
  style: initialBasemap.style,
  center: [120.97, 23.7],
  zoom: 7,
  hash: true,
  attributionControl: { compact: true, customAttribution: '圖層資料：giscovery' },
});
map.addControl(new maplibregl.NavigationControl({ showCompass: true, visualizePitch: true }), 'top-right');
map.addControl(new maplibregl.FullscreenControl(), 'top-right');
map.addControl(
  new maplibregl.GeolocateControl({ positionOptions: { enableHighAccuracy: true }, trackUserLocation: false }),
  'top-right',
);
map.addControl(new maplibregl.ScaleControl({ unit: 'metric', maxWidth: 120 }), 'bottom-left');

class CoordsControl {
  onAdd(m) {
    this.el = document.createElement('div');
    this.el.className = 'maplibregl-ctrl coords';
    this.reset();
    this.onMove = (e) => {
      this.el.textContent = `WGS84　經度 ${e.lngLat.lng.toFixed(6)}　緯度 ${e.lngLat.lat.toFixed(6)}`;
    };
    this.onOut = () => this.reset();
    m.on('mousemove', this.onMove);
    m.on('mouseout', this.onOut);
    this.map = m;
    return this.el;
  }

  reset() {
    this.el.textContent = 'WGS84　移動游標以顯示座標';
  }

  onRemove() {
    this.map.off('mousemove', this.onMove);
    this.map.off('mouseout', this.onOut);
    this.el.remove();
  }
}
map.addControl(new CoordsControl(), 'bottom-left');

// The legend lives in the bottom-right control corner so MapLibre stacks it above the attribution
// instead of the two overlapping when the attribution expands
class LegendControl {
  onAdd() {
    this.el = document.getElementById('legend');
    this.el.classList.add('maplibregl-ctrl');
    return this.el;
  }

  onRemove() {
    this.el.remove();
  }
}
map.addControl(new LegendControl(), 'bottom-right');

const sourceId = (layer) => `src-${layer.id}`;
const family = (layer) => layer.status?.geometry_type || null;
const layerById = (id) => state.layers.find((l) => l.id === id);
const layerBySource = (src) => state.layers.find((l) => sourceId(l) === src);

// ---------- layer order (sidebar order = drawing order: the top of the list is drawn on top) ----------

// Saved ids first in their saved order, then anything new in its default position
function bySaved(items, saved) {
  const rank = new Map((saved || []).map((id, i) => [id, i]));
  return [...items].sort((a, b) => (rank.get(a.id) ?? Infinity) - (rank.get(b.id) ?? Infinity));
}

const orderedCategories = () => bySaved(state.categories, prefs.order.categories);

function orderedLayers(categoryId) {
  const rank = (l) => FAMILY_RANK[family(l)] ?? Object.keys(FAMILY_RANK).length;
  const defaults = state.layers.filter((l) => l.category === categoryId).sort((a, b) => rank(a) - rank(b));
  return bySaved(defaults, prefs.order.layers[categoryId]);
}

// Every layer, top of the stack first
const stackOrder = () => orderedCategories().flatMap((c) => orderedLayers(c.id));

const hasCustomOrder = () => prefs.order.categories.length > 0 || Object.keys(prefs.order.layers).length > 0;

// Move each layer's map layers to the top, bottom of the stack first, so the result follows stackOrder()
function applyStacking() {
  for (const layer of stackOrder().reverse()) {
    for (const def of mapLayerDefs(layer)) if (map.getLayer(def.id)) map.moveLayer(def.id);
  }
}

function setOrder(update) {
  update(prefs.order);
  applyStacking();
  renderTree();
  renderLegend();
  savePrefs();
}

const resetOrder = () => setOrder((order) => Object.assign(order, emptyOrder()));
const effectiveOn = (layer) => Boolean(state.categoryOn.get(layer.category) && state.layerOn.get(layer.id));
const isClustered = (layer) => layer.cluster && family(layer) === 'point';
// Large layers set min_zoom in layers.json: below it they are neither drawn nor downloaded
const hasMinZoom = (layer) => typeof layer.min_zoom === 'number';
const belowMinZoom = (layer) => hasMinZoom(layer) && map.getZoom() < layer.min_zoom;

function mapLayerDefs(layer) {
  const defs = baseLayerDefs(layer);
  return hasMinZoom(layer) ? defs.map((def) => ({ ...def, minzoom: layer.min_zoom })) : defs;
}

function baseLayerDefs(layer) {
  const src = sourceId(layer);
  const color = layer.color;
  const selected = ['boolean', ['feature-state', 'selected'], false];
  switch (family(layer)) {
    case 'point': {
      const defs = [];
      const point = {
        id: `${layer.id}-point`,
        type: 'circle',
        source: src,
        paint: {
          'circle-color': color,
          'circle-radius': ['case', selected, 8, 5.5],
          'circle-stroke-color': ['case', selected, '#111111', '#ffffff'],
          'circle-stroke-width': ['case', selected, 3, 1.5],
        },
      };
      if (isClustered(layer)) {
        defs.push(
          {
            id: `${layer.id}-cluster`,
            type: 'circle',
            source: src,
            filter: ['has', 'point_count'],
            paint: {
              'circle-color': color,
              'circle-opacity': 0.75,
              'circle-radius': ['step', ['get', 'point_count'], 14, 50, 18, 500, 24],
              'circle-stroke-color': '#ffffff',
              'circle-stroke-width': 2,
            },
          },
          {
            id: `${layer.id}-cluster-count`,
            type: 'symbol',
            source: src,
            filter: ['has', 'point_count'],
            layout: { 'text-field': ['get', 'point_count_abbreviated'], 'text-font': FONT, 'text-size': 12, 'text-allow-overlap': true },
            paint: { 'text-color': '#ffffff' },
          },
        );
        point.filter = ['!', ['has', 'point_count']];
      }
      defs.push(point);
      return defs;
    }
    case 'line':
      return [
        {
          id: `${layer.id}-line`,
          type: 'line',
          source: src,
          layout: { 'line-cap': 'round', 'line-join': 'round' },
          paint: { 'line-color': color, 'line-width': ['case', selected, 5, 2.2] },
        },
      ];
    case 'polygon':
      return [
        { id: `${layer.id}-fill`, type: 'fill', source: src, paint: { 'fill-color': color, 'fill-opacity': ['case', selected, 0.55, 0.28] } },
        { id: `${layer.id}-outline`, type: 'line', source: src, paint: { 'line-color': color, 'line-width': ['case', selected, 3, 1.2] } },
      ];
    default:
      return [];
  }
}

// Map layers that respond to hover and click (cluster labels excluded)
function interactiveLayerIds() {
  return state.layers
    .filter(effectiveOn)
    .flatMap((layer) => mapLayerDefs(layer).filter((d) => d.type !== 'symbol' && !d.id.endsWith('-outline')).map((d) => d.id))
    .filter((id) => map.getLayer(id));
}

// (Re)create the overlay sources and layers; needed again after every basemap switch (setStyle drops them)
function addOverlays() {
  // Added bottom of the stack first, so each new layer lands above the previous ones
  for (const layer of stackOrder().reverse().filter(family)) {
    if (map.getSource(sourceId(layer))) continue;
    map.addSource(sourceId(layer), {
      type: 'geojson',
      data: state.data.get(layer.id) || EMPTY,
      cluster: isClustered(layer),
      clusterRadius: 50,
      clusterMaxZoom: 13,
    });
    for (const def of mapLayerDefs(layer)) map.addLayer(def);
  }
  state.selected = [];
  attributeTable.refresh();
  applyVisibility();
}

function applyVisibility() {
  for (const layer of state.layers) {
    const on = effectiveOn(layer);
    for (const def of mapLayerDefs(layer)) {
      if (map.getLayer(def.id)) map.setLayoutProperty(def.id, 'visibility', on ? 'visible' : 'none');
    }
    if (on && !belowMinZoom(layer)) ensureData(layer);
  }
  renderTree();
  renderLegend();
  savePrefs();
}

async function ensureData(layer) {
  if (!family(layer) || state.data.has(layer.id) || state.loading.has(layer.id)) return;
  state.loading.add(layer.id);
  state.errors.delete(layer.id);
  renderTree();
  try {
    const res = await fetch(`api/layers/${encodeURIComponent(layer.id)}`);
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const fc = await res.json();
    state.data.set(layer.id, fc);
    map.getSource(sourceId(layer))?.setData(fc);
  } catch (e) {
    state.errors.set(layer.id, e.message);
  } finally {
    state.loading.delete(layer.id);
    renderTree();
    attributeTable.setData(layer.id, state.data.get(layer.id), state.errors.get(layer.id));
  }
}

// ---------- layer context menu actions ----------

// Zooming or panning to a layer also turns it (and its category) on; opening its table does not
function showLayer(layer) {
  state.categoryOn.set(layer.category, true);
  state.layerOn.set(layer.id, true);
  applyVisibility();
}

function zoomToLayer(layer) {
  const bbox = layer.status?.bbox;
  if (!bbox) return;
  showLayer(layer);
  const bounds = [[bbox[0], bbox[1]], [bbox[2], bbox[3]]];
  const camera = map.cameraForBounds(bounds, { padding: 60, maxZoom: 15 });
  if (hasMinZoom(layer) && camera && camera.zoom < layer.min_zoom) {
    // The whole extent would be below the layer's min zoom (nothing drawn): zoom in to min_zoom instead,
    // around the current view when it is inside the layer's extent, otherwise around the extent's centre
    const c = map.getCenter();
    const inside = c.lng >= bbox[0] && c.lng <= bbox[2] && c.lat >= bbox[1] && c.lat <= bbox[3];
    map.easeTo({ center: inside ? c : camera.center, zoom: layer.min_zoom });
    return;
  }
  map.fitBounds(bounds, { padding: 60, maxZoom: 15 });
}

// Centre on the layer extent and keep the current zoom
function panToLayer(layer) {
  const bbox = layer.status?.bbox;
  if (!bbox) return;
  showLayer(layer);
  map.easeTo({ center: [(bbox[0] + bbox[2]) / 2, (bbox[1] + bbox[3]) / 2] });
}

// Only downloads the data (ensureData also retries a failed load); the layer's visibility is left as it is
function openTable(layer) {
  ensureData(layer);
  attributeTable.open(layer, state.data.get(layer.id), state.errors.get(layer.id) || layer.status?.error);
}

const layerMenuItems = (layer) => [
  { label: '縮放至此圖層', icon: ICON_EXTENT, disabled: !layer.status?.bbox, action: () => zoomToLayer(layer) },
  { label: '平移至此圖層', icon: ICON_PAN, disabled: !layer.status?.bbox, action: () => panToLayer(layer) },
  { label: '顯示屬性表格', icon: ICON_TABLE, disabled: !family(layer), action: () => openTable(layer) },
  'separator',
  { label: '重設圖層順序', icon: ICON_RESET, disabled: !hasCustomOrder(), action: resetOrder },
];

const contextMenu = new ContextMenu();

// ---------- attribute table ----------

// [west, south, east, north] of any GeoJSON geometry
function geometryBounds(geometry) {
  const b = [Infinity, Infinity, -Infinity, -Infinity];
  const visit = (c) => {
    if (typeof c[0] === 'number') {
      b[0] = Math.min(b[0], c[0]);
      b[1] = Math.min(b[1], c[1]);
      b[2] = Math.max(b[2], c[0]);
      b[3] = Math.max(b[3], c[1]);
    } else c.forEach(visit);
  };
  if (geometry.type === 'GeometryCollection') geometry.geometries.forEach((g) => visit(g.coordinates));
  else visit(geometry.coordinates);
  return b;
}

// Points zoom in past the cluster zoom so the highlighted point is drawn on its own
const FEATURE_POINT_ZOOM = 15;

function flyToFeature(feature) {
  if (!feature.geometry) return;
  const [west, south, east, north] = geometryBounds(feature.geometry);
  if (west === east && south === north) {
    map.easeTo({ center: [west, south], zoom: Math.max(map.getZoom(), FEATURE_POINT_ZOOM) });
  } else {
    map.fitBounds([[west, south], [east, north]], { padding: 60, maxZoom: 16, maxDuration: 2000 });
  }
}

const attributeTable = new AttributeTable({
  root: document.getElementById('attribute-table'),
  height: prefs.tableHeight,
  swatch: (layer) => swatch(layer),
  isSelected: (layer, id) => state.selected.some((s) => s.source === sourceId(layer) && s.id === id),
  onRowSelect: (layer, feature) => {
    popup?.remove(); // its close handler clears the old selection
    setSelection([{ source: sourceId(layer), id: feature.id }]);
    flyToFeature(feature);
  },
  onHeightChange: (height) => {
    prefs.tableHeight = height;
    savePrefs();
  },
  onLayout: () => map.resize(),
});

// ---------- popups and selection ----------

let popup = null;

function setSelection(features) {
  for (const f of state.selected) {
    if (map.getSource(f.source)) map.setFeatureState(f, { selected: false });
  }
  state.selected = features.map((f) => ({ source: f.source, id: f.id }));
  for (const f of state.selected) map.setFeatureState(f, { selected: true });
  attributeTable.refresh();
}

function swatch(layer, kind = family(layer)) {
  const el = document.createElement('span');
  el.className = `swatch ${kind || 'point'}`;
  if (kind === 'polygon') {
    el.style.borderColor = layer.color;
    el.style.backgroundColor = `${layer.color}55`;
  } else {
    el.style.backgroundColor = layer.color;
  }
  return el;
}

function popupContent(features, total) {
  const root = document.createElement('div');
  for (const f of features) {
    const layer = layerBySource(f.source);
    const block = document.createElement('div');
    block.className = 'popup-feature';
    const title = document.createElement('div');
    title.className = 'popup-title';
    title.append(swatch(layer), document.createTextNode(layer.title));
    const table = document.createElement('table');
    table.className = 'popup-table';
    for (const [key, value] of Object.entries(f.properties)) {
      if (value === null || value === '') continue;
      const row = table.insertRow();
      const th = document.createElement('th');
      th.textContent = key;
      const td = row.insertCell();
      td.textContent = typeof value === 'object' ? JSON.stringify(value) : String(value);
      row.prepend(th);
    }
    block.append(title, table);
    root.append(block);
  }
  if (total > features.length) {
    const more = document.createElement('div');
    more.className = 'popup-more';
    more.textContent = `此處共 ${total} 筆圖徵，只顯示最上層 ${features.length} 筆；放大地圖可分開點選。`;
    root.append(more);
  }
  return root;
}

map.on('click', async (e) => {
  const layers = interactiveLayerIds();
  if (!layers.length) return;
  const pad = 4;
  const hits = map.queryRenderedFeatures(
    [
      [e.point.x - pad, e.point.y - pad],
      [e.point.x + pad, e.point.y + pad],
    ],
    { layers },
  );
  if (!hits.length) return;

  const cluster = hits.find((f) => f.properties.cluster);
  if (cluster) {
    const zoom = await map.getSource(cluster.source).getClusterExpansionZoom(cluster.properties.cluster_id);
    map.easeTo({ center: cluster.geometry.coordinates, zoom });
    return;
  }

  const seen = new Set();
  const unique = hits.filter((f) => {
    const key = `${f.source}:${f.id}`;
    if (seen.has(key)) return false;
    seen.add(key);
    return true;
  });
  const shown = unique.slice(0, MAX_POPUP_FEATURES);
  popup?.remove(); // its close handler clears the old selection, so remove it before selecting
  setSelection(shown);
  popup =new maplibregl.Popup({ maxWidth: '380px' }).setLngLat(e.lngLat).setDOMContent(popupContent(shown, unique.length)).addTo(map);
  popup.on('close', () => setSelection([]));
  // Bring the clicked feature's row into view when its layer's table is open
  const inTable = attributeTable.layer && shown.find((f) => f.source === sourceId(attributeTable.layer));
  if (inTable) attributeTable.reveal(inTable.id);
});

let hoverFrame = 0;
map.on('mousemove', (e) => {
  if (hoverFrame) return;
  hoverFrame = requestAnimationFrame(() => {
    hoverFrame = 0;
    const layers = interactiveLayerIds();
    const hit = layers.length > 0 && map.queryRenderedFeatures(e.point, { layers }).length > 0;
    map.getCanvas().style.cursor = hit ? 'pointer' : '';
  });
});

// ---------- layer panel ----------

const tree = document.getElementById('layer-tree');
const layerCount = document.getElementById('layer-count');

function formatTime(value) {
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return value || '';
  return date.toLocaleString('zh-TW', { timeZone: 'Asia/Taipei', hour12: false, year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit' });
}

function layerMeta(layer) {
  if (state.loading.has(layer.id)) return '載入中…';
  const error = state.errors.get(layer.id) || layer.status?.error;
  if (error) return `無法載入：${error}`;
  const s = layer.status || {};
  const parts = [];
  if (typeof s.feature_count === 'number') parts.push(`${s.feature_count.toLocaleString('zh-TW')} 筆`);
  if (s.last_modified) parts.push(`更新 ${formatTime(s.last_modified)}`);
  if (hasMinZoom(layer)) parts.push(belowMinZoom(layer) ? `放大至第 ${layer.min_zoom} 級以上才顯示` : `第 ${layer.min_zoom} 級以上顯示`);
  return parts.join('・');
}

function dragHandle(title, key) {
  const handle = document.createElement('button');
  handle.type = 'button';
  handle.className = 'drag-handle';
  handle.innerHTML = ICON_GRIP;
  handle.title = '拖曳以調整順序（或按上下鍵）';
  handle.setAttribute('aria-label', `調整「${title}」的順序`);
  handle.dataset.key = key;
  return handle;
}

let treeStale = false; // a rebuild was skipped mid-drag; redone on sortend unless the drop already rebuilt
document.addEventListener('sortend', () => treeStale && renderTree());

function renderTree() {
  // A rebuild mid-drag would drop the row being dragged
  if (isSorting()) {
    treeStale = true;
    return;
  }
  if (!state.layers.length) return;
  treeStale = false;
  layerCount.textContent = `${state.layers.filter(effectiveOn).length}/${state.layers.length} 開啟`;
  layerCount.hidden = false;
  const focusedKey = document.activeElement?.dataset?.key;
  tree.replaceChildren();
  for (const category of orderedCategories()) {
    const layers = orderedLayers(category.id);
    const collapsed = Boolean(prefs.collapsed[category.id]);
    const section = document.createElement('section');
    section.className = `category${state.categoryOn.get(category.id) ? '' : ' off'}${collapsed ? ' collapsed' : ''}`;
    section.dataset.sortGroup = 'category';
    section.dataset.sortId = category.id;

    // The collapse button sits outside the label so clicking it does not toggle the category checkbox
    const toggle = document.createElement('button');
    toggle.type = 'button';
    toggle.className = 'category-toggle';
    toggle.innerHTML = ICON_CHEVRON; // rotated by CSS when collapsed
    toggle.title = collapsed ? '展開類別' : '收合類別';
    toggle.setAttribute('aria-expanded', String(!collapsed));
    toggle.setAttribute('aria-label', `${collapsed ? '展開' : '收合'}「${category.title}」`);
    toggle.dataset.key = `collapse:${category.id}`;
    toggle.addEventListener('click', () => {
      prefs.collapsed[category.id] = !collapsed;
      savePrefs();
      renderTree();
    });

    const head = document.createElement('label');
    head.className = 'category-row';
    const box = document.createElement('input');
    box.type = 'checkbox';
    box.checked = Boolean(state.categoryOn.get(category.id));
    box.dataset.key = `category:${category.id}`;
    box.addEventListener('change', () => {
      state.categoryOn.set(category.id, box.checked);
      applyVisibility();
    });
    const count = document.createElement('span');
    count.className = 'chip';
    count.title = '已勾選／圖層數';
    count.textContent = `${layers.filter((l) => state.layerOn.get(l.id)).length}/${layers.length}`;
    head.append(box, document.createTextNode(category.title), count);
    const headRow = document.createElement('div');
    headRow.className = 'category-head';
    const categoryHandle = dragHandle(category.title, `sort:category:${category.id}`);
    bindSortHandle(categoryHandle, section, (ids) => setOrder((order) => (order.categories = ids)));
    headRow.append(toggle, head, categoryHandle);
    section.append(headRow);

    for (const layer of collapsed ? [] : layers) {
      const error = state.errors.get(layer.id) || layer.status?.error;
      const row = document.createElement('div');
      row.className = `layer${error ? ' error' : ''}`;
      row.dataset.sortGroup = 'layer';
      row.dataset.sortId = layer.id;
      const label = document.createElement('label');
      const check = document.createElement('input');
      check.type = 'checkbox';
      check.checked = Boolean(state.layerOn.get(layer.id));
      check.disabled = !family(layer);
      check.dataset.key = `layer:${layer.id}`;
      check.addEventListener('change', () => {
        state.layerOn.set(layer.id, check.checked);
        applyVisibility();
      });
      const text = document.createElement('span');
      text.className = 'layer-text';
      text.append(document.createTextNode(layer.title));
      const meta = document.createElement('span');
      meta.className = 'layer-meta';
      meta.textContent = layerMeta(layer);
      text.append(meta);
      if (layer.note) {
        const note = document.createElement('span');
        note.className = 'layer-note';
        note.textContent = layer.note;
        text.append(note);
      }
      label.append(check, swatch(layer), text);
      label.title = '右鍵（觸控：長按）開啟圖層選單';

      const handle = dragHandle(layer.title, `sort:layer:${layer.id}`);
      bindSortHandle(handle, row, (ids) => setOrder((order) => (order.layers[category.id] = ids)));
      row.append(label, handle);
      contextMenu.bind(row, () => layerMenuItems(layer));
      section.append(row);
    }
    tree.append(section);
  }
  if (focusedKey) tree.querySelector(`[data-key="${CSS.escape(focusedKey)}"]`)?.focus();
}

// ---------- legend ----------

const legendBody = document.getElementById('legend-body');

function renderLegend() {
  legendBody.replaceChildren();
  const visible = state.layers.filter((l) => effectiveOn(l) && family(l));
  if (!visible.length) {
    const hint = document.createElement('p');
    hint.className = 'hint';
    hint.textContent = '尚未開啟任何圖層';
    legendBody.append(hint);
    return;
  }
  for (const category of orderedCategories()) {
    const layers = orderedLayers(category.id).filter((l) => visible.includes(l));
    if (!layers.length) continue;
    const group = document.createElement('div');
    group.className = 'legend-group';
    group.textContent = category.title;
    legendBody.append(group);
    for (const layer of layers) {
      const item = document.createElement('div');
      item.className = `legend-item${belowMinZoom(layer) ? ' below-min-zoom' : ''}`;
      item.append(swatch(layer), document.createTextNode(layer.title));
      if (belowMinZoom(layer)) item.title = `放大至第 ${layer.min_zoom} 級以上才顯示`;
      legendBody.append(item);
    }
  }
}

// ---------- place search (OSM Nominatim via /api/search; queried on submit only, per its usage policy) ----------

const searchForm = document.getElementById('search');
const searchInput = document.getElementById('search-input');
const searchButton = document.getElementById('search-button');
const searchResults = document.getElementById('search-results');
let searchMarker = null;

function showSearchHint(text, isError = false) {
  const p = document.createElement('p');
  p.className = `hint${isError ? ' error-text' : ''}`;
  p.textContent = text;
  searchResults.replaceChildren(p);
  searchResults.hidden = false;
}

function goToPlace(place) {
  const [west, south, east, north] = place.bbox;
  // Long-distance flights (e.g. Taipei -> Paris) would animate for ~10 s; maxDuration makes those jump instead
  map.fitBounds([[west, south], [east, north]], { padding: 60, maxZoom: 17, maxDuration: 3000 });
  searchMarker?.remove();
  searchMarker = new maplibregl.Marker({ color: '#d1242f' })
    .setLngLat([place.lon, place.lat])
    .setPopup(new maplibregl.Popup({ offset: 30, maxWidth: '320px' }).setText(place.name))
    .addTo(map);
}

function renderSearchResults(results) {
  if (!results.length) {
    showSearchHint('查無結果，試試更完整的名稱或地址');
    return;
  }
  searchResults.replaceChildren();
  for (const place of results) {
    const item = document.createElement('button');
    item.type = 'button';
    item.className = 'search-result';
    const kind = document.createElement('span');
    kind.className = 'layer-meta';
    kind.textContent = place.kind;
    item.append(document.createTextNode(place.name), kind);
    item.addEventListener('click', () => {
      for (const el of searchResults.querySelectorAll('.search-result')) el.classList.toggle('active', el === item);
      goToPlace(place);
    });
    searchResults.append(item);
  }
  searchResults.querySelector('.search-result').classList.add('active');
  const credit = document.createElement('div');
  credit.className = 'search-attribution';
  credit.innerHTML = `搜尋：Nominatim ${OSM_ATTRIBUTION}`;
  searchResults.append(credit);
  searchResults.hidden = false;
  goToPlace(results[0]);
}

searchForm.addEventListener('submit', async (e) => {
  e.preventDefault();
  const q = searchInput.value.trim();
  if (!q) return;
  searchButton.disabled = true;
  showSearchHint('搜尋中…');
  try {
    const res = await fetch(`api/search?q=${encodeURIComponent(q)}`);
    if (!res.ok) {
      const detail = await res.json().then((b) => b.detail, () => null);
      throw new Error(typeof detail === 'string' ? detail : `HTTP ${res.status}`);
    }
    renderSearchResults((await res.json()).results);
  } catch (err) {
    showSearchHint(`搜尋失敗：${err.message}`, true);
  } finally {
    searchButton.disabled = false;
  }
});

// Clearing the box (Esc or the native clear button) hides the results and the marker
searchInput.addEventListener('input', () => {
  if (searchInput.value) return;
  searchResults.hidden = true;
  searchResults.replaceChildren();
  searchMarker?.remove();
  searchMarker = null;
});

// The result list drops down over the map: clicking the map tucks it away, focusing the box brings it back
map.on('mousedown', () => {
  searchResults.hidden = true;
});
searchInput.addEventListener('focus', () => {
  if (searchResults.childElementCount) searchResults.hidden = false;
});

// ---------- panel / legend collapse, basemap switcher, theme ----------

function bindCollapse(buttonId, containerId, onToggle) {
  const button = document.getElementById(buttonId);
  const container = document.getElementById(containerId);
  button.addEventListener('click', () => {
    const collapsed = container.classList.toggle('collapsed');
    button.setAttribute('aria-expanded', String(!collapsed));
    onToggle(button, collapsed);
  });
}
// The sidebar icon is flipped by CSS; the map is resized because the sidebar shares the row with it
bindCollapse('panel-toggle', 'panel', (button, collapsed) => {
  button.title = collapsed ? '展開圖層面板' : '收合圖層面板';
  map.resize();
});
bindCollapse('legend-toggle', 'legend', (button, collapsed) => {
  button.textContent = collapsed ? '+' : '−';
  button.title = collapsed ? '展開圖例' : '收合圖例';
});

const basemapSelect = document.getElementById('basemap');
for (const b of BASEMAPS) basemapSelect.add(new Option(b.title, b.id, false, b.id === initialBasemap.id));
basemapSelect.addEventListener('change', () => {
  const basemap = BASEMAPS.find((b) => b.id === basemapSelect.value);
  prefs.basemap = basemap.id;
  savePrefs();
  popup?.remove();
  styleReady = false;
  map.setStyle(basemap.style, { diff: false });
});

// Light (default), dark, or follow the OS setting. index.html applies the saved choice before the first paint;
// this keeps it in sync afterwards. Basemaps are not changed with the theme.
const THEMES = [
  { id: 'light', label: '淺色', icon: ICON_SUN },
  { id: 'dark', label: '深色', icon: ICON_MOON },
  { id: 'system', label: '跟隨系統', icon: ICON_MONITOR },
];
const systemDark = window.matchMedia('(prefers-color-scheme: dark)');
const themeButton = document.getElementById('theme-button');
const themeChoice = () => THEMES.find((t) => t.id === prefs.theme) || THEMES[0];

function applyTheme() {
  const choice = themeChoice();
  const dark = choice.id === 'dark' || (choice.id === 'system' && systemDark.matches);
  document.documentElement.dataset.theme = dark ? 'dark' : 'light';
  themeButton.innerHTML = choice.icon;
  themeButton.title = `主題：${choice.label}`;
  themeButton.setAttribute('aria-label', `主題：${choice.label}`);
}
systemDark.addEventListener('change', applyTheme);
themeButton.addEventListener('click', () => {
  const r = themeButton.getBoundingClientRect();
  const items = THEMES.map((t) => ({
    label: t.label,
    icon: t.icon,
    checked: t.id === themeChoice().id,
    action: () => {
      prefs.theme = t.id;
      savePrefs();
      applyTheme();
    },
  }));
  contextMenu.open(items, r.right, r.bottom + 6, themeButton); // clamped to the viewport, so it opens leftwards
});
applyTheme();

// Overlays are added once both the style and the catalog are ready, whichever comes last, and again after
// every basemap switch (setStyle drops them). Tracked with our own flag: map.isStyleLoaded() also waits
// for tiles, so it can still be false after `style.load` has fired, and the overlays would never be added.
// Crossing a layer's min_zoom starts its download and refreshes the sidebar hint and legend
let belowState = '';
map.on('zoomend', () => {
  const layers = state.layers.filter(hasMinZoom);
  const now = layers.map((layer) => (belowMinZoom(layer) ? '1' : '0')).join('');
  if (now === belowState) return;
  belowState = now;
  for (const layer of layers) if (effectiveOn(layer) && !belowMinZoom(layer)) ensureData(layer);
  renderTree();
  renderLegend();
});

let styleReady = false;
map.on('style.load', () => {
  styleReady = true;
  if (state.layers.length) addOverlays();
});

// ---------- startup ----------

async function loadCatalog() {
  try {
    const res = await fetch('api/catalog');
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const catalog = await res.json();
    state.categories = catalog.categories;
    state.layers = catalog.layers;
    for (const c of state.categories) state.categoryOn.set(c.id, prefs.categories[c.id] ?? true);
    for (const l of state.layers) state.layerOn.set(l.id, prefs.layers[l.id] ?? l.default_visible);
    if (styleReady) addOverlays();
    else applyVisibility(); // starts the data downloads; the style.load handler adds the overlays
  } catch (e) {
    tree.replaceChildren();
    const p = document.createElement('p');
    p.className = 'hint error-text';
    p.textContent = `圖層清單載入失敗：${e.message}`;
    tree.append(p);
  }
}

renderLegend();
loadCatalog();
