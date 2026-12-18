/* Energy Pipeline Radar: 3D map (deck.gl) with a scroll story, then the detail sections.
   Reads the gold exports in data/. No build step. */
{
  "use strict";

  const DATA = "data/";
  const reduce = matchMedia("(prefers-reduced-motion: reduce)").matches;
  const mobile = () => innerWidth < 720;
  const nf = (v, d = 0) => (v == null || isNaN(v) ? "–" : Number(v).toLocaleString("de-AT", { minimumFractionDigits: d, maximumFractionDigits: d }));
  const gw = (mw) => nf(mw / 1000, 1) + " GW";
  const esc = (s) => String(s == null ? "" : s).replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
  const $ = (id) => document.getElementById(id);

  async function load(name) {
    try {
      const r = await fetch(DATA + name, { cache: "no-cache" });
      return r.ok ? await r.json() : null;
    } catch (e) {
      return null;
    }
  }

  // ---------- shared vocabulary ----------
  const TECH_GROUPS = { all: null, wind: ["wind", "wind_offshore"], solar: ["solar"], storage: ["storage", "storage_pumped"] };
  const TECH_LABEL = { all: "Alle", wind: "Wind", solar: "PV", storage: "Speicher" };
  const TECH_RGB = { all: [84, 219, 192], wind: [84, 219, 192], solar: [255, 200, 87], storage: [143, 179, 255] };
  const TECH_NAME = { wind: "Wind", wind_offshore: "Wind offshore", solar: "PV", storage: "Batteriespeicher", storage_pumped: "Pumpspeicher", hydro: "Wasserkraft" };
  const PHASE_LABEL = { pipeline: "Pipeline", operating: "In Betrieb" };
  const COUNTRY_NAME = { AT: "Österreich", DE: "Deutschland", IT: "Italien" };
  const STAGE_LABEL = { requested: "Anschluss beantragt", grid_review: "Netzprüfung", grid_approved: "Netz-Zustimmung", grid_contract: "Anschlussvertrag",
    permitting: "In Genehmigung", permitted: "Genehmigt", operating: "In Betrieb" };
  const ALIASES = { provinciaautonomadibolzano: "trentinoaltoadige", provinciaautonomaditrento: "trentinoaltoadige", trentinoaltoadigesudtirol: "trentinoaltoadige" };
  const regionKey = (name) => {
    if (!name) return null;
    const k = String(name).split("/")[0].split(";")[0].normalize("NFKD").replace(/[\u0300-\u036f]/g, "").toLowerCase().replace(/[^a-z]/g, "");
    return ALIASES[k] || k;
  };
  const techOk = (tech, t) => !TECH_GROUPS[tech] || TECH_GROUPS[tech].includes(t);
  const phaseOk = (phase, s) => (phase === "operating" ? s === "operating" : s !== "operating");
  function sum(rows, pred) {
    let mw = 0, n = 0;
    for (const r of rows) if (pred(r)) { mw += Number(r.mw) || 0; n += Number(r.projects) || 0; }
    return { mw, n };
  }

  // ---------- map ----------
  const VIEWS = {
    all: { longitude: 11.2, latitude: 46.2, zoom: 4.35, pitch: 52, bearing: -14 },
    DE: { longitude: 10.4, latitude: 51.0, zoom: 5.05, pitch: 52, bearing: -18 },
    IT: { longitude: 12.6, latitude: 41.9, zoom: 4.95, pitch: 52, bearing: 12 },
    AT: { longitude: 13.6, latitude: 47.9, zoom: 5.7, pitch: 46, bearing: -6 },
  };
  // On wide screens the story box sits on the left, so the map centre moves west by about 260 px.
  const viewFor = (k) => {
    const v = { ...VIEWS[k], zoom: VIEWS[k].zoom - (mobile() ? 1.1 : 0) };
    const pxPerDeg = (512 * Math.pow(2, v.zoom)) / 360;
    if (!mobile()) v.longitude -= 260 / pxPerDeg;
    else v.latitude += 190 / pxPerDeg / 1.5; // box sits on top on phones, so show the map lower down
    return v;
  };

  const state = { tech: "all", phase: "pipeline", layers: { substations: false, natura: false }, step: -1 };
  let deckgl = null, stages = [], focus = [], base = [], subs = null, natura = null, regionMode = false, plants = null, shown = [], zoomBand = 0;
  let grow = reduce ? 1 : 0, pulse = 1, vs = null, userMoved = false, flyUntil = 0, hover = null;

  function polysOf(geom) { return geom.type === "Polygon" ? [geom.coordinates] : geom.coordinates; }
  function centre(geom) {
    let best = null, bestA = -1;
    for (const p of polysOf(geom)) {
      const xs = p[0].map((c) => c[0]), ys = p[0].map((c) => c[1]);
      const a = (Math.max(...xs) - Math.min(...xs)) * (Math.max(...ys) - Math.min(...ys));
      if (a > bestA) { bestA = a; best = [(Math.max(...xs) + Math.min(...xs)) / 2, (Math.max(...ys) + Math.min(...ys)) / 2]; }
    }
    return best;
  }

  function featureRows(f) {
    return stages.filter((r) => r.country === f.properties.iso && (!regionMode || regionKey(r.region) === f.properties.key));
  }
  function valueOf(f, tech = state.tech, phase = state.phase) {
    return sum(f._rows, (r) => techOk(tech, r.technology) && phaseOk(phase, r.stage)).mw;
  }
  function maxAll() {
    return Math.max(1, ...focus.map((f) => valueOf(f, "all", state.phase)));
  }
  const MAX_H = () => (regionMode ? 260000 : 190000);
  function elevation(f, m) { return (Math.sqrt(valueOf(f)) / Math.sqrt(m)) * MAX_H(); }
  function colour(f, m) {
    const v = valueOf(f);
    if (!v) return [16, 52, 61, 200];
    const t = Math.min(1, Math.sqrt(v) / Math.sqrt(m) * 1.4);
    const a = [12, 70, 84], b = TECH_RGB[state.tech];
    const c = a.map((x, i) => Math.round(x + (b[i] - x) * (0.35 + 0.65 * t)));
    return f.properties.key === hover ? [255, 255, 255, 250] : [...c, 235];
  }

  const POINT_RGB = { wind: [84, 219, 192], wind_offshore: [40, 190, 210], solar: [255, 200, 87], storage: [143, 179, 255], storage_pumped: [190, 160, 255], hydro: [90, 170, 255], other: [200, 210, 210] };
  const SOURCE_NAME = { MaStR: "Marktstammdatenregister", UVP: "UVP-Datenbank", OSM: "OpenStreetMap", Terna: "Terna" };
  function filterPoints() {
    shown = plants ? plants.filter((d) => techOk(state.tech, d.tech) && phaseOk(state.phase, d.stage)) : [];
  }
  const HEX_RAMP = (rgb) => [0.18, 0.32, 0.48, 0.64, 0.82, 1].map((k) => [12, 70, 84].map((x, i) => Math.round(x + (rgb[i] - x) * k)));

  function layers() {
    const m = maxAll();
    const zoom = vs ? vs.zoom : 4;
    if (plants) return plantLayers(zoom);
    const L = [
      new deck.GeoJsonLayer({
        id: "base", data: base, filled: true, stroked: true, getFillColor: [6, 38, 46, 255], getLineColor: [40, 95, 105, 200], lineWidthMinPixels: 0.6,
      }),
      new deck.GeoJsonLayer({
        id: "focus", data: focus, extruded: true, filled: true, stroked: true, wireframe: false, pickable: true, autoHighlight: false,
        elevationScale: grow, getElevation: (f) => elevation(f, m), getFillColor: (f) => colour(f, m), getLineColor: [84, 219, 192, 160], lineWidthMinPixels: 1,
        material: { ambient: 0.5, diffuse: 0.55, shininess: 24, specularColor: [30, 80, 80] },
        updateTriggers: { getElevation: [state.tech, state.phase], getFillColor: [state.tech, state.phase, hover] },
        transitions: reduce ? {} : { getElevation: { duration: 1100 }, getFillColor: { duration: 700 } },
        onHover: (info) => showTip(info),
      }),
      new deck.TextLayer({
        id: "labels", data: focus.filter((f) => valueOf(f) > 0 && (!regionMode || valueOf(f) >= m * 0.08)),
        getPosition: (f) => [...f._c, elevation(f, m) * grow + 12000], getText: (f) => `${f.properties.name}  ${gw(valueOf(f))}`,
        getSize: regionMode ? 12 : 15, getColor: [255, 255, 255, 240], fontFamily: "Inter, sans-serif", fontWeight: 700, 
        parameters: { depthCompare: "always", depthWriteEnabled: false },
        background: true, getBackgroundColor: [0, 26, 33, 190], backgroundPadding: [6, 3], characterSet: "auto", billboard: true,
        updateTriggers: { getPosition: [state.tech, state.phase, grow], getText: [state.tech, state.phase] },
        transitions: reduce ? {} : { getPosition: 1100 },
      }),
    ];
    if (natura) L.push(new deck.ScatterplotLayer({
      id: "natura", data: natura, visible: state.layers.natura, getPosition: (d) => [d.lon, d.lat],
      getRadius: (d) => Math.sqrt(((d.land_area_ha || 0) * 10000) / Math.PI), radiusMinPixels: 1, filled: true, stroked: true,
      getFillColor: [110, 231, 140, 55], getLineColor: [110, 231, 140, 150], lineWidthMinPixels: 0.5, pickable: false,
    }));
    if (subs) L.push(new deck.ScatterplotLayer({
      id: "subs", data: subs, visible: state.layers.substations, getPosition: (d) => [d.lon, d.lat, 2000],
      getRadius: (d) => (d.max_voltage_kv >= 220 ? 4200 : 2400), radiusScale: pulse, radiusMinPixels: 1.6,
      getFillColor: (d) => (d.max_voltage_kv >= 220 ? [255, 200, 87, 235] : [255, 228, 160, 180]), pickable: false,
    }));
    return L;
  }

  function plantLayers(zoom) {
    const hexOn = zoom < 7;
    const L = [
      new deck.GeoJsonLayer({ id: "base", data: base, filled: true, stroked: true, getFillColor: [6, 38, 46, 255], getLineColor: [40, 95, 105, 200], lineWidthMinPixels: 0.6 }),
      new deck.GeoJsonLayer({ id: "focus-flat", data: focus, filled: true, stroked: true, getFillColor: [10, 52, 62, 255], getLineColor: [84, 219, 192, 140], lineWidthMinPixels: 1 }),
    ];
    if (natura) L.push(new deck.ScatterplotLayer({
      id: "natura", data: natura, visible: state.layers.natura, getPosition: (d) => [d.lon, d.lat],
      getRadius: (d) => Math.sqrt(((d.land_area_ha || 0) * 10000) / Math.PI), radiusMinPixels: 1, getFillColor: [110, 231, 140, 45], getLineColor: [110, 231, 140, 140], stroked: true, lineWidthMinPixels: 0.5,
    }));
    L.push(new deck.HexagonLayer({
      id: "hex", data: shown, visible: hexOn, pickable: true, extruded: true, radius: zoom < 5 ? 22000 : 12000, coverage: 0.88, upperPercentile: 99.5,
      getPosition: (d) => d.p, getElevationWeight: (d) => d.mw || 0, elevationAggregation: "SUM", getColorWeight: (d) => d.mw || 0, colorAggregation: "SUM",
      elevationScale: (zoom < 5 ? 90 : 45) * grow, colorRange: HEX_RAMP(TECH_RGB[state.tech]),
      material: { ambient: 0.5, diffuse: 0.6, shininess: 24, specularColor: [30, 80, 80] },
      updateTriggers: { getElevationWeight: [state.tech, state.phase], getColorWeight: [state.tech, state.phase] },
      transitions: reduce ? {} : { elevationScale: 900 },
      onHover: (info) => showTip(info),
    }));
    L.push(new deck.ScatterplotLayer({
      id: "plants", data: shown, pickable: !hexOn, opacity: hexOn ? 0.35 : 0.95,
      getPosition: (d) => d.p, getRadius: (d) => 220 * Math.sqrt(Math.max(d.mw || 0.05, 0.05)), radiusMinPixels: hexOn ? 0.6 : 2, radiusMaxPixels: 40,
      getFillColor: (d) => [...(POINT_RGB[d.tech] || POINT_RGB.other), d.stage === "operating" ? 220 : 255], stroked: !hexOn, lineWidthMinPixels: 1,
      getLineColor: (d) => (d.stage === "operating" ? [0, 26, 33, 200] : [255, 255, 255, 230]),
      updateTriggers: { getFillColor: [state.tech, state.phase] },
      onHover: (info) => showTip(info),
    }));
    if (subs) L.push(new deck.ScatterplotLayer({
      id: "subs", data: subs, visible: state.layers.substations, getPosition: (d) => [d.lon, d.lat],
      getRadius: (d) => (d.max_voltage_kv >= 220 ? 4200 : 2400), radiusScale: pulse, radiusMinPixels: 1.6,
      getFillColor: (d) => (d.max_voltage_kv >= 220 ? [255, 200, 87, 235] : [255, 228, 160, 180]),
    }));
    return L;
  }

  function showTip(info) {
    const tip0 = $("tip");
    const o = info && info.object;
    if (o && (o.points || o.p || o.elevationValue != null)) {
      hover = null;
      if (o.p) {
        tip0.innerHTML = `<b>${esc(o.label || TECH_NAME[o.tech] || "Anlage")}</b><span>Technologie<em>${esc(TECH_NAME[o.tech] || o.tech)}</em></span><span>Leistung<em>${o.mw ? nf(o.mw, o.mw < 10 ? 2 : 0) + " MW" : "–"}</em></span><span>Stufe<em>${esc(STAGE_LABEL[o.stage] || o.stage)}</em></span>${o.detail ? `<span>Ort<em>${esc(o.detail)}</em></span>` : ""}<span>Quelle<em>${esc(SOURCE_NAME[o.src] || o.src)}</em></span>`;
      } else {
        const pts = o.points ? o.points.map((x) => x.source || x) : null;
        const mw = o.elevationValue != null ? o.elevationValue : pts.reduce((a, d) => a + (d.mw || 0), 0);
        const n = o.count != null ? o.count : pts ? pts.length : 0;
        tip0.innerHTML = `<b>${mw >= 1000 ? gw(mw) : nf(mw) + " MW"} in dieser Wabe</b><span>Einträge<em>${nf(n)}</em></span><span>Filter<em>${TECH_LABEL[state.tech]} · ${PHASE_LABEL[state.phase]}</em></span><span style="margin-top:4px">Hineinzoomen<em>zeigt jede Anlage</em></span>`;
      }
      tip0.style.left = Math.min(info.x + 16, innerWidth - 300) + "px";
      tip0.style.top = Math.max(info.y - 10, 70) + "px";
      tip0.hidden = false;
      return;
    }
    if (plants) { tip0.hidden = true; return; }
    const tip = $("tip");
    const f = info && info.object;
    const key = f ? f.properties.key : null;
    if (key !== hover) { hover = key; redraw(); }
    if (!f) { tip.hidden = true; return; }
    const by = {};
    f._rows.filter((r) => techOk(state.tech, r.technology)).forEach((r) => { by[r.stage] = (by[r.stage] || 0) + Number(r.mw); });
    const lines = Object.entries(by).sort((a, b) => b[1] - a[1]).map(([s, mw]) => `<span>${esc(STAGE_LABEL[s] || s)}<em>${gw(mw)}</em></span>`).join("");
    tip.innerHTML = `<b>${esc(f.properties.name)}</b>${lines || "<span>keine Daten</span>"}<span style="margin-top:4px">Filter<em>${TECH_LABEL[state.tech]}</em></span>`;
    tip.style.left = Math.min(info.x + 16, innerWidth - 300) + "px";
    tip.style.top = Math.max(info.y - 10, 70) + "px";
    tip.hidden = false;
  }

  function redraw() { if (deckgl) deckgl.setProps({ layers: layers() }); }

  function flyTo(name) {
    if (!deckgl) return;
    userMoved = false;
    const target = viewFor(name);
    const dur = reduce ? 0 : 2400;
    flyUntil = performance.now() + dur;
    deckgl.setProps({ initialViewState: { ...target, transitionDuration: dur, transitionInterpolator: new deck.FlyToInterpolator({ speed: 1.4 }) } });
  }

  function zoomBy(d) {
    if (!deckgl) return;
    userMoved = true;
    // zoom towards the middle of the free map area (right of the story box on wide screens)
    let c = [vs.longitude, vs.latitude];
    try {
      const vp = deckgl.getViewports()[0];
      const x = mobile() ? innerWidth / 2 : (innerWidth + 500) / 2;
      const y = mobile() ? innerHeight * 0.65 : innerHeight / 2;
      if (d > 0) c = vp.unproject([x, y]);
    } catch (e) { /* keep centre */ }
    vs = { ...vs, longitude: c[0], latitude: c[1], zoom: Math.max(3, Math.min(12, vs.zoom + d)), transitionDuration: reduce ? 0 : 600, transitionInterpolator: new deck.FlyToInterpolator() };
    deckgl.setProps({ initialViewState: vs });
  }

  function loop(t) {
    let dirty = false;
    if (grow < 1) { grow = Math.min(1, grow + 0.012); dirty = true; }
    if (state.layers.substations && subs) { pulse = 1 + 0.35 * Math.sin(t / 380); dirty = true; }
    if (dirty) redraw();
    if (state.step === 0 && !userMoved && t > flyUntil && deckgl) {
      vs = { ...vs, bearing: vs.bearing + 0.035 };
      deckgl.setProps({ initialViewState: { ...vs, transitionDuration: 0 } });
    }
    requestAnimationFrame(loop);
  }

  function initDeck() {
    vs = viewFor("all");
    try {
      const lights = new deck.LightingEffect({
        ambient: new deck.AmbientLight({ color: [255, 255, 255], intensity: 1.1 }),
        sun: new deck.DirectionalLight({ color: [255, 255, 255], intensity: 2.4, direction: [-2, -6, -3] }),
      });
      deckgl = new deck.Deck({
        parent: $("deck"), initialViewState: vs, effects: [lights],
        controller: { scrollZoom: false, dragRotate: true, touchRotate: true, doubleClickZoom: true, keyboard: false },
        onViewStateChange: ({ viewState, interactionState }) => {
          vs = viewState;
          const band = vs.zoom < 5 ? 0 : vs.zoom < 7 ? 1 : 2;
          if (band !== zoomBand) { zoomBand = band; redraw(); }
          if (interactionState && (interactionState.isDragging || interactionState.isPanning || interactionState.isRotating)) userMoved = true;
          return viewState;
        },
        getCursor: ({ isHovering, isDragging }) => (isDragging ? "grabbing" : isHovering ? "pointer" : "grab"),
        layers: [],
      });
      redraw();
      if (!reduce) requestAnimationFrame(loop);
    } catch (e) {
      $("deck").innerHTML = `<p class="empty" style="margin:120px 24px">Die 3D-Karte braucht WebGL, das dieser Browser nicht bereitstellt.</p>`;
    }
  }

  // ---------- map controls ----------
  function renderHud() {
    $("tech-pills").innerHTML = Object.keys(TECH_GROUPS).map((k) => `<button type="button" data-k="${k}" aria-pressed="${state.tech === k}">${TECH_LABEL[k]}</button>`).join("");
    $("phase-pills").innerHTML = Object.keys(PHASE_LABEL).map((k) => `<button type="button" data-k="${k}" aria-pressed="${state.phase === k}">${PHASE_LABEL[k]}</button>`).join("");
    const tg = [["substations", "Umspannwerke", "#FFC857", subs], ["natura", "Natura 2000", "#6EE78C", natura]];
    $("layer-toggles").innerHTML = tg.map(([k, l, c, d]) => `<button type="button" data-k="${k}" aria-pressed="${state.layers[k]}" ${d ? "" : "disabled title=\"folgt mit dem nächsten Datenexport\""} style="color:${c}"><i style="background:${c}"></i><span style="color:#fff">${l}</span></button>`).join("");
    const r = TECH_RGB[state.tech];
    if (plants) {
      const dots = [["wind", "Wind"], ["solar", "PV"], ["storage", "Batterie"], ["storage_pumped", "Pumpspeicher"], ["hydro", "Wasserkraft"]]
        .map(([k, l]) => `<span style="display:inline-flex;align-items:center;gap:5px;margin-right:10px"><i style="width:9px;height:9px;border-radius:50%;background:rgb(${POINT_RGB[k].join(",")})"></i>${l}</span>`).join("");
      $("map-legend").innerHTML = `<b>${PHASE_LABEL[state.phase]} · ${TECH_LABEL[state.tech]} · ${nf(shown.length)} Einträge</b><div style="margin:6px 0">${dots}</div><div>Säulen: Summe der MW je Wabe. Hineinzoomen zeigt jede einzelne Anlage, Pipeline-Projekte mit weißem Rand. DE: Anlagen ab 100 kW mit Koordinaten (MaStR). AT, IT: gebaute Anlagen aus OpenStreetMap, Pipeline je Gemeinde.</div>`;
      return;
    }
    $("map-legend").innerHTML = `<b>${PHASE_LABEL[state.phase]} · ${TECH_LABEL[state.tech]}</b><div class="ramp" style="background:linear-gradient(90deg,rgb(16,60,72),rgb(${r.join(",")}))"></div><div class="ends"><span>wenig MW</span><span>viel MW</span></div><div style="margin-top:6px">Säulenhöhe: Quadratwurzel der MW. ${regionMode ? "Je Region." : "Je Land, Regionen folgen mit dem nächsten Datenexport."} ${state.phase === "operating" ? "In Betrieb nur für Deutschland." : "Italien: Anschlussanträge, DE und AT: Genehmigungen."}</div>`;
  }
  function setState(patch, fromUser) {
    Object.assign(state, patch);
    filterPoints();
    if (patch.layers) state.layers = { ...state.layers, ...patch.layers };
    renderHud();
    redraw();
    if (fromUser) userMoved = true;
  }
  function bindHud() {
    $("zoom-in").addEventListener("click", () => zoomBy(1));
    $("zoom-out").addEventListener("click", () => zoomBy(-1));
    $("tech-pills").addEventListener("click", (e) => { const b = e.target.closest("button"); if (b) setState({ tech: b.dataset.k }, true); });
    $("phase-pills").addEventListener("click", (e) => { const b = e.target.closest("button"); if (b) setState({ phase: b.dataset.k }, true); });
    $("layer-toggles").addEventListener("click", (e) => { const b = e.target.closest("button"); if (b && !b.disabled) setState({ layers: { [b.dataset.k]: !state.layers[b.dataset.k] } }, true); });
  }

  // ---------- story ----------
  function buildSteps() {
    const s = (pred) => sum(stages, pred).mw;
    const deOp = s((r) => r.country === "DE" && r.stage === "operating");
    const dePerm = s((r) => r.country === "DE" && r.stage === "permitted");
    const dePermWind = s((r) => r.country === "DE" && r.stage === "permitted" && r.technology.startsWith("wind"));
    const dePermSolar = s((r) => r.country === "DE" && r.stage === "permitted" && r.technology === "solar");
    const deBatPerm = s((r) => r.country === "DE" && r.stage === "permitted" && r.technology === "storage");
    const deBatOp = s((r) => r.country === "DE" && r.stage === "operating" && r.technology === "storage");
    const it = s((r) => r.country === "IT");
    const itBat = s((r) => r.country === "IT" && r.technology === "storage");
    const itContract = s((r) => r.country === "IT" && r.stage === "grid_contract");
    const at = sum(stages, (r) => r.country === "AT" && r.stage !== "operating");
    const atWind = s((r) => r.country === "AT" && r.stage !== "operating" && r.technology.startsWith("wind"));
    const subsN = subs ? subs.length : 0, natN = natura ? natura.length : 0;
    const count = (mw, unit = "GW") => `<span data-count="${(mw / 1000).toFixed(1)}">0</span> ${unit}`;

    return [
      { view: "all", st: { tech: "all", phase: "pipeline", layers: { substations: false, natura: false } }, html: `
        <p class="kicker">Projekt-Pipeline Wind, PV und Speicher · <span id="asof"></span></p>
        <h1>Wo in Österreich, Deutschland und Italien die nächsten Gigawatt entstehen</h1>
        <p>Offene Register und Behördendaten, monatlich aktualisiert. Für Projektentwickler, die wissen wollen, wo sich die Pipeline staut und wo noch Platz ist.</p>
        <div class="kpis">
          <div class="kpi"><b>${count(dePerm)}</b><span>DE genehmigt, nicht gebaut</span></div>
          <div class="kpi"><b>${count(it)}</b><span>IT Netzanschlussanträge</span></div>
          <div class="kpi"><b>${count(at.mw)}</b><span>AT UVP-genehmigt</span></div>
          <div class="kpi"><b>${count(deOp)}</b><span>DE in Betrieb</span></div>
        </div>
        <div class="scroll-hint"><i aria-hidden="true"></i>Scrollen für die Tour durch die drei Länder</div>` },
      { view: "DE", st: { tech: "wind", phase: "pipeline" }, html: `
        <p class="kicker">Deutschland</p><h2>Genehmigt, aber noch nicht am Netz</h2>
        <div class="big"><span class="nw">${gw(dePermWind)}</span><small>Wind</small></div>
        <p>Von ${gw(dePerm)} genehmigter Leistung entfällt der Großteil auf Wind. Dazu kommen ${gw(dePermSolar)} PV und ${gw(deBatPerm)} Batteriespeicher.</p>` },
      { view: "IT", st: { tech: "all", phase: "pipeline" }, html: `
        <p class="kicker">Italien</p><h2>Ein Antragsstau ohnegleichen</h2>
        <div class="big"><span class="nw">${gw(it)}</span><small>beantragt</small></div>
        <p>Das ist ein Vielfaches der rund 130 GW Kraftwerksleistung, die Italien heute hat. ${nf((itBat / Math.max(it, 1)) * 100)} % davon sind Batteriespeicher, ${gw(itContract)} haben schon einen Anschlussvertrag.</p>` },
      { view: "AT", st: { tech: "all", phase: "pipeline" }, html: `
        <p class="kicker">Österreich</p><h2>Wenige, große Projekte</h2>
        <div class="big"><span class="nw">${gw(at.mw)}</span><small>genehmigt</small></div>
        <p>${nf(at.n)} Großprojekte der letzten drei Jahre, ${nf((atWind / Math.max(at.mw, 1)) * 100)} % davon Wind. Batteriespeicher brauchen meist keine UVP und fehlen hier.</p>` },
      { view: "all", st: { tech: "storage", phase: "pipeline" }, html: `
        <p class="kicker">Speicher</p><h2>Der neue Markt</h2>
        <div class="big">${deBatOp ? nf(deBatPerm / deBatOp, 1) + " ×" : "–"}<small>DE</small></div>
        <p>In Deutschland ist ${deBatOp ? nf(deBatPerm / deBatOp, 1) + "-mal" : ""} so viel Batterieleistung genehmigt, wie heute läuft. In Italien liegen ${gw(itBat)} Anträge für Batteriespeicher.</p>` },
      { view: "all", st: { tech: "all", phase: "pipeline", layers: { substations: !!subs, natura: !!natura } }, html: `
        <p class="kicker">Netz und Natur</p><h2>Wo Platz ist und wo nicht</h2>
        ${subs || natura ? `<p>${nf(subsN)} Umspannwerke ab 110 kV leuchten gelb, ${nf(natN)} Natura-2000-Gebiete grün. Viel Pipeline bei wenig Netz heißt Wartezeit, Schutzgebiete sind für Wind meist ausgeschlossen.</p>` : `<p>Umspannwerke ab 110 kV und Natura-2000-Schutzgebiete kommen mit dem nächsten Datenexport auf die Karte. Viel Pipeline bei wenig Netz heißt Wartezeit, Schutzgebiete sind für Wind meist ausgeschlossen.</p>`}` },
      { view: "all", st: {}, html: `
        <p class="kicker">Selbst erkunden</p><h2>Die Karte gehört Ihnen</h2>
        <p>Oben rechts Technologie und Phase wählen, Ebenen ein- und ausschalten. Karte ziehen zum Verschieben, mit Strg oder rechter Maustaste drehen und kippen, Mit + und − oder Doppelklick hineinzoomen: Dann erscheint jede einzelne Anlage. Über eine Säule oder einen Punkt fahren zeigt Details.</p>` },
    ];
  }

  function countUp(el) {
    const to = parseFloat(el.dataset.count);
    if (reduce || isNaN(to)) { el.textContent = nf(to, 1); return; }
    const t0 = performance.now();
    const tick = (t) => { const k = Math.min(1, (t - t0) / 1400); el.textContent = nf(to * (1 - Math.pow(1 - k, 3)), 1); if (k < 1) requestAnimationFrame(tick); };
    requestAnimationFrame(tick);
  }

  function renderSteps(meta) {
    const steps = buildSteps();
    $("steps").innerHTML = steps.map((s, i) => `<div class="step" data-i="${i}"><div class="box">${s.html}</div></div>`).join("");
    if (meta && meta.as_of) $("asof").textContent = "Stand " + new Date(meta.as_of).toLocaleDateString("de-AT", { month: "long", year: "numeric" });
    $("steps").querySelectorAll("[data-count]").forEach(countUp);
    const els = [...$("steps").querySelectorAll(".step")];
    const io = new IntersectionObserver((entries) => {
      entries.forEach((e) => {
        if (!e.isIntersecting) return;
        const i = Number(e.target.dataset.i);
        if (i === state.step) return;
        els.forEach((el) => el.classList.toggle("active", el === e.target));
        state.step = i;
        setState(steps[i].st);
        flyTo(steps[i].view);
      });
    }, { threshold: 0.5 });
    els.forEach((el) => io.observe(el));
  }

  // ---------- detail sections ----------
  const CARD_COUNTRIES = [
    { key: "DE", source: "Marktstammdatenregister, Anlagen", unit: "Anlagen", stages: ["permitted", "operating"], note: "Anlagen ab Mindestgröße. Kleine Dachanlagen und Heimspeicher sind nicht enthalten." },
    { key: "AT", source: "UVP-Datenbank, Großprojekte", unit: "Projekte", stages: ["permitting", "permitted"], note: "Nur Projekte mit UVP-Pflicht. Batteriespeicher und kleinere Projekte brauchen meist keine UVP." },
    { key: "IT", source: "Terna, Netzanschlussanträge", unit: "Anträge", stages: ["requested", "grid_review", "grid_approved", "grid_contract"], note: "Anträge, keine Baugenehmigungen. Italien hat heute rund 130 GW Kraftwerksleistung installiert." },
  ];
  let cardTech = "all";
  function renderCards() {
    $("card-pills").innerHTML = Object.keys(TECH_GROUPS).map((k) => `<button type="button" data-k="${k}" aria-pressed="${k === cardTech}">${TECH_LABEL[k]}</button>`).join("");
    $("country-cards").innerHTML = CARD_COUNTRIES.map((c) => {
      const rows = c.stages.map((s) => ({ label: s === "permitted" && c.key === "AT" ? "UVP-genehmigt, letzte 3 Jahre" : STAGE_LABEL[s], ...sum(stages, (r) => r.country === c.key && r.stage === s && techOk(cardTech, r.technology)) })).filter((r) => r.mw > 0);
      const max = Math.max(1, ...rows.map((r) => r.mw));
      const body = rows.length
        ? rows.map((r) => `<div><div class="row-head"><span>${esc(r.label)}</span><b>${gw(r.mw)}</b></div><div class="bar"><i data-w="${Math.max(2, Math.round((r.mw / max) * 100))}"></i></div><span class="small-t">${nf(r.n)} ${c.unit}</span></div>`).join("")
        : `<p class="empty">Für diese Auswahl liegen in dieser Quelle keine Daten vor.</p>`;
      return `<article class="card"><div><h3>${COUNTRY_NAME[c.key]}</h3><span class="src">${c.source}</span></div>${body}<p class="note">${c.note}</p></article>`;
    }).join("");
    fillBars($("ueberblick"));
  }
  function fillBars(scope) {
    if (!scope.classList.contains("in")) return;
    requestAnimationFrame(() => scope.querySelectorAll(".bar i[data-w]").forEach((i) => { i.style.width = i.dataset.w + "%"; }));
  }

  function renderStorage(spreads) {
    const s = (pred) => sum(stages, pred).mw;
    const deOp = s((r) => r.country === "DE" && r.stage === "operating" && r.technology === "storage");
    const dePerm = s((r) => r.country === "DE" && r.stage === "permitted" && r.technology === "storage");
    const itAll = s((r) => r.country === "IT" && r.technology === "storage");
    const itContract = s((r) => r.country === "IT" && r.stage === "grid_contract" && r.technology === "storage");
    const tiles = [
      ["Deutschland", deOp ? nf(dePerm / deOp, 1) + " ×" : "–", `So viel Batterieleistung ist genehmigt (${gw(dePerm)}) wie heute läuft (${gw(deOp)}).`],
      ["Italien", gw(itAll), `Anträge für Batteriespeicher bei Terna, davon ${gw(itContract)} mit Anschlussvertrag.`],
      ["Österreich", null, "Batteriespeicher brauchen meist keine UVP, ein öffentliches Register fehlt."],
    ];
    $("storage-tiles").innerHTML = tiles.map(([h, v, p]) => `<div class="tile"><div class="t-head">${h}</div><div class="t-value${v ? "" : " na"}">${v || "keine Daten"}</div><p>${esc(p)}</p></div>`).join("");

    const open = (spreads || []).filter((r) => /CC BY/i.test(r.license_info || ""));
    if (!open.length) {
      $("prices").innerHTML = `<div class="price-box"><h3>Batterie-Marge nach Monat</h3><p class="empty">Tägliche Preisspreads je Preiszone kommen mit dem nächsten Datenexport.</p></div>`;
      return;
    }
    const zones = [...new Set(open.map((r) => r.zone))].sort();
    const hidden = [...new Set((spreads || []).filter((r) => !/CC BY/i.test(r.license_info || "")).map((r) => r.zone))];
    $("prices").innerHTML = `<div class="price-box"><div class="block-head" style="margin-bottom:0"><div><h3>Batterie-Marge nach Monat</h3><p class="small-t">Indikative Marge einer 1-MW/2-MWh-Batterie aus Day-Ahead-Preisen, in € je MW und Monat.</p></div><label class="select">Preiszone<select id="zone">${zones.map((z) => `<option>${esc(z)}</option>`).join("")}</select></label></div><div id="zone-chart"></div>${hidden.length ? `<p class="small-t">Nicht gezeigt, weil die Preise dieser Zonen nur intern genutzt werden dürfen: ${hidden.map(esc).join(", ")}.</p>` : ""}<p class="small-t">Preise: Energy-Charts (Fraunhofer ISE), CC BY 4.0.</p></div>`;
    const draw = () => {
      const z = $("zone").value;
      const rows = open.filter((r) => r.zone === z).sort((a, b) => a.month.localeCompare(b.month)).slice(-12);
      const max = Math.max(1, ...rows.map((r) => r.battery_2h_eur_per_mw || 0));
      $("zone-chart").innerHTML = `<div class="chart" style="--n:${rows.length}" role="img" aria-label="Batterie-Marge je Monat in ${esc(z)}">${rows.map((r, i) => `<div title="${esc(r.month)}: ${nf(r.battery_2h_eur_per_mw)} €/MW" style="height:${Math.round(((r.battery_2h_eur_per_mw || 0) / max) * 100)}%;animation-delay:${i * 50}ms"></div>`).join("")}</div><div class="chart-x" style="--n:${rows.length}">${rows.map((r) => `<span>${esc(r.month.slice(5))}/${esc(r.month.slice(2, 4))}</span>`).join("")}</div><div class="scroll" style="margin-top:16px"><table class="t"><thead><tr><th scope="col">Monat</th><th scope="col" class="num">Ø Preis €/MWh</th><th scope="col" class="num">Ø Tagesspread €/MWh</th><th scope="col" class="num">Negative Stunden</th><th scope="col" class="num">Marge €/MW</th></tr></thead><tbody>${rows.slice().reverse().map((r) => `<tr><th scope="row">${esc(r.month)}</th><td class="num">${nf(r.avg_price_eur_mwh, 1)}</td><td class="num">${nf(r.avg_daily_spread_eur_mwh, 1)}</td><td class="num">${nf(r.negative_hours)}</td><td class="num">${nf(r.battery_2h_eur_per_mw)}</td></tr>`).join("")}</tbody></table></div>`;
    };
    $("zone").addEventListener("change", draw);
    draw();
  }

  function renderDevelopers(devs) {
    if (!devs || !devs.length) {
      $("developers").innerHTML = `<p class="empty">Die Liste der aktivsten Entwickler kommt mit dem nächsten Datenexport. Projektgesellschaften werden später über das LEI-Register (GLEIF) ihren Konzernen zugeordnet.</p>`;
      return;
    }
    const by = {};
    devs.forEach((d) => {
      const k = d.company_name;
      by[k] = by[k] || { name: k, mw: 0, units: 0, tech: {} };
      by[k].mw += Number(d.mw) || 0;
      by[k].units += Number(d.units) || 0;
      by[k].tech[d.technology] = (by[k].tech[d.technology] || 0) + (Number(d.mw) || 0);
    });
    const top = Object.values(by).sort((a, b) => b.mw - a.mw).slice(0, 15);
    const max = Math.max(1, top[0].mw);
    $("developers").innerHTML = `<div class="scroll"><table class="t"><thead><tr><th scope="col">Unternehmen</th><th scope="col">Technologien</th><th scope="col" class="num">Anlagen</th><th scope="col" class="num">MW genehmigt</th></tr></thead><tbody>${top.map((d) => `<tr><th scope="row">${esc(d.name)}<div class="bar" style="max-width:240px"><i data-w="${Math.round((d.mw / max) * 100)}"></i></div></th><td>${Object.entries(d.tech).sort((a, b) => b[1] - a[1]).map(([t]) => esc(TECH_NAME[t] || t)).join(", ")}</td><td class="num">${nf(d.units)}</td><td class="num">${nf(d.mw)}</td></tr>`).join("")}</tbody></table></div><p class="small-t">Deutschland, Betreiber laut MaStR mit Anlagen in Planung, nur Unternehmen. Noch ohne Konzernzuordnung, eine Projektgesellschaft zählt einzeln. Italien veröffentlicht keine Firmen.</p>`;
  }

  function revealOnScroll() {
    const io = new IntersectionObserver((entries) => entries.forEach((e) => {
      if (!e.isIntersecting) return;
      e.target.classList.add("in");
      fillBars(e.target);
      io.unobserve(e.target);
    }), { threshold: 0.12 });
    document.querySelectorAll(".reveal").forEach((el) => io.observe(el));
  }

  // ---------- start ----------
  (async () => {
    const [st, meta, countries, regions, spreads, devs, sub, nat, pl] = await Promise.all([
      load("gold_pipeline_stages.json"), load("meta.json"), load("countries.geojson"), load("regions.geojson"),
      load("gold_price_spreads.json"), load("gold_developers.json"), load("substations.json"), load("natura_sites.json"), load("plants.json"),
    ]);
    if (pl && pl.rows && pl.rows.length) {
      plants = pl.rows.map((r) => ({ p: [r[0], r[1]], mw: r[2], tech: pl.tech[r[3]], stage: pl.stage[r[4]], country: pl.country[r[5]], src: pl.source[r[6]], label: r[7], detail: r[8] }));
      filterPoints();
    }
    if (!st) {
      $("steps").innerHTML = `<div class="step"><div class="box"><p>Daten konnten nicht geladen werden. Die Seite muss über einen Webserver laufen (siehe website/README.md).</p></div></div>`;
      return;
    }
    stages = st;
    subs = sub && sub.length ? sub : null;
    natura = nat && nat.length ? nat : null;
    const all = (countries && countries.features) || [];
    regionMode = !!(regions && regions.features && regions.features.length && stages.some((r) => r.region));
    if (regionMode) {
      const byKey = {};
      for (const f of regions.features) {
        const k = f.properties.region_key;
        if (!byKey[k]) byKey[k] = { type: "Feature", properties: { iso: f.properties.country, key: k, name: f.properties.name }, geometry: { type: "MultiPolygon", coordinates: [] } };
        byKey[k].geometry.coordinates.push(...polysOf(f.geometry));
      }
      focus = Object.values(byKey);
      base = all;
    } else {
      focus = all.filter((f) => f.properties.iso).map((f) => ({ ...f, properties: { iso: f.properties.iso, key: f.properties.iso, name: COUNTRY_NAME[f.properties.iso] } }));
      base = all.filter((f) => !f.properties.iso);
    }
    focus.forEach((f) => { f._rows = featureRows(f); f._c = centre(f.geometry); });
    if (spreads) $("sources").textContent += " · Energy-Charts (Fraunhofer ISE)";
    if (subs || natura || regionMode) $("sources").textContent += " · Natura 2000 (EEA) · © OpenStreetMap contributors · Regionsgrenzen © EuroGeographics";

    renderHud();
    bindHud();
    initDeck();
    renderSteps(meta);
    $("card-pills").addEventListener("click", (e) => { const b = e.target.closest("button"); if (b) { cardTech = b.dataset.k; renderCards(); } });
    renderCards();
    renderStorage(spreads);
    renderDevelopers(devs);
    revealOnScroll();
    addEventListener("resize", () => flyTo(["all", "DE", "IT", "AT", "all", "all", "all"][Math.max(0, state.step)]));
  })();
}
