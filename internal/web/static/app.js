// WarnFlux dashboard poller — no external dependencies.
// Refreshes the dashboard sections every 5 seconds via fetch.
// On session expiry (401) the browser is sent back to the login page.

  // Offline mode (server-side switch): the home page stamps the flag on
  // <body data-offline>, admin pages (compose picker) expose it as
  // window.WF_OFFLINE. While on, the maps never contact a CDN or a tile
  // provider — only the station itself.
  function wfOffline() {
    return document.body.getAttribute("data-offline") === "1" ||
      window.WF_OFFLINE === true;
  }

  // Optional operator-configured basemap (web.tiles_*): the server stamps
  // the tile template, zoom range, panning bounds and credit line on
  // <body data-tiles-*>. One raster tile set serves BOTH themes; nothing
  // is stamped when the built-in providers are in use.
  var wfTileCfg = (function () {
    var b = document.body;
    function num(name) {
      var v = parseInt(b.getAttribute("data-tiles-" + name) || "", 10);
      return isNaN(v) ? 0 : v;
    }
    return {
      url: (b.getAttribute("data-tiles-template") || "").trim(),
      minZoom: num("min-zoom"),
      maxZoom: num("max-zoom"),
      bounds: (b.getAttribute("data-tiles-bounds") || "").trim(),
      attrib: b.getAttribute("data-tiles-attrib") || ""
    };
  })();

  // wfCustomTiles reports whether the maps should use the configured
  // basemap (never while the offline switch holds: the local tree wins).
  function wfCustomTiles() {
    return wfTileCfg.url !== "" && !wfOffline();
  }

  // wfTileBounds parses the configured "south,west,north,east" box into
  // a Leaflet bounds object (null when unset or malformed).
  function wfTileBounds() {
    if (!wfCustomTiles() || wfTileCfg.bounds === "") {
      return null;
    }
    var p = wfTileCfg.bounds.split(",").map(function (s) { return parseFloat(s); });
    if (p.length !== 4 || p.some(function (v) { return isNaN(v); })) {
      return null;
    }
    return L.latLngBounds([p[0], p[1]], [p[2], p[3]]);
  }

  // wfTileLayerOpts carries the custom basemap limits (zoom range and the
  // covered bounds) into one L.tileLayer call.
  function wfTileLayerOpts() {
    var opts = { maxZoom: 19 };
    if (!wfCustomTiles()) {
      return opts;
    }
    if (wfTileCfg.minZoom > 0) { opts.minZoom = wfTileCfg.minZoom; }
    if (wfTileCfg.maxZoom > 0) { opts.maxZoom = wfTileCfg.maxZoom; }
    var b = wfTileBounds();
    if (b) { opts.bounds = b; }
    return opts;
  }

  // wfApplyMapLimits clamps a map to the configured zoom range and
  // panning box: the custom tile set only covers that area.
  function wfApplyMapLimits(map) {
    if (!map || !wfCustomTiles()) {
      return;
    }
    if (wfTileCfg.minZoom > 0) { map.setMinZoom(wfTileCfg.minZoom); }
    if (wfTileCfg.maxZoom > 0) { map.setMaxZoom(wfTileCfg.maxZoom); }
    var b = wfTileBounds();
    if (b) { map.setMaxBounds(b); }
  }

  // wfMapMinZoom is the lowest zoom an initial setView should ask for
  // (0 when no custom tile range is configured).
  function wfMapMinZoom() {
    return wfCustomTiles() ? wfTileCfg.minZoom : 0;
  }

  // web.base_path: the server re-prefixes the static URLs, but the ones this
  // script derives from window.location at runtime must be trimmed by hand.
  // The prefix arrives in <meta name="wf-base"> (injected by the server).
  var wfBase = (function () {
    var m = document.querySelector('meta[name="wf-base"]');
    return m ? (m.getAttribute("content") || "") : "";
  })();
  function wfLocalPath(path) {
    if (wfBase && path.indexOf(wfBase) === 0) {
      path = path.slice(wfBase.length);
      return path === "" ? "/" : path;
    }
    return path;
  }

  // The local tile tree has a limited depth; beyond it Leaflet must
  // stretch the deepest tiles (maxNativeZoom) instead of requesting
  // missing zoom levels. The deepest level comes from the server once
  // and is shared by every offline map on the page.
  var localTilesMaxZoom = 0;
  var localTilesMaxZoomP = null;
  function fetchLocalTilesMaxZoom() {
    if (!wfOffline()) {
      return Promise.resolve(0);
    }
    if (localTilesMaxZoomP) {
      return localTilesMaxZoomP;
    }
    localTilesMaxZoomP = fetch("/api/tiles/maxzoom", { credentials: "same-origin", cache: "no-store" })
      .then(function (r) { return r.ok ? r.json() : null; })
      .then(function (j) {
        localTilesMaxZoom = j && j.maxzoom > 0 ? j.maxzoom : 0;
        return localTilesMaxZoom;
      })
      .catch(function () { return 0; });
    return localTilesMaxZoomP;
  }

  // clampNativeZoom makes one local-tile layer stretch its deepest zoom
  // instead of going blank when the operator zooms past the tree.
  function clampNativeZoom(layer) {
    if (!layer || !wfOffline()) {
      return;
    }
    fetchLocalTilesMaxZoom().then(function (z) {
      if (z > 0 && layer.options) {
        layer.options.maxNativeZoom = z;
      }
    });
  }

  // wfTileURL picks the shared base tiles for every admin map: the
  // station's own tree in offline mode, the operator's custom basemap
  // when configured, the light/dark provider otherwise.
  function wfTileURL() {
    if (wfOffline()) {
      return "/tiles/{z}/{x}/{y}.jpg";
    }
    if (wfCustomTiles()) {
      return wfTileCfg.url;
    }
    var dark = document.documentElement.getAttribute("data-theme") !== "light";
    return dark
      ? "https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Dark_Gray_Base/MapServer/tile/{z}/{y}/{x}"
      : "https://server.arcgisonline.com/ArcGIS/rest/services/World_Street_Map/MapServer/tile/{z}/{y}/{x}";
  }

  // wfMapAttrib is the matching attribution line for the tiles above.
  function wfMapAttrib() {
    if (wfOffline()) {
      return "WarnFlux (local tiles)";
    }
    if (wfCustomTiles()) {
      return wfTileCfg.attrib;
    }
    return '<a href="https://www.openstreetmap.org/copyright" target="_blank" rel="noopener noreferrer">OpenStreetMap</a> © <a href="https://www.esri.com/en-us/legal/terms/data-attributions" target="_blank" rel="noopener noreferrer">Esri</a> · <a href="https://leafletjs.com/" target="_blank" rel="noopener noreferrer">Leaflet</a>';
  }

  // The renderer line under the map: Leaflet always hosts it, but vector
  // styles are drawn by MapLibre GL — and the combined home map uses those
  // by default, so naming only Leaflet would credit the wrong engine.
  var ENGINE_LEAFLET = '<a href="https://leafletjs.com/" target="_blank" rel="noopener noreferrer">Leaflet</a>';
  var ENGINE_MAPLIBRE = ENGINE_LEAFLET + ' + <a href="https://maplibre.org/" target="_blank" rel="noopener noreferrer">MapLibre GL</a>';

  // wfLoadLeaflet pulls the bundled Leaflet in on demand: admin pages
  // that only show a map after an interaction never ship it up front.
  // The callback runs once, also when Leaflet was loaded already.
  var wfLeafletLoading = null;
  function wfLoadLeaflet(cb) {
    if (window.L) { cb(); return; }
    var done = function () { cb(); };
    if (wfLeafletLoading) {
      wfLeafletLoading.push(done);
      return;
    }
    wfLeafletLoading = [done];
    var flush = function () {
      var cbs = wfLeafletLoading || [];
      wfLeafletLoading = null;
      cbs.forEach(function (fn) { fn(); });
    };
    if (!document.querySelector("link[href^='/static/leaflet/leaflet.css']")) {
      var css = document.createElement("link");
      css.rel = "stylesheet";
      css.href = "/static/leaflet/leaflet.css";
      document.head.appendChild(css);
    }
    var js = document.createElement("script");
    js.src = "/static/leaflet/leaflet.js";
    js.onload = flush;
    js.onerror = flush; // the callers degrade gracefully without a map
    document.body.appendChild(js);
  }

  // Client-side UI strings, keyed like internal/i18n. The server stamps
  // <html lang> on every page, so table = I18N[lang] works everywhere.
  var I18N = {
    en: {
      "map.layer.hazards": "Messages",
      "map.layer.areas": "Warning areas",
      "map.area.warnings": "Warnings in this area:",
      "sev.minor": "Minor",
      "sev.moderate": "Moderate",
      "sev.severe": "Severe",
      "sev.extreme": "Extreme",
      "sev.unknown": "Unknown",
      "map.layer.stations": "Stations",
      "map.layer.meshtastic": "Meshtastic",
      "map.layer.weather": "Weather",
      "map.layer.radar": "Radar",
      "map.layer.airquality": "Air quality",
      "map.layer.aircraft": "Aircraft",
      "map.aircraft": "Aircraft",
      "map.aircraft.tip": "Aircraft: %s",
      "map.airquality": "Air quality",
      "map.airquality.tip": "Air quality: %s",
      "map.alt": "Alt",
      "map.speed": "Speed",
      "map.climb": "Climb",
      "map.category": "Category",
      "map.seen": "Seen",
      "map.sent": "Sent",
      "map.heard": "Heard",
      "map.hops": "hops",
      "map.no_position": "No position — this report has no pin on the map",
      "map.hum": "hum",
      "map.wind": "wind",
      "map.gusts": "gusts",
      "map.pressure": "hPa",
      "map.tel.battery": "battery",
      "map.tel.voltage": "voltage",
      "map.tel.channel_util": "channel util",
      "map.tel.air_util_tx": "air util tx",
      "map.tel.uptime": "uptime",
      "map.tel.temperature": "temp",
      "map.tel.humidity": "humidity",
      "map.tel.pressure": "pressure",
      "map.tel.gas": "gas resistance",
      "map.tel.env_voltage": "sensor voltage",
      "map.tel.env_current": "sensor current",
      "map.tel.iaq": "IAQ",
      "map.tel.lux": "light",
      "map.tel.wind_dir": "wind dir",
      "map.tel.wind_speed": "wind",
      "map.tel.wind_gust": "gusts",
      "map.tel.wind_lull": "min wind",
      "map.tel.weight": "weight",
      "map.tel.radiation": "radiation",
      "map.tel.rain_1h": "rain 1h",
      "map.tel.rain_24h": "rain 24h",
      "map.tel.soil_moist": "soil moisture",
      "map.tel.soil_temp": "soil temp",
      "map.tel.co2": "CO₂",
      "map.tel.white_lux": "white lux",
      "map.tel.ir_lux": "IR lux",
      "map.tel.uv_lux": "UV lux",
      "map.tel.co2_temp": "CO₂ temp",
      "map.tel.co2_hum": "CO₂ hum",
      "map.tel.formaldehyde": "formaldehyde",
      "map.tel.form_temp": "form temp",
      "map.tel.form_hum": "form hum",
      "map.tel.pm_temp": "PM temp",
      "map.tel.pm_hum": "PM hum",
      "map.tel.voc_index": "VOC index",
      "map.tel.nox_index": "NOx index",
      "map.tel.particles_tps": "particles TPS",
      "map.tel.pm25": "PM2.5",
      "map.tel.pm10": "PM10",
      "map.tel.pm100": "PM100",
      "map.tel.pm40": "PM4.0",
      "map.tel.pm25_env": "PM2.5 env",
      "map.tel.pm10_env": "PM10 env",
      "map.tel.pm100_env": "PM100 env",
      "map.tel.particles_03": "particles 0.3µm",
      "map.tel.particles_05": "particles 0.5µm",
      "map.tel.particles_10": "particles 1µm",
      "map.tel.particles_25": "particles 2.5µm",
      "map.tel.particles_40": "particles 4µm",
      "map.tel.particles_50": "particles 5µm",
      "map.tel.particles_100": "particles 10µm",
      "map.updated": "updated",
      "home.weather.none": "No weather reports yet — APRS weather stations and forecast providers publish them over MQTT.",
      "home.weather.forecast": "Forecast — next days",
      "home.stations.none": "No stations heard yet — ham stations beacon through APRS.",
      "home.meshtastic.none": "No Meshtastic nodes heard yet.",
      "home.meshtastic.noloc": "Heard without position",
      "map.mesh.telemetry": "Telemetry",
      "map.mesh.position": "Position",
      "map.mesh.text": "Messages",
      "meshtastic.type.node": "Node",
      "home.aircraft.none": "No aircraft in range right now.",
      "map.km": "km",
      "map.center": "Center the view",
      "map.pins_hidden": "More layers at this spot:",
      "map.our_station": "Our station",
      "map.you_are_here": "You are here",
      "map.show_location": "Show my location",
      "map.center_location": "Center on my location",
      "map.show_on_map": "Show %s on the map",
      "map.toggle_layer": "Toggle %s layer",
      "map.from": "From:",
      "map.to": "To:",
      "map.via.radio": "Via: radio (APRS)",
      "map.via.internet": "Via: internet (APRS-IS)",
      "map.via.both": "Via: APRS-IS + radio",
      "map.moving": "moving",
      "warnings.source": "Source:",
      "popup.event": "Event:",
      "popup.message_id": "Message ID:",
      "popup.status": "Status:",
      "popup.urgency": "Urgency:",
      "popup.certainty": "Certainty:",
      "popup.areas": "Areas:",
      "popup.description": "Description",
      "popup.instruction": "Instruction",
      "popup.updated": "Updated:",
      "popup.valid_until": "Valid until:",
      "popup.location": "Location:",
      "popup.map": "Location on the map",
      "popup.loading": "Loading details…",
      "popup.show_map": "Show on map",
      "popup.not_found": "The message is not active anymore.",
      "popup.expired_note": "This alert has expired.",
      "popup.cancelled_note": "This alert has been cancelled.",
      "notif.empty": "No notifications processed yet",
      "notif.details": "Details",
      "notif.action": "Action",
      "notif.status": "Status",
      "notif.attempts": "attempts",
      "notif.to": "Recipients",
      "notif.at": "at",
      "notif.no_deliveries": "No delivery attempts recorded.",
      "notif.status.saved": "queued",
      "notif.status.running": "in progress",
      "notif.status.failed": "failed",
      "notif.status.succeeded": "delivered",
      "notif.status.accepted": "accepted",
      "notif.status.confirmed": "confirmed",
      "notif.status.expired": "expired",
      "traffic.subscribing": "Subscribing to %s… (%s s)",
      "traffic.browse_failed": "Browse failed.",
      "traffic.browse_empty": "Browse failed (empty response).",
      "traffic.browse_error": "Error: %s",
      "traffic.messages_count": "%d message(s)",
      "common.yes": "yes",
      "common.no": "no",
      "home.archive.loading": "Loading archive…",
      "home.archive.failed": "Archive failed to load.",
      "map.load_failed": "Map library failed to load (offline?).",
      "map.loc_unavailable": "Location unavailable (permission denied or no signal)",
      "users.edit_title": "Edit user",
      "users.add_title": "Add user"
    },
    pl: {
      "map.layer.hazards": "Komunikaty",
      "map.layer.areas": "Obszary ostrzeżeń",
      "map.area.warnings": "Ostrzeżenia na tym obszarze:",
      "sev.minor": "Drobne",
      "sev.moderate": "Umiarkowane",
      "sev.severe": "Poważne",
      "sev.extreme": "Ekstremalne",
      "sev.unknown": "Nieznane",
      "map.layer.stations": "Stacje",
      "map.layer.meshtastic": "Meshtastic",
      "map.layer.weather": "Pogoda",
      "map.layer.radar": "Radar",
      "map.layer.airquality": "Jakość powietrza",
      "map.layer.aircraft": "Samoloty",
      "map.aircraft": "Samolot",
      "map.aircraft.tip": "Samolot: %s",
      "map.airquality": "Jakość powietrza",
      "map.airquality.tip": "Jakość powietrza: %s",
      "map.alt": "Wys.",
      "map.speed": "Prędkość",
      "map.climb": "Wznoszenie",
      "map.category": "Kategoria",
      "map.seen": "Widziany",
      "map.sent": "Wysłano",
      "map.heard": "Słyszano",
      "map.hops": "przeskoków",
      "map.no_position": "Brak pozycji — ten raport nie ma pinu na mapie",
      "map.hum": "wilg.",
      "map.wind": "wiatr",
      "map.gusts": "porywy",
      "map.pressure": "hPa",
      "map.tel.battery": "bateria",
      "map.tel.voltage": "napięcie",
      "map.tel.channel_util": "wykorzystanie kanału",
      "map.tel.air_util_tx": "wykorzystanie eteru (tx)",
      "map.tel.uptime": "czas pracy",
      "map.tel.temperature": "temperatura",
      "map.tel.humidity": "wilgotność",
      "map.tel.pressure": "ciśnienie",
      "map.tel.gas": "rezystancja gazu",
      "map.tel.env_voltage": "napięcie czujnika",
      "map.tel.env_current": "prąd czujnika",
      "map.tel.iaq": "IAQ",
      "map.tel.lux": "natężenie światła",
      "map.tel.wind_dir": "kierunek wiatru",
      "map.tel.wind_speed": "wiatr",
      "map.tel.wind_gust": "porywy",
      "map.tel.wind_lull": "min. wiatr",
      "map.tel.weight": "waga",
      "map.tel.radiation": "promieniowanie",
      "map.tel.rain_1h": "deszcz 1h",
      "map.tel.rain_24h": "deszcz 24h",
      "map.tel.soil_moist": "wilgotność gleby",
      "map.tel.soil_temp": "temperatura gleby",
      "map.tel.co2": "CO₂",
      "map.tel.white_lux": "światło białe",
      "map.tel.ir_lux": "światło IR",
      "map.tel.uv_lux": "światło UV",
      "map.tel.co2_temp": "temperatura CO₂",
      "map.tel.co2_hum": "wilgotność CO₂",
      "map.tel.formaldehyde": "formaldehyd",
      "map.tel.form_temp": "temperatura formaldehydu",
      "map.tel.form_hum": "wilgotność formaldehydu",
      "map.tel.pm_temp": "temperatura czujnika PM",
      "map.tel.pm_hum": "wilgotność czujnika PM",
      "map.tel.voc_index": "indeks VOC",
      "map.tel.nox_index": "indeks NOx",
      "map.tel.particles_tps": "cząstki TPS",
      "map.tel.pm25": "PM2.5",
      "map.tel.pm10": "PM10",
      "map.tel.pm100": "PM100",
      "map.tel.pm40": "PM4.0",
      "map.tel.pm25_env": "PM2.5 (otoczenie)",
      "map.tel.pm10_env": "PM10 (otoczenie)",
      "map.tel.pm100_env": "PM100 (otoczenie)",
      "map.tel.particles_03": "cząstki 0,3 µm",
      "map.tel.particles_05": "cząstki 0,5 µm",
      "map.tel.particles_10": "cząstki 1 µm",
      "map.tel.particles_25": "cząstki 2,5 µm",
      "map.tel.particles_40": "cząstki 4 µm",
      "map.tel.particles_50": "cząstki 5 µm",
      "map.tel.particles_100": "cząstki 10 µm",
      "map.updated": "aktualizacja",
      "home.weather.none": "Brak jeszcze raportów pogodowych — publikują je stacje pogodowe APRS i dostawcy prognoz przez MQTT.",
      "home.weather.forecast": "Prognoza — kolejne dni",
      "home.stations.none": "Nie słychać jeszcze żadnych stacji — krótkofalowcy nadają przez APRS.",
      "home.meshtastic.none": "Nie słychać jeszcze żadnych węzłów Meshtastic.",
      "home.meshtastic.noloc": "Słyszane bez pozycji",
      "map.mesh.telemetry": "Telemetria",
      "map.mesh.position": "Pozycja",
      "map.mesh.text": "Wiadomości",
      "meshtastic.type.node": "Węzeł",
      "home.aircraft.none": "W tej chwili brak samolotów w zasięgu.",
      "map.km": "km",
      "map.center": "Wyśrodkuj widok",
      "map.pins_hidden": "Więcej warstw w tym punkcie:",
      "map.our_station": "Nasza stacja",
      "map.you_are_here": "Jesteś tutaj",
      "map.show_location": "Pokaż moją lokalizację",
      "map.center_location": "Wyśrodkuj na mojej lokalizacji",
      "map.show_on_map": "Pokaż %s na mapie",
      "map.toggle_layer": "Przełącz warstwę %s",
      "map.from": "Od:",
      "map.to": "Do:",
      "map.via.radio": "Przez: radio (APRS)",
      "map.via.internet": "Przez: internet (APRS-IS)",
      "map.via.both": "Przez: APRS-IS + radio",
      "map.moving": "w ruchu",
      "warnings.source": "Źródło:",
      "popup.event": "Zdarzenie:",
      "popup.message_id": "ID komunikatu:",
      "popup.status": "Status:",
      "popup.urgency": "Pilność:",
      "popup.certainty": "Pewność:",
      "popup.areas": "Obszary:",
      "popup.description": "Opis",
      "popup.instruction": "instrukcja",
      "popup.updated": "Zaktualizowano:",
      "popup.valid_until": "Ważne do:",
      "popup.location": "Położenie:",
      "popup.map": "Położenie na mapie",
      "popup.loading": "Wczytuję szczegóły…",
      "popup.show_map": "Pokaż na mapie",
      "popup.not_found": "Komunikat nie jest już aktywny.",
      "popup.expired_note": "Ten alert wygasł.",
      "popup.cancelled_note": "Ten alert został anulowany.",
      "notif.empty": "Nie przetworzono jeszcze powiadomień",
      "notif.details": "Szczegóły",
      "notif.action": "Akcja",
      "notif.status": "Status",
      "notif.attempts": "próby",
      "notif.to": "Odbiorcy",
      "notif.at": "o",
      "notif.no_deliveries": "Brak zarejestrowanych prób dostarczenia.",
      "notif.status.saved": "w kolejce",
      "notif.status.running": "w trakcie",
      "notif.status.failed": "niepowodzenie",
      "notif.status.succeeded": "dostarczono",
      "notif.status.accepted": "przyjęto",
      "notif.status.confirmed": "potwierdzono",
      "notif.status.expired": "wygasło",
      "traffic.subscribing": "Subskrybowanie %s… (%s s)",
      "traffic.browse_failed": "Przeglądanie nie powiodło się.",
      "traffic.browse_empty": "Przeglądanie nie powiodło się (pusta odpowiedź).",
      "traffic.browse_error": "Błąd: %s",
      "traffic.messages_count": "%d wiadomości",
      "common.yes": "tak",
      "common.no": "nie",
      "home.archive.loading": "Wczytywanie archiwum…",
      "home.archive.failed": "Nie udało się wczytać archiwum.",
      "map.load_failed": "Nie udało się wczytać biblioteki mapy (offline?).",
      "map.loc_unavailable": "Lokalizacja niedostępna (brak zgody lub sygnału)",
      "users.edit_title": "Edytuj użytkownika",
      "users.add_title": "Dodaj użytkownika"
    }
  };

  // tr resolves a client-side string in the page language; trf formats it.
  function tr(key) {
    var lang = document.documentElement.getAttribute("lang") || "en";
    var table = I18N[lang] || I18N.en;
    if (table[key] !== undefined) { return table[key]; }
    if (I18N.en[key] !== undefined) { return I18N.en[key]; }
    return key;
  }
  function trf(key) {
    var s = tr(key);
    for (var i = 1; i < arguments.length; i++) {
      s = s.replace(/%[sd]/, String(arguments[i] === undefined ? "" : arguments[i]));
    }
    return s;
  }

  // sevLabel renders a canonical severity in the page language;
  // anything off the canonical scale passes through untouched.
  var SEV_KEYS = { unknown: 1, minor: 1, moderate: 1, severe: 1, extreme: 1 };
  function sevLabel(sev) {
    var s = String(sev || "").toLowerCase();
    return SEV_KEYS[s] ? tr("sev." + s) : String(sev || "");
  }


(function () {
  "use strict";

  var SECTIONS = [
    { path: "/partials/status", id: "status-section" },
    { path: "/partials/mqtt", id: "mqtt-section" },
    { path: "/partials/plugins", id: "plugins-section" },
    { path: "/partials/actions", id: "actions-section" },
    { path: "/partials/health", id: "health-section" },
    // Public home page: the active-hazard list fragment.
    { path: "/partials/home", id: "home-alerts" }
  ];

  var POLL_MS = 5000;

  function refresh(section) {
    if (!document.getElementById(section.id)) {
      return; // section not on this page (e.g. /partials/home off-site)
    }
    fetch(section.path, {
      headers: { "Accept": "text/html" },
      credentials: "same-origin",
      cache: "no-store"
    })
      .then(function (res) {
        if (res.status === 401) {
          window.location.href = "/login";
          return null;
        }
        if (!res.ok) {
          return null;
        }
        return res.text();
      })
      .then(function (html) {
        if (html === null) {
          return;
        }
        var node = document.getElementById(section.id);
        if (node) {
          // Preserve open/closed state of <details> elements (the home
          // page's collapsed minor section) across the refresh.
          var openStates = [];
          node.querySelectorAll("details").forEach(function (d) {
            openStates.push(d.open);
          });
          node.outerHTML = html;
          var next = document.getElementById(section.id);
          if (next) {
            var details = next.querySelectorAll("details");
            details.forEach(function (d, i) {
              if (openStates[i]) { d.open = true; }
            });
          }
        }
      })
      .catch(function () {
        // Network hiccup: keep the last rendered content and try again.
      });
  }

  setInterval(function () {
    SECTIONS.forEach(refresh);
  }, POLL_MS);
})();

// Logs page: incremental tail with level coloring. Fetches only the lines
// after the last known cursor and auto-scrolls when the viewer is already
// at the bottom (so reading old lines is never interrupted).
(function () {
  "use strict";

  var LOGS_POLL_MS = 2000;
  var MAX_LOG_NODES = 1000;

  function initLogs() {
    var viewer = document.getElementById("log-viewer");
    if (!viewer) {
      return;
    }
    var after = parseInt(viewer.getAttribute("data-after"), 10) || 0;

    function atBottom() {
      return viewer.scrollHeight - viewer.scrollTop - viewer.clientHeight < 40;
    }

    function poll() {
      // The logs page hosts three tabs; only the visible panel polls.
      var panel = viewer.closest(".page-panel");
      if (panel && panel.hidden) {
        return;
      }
      fetch("/partials/logs?after=" + after, {
        headers: { "Accept": "application/json" },
        credentials: "same-origin",
        cache: "no-store"
      })
        .then(function (res) {
          if (res.status === 401) {
            window.location.href = "/login";
            return null;
          }
          if (!res.ok) {
            return null;
          }
          return res.json();
        })
        .then(function (data) {
          if (!data || !data.lines || data.lines.length === 0) {
            return;
          }
          var stick = atBottom();
          var frag = document.createDocumentFragment();
          data.lines.forEach(function (line) {
            var div = document.createElement("div");
            div.className = "log-line log-" + (line.level || "plain");
            div.textContent = line.text;
            frag.appendChild(div);
            after = line.seq;
          });
          viewer.appendChild(frag);
          viewer.setAttribute("data-after", after);
          while (viewer.children.length > MAX_LOG_NODES) {
            viewer.removeChild(viewer.firstChild);
          }
          if (stick) {
            viewer.scrollTop = viewer.scrollHeight;
          }
        })
        .catch(function () {
          // Network hiccup: keep the last rendered lines and try again.
        });
    }

    poll();
    setInterval(poll, LOGS_POLL_MS);
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", initLogs);
  } else {
    initLogs();
  }
})();

// MQTT traffic page: same incremental tail as the logs viewer, one row per
// inbound frame. Rows are colored by topic kind (events/active/info/status).
(function () {
  "use strict";

  var TRAFFIC_POLL_MS = 2000;
  var MAX_TRAFFIC_NODES = 200;

  function pad2(n) {
    return n < 10 ? "0" + n : "" + n;
  }

  function lineFor(entry) {
    var t = new Date(entry.at);
    var when = isNaN(t.getTime())
      ? entry.at
      : pad2(t.getHours()) + ":" + pad2(t.getMinutes()) + ":" + pad2(t.getSeconds());
    var cls = "tr-" + entry.kind;
    var text = when + "  [" + entry.kind + "] " + entry.receiver + "  " + entry.topic +
      "  qos=" + entry.qos + (entry.retained ? "  retained" : "") +
      "  " + entry.size + "B";
    return { cls: cls, text: text };
  }

  function initTraffic() {
    var viewer = document.getElementById("traffic-viewer");
    if (!viewer) {
      return;
    }
    var after = parseInt(viewer.getAttribute("data-after"), 10) || 0;

    function atBottom() {
      return viewer.scrollHeight - viewer.scrollTop - viewer.clientHeight < 40;
    }

    function poll() {
      // The logs page hosts four tabs; only the visible panel polls.
      var outer = viewer.closest("#panel-traffic");
      var inner = viewer.closest("#traffic-view");
      if ((outer && outer.hidden) || (inner && inner.hidden)) {
        return;
      }
      fetch("/partials/traffic?after=" + after, {
        headers: { "Accept": "application/json" },
        credentials: "same-origin",
        cache: "no-store"
      })
        .then(function (res) {
          if (res.status === 401) {
            window.location.href = "/login";
            return null;
          }
          if (!res.ok) {
            return null;
          }
          return res.json();
        })
        .then(function (data) {
          if (!data || !data.entries || data.entries.length === 0) {
            return;
          }
          var stick = atBottom();
          var frag = document.createDocumentFragment();
          data.entries.forEach(function (entry) {
            var line = lineFor(entry);
            var div = document.createElement("div");
            div.className = "log-line " + line.cls;
            div.textContent = line.text;
            frag.appendChild(div);
            after = entry.seq;
          });
          viewer.appendChild(frag);
          viewer.setAttribute("data-after", after);
          while (viewer.children.length > MAX_TRAFFIC_NODES) {
            viewer.removeChild(viewer.firstChild);
          }
          if (stick) {
            viewer.scrollTop = viewer.scrollHeight;
          }
        })
        .catch(function () {
          // Network hiccup: keep the last rendered rows and try again.
        });
    }

    poll();
    setInterval(poll, TRAFFIC_POLL_MS);
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", initTraffic);
  } else {
    initTraffic();
  }
})();

// Notifications page: full snapshot poll. The list is re-rendered only
// when the data changed, so scrolling and text selection survive polls.
(function () {
  "use strict";

  var NOTIF_POLL_MS = 2500;

  function stepLine(step) {
    var li = document.createElement("li");
    li.className = "nt-step nt-" + step.kind;
    var at = document.createElement("span");
    at.className = "nt-at";
    at.textContent = hhmmss(step.at);
    var tx = document.createElement("span");
    tx.className = "nt-text";
    tx.textContent = step.text;
    li.appendChild(at);
    li.appendChild(tx);
    return li;
  }

  function hhmmss(rfc3339) {
    var t = new Date(rfc3339);
    if (isNaN(t.getTime())) {
      return rfc3339;
    }
    function pad2(n) { return n < 10 ? "0" + n : "" + n; }
    return pad2(t.getHours()) + ":" + pad2(t.getMinutes()) + ":" + pad2(t.getSeconds());
  }

  function itemFor(trail, deliveries) {
    var art = document.createElement("article");
    art.className = "notif";
    art.id = "notif-" + trail.key;
    art.dataset.key = trail.key;

    var head = document.createElement("div");
    head.className = "notif-head";

    var sev = document.createElement("span");
    sev.className = "sev sev-" + (trail.severity || "unknown").toLowerCase();
    sev.textContent = sevLabel(trail.severity || "unknown");
    head.appendChild(sev);

    var src = document.createElement("strong");
    src.textContent = (trail.source || "?") + " alert";
    head.appendChild(src);

    if (trail.headline) {
      var title = document.createElement("span");
      title.className = "nt-title";
      title.textContent = trail.headline;
      head.appendChild(title);
    }

    var when = document.createElement("span");
    when.className = "muted nt-time";
    when.textContent = fullTime(trail.received_at);
    head.appendChild(when);

    var badge = document.createElement("span");
    badge.className = "badge nt-outcome nt-outcome-" + (trail.outcome || "skipped");
    badge.textContent = trail.outcome || "skipped";
    head.appendChild(badge);

    if (trail.outcome === "failed") {
      art.classList.add("notif-failed");
    }
    art.appendChild(head);

    // Details block mirroring the server template: the durable delivery
    // ledger rows (one per action path: smtp, discord, aprs, meshtastic,
    // webhook, …) above the audit steps. Rendering it client-side keeps
    // the table alive across polls instead of replacing the list with
    // head-only articles.
    var details = document.createElement("details");
    details.className = "nt-details";
    if (trail.key === focusKey()) {
      details.open = true;
    }
    var sum = document.createElement("summary");
    sum.textContent = tr("notif.details") +
      (deliveries && deliveries.length ? " (" + deliveries.length + ")" : "");
    details.appendChild(sum);

    if (deliveries && deliveries.length) {
      var table = document.createElement("table");
      table.className = "plugins nt-deliveries";
      var thead = document.createElement("thead");
      var hr = document.createElement("tr");
      [tr("notif.action"), tr("notif.status"), tr("notif.to"), tr("notif.attempts"), tr("notif.at")].forEach(function (h) {
        var th = document.createElement("th");
        th.textContent = h;
        hr.appendChild(th);
      });
      thead.appendChild(hr);
      table.appendChild(thead);
      var tbody = document.createElement("tbody");
      deliveries.forEach(function (d) {
        var row = document.createElement("tr");
        var c1 = document.createElement("td");
        c1.className = "mono";
        c1.textContent = d.action_id;
        row.appendChild(c1);
        var c2 = document.createElement("td");
        var badge = document.createElement("span");
        badge.className = "badge nt-status-" + d.status;
        var statusKey = "notif.status." + d.status;
        var statusText = tr(statusKey);
        if (statusText === statusKey) { statusText = d.status; }
        badge.textContent = statusText;
        c2.appendChild(badge);
        row.appendChild(c2);
        var c3 = document.createElement("td");
        c3.className = "muted nt-to";
        c3.textContent = d.recipients || "—";
        row.appendChild(c3);
        var c4 = document.createElement("td");
        c4.textContent = String(d.attempts);
        row.appendChild(c4);
        var c5 = document.createElement("td");
        c5.className = "muted";
        c5.textContent = hhmmss(d.fired_at);
        row.appendChild(c5);
        tbody.appendChild(row);
      });
      table.appendChild(tbody);
      details.appendChild(table);
    } else {
      var noDel = document.createElement("p");
      noDel.className = "muted";
      noDel.textContent = tr("notif.no_deliveries");
      details.appendChild(noDel);
    }

    var steps = document.createElement("ol");
    steps.className = "nt-steps";
    (trail.steps || []).forEach(function (s) {
      steps.appendChild(stepLine(s));
    });
    details.appendChild(steps);
    art.appendChild(details);
    return art;
  }

  function fullTime(rfc3339) {
    var t = new Date(rfc3339);
    if (isNaN(t.getTime())) {
      return rfc3339;
    }
    function pad2(n) { return n < 10 ? "0" + n : "" + n; }
    return t.getFullYear() + "-" + pad2(t.getMonth() + 1) + "-" + pad2(t.getDate()) +
      " " + pad2(t.getHours()) + ":" + pad2(t.getMinutes()) + ":" + pad2(t.getSeconds());
  }

  function focusKey() {
    var m = /[?&]key=([^&]+)/.exec(window.location.search);
    return m ? decodeURIComponent(m[1]) : "";
  }

  function initNotifications() {
    var list = document.getElementById("notif-list");
    if (!list) {
      return;
    }
    var lastJSON = "";

    function render(trails, deliveries) {
      var frag = document.createDocumentFragment();
      var fk = focusKey();
      (trails || []).forEach(function (t) {
        var item = itemFor(t, (deliveries || {})[t.key]);
        if (fk && t.key === fk) {
          item.classList.add("notif-focus");
        }
        frag.appendChild(item);
      });
      list.replaceChildren(frag);
      if (!trails || trails.length === 0) {
        var p = document.createElement("p");
        p.className = "empty";
        p.textContent = tr("notif.empty");
        list.appendChild(p);
      }
    }

    function poll() {
      // The logs page hosts three tabs; only the visible panel polls.
      var panel = list.closest(".page-panel");
      if (panel && panel.hidden) {
        return;
      }
      fetch("/partials/notifications", {
        headers: { "Accept": "application/json" },
        credentials: "same-origin",
        cache: "no-store"
      })
        .then(function (res) {
          if (res.status === 401) {
            window.location.href = "/login";
            return null;
          }
          if (!res.ok) {
            return null;
          }
          return res.json();
        })
        .then(function (data) {
          if (!data || !data.trails) {
            return;
          }
          // Delivery rows are part of the identity: attempt progress and
          // new paths must trigger a re-render too.
          var cur = JSON.stringify({ t: data.trails, d: data.deliveries });
          if (cur === lastJSON) {
            return;
          }
          lastJSON = cur;
          render(data.trails, data.deliveries);
        })
        .catch(function () {
          // Network hiccup: keep the last rendered list and try again.
        });
    }

    poll();
    setInterval(poll, NOTIF_POLL_MS);
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", initNotifications);
  } else {
    initNotifications();
  }
})();

// Public home page: tab switching between the alert list and the
// situation map. The alert fragment itself is polled above.
(function () {
  "use strict";

  function initHomeTabs() {
    var tabs = document.querySelectorAll(".home-tab");
    if (tabs.length === 0) {
      return;
    }

    tabs.forEach(function (tab) {
      tab.addEventListener("click", function () {
        tabs.forEach(function (t) {
          var active = t === tab;
          t.classList.toggle("active", active);
          t.setAttribute("aria-selected", active ? "true" : "false");
          var panel = document.getElementById("panel-" + t.dataset.tab);
          if (panel) {
            panel.hidden = !active;
          }
        });
      });
    });
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", initHomeTabs);
  } else {
    initHomeTabs();
  }
})();

// Public home page: the combined neighbourhood map (Map tab) — Leaflet
// centered on the operational-area center with the collection-radius circle
// around that center, a RainViewer
// radar overlay, APRS stations held in the retained MQTT state (polled
// every 30 seconds) and the weather layer from /api/weather (polled every
// 5 minutes). Stations, weather, hazards and radar are separate layers
// with independent toggles; every marker carries its detail popup.
// Leaflet and the radar tiles load from CDNs only when the APRS hub is
// enabled (the map element only exists then).
(function () {
  "use strict";

  var el = document.getElementById("aprs-map");
  if (!el) {
    return;
  }

  // Offline mode (server-side switch, body data-offline=1): the map uses
  // the station's own Leaflet copy and the local tile tree — nothing is
  // ever requested from a CDN or a tile provider.
  var OFFLINE = wfOffline();

  var STATION_POLL_MS = 30 * 1000;
  var RADAR_REFRESH_MS = 10 * 60 * 1000;

  // ---- marker staleness ------------------------------------------------
  // Overlays without an authoritative expiry (weather, air quality,
  // aircraft, radio stations, mesh nodes) hide their markers once no
  // update arrived for a while: the map must never show stale data.
  var MAX_AGE_WEATHER_MS = 60 * 60 * 1000;      // weather reports + air quality
  var MAX_AGE_AIRCRAFT_MS = 15 * 60 * 1000;     // ADS-B: airborne positions age fast
  var MAX_AGE_RADIO_MS = 60 * 60 * 1000;        // APRS stations + Meshtastic nodes
  var MAX_AGE_FORECAST_MS = 48 * 60 * 60 * 1000; // multi-day forecasts age slowly

  // parseISO returns the epoch ms of an RFC 3339 timestamp; NaN when
  // the value is missing or unparseable.
  function parseISO(v) {
    if (!v) { return NaN; }
    var t = Date.parse(v);
    return isNaN(t) ? NaN : t;
  }

  // isFresh reports whether a timestamp is missing/unparseable (kept —
  // fail-open: without a timestamp there is nothing to judge) or younger
  // than maxAgeMs.
  function isFresh(v, maxAgeMs) {
    var t = parseISO(v);
    if (isNaN(t)) { return true; }
    return Date.now() - t <= maxAgeMs;
  }

  // isFreshUnix is isFresh for unix-seconds timestamps (aircraft seen_at).
  function isFreshUnix(v, maxAgeMs) {
    if (!v) { return true; }
    return Date.now() - v * 1000 <= maxAgeMs;
  }

  var lat = parseFloat(el.getAttribute("data-lat"));
  var lon = parseFloat(el.getAttribute("data-lon"));
  var ownLatAttr = el.getAttribute("data-own-lat");
  var ownLonAttr = el.getAttribute("data-own-lon");
  // Where OUR station actually sits (learned from our own position
  // beacon, e.g. the Direwolf PBEACON); falls back to the hub center.
  var ownLat = ownLatAttr ? parseFloat(ownLatAttr) : lat;
  var ownLon = ownLonAttr ? parseFloat(ownLonAttr) : lon;
  var radiusKm = parseFloat(el.getAttribute("data-radius") || "0");
  var ownCall = el.getAttribute("data-callsign") || "";
  // Radio subsystems the page actually has: a station with APRS (or
  // Meshtastic) switched off renders no station card and no toggle, so the
  // map must not poll the API or draw a layer for it either.
  var aprsStationsOn = el.getAttribute("data-aprs-stations") === "1";
  var meshOn = el.getAttribute("data-mesh") === "1";

  var map = null;
  var stationLayer = null;
  var meshLayer = null;
  var hazardLayer = null;
  var areaLayer = null;
  var weatherLayer = null;
  var aircraftLayer = null;
  var aqLayer = null;
  var rangeCircle = null;
  var radarLayer = null;
  var baseLayer = null;
  var stationBounds = null;
  var fittedOnce = false;
  // Latest fetches kept for the combined view fit.
  var lastStations = [];
  var lastHazards = [];
  var lastMeshNodes = [];
  var lastMeshNoPos = [];
  // TERYT warning-area outlines fetched on demand from /api/geo/teryt:
  // code -> unit ({name, level, center, area, polygons}) or null when the
  // station has no outline for that code (cached so it is not asked again).
  var terytUnits = {};
  var terytPending = {};
  // Signature of the hazard set the area layer currently shows.
  var areaSig = null;
  // Markers indexed by callsign (uppercased), so the report cards can
  // focus the map on a station and open its popup.
  var stationMarkers = {};
  var meshMarkers = {};
  var weatherMarkers = {};

  // Theme-aware base map, the same free provider the CQOps dashboard
  // uses: OpenFreeMap vector styles via MapLibre GL — no API keys, no
  // usage limits. Fiord for the dark theme, bright for the light one.
  // When WebGL or the GL glue is unavailable (headless browsers, offline
  // fallback), keyless RASTER tiles take over: Esri for both themes
  // (OpenStreetMap tiles IP-block by usage policy, Esri does not).
  // CARTO basemaps were dropped: they now serve "API KEY REQUIRED".
  function tilesForTheme() {
    var theme = document.documentElement.getAttribute("data-theme");
    // Offline mode: the operator-provided tile tree served by the
    // station itself (web.tiles_dir). No internet provider is ever
    // contacted.
    if (OFFLINE) {
      var localLabel = "WarnFlux (local tiles)";
      return {
        style: null,
        raster: "/tiles/{z}/{x}/{y}.jpg",
        glLabel: localLabel,
        rasterLabel: localLabel,
        marker: { color: "#1565c0", fillColor: "#64b5f6" }
      };
    }
    // Operator-configured basemap (web.tiles_url): ONE raster tile set
    // for BOTH themes — no vector styles, no internet provider. The
    // theme still picks the marker colours.
    if (wfCustomTiles()) {
      return {
        style: null,
        raster: wfTileCfg.url,
        glLabel: wfTileCfg.attrib,
        rasterLabel: wfTileCfg.attrib,
        marker: theme === "light"
          ? { color: "#0d47a1", fillColor: "#1976d2" }
          : { color: "#1565c0", fillColor: "#64b5f6" }
      };
    }
    // One tile server (OpenFreeMap); OpenMapTiles/OpenStreetMap are data
    // attributions, not additional tile sources.
    var glLabel = '<a href="https://openfreemap.org" target="_blank" rel="noopener noreferrer">OpenFreeMap</a> (data: <a href="https://www.openmaptiles.org/" target="_blank" rel="noopener noreferrer">OpenMapTiles</a> · <a href="https://www.openstreetmap.org/copyright" target="_blank" rel="noopener noreferrer">OpenStreetMap</a>)';
    if (theme === "light") {
      return {
        style: "https://tiles.openfreemap.org/styles/bright",
        raster: "https://server.arcgisonline.com/ArcGIS/rest/services/World_Street_Map/MapServer/tile/{z}/{y}/{x}",
        glLabel: glLabel,
        rasterLabel: '<a href="https://www.openstreetmap.org/copyright" target="_blank" rel="noopener noreferrer">OpenStreetMap</a> © <a href="https://www.esri.com/en-us/legal/terms/data-attributions" target="_blank" rel="noopener noreferrer">Esri</a>',
        marker: { color: "#0d47a1", fillColor: "#1976d2" }
      };
    }
    return {
      style: "https://tiles.openfreemap.org/styles/fiord",
      raster: "https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Dark_Gray_Base/MapServer/tile/{z}/{y}/{x}",
      glLabel: glLabel,
      rasterLabel: '<a href="https://www.openstreetmap.org/copyright" target="_blank" rel="noopener noreferrer">OpenStreetMap</a> © <a href="https://www.esri.com/en-us/legal/terms/data-attributions" target="_blank" rel="noopener noreferrer">Esri</a>',
      marker: { color: "#1565c0", fillColor: "#64b5f6" }
    };
  }

  // webglAvailable probes WebGL synchronously: MapLibre GL throws
  // asynchronously when the context cannot be created, so the availability
  // check must happen BEFORE the layer is constructed.
  function webglAvailable() {
    try {
      var c = document.createElement("canvas");
      return !!(window.WebGLRenderingContext && (c.getContext("webgl2") || c.getContext("webgl")));
    } catch (e) {
      return false;
    }
  }

  // buildBaseLayer renders the base map on its own pane (below radar and
  // markers). It returns the layer plus the attribution mode that was
  // actually used: "gl" (OpenFreeMap vectors) or "raster".
  function buildBaseLayer() {
    var t = tilesForTheme();
    var mode = "raster";
    var layer = null;
    if (t.style && typeof L.maplibreGL === "function" && webglAvailable()) {
      try {
        var gl = L.maplibreGL({ style: t.style, attributionControl: false, pane: "aprsBase" });
        var m = gl.getMaplibreMap && gl.getMaplibreMap();
        if (m && m.on) {
          m.on("styleimagemissing", function (e) {
            m.addImage(e.id, { width: 1, height: 1, data: new Uint8ClampedArray([0, 0, 0, 0]) });
          });
        }
        gl.addTo(map);
        layer = gl;
        mode = "gl";
      } catch (e) {
        layer = null; // use the raster fallback below
        if (el) {
          el.querySelectorAll("canvas").forEach(function (c) { c.remove(); });
        }
      }
    }
    if (!layer) {
      var opts = wfTileLayerOpts();
      opts.pane = "aprsBase";
      layer = L.tileLayer(t.raster, opts).addTo(map);
      mode = "raster";
      // Offline raster: stretch the deepest local tiles past the tree's
      // limit so zooming never shows empty squares.
      clampNativeZoom(layer);
    }
    return { layer: layer, mode: mode };
  }

  // syncBaseLayer swaps the base map and the attribution line to match
  // the current theme.
  function syncBaseLayer() {
    if (!map) {
      return;
    }
    var t = tilesForTheme();
    if (baseLayer) {
      map.removeLayer(baseLayer);
    }
    var built = buildBaseLayer();
    baseLayer = built.layer;
    var attrib = document.getElementById("aprs-tiles-attrib");
    if (attrib) {
      attrib.innerHTML = built.mode === "gl" ? t.glLabel : t.rasterLabel;
    }
    var engine = document.getElementById("aprs-engine-attrib");
    if (engine) {
      engine.innerHTML = built.mode === "gl" ? ENGINE_MAPLIBRE : ENGINE_LEAFLET;
    }
    if (stationLayer) {
      stationLayer.eachLayer(function (m) {
        if (m._aprsMarker && m.setStyle) {
          m.setStyle({ color: t.marker.color, fillColor: t.marker.fillColor });
        }
      });
    }
    if (rangeCircle) {
      rangeCircle.setStyle({ color: aprsOverlayColors().range });
    }
    // Track and vector colors are read at render time; a refresh picks
    // up the new theme immediately.
    refreshStations();
  }

  function esc(s) {
    var d = document.createElement("div");
    d.textContent = s == null ? "" : String(s);
    return d.innerHTML;
  }

  // Re-center control is part of the unified control stack built by
  // addMapControls (top-right); see below.

  // fmtTime renders an RFC 3339 timestamp in local browser time
  // (minutes). Unparseable values fall back to the raw text.
  function fmtTime(v) {
    if (!v) {
      return "";
    }
    var t = new Date(v);
    if (isNaN(t.getTime())) {
      var raw = String(v).replace("T", " ");
      return raw.length > 16 ? raw.slice(0, 16) : raw;
    }
    function pad2(n) { return n < 10 ? "0" + n : "" + n; }
    return t.getFullYear() + "-" + pad2(t.getMonth() + 1) + "-" + pad2(t.getDate()) +
      " " + pad2(t.getHours()) + ":" + pad2(t.getMinutes());
  }

  // fmtClock renders an RFC 3339 timestamp compactly in local browser
  // time: HH:MM today, "MM-DD HH:MM" earlier this year, the full date
  // otherwise.
  function fmtClock(v) {
    if (!v) {
      return "";
    }
    var t = new Date(v);
    if (isNaN(t.getTime())) {
      return fmtTime(v);
    }
    function pad2(n) { return n < 10 ? "0" + n : "" + n; }
    var now = new Date();
    var hm = pad2(t.getHours()) + ":" + pad2(t.getMinutes());
    if (t.getFullYear() === now.getFullYear() && t.getMonth() === now.getMonth() && t.getDate() === now.getDate()) {
      return hm;
    }
    if (t.getFullYear() === now.getFullYear()) {
      return pad2(t.getMonth() + 1) + "-" + pad2(t.getDate()) + " " + hm;
    }
    return fmtTime(v);
  }

  // Meshtastic node-type glyphs for the no-position badge pills.

  function loadScript(src, ok, fail) {
    var s = document.createElement("script");
    s.src = src;
    s.onload = ok;
    s.onerror = fail;
    document.body.appendChild(s);
  }

  function mapLoadError() {
    el.innerHTML = "<p class=\"muted\">" + esc(tr("map.load_failed")) + "</p>";
  }

  // Leaflet → MapLibre GL → the MapLibre Leaflet glue. Each step falls
  // back gracefully: without the glue the raster OpenStreetMap layer is
  // used instead.
  function loadLibraries(cb) {
    if (window.L) {
      cb();
      return;
    }
    var css = document.createElement("link");
    css.rel = "stylesheet";
    css.href = "/static/leaflet/leaflet.css";
    document.head.appendChild(css);
    loadScript("/static/leaflet/leaflet.js", cb, mapLoadError);
  }

  function loadMapLibre(cb) {
    if (OFFLINE) {
      // Offline mode: MapLibre (vector styles) is an internet feature.
      cb();
      return;
    }
    var css = document.createElement("link");
    css.rel = "stylesheet";
    css.href = "https://cdn.jsdelivr.net/npm/maplibre-gl@4.7.1/dist/maplibre-gl.css";
    document.head.appendChild(css);
    if (window.maplibregl) {
      cb();
      return;
    }
    loadScript("https://cdn.jsdelivr.net/npm/maplibre-gl@4.7.1/dist/maplibre-gl.js", cb, function () { cb(); });
  }

  function loadMapLibreGlue(cb) {
    if (OFFLINE || (window.L && typeof L.maplibreGL === "function")) {
      cb();
      return;
    }
    loadScript("https://cdn.jsdelivr.net/npm/@maplibre/maplibre-gl-leaflet@0.0.22/leaflet-maplibre-gl.js", cb, function () { cb(); });
  }

  // Fit the view so everything displayed on the map is visible: our
  // locator plus every station. With no station data yet the view falls
  // back to the locator at the original zoom.
  function fitToStations() {
    if (!map) {
      return;
    }
    if (stationBounds && stationBounds.isValid()) {
      map.fitBounds(stationBounds, { padding: [30, 30], maxZoom: 13 });
    } else {
      map.setView([lat, lon], 11);
    }
    fittedOnce = true;
  }

  function initMap() {
    if (map || !window.L) {
      return;
    }
    map = L.map(el, { attributionControl: false }).setView([lat, lon], Math.max(11, wfMapMinZoom()));
    wfApplyMapLimits(map);
    map.createPane("aprsBase");
    map.getPane("aprsBase").style.zIndex = 200;
    map.createPane("aprsRadar");
    map.getPane("aprsRadar").style.zIndex = 350;
    map.getPane("aprsRadar").style.pointerEvents = "none";
    baseLayer = null;
    syncBaseLayer();
    stationLayer = L.layerGroup().addTo(map);
    meshLayer = L.layerGroup().addTo(map);
    // Warning areas first so the hazard pins and lines stay on top.
    areaLayer = L.layerGroup().addTo(map);
    hazardLayer = L.layerGroup().addTo(map);
    weatherLayer = L.layerGroup().addTo(map);
    // Aircraft start hidden: the layer exists and refreshes, but the
    // user turns it on with the layer toggle.
    aircraftLayer = L.layerGroup();
    aqLayer = L.layerGroup().addTo(map);
    pinChipLayer = L.layerGroup().addTo(map);

    // Our station marker at the position learned from our own beacon
    // (data-own-lat/lon), in the same badge style as the other pins. The
    // collection-radius circle is drawn around the operational-area
    // center (data-lat/lon), not around the station: the area center is
    // the virtual middle of the towns we serve. The pin itself is an APRS
    // station — without an APRS backend there is nothing behind it.
    if (aprsStationsOn) {
      var ownMarker = L.marker([ownLat, ownLon], {
        icon: wfBadge({
          color: "#007a3d",
          glyph: ADMIN_ICONS.aprs,
          label: ownCall || tr("map.our_station")
        }),
        riseOnHover: true
      }).addTo(map);
      ownMarker.bindTooltip(ownCall || tr("map.our_station"), { direction: "top" });
    }
    if (radiusKm > 0) {
      rangeCircle = L.circle([lat, lon], {
        radius: radiusKm * 1000,
        color: aprsOverlayColors().range, weight: 1.5, opacity: 0.55, dashArray: "8 6",
        fill: false, interactive: false
      }).addTo(map);
    }

    // Unified controls (layers, fit view, my location) at the top-right.
    enableRadar();
    addMapControls(map);
    if (aprsStationsOn) {
      refreshStations();
      window.setInterval(refreshStations, STATION_POLL_MS);
    }
    if (meshOn) {
      refreshMeshNodes();
      window.setInterval(refreshMeshNodes, STATION_POLL_MS);
    }
    refreshHazards();
    refreshWeather();
    refreshAircraft();
    refreshAirQuality();
    window.setInterval(refreshWeather, WEATHER_POLL_MS);
    window.setInterval(refreshAircraft, AIRCRAFT_POLL_MS);
    window.setInterval(refreshAirQuality, AQ_POLL_MS);
    window.setInterval(refreshHazards, STATION_POLL_MS);
    window.setInterval(refreshRadar, RADAR_REFRESH_MS);

    // Deep links from email/Discord (/message/<key>): switch to the map
    // tab, center on the hazard marker and open its popup.
    window.__wfShowHazard = function (eventKey) {
      if (!map) { return false; }
      var marker = null;
      [hazardLayer, areaLayer].forEach(function (layer) {
        if (!layer) { return; }
        layer.eachLayer(function (m) {
          if (m._hzEventKey === eventKey && typeof m.getLatLng === "function") { marker = m; }
        });
      });
      if (!marker) { return false; }
      // A label on a toggled-off areas layer must bring its layer back,
      // the same way focusMarker does for a stashed pin.
      if (marker._wfGroup && !map.hasLayer(marker._wfGroup) && layerToBtn[marker._wfGroup]) {
        map.addLayer(marker._wfGroup);
        layerToBtn[marker._wfGroup].classList.add("active");
        layerToBtn[marker._wfGroup].setAttribute("aria-pressed", "true");
      }
      if (!marker._map && marker._wfGroup) { marker.addTo(marker._wfGroup); }
      var tab = document.querySelector('.home-tab[data-tab="tab-radio"]');
      if (tab) { tab.click(); }
      window.setTimeout(function () {
        if (!map) { return; }
        map.invalidateSize();
        map.setView(marker.getLatLng(), Math.max(map.getZoom(), 12));
        marker.openPopup();
      }, 120);
      return true;
    };

    // Follow theme switches (the theme toggle rewrites data-theme on
    // <html>): swap tiles + attribution + marker colors in place.
    if (window.MutationObserver) {
      new MutationObserver(syncBaseLayer).observe(document.documentElement, {
        attributes: true, attributeFilter: ["data-theme"]
      });
    }

    // The tab is hidden until activated: fix the size once visible.
    var tab = document.querySelector('.home-tab[data-tab="tab-radio"]');
    if (tab) {
      tab.addEventListener("click", function () {
        window.setTimeout(function () {
          if (!map) {
            return;
          }
          map.invalidateSize();
          // The map is built while its tab is still hidden (size 0), so the
          // vector renderer starts with an empty clip box and every polyline
          // (hazard stretches, station trails) is clipped away. A viewreset
          // makes the renderer recompute that box now that it has a size.
          map.fire("viewreset");
          if (!fittedOnce) {
            fitToStations();
          }
        }, 60);
      });
    }
    window.addEventListener("resize", function () {
      if (map) {
        map.invalidateSize();
      }
    });
  }

  function enableRadar() {
    if (OFFLINE) {
      return; // radar frames come from RainViewer — an internet feature
    }
    try {
      fetch("https://api.rainviewer.com/public/weather-maps.json")
        .then(function (r) { return r.ok ? r.json() : null; })
        .then(function (meta) {
          if (!map || !meta || !meta.radar || !meta.radar.past || !meta.radar.past.length) {
            return;
          }
          var frame = meta.radar.past[meta.radar.past.length - 1];
          if (!frame || !frame.path) {
            return;
          }
          setRadarUrl("https://tilecache.rainviewer.com" + frame.path + "/256/{z}/{x}/{y}/2/1_1.png");
        })
        .catch(function () { /* radar unavailable — map still works */ });
    } catch (e) { /* ignore */ }
  }

  function setRadarUrl(url) {
    if (!map) {
      return;
    }
    var layer = L.tileLayer(url, {
      // maxNativeZoom keeps tile requests cheap; maxZoom matches the
      // base layer so the overlay never caps the WHOLE map (Leaflet
      // clamps every layer to the lowest maxZoom — the old value of 12
      // blocked banner focus zooms and manual zoom-in past 12).
      pane: "aprsRadar", opacity: 0.55, maxNativeZoom: 7, maxZoom: 19
    });
    if (radarLayer) {
      map.removeLayer(radarLayer);
    }
    radarLayer = layer;
    if (radarOn) {
      radarLayer.addTo(map);
    }
  }

  function refreshRadar() {
    // Re-fetch the frame index; a newer frame swaps the tile URL in place.
    enableRadar();
  }

  // Unified map badge: one shared pin style for every category — a flat
  // colored circle with a white ring, a drop shadow and a pointer tail,
  // with a white glyph inside (SVG stroke icons in one style; weather
  // conditions reuse the Weather Icons font). Stations carry a halo
  // callsign label under the badge, like every labeled pin.
  var BADGE_GLYPHS = {
    chat: '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M21 11.5a8.38 8.38 0 0 1-.9 3.8 8.5 8.5 0 0 1-7.6 4.7 8.38 8.38 0 0 1-3.8-.9L3 21l1.9-5.7a8.38 8.38 0 0 1-.9-3.8 8.5 8.5 0 0 1 4.7-7.6 8.38 8.38 0 0 1 3.8-.9h.5a8.48 8.48 0 0 1 8 8z"/><path d="M8 11h8"/><path d="M8 15h5"/></svg>',
    waves: '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="1.9" fill="currentColor" stroke="none"/><path d="M8.6 8.6a4.8 4.8 0 0 1 6.8 0"/><path d="M5.2 5.2a9.6 9.6 0 0 1 13.6 0"/></svg>',
    warning: '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 3l9 16H3z"/><path d="M12 10v4"/><path d="M12 17h.01"/></svg>',
    wind: '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M3 8h9a3 3 0 1 0-3-3"/><path d="M3 12h13a3 3 0 1 1-3 3"/><path d="M3 16h7a2 2 0 1 1-2 2"/></svg>',
    plane: '<svg width="14" height="14" viewBox="0 0 24 24" fill="currentColor"><path d="M12 2 L21 21 L12 17 L3 21 Z"/></svg>'
  };

  // The admin panel menu icons, reused on the public map so both views
  // speak one language: APRS = the broadcast pin, Meshtastic = the
  // broadcast rings (icons.svg #i-broadcast-pin / #i-broadcast). The
  // 16-grid paths feed BOTH the pin glyphs and the legend buttons, so
  // the two can never drift apart.
  var ADMIN_ICON_PATHS = {
    aprs: 'M3.05 3.05a7 7 0 0 0 0 9.9.5.5 0 0 1-.707.707 8 8 0 0 1 0-11.314.5.5 0 0 1 .707.707m2.122 2.122a4 4 0 0 0 0 5.656.5.5 0 1 1-.708.708 5 5 0 0 1 0-7.072.5.5 0 0 1 .708.708m5.656-.708a.5.5 0 0 1 .708 0 5 5 0 0 1 0 7.072.5.5 0 1 1-.708-.708 4 4 0 0 0 0-5.656.5.5 0 0 1 0-.708m2.122-2.12a.5.5 0 0 1 .707 0 8 8 0 0 1 0 11.313.5.5 0 0 1-.707-.707 7 7 0 0 0 0-9.9.5.5 0 0 1 0-.707zM6 8a2 2 0 1 1 2.5 1.937V15.5a.5.5 0 0 1-1 0V9.937A2 2 0 0 1 6 8',
    mesh: 'M3.05 3.05a7 7 0 0 0 0 9.9.5.5 0 0 1-.707.707 8 8 0 0 1 0-11.314.5.5 0 0 1 .707.707m2.122 2.122a4 4 0 0 0 0 5.656.5.5 0 1 1-.708.708 5 5 0 0 1 0-7.072.5.5 0 0 1 .708.708m5.656-.708a.5.5 0 0 1 .708 0 5 5 0 0 1 0 7.072.5.5 0 1 1-.708-.708 4 4 0 0 0 0-5.656.5.5 0 0 1 0-.708m2.122-2.12a.5.5 0 0 1 .707 0 8 8 0 0 1 0 11.313.5.5 0 0 1-.707-.707 7 7 0 0 0 0-9.9.5.5 0 0 1 0-.707zM10 8a2 2 0 1 1-4 0 2 2 0 0 1 4 0'
  };
  var ADMIN_ICONS = {
    aprs: '<svg width="15" height="15" viewBox="0 0 16 16" fill="currentColor" aria-hidden="true"><path d="' + ADMIN_ICON_PATHS.aprs + '"/></svg>',
    mesh: '<svg width="15" height="15" viewBox="0 0 16 16" fill="currentColor" aria-hidden="true"><path d="' + ADMIN_ICON_PATHS.mesh + '"/></svg>'
  };

  // wfBadge renders one unified pin. opts: color, glyph (SVG or HTML),
  // rot (glyph rotation, e.g. the aircraft track), size (default 24),
  // hollow (transparent fill, glyph in the category color — used for
  // moving traffic so it stays visually quiet), center (no pointer tail
  // and anchored on the badge centre — moving targets whose track and
  // heading vectors start at the position, not under the pin tip) and an
  // optional halo label under the pin.
  function wfBadge(opts) {
    var color = opts.color || "#607d8b";
    var sz = opts.size || 24;
    var glyph = '<span style="display:inline-flex;transform:rotate(' + (opts.rot || 0) + 'deg)">' + (opts.glyph || "") + '</span>';
    var cls = "wf-badge" + (opts.hollow ? " hollow" : "") + (opts.center ? " centered" : "");
    var html = '<span class="' + cls + '" style="--wf-bg:' + color + ';width:' + sz + 'px;height:' + sz + 'px">' + glyph + '</span>';
    var size = opts.center ? [sz, sz] : [sz, sz + 6];
    var anchor = opts.center ? [sz / 2, sz / 2] : [sz / 2, sz + 4];
    if (opts.label) {
      html = '<span class="wf-badge-wrap">' + html +
        '<span class="wf-station-label">' + esc(opts.label) + '</span></span>';
      size = [96, sz + 22];
      anchor = [48, opts.center ? sz / 2 : sz + 6];
    }
    return L.divIcon({
      className: "wf-badge-pin",
      iconSize: size,
      iconAnchor: anchor,
      html: html
    });
  }

  // APRS station pin colors: STATIC stations (houses, digis, fixed
  // installations) stay blue; MOVING operators (cars, horses, people
  // with radios) get the amber color so the two kinds read apart at a
  // glance.
  var STATION_COLORS = { static: "#1565c0", moving: "#e65100" };

  // stationIsMoving reports whether the station's retained state shows
  // movement: a reported speed or course, or a track tail with distinct
  // positions.
  function stationIsMoving(s) {
    if (s.speed_kmh > 0 || s.course_deg) {
      return true;
    }
    var t = s.track || [];
    if (t.length > 1) {
      var a = t[0];
      var b = t[t.length - 1];
      if (a && b && a.latitude && b.latitude &&
        (Math.abs(a.latitude - b.latitude) > 0.00005 ||
          Math.abs(a.longitude - b.longitude) > 0.00005)) {
        return true;
      }
    }
    return false;
  }

  // stationVia renders the delivery backend line: the hub merges every
  // backend into one station document and tracks which of them actually
  // delivered packets (received_via). Fall back to the APRS-IS path
  // classification for legacy documents without received_via.
  function stationVia(s) {
    var via = s.received_via || [];
    if (via.indexOf("aprs-radio") >= 0 && via.indexOf("aprs-inet") >= 0) {
      return tr("map.via.both");
    }
    if (via.indexOf("aprs-radio") >= 0) {
      return tr("map.via.radio");
    }
    if (via.indexOf("aprs-inet") >= 0) {
      return tr("map.via.internet");
    }
    if (s.origin === "rf") {
      return tr("map.via.radio");
    }
    if (s.origin === "internet") {
      return tr("map.via.internet");
    }
    return "";
  }

  // aprsViaChips renders the delivery path of one APRS weather report as
  // badge chips: APRS-RF when our own radio heard the station, APRS-IS
  // when it arrived through the internet feed (both when both) — so a
  // weather station never leaves doubt how its data got in. Protocol
  // names, so they are never translated. Falls back to the APRS-IS path
  // classification for legacy documents without received_via.
  function aprsViaChips(r) {
    var via = r.received_via || [];
    if (!via.length && r.origin === "rf") { via = ["aprs-radio"]; }
    if (!via.length && r.origin === "internet") { via = ["aprs-inet"]; }
    var chips = [];
    if (via.indexOf("aprs-radio") >= 0) { chips.push('<span class="badge ok">APRS-RF</span>'); }
    if (via.indexOf("aprs-inet") >= 0) { chips.push('<span class="badge muted">APRS-IS</span>'); }
    return chips.join(" ");
  }

  function stationColor(s) {
    return stationIsMoving(s) ? STATION_COLORS.moving : STATION_COLORS.static;
  }
  // APRS station pins carry the admin menu's broadcast-pin icon (the
  // delivery backend RF / IS / RF+IS stays in the tooltip, where it
  // has room to breathe).
  function stationBadge(s) {
    return wfBadge({
      color: stationColor(s),
      glyph: ADMIN_ICONS.aprs,
      label: s.callsign,
      center: stationIsMoving(s)
    });
  }

  // Meshtastic pin colors per node type — the same idea as the APRS
  // static/moving split: Meshtastic pins all share the mesh purple.
  function meshColor() {
    return "#8e24aa";
  }

  // meshBadge renders the Meshtastic pin with the admin menu's
  // broadcast icon; the hop count moved into the tooltip, where it
  // stays readable.
  function meshBadge(n) {
    return wfBadge({
      color: meshColor(n),
      glyph: ADMIN_ICONS.mesh,
      label: n.name || tr("meshtastic.type.node")
    });
  }

  // Destination point along a course (degrees, 0 = north) at a given
  // distance in km, using a spherical-earth approximation.
  function destPoint(lat, lon, courseDeg, distKm) {
    var R = 6371;
    var brg = courseDeg * Math.PI / 180;
    var d = distKm / R;
    var la1 = lat * Math.PI / 180;
    var lo1 = lon * Math.PI / 180;
    var la2 = Math.asin(Math.sin(la1) * Math.cos(d) + Math.cos(la1) * Math.sin(d) * Math.cos(brg));
    var lo2 = lo1 + Math.atan2(Math.sin(brg) * Math.sin(d) * Math.cos(la1),
      Math.cos(d) - Math.sin(la1) * Math.sin(la2));
    return [la2 * 180 / Math.PI, lo2 * 180 / Math.PI];
  }

  // Overlay colors per theme: movement tails and heading vectors share
  // one language across categories — the tail in the category accent,
  // the heading vector always orange. The range circle is neutral.
  function aprsOverlayColors() {
    if (document.documentElement.getAttribute("data-theme") !== "light") {
      return {
        track: "#4fc3f7",      // station tails (light blue)
        trackBorder: "#01579b",
        heading: "#ff9800",    // direction vector + arrowhead (orange)
        range: "#94a3b8"       // collection-radius circle (neutral)
      };
    }
    return {
      track: "#0277bd",
      trackBorder: "#ffffff",
      heading: "#e65100",
      range: "#64748b"
    };
  }

  function refreshStations() {
    if (!aprsStationsOn) { return; }
    fetch("/api/aprs/stations")
      .then(function (r) { return r.ok ? r.json() : []; })
      .then(function (stations) {
        if (!stationLayer) {
          return;
        }
        lastStations = (stations || []).filter(function (s) {
          // Stations silent for a while are no longer where their pin
          // claims: drop them from the map and the card list.
          return isFresh(s.last_heard_at, MAX_AGE_RADIO_MS);
        });
        stationLayer.clearLayers();
        stationMarkers = {};
        pinRegistry.stations = [];
        (lastStations).forEach(function (s) {
          if (!s || !s.position || s.self) {
            return; // our own locator has its dedicated marker
          }
          var popup = stationPopup(s);
          var marker = L.marker([s.position.latitude, s.position.longitude], { icon: stationBadge(s), riseOnHover: true });
          // Hover shows the essentials; the click popup keeps the full
          // detail view.
          var hover = "<strong>" + esc(s.callsign) + "</strong>";
          if (s.speed_kmh > 0 || s.course_deg) {
            hover += "<br>" + tr("map.speed") + ": " + Number(s.speed_kmh).toFixed(0) + " km/h";
            if (s.course_deg) {
              hover += " @ " + s.course_deg + "\u00b0";
            }
          }
          if (s.altitude_m != null) {
            hover += "<br>" + tr("map.alt") + ": " + Number(s.altitude_m).toFixed(0) + " m";
          }
          if (s.comment) {
            hover += "<br>" + esc(s.comment);
          }
          if (s.status) {
            hover += '<br><span class="muted">' + esc(s.status) + "</span>";
          }
          if (stationVia(s)) {
            hover += "<br>" + esc(stationVia(s));
          }
          hover += "<br>" + tr("map.heard") + ": " + esc(fmtTime(s.last_heard_at));
          if (s.distance_km) {
            hover += "<br>" + Number(s.distance_km).toFixed(1) + " km";
          }
          marker.bindTooltip(hover, { sticky: true, direction: "top" });
          marker.bindPopup(popup);

          // Movement tail: up to three earlier positions (oldest first)
          // plus the current one. The points are marked with dots and
          // connected by one line — aprs.fi's track idea.
          var overlay = aprsOverlayColors();
          var trail = [];
          (s.track || []).forEach(function (tp) {
            if (tp && tp.latitude && tp.longitude) {
              trail.push([tp.latitude, tp.longitude]);
            }
          });
          if (trail.length > 0) {
            trail.push([s.position.latitude, s.position.longitude]);
            trail.forEach(function (pt) {
              stationLayer.addLayer(L.circleMarker(pt, {
                radius: 3, color: overlay.trackBorder, weight: 1,
                fillColor: overlay.track, fillOpacity: 1, interactive: false
              }));
            });
            if (trail.length > 1) {
              stationLayer.addLayer(L.polyline(trail, {
                color: overlay.track, weight: 2.5, opacity: 0.85,
                lineCap: "round", lineJoin: "round", interactive: false
              }));
            }
          }

          // Heading vector: one minute of travel in the reported course
          // (speed_kmh / 60), clamped so slow movers stay readable and
          // fast movers stay on-screen.
          if (s.course_deg && s.speed_kmh > 0) {
            var vecKm = Math.min(Math.max(s.speed_kmh / 60, 0.25), 2);
            var head = destPoint(s.position.latitude, s.position.longitude, s.course_deg, vecKm);
            stationLayer.addLayer(L.polyline([[s.position.latitude, s.position.longitude], head], {
              color: overlay.heading, weight: 3, opacity: 0.9, interactive: false
            }));
            stationLayer.addLayer(L.marker(head, {
              interactive: false,
              icon: L.divIcon({
                className: "wf-track-arrow-wrap",
                iconSize: [10, 10],
                iconAnchor: [5, 5],
                html: '<span class="wf-track-arrow" style="transform:rotate(' + s.course_deg +
                  'deg);border-bottom-color:' + overlay.heading + '"></span>'
              })
            }));
          }

          stationLayer.addLayer(marker);
          stationMarkers[String(s.callsign || "").toUpperCase()] = marker;
          registerPin("stations", {
            group: stationLayer,
            marker: marker,
            latlng: [s.position.latitude, s.position.longitude],
            markerKey: "S:" + s.callsign,
            title: s.callsign,
            kindLabel: tr("map.layer.stations")
          });
        });

        computeBounds();
        renderStations();
        reconcilePins();
      })
      .catch(function () { /* transient — next poll retries */ });
  }

  // meshSignals renders the observed packet kinds as translated labels.
  function meshSignals(n) {
    return (n.sends || []).map(function (s) { return tr("map.mesh." + s); }).join(" · ");
  }

  // meshPopup renders the unified popup for one Meshtastic node: purple
  // banner with the broadcast glyph, name, then observed signals,
  // every telemetry value we hold and the last-heard time (no distance
  // — it is just a map, and the viewer does not know where our node
  // sits).

  // MESH_TEL_ROWS maps a telemetry field onto a label (i18n key or a
  // raw technical name), a unit and the decimal places (0 = integer).
  var MESH_TEL_ROWS = [
    { k: "battery_level", l: "map.tel.battery", u: "%", d: 0 },
    { k: "voltage", l: "map.tel.voltage", u: " V", d: 2 },
    { k: "channel_util", l: "map.tel.channel_util", u: "%", d: 0 },
    { k: "air_util_tx", l: "map.tel.air_util_tx", u: "%", d: 0 },
    { k: "uptime_secs", l: "map.tel.uptime", u: "", d: -1 },
    { k: "temperature", l: "map.tel.temperature", u: " °C", d: 1 },
    { k: "humidity", l: "map.tel.humidity", u: "%", d: 0 },
    { k: "pressure", l: "map.tel.pressure", u: " hPa", d: 0 },
    { k: "gas_resistance", l: "map.tel.gas", u: " Ω", d: 0 },
    { k: "env_voltage", l: "map.tel.env_voltage", u: " V", d: 2 },
    { k: "env_current", l: "map.tel.env_current", u: " mA", d: 1 },
    { k: "iaq", l: "map.tel.iaq", u: "", d: 0 },
    { k: "lux", l: "map.tel.lux", u: " lx", d: 0 },
    { k: "white_lux", l: "map.tel.white_lux", u: " lx", d: 0 },
    { k: "ir_lux", l: "map.tel.ir_lux", u: " lx", d: 0 },
    { k: "uv_lux", l: "map.tel.uv_lux", u: " lx", d: 0 },
    { k: "wind_direction", l: "map.tel.wind_dir", u: "°", d: 0 },
    { k: "wind_speed", l: "map.tel.wind_speed", u: " m/s", d: 1 },
    { k: "wind_gust", l: "map.tel.wind_gust", u: " m/s", d: 1 },
    { k: "wind_lull", l: "map.tel.wind_lull", u: " m/s", d: 1 },
    { k: "weight", l: "map.tel.weight", u: " kg", d: 1 },
    { k: "radiation", l: "map.tel.radiation", u: " µR/h", d: 1 },
    { k: "rainfall_1h", l: "map.tel.rain_1h", u: " mm", d: 1 },
    { k: "rainfall_24h", l: "map.tel.rain_24h", u: " mm", d: 1 },
    { k: "soil_moisture", l: "map.tel.soil_moist", u: "%", d: 0 },
    { k: "soil_temperature", l: "map.tel.soil_temp", u: " °C", d: 1 },
    { k: "co2", l: "map.tel.co2", u: " ppm", d: 0 },
    { k: "co2_temperature", l: "map.tel.co2_temp", u: " °C", d: 1 },
    { k: "co2_humidity", l: "map.tel.co2_hum", u: "%", d: 0 },
    { k: "form_formaldehyde", l: "map.tel.formaldehyde", u: " mg/m³", d: 2 },
    { k: "form_temperature", l: "map.tel.form_temp", u: " °C", d: 1 },
    { k: "form_humidity", l: "map.tel.form_hum", u: "%", d: 0 },
    { k: "pm_temperature", l: "map.tel.pm_temp", u: " °C", d: 1 },
    { k: "pm_humidity", l: "map.tel.pm_hum", u: "%", d: 0 },
    { k: "pm_voc_idx", l: "map.tel.voc_index", u: "", d: 0 },
    { k: "pm_nox_idx", l: "map.tel.nox_index", u: "", d: 0 },
    { k: "particles_tps", l: "map.tel.particles_tps", u: "", d: 0 },
    { k: "pm25_standard", l: "map.tel.pm25", u: " µg/m³", d: 0 },
    { k: "pm10_standard", l: "map.tel.pm10", u: " µg/m³", d: 0 },
    { k: "pm100_standard", l: "map.tel.pm100", u: " µg/m³", d: 0 },
    { k: "pm40_standard", l: "map.tel.pm40", u: " µg/m³", d: 0 },
    { k: "pm25_environmental", l: "map.tel.pm25_env", u: " µg/m³", d: 0 },
    { k: "pm10_environmental", l: "map.tel.pm10_env", u: " µg/m³", d: 0 },
    { k: "pm100_environmental", l: "map.tel.pm100_env", u: " µg/m³", d: 0 },
    { k: "particles_03um", l: "map.tel.particles_03", u: "", d: 0 },
    { k: "particles_05um", l: "map.tel.particles_05", u: "", d: 0 },
    { k: "particles_10um", l: "map.tel.particles_10", u: "", d: 0 },
    { k: "particles_25um", l: "map.tel.particles_25", u: "", d: 0 },
    { k: "particles_40um", l: "map.tel.particles_40", u: "", d: 0 },
    { k: "particles_50um", l: "map.tel.particles_50", u: "", d: 0 },
    { k: "particles_100um", l: "map.tel.particles_100", u: "", d: 0 }
  ];

  // meshTelemetryLines renders every telemetry value we hold for a node
  // as labeled popup lines (unreported fields are skipped).
  function meshTelemetryLines(t) {
    if (!t) { return []; }
    var lines = [];
    MESH_TEL_ROWS.forEach(function (row) {
      var v = t[row.k];
      if (v === undefined || v === null || v === 0) { return; }
      var label = row.l.indexOf("map.") === 0 ? tr(row.l) : row.l;
      var text;
      if (row.d === -1) {
        text = fmtDurationSec(v);
      } else if (typeof v === "number") {
        text = (row.d === 0 ? String(Math.round(v)) : v.toFixed(row.d)) + row.u;
      } else {
        text = String(v) + row.u;
      }
      lines.push(esc(label) + ": " + esc(text));
    });
    (t.power_voltage || []).forEach(function (v, i) {
      if (v) { lines.push(esc("Ch" + (i + 1) + " V") + ": " + esc(v.toFixed(2))); }
    });
    (t.power_current || []).forEach(function (v, i) {
      if (v) { lines.push(esc("Ch" + (i + 1) + " I") + ": " + esc(v.toFixed(1) + " mA")); }
    });
    return lines;
  }

  // fmtDurationSec renders a second count as a compact "1d 2h 3m" form.
  function fmtDurationSec(secs) {
    secs = Math.max(0, Math.round(secs));
    var d = Math.floor(secs / 86400);
    var h = Math.floor((secs % 86400) / 3600);
    var m = Math.floor((secs % 3600) / 60);
    var s = secs % 60;
    var parts = [];
    if (d) { parts.push(d + "d"); }
    if (h || d) { parts.push(h + "h"); }
    parts.push(m + "m");
    if (!d && !h) { parts.push(s + "s"); }
    return parts.join(" ");
  }

  function meshPopup(n) {
    var lines = [];
    var sigs = meshSignals(n);
    if (sigs) {
      lines.push(sigs);
    }
    lines.push((n.hops >= 0 ? String(n.hops) : "?") + " " + tr("map.hops"));
    lines = lines.concat(meshTelemetryLines(n.telemetry));
    lines.push(tr("map.heard") + ": " + fmtTime(n.last_seen));
    var body = lines.join("<br>");
    return wfPopup({
      color: meshColor(n),
      icon: BADGE_GLYPHS.chat,
      title: esc(n.name || tr("meshtastic.type.node")),
      sub: "Meshtastic" + (n.short_name ? " · " + n.short_name : ""),
      value: "!" + n.id,
      body: body
    });
  }

  // refreshMeshNodes pulls the heard-node list: located nodes inside the
  // operational ring become map pins (the "meshtastic" layer); nodes
  // without a position render as a badge list below the cards.
  function refreshMeshNodes() {
    if (!meshOn) { return; }
    var block = document.getElementById("hw-mesh-block");
    fetch("/api/meshtastic/stations")
      .then(function (r) { return r.ok ? r.json() : null; })
      .then(function (data) {
        if (!data || !meshLayer) {
          if (block) { block.hidden = true; }
          return;
        }
        if (block) { block.hidden = false; }
        lastMeshNodes = (data.nodes || []).filter(function (n) {
          return n && n.latitude && n.longitude && isFresh(n.last_seen, MAX_AGE_RADIO_MS);
        });
        lastMeshNoPos = (data.nopos || []).filter(function (n) {
          return isFresh(n.last_seen, MAX_AGE_RADIO_MS);
        });
        meshLayer.clearLayers();
        meshMarkers = {};
        pinRegistry.meshtastic = [];
        lastMeshNodes.forEach(function (n) {
          var marker = L.marker([n.latitude, n.longitude], { icon: meshBadge(n), riseOnHover: true });
          var hover = "<strong>" + esc(n.name || "!" + n.id) + "</strong>";
          if (n.short_name) {
            hover += " <span class=\"muted\">(" + esc(n.short_name) + ")</span>";
          }
          if (meshSignals(n)) {
            hover += "<br>" + esc(meshSignals(n));
          }
          hover += "<br>" + (n.hops >= 0 ? String(n.hops) : "?") + " " + tr("map.hops");
          hover += "<br>" + tr("map.heard") + ": " + esc(fmtTime(n.last_seen));
          marker.bindTooltip(hover, { sticky: true, direction: "top" });
          marker.bindPopup(meshPopup(n));
          meshLayer.addLayer(marker);
          meshMarkers[n.id] = marker;
          registerPin("meshtastic", {
            group: meshLayer,
            marker: marker,
            latlng: [n.latitude, n.longitude],
            markerKey: "M:" + n.id,
            title: n.name || "!" + n.id,
            kindLabel: tr("map.layer.meshtastic")
          });
        });
        renderMeshCards();
        computeBounds();
        reconcilePins();
      })
      .catch(function () { /* transient — next poll retries */ });
  }

  // Positionless mesh nodes have no map pin, so their badges open a
  // floating popover with the same details a map popup would show
  // (signals, hops, telemetry, last heard).
  var noposPop = null;
  function closeNoPosPop() {
    if (noposPop) {
      noposPop.remove();
      noposPop = null;
    }
  }
  function toggleNoPosPop(chip, n) {
    if (noposPop && noposPop._wfChip === chip) {
      closeNoPosPop();
      return;
    }
    closeNoPosPop();
    noposPop = document.createElement("div");
    noposPop.className = "wf-nopos-pop";
    noposPop._wfChip = chip;
    noposPop.innerHTML = meshPopup(n);
    var r = chip.getBoundingClientRect();
    noposPop.style.left = Math.max(8, Math.min(r.left, window.innerWidth - 320)) + "px";
    noposPop.style.top = (r.bottom + 6) + "px";
    document.body.appendChild(noposPop);
  }
  document.addEventListener("click", function (e) {
    if (noposPop && !noposPop.contains(e.target)) {
      closeNoPosPop();
    }
  });

  // renderMeshCards builds the Meshtastic cards below the map (located
  // nodes, clickable like the station cards) and the badge list of
  // heard nodes that carry no position.
  function renderMeshCards() {
    var container = document.getElementById("hw-mesh");
    var countEl = document.getElementById("hw-mesh-count");
    var badges = document.getElementById("hw-mesh-nopos");
    if (!container) {
      return;
    }
    container.textContent = "";
    if (countEl) {
      countEl.textContent = lastMeshNodes.length ? "(" + lastMeshNodes.length + ")" : "";
    }
    if (!lastMeshNodes.length) {
      container.appendChild(mk("p", "muted", tr("home.meshtastic.none")));
    }
    lastMeshNodes.forEach(function (n) {
      var item = mk("button", "hw-report");
      item.type = "button";
      item.appendChild(mk("span", "hw-icon hw-mesh", "⌁"));
      var body = mk("span", "hw-body");
      var head = mk("span", "hw-head");
      head.appendChild(mk("strong", null, n.name || tr("meshtastic.type.node")));
      if (n.short_name) {
        head.appendChild(mk("span", "hw-provider", n.short_name));
      }
      body.appendChild(head);
      var meta = [];
      if (meshSignals(n)) {
        meta.push(meshSignals(n));
      }
      meta.push(tr("map.heard") + " " + fmtClock(n.last_seen));
      body.appendChild(mk("span", "hw-meta", meta.join(" · ")));
      item.appendChild(body);
      item.title = trf("map.show_on_map", n.name || tr("meshtastic.type.node"));
      item.addEventListener("click", function () {
        focusMarker(meshMarkers[n.id]);
      });
      container.appendChild(item);
    });

    if (badges) {
      badges.textContent = "";
      if (!lastMeshNoPos.length) {
        badges.hidden = true;
        return;
      }
      badges.hidden = false;
      badges.appendChild(mk("span", "mc-noloc-title", tr("home.meshtastic.noloc")));
      lastMeshNoPos.forEach(function (n) {
        var chip = mk("span", "mc-chip");
        var label = n.name || tr("meshtastic.type.node");
        chip.title = label + (n.short_name ? " (" + n.short_name + ")" : "") + " · " + fmtTime(n.last_seen);
        chip.appendChild(mk("span", "mc-chip-name", label));
        var extra = [];
        if (meshSignals(n)) {
          extra.push(meshSignals(n));
        }
        extra.push(fmtClock(n.last_seen));
        chip.appendChild(mk("span", "mc-chip-meta", extra.join(" · ")));
        chip.addEventListener("click", function (e) {
          e.stopPropagation();
          toggleNoPosPop(chip, n);
        });
        badges.appendChild(chip);
      });
    }
  }

  // Severity palette for hazard pins and popup banners: one cohesive
  // alert ramp (yellow → orange → red) with the neutral levels (info /
  // unknown) kept off the ramp. Matches the .sev palette in style.css.
  var HAZARD_COLORS = {
    extreme: "#c62828",
    severe: "#f4511e",
    moderate: "#ff9800",
    minor: "#ffd54f",
    informational: "#90a4ae",
    unknown: "#64748b"
  };

  function hazardIcon(sev) {
    return wfBadge({
      color: HAZARD_COLORS[sev] || HAZARD_COLORS.unknown,
      glyph: BADGE_GLYPHS.warning
    });
  }

  // fmtLocalDate renders an RFC 3339 timestamp in local browser time
  // (minute precision, no seconds) for hazard popups.
  function fmtLocalDate(v) {
    var t = new Date(v);
    if (isNaN(t.getTime())) {
      return v;
    }
    function pad2(n) { return n < 10 ? "0" + n : "" + n; }
    return t.getFullYear() + "-" + pad2(t.getMonth() + 1) + "-" + pad2(t.getDate()) +
      " " + pad2(t.getHours()) + ":" + pad2(t.getMinutes());
  }

  // hazardRank orders severities: lower is more severe (the same scale as
  // the server's severity.Rank).
  function hazardRank(sev) {
    var r = { extreme: 0, severe: 1, moderate: 2, minor: 3, informational: 4, unknown: 5 };
    var v = r[String(sev || "").toLowerCase()];
    return v == null ? 6 : v;
  }

  // sevClassOf maps a severity onto the badge classes style.css ships
  // (informational and non-canonical strings use the neutral "unknown").
  function sevClassOf(sev) {
    var s = String(sev || "").toLowerCase();
    return (s === "minor" || s === "moderate" || s === "severe" || s === "extreme") ? s : "unknown";
  }

  // hazardPopup builds the shared popup of one hazard (pins, road
  // stretches and the area labels use the same card).
  function hazardPopup(e) {
    var body = "";
    if (e.description) {
      body += esc(e.description).replace(/\n/g, "<br>");
    }
    if (e.effective_at || e.expires_at) {
      var when = [];
      if (e.effective_at) { when.push(tr("map.from") + " " + fmtLocalDate(e.effective_at)); }
      if (e.expires_at) { when.push(tr("map.to") + " " + fmtLocalDate(e.expires_at)); }
      body += "<br><span class=\"muted\">" + when.join(" · ") + "</span>";
    }
    body += "<br><span class=\"muted\">" + tr("warnings.source") + " " + esc(e.source) + "</span>";
    if (e.msg_id) {
      body += "<br><span class=\"muted\">" + tr("popup.message_id") + " <span class=\"msgid\">" + esc(e.msg_id) + "</span></span>";
    }
    // Severity-colored badge + banner, the same visual system as every
    // other map pin.
    return wfPopup({
      color: HAZARD_COLORS[e.severity] || HAZARD_COLORS.unknown,
      icon: BADGE_GLYPHS.warning,
      title: esc(e.headline || e.event),
      value: esc(sevLabel(e.severity)),
      body: body
    });
  }

  function refreshHazards() {
    fetch("/api/events")
      .then(function (r) { return r.ok ? r.json() : null; })
      .then(function (data) {
        if (!hazardLayer) {
          return;
        }
        hazardLayer.clearLayers();
        pinRegistry.hazards = [];
        lastHazards = (data && data.events) || [];
        lastHazards.forEach(function (e) {
          // A DATEX-style stretch arrives as a polyline; a point hazard as a
          // single marker; a TERYT warning has neither and is drawn by the
          // area layer (renderAreas) from its area codes.
          var pts = [];
          if (Object.prototype.toString.call(e.path) === "[object Array]") {
            e.path.forEach(function (pt) {
              if (!pt) { return; }
              var la = pt.lat != null ? pt.lat : pt.latitude;
              var lo = pt.lon != null ? pt.lon : pt.longitude;
              if (typeof la === "number" && typeof lo === "number" && isFinite(la) && isFinite(lo)) {
                pts.push([la, lo]);
              }
            });
          }
          var hasPoint = !!(e.latitude && e.longitude);
          if (!hasPoint && pts.length < 2) {
            return;
          }
          var popup = hazardPopup(e);
          var icon = hazardIcon(e.severity);
          var m = null;
          if (pts.length > 1) {
            m = L.polyline(pts, {
              color: HAZARD_COLORS[e.severity] || HAZARD_COLORS.unknown,
              weight: 5,
              opacity: 0.75
            });
            m.bindTooltip(esc(e.headline || e.event), { sticky: true, direction: "top" });
            m.bindPopup(popup);
            m._hzEventKey = e.event_key;
            hazardLayer.addLayer(m);
          }
          var pin = hasPoint
            ? L.marker([e.latitude, e.longitude], { icon: icon, riseOnHover: true })
            : null;
          if (pin) {
            pin.bindTooltip(esc(e.headline || e.event), { sticky: true, direction: "top" });
            pin.bindPopup(popup);
            pin._hzEventKey = e.event_key;
            hazardLayer.addLayer(pin);
          }
          var anchor = pin ? [e.latitude, e.longitude] : (pts.length ? pts[0] : null);
          if (anchor && (pin || m)) {
            registerPin("hazards", {
              group: hazardLayer,
              marker: pin || m,
              latlng: anchor,
              markerKey: "H:" + (e.event || e.headline || anchor[0] + "/" + anchor[1]),
              title: e.headline || e.event,
              kindLabel: tr("map.layer.hazards")
            });
          }
        });
        renderAreas();
        computeBounds();
        reconcilePins();
      })
      .catch(function () { /* transient — next poll retries */ });
  }

  // ---- TERYT warning areas ----
  // Warnings that carry TERYT codes (IMGW meteo poviats, the local gminas)
  // are drawn as light polygons built from the PRG outlines embedded in the
  // station. The outlines are fetched only for the codes the hazards name
  // and cached for the page lifetime; a code the station cannot resolve
  // caches as null so it is never asked again. A unit's fill takes the
  // worst severity among the warnings covering it, every warning keeps a
  // label pill at its anchor unit, and clicking a unit lists its warnings.

  function areasSignature(hazards) {
    var parts = [];
    hazards.forEach(function (e) {
      if (!e || !e.teryt || !e.teryt.length) { return; }
      parts.push(e.event_key + "|" + (e.severity || "") + "|" + (e.updated_at || "") + "|" +
        (e.headline || e.event || "") + "|" + e.teryt.join(","));
    });
    parts.sort();
    return parts.join(";");
  }

  function areaCodesOf(hazards) {
    var seen = {};
    var codes = [];
    hazards.forEach(function (e) {
      if (!e || !e.teryt || !e.teryt.length) { return; }
      e.teryt.forEach(function (c) {
        if (!seen[c]) { seen[c] = true; codes.push(c); }
      });
    });
    codes.sort();
    return codes;
  }

  function hasTerytUnit(code) {
    return Object.prototype.hasOwnProperty.call(terytUnits, code);
  }

  function fetchTerytUnits(codes, done) {
    codes.forEach(function (c) { terytPending[c] = true; });
    fetch("/api/geo/teryt?codes=" + encodeURIComponent(codes.join(",")))
      .then(function (r) { if (!r.ok) { throw new Error("geo " + r.status); } return r.json(); })
      .then(function (data) {
        var units = (data && data.units) || {};
        codes.forEach(function (c) {
          terytUnits[c] = units[c] || null;
          delete terytPending[c];
        });
        done();
      })
      .catch(function () {
        codes.forEach(function (c) { delete terytPending[c]; });
        // Transient failure: the next 5 s poll retries and the layer
        // keeps what it had drawn before.
      });
  }

  // terytLatLngs converts the stored GeoJSON order (polygons → rings →
  // [lon, lat]) into Leaflet's [lat, lon] nesting.
  function terytLatLngs(polygons) {
    var out = [];
    (polygons || []).forEach(function (poly) {
      var rings = [];
      (poly || []).forEach(function (ring) {
        var r = [];
        (ring || []).forEach(function (pt) {
          if (pt && pt.length >= 2 && typeof pt[0] === "number" && typeof pt[1] === "number") {
            r.push([pt[1], pt[0]]);
          }
        });
        if (r.length >= 3) { rings.push(r); }
      });
      if (rings.length) { out.push(rings); }
    });
    return out;
  }

  // inRing is a ray-casting test on one [lon, lat] ring; unitContains
  // honours holes the same way the server-side resolver does.
  function inRing(ring, la, lo) {
    if (!ring || ring.length < 3) { return false; }
    var inside = false;
    for (var i = 0, j = ring.length - 1; i < ring.length; j = i++) {
      var xi = ring[i][0], yi = ring[i][1], xj = ring[j][0], yj = ring[j][1];
      if ((yi > la) !== (yj > la) && lo < (xj - xi) * (la - yi) / (yj - yi) + xi) {
        inside = !inside;
      }
    }
    return inside;
  }

  function unitContains(u, la, lo) {
    var polys = (u && u.polygons) || [];
    for (var i = 0; i < polys.length; i++) {
      var poly = polys[i];
      if (!poly || !poly.length || !inRing(poly[0], la, lo)) { continue; }
      var hole = false;
      for (var h = 1; h < poly.length; h++) {
        if (inRing(poly[h], la, lo)) { hole = true; break; }
      }
      if (!hole) { return true; }
    }
    return false;
  }

  // areaAnchor picks the unit that labels a warning: the unit holding the
  // operational-area centre (data-lat/lon) wins, then the unit nearest to
  // it, so a warning covering half the country keeps its label near our
  // area; the largest unit is only the last resort.
  function areaAnchor(codes) {
    var inside = null, insideArea = -1;
    var nearest = null, nearestDist = Infinity;
    var largest = null, largestArea = -1;
    var cosArea = Math.cos(lat * Math.PI / 180);
    codes.forEach(function (code) {
      var u = terytUnits[code];
      if (!u || !u.center) { return; }
      var a = u.area || 0;
      if (a > largestArea) { largest = u; largestArea = a; }
      if (unitContains(u, lat, lon)) {
        if (a > insideArea) { inside = u; insideArea = a; }
        return;
      }
      var dLat = u.center.lat - lat;
      var dLon = (u.center.lon - lon) * cosArea;
      var d = dLat * dLat + dLon * dLon;
      if (d < nearestDist) { nearest = u; nearestDist = d; }
    });
    return inside || nearest || largest;
  }

  function unitWarningsHTML(list) {
    var rows = list.map(function (e) {
      var meta = [];
      if (e.expires_at) { meta.push(tr("popup.valid_until") + " " + fmtLocalDate(e.expires_at)); }
      if (e.msg_id) { meta.push('<span class="msgid">' + esc(e.msg_id) + "</span>"); }
      return '<button type="button" class="wf-teryt-row" data-hz-key="' + esc(e.event_key) + '">' +
        '<span class="sev sev-' + sevClassOf(e.severity) + '">' + esc(sevLabel(e.severity)) + "</span>" +
        '<span class="wf-teryt-row-main"><strong>' + esc(e.headline || e.event || "") + "</strong>" +
        (meta.length ? '<span class="muted">' + meta.join(" · ") + "</span>" : "") +
        "</span></button>";
    }).join("");
    return '<div class="wf-teryt-head">' + esc(tr("map.area.warnings")) + "</div>" +
      '<div class="wf-teryt-list">' + rows + "</div>";
  }

  function unitPopup(unit, code, list) {
    var worst = list[0];
    return wfPopup({
      color: HAZARD_COLORS[worst.severity] || HAZARD_COLORS.unknown,
      icon: BADGE_GLYPHS.warning,
      title: esc(unit.name),
      sub: "TERYT " + esc(code),
      value: esc(sevLabel(worst.severity)),
      body: unitWarningsHTML(list)
    });
  }

  function bySeverity(a, b) {
    var ra = hazardRank(a.severity), rb = hazardRank(b.severity);
    if (ra !== rb) { return ra - rb; }
    return String(a.headline || a.event || "").localeCompare(String(b.headline || b.event || ""));
  }

  function drawAreas(sig) {
    areaLayer.clearLayers();
    areaSig = sig;

    var units = [];
    var byCode = {};
    lastHazards.forEach(function (e) {
      if (!e || !e.teryt || !e.teryt.length) { return; }
      e.teryt.forEach(function (code) {
        var u = terytUnits[code];
        if (!u) { return; }
        var rec = byCode[code];
        if (!rec) {
          rec = byCode[code] = { code: code, unit: u, hazards: [] };
          units.push(rec);
        }
        rec.hazards.push(e);
      });
    });
    // Bigger units first, so small cities and gminas draw on top.
    units.sort(function (a, b) { return (b.unit.area || 0) - (a.unit.area || 0); });

    units.forEach(function (rec) {
      var list = rec.hazards.slice().sort(bySeverity);
      var worst = list[0];
      var color = HAZARD_COLORS[worst.severity] || HAZARD_COLORS.unknown;
      var latlngs = terytLatLngs(rec.unit.polygons);
      if (!latlngs.length) { return; }
      var poly = L.polygon(latlngs, {
        color: color, weight: 1.5, opacity: 0.35,
        fillColor: color, fillOpacity: 0.12,
        interactive: true, smoothFactor: 1.5, className: "wf-area-poly"
      });
      var tip = rec.unit.name + " · " + list.map(function (e) {
        return e.headline || e.event || "";
      }).join(" / ");
      poly.bindTooltip(esc(tip), { sticky: true, direction: "top" });
      poly.bindPopup(unitPopup(rec.unit, rec.code, list), { maxWidth: 320 });
      poly.on("popupopen", function (ev) {
        var el = ev.popup.getElement();
        if (!el) { return; }
        el.querySelectorAll(".wf-teryt-row").forEach(function (row) {
          row.addEventListener("click", function () {
            var key = row.getAttribute("data-hz-key");
            if (key && typeof window.__wfShowHazard === "function") { window.__wfShowHazard(key); }
          });
        });
      });
      poly.on("mouseover", function () {
        poly.setStyle({ opacity: 0.85, weight: 2, fillOpacity: 0.2 });
      });
      poly.on("mouseout", function () {
        poly.setStyle({ opacity: 0.35, weight: 1.5, fillOpacity: 0.12 });
      });
      poly._wfGroup = areaLayer;
      areaLayer.addLayer(poly);
    });

    // One label pill per warning at its anchor unit's centre; warnings
    // sharing an anchor stack vertically so none covers another.
    var anchors = {};
    lastHazards.forEach(function (e) {
      if (!e || !e.teryt || !e.teryt.length) { return; }
      var known = e.teryt.filter(function (c) { return !!terytUnits[c]; });
      if (!known.length) { return; }
      var u = areaAnchor(known);
      if (!u || !u.center) { return; }
      var key = u.center.lat.toFixed(4) + "," + u.center.lon.toFixed(4);
      var slot = anchors[key] || (anchors[key] = { unit: u, items: [] });
      slot.items.push(e);
    });
    Object.keys(anchors).forEach(function (key) {
      var slot = anchors[key];
      slot.items.sort(bySeverity);
      slot.items.forEach(function (e, i) {
        var color = HAZARD_COLORS[e.severity] || HAZARD_COLORS.unknown;
        var label = e.headline || e.event || "";
        var marker = L.marker([slot.unit.center.lat, slot.unit.center.lon], {
          icon: L.divIcon({
            className: "wf-area-label-wrap",
            iconSize: [0, 0],
            iconAnchor: [0, 0],
            html: '<span class="wf-area-label" style="--wf-bg:' + color + ';top:' + (-i * 26) + 'px">' +
              BADGE_GLYPHS.warning + "<span>" + esc(label) + "</span></span>"
          }),
          riseOnHover: true,
          zIndexOffset: 250
        });
        marker.bindTooltip(esc(label), { direction: "top" });
        marker.bindPopup(hazardPopup(e), { maxWidth: 320 });
        marker._hzEventKey = e.event_key;
        marker._wfGroup = areaLayer;
        areaLayer.addLayer(marker);
      });
    });
  }

  function renderAreas() {
    if (!areaLayer || !map) { return; }
    var sig = areasSignature(lastHazards);
    if (sig === areaSig) { return; }
    var codes = areaCodesOf(lastHazards);
    if (!codes.length) {
      areaLayer.clearLayers();
      areaSig = sig;
      return;
    }
    var missing = codes.filter(function (c) { return !hasTerytUnit(c) && !terytPending[c]; });
    if (missing.length) {
      fetchTerytUnits(missing, renderAreas);
      return;
    }
    for (var i = 0; i < codes.length; i++) {
      if (!hasTerytUnit(codes[i])) { return; } // a request is in flight; its callback redraws
    }
    drawAreas(sig);
  }

  // ---- merged weather layer (one map for stations, hazards and weather) ----
  var COND_ICONS = {
    clear: "wi-day-sunny",
    mainly_clear: "wi-day-sunny-overcast",
    partly_cloudy: "wi-day-cloudy",
    overcast: "wi-cloudy",
    fog: "wi-fog",
    drizzle: "wi-sprinkle",
    freezing_drizzle: "wi-sleet",
    rain: "wi-rain",
    freezing_rain: "wi-rain-mix",
    snow: "wi-snow",
    snow_grains: "wi-snow",
    showers: "wi-showers",
    snow_showers: "wi-sleet",
    thunderstorm: "wi-thunderstorm",
    thunderstorm_hail: "wi-hail",
    unknown: "wi-na"
  };

  var lastWeather = [];
  var lastForecasts = [];
  var WEATHER_POLL_MS = 5 * 60 * 1000;

  function condIcon(c) { return COND_ICONS[c] || "wi-na"; }

  function fmtNum(v, digits) {
    return v == null ? "" : Number(v).toFixed(digits == null ? 1 : digits);
  }

  // mk builds one element for the report cards (named mk because `el`
  // is already the map container element in this scope).
  function mk(tag, cls, text) {
    var e = document.createElement(tag);
    if (cls) { e.className = cls; }
    if (text != null) { e.textContent = text; }
    return e;
  }

  // forecastKey indexes multi-day forecasts by provider + location name.
  function forecastKey() {
    var fk = {};
    lastForecasts.forEach(function (f) {
      fk[f.provider + "\x00" + f.name] = f;
    });
    return fk;
  }

  // weatherByCall indexes APRS weather reports by callsign so station
  // markers can show the weather inline instead of a duplicate pin.
  function weatherByCall() {
    var by = {};
    lastWeather.forEach(function (r) {
      if (r && r.via === "aprs" && r.name) {
        by[String(r.name).toUpperCase()] = r;
      }
    });
    return by;
  }

  function stationWeatherBlock(call) {
    var r = weatherByCall()[String(call || "").toUpperCase()];
    if (!r) {
      return "";
    }
    var html = '<div class="hw-popup-block"><i class="wi ' + condIcon(r.condition) + '" aria-hidden="true"></i> ';
    if (r.temperature_c != null) { html += fmtNum(r.temperature_c) + "°C"; }
    if (r.humidity_pct != null) { html += " · " + tr("map.hum") + " " + fmtNum(r.humidity_pct, 0) + "%"; }
    if (r.wind_speed_kmh != null) {
      html += " · " + tr("map.wind") + " " + fmtNum(r.wind_speed_kmh) + " km/h";
      if (r.wind_direction_deg != null) { html += " @ " + fmtNum(r.wind_direction_deg, 0) + "°"; }
    }
    if (r.pressure_hpa != null) { html += " · " + fmtNum(r.pressure_hpa, 0) + " " + tr("map.pressure"); }
    return html + "</div>";
  }

  // wfPopup builds the unified popup: a colored banner (the category
  // color, darkened slightly by CSS for text contrast) with the same
  // glyph as the pin, the title, an optional value chip, then the detail
  // body on the themed surface.
  function wfPopup(opts) {
    var icon = opts.icon || "";
    if (opts.iconRot) {
      icon = '<span style="display:inline-flex;transform:rotate(' + opts.iconRot + 'deg)">' + icon + '</span>';
    }
    var html = '<div class="wf-pop">';
    html += '<div class="wf-pop-head" style="--wf-pop-c:' + (opts.color || "#607d8b") + '">';
    if (icon) {
      html += '<span class="wf-pop-ico">' + icon + '</span>';
    }
    html += '<span class="wf-pop-t"><strong>' + (opts.title || "") + '</strong>';
    if (opts.sub) {
      html += '<span class="wf-pop-sub">' + opts.sub + '</span>';
    }
    html += '</span>';
    if (opts.value) {
      html += '<span class="wf-pop-val">' + opts.value + '</span>';
    }
    html += '</div><div class="wf-pop-body">' + (opts.body || "") + '</div></div>';
    return html;
  }

  // aprsSymbolIcon renders one APRS symbol code as a small sprite icon
  // cropped from the aprs.fi symbol sheet (the same sprite the compose
  // map picker uses). table is the symbol table ('/' primary, '\'
  // alternate); returns null for empty/out-of-range codes.
  function aprsSymbolIcon(table, code) {
    if (!code) {
      return null;
    }
    var cell = 20; // px per symbol in the popup icon slot
    var sheetW = cell * 16; // 16 columns
    var sheetH = cell * 6; // 6 rows
    var tableIdx = table === "\\" ? 1 : 0;
    var idx = code.charCodeAt(0) - 0x21; // '!' is the first glyph
    if (idx < 0 || idx >= 96) {
      return null;
    }
    var col = idx % 16;
    var row = Math.floor(idx / 16);
    return '<span class="aprs-sym-img" style="' +
      'background-image:url(\'/static/aprs-symbols/aprs-symbols-24-' + tableIdx + '@2x.png\');' +
      'background-position:-' + (col * cell) + 'px -' + (row * cell) + 'px;' +
      'background-size:' + sheetW + 'px ' + sheetH + 'px;' +
      'width:' + cell + 'px;height:' + cell + 'px"></span>';
  }

  // stationPopup renders the unified popup for one station: blue banner
  // with the station's own APRS symbol (the waves glyph when the packet
  // carried none) and callsign, details in the body.
  function stationPopup(s) {
    var body = "";
    if (s.comment) {
      body += '<div class="muted">' + esc(s.comment) + '</div>';
    }
    var lines = [];
    // When the frame was transmitted (packet timestamp) or, when the
    // packet carried none, when we last heard the station.
    if (s.last_packet_at) {
      lines.push(tr("map.sent") + ": " + fmtTime(s.last_packet_at));
    }
    lines.push(tr("map.heard") + ": " + fmtTime(s.last_heard_at));
    if (s.distance_km) {
      lines.push(Number(s.distance_km).toFixed(1) + " km");
    }
    if (stationIsMoving(s)) {
      lines.push(tr("map.moving"));
    }
    // Which backend delivered this station's packets: APRS-IS
    // (internet), our own radio, or both — dimmed, it is metadata.
    var viaLine = stationVia(s);
    if (viaLine) {
      lines.push('<span class="muted">' + esc(viaLine) + "</span>");
    }
    body += lines.join("<br>");
    body += stationWeatherBlock(s.callsign);
    return wfPopup({
      color: stationColor(s),
      icon: aprsSymbolIcon(s.symbol_table || "/", s.symbol) || BADGE_GLYPHS.waves,
      title: esc(s.callsign),
      body: body
    });
  }

  function weatherIcon(r) {
    var temp = r.temperature_c != null ? Math.round(r.temperature_c) + "°" : "";
    return wfBadge({
      color: "#00897b",
      glyph: '<i class="wi ' + condIcon(r.condition) + '" aria-hidden="true"></i>',
      label: temp || undefined
    });
  }

  // weatherPopup renders the full detail popup for one report: a blue
  // banner with the condition glyph, name, provider and temperature,
  // then humidity/wind/pressure/radiation, the next three forecast days
  // and the report time.
  function weatherPopup(r) {
    var body = "";
    var meta = [];
    if (r.humidity_pct != null) { meta.push(tr("map.hum") + " " + fmtNum(r.humidity_pct, 0) + "%"); }
    if (r.wind_speed_kmh != null) {
      var w = tr("map.wind") + " " + fmtNum(r.wind_speed_kmh) + " km/h";
      if (r.wind_direction_deg != null) { w += " @ " + fmtNum(r.wind_direction_deg, 0) + "°"; }
      meta.push(w);
    }
    if (r.wind_gusts_kmh != null) { meta.push(tr("map.gusts") + " " + fmtNum(r.wind_gusts_kmh) + " km/h"); }
    if (r.pressure_hpa != null) { meta.push(fmtNum(r.pressure_hpa, 0) + " hPa"); }
    if (r.radiation_usv_h != null) { meta.push(fmtNum(r.radiation_usv_h, 2) + " µSv/h"); }
    if (r.radiation_cpm != null) { meta.push(fmtNum(r.radiation_cpm, 0) + " cpm"); }
    if (meta.length) { body += '<div class="wf-pop-meta">' + meta.join(" · ") + '</div>'; }
    // APRS reports say which backend delivered the data: our radio or
    // the internet feed — shown as clear APRS-RF / APRS-IS chips.
    if (r.via === "aprs") {
      var chips = aprsViaChips(r);
      if (chips) { body += '<div class="wf-via-chips">' + chips + '</div>'; }
    }
    var f = forecastKey()[r.provider + "\x00" + r.name];
    if (f && f.daily && f.daily.length) {
      body += '<div class="hw-fcast">';
      f.daily.slice(0, 3).forEach(function (d) {
        body += '<span class="hw-fday" title="' + esc(d.date || "") + '">' +
          '<i class="wi hw-fday-icon ' + condIcon(d.condition) + '" aria-hidden="true"></i>' +
          '<span class="hw-fday-t">' + (d.temperature_max_c != null ? Math.round(d.temperature_max_c) + "°" : "—") + '</span></span>';
      });
      body += '</div>';
    }
    if (r.generated_at) {
      body += '<div class="wf-pop-time muted">' + tr("map.updated") + " " + esc(fmtTime(r.generated_at)) + '</div>';
    }
    return wfPopup({
      color: "#00897b",
      icon: '<i class="wi ' + condIcon(r.condition) + '" aria-hidden="true"></i>',
      title: esc(r.name),
      sub: esc(r.provider),
      value: r.temperature_c != null ? fmtNum(r.temperature_c) + "°C" : "",
      body: body
    });
  }

  // renderWeatherLayer puts one pin per weather report on the shared map.
  // APRS stations normally carry their weather inside their own station
  // marker (stationWeatherBlock), so an APRS pin is drawn only for
  // weather stations the station layer does not render (symbol '_'
  // stations are excluded from /api/aprs/stations) — otherwise they would
  // sit in the reports list with no pin on the map at all.
  function renderWeatherLayer() {
    if (!weatherLayer) {
      return;
    }
    weatherLayer.clearLayers();
    weatherMarkers = {};
    pinRegistry.weather = [];
    var byCall = {};
    (lastStations || []).forEach(function (s) {
      if (s && s.callsign) {
        byCall[String(s.callsign).toUpperCase()] = true;
      }
    });
    lastWeather.forEach(function (r) {
      if (!r || !r.latitude || !r.longitude || (r.latitude === 0 && r.longitude === 0)) {
        return;
      }
      if (r.via === "aprs" && byCall[String(r.name || "").toUpperCase()]) {
        return; // the station marker shows this weather inline
      }
      var marker = L.marker([r.latitude, r.longitude], { icon: weatherIcon(r), riseOnHover: true });
      var tip = "<strong>" + esc(r.name) + "</strong>";
      if (r.temperature_c != null) { tip += " · " + fmtNum(r.temperature_c) + "°C"; }
      if (r.via === "aprs") {
        var chips = aprsViaChips(r);
        if (chips) { tip += "<br>" + chips; }
      }
      marker.bindTooltip(tip, { direction: "top" });
      marker.bindPopup(weatherPopup(r));
      weatherLayer.addLayer(marker);
      weatherMarkers[String(r.name || "").toUpperCase()] = marker;
      registerPin("weather", {
        group: weatherLayer,
        marker: marker,
        latlng: [r.latitude, r.longitude],
        markerKey: "W:" + (r.name || r.provider),
        title: r.name,
        kindLabel: tr("map.layer.weather")
      });
    });
    reconcilePins();
  }

  // focusStation centers the main map on one report's station and opens
  // the same popup a click on the map would: the station marker when the
  // station has one, otherwise its weather pin.
  function focusStation(r) {
    if (!map) {
      return;
    }
    var key = String(r.name || "").toUpperCase();
    var m = stationMarkers[key] || weatherMarkers[key];
    if (!m && r.latitude && r.longitude && !(r.latitude === 0 && r.longitude === 0)) {
      // The pin can be missing when the station refresh dropped the
      // station (it went stale) AFTER the weather layer skipped its pin,
      // or when the layers have not rendered yet. A positioned report
      // must always be focusable: rebuild the weather layer and retry.
      renderWeatherLayer();
      m = stationMarkers[key] || weatherMarkers[key];
    }
    if (!m) {
      return;
    }
    focusMarker(m);
  }

  // focusMarker centers the map on any pin and opens its popup. A pin
  // stashed by the overlap handling is re-attached to its layer first.
  // The page also scrolls the map into view, so clicking a card below
  // the map never leaves the opened popup off-screen.
  function focusMarker(m) {
    if (!map || !m) {
      return;
    }
    if (el && typeof el.scrollIntoView === "function") {
      el.scrollIntoView({ behavior: "smooth", block: "start" });
    }
    if (!m._map && m._wfGroup) {
      // A card click must always show its pin: when the pin's whole
      // layer is toggled off (aircraft starts hidden), turn the layer
      // back on and mark its toggle button active.
      if (!map.hasLayer(m._wfGroup) && layerToBtn[m._wfGroup]) {
        map.addLayer(m._wfGroup);
        layerToBtn[m._wfGroup].classList.add("active");
        layerToBtn[m._wfGroup].setAttribute("aria-pressed", "true");
      }
      m.addTo(m._wfGroup);
    }
    // A deliberate focus becomes the established view: the one-time
    // auto-fit (first data refresh) must not zoom the map back out and
    // bury the pin the user just asked for.
    fittedOnce = true;
    map.flyTo(m.getLatLng(), Math.max(map.getZoom(), 13), { duration: 0.7 });
    m.openPopup();
  }

  // ---- overlapping-pin handling ----
  // Stations, weather, air quality, hazards and aircraft can share exact
  // coordinates (a town weather pin and its AQ pin). One pin must never
  // hide another: pins at the same spot are ranked by priority, the top
  // one stays visible and the rest are stashed; a small "+n" chip above
  // the visible pin lists everything underneath.
  var pinChipLayer = null;
  var pinRegistry = {}; // category -> [{marker, group, latlng, markerKey, title, kindLabel}]
  var pinPriority = { hazards: 0, stations: 1, meshtastic: 2, weather: 3, airquality: 4, aircraft: 5 };

  function registerPin(category, entry) {
    entry.category = category;
    entry.marker._wfGroup = entry.group;
    (pinRegistry[category] = pinRegistry[category] || []).push(entry);
  }

  function pinGroupKey(latlng) {
    return latlng[0].toFixed(4) + "," + latlng[1].toFixed(4);
  }

  function reconcilePins() {
    if (!map || !pinChipLayer) {
      return;
    }
    pinChipLayer.clearLayers();
    var groups = {};
    Object.keys(pinRegistry).forEach(function (cat) {
      (pinRegistry[cat] || []).forEach(function (e) {
        var k = pinGroupKey(e.latlng);
        (groups[k] = groups[k] || []).push(e);
      });
    });
    Object.keys(groups).forEach(function (k) {
      var list = groups[k];
      if (list.length < 2) {
        return;
      }
      list.sort(function (a, b) { return pinPriority[a.category] - pinPriority[b.category]; });
      var top = list[0];
      var hidden = list.slice(1);
      // Lower-priority pins stay in their layer groups (toggling a layer
      // re-shows them; the next reconcile hides them again).
      hidden.forEach(function (e) {
        if (e.marker._map) {
          e.marker.remove();
        }
      });
      // The chip floats a few pixels above the visible pin: the top pin's
      // anchor tells where its badge top sits (centred badges are shorter
      // than the tailed ones), so a fixed anchor would overlap the circle.
      var topAnchorY = 28;
      var topIcon = top.marker && top.marker.options && top.marker.options.icon;
      var topAnchor = topIcon && topIcon.options && topIcon.options.iconAnchor;
      if (topAnchor && typeof topAnchor[1] === "number") {
        topAnchorY = topAnchor[1];
      }
      var chip = L.marker(top.latlng, {
        interactive: true,
        zIndexOffset: 5000,
        icon: L.divIcon({
          className: "wf-pin-chip-wrap",
          iconSize: [34, 20],
          iconAnchor: [17, topAnchorY + 23],
          html: '<span class="wf-pin-chip">+' + hidden.length + '</span>'
        })
      });
      var items = hidden.map(function (e) {
        return '<div class="wf-pophint" data-pin="' + e.category + ':' + encodeURIComponent(e.markerKey) + '">' +
          esc(e.title) + ' <span class="muted">· ' + esc(e.kindLabel) + '</span></div>';
      }).join("");
      chip.bindPopup('<div class="wf-pop"><div class="wf-pop-body"><div class="muted">' +
        tr("map.pins_hidden") + '</div>' + items + '</div></div>');
      chip.on("popupopen", function () {
        var el = chip.getPopup().getElement();
        if (!el) {
          return;
        }
        el.querySelectorAll(".wf-pophint").forEach(function (row) {
          row.addEventListener("click", function () {
            var parts = row.getAttribute("data-pin").split(":");
            var target = (pinRegistry[parts[0]] || []).filter(function (e) {
              return e.markerKey === decodeURIComponent(parts[1]);
            })[0];
            map.closePopup();
            if (target) {
              focusMarker(target.marker);
            }
          });
        });
      });
      pinChipLayer.addLayer(chip);
    });
  }

  // renderReports builds the report cards below the map. Every report
  // with a position is clickable: it focuses the map on its pin and
  // opens the popup.
  function renderReports() {
    var container = document.getElementById("hw-reports");
    var countEl = document.getElementById("hw-report-count");
    container.textContent = "";
    if (countEl) { countEl.textContent = lastWeather.length ? "(" + lastWeather.length + ")" : ""; }
    if (!lastWeather.length) {
      container.appendChild(mk("p", "muted", tr("home.weather.none")));
      return;
    }
    var fk = forecastKey();
    lastWeather.forEach(function (r, i) {
      var item = mk("button", "hw-report");
      item.type = "button";
      item.id = "hw-report-" + i;
      item.dataset.via = r.via;
      item.appendChild(mk("span", "wi hw-icon " + condIcon(r.condition)));

      var body = mk("span", "hw-body");
      var head = mk("span", "hw-head");
      head.appendChild(mk("strong", null, r.name));
      head.appendChild(mk("span", "hw-provider", r.provider));
      body.appendChild(head);

      var meta = [];
      if (r.temperature_c != null) { meta.push(fmtNum(r.temperature_c) + "°C"); }
      if (r.humidity_pct != null) { meta.push(tr("map.hum") + " " + fmtNum(r.humidity_pct, 0) + "%"); }
      if (r.wind_speed_kmh != null) {
        var w = tr("map.wind") + " " + fmtNum(r.wind_speed_kmh) + " km/h";
        if (r.wind_direction_deg != null) { w += " @ " + fmtNum(r.wind_direction_deg, 0) + "°"; }
        meta.push(w);
      }
      if (r.pressure_hpa != null) { meta.push(fmtNum(r.pressure_hpa, 0) + " hPa"); }
      if (r.radiation_usv_h != null) { meta.push(fmtNum(r.radiation_usv_h, 2) + " µSv/h"); }
      if (r.radiation_cpm != null) { meta.push(fmtNum(r.radiation_cpm, 0) + " cpm"); }
      if (meta.length) { body.appendChild(mk("span", "hw-meta", meta.join(" · "))); }
      // APRS reports carry the delivery path as APRS-RF / APRS-IS chips
      // below the measurement row.
      if (r.via === "aprs") {
        var chips = aprsViaChips(r);
        if (chips) {
          var viaEl = mk("span", "hw-via-chips");
          viaEl.innerHTML = chips;
          body.appendChild(viaEl);
        }
      }

      var f = fk[r.provider + "\x00" + r.name];
      if (f && f.daily && f.daily.length) {
        var strip = mk("span", "hw-fcast");
        strip.title = tr("home.weather.forecast");
        f.daily.slice(0, 3).forEach(function (d) {
          var chip = mk("span", "hw-fday");
          chip.title = d.date || "";
          chip.appendChild(mk("span", "wi hw-fday-icon " + condIcon(d.condition)));
          chip.appendChild(mk("span", "hw-fday-t",
            d.temperature_max_c != null ? Math.round(d.temperature_max_c) + "°" : "—"));
          strip.appendChild(chip);
        });
        body.appendChild(strip);
      }

      item.appendChild(body);
      if (r.via === "aprs") {
        item.classList.add("hw-aprs");
      }
      // Every report whose pin sits on the map is clickable: it centers
      // the map on the pin and opens its popup. A positionless report has
      // nothing to center on — the card stays inert and says so.
      if (r.latitude && r.longitude && !(r.latitude === 0 && r.longitude === 0)) {
        item.title = trf("map.show_on_map", r.name);
        item.addEventListener("click", function () { focusStation(r); });
      } else {
        item.disabled = true;
        item.title = tr("map.no_position");
      }
      container.appendChild(item);
    });
  }

  // renderStations builds the radio-station cards below the map:
  // callsign, comment, speed/altitude and when the station was last
  // heard. Cards focus the map on the station pin, like the weather cards.
  function renderStations() {
    var container = document.getElementById("hw-stations");
    var countEl = document.getElementById("hw-station-count");
    if (!container) {
      return;
    }
    container.textContent = "";
    var visible = (lastStations || []).filter(function (st) {
      return st && st.position && !st.self;
    });
    if (countEl) {
      countEl.textContent = visible.length ? "(" + visible.length + ")" : "";
    }
    if (!visible.length) {
      container.appendChild(mk("p", "muted", tr("home.stations.none")));
      return;
    }
    visible.forEach(function (st) {
      var item = mk("button", "hw-report");
      item.type = "button";
      item.appendChild(mk("span", "hw-icon hw-sta", String(st.callsign || "?").slice(0, 4)));
      var body = mk("span", "hw-body");
      var head = mk("span", "hw-head");
      head.appendChild(mk("strong", null, st.callsign));
      if (st.comment) {
        head.appendChild(mk("span", "hw-provider", st.comment));
      }
      body.appendChild(head);
      var meta = [];
      if (st.speed_kmh > 0) {
        meta.push(tr("map.speed") + " " + fmtNum(st.speed_kmh, 0) + " km/h");
      }
      if (st.altitude_m != null) {
        meta.push(tr("map.alt") + " " + fmtNum(st.altitude_m, 0) + " m");
      }
      meta.push(tr("map.heard") + " " + fmtTime(st.last_heard_at));
      body.appendChild(mk("span", "hw-meta", meta.join(" · ")));
      item.appendChild(body);
      var call = st.callsign;
      item.addEventListener("click", function () {
        focusMarker(stationMarkers[String(call || "").toUpperCase()]);
      });
      container.appendChild(item);
    });
  }

  // renderAircraft builds the aircraft cards below the map: callsign,
  // speed, altitude, climb and when the plane was last seen.
  function renderAircraft() {
    var container = document.getElementById("hw-aircraft");
    var countEl = document.getElementById("hw-aircraft-count");
    if (!container) {
      return;
    }
    container.textContent = "";
    var visible = (lastAircraft || []).filter(function (a) {
      return a && a.latitude && a.longitude;
    });
    if (countEl) {
      countEl.textContent = visible.length ? "(" + visible.length + ")" : "";
    }
    if (!visible.length) {
      container.appendChild(mk("p", "muted", tr("home.aircraft.none")));
      return;
    }
    visible.forEach(function (a) {
      var item = mk("button", "hw-report");
      item.type = "button";
      item.appendChild(mk("span", "hw-icon hw-plane", "✈"));
      var body = mk("span", "hw-body");
      var head = mk("span", "hw-head");
      head.appendChild(mk("strong", null, a.callsign || a.icao24 || "?"));
      if (a.category) {
        head.appendChild(mk("span", "hw-provider", a.category));
      }
      body.appendChild(head);
      var meta = [];
      if (a.speed_kmh != null) {
        meta.push(tr("map.speed") + " " + fmtNum(a.speed_kmh, 0) + " km/h");
      }
      if (a.altitude_m != null) {
        meta.push(tr("map.alt") + " " + fmtNum(a.altitude_m, 0) + " m");
      }
      if (a.vertical_rate_m_s != null) {
        meta.push(tr("map.climb") + " " + fmtNum(a.vertical_rate_m_s, 1) + " m/s");
      }
      if (a.seen_at) {
        meta.push(tr("map.seen") + " " + fmtTime(new Date(a.seen_at * 1000).toISOString()));
      }
      body.appendChild(mk("span", "hw-meta", meta.join(" · ")));
      item.appendChild(body);
      item.addEventListener("click", function () {
        focusMarker(aircraftMarkers[keyAircraft(a)]);
      });
      container.appendChild(item);
    });
  }

  function refreshWeather() {
    fetch("/api/weather")
      .then(function (resp) { return resp.ok ? resp.json() : null; })
      .then(function (data) {
        if (!data) {
          return;
        }
        lastWeather = (data.reports || []).filter(function (r) {
          return isFresh(r.generated_at, MAX_AGE_WEATHER_MS);
        });
        lastForecasts = (data.forecasts || []).filter(function (f) {
          return isFresh(f.generated_at, MAX_AGE_FORECAST_MS);
        });
        renderReports();
        renderWeatherLayer();
        // Station popups embed weather blocks — rebuild them so new
        // observations show up without waiting for the station poll.
        refreshStations();
      })
      .catch(function () { /* transient — next poll retries */ });
  }

  // ---- aircraft layer (ADS-B): minute vector + 3-5 minute trail ----
  var lastAircraft = [];
  var aircraftMarkers = {};
  var AIRCRAFT_POLL_MS = 15 * 1000;

  // planeIcon renders one aircraft as a small hollow badge with the
  // track-rotated plane glyph. The whole aircraft layer stays neutral
  // gray so planes never compete with the alert colors: airborne targets
  // are a light blue-gray, grounded ones a darker gray. The badge is
  // centre-anchored (no pin tail) so the minute vector and the trail
  // start at the middle of the icon.
  function planeIcon(a) {
    var rot = a.track_deg != null ? a.track_deg : 0;
    return wfBadge({ color: aircraftColor(a), glyph: BADGE_GLYPHS.plane, rot: rot, hollow: true, size: 18, center: true });
  }

  // aircraftColor keeps planes a quiet gray in both themes; the light
  // map needs a darker tone or the hollow glyph washes out.
  function aircraftColor(a) {
    var light = document.documentElement.getAttribute("data-theme") === "light";
    if (a.on_ground) {
      return light ? "#455a64" : "#78909c";
    }
    return light ? "#546e7a" : "#b0bec5";
  }

  function aircraftPopup(a) {
    var color = a.on_ground ? "#607d8b" : "#90a4ae";
    var lines = [];
    if (a.altitude_m != null) { lines.push(tr("map.alt") + ": " + fmtNum(a.altitude_m, 0) + " m"); }
    if (a.speed_kmh != null) {
      var sp = tr("map.speed") + ": " + fmtNum(a.speed_kmh, 0) + " km/h";
      if (a.track_deg != null) { sp += " @ " + fmtNum(a.track_deg, 0) + "\u00b0"; }
      lines.push(sp);
    }
    if (a.vertical_rate_m_s != null) { lines.push(tr("map.climb") + ": " + fmtNum(a.vertical_rate_m_s, 1) + " m/s"); }
    if (a.category) { lines.push(tr("map.category") + ": " + esc(a.category)); }
    if (a.seen_at) {
      lines.push(tr("map.seen") + ": " + esc(fmtTime(new Date(a.seen_at * 1000).toISOString())));
    }
    return wfPopup({
      color: color,
      icon: BADGE_GLYPHS.plane,
      iconRot: a.track_deg != null ? a.track_deg : 0,
      title: esc(a.callsign || a.icao24),
      sub: String(a.icao24 || "").toUpperCase(),
      body: lines.join("<br>")
    });
  }

  function refreshAircraft() {
    fetch("/api/aircraft")
      .then(function (r) { return r.ok ? r.json() : null; })
      .then(function (data) {
        if (!aircraftLayer) {
          return;
        }
        aircraftLayer.clearLayers();
        pinRegistry.aircraft = [];
        lastAircraft = ((data && data.aircraft) || []).filter(function (a) {
          return isFreshUnix(a.seen_at, MAX_AGE_AIRCRAFT_MS);
        });
        lastAircraft.forEach(function (a) {
          if (!a.latitude || !a.longitude) {
            return;
          }
          var vecColor = aircraftColor(a);
          var marker = L.marker([a.latitude, a.longitude], { icon: planeIcon(a), riseOnHover: true });
          marker.bindTooltip(trf("map.aircraft.tip", a.callsign || a.icao24), { direction: "top" });
          marker.bindPopup(aircraftPopup(a));
          aircraftLayer.addLayer(marker);
          aircraftMarkers[keyAircraft(a)] = marker;
          registerPin("aircraft", {
            group: aircraftLayer,
            marker: marker,
            latlng: [a.latitude, a.longitude],
            markerKey: "A:" + (a.callsign || a.icao24 || ""),
            title: a.callsign || a.icao24,
            kindLabel: tr("map.layer.aircraft")
          });

          // The 3-5 minute trail: recent recorded positions as one line.
          var trail = [];
          (a.trail || []).forEach(function (tp) {
            if (tp && tp.latitude && tp.longitude) {
              trail.push([tp.latitude, tp.longitude]);
            }
          });
          if (trail.length > 1) {
            aircraftLayer.addLayer(L.polyline(trail, {
              color: vecColor, weight: 2, opacity: 0.6, interactive: false
            }));
          }

          // Minute vector: one minute of travel along the reported track,
          // clamped so slow movers stay readable and fast movers stay
          // on-screen (the same idea as the APRS heading vector).
          if (a.track_deg != null && a.speed_kmh > 0) {
            var vecKm = Math.min(Math.max(a.speed_kmh / 60, 0.5), 5);
            var head = destPoint(a.latitude, a.longitude, a.track_deg, vecKm);
            aircraftLayer.addLayer(L.polyline([[a.latitude, a.longitude], head], {
              color: vecColor, weight: 2.5, opacity: 0.7, interactive: false
            }));
            aircraftLayer.addLayer(L.marker(head, {
              interactive: false,
              icon: L.divIcon({
                className: "wf-track-arrow-wrap",
                iconSize: [10, 10],
                iconAnchor: [5, 5],
                html: '<span class="wf-track-arrow" style="transform:rotate(' + a.track_deg +
                  'deg);border-bottom-color:' + vecColor + '"></span>'
              })
            }));
          }
        });
        computeBounds();
        renderAircraft();
        reconcilePins();
      })
      .catch(function () { /* transient — next poll retries */ });
  }

  // keyAircraft derives the per-aircraft marker key from its identifiers.
  function keyAircraft(a) {
    return String(a.callsign || a.icao24 || "").toUpperCase();
  }

  // ---- air-quality station layer (GIOŚ official index) ----
  var AQ_POLL_MS = 5 * 60 * 1000;

  // GIOŚ air-quality index levels (0 = very good ... 5 = very bad).
  var AQ_COLORS = ["#2e7d32", "#7cb342", "#fbc02d", "#f57c00", "#d32f2f", "#8e1b1b"];

  function aqColor(level) {
    return level != null && level >= 0 && level < AQ_COLORS.length ? AQ_COLORS[level] : "#78909c";
  }

  function aqIcon(station) {
    return wfBadge({
      color: aqColor(station.index_level_id),
      glyph: BADGE_GLYPHS.wind
    });
  }

  function aqPopup(station) {
    var level = station.index_level_name || "";
    var lines = [];
    (station.pollutants || []).forEach(function (p) {
      if (p.level_name) {
        lines.push(esc(p.code) + ": " + esc(p.level_name));
      }
    });
    var body = lines.join("<br>");
    if (station.generated_at) {
      body += '<div class="wf-pop-time muted">' + tr("map.updated") + " " + esc(fmtTime(station.generated_at)) + '</div>';
    }
    return wfPopup({
      color: aqColor(station.index_level_id),
      icon: BADGE_GLYPHS.wind,
      title: esc(station.station_name),
      value: esc(level),
      body: body
    });
  }

  function refreshAirQuality() {
    fetch("/api/airquality")
      .then(function (r) { return r.ok ? r.json() : null; })
      .then(function (data) {
        if (!aqLayer) {
          return;
        }
        aqLayer.clearLayers();
        pinRegistry.airquality = [];
        ((data && data.stations) || []).filter(function (station) {
          return isFresh(station.generated_at, MAX_AGE_WEATHER_MS);
        }).forEach(function (station) {
          if (!station.latitude || !station.longitude) {
            return;
          }
          var marker = L.marker([station.latitude, station.longitude], {
            icon: aqIcon(station), riseOnHover: true
          });
          marker.bindTooltip(trf("map.airquality.tip", station.station_name), { direction: "top" });
          marker.bindPopup(aqPopup(station));
          aqLayer.addLayer(marker);
          registerPin("airquality", {
            group: aqLayer,
            marker: marker,
            latlng: [station.latitude, station.longitude],
            markerKey: "Q:" + station.station_code,
            title: station.station_name,
            kindLabel: tr("map.layer.airquality")
          });
        });
        reconcilePins();
      })
      .catch(function () { /* transient — next poll retries */ });
  }

  // ---- user location (like the Google Maps blue dot) ----
  var userMarker = null;
  var userAccCircle = null;

  // Unified map controls: one vertical stack at the top-right — layer
  // toggles on top (one icon button per layer, active layers light up in
  // their own color), then a divider, then the navigation actions (fit
  // view, my location). Every button is the same 32px square with the
  // same border and hover treatment, so the stack reads as one control;
  // the Leaflet zoom control stays untouched at the top-left.
  var MAP_CTRL_ICONS = {
    hazards: '<path d="M12 3l9 16H3z"/><path d="M12 10v4"/><path d="M12 17h.01"/>',
    areas: '<path d="M12 3l8 6-3 10H7L4 9z"/>',
    weather: '<path d="M18 10h-1.26A8 8 0 1 0 9 20h9a5 5 0 0 0 0-10z"/>',
    radar: '<circle cx="12" cy="12" r="8"/><path d="M12 12V4"/><path d="M12 12l6-3.5"/>',
    airquality: '<path d="M3 8h9a3 3 0 1 0-3-3"/><path d="M3 12h13a3 3 0 1 1-3 3"/><path d="M3 16h7a2 2 0 1 1-2 2"/>',
    aircraft: '<path d="M22 2L11 13"/><path d="M22 2l-7 20-4-9-9-4z"/>'
  };
  var MAP_CTRL_COLORS = {
    hazards: "#d32f2f",
    areas: "#ef6c00",
    stations: "#1565c0",
    meshtastic: "#8e24aa",
    weather: "#00897b",
    radar: "#00bcd4",
    airquality: "#43a047",
    aircraft: "#90a4ae"
  };

  // svgBtn builds one uniform 32px icon button.
  function svgBtn(cls, inner, title) {
    var btn = L.DomUtil.create("button", cls);
    btn.type = "button";
    btn.title = title;
    btn.setAttribute("aria-label", title);
    btn.innerHTML = '<svg viewBox="0 0 24 24" width="17" height="17" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">' + inner + '</svg>';
    L.DomEvent.disableClickPropagation(btn);
    L.DomEvent.disableScrollPropagation(btn);
    return btn;
  }

  // svgBtnFilled builds a legend button carrying a FILLED admin-menu
  // icon (16-grid path, the exact shapes of the sidebar and the pins).
  function svgBtnFilled(cls, pathD, title) {
    var btn = L.DomUtil.create("button", cls);
    btn.type = "button";
    btn.title = title;
    btn.setAttribute("aria-label", title);
    btn.innerHTML = '<svg viewBox="0 0 16 16" width="17" height="17" fill="currentColor" aria-hidden="true"><path d="' + pathD + '"/></svg>';
    L.DomEvent.disableClickPropagation(btn);
    L.DomEvent.disableScrollPropagation(btn);
    return btn;
  }

  // bindLocate wires the "my location" button: the browser permission
  // prompt only appears after the click (never on page load). On success
  // a blue dot + accuracy circle appear and the view centers on the user;
  // the button then recenters.
  function bindLocate(map, btn) {
    function denied() {
      btn.classList.add("wf-locate-denied");
      btn.title = tr("map.loc_unavailable");
      window.setTimeout(function () { btn.classList.remove("wf-locate-denied"); }, 2200);
    }

    L.DomEvent.on(btn, "click", function () {
      if (userMarker) {
        map.setView(userMarker.getLatLng(), Math.max(map.getZoom(), 13));
        return;
      }
      if (!navigator.geolocation) {
        denied();
        return;
      }
      navigator.geolocation.getCurrentPosition(function (pos) {
        var ll = [pos.coords.latitude, pos.coords.longitude];
        if (!userMarker) {
          userMarker = L.circleMarker(ll, {
            radius: 7, color: "#fff", weight: 2,
            fillColor: "#1a73e8", fillOpacity: 1
          }).addTo(map);
          userMarker.bindTooltip(tr("map.you_are_here"), { direction: "top" });
        } else {
          userMarker.setLatLng(ll);
        }
        if (pos.coords.accuracy > 0) {
          if (userAccCircle) { map.removeLayer(userAccCircle); }
          userAccCircle = L.circle(ll, {
            radius: pos.coords.accuracy,
            color: "#1a73e8", weight: 1, opacity: 0.4,
            fillColor: "#1a73e8", fillOpacity: 0.07, interactive: false
          }).addTo(map);
        }
        map.setView(ll, Math.max(map.getZoom(), 13));
        btn.classList.add("wf-locate-active");
        btn.title = tr("map.center_location");
      }, function () {
        denied();
      }, { enableHighAccuracy: false, timeout: 12000, maximumAge: 30000 });
    });
  }

  // Layer toggles: the overlay families can be switched independently so
  // the combined map stays readable. The order mirrors what this system
  // is about: hazards (the alerts) first, then the radio neighbourhood,
  // weather and radar, with aircraft traffic last.
  var radarOn = true;
  var LAYER_DEFS = [
    ["hazards", tr("map.layer.hazards"), function () { return hazardLayer; }],
    ["areas", tr("map.layer.areas"), function () { return areaLayer; }],
    ["stations", tr("map.layer.stations"), function () { return stationLayer; }],
    ["meshtastic", tr("map.layer.meshtastic"), function () { return meshLayer; }],
    ["weather", tr("map.layer.weather"), function () { return weatherLayer; }],
    ["radar", tr("map.layer.radar"), function () {
      radarOn = !radarOn;
      return radarLayer;
    }],
    ["airquality", tr("map.layer.airquality"), function () { return aqLayer; }],
    ["aircraft", tr("map.layer.aircraft"), function () { return aircraftLayer; }]
  ].filter(function (def) {
    if (def[0] === "stations") { return aprsStationsOn; }
    if (def[0] === "meshtastic") { return meshOn; }
    return true;
  });
  // Side-effect-free layer lookups: used to resolve a layer's toggle
  // button without flipping switches (the radar def[2] toggles state).
  var LAYER_GETTERS = {
    hazards: function () { return hazardLayer; },
    areas: function () { return areaLayer; },
    stations: function () { return stationLayer; },
    meshtastic: function () { return meshLayer; },
    weather: function () { return weatherLayer; },
    radar: function () { return radarLayer; },
    airquality: function () { return aqLayer; },
    aircraft: function () { return aircraftLayer; }
  };
  // Layer object -> its toggle button, so focusMarker can switch a
  // hidden layer back on when a card asks for one of its pins.
  var layerToBtn = {};

  function addMapControls(map) {
    var c = L.control({ position: "topright" });
    c.onAdd = function () {
      var box = L.DomUtil.create("div", "wf-map-ctl");

      LAYER_DEFS.forEach(function (def) {
        // The radar is an internet feature: no toggle in offline mode.
        if (OFFLINE && def[0] === "radar") {
          return;
        }
        // All layers on by default, except aircraft: planes are noisy on
        // the map, so they stay off until asked for.
        var on = def[0] !== "aircraft";
        // The radio layers carry the FILLED admin-menu icons (the same
        // shapes as the pins); everything else keeps the stroke set.
        var btn;
        if (def[0] === "stations") {
          btn = svgBtnFilled("wf-mc-btn" + (on ? " active" : ""), ADMIN_ICON_PATHS.aprs, def[1]);
        } else if (def[0] === "meshtastic") {
          btn = svgBtnFilled("wf-mc-btn" + (on ? " active" : ""), ADMIN_ICON_PATHS.mesh, def[1]);
        } else {
          btn = svgBtn("wf-mc-btn" + (on ? " active" : ""), MAP_CTRL_ICONS[def[0]], def[1]);
        }
        btn.style.setProperty("--wf-mc-hue", MAP_CTRL_COLORS[def[0]]);
        btn.setAttribute("aria-pressed", String(on));
        var layer0 = LAYER_GETTERS[def[0]]();
        if (layer0) { layerToBtn[layer0] = btn; }
        L.DomEvent.on(btn, "click", function () {
          var layer = def[2]();
          var nowOn = btn.classList.toggle("active");
          btn.setAttribute("aria-pressed", String(nowOn));
          if (!layer) { return; }
          if (nowOn) { map.addLayer(layer); } else { map.removeLayer(layer); }
          reconcilePins();
        });
        box.appendChild(btn);
      });

      box.appendChild(L.DomUtil.create("div", "wf-mc-sep"));

      // Fit view: the whole operational area + stations in one glance.
      var fit = svgBtn("wf-mc-btn",
        '<path d="M8 3H3v5"/><path d="M16 3h5v5"/><path d="M8 21H3v-5"/><path d="M16 21h5v-5"/>',
        tr("map.center"));
      L.DomEvent.on(fit, "click", fitToStations);
      box.appendChild(fit);

      // My location: blue dot, then re-centers.
      var loc = svgBtn("wf-mc-btn wf-mc-locate",
        '<circle cx="12" cy="12" r="3.2"/><path d="M12 2v3.5M12 18.5V22M2 12h3.5M18.5 12H22"/>',
        tr("map.show_location"));
      bindLocate(map, loc);
      box.appendChild(loc);

      return box;
    };
    c.addTo(map);
  }

  // Fit the view around the operational-area center, our locator, every
  // station and every geo-located hazard; runs after either layer refresh
  // so the union stays current.
  function computeBounds() {
    if (!map) {
      return;
    }
    var b = L.latLngBounds([[lat, lon], [ownLat, ownLon]]);
    var has = false;
    lastStations.forEach(function (s) {
      if (s && s.position && !s.self) {
        b.extend([s.position.latitude, s.position.longitude]);
        has = true;
      }
    });
    lastMeshNodes.forEach(function (n) {
      if (n && n.latitude && n.longitude) {
        b.extend([n.latitude, n.longitude]);
        has = true;
      }
    });
    lastHazards.forEach(function (e) {
      if (e && e.latitude && e.longitude) {
        b.extend([e.latitude, e.longitude]);
        has = true;
      }
    });
    lastWeather.forEach(function (r) {
      if (r && r.latitude && r.longitude && r.via !== "aprs") {
        b.extend([r.latitude, r.longitude]);
        has = true;
      }
    });
    // Aircraft count towards the view fit only when their layer is on.
    if (map.hasLayer(aircraftLayer)) {
      lastAircraft.forEach(function (a) {
        if (a && a.latitude && a.longitude) {
          b.extend([a.latitude, a.longitude]);
          has = true;
        }
      });
    }
    stationBounds = has ? b : null;
    if (!fittedOnce && has) {
      map.invalidateSize();
      if (map.getSize().x > 0) {
        fitToStations();
      }
    }
  }

  loadLibraries(function () {
    loadMapLibre(function () {
      loadMapLibreGlue(initMap);
    });
  });
})();

// Theme switch (dark by default, light on request): one icon button per
// page toggles data-theme on <html> and persists the choice.
(function () {
  "use strict";

  var THEME_KEY = "warnflux-theme";

  function apply(theme) {
    document.documentElement.setAttribute("data-theme", theme);
  }

  function initTheme() {
    var saved = null;
    try {
      saved = localStorage.getItem(THEME_KEY);
    } catch (e) { /* storage unavailable */ }
    apply(saved === "light" ? "light" : "dark");

    document.querySelectorAll(".theme-toggle").forEach(function (btn) {
      btn.addEventListener("click", function () {
        var next = document.documentElement.getAttribute("data-theme") === "light" ? "dark" : "light";
        apply(next);
        try {
          localStorage.setItem(THEME_KEY, next);
        } catch (e) { /* storage unavailable */ }
      });
    });
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", initTheme);
  } else {
    initTheme();
  }
})();

// One-time about popup: the config-driven system intro appears as a
// modal on the first visit (per browser) and stays dismissed afterwards
// via localStorage. The question-mark button in the top bar reopens it
// any time. The intro is rendered as a small markdown subset: headings,
// emphasis, lists, code and links (always opened in a new tab).
(function () {
  "use strict";

  function mdEscape(s) {
    var d = document.createElement("div");
    d.textContent = s == null ? "" : String(s);
    return d.innerHTML;
  }

  function mdInline(s) {
    var out = mdEscape(s);
    out = out.replace(/`([^`\n]+)`/g, "<code>$1</code>");
    out = out.replace(/\*\*([^*]+)\*\*/g, "<strong>$1</strong>");
    out = out.replace(/\*([^*]+)\*/g, "<em>$1</em>");
    out = out.replace(/\[([^\]]+)\]\((https?:\/\/[^)\s]+)\)/g,
      '<a href="$2" target="_blank" rel="noopener noreferrer">$1</a>');
    return out;
  }

  function renderMarkdown(src) {
    var lines = String(src == null ? "" : src).split(/\r?\n/);
    var html = [];
    var para = [];
    var codeBuf = null;

    function flushPara() {
      if (para.length) {
        html.push("<p>" + para.join("<br>") + "</p>");
        para = [];
      }
    }

    for (var i = 0; i < lines.length; i++) {
      var line = lines[i];
      if (/^\s*```/.test(line)) {
        flushPara();
        if (codeBuf === null) {
          codeBuf = [];
        } else {
          html.push("<pre><code>" + mdEscape(codeBuf.join("\n")) + "</code></pre>");
          codeBuf = null;
        }
        continue;
      }
      if (codeBuf !== null) {
        codeBuf.push(line);
        continue;
      }
      var h = /^(#{1,4})\s+(.*)$/.exec(line);
      if (h) {
        flushPara();
        html.push("<h4>" + mdInline(h[2]) + "</h4>");
        continue;
      }
      var li = /^\s*[-*]\s+(.*)$/.exec(line);
      if (li) {
        flushPara();
        var items = [];
        while (li) {
          items.push("<li>" + mdInline(li[1]) + "</li>");
          i++;
          li = i < lines.length ? /^\s*[-*]\s+(.*)$/.exec(lines[i]) : null;
        }
        i--;
        html.push("<ul>" + items.join("") + "</ul>");
        continue;
      }
      if (line.trim() === "") {
        flushPara();
        continue;
      }
      para.push(mdInline(line));
    }
    flushPara();
    return html.join("\n");
  }

  function initAboutPopup() {
    var dialog = document.getElementById("about-dialog");
    if (!dialog) {
      return;
    }
    var box = dialog.querySelector(".about-dialog-text");

    // Render the configured intro once, from its text form (raw HTML in
    // the config is neutralized by the escape-first markdown pass).
    function renderOnce() {
      if (!box || box.dataset.md) {
        return;
      }
      var src = box.textContent;
      box.dataset.md = "1";
      box.textContent = "";
      box.innerHTML = renderMarkdown(src);
    }

    var seen = false;
    try { seen = localStorage.getItem("warnflux-about-seen") === "1"; } catch (e) { /* storage unavailable */ }
    var close = function () {
      try { localStorage.setItem("warnflux-about-seen", "1"); } catch (e) { /* storage unavailable */ }
      dialog.close();
    };
    var ok = dialog.querySelector(".about-ok");
    if (ok) { ok.addEventListener("click", close); }
    var x = dialog.querySelector(".about-close");
    if (x) { x.addEventListener("click", close); }
    dialog.addEventListener("click", function (e) { if (e.target === dialog) { close(); } });
    dialog.addEventListener("cancel", function (e) { e.preventDefault(); close(); });

    // The question-mark button in the top bar reopens the popup.
    var help = document.getElementById("about-help");
    if (help) {
      help.addEventListener("click", function () {
        renderOnce();
        if (!dialog.open) { dialog.showModal(); }
      });
    }

    renderOnce();
    if (!seen) { dialog.showModal(); }
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", initAboutPopup);
  } else {
    initAboutPopup();
  }
})();

// Compose page: optional map picker for the event location.
// A click drops the APRS warning marker (draggable); the lat/lon inputs
// stay in sync and the "Clear location" button removes it.
(function () {
  "use strict";

  var mapEl = document.getElementById("compose-map");
  if (!mapEl) {
    return;
  }
  var latInput = document.getElementById("compose-lat");
  var lonInput = document.getElementById("compose-lon");
  var clearBtn = document.getElementById("compose-loc-clear");

  var centerLat = parseFloat(mapEl.getAttribute("data-lat"));
  var centerLon = parseFloat(mapEl.getAttribute("data-lon"));
  var center = (centerLat && centerLon) ? [centerLat, centerLon] : [50.0, 20.0];

  var map = null;
  var marker = null;

  // The picker marker is the APRS emergency symbol (alternate table "!"),
  // the same icon the public map uses for composed events.
  function warningIcon() {
    return L.divIcon({
      className: "aprs-sym",
      iconSize: [96, 44],
      iconAnchor: [48, 14],
      html: '<span class="aprs-sym-wrap">' +
        '<span class="aprs-sym-img" style="background-image:url(\'/static/aprs-symbols/aprs-symbols-24-1@2x.png\');background-position:-0px -0px"></span>' +
        '</span>'
    });
  }

  function syncInputs() {
    var p = marker.getLatLng();
    latInput.value = p.lat.toFixed(5);
    lonInput.value = p.lng.toFixed(5);
  }

  function dropMarker(latlng) {
    if (!marker) {
      marker = L.marker(latlng, { icon: warningIcon(), draggable: true }).addTo(map);
      marker.on("dragend", syncInputs);
    } else {
      marker.setLatLng(latlng);
    }
    syncInputs();
  }

  if (clearBtn) {
    clearBtn.addEventListener("click", function () {
      if (marker && map) {
        map.removeLayer(marker);
        marker = null;
      }
      latInput.value = "";
      lonInput.value = "";
    });
  }

  var initialized = false;
  function initMap() {
    if (initialized || !window.L) {
      return;
    }
    initialized = true;
    map = L.map(mapEl, { attributionControl: false }).setView(center, Math.max(11, wfMapMinZoom()));
    wfApplyMapLimits(map);
    var pickerBase = L.tileLayer(wfTileURL(), wfTileLayerOpts()).addTo(map);
    // Offline: stretch the deepest local tiles past the tree's limit.
    clampNativeZoom(pickerBase);
    var attribEl = document.getElementById("compose-map-attrib");
    if (attribEl) {
      attribEl.innerHTML = wfMapAttrib();
    }
    map.on("click", function (e) { dropMarker(e.latlng); });

    // Edit flow: an existing location prefills the marker.
    var lat = parseFloat(latInput.value);
    var lon = parseFloat(lonInput.value);
    if (!isNaN(lat) && !isNaN(lon)) {
      dropMarker([lat, lon]);
      map.setView([lat, lon], 13);
    }
  }

  // Leaflet inside a display:none container computes a 0x0 size and the
  // tiles stay misaligned forever. The form panel starts folded, so build
  // the map on first reveal instead (the edit flow pre-opens the panel
  // and initializes immediately).
  var panel = document.getElementById("compose-panel");
  if (panel && panel.hidden) {
    var panelObserver = new MutationObserver(function () {
      if (panel.hidden) {
        return;
      }
      panelObserver.disconnect();
      wfLoadLeaflet(initMap);
    });
    panelObserver.observe(panel, { attributes: true, attributeFilter: ["hidden"] });
  } else {
    wfLoadLeaflet(initMap);
  }
})();

// Application drawer: collapses to an icon rail on desktop (persisted),
// overlays the content on narrow screens.
(function () {
  "use strict";

  var toggle = document.getElementById("drawer-toggle");
  if (!toggle) {
    return;
  }
  var body = document.body;

  if (localStorage.getItem("wf-drawer") === "collapsed") {
    body.classList.add("drawer-collapsed");
  }

  toggle.addEventListener("click", function () {
    if (window.innerWidth <= 860) {
      body.classList.toggle("drawer-open");
      return;
    }
    body.classList.toggle("drawer-collapsed");
    localStorage.setItem(
      "wf-drawer",
      body.classList.contains("drawer-collapsed") ? "collapsed" : "open"
    );
  });
})();

// User menu: the avatar in the top-right opens a dropdown with account
// and sign-out actions. Closes on outside click and Escape.
(function () {
  "use strict";

  var menu = document.querySelector(".user-menu");
  var btn = document.getElementById("user-menu-btn");
  var panel = document.getElementById("user-menu-panel");
  if (!menu || !btn || !panel) {
    return;
  }

  function setOpen(open) {
    panel.hidden = !open;
    btn.setAttribute("aria-expanded", String(open));
    menu.setAttribute("data-open", String(open));
  }

  btn.addEventListener("click", function (e) {
    e.stopPropagation();
    setOpen(panel.hidden);
  });

  document.addEventListener("click", function (e) {
    if (!panel.hidden && !menu.contains(e.target)) {
      setOpen(false);
    }
  });

  document.addEventListener("keydown", function (e) {
    if (e.key === "Escape" && !panel.hidden) {
      setOpen(false);
      btn.focus();
    }
  });
})();

// Admin pages with a tab strip (e.g. /traffic): switch panels.
(function () {
  "use strict";

  function initPageTabs() {
    var tabs = document.querySelectorAll(".page-tab[data-tab]");
    if (tabs.length === 0) {
      return;
    }
    tabs.forEach(function (tab) {
      tab.addEventListener("click", function () {
        // Tabs act within their own group: the top-level strip of a
        // page toggles the direct child panels, a nested strip (e.g.
        // the traffic sub-tabs inside the Logs MQTT tab) toggles only
        // its own panels.
        var group = tab.closest(".page-tabs");
        var scope = group ? group.parentElement : document;
        var siblings = group ? group.querySelectorAll(".page-tab[data-tab]") : tabs;
        siblings.forEach(function (t) {
          var active = t === tab;
          t.classList.toggle("active", active);
          t.setAttribute("aria-selected", active ? "true" : "false");
        });
        scope.querySelectorAll(":scope > .page-panel[data-panel]").forEach(function (p) {
          var show = p.getAttribute("data-panel") === tab.getAttribute("data-tab");
          if (p.hidden !== !show) {
            p.hidden = !show;
            if (show) {
              // Panels with lazy content (e.g. the Leaflet map on /aprs)
              // size themselves on first show via this event.
              p.dispatchEvent(new CustomEvent("panel-shown"));
            }
          }
        });
      });
    });
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", initPageTabs);
  } else {
    initPageTabs();
  }
})();

// MQTT browser (second tab of /traffic): temporary subscription on one
// receiver, collected messages rendered as a table.
(function () {
  "use strict";

  var PAYLOAD_PREVIEW = 300;

  function initMQTTBrowse() {
    var form = document.getElementById("browse-form");
    if (!form) {
      return;
    }
    var statusEl = document.getElementById("browse-status");
    var results = document.getElementById("browse-results");
    var rows = document.getElementById("browse-rows");

    function cell(text, cls) {
      var td = document.createElement("td");
      td.textContent = text;
      if (cls) {
        td.className = cls;
      }
      return td;
    }

    function payloadCell(payload) {
      var td = document.createElement("td");
      td.className = "browse-payload";
      var pre = document.createElement("pre");
      pre.textContent = payload.length > PAYLOAD_PREVIEW
        ? payload.slice(0, PAYLOAD_PREVIEW) + "…"
        : payload;
      if (payload) {
        pre.title = payload;
      }
      td.appendChild(pre);
      return td;
    }

    function render(data) {
      if (!data) {
        statusEl.textContent = tr("traffic.browse_empty");
        return;
      }
      if (data.error) {
        statusEl.textContent = trf("traffic.browse_error", data.error);
        return;
      }
      var entries = data.entries || [];
      rows.textContent = "";
      entries.forEach(function (e) {
        // The row is named "row", never "tr": a local named tr would shadow
        // the tr() translation helper and throw on the first cell.
        var row = document.createElement("tr");
        row.appendChild(cell(e.topic, "mono"));
        row.appendChild(cell(String(e.qos)));
        row.appendChild(cell(e.retained ? tr("common.yes") : tr("common.no"), e.retained ? "browse-ret" : ""));
        row.appendChild(cell(e.size + " B"));
        row.appendChild(payloadCell(e.payload || ""));
        rows.appendChild(row);
      });
      results.hidden = false;
      statusEl.textContent = trf("traffic.messages_count", entries.length) + " · " +
        new Date().toLocaleTimeString();
    }

    form.addEventListener("submit", function (ev) {
      ev.preventDefault();
      var receiver = document.getElementById("browse-receiver").value;
      var topic = document.getElementById("browse-topic").value.trim();
      var windowSecs = document.getElementById("browse-window").value;
      if (!topic) {
        return;
      }
      statusEl.hidden = false;
      statusEl.textContent = trf("traffic.subscribing", topic, windowSecs);
      var url = "/api/mqtt/browse?topic=" + encodeURIComponent(topic) +
        "&window=" + encodeURIComponent(windowSecs) +
        "&receiver=" + encodeURIComponent(receiver);
      fetch(url, {
        headers: { "Accept": "application/json" },
        credentials: "same-origin",
        cache: "no-store"
      })
        .then(function (res) {
          return res.json().catch(function () { return null; });
        })
        .then(render)
        .catch(function () {
          statusEl.textContent = tr("traffic.browse_failed");
        });
    });
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", initMQTTBrowse);
  } else {
    initMQTTBrowse();
  }
})();

// Users page: edit a user in a modal dialog instead of the page-top form.
(function () {
  "use strict";

  function initUserEditDialog() {
    var dialog = document.getElementById("user-edit-dialog");
    if (!dialog) {
      return;
    }
    // Server-rendered opens (?edit=<id>, failed submits) use the bare
    // open attribute; upgrade them to a real modal with a backdrop.
    if (dialog.hasAttribute("open")) {
      dialog.removeAttribute("open");
      if (typeof dialog.showModal === "function") {
        dialog.showModal();
      }
    }
    var field = function (id) { return document.getElementById(id); };

    function openDialog(mode) {
      var err = dialog.querySelector(".login-error");
      if (err) {
        err.remove();
      }
      var title = document.getElementById("user-edit-title");
      if (title) {
        title.textContent = tr(mode === "edit" ? "users.edit_title" : "users.add_title");
      }
      var password = field("user-edit-password");
      if (password) {
        password.placeholder = mode === "edit"
          ? "new password (optional)"
          : "password (required for member/emcom)";
      }
      if (typeof dialog.showModal === "function") {
        dialog.showModal();
      } else {
        dialog.setAttribute("open", "");
      }
    }

    // Edit prefills server-side (?edit=<id> renders the dialog open with
    // the user's data and checked preference boxes); the Add button just
    // opens the empty dialog.
    var add = document.getElementById("user-add-btn");
    if (add) {
      add.addEventListener("click", function () {
        field("user-edit-id").value = "0";
        field("user-edit-username").value = "";
        field("user-edit-phone").value = "";
        field("user-edit-email").value = "";
        field("user-edit-discord").value = "";
        field("user-edit-role").value = "";
        field("user-edit-aprs").value = "";
        field("user-edit-password").value = "";
        // A fresh add starts with no memberships and every channel on
        // (opt-out is the exceptional state). The checkbox rows are
        // rendered unchecked, so flip the channels back on explicitly.
        dialog.querySelectorAll("input[name='channels']").forEach(function (c) {
          c.checked = true;
        });
        openDialog("add");
      });
    }

    var cancel = document.getElementById("user-edit-cancel");
    if (cancel) {
      cancel.addEventListener("click", function () { dialog.close(); });
    }
    // Click on the backdrop closes the dialog.
    dialog.addEventListener("click", function (ev) {
      if (ev.target === dialog) {
        dialog.close();
      }
    });
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", initUserEditDialog);
  } else {
    initUserEditDialog();
  }
})();

// Audit log page: incremental feed of user actions, newest at the bottom.
(function () {
  "use strict";

  var AUDIT_POLL_MS = 2000;
  var MAX_AUDIT_NODES = 500;

  function pad2(n) {
    return n < 10 ? "0" + n : "" + n;
  }

  function lineFor(entry) {
    var t = new Date(entry.at);
    var when = isNaN(t.getTime())
      ? entry.at
      : pad2(t.getHours()) + ":" + pad2(t.getMinutes()) + ":" + pad2(t.getSeconds());
    var cls = "au-" + (entry.action || "").replace(/[^a-z0-9-]/g, "-");
    var text = when + "  [" + entry.user + "] " + entry.action +
      (entry.detail ? "  " + entry.detail : "");
    return { cls: cls, text: text };
  }

  function initAudit() {
    var viewer = document.getElementById("audit-viewer");
    if (!viewer) {
      return;
    }
    var after = parseInt(viewer.getAttribute("data-after"), 10) || 0;

    function poll() {
      // The logs page hosts three tabs; only the visible panel polls.
      var panel = viewer.closest(".page-panel");
      if (panel && panel.hidden) {
        return;
      }
      fetch("/partials/audit?after=" + after, {
        headers: { "Accept": "application/json" },
        credentials: "same-origin",
        cache: "no-store"
      })
        .then(function (res) {
          if (res.status === 401) {
            window.location.href = "/login";
            return null;
          }
          if (!res.ok) {
            return null;
          }
          return res.json();
        })
        .then(function (data) {
          if (!data || !data.entries || data.entries.length === 0) {
            return;
          }
          var frag = document.createDocumentFragment();
          data.entries.forEach(function (entry) {
            var line = lineFor(entry);
            var div = document.createElement("div");
            div.className = "log-line " + line.cls;
            div.textContent = line.text;
            frag.appendChild(div);
            after = entry.seq;
          });
          viewer.appendChild(frag);
          while (viewer.childNodes.length > MAX_AUDIT_NODES) {
            viewer.removeChild(viewer.firstChild);
          }
          viewer.scrollTop = viewer.scrollHeight;
        })
        .catch(function () {});
    }

    poll();
    setInterval(poll, AUDIT_POLL_MS);
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", initAudit);
  } else {
    initAudit();
  }
})();

// Home page: clicking an active-hazard card opens a detail popup with
// every available field — the same set the map pins expose, plus the
// card-only metadata (event, areas, status, urgency, certainty).
(function () {
  "use strict";

  var HZ_SEV_COLORS = {
    extreme: "#c62828",
    severe: "#f4511e",
    moderate: "#ff9800",
    minor: "#ffd54f",
    informational: "#90a4ae",
    unknown: "#64748b"
  };

  var WARNING_GLYPH = '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 3l9 16H3z"/><path d="M12 10v4"/><path d="M12 17h.01"/></svg>';

  function hzEsc(s) {
    var d = document.createElement("div");
    d.textContent = s == null ? "" : String(s);
    return d.innerHTML;
  }

  function hzDate(v) {
    if (!v) { return ""; }
    var t = new Date(v);
    if (isNaN(t.getTime())) { return v; }
    function pad2(n) { return n < 10 ? "0" + n : "" + n; }
    return t.getFullYear() + "-" + pad2(t.getMonth() + 1) + "-" + pad2(t.getDate()) +
      " " + pad2(t.getHours()) + ":" + pad2(t.getMinutes());
  }

  // hzData reads the hazard JSON embedded in the (polled) alerts fragment
  // at click time, so refreshes are always picked up. Any page that lists
  // messages can embed its own blob (class wf-hazard-data) — the compose
  // panel does — and keys missing from every blob are fetched from
  // /api/hazard/<key> instead.
  function hzData() {
    var map = {};
    var nodes = document.querySelectorAll("script.wf-hazard-data, #home-hazards-data");
    for (var i = 0; i < nodes.length; i++) {
      try {
        (JSON.parse(nodes[i].textContent) || []).forEach(function (h) {
          if (h && h.event_key) { map[h.event_key] = h; }
        });
      } catch (e) { /* one broken blob must not hide the others */ }
    }
    return map;
  }

  // hzFetch loads one hazard (active, compose tombstone or ended) from
  // the server so a click always lands on the full detail payload.
  function hzFetch(key, cb) {
    fetch("/api/hazard/" + encodeURIComponent(key), {
      headers: { "Accept": "application/json" },
      cache: "no-store"
    })
      .then(function (res) { return res.ok ? res.json() : null; })
      .then(function (data) { cb(data && data.event_key ? data : null); })
      .catch(function () { cb(null); });
  }

  function hzRow(label, value) {
    if (!value) { return ""; }
    return '<div class="hz-row">' +
      (label ? '<span class="hz-label">' + hzEsc(label) + "</span>" : "") +
      "<span>" + hzEsc(value) + "</span></div>";
  }

  function hzBlock(title, text) {
    if (!text) { return ""; }
    return '<div class="hz-block"><div class="hz-block-title">' + hzEsc(title) +
      '</div><div class="hz-desc">' + hzEsc(text).replace(/\n/g, "<br>") + "</div></div>";
  }

  function hzRender(h) {
    var html = '<div class="wf-pop">';
    html += '<div class="wf-pop-head" style="--wf-pop-c:' +
      (HZ_SEV_COLORS[h.severity] || HZ_SEV_COLORS.unknown) + '">';
    html += '<span class="wf-pop-ico">' + WARNING_GLYPH + "</span>";
    html += '<span class="wf-pop-t" id="hz-title"><strong>' + hzEsc(h.headline || h.event) + "</strong>";
    if (h.source) {
      html += '<span class="wf-pop-sub">' + tr("warnings.source") + " " + hzEsc(h.source) + "</span>";
    }
    html += "</span>";
    if (h.severity) {
      html += '<span class="wf-pop-val">' + hzEsc(sevLabel(h.severity)) + "</span>";
    }
    html += '</div><div class="wf-pop-body hz-body">';
    if (h.status === "expired" || h.status === "cancelled") {
      html += '<div class="hz-ended">' +
        hzEsc(h.status === "cancelled" ? tr("popup.cancelled_note") : tr("popup.expired_note")) +
        "</div>";
    }
    html += hzRow(tr("popup.message_id"), h.msg_id);
    html += hzRow(tr("popup.event"), h.event);
    html += hzRow(tr("popup.status"), h.status);
    html += hzRow(tr("popup.urgency"), h.urgency);
    html += hzRow(tr("popup.certainty"), h.certainty);
    html += hzRow(tr("popup.areas"), h.areas);
    if (h.latitude != null && h.longitude != null) {
      html += hzRow(tr("popup.location"), Number(h.latitude).toFixed(5) + ", " + Number(h.longitude).toFixed(5));
    }
    // The map rides directly behind the fields: a long description would
    // otherwise push the location far below the fold.
    if (h.latitude != null && h.longitude != null) {
      html += '<div class="hz-mini-head">' + hzEsc(tr("popup.map")) + "</div>";
      html += '<div class="hz-mini" id="hz-mini-map"></div>';
      html += '<div class="hz-mini-attrib" id="hz-mini-attrib"></div>';
      // Pages without a big map (the compose panel) have no place to
      // switch to: the row is hidden unless the map hook exists — also
      // when the hook is armed a moment after the popup opened (deep
      // links render as soon as the payload lands).
      html += '<div class="hz-actions-row" data-map-row hidden><button type="button" class="hz-map-btn" data-hz-map="' + hzEsc(h.event_key) + '">' + tr("popup.show_map") + "</button></div>";
    }
    var times = [];
    if (h.effective_at) { times.push(tr("map.from") + " " + hzDate(h.effective_at)); }
    if (h.expires_at) { times.push(tr("popup.valid_until") + " " + hzDate(h.expires_at)); }
    if (h.updated_at) { times.push(tr("popup.updated") + " " + hzDate(h.updated_at)); }
    if (times.length) {
      html += '<div class="hz-times muted">' + times.map(hzEsc).join(" · ") + "</div>";
    }
    html += hzBlock(tr("popup.description"), h.description);
    html += hzBlock(tr("popup.instruction"), h.instruction);
    html += "</div></div>";
    return html;
  }

  // hzMiniMap draws the alert's own small map inside the popup (the same
  // tiles, marker and attribution as the big admin maps). It runs after
  // the dialog is visible: Leaflet cannot measure a hidden container.
  function hzMiniMap(h) {
    var el = document.getElementById("hz-mini-map");
    if (!el || h.latitude == null || h.longitude == null) { return; }
    var lat = Number(h.latitude), lon = Number(h.longitude);
    if (isNaN(lat) || isNaN(lon)) { return; }
    wfLoadLeaflet(function () {
      if (!window.L || !document.body.contains(el)) { return; }
      var map = L.map(el, { attributionControl: false, scrollWheelZoom: false }).setView([lat, lon], 13);
      wfApplyMapLimits(map);
      var base = L.tileLayer(wfTileURL(), wfTileLayerOpts()).addTo(map);
      clampNativeZoom(base);
      var attrib = document.getElementById("hz-mini-attrib");
      if (attrib) { attrib.innerHTML = wfMapAttrib(); }
      L.marker([lat, lon], {
        icon: L.divIcon({
          className: "hz-mini-pin",
          iconSize: [26, 26],
          iconAnchor: [13, 13],
          html: '<span class="hz-mini-dot" style="background:' +
            (HZ_SEV_COLORS[h.severity] || HZ_SEV_COLORS.unknown) + '"></span>'
        })
      }).addTo(map);
      window.setTimeout(function () { map.invalidateSize(); }, 60);
    });
  }

  function initHazardModal() {
    var dialog = document.getElementById("hz-dialog");
    if (!dialog) { return; }
    var content = document.getElementById("hz-content");
    var closeBtn = document.getElementById("hz-close");

    function showModal() {
      if (typeof dialog.showModal === "function") {
        if (!dialog.open) { dialog.showModal(); }
      } else {
        dialog.setAttribute("open", "");
      }
    }

    // syncMapButton reveals the map shortcut only where a big map can
    // take over the view.
    function syncMapButton() {
      var row = content.querySelector("[data-map-row]");
      if (!row) { return; }
      row.hidden = typeof window.__wfShowHazard !== "function";
    }

    function render(data) {
      content.innerHTML = hzRender(data);
      syncMapButton();
      showModal();
      hzMiniMap(data);
      window.setTimeout(syncMapButton, 1200);
    }

    function openKey(key) {
      var data = hzData()[key];
      if (!data) { return false; }
      render(data);
      // Highlight the matching card (deep links land on the list).
      var cards = document.querySelectorAll(".hazard-click");
      for (var i = 0; i < cards.length; i++) {
        if (cards[i].getAttribute("data-key") === key) {
          var cardEl = cards[i];
          cardEl.scrollIntoView({ block: "center" });
          cardEl.classList.add("hz-flash");
          window.setTimeout(function () {
            cardEl.classList.remove("hz-flash");
          }, 2400);
          break;
        }
      }
      return true;
    }

    // Deep link: /message/<event-key> opens this hazard's popup. The
    // hazard data lands with the 5 s poll, so retry briefly — and when
    // it already ended (expired/cancelled), the hazard API still serves
    // it so the mail link shows WHAT the message was about, with the
    // ended note on top.
    var deepLink = /^\/message\/(.+)$/.exec(wfLocalPath(window.location.pathname));
    if (deepLink) {
      var key = decodeURIComponent(deepLink[1]);
      var tries = 0;
      (function waitOpen() {
        tries++;
        if (openKey(key)) { return; }
        hzFetch(key, function (data) {
          if (data) { render(data); return; }
          if (tries < 8) {
            window.setTimeout(waitOpen, 2500);
          } else {
            content.innerHTML = '<div class="hz-body"><p class="muted">' + tr("popup.not_found") + "</p></div>";
            showModal();
          }
        });
      })();
    }

    // "Show on map" button inside the popup: switch to the map tab and
    // open the hazard's marker.
    if (content) {
      content.addEventListener("click", function (e) {
        var btn = e.target && e.target.closest ? e.target.closest(".hz-map-btn") : null;
        if (!btn) { return; }
        if (window.__wfShowHazard) {
          window.__wfShowHazard(btn.getAttribute("data-hz-map"));
        }
        dialog.close();
      });
    }

    // EMCOM readiness info icon on the public page: opens the shared
    // readiness-levels legend in the same dialog (the hidden template
    // arrives with the 5 s poll, so the handler resolves it at click).
    document.addEventListener("click", function (e) {
      var btn = e.target && e.target.closest ? e.target.closest("[data-emcom-info]") : null;
      if (!btn || !content) { return; }
      var tpl = document.getElementById("emcom-info-tpl");
      if (!tpl) { return; }
      content.innerHTML = tpl.innerHTML;
      showModal();
    });

    document.addEventListener("click", function (e) {
      var card = e.target && e.target.closest ? e.target.closest(".hazard-click") : null;
      if (!card) { return; }
      // Rows also carry actions (edit, expire, maps): a click on one of
      // them belongs to that control, never to the detail popup.
      if (e.target.closest && e.target.closest("a, button, input, select, textarea, label, form")) { return; }
      var key = card.getAttribute("data-key");
      if (openKey(key)) { return; }
      content.innerHTML = '<div class="hz-body"><p class="muted">' + tr("popup.loading") + "</p></div>";
      showModal();
      hzFetch(key, function (data) {
        if (data) { render(data); return; }
        content.innerHTML = '<div class="hz-body"><p class="muted">' + tr("popup.not_found") + "</p></div>";
      });
    });

    document.addEventListener("keydown", function (e) {
      if (e.key !== "Enter" && e.key !== " ") { return; }
      if (e.target && (e.target.tagName === "BUTTON" || e.target.tagName === "A" ||
        e.target.tagName === "INPUT" || e.target.tagName === "TEXTAREA" || e.target.tagName === "SELECT")) {
        return;
      }
      var card = e.target && e.target.closest ? e.target.closest(".hazard-click") : null;
      if (card) {
        e.preventDefault();
        card.click();
      }
    });

    if (closeBtn) {
      closeBtn.addEventListener("click", function () { dialog.close(); });
    }
    // Click on the backdrop closes the popup.
    dialog.addEventListener("click", function (e) {
      if (e.target === dialog) { dialog.close(); }
    });
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", initHazardModal);
  } else {
    initHazardModal();
  }
})();

// Small interaction guards:
// - edit links pointing at the CURRENT url (e.g. clicking "Edit" for the
//   row that is already being edited) would be a no-op navigation; force
//   a reload instead so the form state refreshes;
// - forms carrying data-confirm-msg ask for confirmation before the
//   submit (the message is a data attribute, so names with quotes can
//   never break out of the script).
(function () {
  "use strict";
  document.addEventListener("click", function (e) {
    var a = e.target && e.target.closest ? e.target.closest("a[data-force-nav]") : null;
    if (!a) { return; }
    var href = a.getAttribute("href") || "";
    if (href === window.location.pathname + window.location.search) {
      e.preventDefault();
      window.location.reload();
    }
  });
  document.addEventListener("submit", function (e) {
    var form = e.target && e.target.closest ? e.target.closest("form[data-confirm-msg]") : null;
    if (!form) { return; }
    if (!window.confirm(form.getAttribute("data-confirm-msg"))) {
      e.preventDefault();
    }
  });
})();

// Admin Meshtastic page: poll the nodes-tab fragment while it is on screen.
(function () {
  "use strict";

  function pollMeshNodes() {
    var box = document.getElementById("mesh-nodes");
    if (!box) { return; }
    // Skip while the nodes tab panel is hidden.
    if (box.closest("[hidden]")) { return; }
    // Never replace the fragment while someone is typing in the send form.
    var active = document.activeElement;
    if (active && box.contains(active)) { return; }
    fetch("/partials/meshtastic", {
      headers: { "Accept": "text/html" },
      credentials: "same-origin",
      cache: "no-store"
    })
      .then(function (res) {
        if (res.status === 401) { window.location.href = "/login"; return null; }
        return res.ok ? res.text() : null;
      })
      .then(function (html) {
        if (html === null) { return; }
        var next = document.getElementById("mesh-nodes");
        // innerHTML keeps the #mesh-nodes wrapper (the fragment itself is
        // the inner content), so the poll and click handlers stay bound.
        if (next) { next.innerHTML = html; }
        // The fragment brings every node back: re-apply the listener's filter.
        if (window.WFApplyMeshNodeFilter) { window.WFApplyMeshNodeFilter(); }
      })
      .catch(function () { /* transient — next poll retries */ });
  }

  if (document.getElementById("mesh-nodes")) {
    window.setInterval(pollMeshNodes, 10000);
  }
})();

// Admin Meshtastic page: the heard-nodes filter (all nodes / pinned only).
// The table is REPLACED by the poll every 10 s, so the choice hides rows of
// whatever fragment is on screen instead of being baked into it — and the
// empty result says why, rather than looking like a broken table.
(function () {
  "use strict";

  function applyMeshNodeFilter() {
    var box = document.getElementById("mesh-nodes");
    var strip = document.getElementById("mesh-nodes-filter");
    if (!box || !strip) { return; }
    var tbody = box.querySelector("table.msgs-table tbody");
    if (!tbody) { return; }
    var filter = strip.getAttribute("data-active") || "all";
    var rows = tbody.querySelectorAll("tr");
    var shown = 0;
    for (var i = 0; i < rows.length; i++) {
      var row = rows[i];
      if (row.classList.contains("mesh-nodes-none")) { continue; }
      var hide = filter === "pinned" && !row.querySelector(".pin-star");
      row.style.display = hide ? "none" : "";
      if (!hide) { shown++; }
    }
    var note = tbody.querySelector("tr.mesh-nodes-none");
    if (filter === "pinned" && shown === 0) {
      if (!note) {
        note = document.createElement("tr");
        note.className = "mesh-nodes-none";
        var cell = document.createElement("td");
        cell.colSpan = 7;
        note.appendChild(cell);
        tbody.appendChild(note);
      }
      note.firstChild.className = "muted";
      note.firstChild.textContent = strip.getAttribute("data-lbl-none") || "";
    } else if (note) {
      note.parentNode.removeChild(note);
    }
  }

  var strip = document.getElementById("mesh-nodes-filter");
  if (strip) {
    // Pinned is the default view: the operators we serve, not the whole
    // neighbourhood. "All nodes" stays one click away.
    strip.setAttribute("data-active", "pinned");
    strip.querySelectorAll(".page-tab").forEach(function (b) {
      b.addEventListener("click", function () {
        strip.setAttribute("data-active", b.getAttribute("data-nodes") || "all");
        strip.querySelectorAll(".page-tab").forEach(function (t) {
          t.classList.toggle("active", t === b);
          t.setAttribute("aria-selected", t === b ? "true" : "false");
        });
        applyMeshNodeFilter();
      });
    });
    window.WFApplyMeshNodeFilter = applyMeshNodeFilter;
    // Apply the default before the first poll replaces the table.
    applyMeshNodeFilter();
  }
})();

// Clicking a heard-node row, a meshtastic direct-message row or an APRS
// message row prefills the send form and focuses the text field.
(function () {
  "use strict";

  // A prefill the operator cannot see is useless: the send form lives in the
  // Messages panel, while the clicked row may sit on another tab (the
  // Meshtastic nodes table and the APRS directory are on the map tab). The
  // panel is revealed first, exactly like the row's Message button does.
  function revealSend(form) {
    var panel = form.closest(".page-panel[data-panel]");
    if (!panel || !panel.hidden) { return; }
    var tab = document.querySelector('.page-tab[data-tab="' + panel.getAttribute("data-panel") + '"]');
    if (tab) { tab.click(); }
  }

  document.addEventListener("click", function (e) {
    var row = e.target && e.target.closest
      ? e.target.closest("tr.click-send[data-key]")
      : null;
    if (!row) { return; }
    // A row is clickable, but its own action buttons are not the row: copying
    // an id, opening a route probe (APRS or Meshtastic) or jumping to the send
    // form must never ALSO prefill that form — that used to switch the panel
    // away from the table the operator was working in, which read as "the trace
    // button does not work".
    if (e.target.closest("button.key-copy, .mc-chip[data-key], button.aprs-trace, button.mesh-trace, button.mesh-msg")) { return; }

    var aprs = document.querySelector("form.aprs-send");
    if (aprs) {
      var to = aprs.querySelector("input[name='to']");
      var aprsText = aprs.querySelector("input[name='text']");
      if (to && aprsText) {
        revealSend(aprs);
        to.value = row.getAttribute("data-key");
        aprsText.focus();
        aprsText.scrollIntoView({ block: "nearest" });
        return;
      }
    }

    var contact = null;
    var text = null;
    document.querySelectorAll("form.mesh-send").forEach(function (f) {
      var c = f.querySelector("input[name='contact']");
      if (c) {
        contact = c;
        text = f.querySelector("input[name='text']");
      }
    });
    if (!contact || !text) { return; }
    revealSend(contact.closest("form.mesh-send"));
    contact.value = row.getAttribute("data-key");
    contact.scrollIntoView({ block: "nearest" });
    text.focus();
  });
})();

// Copying a heard node's full public key: the clipboard button on the
// Meshtastic nodes table (and the badge chips on the home page) copy the
// full 64-hex key and flash it in place for a moment.
(function () {
  "use strict";

  function flashCopied(btn, key) {
    var el = btn.querySelector(".key-short") || btn.querySelector(".mc-chip-name");
    var original = el ? el.textContent : null;
    if (el) { el.textContent = key; }
    btn.classList.add("copied");
    window.setTimeout(function () {
      btn.classList.remove("copied");
      if (el && original != null) { el.textContent = original; }
    }, 2500);
  }

  document.addEventListener("click", function (e) {
    var btn = e.target && e.target.closest
      ? e.target.closest("button.key-copy, .mc-chip[data-key]")
      : null;
    if (!btn) { return; }
    e.stopPropagation();
    var key = btn.getAttribute("data-key");
    if (!key) { return; }
    if (navigator.clipboard && navigator.clipboard.writeText) {
      navigator.clipboard.writeText(key).then(function () { flashCopied(btn, key); })
        .catch(function () { flashCopied(btn, key); });
    } else {
      var ta = document.createElement("textarea");
      ta.value = key;
      ta.style.position = "fixed";
      ta.style.opacity = "0";
      document.body.appendChild(ta);
      ta.select();
      try { document.execCommand("copy"); } catch (err) { /* ignored */ }
      document.body.removeChild(ta);
      flashCopied(btn, key);
    }
  });
})();

// Live message lists: the APRS and Meshtastic message panels poll their
// server-rendered fragments and re-render only when the content changed,
// so the admin watches new traffic arrive without losing text selection
// or click targets in between polls.
(function () {
  "use strict";

  var MSGS_POLL_MS = 5000;

  function poll(id, url, tab) {
    var box = document.getElementById(id);
    if (!box) {
      return null;
    }
    var last = "";
    return function () {
      var q = new URLSearchParams(window.location.search);
      var params = new URLSearchParams();
      if (tab) {
        params.set("tab", tab);
      }
      if (q.get("dir")) {
        params.set("dir", q.get("dir"));
      }
      if (q.get("page")) {
        params.set("page", q.get("page"));
      }
      if (q.get("peer")) {
        params.set("peer", q.get("peer"));
      }
      fetch(url + "?" + params.toString(), {
        headers: { "Accept": "text/html" },
        credentials: "same-origin",
        cache: "no-store"
      })
        .then(function (res) {
          if (res.status === 401) {
            window.location.href = "/login";
            return null;
          }
          return res.ok ? res.text() : null;
        })
        .then(function (html) {
          if (html === null || html === last) {
            return;
          }
          last = html;
          var now = document.getElementById(id);
          if (!now) {
            return;
          }
          now.innerHTML = html;
          var total = now.querySelector("span[id$='-total']");
          var countEl = document.getElementById(id === "aprs-msgs" ? "aprs-msg-count" : "mesh-msg-count");
          if (countEl && total) {
            countEl.textContent = total.textContent ? "(" + total.textContent + ")" : "";
          }
        })
        .catch(function () { /* transient — next poll retries */ });
    };
  }

  var tickAprs = poll("aprs-msgs", "/partials/messages");
  if (tickAprs) {
    tickAprs();
    window.setInterval(tickAprs, MSGS_POLL_MS);
  }
  // The GSM page polls on its own (the response carries two boxes: the
  // modem state and the history), so it is not part of this helper.
  var tickMesh = poll("mesh-msgs", "/partials/meshtastic", "messages");
  if (tickMesh) {
    tickMesh();
    window.setInterval(tickMesh, MSGS_POLL_MS);
  }
})();

// Live character counters for the send forms: elements marked
// data-char-count="N" get a fixed N-character limit with a live
// counter. The matching counter lives in the element selected by
// data-char-out or the sibling .char-count. An SMS form adds
// data-char-septets: a text-mode message is measured in GSM-7 septets,
// where the extension-table characters cost two.
(function () {
  "use strict";
  var GSM7_EXTENDED = "^{}[]~|\\\u20ac";
  function septets(text) {
    return Array.from(text || "").reduce(function (n, ch) {
      return n + (GSM7_EXTENDED.indexOf(ch) === -1 ? 1 : 2);
    }, 0);
  }
  function update(el) {
    var lim = parseInt(el.getAttribute("data-char-count"), 10);
    if (!lim) { return; }
    var out = el.getAttribute("data-char-out")
      ? document.querySelector(el.getAttribute("data-char-out"))
      : el.nextElementSibling;
    if (!out || !out.classList.contains("char-count")) { return; }
    var used = el.hasAttribute("data-char-septets")
      ? septets(el.value)
      : Array.from(el.value || "").length;
    out.textContent = used + " / " + lim;
    out.classList.toggle("warn", used >= lim);
  }
  document.querySelectorAll("[data-char-count]").forEach(function (el) {
    el.addEventListener("input", function () { update(el); });
    update(el);
  });
})();

// Mass info composer: the message kind decides how much text may be written
// and which channels can carry it. A short notice is the classic
// radio-friendly broadcast that fits every surface; a long one is up to
// 1000 characters of markdown and goes out over e-mail and Discord only —
// the two channels that render it as composed. The budget and the allowed
// channels come from the markup (data-char-limits, data-kinds), so the
// server stays the single source of truth.
(function () {
  "use strict";
  var select = document.getElementById("mass-kind");
  if (!select) { return; }
  var box = document.getElementById("mass-message");
  var channels = Array.prototype.slice.call(
    document.querySelectorAll("#mass-channels .account-channel"));
  var mdHint = document.getElementById("mass-md-hint");
  var kindNote = document.getElementById("mass-kind-note");

  function limits() {
    var out = {};
    if (!box) { return out; }
    (box.getAttribute("data-char-limits") || "").split(/\s+/).forEach(function (pair) {
      var kv = pair.split(":");
      if (kv.length === 2) { out[kv[0]] = parseInt(kv[1], 10); }
    });
    return out;
  }

  function apply() {
    var mode = select.value;
    var budget = limits()[mode];
    if (box) {
      if (budget) {
        box.maxLength = budget;
        box.setAttribute("data-char-count", String(budget));
      }
      box.rows = mode === "long" ? 12 : 3;
      box.dispatchEvent(new Event("input"));
    }
    channels.forEach(function (label) {
      var kinds = (label.getAttribute("data-kinds") || "").split(/\s+/);
      var input = label.querySelector("input");
      var ok = kinds.indexOf(mode) !== -1;
      label.classList.toggle("mass-chan-off", !ok);
      if (input) {
        input.disabled = !ok;
        if (!ok) { input.checked = false; }
      }
    });
    if (mdHint) { mdHint.hidden = mode !== "long"; }
    if (kindNote) { kindNote.hidden = mode !== "long"; }
  }

  select.addEventListener("change", apply);
  apply();
})();

// Mass info broadcast: while the notice is delivered in the background the
// page polls the progress fragment (channels tick off, per-channel user
// counter), swapping the panel in place until the job reports done.
(function () {
  "use strict";
  var box = document.getElementById("mass-progress");
  if (!box) { return; }
  var job = box.getAttribute("data-job");
  if (!job) { return; }
  var submitBtn = document.querySelector("form.mass-form button[type=submit]");
  var timer = null;
  var POLL_MS = 500;

  function stop() {
    if (timer) { window.clearInterval(timer); timer = null; }
    if (submitBtn) { submitBtn.disabled = false; }
  }

  // A finished job renders the summary and needs no polling; a running one
  // blocks a second submit until it completes.
  if (box.getAttribute("data-done") === "1") { return; }
  if (submitBtn) { submitBtn.disabled = true; }

  function poll() {
    fetch("/mass/progress?job=" + encodeURIComponent(job), {
      headers: { "Accept": "text/html" },
      credentials: "same-origin",
      cache: "no-store"
    })
      .then(function (res) {
        if (res.status === 401) { window.location.href = "/login"; return null; }
        if (!res.ok) { stop(); return null; }
        return res.text();
      })
      .then(function (html) {
        if (html === null || !box) { return; }
        box.outerHTML = html;
        box = document.getElementById("mass-progress");
        if (!box || box.getAttribute("data-done") === "1") { stop(); }
      })
      .catch(function () { /* transient error: keep polling */ });
  }

  timer = window.setInterval(poll, POLL_MS);
  poll();
})();
