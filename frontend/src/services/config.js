/** Validated public frontend configuration from VITE_* environment variables. */

function parsePositiveInt(raw, fallback) {
  const n = Number.parseInt(raw, 10);
  return Number.isFinite(n) && n > 0 ? n : fallback;
}

function resolveApiBaseUrl() {
  const raw = import.meta.env.VITE_API_BASE_URL;
  if (raw === undefined) {
    return "http://localhost:8000";
  }
  return String(raw).trim().replace(/\/+$/, "");
}

function resolveWsUrl() {
  const raw = import.meta.env.VITE_WS_URL;
  if (raw === "auto" || raw === "") {
    if (typeof window !== "undefined" && window.location) {
      const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
      return `${proto}//${window.location.host}/ws/feedback`;
    }
    return "ws://localhost:8000/ws/feedback";
  }
  return raw || "ws://localhost:8000/ws/feedback";
}

export const APP_CONFIG = {
  apiBaseUrl: resolveApiBaseUrl(),
  wsUrl: resolveWsUrl(),
  maxLiveEvents: parsePositiveInt(import.meta.env.VITE_MAX_LIVE_EVENTS, 500),
  analyticsRefreshMs: parsePositiveInt(import.meta.env.VITE_ANALYTICS_REFRESH_MS, 10000),
  healthRefreshMs: parsePositiveInt(import.meta.env.VITE_HEALTH_REFRESH_MS, 15000),
  wsReconnectMaxMs: parsePositiveInt(import.meta.env.VITE_WS_RECONNECT_MAX_MS, 30000),
};
