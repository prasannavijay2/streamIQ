/** Centralized REST API client with AbortController timeouts and error normalization. */
import { APP_CONFIG } from "./config";

export class ApiError extends Error {
  constructor({ status, code, message, details = null, requestId = null }) {
    super(message);
    this.name = "ApiError";
    this.status = status;
    this.code = code;
    this.details = details;
    this.requestId = requestId;
  }
}

function buildQuery(params = {}) {
  const search = new URLSearchParams();
  Object.entries(params).forEach(([key, val]) => {
    if (val !== undefined && val !== null && val !== "") {
      search.set(key, String(val));
    }
  });
  const str = search.toString();
  return str ? `?${str}` : "";
}

export async function apiRequest(path, { method = "GET", body, signal, timeoutMs = 15000 } = {}) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort("timeout"), timeoutMs);

  const onExternalAbort = () => controller.abort(signal?.reason || "aborted");
  if (signal) {
    if (signal.aborted) {
      clearTimeout(timer);
      throw new DOMException("Aborted", "AbortError");
    }
    signal.addEventListener("abort", onExternalAbort, { once: true });
  }

  try {
    const resp = await fetch(`${APP_CONFIG.apiBaseUrl}${path}`, {
      method,
      headers: body !== undefined ? { "Content-Type": "application/json" } : undefined,
      body: body !== undefined ? JSON.stringify(body) : undefined,
      signal: controller.signal,
    });

    const text = await resp.text();
    let data = null;
    if (text) {
      try {
        data = JSON.parse(text);
      } catch {
        data = null;
      }
    }

    if (!resp.ok) {
      const errObj = data?.error;
      throw new ApiError({
        status: resp.status,
        code: errObj?.code || `HTTP_${resp.status}`,
        message: errObj?.message || data?.detail || resp.statusText || "Request failed",
        details: errObj?.details || null,
        requestId: data?.request_id || resp.headers.get("X-Request-ID"),
      });
    }

    return data;
  } catch (err) {
    if (err instanceof ApiError) throw err;
    if (err?.name === "AbortError") {
      if (controller.signal.reason === "timeout") {
        throw new ApiError({
          status: 504,
          code: "CLIENT_TIMEOUT",
          message: `Request timed out after ${timeoutMs}ms.`,
        });
      }
      throw err;
    }
    throw new ApiError({
      status: 0,
      code: "NETWORK_ERROR",
      message: "Unable to reach the StreamIQ API server.",
    });
  } finally {
    clearTimeout(timer);
    if (signal) {
      signal.removeEventListener("abort", onExternalAbort);
    }
  }
}

export const api = {
  getRoot: (signal) => apiRequest("/", { signal }),
  getAppHealth: (signal) => apiRequest("/health", { signal }),

  submitFeedback: (payload, signal) =>
    apiRequest("/api/v1/feedback", { method: "POST", body: payload, signal, timeoutMs: 20000 }),
  getFeedbackList: (params, signal) =>
    apiRequest(`/api/v1/feedback${buildQuery(params)}`, { signal }),
  getFeedbackById: (eventId, signal) =>
    apiRequest(`/api/v1/feedback/${encodeURIComponent(eventId)}`, { signal }),

  getOverview: (params, signal) =>
    apiRequest(`/api/v1/analytics/overview${buildQuery(params)}`, { signal }),
  getSentiment: (params, signal) =>
    apiRequest(`/api/v1/analytics/sentiment${buildQuery(params)}`, { signal }),
  getCategories: (params, signal) =>
    apiRequest(`/api/v1/analytics/categories${buildQuery(params)}`, { signal }),
  getPriorities: (params, signal) =>
    apiRequest(`/api/v1/analytics/priorities${buildQuery(params)}`, { signal }),
  getDepartments: (params, signal) =>
    apiRequest(`/api/v1/analytics/departments${buildQuery(params)}`, { signal }),
  getTrends: (params, signal) =>
    apiRequest(`/api/v1/analytics/trends${buildQuery(params)}`, { signal }),
  getEscalations: (params, signal) =>
    apiRequest(`/api/v1/analytics/escalations${buildQuery(params)}`, { signal }),
  getAiPerformance: (params, signal) =>
    apiRequest(`/api/v1/analytics/ai-performance${buildQuery(params)}`, { signal }),

  getKafkaHealth: (signal) => apiRequest("/api/v1/kafka/health", { signal }),
  getKafkaTopics: (signal) => apiRequest("/api/v1/kafka/topics", { signal }),
  getKafkaMetrics: (signal) => apiRequest("/api/v1/kafka/metrics", { signal }),
  getAiHealth: (signal) => apiRequest("/api/v1/ai/health", { signal }),
  getAiMetrics: (signal) => apiRequest("/api/v1/ai/metrics", { signal }),
  getDatabaseHealth: (signal) => apiRequest("/api/v1/database/health", { signal }),
  getWebSocketHealth: (signal) => apiRequest("/api/v1/websocket/health", { signal }),
  getWebSocketStats: (signal) => apiRequest("/api/v1/websocket/stats", { signal }),
  getMonitoringOverview: (signal) => apiRequest("/api/v1/monitoring/overview", { signal }),
  getConsumerLag: (signal) => apiRequest("/api/v1/monitoring/consumer-lag", { signal }),
  getMonitoringAiWorker: (signal) => apiRequest("/api/v1/monitoring/ai-worker", { signal }),
  getMonitoringDlq: (signal) => apiRequest("/api/v1/monitoring/dlq", { signal }),
};
