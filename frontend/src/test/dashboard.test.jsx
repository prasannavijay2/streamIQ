import { StrictMode } from "react";
import { act, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { QueryClientProvider } from "@tanstack/react-query";
import { MemoryRouter } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { AppRoutes, createAppQueryClient } from "../App";
import { ThemeProvider } from "../context/ThemeContext";
import { WebSocketProvider } from "../context/WebSocketContext";
import { APP_CONFIG } from "../services/config";

class MockWebSocket {
  static OPEN = 1;
  static CONNECTING = 0;
  static instances = [];

  constructor(url) {
    this.url = url;
    this.readyState = MockWebSocket.CONNECTING;
    this.sent = [];
    MockWebSocket.instances.push(this);
  }

  send(data) {
    this.sent.push(JSON.parse(data));
  }

  close(code = 1000, reason = "") {
    this.readyState = 3;
    if (this.onclose) this.onclose({ code, reason });
  }

  emitOpen() {
    this.readyState = MockWebSocket.OPEN;
    if (this.onopen) this.onopen({});
  }

  emitMessage(obj) {
    if (this.onmessage) this.onmessage({ data: JSON.stringify(obj) });
  }
}

function makeAnalyzedPayload(eventId, overrides = {}) {
  return {
    type: "feedback_analyzed",
    message_id: `fb:${eventId}`,
    timestamp: "2026-12-02T18:00:00Z",
    schema_version: "1.0",
    data: {
      event: {
        event_id: eventId,
        customer_id: "cust-test-1",
        feedback: `Feedback body for ${eventId}`,
        source: "website",
        event_timestamp: "2026-12-02T18:00:00Z",
        analysis_timestamp: "2026-12-02T18:00:01Z",
        model_name: "openai/gpt-oss-20b",
        processing_latency_ms: 210,
        prompt_version: "v1.0",
        analysis: {
          sentiment: "positive",
          category: "product_feedback",
          priority: "low",
          emotion: "happy",
          summary: `Summary ${eventId}`,
          recommended_action: "No action",
          department: "product",
          requires_escalation: false,
          keywords: ["test"],
        },
        ...overrides,
      },
      kafka: { topic: "analyzed-feedback", partition: 0, offset: 1 },
    },
  };
}

function renderApp(initialPath = "/", { strict = false } = {}) {
  const qc = createAppQueryClient();
  const tree = (
    <ThemeProvider>
      <QueryClientProvider client={qc}>
        <WebSocketProvider>
          <MemoryRouter initialEntries={[initialPath]}>
            <AppRoutes />
          </MemoryRouter>
        </WebSocketProvider>
      </QueryClientProvider>
    </ThemeProvider>
  );
  return render(strict ? <StrictMode>{tree}</StrictMode> : tree);
}

describe("StreamIQ Dashboard", () => {
  beforeEach(() => {
    MockWebSocket.instances = [];
    global.WebSocket = MockWebSocket;
    global.fetch = vi.fn(async (url) => {
      const u = String(url);
      if (u.includes("/api/v1/analytics/overview")) {
        return new Response(
          JSON.stringify({
            total_analyzed: 12,
            positive_count: 6,
            negative_count: 4,
            neutral_count: 1,
            mixed_count: 1,
            positive_percentage: 50.0,
            negative_percentage: 33.3,
            high_priority_count: 2,
            critical_priority_count: 1,
            escalation_count: 1,
            avg_processing_latency_ms: 420.5,
            total_token_usage: 1500,
            most_frequent_category: "payment",
          }),
          { status: 200 }
        );
      }
      if (u.includes("/api/v1/feedback?") || u.endsWith("/api/v1/feedback")) {
        return new Response(
          JSON.stringify({
            items: [],
            page: 1,
            page_size: 15,
            total_records: 0,
            total_pages: 0,
            has_next: false,
            has_previous: false,
          }),
          { status: 200 }
        );
      }
      if (u.includes("/api/v1/analytics/")) {
        return new Response(
          JSON.stringify({ total_analyzed: 0, items: [], buckets: [], low: 0, medium: 0, high: 0, critical: 0, stored_event_count: 0, model_counts: [] }),
          { status: 200 }
        );
      }
      return new Response(JSON.stringify({ status: "healthy", database_available: true, latency_ms: 5, groq_available: true, model_accessible: true, configured_model: "openai/gpt-oss-20b", topics: [] }), { status: 200 });
    });
  });

  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it("renders Overview KPIs, handles StrictMode WS lifecycle, heartbeat ack, and navigation", async () => {
    renderApp("/", { strict: true });

    expect(await screen.findByText("12", {}, { timeout: 5000 })).toBeInTheDocument();
    expect(screen.getByText("50%")).toBeInTheDocument();

    const activeWs = MockWebSocket.instances[MockWebSocket.instances.length - 1];
    act(() => activeWs.emitOpen());
    expect(screen.getAllByText("connected").length).toBeGreaterThanOrEqual(1);

    act(() => activeWs.emitMessage({ type: "heartbeat", timestamp: "2026-12-02T18:00:00Z", data: {} }));
    expect(activeWs.sent.some((m) => m.type === "heartbeat_ack")).toBe(true);

    fireEvent.click(screen.getByRole("link", { name: /Feedback Explorer/i }));
    expect(await screen.findByText(/No feedback records match/i, {}, { timeout: 5000 })).toBeInTheDocument();
  });

  it("deduplicates live events and alerts, enforces pause/resume, and bounds history", async () => {
    const origMax = APP_CONFIG.maxLiveEvents;
    APP_CONFIG.maxLiveEvents = 3;

    renderApp("/live");
    const ws = MockWebSocket.instances[MockWebSocket.instances.length - 1];
    act(() => ws.emitOpen());

    act(() => {
      ws.emitMessage(makeAnalyzedPayload("evt-1"));
      ws.emitMessage(makeAnalyzedPayload("evt-1")); // duplicate
      ws.emitMessage({
        type: "critical_alert",
        message_id: "alert:evt-1",
        data: { event_id: "evt-1", priority: "critical", category: "security", department: "security", summary: "Alert 1", recommended_action: "Act", requires_escalation: true, timestamp: "2026-12-02T18:00:00Z" },
      });
      ws.emitMessage({
        type: "critical_alert",
        message_id: "alert:evt-1",
        data: { event_id: "evt-1", priority: "critical", category: "security", department: "security", summary: "Alert 1", recommended_action: "Act", requires_escalation: true, timestamp: "2026-12-02T18:00:00Z" },
      });
    });

    expect(await screen.findByText("Feedback body for evt-1")).toBeInTheDocument();
    expect(screen.getAllByText("Alert 1")).toHaveLength(1);

    // Pause display, send 3 more -> display stays frozen, background buffers & bounds to 3
    fireEvent.click(screen.getByRole("button", { name: /Pause Feed/i }));
    act(() => {
      ws.emitMessage(makeAnalyzedPayload("evt-2"));
      ws.emitMessage(makeAnalyzedPayload("evt-3"));
      ws.emitMessage(makeAnalyzedPayload("evt-4"));
    });
    expect(screen.queryByText("Feedback body for evt-4")).not.toBeInTheDocument();

    fireEvent.click(screen.getByRole("button", { name: /Resume Feed/i }));
    expect(await screen.findByText("Feedback body for evt-4")).toBeInTheDocument();
    expect(screen.queryByText("Feedback body for evt-1")).not.toBeInTheDocument();

    APP_CONFIG.maxLiveEvents = origMax;
  });

  it("handles Submit Feedback correlation and 504 unknown delivery outcome", async () => {
    global.fetch = vi.fn(async (url, opts) => {
      if (String(url).endsWith("/api/v1/feedback") && opts?.method === "POST") {
        return new Response(
          JSON.stringify({
            event_id: "sub-evt-99",
            customer_id: "cust-demo-101",
            source: "website",
            timestamp: "2026-12-02T18:00:00Z",
            topic: "raw-feedback",
            partition: 0,
            offset: 12,
            status: "accepted",
          }),
          { status: 202 }
        );
      }
      return new Response(JSON.stringify({ detail: "Not found" }), { status: 404 });
    });

    renderApp("/submit-feedback");
    const ws = MockWebSocket.instances[MockWebSocket.instances.length - 1];
    act(() => ws.emitOpen());

    const msgInput = await screen.findByLabelText(/Feedback Message/i, {}, { timeout: 5000 });
    fireEvent.change(msgInput, {
      target: { value: "Great UI speed!" },
    });
    fireEvent.click(screen.getByRole("button", { name: /Submit Feedback/i }));

    expect(await screen.findByText("sub-evt-99")).toBeInTheDocument();
    act(() => ws.emitMessage(makeAnalyzedPayload("sub-evt-99")));
    expect(await screen.findByText(/AI analysis received via WebSocket/i)).toBeInTheDocument();

    // Test 504 unknown delivery outcome
    global.fetch = vi.fn(async () =>
      new Response(
        JSON.stringify({ error: { code: "KAFKA_DELIVERY_TIMEOUT", message: "Timeout" } }),
        { status: 504 }
      )
    );
    fireEvent.click(screen.getByRole("button", { name: /Submit Feedback/i }));
    expect(
      await screen.findByText(/Delivery outcome is unknown \(timeout\)/i)
    ).toBeInTheDocument();
  });

  it("reconnects with backoff after socket close and cleans up timers on unmount", async () => {
    vi.useFakeTimers();
    const { unmount } = renderApp("/");
    const initialCount = MockWebSocket.instances.length;
    const ws = MockWebSocket.instances[initialCount - 1];

    act(() => ws.close(1006, "Abnormal"));
    expect(screen.getAllByText("reconnecting").length).toBeGreaterThanOrEqual(1);

    act(() => {
      vi.advanceTimersByTime(2000);
    });
    expect(MockWebSocket.instances.length).toBeGreaterThan(initialCount);

    unmount();
  });

  it("renders Phase 12 consumer lag and unavailable worker monitoring states cleanly", async () => {
    global.fetch = vi.fn(async (url) => {
      const u = String(url);
      if (u.includes("/api/v1/monitoring/overview")) {
        return new Response(
          JSON.stringify({
            prometheus_available: true,
            grafana_url: "http://localhost:3000",
            services: {
              prometheus: "healthy",
              ai_worker: "healthy",
              storage_consumer: "unavailable",
            },
            ai_worker: { circuit_breaker_state: "closed" },
            dlq_published_total: 2,
          }),
          { status: 200 }
        );
      }
      if (u.includes("/api/v1/monitoring/consumer-lag")) {
        return new Response(
          JSON.stringify({
            stale: false,
            last_collected_at: "2026-12-03T10:00:00Z",
            groups: [
              {
                group_id: "ai-processing-group",
                state: "stable",
                active_members: 1,
                total_lag: 4,
                has_unknown_offsets: false,
              },
              {
                group_id: "streamiq-storage-group",
                state: "empty",
                active_members: 0,
                total_lag: null,
                has_unknown_offsets: true,
              },
            ],
          }),
          { status: 200 }
        );
      }
      return new Response(JSON.stringify({ status: "healthy" }), { status: 200 });
    });

    renderApp("/system-health");
    expect(await screen.findByText("Kafka Consumer Group Lag")).toBeInTheDocument();
    expect(await screen.findByText("ai-processing-group")).toBeInTheDocument();
    expect(await screen.findByText("Unknown")).toBeInTheDocument();
    expect(await screen.findByText("Open Dashboard ↗")).toBeInTheDocument();
  });

  it("displays mock AI provider indicator and supports theme toggle", async () => {
    global.fetch = vi.fn(async (url) => {
      const u = String(url);
      if (u.includes("/api/v1/ai/health")) {
        return new Response(
          JSON.stringify({
            status: "healthy",
            ai_provider: "mock",
            configured: true,
            groq_available: false,
            model_accessible: true,
            configured_model: "mock-deterministic",
            available_models_count: 1,
            message: "Deterministic mock AI provider active.",
          }),
          { status: 200 }
        );
      }
      return new Response(JSON.stringify({ status: "healthy" }), { status: 200 });
    });

    renderApp("/system-health");
    expect(await screen.findByText("mock")).toBeInTheDocument();
    expect(await screen.findByText("mock-deterministic")).toBeInTheDocument();

    const themeBtn = screen.getByRole("button", { name: /Switch to (light|dark) theme/i });
    fireEvent.click(themeBtn);
    expect(document.documentElement.classList.contains("dark")).toBe(false);
  });
});
