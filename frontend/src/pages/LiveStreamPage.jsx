import { useMemo, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { ChevronDown, ChevronRight, Pause, Play, RefreshCw, Trash2 } from "lucide-react";
import { CriticalAlertPanel } from "../components/CriticalAlertPanel";
import { StatusBadge } from "../components/StatusBadge";
import { useLiveFeedback } from "../hooks/useLiveFeedback";
import { useWebSocket } from "../hooks/useWebSocket";
import { api } from "../services/api";
import { APP_CONFIG } from "../services/config";
import { formatLocalTime } from "../utils/formatters";

export default function LiveStreamPage() {
  const {
    visibleEvents,
    alerts,
    sessionEventCount,
    lastEventAt,
    recentRatePerMin,
    isPaused,
    togglePause,
    clearEvents,
    markAlertRead,
    dismissAlert,
  } = useLiveFeedback();
  const { status, connectionId, manualReconnect } = useWebSocket();

  const [sentiment, setSentiment] = useState("");
  const [priority, setPriority] = useState("");
  const [category, setCategory] = useState("");
  const [source, setSource] = useState("");
  const [expandedId, setExpandedId] = useState(null);
  const [rawJsonId, setRawJsonId] = useState(null);

  const wsHealthQ = useQuery({
    queryKey: ["websocket", "health"],
    queryFn: ({ signal }) => api.getWebSocketHealth(signal),
    refetchInterval: APP_CONFIG.healthRefreshMs,
    retry: 1,
  });

  const filteredEvents = useMemo(() => {
    return visibleEvents.filter((ev) => {
      const a = ev.analysis || {};
      if (sentiment && a.sentiment !== sentiment) return false;
      if (priority && a.priority !== priority) return false;
      if (category && a.category !== category) return false;
      if (source && ev.source !== source) return false;
      return true;
    });
  }, [visibleEvents, sentiment, priority, category, source]);

  return (
    <div className="space-y-5">
      {/* Top Status & Controls */}
      <div className="flex flex-wrap items-center justify-between gap-3 rounded-xl border border-slate-200 bg-white p-4 dark:border-slate-800 dark:bg-[#0b1120]">
        <div className="flex flex-wrap items-center gap-4 text-xs">
          <div className="flex items-center gap-2">
            <span className="text-slate-500">WebSocket:</span>
            <StatusBadge kind="health" value={status} />
          </div>
          <div className="flex items-center gap-2">
            <span className="text-slate-500">Live Consumer:</span>
            <StatusBadge
              kind="health"
              value={wsHealthQ.isError ? "unavailable" : wsHealthQ.data?.status || "unknown"}
            />
          </div>
          <span>
            Session events (local): <strong>{sessionEventCount}</strong>
          </span>
          <span>
            Recent rate: <strong>{recentRatePerMin}/min</strong>
          </span>
          <span className="text-slate-500">
            Last event: {formatLocalTime(lastEventAt)}
          </span>
          {connectionId && (
            <span className="hidden font-mono text-[11px] text-slate-400 xl:inline">
              conn:{connectionId.slice(0, 8)}
            </span>
          )}
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <button
            type="button"
            onClick={togglePause}
            className="inline-flex items-center gap-1.5 rounded-lg border border-slate-200 px-3 py-1.5 text-xs font-medium hover:bg-slate-100 dark:border-slate-700 dark:hover:bg-slate-800"
          >
            {isPaused ? <Play className="h-3.5 w-3.5" /> : <Pause className="h-3.5 w-3.5" />}
            <span>{isPaused ? "Resume Feed" : "Pause Feed"}</span>
          </button>
          <button
            type="button"
            onClick={clearEvents}
            className="inline-flex items-center gap-1.5 rounded-lg border border-slate-200 px-3 py-1.5 text-xs font-medium hover:bg-slate-100 dark:border-slate-700 dark:hover:bg-slate-800"
          >
            <Trash2 className="h-3.5 w-3.5" />
            <span>Clear</span>
          </button>
          <button
            type="button"
            onClick={manualReconnect}
            className="inline-flex items-center gap-1.5 rounded-lg bg-indigo-600 px-3 py-1.5 text-xs font-medium text-white hover:bg-indigo-500"
          >
            <RefreshCw className="h-3.5 w-3.5" />
            <span>Reconnect</span>
          </button>
        </div>
      </div>

      {/* Client-side Filters */}
      <div className="flex flex-wrap items-center gap-3 rounded-xl border border-slate-200 bg-white p-3 text-xs dark:border-slate-800 dark:bg-[#0b1120]">
        <span className="font-medium text-slate-500">Client Filters:</span>
        <select
          aria-label="Filter by sentiment"
          value={sentiment}
          onChange={(e) => setSentiment(e.target.value)}
          className="rounded-lg border border-slate-300 bg-transparent px-2.5 py-1.5 dark:border-slate-700"
        >
          <option value="">All Sentiments</option>
          <option value="positive">positive</option>
          <option value="negative">negative</option>
          <option value="neutral">neutral</option>
          <option value="mixed">mixed</option>
        </select>
        <select
          aria-label="Filter by priority"
          value={priority}
          onChange={(e) => setPriority(e.target.value)}
          className="rounded-lg border border-slate-300 bg-transparent px-2.5 py-1.5 dark:border-slate-700"
        >
          <option value="">All Priorities</option>
          <option value="low">low</option>
          <option value="medium">medium</option>
          <option value="high">high</option>
          <option value="critical">critical</option>
        </select>
        <input
          type="text"
          placeholder="Category (e.g. payment)"
          value={category}
          onChange={(e) => setCategory(e.target.value.trim().toLowerCase())}
          className="rounded-lg border border-slate-300 bg-transparent px-2.5 py-1.5 dark:border-slate-700"
        />
        <select
          aria-label="Filter by source"
          value={source}
          onChange={(e) => setSource(e.target.value)}
          className="rounded-lg border border-slate-300 bg-transparent px-2.5 py-1.5 dark:border-slate-700"
        >
          <option value="">All Sources</option>
          <option value="website">website</option>
          <option value="mobile_app">mobile_app</option>
          <option value="email">email</option>
          <option value="support_chat">support_chat</option>
        </select>
        {isPaused && (
          <span className="ml-auto rounded-full bg-amber-500/15 px-2.5 py-0.5 font-medium text-amber-500">
            Display paused (buffering in background)
          </span>
        )}
      </div>

      <div className="grid grid-cols-1 gap-4 lg:grid-cols-3">
        {/* Live Feed */}
        <section className="space-y-3 lg:col-span-2">
          {filteredEvents.length === 0 ? (
            <div className="rounded-xl border border-slate-200 bg-white p-8 text-center text-sm text-slate-500 dark:border-slate-800 dark:bg-[#0b1120]">
              Waiting for live analyzed feedback events on <code>analyzed-feedback</code>...
            </div>
          ) : (
            filteredEvents.map((ev) => {
              const a = ev.analysis || {};
              const isExpanded = expandedId === ev.event_id;
              const showRaw = rawJsonId === ev.event_id;
              return (
                <article
                  key={ev.event_id}
                  className="rounded-xl border border-slate-200 bg-white p-4 dark:border-slate-800 dark:bg-[#0b1120]"
                >
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <div className="flex flex-wrap items-center gap-2">
                      <StatusBadge kind="sentiment" value={a.sentiment} />
                      <StatusBadge kind="priority" value={a.priority} />
                      <span className="rounded border border-slate-200 px-2 py-0.5 text-xs dark:border-slate-700">
                        {a.category}
                      </span>
                      <span className="text-xs text-slate-500">{ev.source}</span>
                    </div>
                    <span className="text-xs text-slate-500">
                      {formatLocalTime(ev.event_timestamp)}
                    </span>
                  </div>

                  <p className="mt-2 text-sm text-slate-800 dark:text-slate-100">{ev.feedback}</p>

                  <div className="mt-3 flex flex-wrap items-center justify-between gap-2 text-xs text-slate-500">
                    <div className="flex items-center gap-3">
                      <button
                        type="button"
                        onClick={() => setExpandedId(isExpanded ? null : ev.event_id)}
                        className="inline-flex items-center gap-1 font-medium text-indigo-500 hover:underline"
                      >
                        {isExpanded ? <ChevronDown className="h-3.5 w-3.5" /> : <ChevronRight className="h-3.5 w-3.5" />}
                        <span>AI Analysis</span>
                      </button>
                      <button
                        type="button"
                        onClick={() => setRawJsonId(showRaw ? null : ev.event_id)}
                        className="font-medium text-slate-500 hover:underline"
                      >
                        {showRaw ? "Hide JSON" : "Raw JSON"}
                      </button>
                    </div>
                    {ev._kafka && (
                      <span className="font-mono text-[11px]">
                        p{ev._kafka.partition}:o{ev._kafka.offset}
                      </span>
                    )}
                  </div>

                  {isExpanded && (
                    <div className="mt-3 grid gap-2 rounded-lg border border-slate-200 bg-slate-50 p-3 text-xs dark:border-slate-800 dark:bg-slate-900/50 sm:grid-cols-2">
                      <div>
                        <strong>Summary:</strong> {a.summary}
                      </div>
                      <div>
                        <strong>Action:</strong> {a.recommended_action}
                      </div>
                      <div>
                        <strong>Department:</strong> {a.department} | <strong>Model:</strong>{" "}
                        {ev.model_name}
                      </div>
                      <div>
                        <strong>Latency:</strong> {ev.processing_latency_ms} ms |{" "}
                        <strong>Event ID:</strong> <span className="font-mono">{ev.event_id}</span>
                      </div>
                    </div>
                  )}

                  {showRaw && (
                    <pre className="mt-3 max-h-52 overflow-auto rounded-lg bg-slate-950 p-3 text-[11px] text-slate-200">
                      {JSON.stringify(ev, null, 2)}
                    </pre>
                  )}
                </article>
              );
            })
          )}
        </section>

        {/* Critical Alerts */}
        <div>
          <CriticalAlertPanel
            alerts={alerts}
            onMarkRead={markAlertRead}
            onDismiss={dismissAlert}
          />
        </div>
      </div>
    </div>
  );
}
