import { useMemo, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { RefreshCw } from "lucide-react";
import {
  Area,
  AreaChart,
  Bar,
  BarChart,
  CartesianGrid,
  Cell,
  Pie,
  PieChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { CriticalAlertPanel } from "../components/CriticalAlertPanel";
import { FeedbackDetailModal } from "../components/FeedbackDetailModal";
import { StatusBadge } from "../components/StatusBadge";
import { useLiveFeedback } from "../hooks/useLiveFeedback";
import { useWebSocket } from "../hooks/useWebSocket";
import { api } from "../services/api";
import { APP_CONFIG } from "../services/config";
import { displayValue, formatLocalTime } from "../utils/formatters";

const SENTIMENT_COLORS = {
  positive: "#10b981",
  negative: "#f43f5e",
  neutral: "#64748b",
  mixed: "#f59e0b",
};

const RANGE_OPTIONS = [
  { id: "all", label: "All Time", hours: null },
  { id: "24h", label: "Last 24h", hours: 24 },
  { id: "7d", label: "Last 7d", hours: 24 * 7 },
  { id: "30d", label: "Last 30d", hours: 24 * 30 },
];

export default function OverviewPage() {
  const [range, setRange] = useState("all");
  const [selectedItem, setSelectedItem] = useState(null);
  const { visibleEvents, alerts, recentRatePerMin, markAlertRead, dismissAlert } =
    useLiveFeedback();
  const { status: wsStatus } = useWebSocket();

  const dateParams = useMemo(() => {
    const opt = RANGE_OPTIONS.find((r) => r.id === range);
    if (!opt || !opt.hours) return {};
    const end = new Date();
    const start = new Date(end.getTime() - opt.hours * 3600 * 1000);
    return { start_date: start.toISOString(), end_date: end.toISOString() };
  }, [range]);

  const overviewQ = useQuery({
    queryKey: ["analytics", "overview", range],
    queryFn: ({ signal }) => api.getOverview(dateParams, signal),
    refetchInterval: APP_CONFIG.analyticsRefreshMs,
  });

  const sentimentQ = useQuery({
    queryKey: ["analytics", "sentiment", range],
    queryFn: ({ signal }) => api.getSentiment(dateParams, signal),
    refetchInterval: APP_CONFIG.analyticsRefreshMs,
  });

  const categoriesQ = useQuery({
    queryKey: ["analytics", "categories", range],
    queryFn: ({ signal }) => api.getCategories(dateParams, signal),
    refetchInterval: APP_CONFIG.analyticsRefreshMs,
  });

  const prioritiesQ = useQuery({
    queryKey: ["analytics", "priorities", range],
    queryFn: ({ signal }) => api.getPriorities(dateParams, signal),
    refetchInterval: APP_CONFIG.analyticsRefreshMs,
  });

  const trendsQ = useQuery({
    queryKey: ["analytics", "trends", range],
    queryFn: ({ signal }) =>
      api.getTrends({ interval: range === "24h" ? "hour" : "day", ...dateParams }, signal),
    refetchInterval: APP_CONFIG.analyticsRefreshMs,
  });

  const recentDbQ = useQuery({
    queryKey: ["feedback", "recent-overview"],
    queryFn: ({ signal }) => api.getFeedbackList({ page: 1, page_size: 6 }, signal),
    refetchInterval: APP_CONFIG.analyticsRefreshMs,
  });

  const kafkaHealthQ = useQuery({
    queryKey: ["health", "kafka-summary"],
    queryFn: ({ signal }) => api.getKafkaHealth(signal),
    refetchInterval: APP_CONFIG.healthRefreshMs,
    retry: 1,
  });

  const dbHealthQ = useQuery({
    queryKey: ["health", "db-summary"],
    queryFn: ({ signal }) => api.getDatabaseHealth(signal),
    refetchInterval: APP_CONFIG.healthRefreshMs,
    retry: 1,
  });

  const ov = overviewQ.data;
  const priorityChartData = prioritiesQ.data
    ? [
        { name: "Low", count: prioritiesQ.data.low },
        { name: "Medium", count: prioritiesQ.data.medium },
        { name: "High", count: prioritiesQ.data.high },
        { name: "Critical", count: prioritiesQ.data.critical },
      ]
    : [];

  const trendData = (trendsQ.data?.buckets || []).map((b) => ({
    label: new Date(b.bucket_start).toLocaleDateString(undefined, {
      month: "short",
      day: "numeric",
      ...(range === "24h" ? { hour: "2-digit" } : {}),
    }),
    total: b.total,
    positive: b.positive,
    negative: b.negative,
  }));

  // Merge live events with persisted DB records (deduplicated by event_id)
  const mergedRecent = useMemo(() => {
    const map = new Map();
    for (const ev of visibleEvents) {
      map.set(ev.event_id, ev);
    }
    for (const row of recentDbQ.data?.items || []) {
      if (!map.has(row.event_id)) {
        map.set(row.event_id, row);
      }
    }
    return Array.from(map.values()).slice(0, 6);
  }, [visibleEvents, recentDbQ.data]);

  const lastRefresh = overviewQ.dataUpdatedAt
    ? new Date(overviewQ.dataUpdatedAt).toLocaleTimeString()
    : "Not available";

  return (
    <div className="space-y-6">
      {/* Toolbar */}
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div className="flex flex-wrap items-center gap-1.5">
          {RANGE_OPTIONS.map((opt) => (
            <button
              key={opt.id}
              type="button"
              onClick={() => setRange(opt.id)}
              className={`rounded-lg px-3 py-1.5 text-xs font-medium transition ${
                range === opt.id
                  ? "bg-indigo-600 text-white"
                  : "border border-slate-200 bg-white text-slate-600 hover:bg-slate-100 dark:border-slate-800 dark:bg-[#0b1120] dark:text-slate-300"
              }`}
            >
              {opt.label}
            </button>
          ))}
        </div>

        <div className="flex items-center gap-3 text-xs text-slate-500 dark:text-slate-400">
          {overviewQ.isError && (
            <span className="text-rose-500">Analytics stale (API error)</span>
          )}
          <span>Last refreshed: {lastRefresh}</span>
          <button
            type="button"
            onClick={() => overviewQ.refetch()}
            className="inline-flex items-center gap-1.5 rounded-lg border border-slate-200 bg-white px-2.5 py-1.5 font-medium text-slate-700 hover:bg-slate-100 dark:border-slate-800 dark:bg-[#0b1120] dark:text-slate-200"
          >
            <RefreshCw className={`h-3.5 w-3.5 ${overviewQ.isFetching ? "animate-spin" : ""}`} />
            <span>Refresh</span>
          </button>
        </div>
      </div>

      {/* KPI Cards */}
      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-3 xl:grid-cols-6">
        <KpiCard
          label="Total Analyzed"
          value={overviewQ.isLoading ? "..." : displayValue(ov?.total_analyzed)}
          sub="PostgreSQL persisted"
        />
        <KpiCard
          label="Positive Sentiment"
          value={overviewQ.isLoading ? "..." : displayValue(ov?.positive_percentage, "%")}
          sub={`${ov?.positive_count ?? 0} positive`}
        />
        <KpiCard
          label="Negative Sentiment"
          value={overviewQ.isLoading ? "..." : displayValue(ov?.negative_percentage, "%")}
          sub={`${ov?.negative_count ?? 0} negative`}
        />
        <KpiCard
          label="Escalations"
          value={overviewQ.isLoading ? "..." : displayValue(ov?.escalation_count)}
          sub={`${ov?.critical_priority_count ?? 0} critical`}
        />
        <KpiCard
          label="Avg AI Latency"
          value={overviewQ.isLoading ? "..." : displayValue(ov?.avg_processing_latency_ms, " ms")}
          sub={ov?.most_frequent_category ? `Top: ${ov.most_frequent_category}` : "Top: Not available"}
        />
        <KpiCard
          label="Session Live Rate"
          value={`${recentRatePerMin} / min`}
          sub="Rolling 60s WS window"
        />
      </div>

      {/* Charts Row 1 */}
      <div className="grid grid-cols-1 gap-4 lg:grid-cols-3">
        <section className="rounded-xl border border-slate-200 bg-white p-4 dark:border-slate-800 dark:bg-[#0b1120] lg:col-span-2">
          <h2 className="mb-3 text-sm font-semibold">Feedback Volume &amp; Sentiment Trend</h2>
          <div className="h-64 w-full">
            {trendData.length === 0 ? (
              <EmptyChart message="No trend buckets available yet." />
            ) : (
              <ResponsiveContainer width="100%" height="100%">
                <AreaChart data={trendData}>
                  <CartesianGrid strokeDasharray="3 3" stroke="#334155" opacity={0.25} />
                  <XAxis dataKey="label" tick={{ fontSize: 11 }} />
                  <YAxis allowDecimals={false} tick={{ fontSize: 11 }} />
                  <Tooltip />
                  <Area type="monotone" dataKey="total" stroke="#6366f1" fill="#6366f1" fillOpacity={0.18} />
                  <Area type="monotone" dataKey="positive" stroke="#10b981" fill="#10b981" fillOpacity={0.1} />
                  <Area type="monotone" dataKey="negative" stroke="#f43f5e" fill="#f43f5e" fillOpacity={0.1} />
                </AreaChart>
              </ResponsiveContainer>
            )}
          </div>
        </section>

        <section className="rounded-xl border border-slate-200 bg-white p-4 dark:border-slate-800 dark:bg-[#0b1120]">
          <h2 className="mb-3 text-sm font-semibold">Sentiment Distribution</h2>
          <div className="h-64 w-full">
            {!sentimentQ.data || sentimentQ.data.total_analyzed === 0 ? (
              <EmptyChart message="No analyzed sentiment data yet." />
            ) : (
              <ResponsiveContainer width="100%" height="100%">
                <PieChart>
                  <Pie
                    data={sentimentQ.data.items}
                    dataKey="count"
                    nameKey="sentiment"
                    innerRadius={52}
                    outerRadius={82}
                    paddingAngle={2}
                  >
                    {sentimentQ.data.items.map((entry) => (
                      <Cell
                        key={entry.sentiment}
                        fill={SENTIMENT_COLORS[entry.sentiment] || "#64748b"}
                      />
                    ))}
                  </Pie>
                  <Tooltip />
                </PieChart>
              </ResponsiveContainer>
            )}
          </div>
        </section>
      </div>

      {/* Charts Row 2 */}
      <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
        <section className="rounded-xl border border-slate-200 bg-white p-4 dark:border-slate-800 dark:bg-[#0b1120]">
          <h2 className="mb-3 text-sm font-semibold">Category Distribution</h2>
          <div className="h-60 w-full">
            {!categoriesQ.data || categoriesQ.data.items.length === 0 ? (
              <EmptyChart message="No category data available." />
            ) : (
              <ResponsiveContainer width="100%" height="100%">
                <BarChart data={categoriesQ.data.items}>
                  <CartesianGrid strokeDasharray="3 3" stroke="#334155" opacity={0.25} />
                  <XAxis dataKey="category" tick={{ fontSize: 10 }} />
                  <YAxis allowDecimals={false} tick={{ fontSize: 11 }} />
                  <Tooltip />
                  <Bar dataKey="count" fill="#6366f1" radius={[4, 4, 0, 0]} />
                </BarChart>
              </ResponsiveContainer>
            )}
          </div>
        </section>

        <section className="rounded-xl border border-slate-200 bg-white p-4 dark:border-slate-800 dark:bg-[#0b1120]">
          <h2 className="mb-3 text-sm font-semibold">Priority Distribution</h2>
          <div className="h-60 w-full">
            {!prioritiesQ.data || prioritiesQ.data.total_analyzed === 0 ? (
              <EmptyChart message="No priority data available." />
            ) : (
              <ResponsiveContainer width="100%" height="100%">
                <BarChart data={priorityChartData}>
                  <CartesianGrid strokeDasharray="3 3" stroke="#334155" opacity={0.25} />
                  <XAxis dataKey="name" tick={{ fontSize: 11 }} />
                  <YAxis allowDecimals={false} tick={{ fontSize: 11 }} />
                  <Tooltip />
                  <Bar dataKey="count" fill="#3b82f6" radius={[4, 4, 0, 0]} />
                </BarChart>
              </ResponsiveContainer>
            )}
          </div>
        </section>
      </div>

      {/* Bottom Row: Recent Feedback + Critical Alerts + Service Summary */}
      <div className="grid grid-cols-1 gap-4 lg:grid-cols-3">
        <section className="rounded-xl border border-slate-200 bg-white p-4 dark:border-slate-800 dark:bg-[#0b1120] lg:col-span-2">
          <div className="mb-3 flex items-center justify-between">
            <h2 className="text-sm font-semibold">Recent Analyzed Feedback</h2>
            <span className="text-xs text-slate-500">Live WS + Persisted REST</span>
          </div>
          {mergedRecent.length === 0 ? (
            <p className="py-6 text-center text-sm text-slate-500">
              No analyzed feedback available yet.
            </p>
          ) : (
            <ul className="divide-y divide-slate-200 dark:divide-slate-800">
              {mergedRecent.map((item) => {
                const a = item.analysis || item;
                return (
                  <li key={item.event_id} className="py-2.5">
                    <button
                      type="button"
                      onClick={() => setSelectedItem(item)}
                      className="w-full text-left hover:opacity-90"
                    >
                      <div className="flex flex-wrap items-center justify-between gap-2">
                        <div className="flex items-center gap-2">
                          <StatusBadge kind="sentiment" value={a.sentiment} />
                          <StatusBadge kind="priority" value={a.priority} />
                          <span className="text-xs text-slate-500">{a.category}</span>
                        </div>
                        <span className="text-xs text-slate-500">
                          {formatLocalTime(item.event_timestamp || item.timestamp)}
                        </span>
                      </div>
                      <p className="mt-1 line-clamp-1 text-sm text-slate-800 dark:text-slate-100">
                        {item.feedback}
                      </p>
                    </button>
                  </li>
                );
              })}
            </ul>
          )}
        </section>

        <div className="space-y-4">
          <CriticalAlertPanel
            alerts={alerts}
            onMarkRead={markAlertRead}
            onDismiss={dismissAlert}
            maxItems={4}
          />
          <section className="rounded-xl border border-slate-200 bg-white p-4 dark:border-slate-800 dark:bg-[#0b1120]">
            <h2 className="mb-3 text-sm font-semibold">Service Status Summary</h2>
            <div className="space-y-2 text-sm">
              <div className="flex items-center justify-between">
                <span>WebSocket</span>
                <StatusBadge kind="health" value={wsStatus} />
              </div>
              <div className="flex items-center justify-between">
                <span>Kafka Broker</span>
                <StatusBadge
                  kind="health"
                  value={kafkaHealthQ.isError ? "unhealthy" : kafkaHealthQ.data?.status || "unknown"}
                />
              </div>
              <div className="flex items-center justify-between">
                <span>PostgreSQL</span>
                <StatusBadge
                  kind="health"
                  value={dbHealthQ.isError ? "unhealthy" : dbHealthQ.data?.status || "unknown"}
                />
              </div>
            </div>
          </section>
        </div>
      </div>

      <FeedbackDetailModal item={selectedItem} onClose={() => setSelectedItem(null)} />
    </div>
  );
}

function KpiCard({ label, value, sub }) {
  return (
    <div className="rounded-xl border border-slate-200 bg-white p-4 dark:border-slate-800 dark:bg-[#0b1120]">
      <p className="text-xs font-medium text-slate-500 dark:text-slate-400">{label}</p>
      <p className="mt-1 text-2xl font-bold tracking-tight">{value}</p>
      <p className="mt-1 text-[11px] text-slate-500 dark:text-slate-400">{sub}</p>
    </div>
  );
}

function EmptyChart({ message }) {
  return (
    <div className="flex h-full items-center justify-center text-sm text-slate-500 dark:text-slate-400">
      {message}
    </div>
  );
}
