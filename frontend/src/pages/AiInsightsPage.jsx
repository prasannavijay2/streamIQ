import { useQuery } from "@tanstack/react-query";
import { Bar, BarChart, CartesianGrid, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { api } from "../services/api";
import { APP_CONFIG } from "../services/config";
import { displayValue } from "../utils/formatters";

export default function AiInsightsPage() {
  const aiPerfQ = useQuery({
    queryKey: ["analytics", "ai-performance"],
    queryFn: ({ signal }) => api.getAiPerformance({}, signal),
    refetchInterval: APP_CONFIG.analyticsRefreshMs,
  });

  const aiMetricsQ = useQuery({
    queryKey: ["ai", "metrics"],
    queryFn: ({ signal }) => api.getAiMetrics(signal),
    refetchInterval: APP_CONFIG.healthRefreshMs,
  });

  const deptQ = useQuery({
    queryKey: ["analytics", "departments"],
    queryFn: ({ signal }) => api.getDepartments({}, signal),
    refetchInterval: APP_CONFIG.analyticsRefreshMs,
  });

  const aiWorkerQ = useQuery({
    queryKey: ["monitoring", "ai-worker"],
    queryFn: ({ signal }) => api.getMonitoringAiWorker(signal),
    refetchInterval: APP_CONFIG.healthRefreshMs,
  });

  const perf = aiPerfQ.data;
  const liveMetrics = aiMetricsQ.data;
  const workerOps = aiWorkerQ.data;
  const successRate =
    liveMetrics && liveMetrics.total_requests > 0
      ? `${((liveMetrics.successful_analyses / liveMetrics.total_requests) * 100).toFixed(1)}%`
      : "Not available";

  return (
    <div className="space-y-6">
      <div className="rounded-xl border border-slate-200 bg-white p-4 text-xs text-slate-600 dark:border-slate-800 dark:bg-[#0b1120] dark:text-slate-300">
        Database-derived AI metrics reflect persisted analyzed events in PostgreSQL; FastAPI{" "}
        <code>/api/v1/ai/metrics</code> reflects process-local API requests only (resets on restart).{" "}
        <code>P50</code> and <code>P99</code> percentiles are not exposed by the backend and display{" "}
        <strong>Not available</strong>.
      </div>

      {/* Metrics Grid */}
      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-4">
        <MetricBox
          label="Configured Model"
          value={displayValue(liveMetrics?.configured_model)}
          sub={`Provider: ${displayValue(liveMetrics?.ai_provider)}`}
        />
        <MetricBox
          label="Persisted Analyzed Events"
          value={displayValue(perf?.stored_event_count)}
          sub="PostgreSQL analyzed_feedback"
        />
        <MetricBox
          label="API Success Rate"
          value={successRate}
          sub={
            liveMetrics
              ? `${liveMetrics.successful_analyses} ok / ${liveMetrics.failed_analyses} failed`
              : "Not available"
          }
        />
        <MetricBox
          label="Total Stored Tokens"
          value={displayValue(perf?.total_tokens)}
          sub={`In: ${displayValue(perf?.total_input_tokens)} • Out: ${displayValue(
            perf?.total_output_tokens
          )}`}
        />
        <MetricBox
          label="Average Latency"
          value={displayValue(perf?.avg_latency_ms, " ms")}
          sub={`Min: ${displayValue(perf?.min_latency_ms, " ms")} • Max: ${displayValue(
            perf?.max_latency_ms,
            " ms"
          )}`}
        />
        <MetricBox
          label="P95 Latency"
          value={displayValue(perf?.p95_latency_ms, " ms")}
          sub="Measured over persisted sample"
        />
        <MetricBox
          label="Worker P50 / P95 / P99"
          value={
            workerOps?.latency_ms?.p95 !== null && workerOps?.latency_ms?.p95 !== undefined
              ? `${displayValue(workerOps.latency_ms.p50, "ms")} / ${displayValue(
                  workerOps.latency_ms.p95,
                  "ms"
                )} / ${displayValue(workerOps.latency_ms.p99, "ms")}`
              : "Not available"
          }
          sub="Prometheus AI worker histogram"
        />
        <MetricBox
          label="API Retries / Rate Limits"
          value={
            liveMetrics
              ? `${liveMetrics.retry_count} / ${liveMetrics.rate_limit_errors}`
              : "Not available"
          }
          sub="Process-local FastAPI AI"
        />
        <MetricBox
          label="AI Worker Circuit Breaker"
          value={displayValue(workerOps?.circuit_breaker_state)}
          sub={`Retries: ${displayValue(workerOps?.retry_count)} • Failures: ${displayValue(
            workerOps?.failure_count
          )}`}
        />
        <MetricBox
          label="AI Worker Throughput"
          value={
            workerOps?.throughput_per_sec !== null && workerOps?.throughput_per_sec !== undefined
              ? `${workerOps.throughput_per_sec} ev/s`
              : "Not available"
          }
          sub={`Prometheus status: ${displayValue(workerOps?.status)}`}
        />
      </div>

      {/* Charts */}
      <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
        <section className="rounded-xl border border-slate-200 bg-white p-4 dark:border-slate-800 dark:bg-[#0b1120]">
          <h2 className="mb-3 text-sm font-semibold">Department Breakdown</h2>
          <div className="h-64 w-full">
            {!deptQ.data || deptQ.data.items.length === 0 ? (
              <div className="flex h-full items-center justify-center text-sm text-slate-500">
                No department metrics available.
              </div>
            ) : (
              <ResponsiveContainer width="100%" height="100%">
                <BarChart data={deptQ.data.items}>
                  <CartesianGrid strokeDasharray="3 3" stroke="#334155" opacity={0.25} />
                  <XAxis dataKey="department" tick={{ fontSize: 10 }} />
                  <YAxis allowDecimals={false} tick={{ fontSize: 11 }} />
                  <Tooltip />
                  <Bar dataKey="count" fill="#6366f1" radius={[4, 4, 0, 0]} />
                </BarChart>
              </ResponsiveContainer>
            )}
          </div>
        </section>

        <section className="rounded-xl border border-slate-200 bg-white p-4 dark:border-slate-800 dark:bg-[#0b1120]">
          <h2 className="mb-3 text-sm font-semibold">Model-wise Persisted Events</h2>
          {!perf || perf.model_counts.length === 0 ? (
            <p className="py-10 text-center text-sm text-slate-500">
              No model breakdown available.
            </p>
          ) : (
            <ul className="divide-y divide-slate-200 text-sm dark:divide-slate-800">
              {perf.model_counts.map((m) => (
                <li key={m.model_name} className="flex items-center justify-between py-2.5">
                  <span className="font-mono text-xs">{m.model_name}</span>
                  <span className="font-semibold">{m.count}</span>
                </li>
              ))}
            </ul>
          )}
        </section>
      </div>
    </div>
  );
}

function MetricBox({ label, value, sub }) {
  return (
    <div className="rounded-xl border border-slate-200 bg-white p-4 dark:border-slate-800 dark:bg-[#0b1120]">
      <p className="text-xs font-medium text-slate-500 dark:text-slate-400">{label}</p>
      <p className="mt-1 truncate text-xl font-bold">{value}</p>
      <p className="mt-1 text-[11px] text-slate-500 dark:text-slate-400">{sub}</p>
    </div>
  );
}
