import { useEffect, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { RefreshCw } from "lucide-react";
import { StatusBadge } from "../components/StatusBadge";
import { useWebSocket } from "../hooks/useWebSocket";
import { api } from "../services/api";
import { APP_CONFIG } from "../services/config";
import { displayValue } from "../utils/formatters";

export default function SystemHealthPage() {
  const { status: wsClientStatus } = useWebSocket();
  const [isTabActive, setIsTabActive] = useState(
    typeof document !== "undefined" ? document.visibilityState === "visible" : true
  );

  useEffect(() => {
    const onVis = () => setIsTabActive(document.visibilityState === "visible");
    document.addEventListener("visibilitychange", onVis);
    return () => document.removeEventListener("visibilitychange", onVis);
  }, []);

  const pollInterval = isTabActive
    ? APP_CONFIG.healthRefreshMs
    : APP_CONFIG.healthRefreshMs * 4;

  const appHealthQ = useQuery({
    queryKey: ["health", "app"],
    queryFn: ({ signal }) => api.getAppHealth(signal),
    refetchInterval: pollInterval,
    retry: 1,
  });

  const kafkaHealthQ = useQuery({
    queryKey: ["health", "kafka"],
    queryFn: ({ signal }) => api.getKafkaHealth(signal),
    refetchInterval: pollInterval,
    retry: 1,
  });

  const kafkaTopicsQ = useQuery({
    queryKey: ["health", "kafka-topics"],
    queryFn: ({ signal }) => api.getKafkaTopics(signal),
    refetchInterval: pollInterval,
    retry: 1,
  });

  const kafkaMetricsQ = useQuery({
    queryKey: ["health", "kafka-metrics"],
    queryFn: ({ signal }) => api.getKafkaMetrics(signal),
    refetchInterval: pollInterval,
    retry: 1,
  });

  const dbHealthQ = useQuery({
    queryKey: ["health", "database"],
    queryFn: ({ signal }) => api.getDatabaseHealth(signal),
    refetchInterval: pollInterval,
    retry: 1,
  });

  const aiHealthQ = useQuery({
    queryKey: ["health", "ai"],
    queryFn: ({ signal }) => api.getAiHealth(signal),
    refetchInterval: pollInterval,
    retry: 1,
  });

  const wsHealthQ = useQuery({
    queryKey: ["health", "ws"],
    queryFn: ({ signal }) => api.getWebSocketHealth(signal),
    refetchInterval: pollInterval,
    retry: 1,
  });

  const wsStatsQ = useQuery({
    queryKey: ["health", "ws-stats"],
    queryFn: ({ signal }) => api.getWebSocketStats(signal),
    refetchInterval: pollInterval,
    retry: 1,
  });

  const monitoringOverviewQ = useQuery({
    queryKey: ["monitoring", "overview"],
    queryFn: ({ signal }) => api.getMonitoringOverview(signal),
    refetchInterval: pollInterval,
    retry: 1,
  });

  const consumerLagQ = useQuery({
    queryKey: ["monitoring", "consumer-lag"],
    queryFn: ({ signal }) => api.getConsumerLag(signal),
    refetchInterval: pollInterval,
    retry: 1,
  });

  const refreshAll = () => {
    appHealthQ.refetch();
    kafkaHealthQ.refetch();
    kafkaTopicsQ.refetch();
    kafkaMetricsQ.refetch();
    dbHealthQ.refetch();
    aiHealthQ.refetch();
    wsHealthQ.refetch();
    wsStatsQ.refetch();
    monitoringOverviewQ.refetch();
    consumerLagQ.refetch();
  };

  const lastCheck = appHealthQ.dataUpdatedAt
    ? new Date(appHealthQ.dataUpdatedAt).toLocaleTimeString()
    : "Not available";

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <p className="text-xs text-slate-500 dark:text-slate-400">
          Last check: {lastCheck} • Polling{" "}
          {isTabActive ? `every ${APP_CONFIG.healthRefreshMs / 1000}s` : "reduced (tab hidden)"}
        </p>
        <button
          type="button"
          onClick={refreshAll}
          className="inline-flex items-center gap-1.5 rounded-lg bg-indigo-600 px-3 py-1.5 text-xs font-medium text-white hover:bg-indigo-500"
        >
          <RefreshCw className="h-3.5 w-3.5" />
          <span>Check Now</span>
        </button>
      </div>

      {/* Service Health Cards */}
      <div className="grid grid-cols-1 gap-4 md:grid-cols-2 lg:grid-cols-3">
        <HealthCard
          title="FastAPI Backend"
          status={appHealthQ.isError ? "unhealthy" : appHealthQ.data?.status || "unknown"}
          details={[
            ["Liveness", appHealthQ.data?.status || "Unavailable"],
          ]}
        />
        <HealthCard
          title="Apache Kafka (KRaft)"
          status={kafkaHealthQ.isError ? "unhealthy" : kafkaHealthQ.data?.status || "unknown"}
          details={[
            ["Brokers", displayValue(kafkaHealthQ.data?.broker_count)],
            ["API Producer Attempts", displayValue(kafkaMetricsQ.data?.total_publish_attempts)],
            ["Confirmed / Pending", `${displayValue(kafkaMetricsQ.data?.confirmed_deliveries)} / ${displayValue(kafkaMetricsQ.data?.pending_deliveries)}`],
          ]}
        />
        <HealthCard
          title="PostgreSQL 17"
          status={dbHealthQ.isError ? "unhealthy" : dbHealthQ.data?.status || "unknown"}
          details={[
            ["Query Check", dbHealthQ.data?.database_available ? "SELECT 1 OK" : "Unavailable"],
            ["Observed Latency", displayValue(dbHealthQ.data?.latency_ms, " ms")],
          ]}
        />
        <HealthCard
          title="AI Inference Service"
          status={
            aiHealthQ.isError
              ? "unhealthy"
              : aiHealthQ.data?.ai_provider === "mock" || aiHealthQ.data?.groq_available
              ? "healthy"
              : "degraded"
          }
          details={[
            ["Provider Mode", displayValue(aiHealthQ.data?.ai_provider)],
            ["Configured Model", displayValue(aiHealthQ.data?.configured_model)],
            ["Model Accessible", aiHealthQ.data ? String(aiHealthQ.data.model_accessible) : "Not available"],
          ]}
        />
        <HealthCard
          title="WebSocket Live Service"
          status={wsHealthQ.isError ? "unhealthy" : wsHealthQ.data?.status || "unknown"}
          details={[
            ["Browser Socket", wsClientStatus],
            ["Active Clients", displayValue(wsStatsQ.data?.active_connections)],
            ["Handoff Queue", displayValue(wsStatsQ.data?.handoff_queue_size)],
            ["Live Consumer Lag", displayValue(wsStatsQ.data?.consumer_lag)],
          ]}
        />
        <HealthCard
          title="Prometheus & Workers"
          status={
            monitoringOverviewQ.isError
              ? "unavailable"
              : monitoringOverviewQ.data?.prometheus_available
              ? monitoringOverviewQ.data?.services?.ai_worker === "healthy" &&
                monitoringOverviewQ.data?.services?.storage_consumer === "healthy"
                ? "healthy"
                : "degraded"
              : "unavailable"
          }
          details={[
            ["Prometheus", displayValue(monitoringOverviewQ.data?.services?.prometheus)],
            ["AI Worker (9101)", displayValue(monitoringOverviewQ.data?.services?.ai_worker)],
            ["Storage Worker (9102)", displayValue(monitoringOverviewQ.data?.services?.storage_consumer)],
            ["Circuit Breaker", displayValue(monitoringOverviewQ.data?.ai_worker?.circuit_breaker_state)],
            ["DLQ Published", displayValue(monitoringOverviewQ.data?.dlq_published_total)],
            [
              "Grafana",
              monitoringOverviewQ.data?.grafana_url ? (
                <a
                  href={monitoringOverviewQ.data.grafana_url}
                  target="_blank"
                  rel="noreferrer"
                  className="text-indigo-500 hover:underline"
                >
                  Open Dashboard ↗
                </a>
              ) : (
                "Not available"
              ),
            ],
          ]}
        />
      </div>

      {/* Kafka Consumer Lag Table */}
      <section className="rounded-xl border border-slate-200 bg-white p-4 dark:border-slate-800 dark:bg-[#0b1120]">
        <div className="mb-3 flex flex-wrap items-center justify-between gap-2">
          <h2 className="text-sm font-semibold">Kafka Consumer Group Lag</h2>
          <span className="text-xs text-slate-500">
            Last collected:{" "}
            {consumerLagQ.data?.last_collected_at
              ? new Date(consumerLagQ.data.last_collected_at).toLocaleTimeString()
              : "Not available"}
            {consumerLagQ.data?.stale ? " (stale)" : ""}
          </span>
        </div>
        {consumerLagQ.isError ? (
          <p className="text-sm text-rose-500">Unable to load consumer lag.</p>
        ) : !consumerLagQ.data?.groups?.length ? (
          <p className="text-sm text-slate-500">No consumer lag data available.</p>
        ) : (
          <div className="overflow-x-auto">
            <table className="w-full text-left text-xs">
              <thead className="border-b border-slate-200 text-slate-500 dark:border-slate-800">
                <tr>
                  <th className="py-2 pr-4">Consumer Group</th>
                  <th className="py-2 pr-4">State</th>
                  <th className="py-2 pr-4">Active Members</th>
                  <th className="py-2 pr-4">Total Lag</th>
                  <th className="py-2">Committed Offsets</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-200 dark:divide-slate-800">
                {consumerLagQ.data.groups.map((g) => (
                  <tr key={g.group_id}>
                    <td className="py-2.5 pr-4 font-mono font-medium">{g.group_id}</td>
                    <td className="py-2.5 pr-4">{g.state}</td>
                    <td className="py-2.5 pr-4">{g.active_members}</td>
                    <td className="py-2.5 pr-4 font-semibold">
                      {g.total_lag !== null && g.total_lag !== undefined
                        ? g.total_lag
                        : "Unknown"}
                    </td>
                    <td className="py-2.5 text-slate-500">
                      {g.has_unknown_offsets ? "Partial / Unknown" : "Known"}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>

      {/* Kafka Topics Table */}
      <section className="rounded-xl border border-slate-200 bg-white p-4 dark:border-slate-800 dark:bg-[#0b1120]">
        <h2 className="mb-3 text-sm font-semibold">Kafka Topic Metadata</h2>
        {kafkaTopicsQ.isError ? (
          <p className="text-sm text-rose-500">Unable to load Kafka topics.</p>
        ) : !kafkaTopicsQ.data?.topics?.length ? (
          <p className="text-sm text-slate-500">No topic metadata available.</p>
        ) : (
          <div className="overflow-x-auto">
            <table className="w-full text-left text-xs">
              <thead className="border-b border-slate-200 text-slate-500 dark:border-slate-800">
                <tr>
                  <th className="py-2 pr-4">Topic</th>
                  <th className="py-2 pr-4">Partitions</th>
                  <th className="py-2 pr-4">Replication Factor</th>
                  <th className="py-2">Leaders</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-200 dark:divide-slate-800">
                {kafkaTopicsQ.data.topics.map((t) => (
                  <tr key={t.name}>
                    <td className="py-2.5 pr-4 font-mono font-medium">{t.name}</td>
                    <td className="py-2.5 pr-4">{t.partition_count}</td>
                    <td className="py-2.5 pr-4">{t.replication_factor}</td>
                    <td className="py-2.5 font-mono">
                      {t.partitions.map((p) => `p${p.partition_id}:b${p.leader}`).join(", ")}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>
    </div>
  );
}

function HealthCard({ title, status, details }) {
  return (
    <div className="rounded-xl border border-slate-200 bg-white p-4 dark:border-slate-800 dark:bg-[#0b1120]">
      <div className="flex items-center justify-between gap-2">
        <h2 className="text-sm font-semibold">{title}</h2>
        <StatusBadge kind="health" value={status} />
      </div>
      <dl className="mt-3 space-y-1.5 text-xs">
        {details.map(([k, v]) => (
          <div key={k} className="flex items-center justify-between gap-2">
            <dt className="text-slate-500 dark:text-slate-400">{k}</dt>
            <dd className="font-medium text-slate-800 dark:text-slate-100">{v}</dd>
          </div>
        ))}
      </dl>
    </div>
  );
}
