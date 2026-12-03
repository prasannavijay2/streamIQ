/** Shared formatting and badge styling helpers for StreamIQ. */

export function formatLocalTime(isoString) {
  if (!isoString) return "Not available";
  const d = new Date(isoString);
  if (Number.isNaN(d.getTime())) return "Not available";
  return d.toLocaleString();
}

export function formatUtcTime(isoString) {
  if (!isoString) return "Not available";
  const d = new Date(isoString);
  if (Number.isNaN(d.getTime())) return "Not available";
  return d.toISOString();
}

export function displayValue(val, suffix = "") {
  if (val === null || val === undefined || val === "") return "Not available";
  return `${val}${suffix}`;
}

export const SENTIMENT_BADGE = {
  positive: "bg-emerald-500/15 text-emerald-600 dark:text-emerald-400 border-emerald-500/30",
  negative: "bg-rose-500/15 text-rose-600 dark:text-rose-400 border-rose-500/30",
  neutral: "bg-slate-500/15 text-slate-600 dark:text-slate-300 border-slate-500/30",
  mixed: "bg-amber-500/15 text-amber-600 dark:text-amber-400 border-amber-500/30",
};

export const PRIORITY_BADGE = {
  low: "bg-slate-500/15 text-slate-600 dark:text-slate-300 border-slate-500/30",
  medium: "bg-blue-500/15 text-blue-600 dark:text-blue-400 border-blue-500/30",
  high: "bg-orange-500/15 text-orange-600 dark:text-orange-400 border-orange-500/30",
  critical: "bg-red-500/15 text-red-600 dark:text-red-400 border-red-500/40",
};

export const HEALTH_BADGE = {
  healthy: "bg-emerald-500/15 text-emerald-600 dark:text-emerald-400 border-emerald-500/30",
  connected: "bg-emerald-500/15 text-emerald-600 dark:text-emerald-400 border-emerald-500/30",
  degraded: "bg-amber-500/15 text-amber-600 dark:text-amber-400 border-amber-500/30",
  reconnecting: "bg-amber-500/15 text-amber-600 dark:text-amber-400 border-amber-500/30",
  connecting: "bg-blue-500/15 text-blue-600 dark:text-blue-400 border-blue-500/30",
  unhealthy: "bg-rose-500/15 text-rose-600 dark:text-rose-400 border-rose-500/30",
  disconnected: "bg-rose-500/15 text-rose-600 dark:text-rose-400 border-rose-500/30",
  error: "bg-rose-500/15 text-rose-600 dark:text-rose-400 border-rose-500/30",
  unknown: "bg-slate-500/15 text-slate-600 dark:text-slate-300 border-slate-500/30",
};
