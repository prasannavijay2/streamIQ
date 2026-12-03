import { AlertOctagon, Check, ExternalLink, X } from "lucide-react";
import { Link } from "react-router-dom";
import { StatusBadge } from "./StatusBadge";
import { formatLocalTime } from "../utils/formatters";

export function CriticalAlertPanel({ alerts, onMarkRead, onDismiss, maxItems = 10 }) {
  const displayed = alerts.slice(0, maxItems);

  return (
    <section
      aria-label="Critical Alerts"
      className="rounded-xl border border-slate-200 bg-white p-4 dark:border-slate-800 dark:bg-[#0b1120]"
    >
      <div className="mb-3 flex items-center justify-between">
        <div className="flex items-center gap-2">
          <AlertOctagon className="h-4 w-4 text-rose-500" aria-hidden="true" />
          <h2 className="text-sm font-semibold">Critical Alerts</h2>
          <span className="rounded-full bg-rose-500/15 px-2 py-0.5 text-xs font-medium text-rose-500">
            {alerts.filter((a) => !a.read).length} unread
          </span>
        </div>
        <span className="text-[11px] text-slate-500 dark:text-slate-400">
          Local UI state only
        </span>
      </div>

      {displayed.length === 0 ? (
        <p className="py-6 text-center text-sm text-slate-500 dark:text-slate-400">
          No critical alerts received in this session.
        </p>
      ) : (
        <ul className="space-y-2.5">
          {displayed.map((alert) => (
            <li
              key={alert.message_id}
              className={`rounded-lg border p-3 text-sm transition ${
                alert.read
                  ? "border-slate-200 bg-slate-50/50 opacity-75 dark:border-slate-800 dark:bg-slate-900/40"
                  : "border-rose-500/30 bg-rose-500/5"
              }`}
            >
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div className="flex items-center gap-2">
                  <StatusBadge kind="priority" value={alert.priority} />
                  <span className="text-xs font-medium uppercase tracking-wide text-slate-500 dark:text-slate-400">
                    {alert.category} • {alert.department}
                  </span>
                </div>
                <div className="flex items-center gap-1">
                  {!alert.read && onMarkRead && (
                    <button
                      type="button"
                      onClick={() => onMarkRead(alert.message_id)}
                      title="Mark read locally"
                      className="rounded p-1 text-slate-500 hover:bg-slate-200 dark:hover:bg-slate-800"
                    >
                      <Check className="h-3.5 w-3.5" />
                    </button>
                  )}
                  {onDismiss && (
                    <button
                      type="button"
                      onClick={() => onDismiss(alert.message_id)}
                      title="Dismiss locally"
                      className="rounded p-1 text-slate-500 hover:bg-slate-200 dark:hover:bg-slate-800"
                    >
                      <X className="h-3.5 w-3.5" />
                    </button>
                  )}
                </div>
              </div>
              <p className="mt-1.5 font-medium text-slate-800 dark:text-slate-100">
                {alert.summary}
              </p>
              <p className="mt-1 text-xs text-slate-600 dark:text-slate-300">
                Action: {alert.recommended_action}
              </p>
              <div className="mt-2 flex items-center justify-between text-xs text-slate-500 dark:text-slate-400">
                <span>{formatLocalTime(alert.timestamp)}</span>
                <Link
                  to={`/feedback?search=${encodeURIComponent(alert.customer_id || "")}`}
                  className="inline-flex items-center gap-1 text-indigo-500 hover:underline"
                >
                  <span>Inspect</span>
                  <ExternalLink className="h-3 w-3" />
                </Link>
              </div>
            </li>
          ))}
        </ul>
      )}
    </section>
  );
}
