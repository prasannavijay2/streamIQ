import { X } from "lucide-react";
import { StatusBadge } from "./StatusBadge";
import { displayValue, formatLocalTime, formatUtcTime } from "../utils/formatters";

export function FeedbackDetailModal({ item, onClose }) {
  if (!item) return null;

  const analysis = item.analysis || item;
  const analyzedAt = item.analyzed_at || item.analysis_timestamp;
  const eventTs = item.event_timestamp || item.timestamp;

  return (
    <div
      role="dialog"
      aria-modal="true"
      aria-labelledby="feedback-detail-title"
      className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 p-4"
      onClick={onClose}
    >
      <div
        className="max-h-[90vh] w-full max-w-2xl overflow-y-auto rounded-xl border border-slate-200 bg-white p-6 shadow-xl dark:border-slate-800 dark:bg-[#0b1120]"
        onClick={(e) => e.stopPropagation()}
      >
        <div className="flex items-start justify-between gap-4 border-b border-slate-200 pb-3 dark:border-slate-800">
          <div>
            <h2 id="feedback-detail-title" className="text-base font-semibold">
              Feedback Details
            </h2>
            <p className="mt-0.5 font-mono text-xs text-slate-500 dark:text-slate-400">
              {item.event_id}
            </p>
          </div>
          <button
            type="button"
            onClick={onClose}
            aria-label="Close details"
            className="rounded-lg p-1.5 text-slate-500 hover:bg-slate-100 dark:hover:bg-slate-800"
          >
            <X className="h-4 w-4" />
          </button>
        </div>

        <div className="mt-4 space-y-4 text-sm">
          <div className="flex flex-wrap items-center gap-2">
            <StatusBadge kind="sentiment" value={analysis.sentiment} />
            <StatusBadge kind="priority" value={analysis.priority} />
            <span className="rounded-full border border-slate-300 px-2.5 py-0.5 text-xs dark:border-slate-700">
              {analysis.category}
            </span>
            <span className="rounded-full border border-slate-300 px-2.5 py-0.5 text-xs dark:border-slate-700">
              {analysis.department}
            </span>
            {analysis.requires_escalation && (
              <span className="rounded-full border border-rose-500/40 bg-rose-500/15 px-2.5 py-0.5 text-xs font-medium text-rose-500">
                Escalation Required
              </span>
            )}
          </div>

          <div className="rounded-lg border border-slate-200 bg-slate-50 p-3 dark:border-slate-800 dark:bg-slate-900/50">
            <p className="text-xs font-semibold uppercase tracking-wide text-slate-500">
              Original Feedback ({item.source} • {item.customer_id})
            </p>
            <p className="mt-1.5 whitespace-pre-wrap text-slate-800 dark:text-slate-100">
              {item.feedback}
            </p>
          </div>

          <div className="grid gap-3 sm:grid-cols-2">
            <div className="rounded-lg border border-slate-200 p-3 dark:border-slate-800">
              <p className="text-xs font-semibold text-slate-500">AI Summary</p>
              <p className="mt-1 text-slate-700 dark:text-slate-200">{analysis.summary}</p>
            </div>
            <div className="rounded-lg border border-slate-200 p-3 dark:border-slate-800">
              <p className="text-xs font-semibold text-slate-500">Recommended Action</p>
              <p className="mt-1 text-slate-700 dark:text-slate-200">
                {analysis.recommended_action}
              </p>
            </div>
          </div>

          <dl className="grid grid-cols-2 gap-3 rounded-lg border border-slate-200 p-3 text-xs dark:border-slate-800 sm:grid-cols-3">
            <div>
              <dt className="text-slate-500">Model</dt>
              <dd className="mt-0.5 font-mono">{displayValue(item.model_name)}</dd>
            </div>
            <div>
              <dt className="text-slate-500">Latency</dt>
              <dd className="mt-0.5">{displayValue(item.processing_latency_ms, " ms")}</dd>
            </div>
            <div>
              <dt className="text-slate-500">Tokens (In / Out / Total)</dt>
              <dd className="mt-0.5">
                {displayValue(item.input_tokens)} / {displayValue(item.output_tokens)} /{" "}
                {displayValue(item.total_tokens)}
              </dd>
            </div>
            <div>
              <dt className="text-slate-500">Event Time (Local)</dt>
              <dd className="mt-0.5">{formatLocalTime(eventTs)}</dd>
            </div>
            <div>
              <dt className="text-slate-500">Event Time (UTC)</dt>
              <dd className="mt-0.5 font-mono">{formatUtcTime(eventTs)}</dd>
            </div>
            <div>
              <dt className="text-slate-500">Analyzed Time</dt>
              <dd className="mt-0.5">{formatLocalTime(analyzedAt)}</dd>
            </div>
          </dl>
        </div>
      </div>
    </div>
  );
}
