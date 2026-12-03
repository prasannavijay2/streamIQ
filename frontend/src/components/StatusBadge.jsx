import {
  AlertTriangle,
  CheckCircle2,
  Clock,
  HelpCircle,
  MinusCircle,
  XCircle,
} from "lucide-react";
import { HEALTH_BADGE, PRIORITY_BADGE, SENTIMENT_BADGE } from "../utils/formatters";

const ICONS = {
  healthy: CheckCircle2,
  connected: CheckCircle2,
  positive: CheckCircle2,
  degraded: AlertTriangle,
  reconnecting: Clock,
  connecting: Clock,
  mixed: AlertTriangle,
  high: AlertTriangle,
  critical: AlertTriangle,
  unhealthy: XCircle,
  disconnected: XCircle,
  error: XCircle,
  negative: XCircle,
  neutral: MinusCircle,
  low: MinusCircle,
  medium: Clock,
  unknown: HelpCircle,
};

export function StatusBadge({ kind = "health", value }) {
  const normalized = String(value || "unknown").toLowerCase();
  const palette =
    kind === "sentiment"
      ? SENTIMENT_BADGE
      : kind === "priority"
      ? PRIORITY_BADGE
      : HEALTH_BADGE;
  const classes = palette[normalized] || HEALTH_BADGE.unknown;
  const Icon = ICONS[normalized] || HelpCircle;

  return (
    <span
      className={`inline-flex items-center gap-1.5 rounded-full border px-2.5 py-0.5 text-xs font-medium capitalize ${classes}`}
    >
      <Icon className="h-3.5 w-3.5 shrink-0" aria-hidden="true" />
      <span>{normalized}</span>
    </span>
  );
}
