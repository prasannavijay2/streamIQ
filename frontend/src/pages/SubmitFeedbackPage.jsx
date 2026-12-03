import { useEffect, useState } from "react";
import { CheckCircle2, Clock, Send } from "lucide-react";
import { Link } from "react-router-dom";
import { StatusBadge } from "../components/StatusBadge";
import { useLiveFeedback } from "../hooks/useLiveFeedback";
import { api } from "../services/api";
import { formatLocalTime } from "../utils/formatters";

const SYNTHETIC_TEMPLATES = [
  {
    label: "Positive",
    customer_id: "cust-demo-101",
    source: "website",
    feedback: "The new real-time analytics overview is super fast and easy to use!",
  },
  {
    label: "Technical",
    customer_id: "cust-demo-102",
    source: "mobile_app",
    feedback: "The mobile app crashes whenever I open the PDF invoice attachment.",
  },
  {
    label: "Payment",
    customer_id: "cust-demo-103",
    source: "website",
    feedback: "My credit card was charged twice for order #48219 and only one receipt shows up.",
  },
  {
    label: "Refund",
    customer_id: "cust-demo-104",
    source: "email",
    feedback: "Please cancel my renewal and issue a refund for the Pro plan charge.",
  },
  {
    label: "Critical Security",
    customer_id: "cust-demo-105",
    source: "support_chat",
    feedback: "I received a login alert from an unfamiliar IP in Frankfurt—please lock my sessions immediately!",
  },
];

export default function SubmitFeedbackPage() {
  const [customerId, setCustomerId] = useState("cust-demo-101");
  const [source, setSource] = useState("website");
  const [feedback, setFeedback] = useState("");
  const [submitting, setSubmitting] = useState(false);
  const [submitError, setSubmitError] = useState(null);
  const [kafkaReceipt, setKafkaReceipt] = useState(null);
  const [persistedRecord, setPersistedRecord] = useState(null);

  const { events } = useLiveFeedback();

  // Correlate by event_id (handles race even if WS event arrived before POST response resolved)
  const wsAnalyzedMatch = kafkaReceipt
    ? events.find((e) => e.event_id === kafkaReceipt.event_id) || null
    : null;

  useEffect(() => {
    if (!kafkaReceipt?.event_id || persistedRecord) return;
    let active = true;
    const pollDb = async () => {
      try {
        const rec = await api.getFeedbackById(kafkaReceipt.event_id);
        if (active) setPersistedRecord(rec);
      } catch {
        // 404 expected until storage consumer persists
      }
    };
    const timer = setInterval(pollDb, 2500);
    pollDb();
    return () => {
      active = false;
      clearInterval(timer);
    };
  }, [kafkaReceipt, persistedRecord]);

  const handleSubmit = async (e) => {
    e.preventDefault();
    if (submitting) return;
    setSubmitError(null);
    setKafkaReceipt(null);
    setPersistedRecord(null);

    if (!customerId.trim() || !feedback.trim()) {
      setSubmitError("Customer ID and feedback message are required.");
      return;
    }

    setSubmitting(true);
    try {
      const res = await api.submitFeedback({
        customer_id: customerId.trim(),
        source,
        feedback: feedback.trim(),
      });
      setKafkaReceipt(res);
    } catch (err) {
      if (err?.code === "KAFKA_DELIVERY_TIMEOUT" || err?.status === 504) {
        setSubmitError(
          "Delivery outcome is unknown (timeout). Check Feedback Explorer before retrying to avoid duplicates."
        );
      } else {
        setSubmitError(err?.message || "Failed to submit feedback.");
      }
    } finally {
      setSubmitting(false);
    }
  };

  const resolvedAnalysis = wsAnalyzedMatch?.analysis || persistedRecord;

  return (
    <div className="mx-auto max-w-3xl space-y-6">
      {/* Synthetic Templates */}
      <div className="rounded-xl border border-slate-200 bg-white p-4 dark:border-slate-800 dark:bg-[#0b1120]">
        <p className="mb-2 text-xs font-medium text-slate-500">
          Synthetic Example Templates:
        </p>
        <div className="flex flex-wrap gap-2">
          {SYNTHETIC_TEMPLATES.map((tpl) => (
            <button
              key={tpl.label}
              type="button"
              onClick={() => {
                setCustomerId(tpl.customer_id);
                setSource(tpl.source);
                setFeedback(tpl.feedback);
              }}
              className="rounded-lg border border-slate-200 px-2.5 py-1 text-xs font-medium hover:bg-slate-100 dark:border-slate-700 dark:hover:bg-slate-800"
            >
              {tpl.label}
            </button>
          ))}
        </div>
      </div>

      {/* Submission Form */}
      <form
        onSubmit={handleSubmit}
        className="space-y-4 rounded-xl border border-slate-200 bg-white p-6 dark:border-slate-800 dark:bg-[#0b1120]"
      >
        <div className="grid gap-4 sm:grid-cols-2">
          <div>
            <label htmlFor="customer-id" className="block text-xs font-medium text-slate-500">
              Customer ID (Synthetic)
            </label>
            <input
              id="customer-id"
              type="text"
              maxLength={128}
              required
              value={customerId}
              onChange={(e) => setCustomerId(e.target.value)}
              className="mt-1 w-full rounded-lg border border-slate-300 bg-transparent px-3 py-2 text-sm dark:border-slate-700"
            />
          </div>
          <div>
            <label htmlFor="feedback-source" className="block text-xs font-medium text-slate-500">
              Source
            </label>
            <select
              id="feedback-source"
              value={source}
              onChange={(e) => setSource(e.target.value)}
              className="mt-1 w-full rounded-lg border border-slate-300 bg-transparent px-3 py-2 text-sm dark:border-slate-700"
            >
              <option value="website">website</option>
              <option value="mobile_app">mobile_app</option>
              <option value="email">email</option>
              <option value="support_chat">support_chat</option>
            </select>
          </div>
        </div>

        <div>
          <label htmlFor="feedback-text" className="block text-xs font-medium text-slate-500">
            Feedback Message ({feedback.length} / 5000)
          </label>
          <textarea
            id="feedback-text"
            rows={4}
            maxLength={5000}
            required
            value={feedback}
            onChange={(e) => setFeedback(e.target.value)}
            placeholder="Enter synthetic customer feedback..."
            className="mt-1 w-full rounded-lg border border-slate-300 bg-transparent px-3 py-2 text-sm dark:border-slate-700"
          />
        </div>

        {submitError && (
          <div
            role="alert"
            className="rounded-lg border border-rose-500/30 bg-rose-500/10 p-3 text-xs text-rose-500"
          >
            {submitError}
          </div>
        )}

        <button
          type="submit"
          disabled={submitting}
          className="inline-flex items-center gap-2 rounded-lg bg-indigo-600 px-4 py-2 text-sm font-medium text-white hover:bg-indigo-500 disabled:opacity-50"
        >
          <Send className="h-4 w-4" />
          <span>{submitting ? "Publishing to Kafka..." : "Submit Feedback"}</span>
        </button>
      </form>

      {/* Processing Timeline */}
      {kafkaReceipt && (
        <section className="space-y-4 rounded-xl border border-slate-200 bg-white p-6 dark:border-slate-800 dark:bg-[#0b1120]">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <h2 className="text-sm font-semibold">Event Processing Timeline</h2>
            <span className="font-mono text-xs text-slate-500">{kafkaReceipt.event_id}</span>
          </div>

          <ol className="space-y-2.5 text-sm">
            <MilestoneRow done label="Feedback submitted to FastAPI" />
            <MilestoneRow
              done
              label={`Kafka publication confirmed (${kafkaReceipt.topic} p${kafkaReceipt.partition}:o${kafkaReceipt.offset} at ${formatLocalTime(kafkaReceipt.timestamp)})`}
            />
            <MilestoneRow
              done={Boolean(wsAnalyzedMatch)}
              label={
                wsAnalyzedMatch
                  ? `AI analysis received via WebSocket (${wsAnalyzedMatch.model_name}, ${wsAnalyzedMatch.processing_latency_ms} ms)`
                  : "Waiting for AI analysis event via WebSocket..."
              }
            />
            <MilestoneRow
              done={Boolean(persistedRecord)}
              label={
                persistedRecord
                  ? `Database persistence confirmed in PostgreSQL`
                  : "Waiting for PostgreSQL storage confirmation..."
              }
            />
          </ol>

          {resolvedAnalysis && (
            <div className="rounded-lg border border-slate-200 bg-slate-50 p-4 text-xs dark:border-slate-800 dark:bg-slate-900/40">
              <div className="flex flex-wrap items-center gap-2">
                <StatusBadge kind="sentiment" value={resolvedAnalysis.sentiment} />
                <StatusBadge kind="priority" value={resolvedAnalysis.priority} />
                <span>{resolvedAnalysis.category}</span>
                <span>• {resolvedAnalysis.department}</span>
              </div>
              <p className="mt-2 text-sm text-slate-800 dark:text-slate-100">
                {resolvedAnalysis.summary}
              </p>
              <p className="mt-1 text-slate-500">
                Action: {resolvedAnalysis.recommended_action}
              </p>
              {persistedRecord && (
                <Link
                  to={`/feedback?search=${encodeURIComponent(kafkaReceipt.customer_id)}`}
                  className="mt-2 inline-block font-medium text-indigo-500 hover:underline"
                >
                  View in Feedback Explorer →
                </Link>
              )}
            </div>
          )}
        </section>
      )}
    </div>
  );
}

function MilestoneRow({ done, label }) {
  return (
    <li className="flex items-center gap-2.5">
      {done ? (
        <CheckCircle2 className="h-4 w-4 shrink-0 text-emerald-500" />
      ) : (
        <Clock className="h-4 w-4 shrink-0 text-amber-500" />
      )}
      <span className={done ? "text-slate-800 dark:text-slate-100" : "text-slate-500"}>
        {label}
      </span>
    </li>
  );
}
