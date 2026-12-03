import { useEffect, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { RefreshCw, RotateCcw, Search } from "lucide-react";
import { useSearchParams } from "react-router-dom";
import { FeedbackDetailModal } from "../components/FeedbackDetailModal";
import { StatusBadge } from "../components/StatusBadge";
import { api } from "../services/api";
import { formatLocalTime } from "../utils/formatters";

export default function FeedbackExplorerPage() {
  const [searchParams] = useSearchParams();
  const [page, setPage] = useState(1);
  const [pageSize] = useState(15);
  const [searchInput, setSearchInput] = useState(searchParams.get("search") || "");
  const [debouncedSearch, setDebouncedSearch] = useState(searchParams.get("search") || "");
  const [sentiment, setSentiment] = useState("");
  const [category, setCategory] = useState("");
  const [priority, setPriority] = useState("");
  const [sortBy, setSortBy] = useState("event_timestamp");
  const [sortOrder, setSortOrder] = useState("desc");
  const [selectedItem, setSelectedItem] = useState(null);

  useEffect(() => {
    const t = setTimeout(() => {
      setDebouncedSearch(searchInput);
      setPage(1);
    }, 350);
    return () => clearTimeout(t);
  }, [searchInput]);

  const queryParams = {
    page,
    page_size: pageSize,
    search: debouncedSearch || undefined,
    sentiment: sentiment || undefined,
    category: category || undefined,
    priority: priority || undefined,
    sort_by: sortBy,
    sort_order: sortOrder,
  };

  const feedbackQ = useQuery({
    queryKey: ["feedback", "explorer", queryParams],
    queryFn: ({ signal }) => api.getFeedbackList(queryParams, signal),
    placeholderData: (prev) => prev,
  });

  const resetFilters = () => {
    setSearchInput("");
    setDebouncedSearch("");
    setSentiment("");
    setCategory("");
    setPriority("");
    setSortBy("event_timestamp");
    setSortOrder("desc");
    setPage(1);
  };

  const data = feedbackQ.data;

  return (
    <div className="space-y-4">
      {/* Filter Bar */}
      <div className="flex flex-wrap items-center gap-3 rounded-xl border border-slate-200 bg-white p-4 text-xs dark:border-slate-800 dark:bg-[#0b1120]">
        <div className="relative flex-1 min-w-[200px]">
          <Search className="absolute left-2.5 top-2.5 h-3.5 w-3.5 text-slate-400" />
          <input
            type="text"
            aria-label="Search feedback"
            placeholder="Search feedback or summary..."
            value={searchInput}
            onChange={(e) => setSearchInput(e.target.value)}
            className="w-full rounded-lg border border-slate-300 bg-transparent py-1.5 pl-8 pr-3 dark:border-slate-700"
          />
        </div>

        <select
          aria-label="Sentiment filter"
          value={sentiment}
          onChange={(e) => {
            setSentiment(e.target.value);
            setPage(1);
          }}
          className="rounded-lg border border-slate-300 bg-transparent px-2.5 py-1.5 dark:border-slate-700"
        >
          <option value="">All Sentiments</option>
          <option value="positive">positive</option>
          <option value="negative">negative</option>
          <option value="neutral">neutral</option>
          <option value="mixed">mixed</option>
        </select>

        <select
          aria-label="Priority filter"
          value={priority}
          onChange={(e) => {
            setPriority(e.target.value);
            setPage(1);
          }}
          className="rounded-lg border border-slate-300 bg-transparent px-2.5 py-1.5 dark:border-slate-700"
        >
          <option value="">All Priorities</option>
          <option value="low">low</option>
          <option value="medium">medium</option>
          <option value="high">high</option>
          <option value="critical">critical</option>
        </select>

        <select
          aria-label="Sort by"
          value={sortBy}
          onChange={(e) => setSortBy(e.target.value)}
          className="rounded-lg border border-slate-300 bg-transparent px-2.5 py-1.5 dark:border-slate-700"
        >
          <option value="event_timestamp">Event Time</option>
          <option value="analyzed_at">Analyzed Time</option>
          <option value="processing_latency_ms">Latency</option>
          <option value="priority">Priority</option>
          <option value="sentiment">Sentiment</option>
        </select>

        <select
          aria-label="Sort order"
          value={sortOrder}
          onChange={(e) => setSortOrder(e.target.value)}
          className="rounded-lg border border-slate-300 bg-transparent px-2.5 py-1.5 dark:border-slate-700"
        >
          <option value="desc">Newest / Desc</option>
          <option value="asc">Oldest / Asc</option>
        </select>

        <button
          type="button"
          onClick={resetFilters}
          className="inline-flex items-center gap-1 rounded-lg border border-slate-300 px-2.5 py-1.5 hover:bg-slate-100 dark:border-slate-700 dark:hover:bg-slate-800"
        >
          <RotateCcw className="h-3.5 w-3.5" />
          <span>Reset</span>
        </button>

        <button
          type="button"
          onClick={() => feedbackQ.refetch()}
          className="inline-flex items-center gap-1 rounded-lg bg-indigo-600 px-2.5 py-1.5 font-medium text-white hover:bg-indigo-500"
        >
          <RefreshCw className={`h-3.5 w-3.5 ${feedbackQ.isFetching ? "animate-spin" : ""}`} />
          <span>Refresh</span>
        </button>
      </div>

      {/* Table */}
      <div className="overflow-x-auto rounded-xl border border-slate-200 bg-white dark:border-slate-800 dark:bg-[#0b1120]">
        {feedbackQ.isLoading ? (
          <div className="p-8 text-center text-sm text-slate-500">Loading persisted feedback...</div>
        ) : feedbackQ.isError ? (
          <div className="p-8 text-center text-sm text-rose-500">
            Failed to load feedback: {feedbackQ.error.message}
          </div>
        ) : !data || data.items.length === 0 ? (
          <div className="p-8 text-center text-sm text-slate-500">
            No feedback records match the current filters.
          </div>
        ) : (
          <table className="w-full border-collapse text-left text-xs">
            <thead className="border-b border-slate-200 bg-slate-50 text-slate-500 dark:border-slate-800 dark:bg-slate-900/50 dark:text-slate-400">
              <tr>
                <th className="px-4 py-3 font-medium">Event</th>
                <th className="px-4 py-3 font-medium">Feedback</th>
                <th className="px-4 py-3 font-medium">Sentiment</th>
                <th className="px-4 py-3 font-medium">Priority</th>
                <th className="px-4 py-3 font-medium">Category</th>
                <th className="px-4 py-3 font-medium">Source</th>
                <th className="px-4 py-3 font-medium">Timestamp</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-200 dark:divide-slate-800">
              {data.items.map((item) => (
                <tr
                  key={item.event_id}
                  onClick={() => setSelectedItem(item)}
                  className="cursor-pointer hover:bg-slate-50 dark:hover:bg-slate-800/40"
                >
                  <td className="px-4 py-3 font-mono text-[11px] text-slate-500">
                    <div>{item.event_id.slice(0, 8)}...</div>
                    <div>{item.customer_id}</div>
                  </td>
                  <td className="max-w-md px-4 py-3 text-sm text-slate-800 dark:text-slate-100">
                    <p className="line-clamp-2">{item.feedback}</p>
                  </td>
                  <td className="px-4 py-3">
                    <StatusBadge kind="sentiment" value={item.sentiment} />
                  </td>
                  <td className="px-4 py-3">
                    <StatusBadge kind="priority" value={item.priority} />
                  </td>
                  <td className="px-4 py-3 text-slate-600 dark:text-slate-300">
                    {item.category}
                  </td>
                  <td className="px-4 py-3 text-slate-500">{item.source}</td>
                  <td className="px-4 py-3 text-slate-500">
                    {formatLocalTime(item.event_timestamp)}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </div>

      {/* Pagination */}
      {data && data.total_records > 0 && (
        <div className="flex items-center justify-between text-xs text-slate-500">
          <span>
            Page {data.page} of {data.total_pages} ({data.total_records} total records)
          </span>
          <div className="flex gap-2">
            <button
              type="button"
              disabled={!data.has_previous}
              onClick={() => setPage((p) => Math.max(1, p - 1))}
              className="rounded-lg border border-slate-300 px-3 py-1.5 disabled:opacity-40 dark:border-slate-700"
            >
              Previous
            </button>
            <button
              type="button"
              disabled={!data.has_next}
              onClick={() => setPage((p) => p + 1)}
              className="rounded-lg border border-slate-300 px-3 py-1.5 disabled:opacity-40 dark:border-slate-700"
            >
              Next
            </button>
          </div>
        </div>
      )}

      <FeedbackDetailModal item={selectedItem} onClose={() => setSelectedItem(null)} />
    </div>
  );
}
