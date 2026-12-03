import { useState } from "react";
import {
  Activity,
  BarChart3,
  Brain,
  ChevronLeft,
  ChevronRight,
  Database,
  Menu,
  Moon,
  Radio,
  RefreshCw,
  Send,
  Sun,
  X,
} from "lucide-react";
import { NavLink, Outlet, useLocation } from "react-router-dom";
import { useTheme } from "../context/ThemeContext";
import { useWebSocket } from "../hooks/useWebSocket";
import { useLiveFeedback } from "../hooks/useLiveFeedback";
import { StatusBadge } from "./StatusBadge";

const NAV_ITEMS = [
  { to: "/", label: "Overview", icon: BarChart3 },
  { to: "/live", label: "Live Stream", icon: Radio },
  { to: "/feedback", label: "Feedback Explorer", icon: Database },
  { to: "/ai-insights", label: "AI Insights", icon: Brain },
  { to: "/system-health", label: "System Health", icon: Activity },
  { to: "/submit-feedback", label: "Submit Feedback", icon: Send },
];

export function DashboardLayout() {
  const [collapsed, setCollapsed] = useState(false);
  const [mobileOpen, setMobileOpen] = useState(false);
  const { theme, toggleTheme } = useTheme();
  const { status, manualReconnect } = useWebSocket();
  const { alerts } = useLiveFeedback();
  const location = useLocation();

  const currentNav = NAV_ITEMS.find((n) => n.to === location.pathname);
  const pageTitle = currentNav ? currentNav.label : "StreamIQ";
  const unreadAlerts = alerts.filter((a) => !a.read).length;

  const renderNavLinks = (onNavigate) => (
    <nav aria-label="Primary Navigation" className="space-y-1 px-2 py-3">
      {NAV_ITEMS.map(({ to, label, icon: Icon }) => (
        <NavLink
          key={to}
          to={to}
          end={to === "/"}
          onClick={onNavigate}
          className={({ isActive }) =>
            `flex items-center gap-3 rounded-lg px-3 py-2 text-sm font-medium transition ${
              isActive
                ? "bg-indigo-600 text-white"
                : "text-slate-600 hover:bg-slate-200/70 dark:text-slate-300 dark:hover:bg-slate-800/70"
            }`
          }
        >
          <Icon className="h-4 w-4 shrink-0" aria-hidden="true" />
          {!collapsed && <span>{label}</span>}
        </NavLink>
      ))}
    </nav>
  );

  return (
    <div className="flex min-h-screen bg-slate-50 text-slate-900 dark:bg-[#070b14] dark:text-slate-100">
      {/* Desktop Sidebar */}
      <aside
        className={`hidden border-r border-slate-200 bg-white dark:border-slate-800 dark:bg-[#0b1120] md:flex md:flex-col ${
          collapsed ? "w-16" : "w-60"
        } transition-all duration-150`}
      >
        <div className="flex h-16 items-center justify-between border-b border-slate-200 px-3 dark:border-slate-800">
          {!collapsed && (
            <div className="min-w-0">
              <div className="truncate text-base font-bold tracking-tight text-indigo-600 dark:text-indigo-400">
                StreamIQ
              </div>
              <div className="truncate text-[11px] text-slate-500 dark:text-slate-400">
                Real-Time AI Feedback Intelligence
              </div>
            </div>
          )}
          <button
            type="button"
            onClick={() => setCollapsed((c) => !c)}
            aria-label={collapsed ? "Expand sidebar" : "Collapse sidebar"}
            className="rounded-lg p-1.5 text-slate-500 hover:bg-slate-100 dark:hover:bg-slate-800"
          >
            {collapsed ? <ChevronRight className="h-4 w-4" /> : <ChevronLeft className="h-4 w-4" />}
          </button>
        </div>
        <div className="flex-1 overflow-y-auto">{renderNavLinks()}</div>
      </aside>

      {/* Mobile Navigation Drawer */}
      {mobileOpen && (
        <div className="fixed inset-0 z-40 flex md:hidden">
          <div
            className="fixed inset-0 bg-black/50"
            onClick={() => setMobileOpen(false)}
            aria-hidden="true"
          />
          <aside className="relative z-50 flex w-64 flex-col bg-white dark:bg-[#0b1120]">
            <div className="flex h-16 items-center justify-between border-b border-slate-200 px-4 dark:border-slate-800">
              <div>
                <div className="text-base font-bold text-indigo-600 dark:text-indigo-400">
                  StreamIQ
                </div>
                <div className="text-[11px] text-slate-500 dark:text-slate-400">
                  Real-Time AI Feedback Intelligence
                </div>
              </div>
              <button
                type="button"
                onClick={() => setMobileOpen(false)}
                aria-label="Close navigation menu"
                className="rounded-lg p-1.5 text-slate-500 hover:bg-slate-100 dark:hover:bg-slate-800"
              >
                <X className="h-4 w-4" />
              </button>
            </div>
            {renderNavLinks(() => setMobileOpen(false))}
          </aside>
        </div>
      )}

      {/* Main Content */}
      <div className="flex min-w-0 flex-1 flex-col">
        <header className="sticky top-0 z-20 flex h-16 items-center justify-between border-b border-slate-200 bg-white/90 px-4 backdrop-blur dark:border-slate-800 dark:bg-[#0b1120]/90 sm:px-6">
          <div className="flex items-center gap-3">
            <button
              type="button"
              onClick={() => setMobileOpen(true)}
              aria-label="Open navigation menu"
              className="rounded-lg p-1.5 text-slate-500 hover:bg-slate-100 dark:hover:bg-slate-800 md:hidden"
            >
              <Menu className="h-5 w-5" />
            </button>
            <h1 className="text-lg font-semibold tracking-tight">{pageTitle}</h1>
          </div>

          <div className="flex items-center gap-2.5">
            {unreadAlerts > 0 && (
              <NavLink
                to="/live"
                className="hidden rounded-full border border-rose-500/30 bg-rose-500/10 px-2.5 py-0.5 text-xs font-medium text-rose-500 sm:inline-flex"
              >
                {unreadAlerts} alert{unreadAlerts > 1 ? "s" : ""}
              </NavLink>
            )}
            <div className="flex items-center gap-1.5">
              <StatusBadge kind="health" value={status} />
              {status !== "connected" && (
                <button
                  type="button"
                  onClick={manualReconnect}
                  title="Reconnect WebSocket"
                  aria-label="Reconnect WebSocket"
                  className="rounded-lg p-1.5 text-slate-500 hover:bg-slate-100 dark:hover:bg-slate-800"
                >
                  <RefreshCw className="h-4 w-4" />
                </button>
              )}
            </div>
            <button
              type="button"
              onClick={toggleTheme}
              aria-label={`Switch to ${theme === "dark" ? "light" : "dark"} theme`}
              className="rounded-lg border border-slate-200 p-2 text-slate-600 hover:bg-slate-100 dark:border-slate-700 dark:text-slate-300 dark:hover:bg-slate-800"
            >
              {theme === "dark" ? <Sun className="h-4 w-4" /> : <Moon className="h-4 w-4" />}
            </button>
          </div>
        </header>

        <main className="flex-1 p-4 sm:p-6">
          <Outlet />
        </main>
      </div>
    </div>
  );
}
