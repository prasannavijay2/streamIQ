import { Suspense, lazy } from "react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { BrowserRouter, Route, Routes } from "react-router-dom";
import { DashboardLayout } from "./components/DashboardLayout";
import { ErrorBoundary } from "./components/ErrorBoundary";
import { ThemeProvider } from "./context/ThemeContext";
import { WebSocketProvider } from "./context/WebSocketContext";

const OverviewPage = lazy(() => import("./pages/OverviewPage"));
const LiveStreamPage = lazy(() => import("./pages/LiveStreamPage"));
const FeedbackExplorerPage = lazy(() => import("./pages/FeedbackExplorerPage"));
const AiInsightsPage = lazy(() => import("./pages/AiInsightsPage"));
const SystemHealthPage = lazy(() => import("./pages/SystemHealthPage"));
const SubmitFeedbackPage = lazy(() => import("./pages/SubmitFeedbackPage"));
const NotFoundPage = lazy(() => import("./pages/NotFoundPage"));

export function createAppQueryClient() {
  return new QueryClient({
    defaultOptions: {
      queries: {
        retry: (failureCount, error) => {
          if (error?.status && error.status >= 400 && error.status < 500) return false;
          return failureCount < 2;
        },
        refetchOnWindowFocus: false,
      },
    },
  });
}

const defaultQueryClient = createAppQueryClient();

export function AppRoutes() {
  return (
    <Suspense
      fallback={
        <div className="p-8 text-center text-sm text-slate-500">Loading view...</div>
      }
    >
      <Routes>
        <Route element={<DashboardLayout />}>
          <Route path="/" element={<OverviewPage />} />
          <Route path="/live" element={<LiveStreamPage />} />
          <Route path="/feedback" element={<FeedbackExplorerPage />} />
          <Route path="/ai-insights" element={<AiInsightsPage />} />
          <Route path="/system-health" element={<SystemHealthPage />} />
          <Route path="/submit-feedback" element={<SubmitFeedbackPage />} />
          <Route path="*" element={<NotFoundPage />} />
        </Route>
      </Routes>
    </Suspense>
  );
}

export default function App() {
  return (
    <ErrorBoundary>
      <ThemeProvider>
        <QueryClientProvider client={defaultQueryClient}>
          <WebSocketProvider>
            <BrowserRouter>
              <AppRoutes />
            </BrowserRouter>
          </WebSocketProvider>
        </QueryClientProvider>
      </ThemeProvider>
    </ErrorBoundary>
  );
}
