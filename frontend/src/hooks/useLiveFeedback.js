import { useWebSocketContext } from "../context/WebSocketContext";

export function useLiveFeedback() {
  const {
    events,
    visibleEvents,
    alerts,
    sessionEventCount,
    lastEventAt,
    recentRatePerMin,
    isPaused,
    togglePause,
    clearEvents,
    markAlertRead,
    dismissAlert,
  } = useWebSocketContext();

  return {
    events,
    visibleEvents,
    alerts,
    sessionEventCount,
    lastEventAt,
    recentRatePerMin,
    isPaused,
    togglePause,
    clearEvents,
    markAlertRead,
    dismissAlert,
  };
}
