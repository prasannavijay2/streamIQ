import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import { useQueryClient } from "@tanstack/react-query";
import { APP_CONFIG } from "../services/config";

const WebSocketContext = createContext(null);
const MAX_ALERTS = 100;

export function WebSocketProvider({ children, wsUrl = APP_CONFIG.wsUrl }) {
  const queryClient = useQueryClient();

  const [status, setStatus] = useState("connecting"); // connecting | connected | reconnecting | disconnected | error
  const [connectionId, setConnectionId] = useState(null);
  const [lastError, setLastError] = useState(null);
  const [lastHeartbeatAt, setLastHeartbeatAt] = useState(null);

  // Bounded deduplicated live events (newest first)
  const [events, setEvents] = useState([]);
  const [pausedSnapshot, setPausedSnapshot] = useState(null);
  const [isPaused, setIsPaused] = useState(false);

  // Bounded deduplicated critical alerts
  const [alerts, setAlerts] = useState([]);
  const [sessionEventCount, setSessionEventCount] = useState(0);
  const [lastEventAt, setLastEventAt] = useState(null);
  const [recentRatePerMin, setRecentRatePerMin] = useState(0);

  const socketRef = useRef(null);
  const mountedRef = useRef(false);
  const reconnectAttemptRef = useRef(0);
  const reconnectTimerRef = useRef(null);
  const reconcileTimerRef = useRef(null);
  const analyticsThrottleRef = useRef(0);
  const activeFiltersRef = useRef(null);
  const arrivalTimestampsRef = useRef([]);

  const scheduleReconciliation = useCallback(() => {
    queryClient.invalidateQueries({ queryKey: ["feedback"] });
    queryClient.invalidateQueries({ queryKey: ["analytics"] });
    if (reconcileTimerRef.current) {
      clearTimeout(reconcileTimerRef.current);
    }
    reconcileTimerRef.current = setTimeout(() => {
      queryClient.invalidateQueries({ queryKey: ["feedback"] });
      queryClient.invalidateQueries({ queryKey: ["analytics"] });
    }, 2500);
  }, [queryClient]);

  const throttledAnalyticsRefresh = useCallback(() => {
    const now = Date.now();
    if (now - analyticsThrottleRef.current >= 4000) {
      analyticsThrottleRef.current = now;
      queryClient.invalidateQueries({ queryKey: ["analytics"] });
      queryClient.invalidateQueries({ queryKey: ["feedback"] });
    }
  }, [queryClient]);

  const sendCommand = useCallback((cmd) => {
    const ws = socketRef.current;
    if (ws && ws.readyState === WebSocket.OPEN) {
      ws.send(JSON.stringify(cmd));
      return true;
    }
    return false;
  }, []);

  const connectSocket = useCallback(() => {
    if (!mountedRef.current) return;
    if (reconnectTimerRef.current) {
      clearTimeout(reconnectTimerRef.current);
      reconnectTimerRef.current = null;
    }

    const prev = socketRef.current;
    if (prev && (prev.readyState === WebSocket.OPEN || prev.readyState === WebSocket.CONNECTING)) {
      prev.close(1000, "Replacing socket");
    }

    setStatus(reconnectAttemptRef.current > 0 ? "reconnecting" : "connecting");
    const ws = new WebSocket(wsUrl);
    socketRef.current = ws;

    ws.onopen = () => {
      if (!mountedRef.current || socketRef.current !== ws) return;
      reconnectAttemptRef.current = 0;
      setLastError(null);
      setStatus("connected");
      if (activeFiltersRef.current) {
        ws.send(JSON.stringify({ type: "subscribe", filters: activeFiltersRef.current }));
      }
      scheduleReconciliation();
    };

    ws.onmessage = (rawEvt) => {
      if (!mountedRef.current || socketRef.current !== ws) return;
      let msg;
      try {
        msg = JSON.parse(rawEvt.data);
      } catch {
        return;
      }

      if (msg.type === "connection_established") {
        setConnectionId(msg.data?.connection_id || null);
      } else if (msg.type === "heartbeat") {
        setLastHeartbeatAt(msg.timestamp || new Date().toISOString());
        if (ws.readyState === WebSocket.OPEN) {
          ws.send(JSON.stringify({ type: "heartbeat_ack" }));
        }
      } else if (msg.type === "feedback_analyzed" && msg.data?.event) {
        const incoming = msg.data.event;
        const kafkaMeta = msg.data.kafka || null;
        const enriched = {
          ...incoming,
          _kafka: kafkaMeta,
          _receivedAt: new Date().toISOString(),
          _wsMessageId: msg.message_id,
        };

        const nowMs = Date.now();
        const cutoff = nowMs - 60000;
        arrivalTimestampsRef.current = [
          ...arrivalTimestampsRef.current.filter((t) => t > cutoff),
          nowMs,
        ];
        setRecentRatePerMin(arrivalTimestampsRef.current.length);
        setLastEventAt(enriched._receivedAt);
        setSessionEventCount((c) => c + 1);

        setEvents((prevList) => {
          if (prevList.some((e) => e.event_id === enriched.event_id)) {
            return prevList;
          }
          const next = [enriched, ...prevList];
          if (next.length > APP_CONFIG.maxLiveEvents) {
            return next.slice(0, APP_CONFIG.maxLiveEvents);
          }
          return next;
        });
        throttledAnalyticsRefresh();
      } else if (msg.type === "critical_alert" && msg.data) {
        const alertItem = {
          message_id: msg.message_id || `alert:${msg.data.event_id}`,
          ...msg.data,
          read: false,
        };
        setAlerts((prevAlerts) => {
          if (prevAlerts.some((a) => a.message_id === alertItem.message_id)) {
            return prevAlerts;
          }
          const next = [alertItem, ...prevAlerts];
          return next.length > MAX_ALERTS ? next.slice(0, MAX_ALERTS) : next;
        });
      } else if (msg.type === "error") {
        setLastError(msg.data?.message || "WebSocket protocol error");
      }
    };

    ws.onerror = () => {
      if (!mountedRef.current || socketRef.current !== ws) return;
      setStatus("error");
      setLastError("WebSocket connection error");
    };

    ws.onclose = () => {
      if (!mountedRef.current || socketRef.current !== ws) return;
      setConnectionId(null);
      const attempt = reconnectAttemptRef.current;
      const base = Math.min(APP_CONFIG.wsReconnectMaxMs, 1000 * 2 ** attempt);
      const jitter = Math.floor(Math.random() * 500);
      reconnectAttemptRef.current += 1;
      setStatus("reconnecting");
      reconnectTimerRef.current = setTimeout(() => {
        connectSocket();
      }, base + jitter);
    };
  }, [wsUrl, scheduleReconciliation, throttledAnalyticsRefresh]);

  useEffect(() => {
    mountedRef.current = true;
    connectSocket();

    return () => {
      mountedRef.current = false;
      if (reconnectTimerRef.current) clearTimeout(reconnectTimerRef.current);
      if (reconcileTimerRef.current) clearTimeout(reconcileTimerRef.current);
      if (socketRef.current) {
        const s = socketRef.current;
        socketRef.current = null;
        s.close(1000, "Component unmount");
      }
    };
  }, [connectSocket]);

  const manualReconnect = useCallback(() => {
    reconnectAttemptRef.current = 0;
    connectSocket();
  }, [connectSocket]);

  const togglePause = useCallback(() => {
    setIsPaused((prev) => {
      if (!prev) {
        setPausedSnapshot(events);
        return true;
      }
      setPausedSnapshot(null);
      return false;
    });
  }, [events]);

  const clearEvents = useCallback(() => {
    setEvents([]);
    setPausedSnapshot(null);
    setSessionEventCount(0);
    arrivalTimestampsRef.current = [];
    setRecentRatePerMin(0);
  }, []);

  const markAlertRead = useCallback((messageId) => {
    setAlerts((prev) =>
      prev.map((a) => (a.message_id === messageId ? { ...a, read: true } : a))
    );
  }, []);

  const dismissAlert = useCallback((messageId) => {
    setAlerts((prev) => prev.filter((a) => a.message_id !== messageId));
  }, []);

  const setServerSubscription = useCallback(
    (filters) => {
      activeFiltersRef.current = filters;
      if (filters) {
        return sendCommand({ type: "subscribe", filters });
      }
      return sendCommand({ type: "clear_subscription" });
    },
    [sendCommand]
  );

  const visibleEvents = isPaused && pausedSnapshot !== null ? pausedSnapshot : events;

  const value = useMemo(
    () => ({
      status,
      connectionId,
      lastError,
      lastHeartbeatAt,
      events,
      visibleEvents,
      alerts,
      sessionEventCount,
      lastEventAt,
      recentRatePerMin,
      isPaused,
      togglePause,
      clearEvents,
      manualReconnect,
      sendCommand,
      setServerSubscription,
      markAlertRead,
      dismissAlert,
    }),
    [
      status,
      connectionId,
      lastError,
      lastHeartbeatAt,
      events,
      visibleEvents,
      alerts,
      sessionEventCount,
      lastEventAt,
      recentRatePerMin,
      isPaused,
      togglePause,
      clearEvents,
      manualReconnect,
      sendCommand,
      setServerSubscription,
      markAlertRead,
      dismissAlert,
    ]
  );

  return <WebSocketContext.Provider value={value}>{children}</WebSocketContext.Provider>;
}

export function useWebSocketContext() {
  const ctx = useContext(WebSocketContext);
  if (!ctx) throw new Error("useWebSocketContext must be used inside WebSocketProvider");
  return ctx;
}
