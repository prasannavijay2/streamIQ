import { useWebSocketContext } from "../context/WebSocketContext";

export function useWebSocket() {
  const {
    status,
    connectionId,
    lastError,
    lastHeartbeatAt,
    manualReconnect,
    sendCommand,
    setServerSubscription,
  } = useWebSocketContext();

  return {
    status,
    connectionId,
    lastError,
    lastHeartbeatAt,
    manualReconnect,
    sendCommand,
    setServerSubscription,
  };
}
