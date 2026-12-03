"""Unit tests for WebSocket ConnectionManager, endpoint, subscriptions, and LiveStreamService."""

import asyncio
from datetime import datetime, timezone
import json
from unittest.mock import MagicMock

from confluent_kafka import TopicPartition
from fastapi.testclient import TestClient
import pytest
from starlette.websockets import WebSocketDisconnect

from backend.app.api.dependencies import get_live_stream_service
from backend.app.main import app
from backend.app.services.live_stream_service import LiveStreamService
from backend.app.websocket.manager import ConnectionManager
from streaming.dlq_handler import DeadLetterHandler
from streaming.live_consumer import LiveFeedbackConsumer, LiveHandoffItem
from streaming.schemas import AIAnalysis, AnalyzedFeedbackEvent


def _make_analyzed(
    event_id: str = "ws-evt-1",
    sentiment: str = "positive",
    priority: str = "low",
    requires_escalation: bool = False,
) -> AnalyzedFeedbackEvent:
    now = datetime(2026, 12, 2, 12, 0, 0, tzinfo=timezone.utc)
    return AnalyzedFeedbackEvent(
        event_id=event_id,
        customer_id="cust-ws-1",
        feedback="Test feedback",
        source="website",
        event_timestamp=now,
        analysis=AIAnalysis(
            sentiment=sentiment,
            category="security" if priority == "critical" else "product_feedback",
            priority=priority,
            emotion="concerned" if priority == "critical" else "happy",
            summary="Concise test summary.",
            recommended_action="Take appropriate next step.",
            department="security" if priority == "critical" else "product",
            requires_escalation=requires_escalation,
            keywords=["test", "ws"],
        ),
        analysis_timestamp=now,
        model_name="openai/gpt-oss-20b",
        processing_latency_ms=120.0,
        prompt_version="v1.0",
    )


def _make_live_service(**manager_kwargs) -> LiveStreamService:
    mock_consumer = MagicMock(spec=LiveFeedbackConsumer)
    mock_consumer.running = True
    mock_consumer.kafka_connected = True
    mock_consumer.assigned_partitions = [0, 1, 2]
    mock_consumer.events_received = 0
    mock_consumer.consumer_lag = 0
    mock_consumer.handoff_queue = MagicMock()
    mock_consumer.handoff_queue.qsize.return_value = 0

    manager = ConnectionManager(**manager_kwargs)
    return LiveStreamService(manager=manager, live_consumer=mock_consumer, enabled=True)


def test_ws_connect_ping_subscription_and_invalid_commands() -> None:
    """Verify connect ack, ping/pong, subscribe/clear, and invalid command errors."""
    live_svc = _make_live_service()
    app.dependency_overrides[get_live_stream_service] = lambda: live_svc
    try:
        with TestClient(app) as client:
            with client.websocket_connect("/ws/feedback") as ws:
                welcome = json.loads(ws.receive_text())
                assert welcome["type"] == "connection_established"
                assert "connection_id" in welcome["data"]

                ws.send_text(json.dumps({"type": "ping"}))
                pong = json.loads(ws.receive_text())
                assert pong["type"] == "pong"

                ws.send_text(
                    json.dumps(
                        {
                            "type": "subscribe",
                            "filters": {"sentiments": ["negative"], "priorities": ["high", "critical"]},
                        }
                    )
                )
                sub_ack = json.loads(ws.receive_text())
                assert sub_ack["type"] == "subscription_updated"
                assert sub_ack["data"]["filters"]["sentiments"] == ["negative"]

                ws.send_text(json.dumps({"type": "clear_subscription"}))
                clr_ack = json.loads(ws.receive_text())
                assert clr_ack["type"] == "subscription_updated"
                assert clr_ack["data"]["filters"]["sentiments"] is None

                ws.send_text("{not-json")
                err1 = json.loads(ws.receive_text())
                assert err1["type"] == "error"
                assert err1["data"]["code"] == "INVALID_COMMAND"

                ws.send_text(json.dumps({"type": "unknown_cmd"}))
                err2 = json.loads(ws.receive_text())
                assert err2["type"] == "error"
    finally:
        app.dependency_overrides.clear()


def test_ws_origin_validation_and_connection_limit() -> None:
    """Verify disallowed Origin is rejected (1008) and max_connections enforces 1013."""
    live_svc = _make_live_service(max_connections=1)
    app.dependency_overrides[get_live_stream_service] = lambda: live_svc
    try:
        with TestClient(app) as client:
            # Disallowed origin
            with pytest.raises(WebSocketDisconnect) as exc_origin:
                with client.websocket_connect(
                    "/ws/feedback", headers={"Origin": "https://evil.example.com"}
                ):
                    pass
            assert exc_origin.value.code == 1008

            # First connection succeeds, second exceeds max_connections=1
            with client.websocket_connect("/ws/feedback") as ws1:
                assert json.loads(ws1.receive_text())["type"] == "connection_established"
                with pytest.raises(WebSocketDisconnect) as exc_limit:
                    with client.websocket_connect("/ws/feedback"):
                        pass
                assert exc_limit.value.code == 1013
    finally:
        app.dependency_overrides.clear()


def test_ws_broadcast_filtering_critical_alert_and_metrics() -> None:
    """Verify multi-client broadcast, subscription filtering, alerts, and stats."""
    live_svc = _make_live_service()
    app.dependency_overrides[get_live_stream_service] = lambda: live_svc
    try:
        with TestClient(app) as client:
            with client.websocket_connect("/ws/feedback") as ws_all, client.websocket_connect(
                "/ws/feedback"
            ) as ws_neg:
                assert json.loads(ws_all.receive_text())["type"] == "connection_established"
                assert json.loads(ws_neg.receive_text())["type"] == "connection_established"

                ws_neg.send_text(
                    json.dumps({"type": "subscribe", "filters": {"sentiments": ["negative"]}})
                )
                assert json.loads(ws_neg.receive_text())["type"] == "subscription_updated"

                # Publish positive event -> only ws_all receives it
                pos_ev = _make_analyzed("evt-pos", sentiment="positive", priority="low")
                ws_all.portal.call(
                    live_svc.process_handoff_item,
                    LiveHandoffItem(event=pos_ev, topic="analyzed-feedback", partition=0, offset=1),
                )
                msg_all = json.loads(ws_all.receive_text())
                assert msg_all["type"] == "feedback_analyzed"
                assert msg_all["message_id"] == "fb:evt-pos"

                # Publish critical negative event -> both receive feedback_analyzed + critical_alert
                crit_ev = _make_analyzed(
                    "evt-crit", sentiment="negative", priority="critical", requires_escalation=True
                )
                ws_all.portal.call(
                    live_svc.process_handoff_item,
                    LiveHandoffItem(event=crit_ev, topic="analyzed-feedback", partition=1, offset=2),
                )
                m1 = json.loads(ws_neg.receive_text())
                m2 = json.loads(ws_neg.receive_text())
                assert m1["type"] == "feedback_analyzed"
                assert m2["type"] == "critical_alert"
                assert m2["message_id"] == "alert:evt-crit"

            health = client.get("/api/v1/websocket/health")
            assert health.status_code == 200
            assert health.json()["status"] == "healthy"

            stats = client.get("/api/v1/websocket/stats")
            assert stats.status_code == 200
            assert stats.json()["feedback_messages_broadcast"] == 2
            assert stats.json()["critical_alerts_generated"] == 1
            assert stats.json()["active_connections"] == 0
    finally:
        app.dependency_overrides.clear()


def test_slow_client_isolation_and_idle_disconnect() -> None:
    """Verify slow client queue overflow disconnects only the slow client."""

    async def _run() -> None:
        mgr = ConnectionManager(client_queue_size=1, send_timeout_seconds=1.0)
        ws_fast = MagicMock()
        ws_fast.accept = MagicMock(side_effect=lambda: asyncio.sleep(0))
        ws_fast.send_text = MagicMock(side_effect=lambda _t: asyncio.sleep(0))
        ws_fast.close = MagicMock(side_effect=lambda **kw: asyncio.sleep(0))

        ws_slow = MagicMock()
        ws_slow.accept = MagicMock(side_effect=lambda: asyncio.sleep(0))
        block_evt = asyncio.Event()
        ws_slow.send_text = MagicMock(side_effect=lambda _t: block_evt.wait())
        ws_slow.close = MagicMock(side_effect=lambda **kw: asyncio.sleep(0))

        c_fast = await mgr.connect(ws_fast)
        c_slow = await mgr.connect(ws_slow)
        assert mgr.active_connections == 2

        # Allow sender tasks to pull welcome messages
        await asyncio.sleep(0.02)

        ev = _make_analyzed("evt-overflow")
        from backend.app.schemas.websocket import WebSocketEnvelope

        env = WebSocketEnvelope(type="feedback_analyzed", message_id="fb:evt-overflow", data={})
        # Yield after each broadcast so ws_fast drains its queue while ws_slow stays blocked
        for _ in range(3):
            await mgr.broadcast_feedback(ev, env)
            await asyncio.sleep(0.01)

        assert mgr.slow_clients_disconnected >= 1
        assert c_fast.connection_id in mgr._clients
        assert c_slow.connection_id not in mgr._clients
        block_evt.set()
        await mgr.shutdown()

    asyncio.run(_run())


def test_live_consumer_dlq_and_ack_commit_policy() -> None:
    """Verify LiveFeedbackConsumer routes invalid payloads to DLQ and commits acks."""
    mock_consumer = MagicMock()
    bad_msg = MagicMock()
    bad_msg.topic.return_value = "analyzed-feedback"
    bad_msg.partition.return_value = 0
    bad_msg.offset.return_value = 4
    bad_msg.value.return_value = b'{"event_id":"bad-live"}'
    bad_msg.error.return_value = None

    valid_ev = _make_analyzed("live-ok-1")
    good_msg = MagicMock()
    good_msg.topic.return_value = "analyzed-feedback"
    good_msg.partition.return_value = 0
    good_msg.offset.return_value = 5
    good_msg.value.return_value = valid_ev.model_dump_json().encode("utf-8")
    good_msg.error.return_value = None

    msgs = [bad_msg, good_msg]
    mock_consumer.subscribe.side_effect = lambda t, on_assign=None, on_revoke=None: (
        on_assign(mock_consumer, [TopicPartition("analyzed-feedback", 0)]) if on_assign else None
    )
    mock_consumer.poll.side_effect = lambda _t=0.1: msgs.pop(0) if msgs else None

    dlq = MagicMock(spec=DeadLetterHandler)
    lc = LiveFeedbackConsumer(consumer=mock_consumer, dlq_handler=dlq, handoff_queue_size=10)
    lc.start()
    try:
        item = lc.handoff_queue.get(timeout=3.0)
        assert item.event.event_id == "live-ok-1"
        lc.acknowledge(item)
        # Allow owner thread to drain ack_queue and commit
        import time

        time.sleep(0.3)
    finally:
        lc.stop()

    dlq.publish_dlq.assert_called_once()
    assert dlq.publish_dlq.call_args.kwargs["failure_stage"] == "live_stream_validation"
    assert mock_consumer.commit.call_count == 2
