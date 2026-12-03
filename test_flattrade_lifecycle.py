import asyncio
import json
import threading
import unittest
from unittest.mock import AsyncMock, Mock, patch

import main
from flattrade import flattrade_websocket as stream


class FlattradeLifecycleTests(unittest.IsolatedAsyncioTestCase):
    async def test_virtual_level_changes_notify_ui_only_when_revision_changes(self):
        request = AsyncMock(side_effect=[
            {"lots": [], "virtualLevelsRevision": "first"},
            {"lots": [], "virtualLevelsRevision": "first"},
            {"lots": [], "virtualLevelsRevision": "second"},
        ])
        broadcast = AsyncMock()
        with patch.object(stream, "_risk_request", request), \
             patch.object(stream, "_broadcast_message", broadcast), \
             patch.object(stream, "lot_monitor", stream.RiskMonitor()), \
             patch.object(stream, "virtual_levels_revision", None, create=True):
            await stream._sync_lot_rules()
            await stream._sync_lot_rules()
            await stream._sync_lot_rules()
        messages = [json.loads(call.args[0]) for call in broadcast.await_args_list]
        self.assertEqual(sum(message["type"] == "virtual_levels_changed" for message in messages), 2)

    async def test_new_client_is_asked_to_reload_virtual_levels(self):
        class Client:
            send = AsyncMock()

            def __aiter__(self):
                return self

            async def __anext__(self):
                raise StopAsyncIteration

        client = Client()
        with patch.object(stream, "connected_clients", set()), \
             patch.object(stream, "client_subscriptions", {}), \
             patch.object(stream, "stream_health", {"authenticated": False}):
            await stream.websocket_server(client)
        messages = [json.loads(call.args[0]) for call in client.send.await_args_list]
        self.assertIn({"type": "virtual_levels_changed"}, messages)

    async def test_authenticated_reconnect_requests_immediate_api_reconciliation(self):
        request = AsyncMock(return_value={"accepted": True})
        with patch.object(stream, "_risk_request", request):
            await stream._notify_reconciliation_after_connect()
        request.assert_awaited_once_with("POST", "/reconcile")

    async def test_risk_request_supplies_origin_and_internal_token(self):
        response = Mock()
        response.json.return_value = {"accepted": True}
        with patch.object(stream, "WEBSOCKET_INTERNAL_TOKEN", "test-token"), \
             patch.object(stream, "WS_ALLOWED_ORIGIN", "https://trade.example.com"), \
             patch.object(stream.requests, "request", return_value=response) as request:
            await stream._risk_request("POST", "/reconcile")
        self.assertEqual(request.call_args.kwargs["headers"], {
            "X-Steadfast-Internal-Token": "test-token", "Origin": "https://trade.example.com",
        })

    async def test_reconnect_signal_retries_after_http_failure(self):
        response = Mock(status_code=403)
        request = AsyncMock(side_effect=[
            stream.requests.exceptions.HTTPError(response=response), {"accepted": True},
        ])
        with patch.object(stream, "_risk_request", request), \
             patch.object(stream.asyncio, "sleep", new=AsyncMock()) as sleep, \
             self.assertLogs(level="WARNING") as logs:
            await stream._retry_reconciliation_signal()
        self.assertEqual(request.await_count, 2)
        sleep.assert_awaited_once()
        self.assertTrue(any("status=403" in entry for entry in logs.output))

    async def test_lot_stop_loss_hit_is_sent_to_the_api_immediately_with_the_quote_time(self):
        lot_monitor = stream.RiskMonitor()
        lot_monitor.sync([{
            "tsym": "NIFTYCE:A1:L1", "instrument": "NFO|123", "side": "long", "entry": 100.0, "mode": "static",
            "slPrice": 90.0, "slPoints": None, "targetPrice": None, "trailPoints": None, "rev": "90||long|75",
        }])
        symbol_monitor = stream.RiskMonitor()
        request = AsyncMock(return_value={"handled": True})
        with patch.object(stream, "lot_monitor", lot_monitor), \
             patch.object(stream, "risk_monitor", symbol_monitor), \
             patch.object(stream, "_risk_request", request), \
             patch.object(stream.time, "time", return_value=1700000000.5):
            stream._process_risk_quote({"tk": "123", "lp": "89.5"})
            await asyncio.sleep(0)
            await asyncio.sleep(0)

        request.assert_awaited_once_with("POST", "/lots/trigger", json={
            "lotId": "NIFTYCE:A1:L1", "rev": "90||long|75", "reason": "Stop-loss",
            "ltp": 89.5, "quoteAt": 1700000000500,
        })

    async def test_group_target_crossing_is_sent_to_the_api_without_browser_clients(self):
        monitor = stream.RiskMonitor()
        monitor.sync([{
            "tsym": "@target:lot-1", "instrument": "NFO|123", "side": "long", "entry": 100.0,
            "mode": "static", "slPrice": None, "slPoints": None, "targetPrice": 120.0,
            "trailPoints": None, "rev": "target-rev",
        }])
        request = AsyncMock(return_value={"handled": True, "trailing": "advanced"})
        with patch.object(stream, "lot_monitor", monitor), \
             patch.object(stream, "risk_monitor", stream.RiskMonitor()), \
             patch.object(stream, "connected_clients", set()), \
             patch.object(stream, "_risk_request", request), \
             patch.object(stream.time, "time", return_value=1700000000.5):
            stream._process_risk_quote({"tk": "123", "lp": "145"})
            await asyncio.sleep(0)
            await asyncio.sleep(0)
        request.assert_awaited_once_with("POST", "/lots/trigger", json={
            "lotId": "@target:lot-1", "rev": "target-rev", "reason": "Target",
            "ltp": 145.0, "quoteAt": 1700000000500,
        })

    async def test_user_change_wakes_the_sync_loop_before_its_poll_interval(self):
        lot_request = AsyncMock(return_value={"lots": [], "virtualLevelsRevision": "empty"})
        rule_request = AsyncMock(return_value={"rules": []})

        async def fake_request(method, path, **kwargs):
            return await (lot_request if path == "/lots" else rule_request)(method, path, **kwargs)

        with patch.object(stream, "_risk_request", side_effect=fake_request), \
             patch.object(stream, "RISK_SYNC_INTERVAL_SECONDS", 3600), \
             patch.object(stream, "stream_health", {"authenticated": False}):
            task = asyncio.create_task(stream._risk_sync_loop())
            await asyncio.sleep(0.05)
            self.assertEqual(lot_request.await_count, 1)
            stream.request_risk_sync()
            await asyncio.sleep(0.05)
            self.assertEqual(lot_request.await_count, 2)
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def test_trailing_crossing_persists_runtime_stop_before_requesting_exit(self):
        monitor = stream.RiskMonitor()
        monitor.sync([{
            "tsym": "NIFTYCE", "instrument": "NFO|123", "side": "long", "entry": 100.0,
            "mode": "trailing_sl", "slPrice": 90.0, "slPoints": 10.0,
            "targetPrice": None, "trailPoints": None, "rev": 3,
        }])
        request = AsyncMock(side_effect=[{"applied": True}, {"handled": True}])
        with patch.object(stream, "risk_monitor", monitor), \
             patch.object(stream, "lot_monitor", stream.RiskMonitor()), \
             patch.object(stream, "_risk_request", request), \
             patch.object(stream.time, "time", return_value=1700000000.5):
            stream._process_risk_quote({"tk": "123", "lp": "120"})
            stream._process_risk_quote({"tk": "123", "lp": "109"})
            await asyncio.sleep(0)
            await asyncio.sleep(0)

        self.assertEqual(request.await_count, 2)
        self.assertEqual(request.await_args_list[0].args, ("POST", "/progress"))
        self.assertEqual(request.await_args_list[0].kwargs["json"]["slPrice"], 110.0)
        self.assertEqual(request.await_args_list[1].args, ("POST", "/trigger"))
        self.assertEqual(request.await_args_list[1].kwargs["json"], {
            "tsym": "NIFTYCE", "rev": 3, "reason": "Stop-loss", "ltp": 109.0, "quoteAt": 1700000000500,
        })

    async def test_failed_progress_remains_dirty_for_the_next_sync(self):
        monitor = stream.RiskMonitor()
        monitor.sync([{
            "tsym": symbol, "instrument": "NFO|123", "side": "long", "entry": 100.0,
            "mode": "trailing_sl", "slPrice": 90.0, "slPoints": 10.0,
            "targetPrice": None, "trailPoints": None, "rev": 3,
        } for symbol in ("NIFTYCE", "NIFTYPE")])
        monitor.on_quote("123", 120.0)
        with patch.object(stream, "risk_monitor", monitor), \
             patch.object(stream, "_risk_request", AsyncMock(side_effect=ValueError("Invalid response"))):
            with self.assertRaises(ValueError):
                await stream._sync_symbol_rules()
        self.assertTrue(monitor.rules["NIFTYCE"]["dirty"])
        self.assertTrue(monitor.rules["NIFTYPE"]["dirty"])

    async def test_unconfirmed_trailing_progress_never_sends_an_exit_with_an_old_stop(self):
        for outcome in [{"applied": False}, ValueError("Invalid response")]:
            with self.subTest(outcome=type(outcome).__name__):
                monitor = stream.RiskMonitor()
                monitor.sync([{
                    "tsym": "NIFTYCE", "instrument": "NFO|123", "side": "long", "entry": 100.0,
                    "mode": "trailing_sl", "slPrice": 90.0, "slPoints": 10.0,
                    "targetPrice": None, "trailPoints": None, "rev": 3,
                }])
                rule, reason, ltp = monitor.on_quote("123", 89.0)[0]
                request = AsyncMock(side_effect=[outcome])
                with patch.object(stream, "risk_monitor", monitor), \
                     patch.object(stream, "_risk_request", request), \
                     patch.object(stream, "request_risk_sync") as sync, \
                     self.assertLogs(level="WARNING"):
                    await stream._send_risk_trigger(rule, reason, ltp, 1700000000500)
                self.assertEqual(request.await_count, 1)
                self.assertEqual(request.await_args.args, ("POST", "/progress"))
                self.assertFalse(rule["sending"])
                if isinstance(outcome, dict):
                    sync.assert_called_once_with()
                else:
                    self.assertFalse(rule["triggered"])

    async def test_tick_crossing_requests_symbol_exit_even_without_browser_clients(self):
        monitor = stream.RiskMonitor()
        monitor.sync([{
            "tsym": "NIFTYCE", "instrument": "NFO|123", "side": "short", "entry": 100.0,
            "mode": "static", "slPrice": 110.0, "slPoints": None,
            "targetPrice": 80.0, "trailPoints": None, "rev": 3,
        }])
        received = asyncio.Event()

        async def receive(method, path, **kwargs):
            received.set()
            return {"handled": True}

        request = AsyncMock(side_effect=receive)
        queue = asyncio.Queue()
        with patch.object(stream, "risk_monitor", monitor), \
             patch.object(stream, "lot_monitor", stream.RiskMonitor()), \
             patch.object(stream, "connected_clients", set()), \
             patch.object(stream, "quote_queue", queue), \
             patch.object(stream, "_risk_request", request):
            task = asyncio.create_task(stream._broadcast_quote_updates())
            try:
                queue.put_nowait({"tk": "123", "lp": "79"})
                await asyncio.wait_for(received.wait(), timeout=1)
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        self.assertEqual(request.await_args.args, ("POST", "/trigger"))
        self.assertEqual(request.await_args.kwargs["json"]["reason"], "Target")

    async def test_failing_rule_sync_does_not_stop_lot_sync(self):
        async def fake_request(method, path, **kwargs):
            if path == "/lots":
                return {"lots": [{
                    "tsym": "L1", "instrument": "NFO|123", "side": "long", "entry": 100.0, "mode": "static",
                    "slPrice": 90.0, "slPoints": None, "targetPrice": None, "trailPoints": None, "rev": "r",
                }]}
            raise ValueError("rules unavailable")

        lot_monitor = stream.RiskMonitor()
        with patch.object(stream, "_risk_request", side_effect=fake_request), \
             patch.object(stream, "lot_monitor", lot_monitor), \
             patch.object(stream, "risk_monitor", stream.RiskMonitor()), \
             patch.object(stream, "RISK_SYNC_INTERVAL_SECONDS", 3600), \
             patch.object(stream, "stream_health", {"authenticated": False}), \
             self.assertLogs(level="WARNING"):
            task = asyncio.create_task(stream._risk_sync_loop())
            await asyncio.sleep(0.05)
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        self.assertIn("L1", lot_monitor.rules)

    async def test_ipc_sync_risk_request_reloads_rules_for_flattrade_only(self):
        selector = main.BrokerSelector()
        selector.selected_broker = "flattrade"

        async def send(message):
            reader = asyncio.StreamReader()
            reader.feed_data(json.dumps(message).encode() + b"\n")
            reader.feed_eof()
            writer = Mock()
            writer.drain = AsyncMock()
            writer.wait_closed = AsyncMock()
            await selector.handle_client(reader, writer)
            return json.loads(writer.write.call_args.args[0])

        with patch.object(main, "ENV", "development"), \
             patch.object(main, "WEBSOCKET_INTERNAL_TOKEN", ""), \
             patch.object(main, "flattrade_request_risk_sync") as request_sync:
            self.assertEqual((await send({"action": "sync_risk"}))["status"], "success")
            request_sync.assert_called_once_with()
            selector.selected_broker = "shoonya"
            await send({"action": "sync_risk"})
            request_sync.assert_called_once_with()

    async def test_client_subscription_and_tick_reach_broadcast_queue(self):
        api = Mock()
        client = object()
        queue = asyncio.Queue()
        with patch.object(stream, "api", api), \
             patch.object(stream, "loop", asyncio.get_running_loop()), \
             patch.object(stream, "quote_queue", queue), \
             patch.object(stream, "client_subscriptions", {}), \
             patch.object(stream, "subscribed_symbols", set()), \
             patch.object(stream, "stream_health", {"authenticated": True}):
            await stream.handle_websocket_message(client, json.dumps({
                "action": "subscribe", "symbols": ["NSE|26000"],
            }))
            api.subscribe.assert_called_once_with(instrument=["NSE|26000"], feed_type=2)
            self.assertEqual(stream.get_stream_health()["subscriptionCount"], 1)
            stream.event_handler_quote_update({"t": "dk", "tk": "26000"})
            self.assertIsNotNone(stream.get_stream_health()["lastSubscriptionAckAt"])
            self.assertNotIn("lastTickAt", stream.get_stream_health())
            stream.event_handler_quote_update({"t": "dk", "tk": "26000", "lp": "123.4"})
            quote = await asyncio.wait_for(queue.get(), 1)
            self.assertEqual(quote["lp"], "123.4")
            self.assertIsNotNone(stream.get_stream_health()["lastTickAt"])

    async def test_late_subscriber_receives_cached_exchange_quote_without_a_new_tick(self):
        client = AsyncMock()
        api = Mock()
        with patch.object(stream, "api", api), \
             patch.object(stream, "loop", asyncio.get_running_loop()), \
             patch.object(stream, "quote_queue", asyncio.Queue()), \
             patch.object(stream, "quote_snapshots", {}, create=True), \
             patch.object(stream, "client_subscriptions", {}), \
             patch.object(stream, "subscribed_symbols", {"BSE|1"}), \
             patch.object(stream, "stream_health", {"authenticated": True}):
            stream.event_handler_quote_update({"t": "dk", "e": "BSE", "tk": "1", "lp": "83630", "c": "84400"})
            await asyncio.sleep(0)
            await stream.handle_websocket_message(client, json.dumps({
                "action": "subscribe", "symbols": ["BSE|1"],
            }))
            client.send.assert_awaited_once()
            quote = json.loads(client.send.call_args.args[0])
            self.assertEqual(quote["lp"], "83630")
            self.assertEqual(quote["c"], "84400")
            self.assertIsInstance(quote["quoteAt"], int)
            tick_at = quote["quoteAt"]
            await stream.handle_websocket_message(client, json.dumps({
                "action": "subscribe", "symbols": ["BSE|1"],
            }))
            self.assertEqual(json.loads(client.send.call_args.args[0])["quoteAt"], tick_at)
            api.subscribe.assert_not_called()

    async def test_initial_broker_quote_seeds_spot_without_claiming_a_live_tick(self):
        client = AsyncMock()
        api = Mock()
        api.get_quotes.return_value = {"stat": "Ok", "lp": "83630", "c": "84400"}
        with patch.object(stream, "api", api), \
             patch.object(stream, "quote_snapshots", {}), \
             patch.object(stream, "client_subscriptions", {}), \
             patch.object(stream, "subscribed_symbols", set()), \
             patch.object(stream, "stream_health", {"authenticated": True}):
            await stream.handle_websocket_message(client, json.dumps({
                "action": "subscribe", "symbols": ["BSE|1"],
            }))
            api.get_quotes.assert_called_once_with(exchange="BSE", token="1")
            quote = json.loads(client.send.call_args.args[0])
            self.assertEqual(quote["lp"], "83630")
            self.assertEqual(quote["quoteAt"], 0)
            self.assertNotIn("lastTickAt", stream.get_stream_health())

    async def test_slow_initial_quotes_do_not_delay_live_subscriptions(self):
        started = asyncio.Event()
        release = asyncio.Event()

        async def initial_quote(_symbol):
            started.set()
            await release.wait()
            return None

        with patch.object(stream, "api", Mock()), \
             patch.object(stream, "_initial_quote", initial_quote), \
             patch.object(stream, "quote_snapshots", {}), \
             patch.object(stream, "client_subscriptions", {}), \
             patch.object(stream, "subscribed_symbols", set()), \
             patch.object(stream, "stream_health", {"authenticated": True}):
            request = asyncio.create_task(stream.handle_websocket_message(AsyncMock(), json.dumps({
                "action": "subscribe", "symbols": ["BSE|1", "BFO|101"],
            })))
            await started.wait()
            try:
                self.assertEqual(stream.subscribed_symbols, {"BSE|1", "BFO|101"})
            finally:
                release.set()
                await request

    async def test_authentication_rejection_is_not_treated_as_transport_failure(self):
        api = Mock()
        api.set_session.return_value = True
        api.start_websocket.side_effect = lambda **callbacks: callbacks[
            "socket_error_callback"
        ]({"t": "ck", "s": "Not_Ok", "emsg": "Session expired"})
        with patch.object(stream, "api", api), \
             patch.object(stream, "loop", asyncio.get_running_loop()), \
             patch.object(stream, "broker_ready", asyncio.Event()), \
             patch.object(stream, "broker_disconnected", asyncio.Event()), \
             patch.object(stream, "broker_error_event", asyncio.Event()):
            with self.assertRaises(stream.BrokerAuthenticationRejected):
                await stream.setup_api_connection("fake-session", "fake-user")

    async def test_sdk_wrapper_performs_only_one_transport_attempt(self):
        api = Mock()
        websocket_app = Mock()
        stop_event = threading.Event()
        setattr(api, "_NorenApi__websocket", websocket_app)
        setattr(api, "_NorenApi__stop_event", stop_event)

        stream._configure_sdk_single_attempt(api)
        getattr(api, "_NorenApi__ws_run_forever")()

        websocket_app.run_forever.assert_called_once_with(
            ping_interval=3,
            ping_payload='{"t":"h"}',
        )

    async def test_only_numeric_quotes_advance_market_data_freshness(self):
        with patch.object(stream, "last_tick_at", None), \
             patch.object(stream, "loop", None), \
             patch.object(stream, "quote_queue", asyncio.Queue()):
            stream.event_handler_quote_update({"tk": "26000", "lp": "invalid"})
            self.assertIsNone(stream.last_tick_at)
            stream.event_handler_quote_update({"tk": "26000", "lp": "NaN"})
            self.assertIsNone(stream.last_tick_at)
            stream.event_handler_quote_update({"tk": "26000", "lp": "123.4"})
            self.assertIsNotNone(stream.last_tick_at)

    async def test_retry_delay_is_jittered_but_remains_bounded(self):
        with patch.object(stream.random, "uniform", return_value=1.25):
            self.assertEqual(stream._retry_delay(1), 1.25)
            self.assertEqual(stream._retry_delay(100), stream.MAX_RETRY_DELAY_SECONDS)

    async def test_sdk_shutdown_signals_and_joins_worker(self):
        api = Mock()
        stop_event = threading.Event()
        websocket_app = Mock()
        worker = Mock()
        worker.is_alive.side_effect = [True, False]
        setattr(api, "_NorenApi__stop_event", stop_event)
        setattr(api, "_NorenApi__websocket", websocket_app)
        setattr(api, "_NorenApi__ws_thread", worker)

        await stream._stop_sdk_websocket(api)

        self.assertTrue(stop_event.is_set())
        websocket_app.close.assert_called_once()
        worker.join.assert_called_once_with(5)

    async def test_broadcast_sends_each_quote_to_every_connected_client(self):
        queue = asyncio.Queue()
        first_client = Mock()
        received = [asyncio.Event(), asyncio.Event()]

        async def first_send(payload):
            if json.loads(payload).get("tk"):
                received[0].set()

        async def second_send(payload):
            if json.loads(payload).get("tk"):
                received[1].set()

        first_client.send = AsyncMock(side_effect=first_send)
        second_client = Mock()
        second_client.send = AsyncMock(side_effect=second_send)
        task = None
        with patch.object(stream, "quote_queue", queue), \
             patch.object(stream, "connected_clients", {first_client, second_client}):
            task = asyncio.create_task(stream._broadcast_quote_updates())
            queue.put_nowait({"tk": "26000", "lp": "123.4"})
            await asyncio.wait_for(
                asyncio.gather(*(event.wait() for event in received)),
                timeout=1,
            )
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

        first_client.send.assert_any_await('{"tk": "26000", "lp": "123.4"}')
        second_client.send.assert_any_await('{"tk": "26000", "lp": "123.4"}')

    async def test_trailing_tick_broadcasts_the_runtime_level_without_waiting_for_api_polling(self):
        monitor = stream.RiskMonitor()
        monitor.sync([{
            "tsym": "NIFTYCE", "instrument": "NFO|123", "side": "long", "entry": 100.0,
            "mode": "trailing_sl", "slPrice": 90.0, "slPoints": 10.0,
            "targetPrice": None, "trailPoints": None, "rev": 3,
        }])
        received = asyncio.Event()

        async def receive(payload):
            if json.loads(payload).get("type") == "risk_progress":
                received.set()

        client = Mock()
        client.send = AsyncMock(side_effect=receive)
        queue = asyncio.Queue()
        with patch.object(stream, "risk_monitor", monitor), \
             patch.object(stream, "lot_monitor", stream.RiskMonitor()), \
             patch.object(stream, "connected_clients", {client}), \
             patch.object(stream, "quote_queue", queue):
            task = asyncio.create_task(stream._broadcast_quote_updates())
            try:
                queue.put_nowait({"tk": "123", "lp": "120"})
                await asyncio.wait_for(received.wait(), timeout=1)
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        progress = json.loads(client.send.await_args_list[0].args[0])
        self.assertEqual(progress, {
            "type": "risk_progress", "rules": [{"tsym": "NIFTYCE", "rev": 3, "slPrice": 110.0}],
        })

    async def test_shared_symbol_is_unsubscribed_only_after_last_client_leaves(self):
        first_client = object()
        second_client = object()
        api = Mock()
        with patch.object(stream, "api", api), \
             patch.object(stream, "stream_health", {"authenticated": True}), \
             patch.object(
                 stream,
                 "client_subscriptions",
                 {first_client: {"NSE|26000"}, second_client: {"NSE|26000"}},
             ), \
             patch.object(stream, "subscribed_symbols", {"NSE|26000"}):
            await stream._release_client_subscriptions(first_client)
            api.unsubscribe.assert_not_called()
            await stream._release_client_subscriptions(second_client)

        api.unsubscribe.assert_called_once_with(instrument=["NSE|26000"], feed_type=2)

    async def test_invalid_session_response_does_not_crash_supervisor(self):
        response = Mock()
        response.json.return_value = []
        with patch.object(stream.requests, "get", return_value=response):
            result = await stream.get_credentials_and_security_ids()
        self.assertEqual(result, (None, None))

    async def test_session_api_outage_backs_off_then_recovers_without_log_flooding(self):
        requests_module = stream.requests
        good = Mock()
        good.json.return_value = {"usersession": "live-session", "userid": "test-user"}
        calls = [requests_module.exceptions.ConnectionError("refused")] * 4 + [good]
        sleeps = []

        async def fake_sleep(delay):
            sleeps.append(delay)

        with patch.object(stream.requests, "get", side_effect=calls), \
             patch.object(stream.asyncio, "sleep", fake_sleep), \
             patch.object(stream, "_session_issue", None), \
             self.assertLogs(level="INFO") as logs:
            result = await stream.wait_for_data()

        self.assertEqual(result, ("live-session", "test-user"))
        self.assertEqual(len(sleeps), 4)
        self.assertTrue(all(2 * 0.8 <= d <= 30 for d in sleeps))
        self.assertGreater(sleeps[-1], sleeps[0])
        unreachable = [m for m in logs.output if "unreachable" in m]
        self.assertEqual(len(unreachable), 1)
        self.assertTrue(any("recovered" in m for m in logs.output))

    async def test_session_failures_are_distinguished_and_never_fabricated(self):
        requests_module = stream.requests
        http_error = Mock()
        http_error.raise_for_status.side_effect = requests_module.exceptions.HTTPError(
            response=Mock(status_code=503))
        missing = Mock()
        missing.json.return_value = {"usersession": "", "userid": ""}
        invalid = Mock()
        invalid.json.return_value = []
        cases = [(http_error, "session_api_http_503"), (missing, "session_missing"),
                 (invalid, "invalid_session_response")]
        for response, category in cases:
            with self.subTest(category=category), \
                 patch.object(stream.requests, "get", return_value=response), \
                 patch.object(stream, "_session_issue", None):
                self.assertEqual(await stream.get_credentials_and_security_ids(), (None, None))
                self.assertEqual(stream.get_stream_health()["lastError"], category)

    async def test_expired_session_is_not_reused_while_api_returns_it(self):
        same = Mock()
        same.json.return_value = {"usersession": "expired", "userid": "test-user"}
        fresh = Mock()
        fresh.json.return_value = {"usersession": "fresh", "userid": "test-user"}
        with patch.object(stream.requests, "get", side_effect=[same, same, fresh]), \
             patch.object(stream.asyncio, "sleep", new=AsyncMock()):
            self.assertEqual(await stream.wait_for_data("expired"), ("fresh", "test-user"))

    async def test_retry_budget_resets_when_a_rejected_session_is_replaced(self):
        wait_for_data = AsyncMock(side_effect=[
            ("first-session", "test-user"),
            ("replacement-session", "test-user"),
            RuntimeError("stop test"),
        ])
        retry_counts = []
        with patch.object(stream, "wait_for_data", wait_for_data), \
             patch.object(stream, "initialize_api"), \
             patch.object(stream, "setup_api_connection", new=AsyncMock(
                 side_effect=stream.BrokerConnectionFailure("transport_error")
             )), \
             patch.object(stream, "_stop_sdk_websocket", new=AsyncMock()), \
             patch.object(stream, "_health_update", side_effect=lambda **updates:
                          retry_counts.append(updates["retryAttempt"])
                          if "retryAttempt" in updates else None), \
             patch.object(stream, "MAX_RETRY_ATTEMPTS", 1):
            with self.assertRaisesRegex(RuntimeError, "stop test"):
                await stream.main(8765)

        self.assertEqual(retry_counts, [0, 1, 0, 1])


class InternalIpcAuthenticationTests(unittest.IsolatedAsyncioTestCase):
    async def _invoke(self, message):
        reader = asyncio.StreamReader()
        reader.feed_data((json.dumps(message) + "\n").encode())
        reader.feed_eof()
        writer = Mock()
        writer.drain = AsyncMock()
        writer.wait_closed = AsyncMock()
        selector = main.BrokerSelector()
        with patch.object(main, "ENV", "production"), \
             patch.object(main, "WEBSOCKET_INTERNAL_TOKEN", "test-internal-token"):
            await selector.handle_client(reader, writer)
        response = json.loads(writer.write.call_args.args[0])
        return selector, response

    async def test_ipc_rejects_missing_internal_token(self):
        selector, response = await self._invoke(
            {"action": "set_broker", "broker": "flattrade"}
        )
        self.assertEqual(response["status"], "error")
        self.assertFalse(selector.broker_selected.is_set())

    async def test_ipc_accepts_authenticated_broker_selection(self):
        selector, response = await self._invoke(
            {
                "action": "set_broker",
                "broker": "flattrade",
                "token": "test-internal-token",
            }
        )
        self.assertEqual(response["status"], "success")
        self.assertTrue(selector.broker_selected.is_set())


if __name__ == "__main__":
    unittest.main()
