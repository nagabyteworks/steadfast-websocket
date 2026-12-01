import asyncio
import inspect
import os
import unittest
from unittest.mock import AsyncMock, Mock, patch

os.environ.setdefault("ENV", "development")

import main
from NorenRestApiPy.NorenApi import NorenApi
from flattrade import flattrade_websocket
from shoonya import shoonya_websocket


class StartupFailureTests(unittest.IsolatedAsyncioTestCase):
    async def test_risk_trigger_includes_the_rule_revision(self):
        request = AsyncMock(return_value={"handled": False})
        with patch.object(flattrade_websocket, "_risk_request", request):
            await flattrade_websocket._send_risk_trigger(
                {"tsym": "NIFTYCE", "rev": 7}, "Stop-loss", 140, 1700000000000
            )
        request.assert_awaited_once_with(
            "POST", "/trigger",
            json={"tsym": "NIFTYCE", "rev": 7, "reason": "Stop-loss", "ltp": 140.0, "quoteAt": 1700000000000}
        )

    async def test_production_session_change_replaces_the_running_stream(self):
        selector = main.BrokerSelector()
        first_started = asyncio.Event()
        first_stopped = asyncio.Event()
        calls = 0

        async def ipc_server():
            await asyncio.Event().wait()

        async def broker_server(port):
            nonlocal calls
            calls += 1
            if calls == 1:
                first_started.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    first_stopped.set()
            else:
                raise RuntimeError("replacement started")

        with patch.object(main, "ENV", "production"), \
             patch.object(main, "BrokerSelector", return_value=selector), \
             patch.object(selector, "start_ipc_server", side_effect=ipc_server), \
             patch.object(main, "flattrade_initialize_api"), \
             patch.object(main, "flattrade_main", side_effect=broker_server):
            task = asyncio.create_task(main.main())
            await asyncio.wait_for(first_started.wait(), timeout=1)
            selector.broker_selected.set()
            with self.assertRaisesRegex(RuntimeError, "replacement started"):
                await asyncio.wait_for(task, timeout=1)
        self.assertTrue(first_stopped.is_set())
        self.assertEqual(calls, 2)

    async def test_flattrade_sdk_session_interface_and_authentication_ack(self):
        self.assertEqual(list(inspect.signature(NorenApi.set_session).parameters),
                         ["self", "userid", "password", "usertoken"])
        api = Mock()
        api.set_session.return_value = True
        api.start_websocket.side_effect = lambda **callbacks: callbacks["socket_open_callback"]()
        ready = asyncio.Event()
        disconnected = asyncio.Event()
        with patch.object(flattrade_websocket, "api", api, create=True), \
             patch.object(flattrade_websocket, "loop", asyncio.get_running_loop(), create=True), \
             patch.object(flattrade_websocket, "broker_ready", ready), \
             patch.object(flattrade_websocket, "broker_disconnected", disconnected), \
             patch.object(flattrade_websocket, "broker_error_event", asyncio.Event()):
            await flattrade_websocket.setup_api_connection("fake-session", "fake-user")
        api.set_session.assert_called_once_with(userid="fake-user", password="", usertoken="fake-session")
        self.assertTrue(ready.is_set())

    async def test_flattrade_does_not_expose_stream_without_broker_ack(self):
        api = Mock()
        api.set_session.return_value = True
        api.start_websocket.return_value = None
        with patch.object(flattrade_websocket, "api", api, create=True), \
             patch.object(flattrade_websocket, "broker_ready", asyncio.Event()), \
             patch.object(flattrade_websocket, "broker_disconnected", asyncio.Event()), \
        patch.object(flattrade_websocket, "broker_error_event", asyncio.Event()), \
             patch.object(flattrade_websocket, "AUTH_TIMEOUT_SECONDS", 0.01):
            with self.assertRaisesRegex(RuntimeError, "authentication_ack_timeout"):
                await flattrade_websocket.setup_api_connection("fake-session", "fake-user")

    async def test_same_broker_restart_replaces_the_running_stream(self):
        selector = main.BrokerSelector()
        selector.selected_broker = "flattrade"
        selector.broker_selected.set()
        first_started = asyncio.Event()
        first_stopped = asyncio.Event()
        calls = 0

        async def ipc_server():
            await asyncio.Event().wait()

        async def broker_server(port):
            nonlocal calls
            calls += 1
            if calls == 1:
                first_started.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    first_stopped.set()
            else:
                self.assertTrue(first_stopped.is_set())
                raise RuntimeError("replacement started")

        with patch.object(main, "BrokerSelector", return_value=selector), \
             patch.object(selector, "start_ipc_server", side_effect=ipc_server), \
             patch.object(main, "flattrade_initialize_api"), \
             patch.object(main, "flattrade_main", side_effect=broker_server):
            task = asyncio.create_task(main.main())
            await asyncio.wait_for(first_started.wait(), timeout=1)
            selector.broker_selected.set()
            with self.assertRaisesRegex(RuntimeError, "replacement started"):
                await asyncio.wait_for(task, timeout=1)
        self.assertEqual(calls, 2)

    async def test_ipc_start_failure_exits_instead_of_waiting_for_broker(self):
        with patch.object(
            main.BrokerSelector,
            "start_ipc_server",
            new=AsyncMock(side_effect=OSError("IPC unavailable")),
        ):
            with self.assertRaisesRegex(OSError, "IPC unavailable"):
                await asyncio.wait_for(main.main(), timeout=1)

    async def test_websocket_startup_failure_is_not_swallowed(self):
        for module in (flattrade_websocket, shoonya_websocket):
            with self.subTest(broker=module.__name__):
                with patch.object(
                    module,
                    "wait_for_data",
                    new=AsyncMock(side_effect=RuntimeError("session unavailable")),
                ):
                    with self.assertRaisesRegex(RuntimeError, "session unavailable"):
                        await module.main(8765)

    async def test_broker_service_uses_configured_port_and_reports_unexpected_stop(self):
        selector = main.BrokerSelector()
        selector.selected_broker = "flattrade"
        selector.broker_selected.set()
        ipc_started = asyncio.Event()
        ipc_cancelled = asyncio.Event()

        async def ipc_server():
            ipc_started.set()
            try:
                await asyncio.Event().wait()
            finally:
                ipc_cancelled.set()

        async def broker_server(port):
            await ipc_started.wait()

        with patch.object(main, "BrokerSelector", return_value=selector), \
             patch.object(selector, "start_ipc_server", side_effect=ipc_server), \
             patch.object(main, "flattrade_initialize_api"), \
             patch.object(main, "flattrade_main", side_effect=broker_server) as broker:
            with self.assertRaisesRegex(RuntimeError, "stopped unexpectedly"):
                await asyncio.wait_for(main.main(), timeout=1)

        broker.assert_awaited_once_with(main.BROKER_PORTS["flattrade"])
        self.assertTrue(ipc_cancelled.is_set())

    async def test_broker_websocket_explicit_failure_is_reported(self):
        for module in (flattrade_websocket, shoonya_websocket):
            with self.subTest(broker=module.__name__):
                api = Mock()
                api.set_session.return_value = True
                api.start_websocket.return_value = False
                with patch.object(module, "api", api, create=True), \
                     patch.object(module, "broker_ready", asyncio.Event(), create=True), \
                     patch.object(module, "broker_disconnected", asyncio.Event(), create=True), \
                     patch.object(module, "broker_error_event", asyncio.Event(), create=True):
                    with self.assertRaisesRegex(RuntimeError, "sdk_start_failed|did not start"):
                        await module.setup_api_connection("test-session", "test-user")

    async def test_broker_listeners_restrict_the_websocket_origin(self):
        module = flattrade_websocket
        server = Mock()
        server.wait_closed = AsyncMock()
        disconnected = asyncio.Event()
        disconnected.set()
        error = asyncio.Event()
        with patch.object(module, "WS_ALLOWED_ORIGIN", "https://trade.example.com"), \
             patch.object(module, "broker_disconnected", disconnected), \
             patch.object(module, "broker_error_event", error), \
             patch.object(module.websockets, "serve", new=AsyncMock(return_value=server)) as serve:
            with self.assertRaisesRegex(RuntimeError, "broker_disconnected"):
                await module._serve_authenticated_stream(8765)
        self.assertEqual(serve.await_args.kwargs["origins"], ["https://trade.example.com"])
        server.close.assert_called_once()

    async def test_credential_requests_use_internal_token(self):
        for module in (flattrade_websocket, shoonya_websocket):
            with self.subTest(broker=module.__name__):
                response = Mock()
                response.json.return_value = {"usersession": "fake-session", "userid": "fake-user"}
                with patch.object(module, "WEBSOCKET_INTERNAL_TOKEN", "a" * 32), \
                     patch.object(module.requests, "get", return_value=response) as get:
                    self.assertEqual(
                        await module.get_credentials_and_security_ids(),
                        ("fake-session", "fake-user"),
                    )
                self.assertEqual(get.call_args.kwargs["headers"]["X-Steadfast-Internal-Token"], "a" * 32)
                self.assertEqual(get.call_args.kwargs["timeout"], 5)


class ShoonyaLifecycleTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.module_globals = {
            name: (hasattr(shoonya_websocket, name), getattr(shoonya_websocket, name, None))
            for name in ("api", "loop", "usersession", "userid")
        }
        shoonya_websocket.quote_data.clear()
        while not shoonya_websocket.quote_queue.empty():
            shoonya_websocket.quote_queue.get_nowait()

    async def asyncTearDown(self):
        for name, (existed, value) in self.module_globals.items():
            if existed:
                setattr(shoonya_websocket, name, value)
            elif hasattr(shoonya_websocket, name):
                delattr(shoonya_websocket, name)
        shoonya_websocket.quote_data.clear()
        while not shoonya_websocket.quote_queue.empty():
            shoonya_websocket.quote_queue.get_nowait()

    async def test_invalid_or_unavailable_credentials_return_empty_session(self):
        response = Mock()
        response.json.return_value = {"usersession": "session-only"}
        with patch.object(shoonya_websocket.requests, "get", return_value=response):
            self.assertEqual(
                await shoonya_websocket.get_credentials_and_security_ids(),
                (None, None),
            )

        with patch.object(
            shoonya_websocket.requests,
            "get",
            side_effect=shoonya_websocket.requests.exceptions.ConnectionError("offline"),
        ):
            self.assertEqual(
                await shoonya_websocket.get_credentials_and_security_ids(),
                (None, None),
            )

    async def test_quote_callback_stores_the_tick_and_schedules_queue_delivery(self):
        loop = Mock()
        tick = {"tk": "NSE|26000", "lp": "25100.5"}
        with patch.object(shoonya_websocket, "loop", loop, create=True):
            shoonya_websocket.event_handler_quote_update(tick)

        self.assertEqual(shoonya_websocket.quote_data["NSE|26000"], "25100.5")
        loop.call_soon_threadsafe.assert_called_once_with(
            shoonya_websocket.quote_queue.put_nowait,
            tick,
        )

    async def test_subscription_messages_send_queued_ticks_and_support_unsubscribe(self):
        websocket = Mock()
        websocket.send = AsyncMock()
        api = Mock()
        queued_tick = {"tk": "NSE|26000", "lp": "25100.5"}
        shoonya_websocket.quote_queue.put_nowait(queued_tick)
        with patch.object(shoonya_websocket, "api", api, create=True), \
             patch.object(shoonya_websocket.asyncio, "sleep", new=AsyncMock()):
            await shoonya_websocket.handle_websocket_message(
                websocket,
                '{"action":"subscribe","symbols":["NSE|26000"]}',
            )
            await shoonya_websocket.handle_websocket_message(
                websocket,
                '{"action":"unsubscribe","symbols":["NSE|26000"]}',
            )

        api.subscribe.assert_called_once_with(instrument=["NSE|26000"], feed_type=2)
        api.unsubscribe.assert_called_once_with(instrument=["NSE|26000"], feed_type=2)
        websocket.send.assert_awaited_once_with('{"tk": "NSE|26000", "lp": "25100.5"}')

    async def test_credentials_update_is_retained_and_connection_cleanup_closes_sdk(self):
        api = Mock()
        server = Mock()
        server.wait_closed = AsyncMock()
        with patch.object(shoonya_websocket, "api", api, create=True), \
             patch.object(shoonya_websocket, "wait_for_data", new=AsyncMock(
                 return_value=("fake-session", "fake-user")
             )), \
             patch.object(shoonya_websocket, "setup_api_connection", new=AsyncMock()), \
             patch.object(shoonya_websocket.websockets, "serve", new=AsyncMock(
                 return_value=server
             )), \
             patch.object(shoonya_websocket.asyncio, "to_thread", new=AsyncMock()) as to_thread:
            await shoonya_websocket.handle_websocket_message(
                Mock(),
                '{"usersession":"rotated-session","userid":"fake-user"}',
            )
            await shoonya_websocket.main(8765)

        self.assertEqual(shoonya_websocket.usersession, "rotated-session")
        self.assertEqual(shoonya_websocket.userid, "fake-user")
        server.close.assert_called_once()
        to_thread.assert_awaited_once_with(api.close_websocket)

    async def test_api_initialization_retries_without_unsupported_eodhost(self):
        api = Mock()
        with patch.object(
            shoonya_websocket,
            "NorenApi",
            side_effect=[TypeError("unsupported argument"), api],
        ) as sdk:
            shoonya_websocket.initialize_api()

        self.assertIs(shoonya_websocket.api, api)
        self.assertEqual(sdk.call_count, 2)
        self.assertNotIn("eodhost", sdk.call_args.kwargs)


if __name__ == "__main__":
    unittest.main()
