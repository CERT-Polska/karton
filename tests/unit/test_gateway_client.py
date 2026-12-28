import asyncio
import os
import unittest
from unittest import mock

from websockets.asyncio.server import ServerConnection, serve
from websockets.exceptions import ConnectionClosed

from karton.core.gateway_client import AsyncGatewayClient
from karton.core.gateway_protocol import (
    IDLE_CLOSE_REASON,
    LogSentResponse,
    LogSentResponseMessage,
    SendLogRequest,
    SendLogRequestMessage,
)


async def no_session(gateway_client, connection, close_on_idle):
    pass


class TestIdleCloseRetry(unittest.IsolatedAsyncioTestCase):
    """
    Client may send a request over a connection that is just being closed
    by the gateway. The fake gateway below closes the first connection after
    getting a request and responds to requests on all the next ones.
    """

    async def make_request(self, code: int, reason: str) -> int:
        """
        Makes a single request and returns number of requests seen by gateway
        """
        self.requests_seen = 0

        async def handler(connection: ServerConnection) -> None:
            async for _ in connection:
                self.requests_seen += 1
                if self.requests_seen == 1:
                    await connection.close(code, reason)
                    return
                response = LogSentResponse(
                    message=LogSentResponseMessage(was_received=True)
                )
                await connection.send(response.model_dump_json())

        async with serve(handler, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            client = AsyncGatewayClient(
                url=f"ws://127.0.0.1:{port}",
                session_initiator_callback=no_session,
                retries=2,
                retry_base_timeout=0,
                retry_jitter=0,
                connect_timeout=3,
                response_timeout=3,
                connection_pool_soft_limit=4,
            )
            try:
                await client.make_request(
                    SendLogRequest(
                        message=SendLogRequestMessage(
                            log_record={}, logger_name="test", level="INFO"
                        )
                    ),
                    expected_response=LogSentResponse,
                )
            finally:
                await client.close()
        return self.requests_seen

    async def test_idle_close_is_retried(self):
        self.assertEqual(await self.make_request(1000, IDLE_CLOSE_REASON), 2)

    async def test_other_closes_are_not_retried(self):
        # Request could have been processed, so it can't be repeated
        for code, reason in [
            (1000, ""),
            (1001, IDLE_CLOSE_REASON),
            (1011, "Internal error"),
        ]:
            with self.subTest(code=code, reason=reason):
                with self.assertRaises(ConnectionClosed):
                    await self.make_request(code, reason)
                self.assertEqual(self.requests_seen, 1)


class TestGatewayIdleClose(unittest.IsolatedAsyncioTestCase):
    async def test_gateway_closes_idle_connection_with_expected_reason(self):
        # Gateway modules load the configuration on import
        gateway_env = {
            "KARTON_GATEWAY-SERVER_SECRET_KEY": "x" * 64,
            "KARTON_GATEWAY-SERVER_AUTH_REQUIRED": "0",
            "KARTON_REDIS_HOST": "localhost",
            "KARTON_S3_ADDRESS": "http://localhost",
            "KARTON_S3_ACCESS_KEY": "test",
            "KARTON_S3_SECRET_KEY": "test",
            "KARTON_S3_BUCKET": "test",
        }
        with mock.patch.dict(os.environ, gateway_env):
            from karton.gateway import session

        client_session = session.ClientSession(
            service_info=mock.Mock(),
            close_on_idle=True,
            auth_required=False,
            auth_grants=[],
        )
        websocket = mock.Mock()
        websocket.receive_text = asyncio.Event().wait  # never receives anything
        websocket.close = mock.AsyncMock()
        with mock.patch.object(session, "IDLE_TIMEOUT", 0.01):
            await client_session.message_loop(websocket)
        # Literal value is intentional: released clients depend on it
        websocket.close.assert_awaited_once_with(
            code=1000, reason="Connection was idle"
        )
