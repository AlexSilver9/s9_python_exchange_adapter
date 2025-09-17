import asyncio
import signal
from async_websocket_client_callback import AsyncWebsocketClientCallback

from websockets.asyncio.client import connect

class AsyncWebsocketClient:
    def __init__(self, callback: AsyncWebsocketClientCallback):
        self.callback = callback
        self.loop = asyncio.get_event_loop()

    async def connect_and_listen(self):
        try:
            async with connect("wss://stream.binance.com:9443/stream?streams=btcusdt@trade") as websocket:
                self.loop.add_signal_handler(signal.SIGTERM, self.loop.create_task, websocket.close())

                async for message in websocket:
                    #print(f"Received Websocket Message: {message}")
                    await self.callback.on_message(message)
        except Exception as e:
            await self.callback.on_error(e)
        finally:
            await self.callback.on_close()
