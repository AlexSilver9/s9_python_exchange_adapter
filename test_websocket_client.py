from async_websocket_client_callback import AsyncWebsocketClientCallback
from async_websocket_client import AsyncWebsocketClient
import asyncio

class WebsocketClientCallback(AsyncWebsocketClientCallback):

    async def on_message(self, message):
        print(f"Received Websocket Message: {message}")

    async def on_connect(self):
        print("WebSocket connected")

    async def on_close(self):
        print("WebSocket closed")

    async def on_error(self, error):
        print(f"WebSocket error: {error}")


if __name__ == "__main__":
    callback = WebsocketClientCallback()
    client = AsyncWebsocketClient(callback)
    asyncio.run(client.connect_and_listen())