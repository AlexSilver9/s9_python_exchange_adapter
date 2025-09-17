import asyncio
from gc import callbacks

from async_kafka_producer import AsyncKafkaProducer
from async_websocket_client_callback import AsyncWebsocketClientCallback
from async_websocket_client import AsyncWebsocketClient

class Shovel(AsyncWebsocketClientCallback):

    def __init__(self):
        kafka_producer_config = {'bootstrap.servers': 'kafka-service:9092',
                                 'client.id': 'shovel',
                                 'group.id': 'shovel'}
        self.kafka_producer = AsyncKafkaProducer(kafka_producer_config)

    async def on_message(self, message):
        await self.kafka_producer.send_message('btcusdt', message)

    async def on_connect(self):
        print("WebSocket connected")

    async def on_close(self):
        await self.kafka_producer.close()
        print("WebSocket closed")

    async def on_error(self, error):
        print(f"WebSocket error: {error}")


if __name__ == "__main__":
    shovel = Shovel()
    client = AsyncWebsocketClient(shovel)

    asyncio.run(client.connect_and_listen())