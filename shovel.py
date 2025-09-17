import asyncio
from gc import callbacks

from async_kafka_producer import AsyncKafkaProducer
from async_websocket_client_callback import AsyncWebsocketClientCallback
from async_websocket_client import AsyncWebsocketClient
from async_kafka_consumer import AsyncKafkaConsumer

class Shovel(AsyncWebsocketClientCallback):

    def __init__(self):
        kafka_producer_config = {'bootstrap.servers': 'kafka-service:9092',
                                 'client.id': 'shovel',
                                 'group.id': 'shovel'}
        self.kafka_producer = AsyncKafkaProducer(kafka_producer_config)

    async def on_message(self, message):
        await self.kafka_producer.send_message('binance-topic', message)

    async def on_connect(self):
        print("WebSocket connected")

    async def on_close(self):
        await self.kafka_producer.close()
        print("WebSocket closed")

    async def on_error(self, error):
        print(f"WebSocket error: {error}")


async def main():
    shovel = Shovel()
    client = AsyncWebsocketClient(shovel)

    conf = {'bootstrap.servers': 'kafka-service:9092',
            'group.id': 's9_python_exchange_adapter',
            'enable.auto.commit': 'false',
            'auto.offset.reset': 'earliest'}
    kafka_consumer = AsyncKafkaConsumer(conf)

    consumer_task = asyncio.create_task(kafka_consumer.consume_messages('binance-topic'))

    try:
        await asyncio.gather(
            consumer_task,
            client.connect_and_listen()
        )
    except KeyboardInterrupt:
        print("Shutting down...")
        consumer_task.cancel()
        await shovel.kafka_producer.close()
        await kafka_consumer.stop_consuming()

if __name__ == "__main__":
    asyncio.run(main())