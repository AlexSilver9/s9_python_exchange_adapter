from confluent_kafka import Producer
import asyncio
import concurrent.futures

class AsyncKafkaProducer:
    def __init__(self, config):
        self.producer = Producer(config)
        self.executor = concurrent.futures.ThreadPoolExecutor(max_workers=2)

    def _send_sync(self, topic, message):
        def acked(err, event):
            if err is not None:
                print("Failed to send message to kafka: %s: %s" % (event.value(), str(err)))
            else:
                print("Sent message to kafka: %s" % (event.value().decode('utf8')))

        self.producer.produce(topic='binance-topic', value=message, callback=acked)
        self.producer.poll(1)

    async def send_message(self, topic, message):
        loop = asyncio.get_event_loop()
        await loop.run_in_executor(self.executor, self._send_sync, topic, message)

    def _flush_sync(self, timeout):
        self.producer.flush(timeout)

    async def close(self):
        loop = asyncio.get_event_loop()
        await loop.run_in_executor(self.executor, self._flush_sync, 10)
        self.executor.shutdown(wait=True)