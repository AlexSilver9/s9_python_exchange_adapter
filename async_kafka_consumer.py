import concurrent.futures
from confluent_kafka import Consumer, KafkaException, KafkaError
import sys
import asyncio

class AsyncKafkaConsumer:

    def __init__(self, config):
        self.config = config
        self.consumer = Consumer(config)
        self.running = True
        self.executor = concurrent.futures.ThreadPoolExecutor(max_workers=2)

    def _consuming_sync(self, topic):
        try:
            self.consumer.subscribe([topic])
            while self.running:
                message = self.consumer.poll(20)

                if message is None:
                    continue

                if message.error():
                    if message.error().code() == KafkaError._PARTITION_EOF:
                        # End of partition event
                        sys.stderr.write('%% %s [%d] reached end at offset %d\n' %
                                         (message.topic(), message.partition(), message.offset()))
                    elif message.error():
                        raise KafkaException(message.error())
                else:
                    print("Received message from Kafka: %s" % message.value().decode('utf-8'))
                    self.consumer.commit(asynchronous=False)
        finally:
            self.consumer.close()

    async def consume_messages(self, topic):
        loop = asyncio.get_event_loop()
        await loop.run_in_executor(self.executor, self._consuming_sync, topic)

    async def stop_consuming(self):
        self.executor.shutdown(wait=True)