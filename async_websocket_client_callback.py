from abc import ABC, abstractmethod

class AsyncWebsocketClientCallback(ABC):
    @abstractmethod
    async def on_message(self, message):
        pass

    @abstractmethod
    async def on_connect(self):
        pass

    @abstractmethod
    async def on_close(self):
        pass

    @abstractmethod
    async def on_error(self, error):
        pass
