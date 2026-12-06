import asyncio

from assistant.application.ports import ReminderSchedule


class Scheduler:
    def __init__(self, store: ReminderSchedule, *, destination: int) -> None:
        self._store = store
        self._destination = destination

    async def run(self) -> None:
        while True:
            await self._store.enqueue_due(destination=self._destination, limit=100)
            await asyncio.sleep(10)
