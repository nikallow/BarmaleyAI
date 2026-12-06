import asyncio
import logging

from assistant.application.ports import ReminderSchedule

_log = logging.getLogger(__name__)


class Scheduler:
    def __init__(self, store: ReminderSchedule, *, destination: int) -> None:
        self._store = store
        self._destination = destination

    async def run(self) -> None:
        while True:
            enqueued = await self._store.enqueue_due(destination=self._destination, limit=100)
            if enqueued > 0:
                _log.info("reminders_enqueued", extra={"enqueued_count": enqueued})

            await asyncio.sleep(10)
