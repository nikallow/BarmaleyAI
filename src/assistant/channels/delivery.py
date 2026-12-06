import asyncio

from assistant.application.ports import DeliveryTransport, Outbox
from assistant.domain.delivery import SendResult
from assistant.domain.time import Deadline


class DeliverySender:
    def __init__(self, outbox: Outbox, transport: DeliveryTransport) -> None:
        self._outbox = outbox
        self._transport = transport

    async def run(self) -> None:
        await self._outbox.recover_deliveries()

        while True:
            delivery = await self._outbox.claim_delivery()
            if delivery is None:
                await asyncio.sleep(0.5)
                continue

            try:
                async with asyncio.timeout(15):
                    result = await self._transport.send(delivery, deadline=Deadline.after(15))
            except TimeoutError:
                result = SendResult("uncertain", error_code="delivery_timeout")

            await self._outbox.finish_delivery(delivery, result)
