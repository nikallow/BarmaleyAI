import asyncio
import logging
from time import monotonic

from assistant.application.ports import DeliveryTransport, Outbox
from assistant.domain.delivery import SendResult
from assistant.domain.errors import PersistenceError
from assistant.domain.time import Deadline

_log = logging.getLogger(__name__)


def _elapsed_ms(started_at: float) -> float:
    return round((monotonic() - started_at) * 1000, 3)


def _log_attempt_result(delivery_id: object, attempt_count: int, result: SendResult, duration_ms: float) -> None:
    level = (
        logging.ERROR
        if result.status == "uncertain"
        else (logging.INFO if result.status == "sent" else logging.WARNING)
    )
    extra: dict[str, object] = {
        "delivery_id": delivery_id,
        "attempt_count": attempt_count,
        "status": result.status,
        "duration_ms": duration_ms,
    }
    if result.error_code is not None:
        extra["error_code"] = result.error_code

    _log.log(level, "delivery_attempt_finished", extra=extra)


class DeliverySender:
    def __init__(self, outbox: Outbox, transport: DeliveryTransport) -> None:
        self._outbox = outbox
        self._transport = transport

    async def run(self) -> None:
        recovered = await self._outbox.recover_deliveries()
        if recovered > 0:
            _log.warning("deliveries_recovered", extra={"recovered_count": recovered})

        while True:
            delivery = await self._outbox.claim_delivery()
            if delivery is None:
                await asyncio.sleep(0.5)
                continue

            started_at = monotonic()
            _log.info(
                "delivery_attempt_started",
                extra={"delivery_id": delivery.id, "attempt_count": delivery.attempt_count},
            )

            try:
                async with asyncio.timeout(15):
                    result = await self._transport.send(delivery, deadline=Deadline.after(15))
            except TimeoutError:
                result = SendResult("uncertain", error_code="delivery_timeout")

            _log_attempt_result(delivery.id, delivery.attempt_count, result, _elapsed_ms(started_at))

            try:
                await self._outbox.finish_delivery(delivery, result)
            except PersistenceError as exc:
                _log.error(
                    "delivery_finish_failed",
                    extra={
                        "delivery_id": delivery.id,
                        "attempt_count": delivery.attempt_count,
                        "error_code": exc.failure.code,
                    },
                )
                raise

            _log.debug(
                "delivery_outcome_recorded",
                extra={
                    "delivery_id": delivery.id,
                    "attempt_count": delivery.attempt_count,
                    "status": result.status,
                },
            )
