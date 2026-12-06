import asyncio
import logging
from time import monotonic

from opentelemetry.trace import Tracer

from assistant.application.ports import DeliveryTransport, Outbox
from assistant.domain.delivery import SendResult
from assistant.domain.errors import PersistenceError
from assistant.domain.time import Deadline
from assistant.tracing import elapsed_ms, get_tracer, mark_span_error, safe_span, sanitize_code, set_span_attributes

_log = logging.getLogger(__name__)
_TRUSTED_DELIVERY_ERROR_CODES = frozenset(
    {
        "delivery_timeout",
        "delivery_unknown",
        "recipient_changed",
        "store_unavailable",
        "telegram_invalid_callback_data",
        "telegram_invalid_message_length",
        "telegram_network_error",
        "telegram_rate_limit",
        "telegram_rejected",
        "telegram_server_error",
        "telegram_timeout",
    }
)


def _tracer() -> Tracer:
    return get_tracer("assistant.channels.delivery")


def _safe_delivery_error_code(raw: object) -> str:
    return sanitize_code(raw, _TRUSTED_DELIVERY_ERROR_CODES, fallback="delivery_error")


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
        extra["error_code"] = _safe_delivery_error_code(result.error_code)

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
            with safe_span(
                _tracer(),
                "delivery.send",
                attributes={
                    "assistant.delivery.id": str(delivery.id),
                    "assistant.delivery.attempt_count": delivery.attempt_count,
                },
            ) as span:
                _log.info(
                    "delivery_attempt_started",
                    extra={"delivery_id": delivery.id, "attempt_count": delivery.attempt_count},
                )

                try:
                    async with asyncio.timeout(15):
                        result = await self._transport.send(delivery, deadline=Deadline.after(15))
                except TimeoutError:
                    result = SendResult("uncertain", error_code="delivery_timeout")
                except asyncio.CancelledError:
                    mark_span_error(span, error_code="cancelled")
                    raise

                safe_code = _safe_delivery_error_code(result.error_code) if result.error_code is not None else None
                set_span_attributes(span, {"assistant.delivery.send_status": result.status})
                if result.status != "sent":
                    mark_span_error(span, error_code=safe_code)

                _log_attempt_result(delivery.id, delivery.attempt_count, result, elapsed_ms(started_at))

                try:
                    await self._outbox.finish_delivery(delivery, result)
                except PersistenceError as exc:
                    code = _safe_delivery_error_code(exc.failure.code)
                    set_span_attributes(span, {"assistant.delivery.outbox_recorded": False})
                    mark_span_error(span, error_code=code)
                    _log.error(
                        "delivery_finish_failed",
                        extra={
                            "delivery_id": delivery.id,
                            "attempt_count": delivery.attempt_count,
                            "error_code": code,
                        },
                    )
                    raise
                except asyncio.CancelledError:
                    set_span_attributes(span, {"assistant.delivery.outbox_recorded": False})
                    mark_span_error(span, error_code="cancelled")
                    raise

                set_span_attributes(span, {"assistant.delivery.outbox_recorded": True})
                _log.debug(
                    "delivery_outcome_recorded",
                    extra={
                        "delivery_id": delivery.id,
                        "attempt_count": delivery.attempt_count,
                        "status": result.status,
                    },
                )
