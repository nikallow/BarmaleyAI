import asyncio
from datetime import UTC, datetime, timedelta

import httpx

from assistant.domain.delivery import Delivery, SendResult
from assistant.domain.json import Object, object_value, parse_json
from assistant.domain.time import Deadline


class TelegramTransport:
    def __init__(self, token: str, chat_id: int, *, transport: httpx.AsyncBaseTransport | None = None) -> None:
        self._chat_id = chat_id
        self._client = httpx.AsyncClient(
            base_url=f"https://api.telegram.org/bot{token}/",
            transport=transport,
            trust_env=False,
            follow_redirects=False,
        )

    async def close(self) -> None:
        await self._client.aclose()

    async def send(self, delivery: Delivery, *, deadline: Deadline) -> SendResult:
        if delivery.destination != self._chat_id:
            return SendResult("rejected_permanent", error_code="recipient_changed")

        payload: Object = {"chat_id": self._chat_id, "text": delivery.text}
        if delivery.buttons:
            payload["reply_markup"] = {"inline_keyboard": [[button] for button in delivery.buttons]}

        try:
            async with asyncio.timeout(deadline.require()):
                response = await self._client.post("sendMessage", json=payload)
                data = object_value(parse_json(response.text, max_bytes=1024 * 1024))
        except httpx.RequestError, TimeoutError, TypeError, ValueError:
            return SendResult("uncertain", error_code="delivery_unknown")

        return _parse_send_result(response.status_code, data)


def _parse_send_result(http_status: int, data: Object) -> SendResult:
    if http_status == 200 and data.get("ok") is True:
        result = data.get("result")
        if isinstance(result, dict):
            message_id = result.get("message_id")
            if isinstance(message_id, int) and not isinstance(message_id, bool) and message_id > 0:
                return SendResult("sent", external_message_id=message_id)

    if data.get("ok") is False:
        code = data.get("error_code")
        if http_status == 429 and code == 429:
            parameters = data.get("parameters")
            retry_after = parameters.get("retry_after") if isinstance(parameters, dict) else None
            delay = retry_after if isinstance(retry_after, int) and not isinstance(retry_after, bool) else 5
            if 0 < delay <= 86400:
                return SendResult(
                    "rejected_temporary",
                    error_code="telegram_rate_limit",
                    retry_at=datetime.now(UTC) + timedelta(seconds=delay),
                )
        if http_status in {400, 401, 403, 404} and code == http_status:
            return SendResult("rejected_permanent", error_code="telegram_rejected")

    return SendResult("uncertain", error_code="delivery_unknown")
