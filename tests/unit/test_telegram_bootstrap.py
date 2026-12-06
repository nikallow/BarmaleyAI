import asyncio
import signal
import sys
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from assistant import bootstrap
from assistant.channels.telegram.models import TelegramMessage, TelegramReply
from assistant.config import TelegramConfigurationError, load_settings
from assistant.domain.delivery import SendResult
from assistant.domain.errors import AssistantError, PersistenceError, UnavailableError
from assistant.domain.time import Deadline


def _environment(tmp_path: Path) -> Mapping[str, str]:
    return {
        "ASSISTANT_OWNER_ID": "owner",
        "ASSISTANT_WORKSPACE_ID": "ws",
        "ASSISTANT_WORKSPACE_PATH": str(tmp_path),
        "ASSISTANT_TIMEZONE": "UTC",
        "ASSISTANT_POLICY_VERSION": "1",
        "ASSISTANT_WORKSPACE_VERSION": "1",
        "ASSISTANT_DATABASE_URL": "postgresql://localhost/test_unused",
        "LITELLM_BASE_URL": "http://localhost:4000",
        "LITELLM_API_KEY": "test-key",
        "ASSISTANT_CONTEXT_WINDOW": "8192",
    }


def test_invalid_telegram_configuration_is_reported_by_check_and_disabled_in_daemon(tmp_path: Path) -> None:
    env = {**_environment(tmp_path), "TELEGRAM_USER_ID": "42", "TELEGRAM_CHAT_ID": "not-an-id"}

    with pytest.raises(TelegramConfigurationError, match="matching positive private chat/user ID"):
        load_settings(env)
    settings = load_settings(env, tolerate_invalid_telegram=True)

    assert settings.telegram is None
    assert settings.telegram_configuration_invalid


class _Probe:
    def __init__(self) -> None:
        self.started = asyncio.Event()
        self.stopped = asyncio.Event()

    async def run(self) -> None:
        self.started.set()
        try:
            await asyncio.Event().wait()
        finally:
            self.stopped.set()


class _DaemonProbe:
    def __init__(self) -> None:
        self.scheduler = _Probe()
        self.delivery = _Probe()
        self.polling = _Probe()
        self.worker_stopped = asyncio.Event()
        self.telegram_refused = asyncio.Event()
        self.transport_closed = asyncio.Event()
        self.reply_sent = asyncio.Event()

    async def close_transport(self) -> None:
        assert self.worker_stopped.is_set()
        assert self.scheduler.stopped.is_set()
        assert self.delivery.stopped.is_set()

        self.transport_closed.set()
        await asyncio.sleep(0)

    async def run_worker(self, mode: str) -> None:
        try:
            if mode != "disabled":
                await self.scheduler.started.wait()
                await self.delivery.started.wait()

            match mode:
                case "refused":
                    await self.telegram_refused.wait()
                case "active":
                    await self.polling.started.wait()
                case "handler-db-error":
                    await asyncio.Event().wait()

            assert callable(signal.getsignal(signal.SIGTERM))
            signal.raise_signal(signal.SIGTERM)
            await asyncio.Event().wait()
        finally:
            self.worker_stopped.set()


def _patch_storage_and_runtime(monkeypatch: pytest.MonkeyPatch, probe: _DaemonProbe, mode: str) -> AsyncMock:
    async def run_worker() -> None:
        await probe.run_worker(mode)

    blocked_docker = UnavailableError("docker_blocked", "Blocked test Docker runtime")
    checkpoint = (uuid4(), None, None, datetime.now(UTC))
    advance = AsyncMock()

    monkeypatch.setattr(bootstrap, "configure_logging", lambda _level: None)
    monkeypatch.setattr(bootstrap.PostgresPool, "open", AsyncMock())
    monkeypatch.setattr(bootstrap.PostgresPool, "close", AsyncMock())
    monkeypatch.setattr(bootstrap.LiteLLMGateway, "close", AsyncMock())
    monkeypatch.setattr(bootstrap.DockerContainerRuntime, "is_blocked", True)
    monkeypatch.setattr(bootstrap.DockerWorkspaceBackend, "verify_ready", AsyncMock(side_effect=blocked_docker))
    monkeypatch.setattr(bootstrap.DockerMCPRuntime, "verify_ready", AsyncMock())
    monkeypatch.setattr(bootstrap.MCPAdapter, "discover", AsyncMock(return_value=()))
    monkeypatch.setattr(bootstrap.Worker, "run", AsyncMock(side_effect=run_worker))
    monkeypatch.setattr(bootstrap.Scheduler, "run", AsyncMock(side_effect=probe.scheduler.run))
    monkeypatch.setattr(bootstrap.DeliverySender, "run", AsyncMock(side_effect=probe.delivery.run))
    monkeypatch.setattr(bootstrap.PostgresStore, "checkpoint", AsyncMock(return_value=checkpoint))
    monkeypatch.setattr(bootstrap.PostgresStore, "advance", advance)

    return advance


def _patch_telegram(monkeypatch: pytest.MonkeyPatch, probe: _DaemonProbe, mode: str) -> None:
    async def identify(**_kwargs: object) -> int:
        await asyncio.sleep(0)
        if mode == "refused":
            probe.telegram_refused.set()
            msg = "telegram_unauthorized"
            raise AssistantError(msg, "Telegram rejected bot authorization")

        return 123

    async def get_updates(**_kwargs: object) -> tuple[TelegramMessage, ...]:
        if probe.reply_sent.is_set():
            await probe.polling.run()

        return (TelegramMessage(1, 42, 42, "private", 1, "/help"),)

    async def send_reply(reply: TelegramReply, *, deadline: Deadline) -> SendResult:
        deadline.require()
        assert "/history" in reply.text
        probe.reply_sent.set()
        await asyncio.sleep(0)

        return SendResult("sent", external_message_id=97)

    monkeypatch.setattr(bootstrap.TelegramTransport, "get_me", AsyncMock(side_effect=identify))
    monkeypatch.setattr(bootstrap.TelegramTransport, "get_updates", AsyncMock(side_effect=get_updates))
    monkeypatch.setattr(bootstrap.TelegramTransport, "close", AsyncMock(side_effect=probe.close_transport))
    monkeypatch.setattr(bootstrap.TelegramTransport, "send_reply", AsyncMock(side_effect=send_reply))
    if mode == "handler-db-error":
        unavailable = PersistenceError("store_unavailable", "Unavailable")
        monkeypatch.setattr(bootstrap.TelegramHandler, "handle", AsyncMock(side_effect=unavailable))


@pytest.mark.parametrize("mode", ["disabled", "refused", "active", "handler-db-error"])
def test_daemon_supervises_and_closes_telegram_after_services(
    mode: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    for key, value in _environment(tmp_path).items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("ASSISTANT_STATE_DIR", str(tmp_path / "state"))
    telegram_env = {"TELEGRAM_USER_ID": "42", "TELEGRAM_CHAT_ID": "42", "TELEGRAM_BOT_TOKEN": "123:example"}
    for key, value in telegram_env.items():
        monkeypatch.setenv(key, value if mode != "disabled" else "")

    probe = _DaemonProbe()
    advance = _patch_storage_and_runtime(monkeypatch, probe, mode)
    _patch_telegram(monkeypatch, probe, mode)
    monkeypatch.setattr(sys, "argv", ["assistant", "serve"])

    assert bootstrap.main() == (1 if mode == "handler-db-error" else 0)

    assert advance.await_count == (1 if mode == "active" else 0)
    assert probe.worker_stopped.is_set()
    assert probe.transport_closed.is_set() == (mode != "disabled")
    assert probe.polling.stopped.is_set() == (mode == "active")
    assert probe.reply_sent.is_set() == (mode == "active")
    assert ("telegram_polling_stopped" in caplog.messages) == (mode == "refused")
