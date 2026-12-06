import argparse
import asyncio
import logging
import os
import signal
import sys
from collections.abc import Generator
from contextlib import contextmanager
from time import monotonic
from types import FrameType
from typing import NoReturn

from assistant.agent.context import ContextBuilder
from assistant.agent.loop import AgentLoop
from assistant.application.memory import MemoryService
from assistant.application.reminders import ReminderService
from assistant.application.scheduler import Scheduler
from assistant.application.service import ApplicationService
from assistant.application.worker import Worker
from assistant.channels.cli import CLI
from assistant.channels.delivery import DeliverySender
from assistant.channels.telegram.handler import TelegramHandler
from assistant.channels.telegram.models import TelegramOwner
from assistant.channels.telegram.polling import TelegramPoller
from assistant.channels.telegram.ports import TelegramPollingStoppedError
from assistant.config import Settings, load_settings
from assistant.domain.errors import AssistantError, FatalExecutionError, PersistenceError, UnavailableError
from assistant.domain.time import Deadline
from assistant.extensions.agents import WorkspaceExtensions
from assistant.infrastructure.docker.mcp import DEFAULT_ALLOWED_TOOLS, DEFAULT_SERVER_ID, DockerMCPRuntime
from assistant.infrastructure.docker.runtime import ContainerLimits, DockerContainerRuntime
from assistant.infrastructure.docker.workspace import DockerWorkspaceBackend
from assistant.infrastructure.litellm.gateway import LiteLLMGateway
from assistant.infrastructure.local_lock import daemon_lock
from assistant.infrastructure.mcp import MCPAdapter, MCPEnabledExtensions
from assistant.infrastructure.postgres.pool import PostgresPool
from assistant.infrastructure.postgres.store import PostgresStore
from assistant.infrastructure.telegram.transport import TelegramTransport
from assistant.infrastructure.telemetry.logging import configure_logging
from assistant.infrastructure.telemetry.tracing import TracingHandle, configure_tracing
from assistant.tools.dispatcher import ToolDispatcher
from assistant.tools.ports import WorkspaceBackend

_log = logging.getLogger("assistant.bootstrap")
_SHUTDOWN_GRACE_SECONDS = 15.0


class _DaemonWatchdog:
    """Keep process deadlines armed even when the daemon's event loop is blocked."""

    def __init__(self) -> None:
        self._deadline: float | None = None
        self._shutdown_deadline: float | None = None

    @contextmanager
    def limit(self, seconds: float) -> Generator[None]:
        previous = self._deadline
        deadline = monotonic() + seconds
        self._deadline = deadline if previous is None else min(previous, deadline)

        try:
            self._arm()
            yield
        finally:
            self._deadline = previous
            self._arm()

    def shutdown_after(self, seconds: float) -> None:
        self._shutdown_deadline = monotonic() + seconds
        self._arm()

    def _arm(self) -> None:
        while True:
            shutdown = self._shutdown_deadline
            deadlines = [deadline for deadline in (self._deadline, shutdown) if deadline is not None]
            remaining = max(0.000001, min(deadlines) - monotonic()) if deadlines else 0.0

            signal.setitimer(signal.ITIMER_REAL, remaining)
            if shutdown == self._shutdown_deadline:
                return


def _safe_exception_code(exc: OSError | RuntimeError | ValueError) -> str:
    if isinstance(exc, OSError):
        return "os_error"
    if isinstance(exc, RuntimeError):
        return "runtime_error"

    return "invalid_value"


async def _build_mcp_extensions(
    runtime: DockerMCPRuntime,
    settings: Settings,
    workspace: WorkspaceBackend,
) -> WorkspaceExtensions:
    fallback = WorkspaceExtensions(workspace)
    deadline = Deadline.after(settings.docker.timeout)
    try:
        profile = await runtime.verify_ready(
            image=settings.docker.mcp_image,
            server_id=DEFAULT_SERVER_ID,
            allowed_tools=DEFAULT_ALLOWED_TOOLS,
            deadline=deadline,
        )
        adapter = MCPAdapter(runtime)
        tools = await adapter.discover(profile, deadline=deadline)
    except FatalExecutionError:
        raise
    except AssistantError as exc:
        _log.warning("mcp_startup_unavailable", extra={"error_code": exc.failure.code})
        return fallback

    return MCPEnabledExtensions(workspace, adapter, tools)


def _abort_process(_reason: str) -> NoReturn:
    _log.critical("daemon_abort", extra={"error_code": "shutdown_budget_exceeded"})
    sys.stderr.flush()
    sys.stdout.flush()
    os._exit(1)


async def _build_agent_loop(
    settings: Settings,
    gateway: LiteLLMGateway,
    store: PostgresStore,
    workspace: DockerWorkspaceBackend,
    mcp_runtime: DockerMCPRuntime,
) -> tuple[AgentLoop, ToolDispatcher]:
    extensions = await _build_mcp_extensions(mcp_runtime, settings, workspace)
    reminders = ReminderService(store, configured=settings.telegram is not None)
    dispatcher = ToolDispatcher(workspace, extensions, reminders, store, store)
    context = ContextBuilder(
        store,
        gateway,
        extensions,
        limits=settings.gateway.context,
        timezone=settings.timezone,
        embedding_model=settings.gateway.embedding_model,
        embedding_space=settings.gateway.embedding_space,
    )
    loop = AgentLoop(gateway, context, dispatcher, max_output=settings.gateway.context.output)
    return loop, dispatcher


async def _serve(
    settings: Settings,
    stop: asyncio.Event,
    watchdog: _DaemonWatchdog,
    tracing: TracingHandle,
) -> None:
    pool = PostgresPool(settings.database_url)
    gateway = LiteLLMGateway(settings.gateway.base_url, settings.gateway.api_key)
    telegram_transport = (
        TelegramTransport(settings.telegram.token, settings.telegram.chat_id) if settings.telegram is not None else None
    )

    docker_limits = ContainerLimits(
        cpus=settings.docker.cpus,
        memory_mib=settings.docker.memory_mib,
        pids=settings.docker.pids,
        tmp_mib=settings.docker.tmp_mib,
        shm_mib=settings.docker.shm_mib,
        operation_timeout=settings.docker.timeout,
        cleanup_timeout=settings.docker.cleanup_timeout,
    )
    runtime = DockerContainerRuntime(limits=docker_limits)
    mcp_runtime = DockerMCPRuntime(limits=docker_limits)
    workspace = DockerWorkspaceBackend(
        {settings.authorization.workspace_id: settings.docker.workspace},
        image=settings.docker.sandbox_image,
        shell=settings.docker.shell,
        max_output_bytes=settings.docker.output_bytes,
        runtime=runtime,
        validate_paths=True,
    )

    try:
        _log.info("daemon_starting")
        with watchdog.limit(_SHUTDOWN_GRACE_SECONDS + 5):
            await pool.open()
            try:
                await workspace.verify_ready(deadline=Deadline.after(settings.docker.timeout))
            except UnavailableError as exc:
                if not runtime.is_blocked:
                    raise
                _log.error("agent_worker_blocked", extra={"error_code": exc.failure.code})

        chat_id = settings.telegram.chat_id if settings.telegram is not None else None
        store = PostgresStore(pool, settings.database_url, telegram_chat_id=chat_id)
        loop, dispatcher = await _build_agent_loop(settings, gateway, store, workspace, mcp_runtime)

        def docker_blocked_reason() -> str | None:
            if runtime.is_blocked:
                return runtime.blocked_reason or "Docker runtime is blocked pending operator cleanup."
            if mcp_runtime.is_blocked:
                return mcp_runtime.blocked_reason or "MCP runtime is blocked pending operator cleanup."
            return None

        worker = Worker(
            store,
            loop,
            dispatcher,
            owner_id=settings.owner_id,
            authorization=settings.authorization,
            execution_seconds=settings.execution_seconds,
            is_blocked=docker_blocked_reason,
            abort_process=_abort_process,
        )

        telegram = _telegram_services(settings, store, gateway, telegram_transport)
        _log.info("daemon_initialized", extra={"status": "degraded" if runtime.is_blocked else "ready"})
        await _run_services(worker, store, telegram, stop=stop, watchdog=watchdog)
    finally:
        with watchdog.limit(_SHUTDOWN_GRACE_SECONDS):
            await gateway.close()
            if telegram_transport is not None:
                await telegram_transport.close()
            await pool.close()
            tracing.shutdown(timeout_seconds=2.0)
        _log.info("daemon_stopped")


def _telegram_services(
    settings: Settings, store: PostgresStore, gateway: LiteLLMGateway, transport: TelegramTransport | None
) -> tuple[TelegramTransport, int, TelegramPoller] | None:
    telegram = settings.telegram
    if transport is None or telegram is None:
        return None

    service = ApplicationService(store, owner_id=settings.owner_id, authorization=settings.authorization)
    memory = MemoryService(
        store,
        gateway,
        owner_id=settings.owner_id,
        model=settings.gateway.embedding_model,
        space=settings.gateway.embedding_space,
    )
    handler = TelegramHandler(service, memory, bot_token=telegram.token)
    owner = TelegramOwner(settings.owner_id, telegram.user_id, telegram.chat_id)
    poller = TelegramPoller(transport, store, handler, owner=owner, replies=transport)

    return transport, telegram.chat_id, poller


async def _supervise_telegram(poller: TelegramPoller, stop: asyncio.Event) -> None:
    try:
        await poller.run()
    except TelegramPollingStoppedError as error:
        _log.warning("telegram_polling_stopped", extra={"error_code": error.failure.code})
        await stop.wait()
    else:
        msg = "Telegram poller returned unexpectedly"
        raise RuntimeError(msg)


async def _run_services(
    worker: Worker,
    store: PostgresStore,
    telegram: tuple[TelegramTransport, int, TelegramPoller] | None,
    *,
    stop: asyncio.Event,
    watchdog: _DaemonWatchdog,
) -> None:
    tasks: list[asyncio.Task[None]] = [asyncio.create_task(worker.run(), name="worker")]
    if telegram is not None:
        telegram_transport, chat_id, poller = telegram
        scheduler = Scheduler(store, destination=chat_id)
        delivery = DeliverySender(store, telegram_transport)
        tasks.extend(
            (
                asyncio.create_task(scheduler.run(), name="scheduler"),
                asyncio.create_task(delivery.run(), name="delivery"),
                asyncio.create_task(_supervise_telegram(poller, stop), name="telegram"),
            )
        )

    stop_task = asyncio.create_task(stop.wait(), name="stop")
    primary_error: BaseException | None = None

    try:
        done, _ = await asyncio.wait((*tasks, stop_task), return_when=asyncio.FIRST_COMPLETED)
        for finished in done:
            if finished is not stop_task:
                finished.result()
    except BaseException as exc:
        primary_error = exc
        raise
    finally:
        await _shutdown_services((*tasks, stop_task), primary_error=primary_error, watchdog=watchdog)


async def _shutdown_services(
    tasks: tuple[asyncio.Task[object], ...],
    *,
    primary_error: BaseException | None,
    watchdog: _DaemonWatchdog,
) -> None:
    _log.info("daemon_stopping")

    with watchdog.limit(_SHUTDOWN_GRACE_SECONDS):
        for task in tasks:
            if not task.done():
                task.cancel()

        results = await asyncio.gather(*tasks, return_exceptions=True)

    critical_error: BaseException | None = None
    for task, result in zip(tasks, results, strict=True):
        if isinstance(result, BaseException) and not isinstance(result, asyncio.CancelledError):
            code = result.failure.code if isinstance(result, AssistantError) else "unexpected_error"
            _log.error("service_shutdown_error", extra={"service": task.get_name(), "error_code": code})
            if critical_error is None and isinstance(result, (PersistenceError, FatalExecutionError)):
                critical_error = result

    if critical_error is not None and (primary_error is None or isinstance(primary_error, asyncio.CancelledError)):
        raise critical_error


def _run_daemon(settings: Settings, tracing: TracingHandle) -> None:
    with daemon_lock(settings.state_dir):
        stop = asyncio.Event()
        watchdog = _DaemonWatchdog()
        runner = asyncio.Runner()
        loop = runner.get_loop()
        stopping = False

        def request_shutdown(signum: int, _frame: FrameType | None) -> None:
            nonlocal stopping
            if stopping:
                os._exit(128 + signum)
            stopping = True
            watchdog.shutdown_after(2 * _SHUTDOWN_GRACE_SECONDS)
            loop.call_soon_threadsafe(stop.set)

        alarm = signal.signal(signal.SIGALRM, signal.SIG_DFL)
        interrupt = signal.signal(signal.SIGINT, request_shutdown)
        terminate = signal.signal(signal.SIGTERM, request_shutdown)

        try:
            runner.run(_serve(settings, stop, watchdog, tracing))
        finally:
            try:
                with watchdog.limit(_SHUTDOWN_GRACE_SECONDS):
                    runner.close()
            finally:
                signal.signal(signal.SIGINT, interrupt)
                signal.signal(signal.SIGTERM, terminate)
                signal.setitimer(signal.ITIMER_REAL, 0)
                signal.signal(signal.SIGALRM, alarm)


def _run_chat(settings: Settings, tracing: TracingHandle) -> None:
    pool = PostgresPool(settings.database_url)
    gateway = LiteLLMGateway(settings.gateway.base_url, settings.gateway.api_key)
    chat_id = settings.telegram.chat_id if settings.telegram is not None else None
    store = PostgresStore(pool, settings.database_url, telegram_chat_id=chat_id)
    service = ApplicationService(store, owner_id=settings.owner_id, authorization=settings.authorization)
    memory = MemoryService(
        store,
        gateway,
        owner_id=settings.owner_id,
        model=settings.gateway.embedding_model,
        space=settings.gateway.embedding_space,
    )
    with asyncio.Runner() as runner:
        try:
            runner.run(pool.open())

            CLI(service, owner_id=settings.owner_id, memory=memory).run(runner)
        finally:
            runner.run(gateway.close())
            runner.run(pool.close())
            tracing.shutdown(timeout_seconds=2.0)


def main() -> int:
    parser = argparse.ArgumentParser(prog="assistant", description="BarmaleyAI personal assistant")
    parser.add_argument("command", choices=("check-config", "serve", "chat"))
    args = parser.parse_args()
    command: object = args.command

    try:
        settings = load_settings(
            os.environ,
            tolerate_invalid_telegram=command == "serve",
            tolerate_invalid_otlp=command == "serve",
        )
    except (ValueError, KeyError) as exc:
        sys.stderr.write(f"Invalid configuration: {exc}\n")
        return 2

    if command == "check-config":
        sys.stdout.write("Configuration syntax is valid. External services have not been checked.\n")
        return 0

    configure_logging(settings.log_level)
    if settings.telegram_configuration_invalid:
        _log.warning("telegram_disabled", extra={"error_code": "telegram_invalid_configuration"})
    if settings.otlp_configuration_invalid:
        _log.warning("tracing_disabled", extra={"error_code": "otlp_invalid_configuration"})

    try:
        tracing = configure_tracing(settings.otlp_endpoint)
    except OSError, RuntimeError, ValueError:
        _log.warning("tracing_disabled", extra={"error_code": "tracing_init_failed"})
        tracing = TracingHandle()

    try:
        if command == "serve":
            _run_daemon(settings, tracing)
        else:
            _run_chat(settings, tracing)
    except AssistantError as exc:
        _log.error("application_failed", extra={"error_code": exc.failure.code})
        return 1
    except KeyboardInterrupt:
        return 130
    except (OSError, RuntimeError, ValueError) as exc:
        _log.error("application_failed", extra={"error_code": _safe_exception_code(exc)})
        return 1
    finally:
        tracing.shutdown(timeout_seconds=2.0)

    return 0
