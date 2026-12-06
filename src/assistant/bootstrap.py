import argparse
import asyncio
import logging
import os
import signal
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from json import dumps
from time import monotonic
from types import FrameType
from typing import cast

from psycopg import Error
from psycopg.conninfo import conninfo_to_dict
from psycopg_pool import PoolTimeout

from .agent.executors import ExecutorBundle, ExecutorConfigurationError, build_production_executors
from .application.ports import WorkerGuardError
from .application.service import AgentService
from .application.worker import Worker, WorkerError
from .channels.cli import CLI
from .config import RuntimeSettings, WorkspaceBinding
from .domain import Actor, Scope, TargetOS, TurnOutput
from .infrastructure.postgres.store import PostgresStore

_log = logging.getLogger("assistant.bootstrap")

type BuildExecutors = Callable[[PostgresStore, RuntimeSettings, str], Awaitable[ExecutorBundle]]
_PRODUCTION_EXECUTORS: BuildExecutors = build_production_executors


class ConfigurationError(ValueError):
    pass


def _required(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise ConfigurationError(f"Set {name}.")

    return value


def _load_configuration(demo: bool) -> tuple[PostgresStore, RuntimeSettings, str]:
    url_name = "ASSISTANT_DEMO_DATABASE_URL" if demo else "ASSISTANT_DATABASE_URL"
    database_url = _required(url_name)
    try:
        database_name = conninfo_to_dict(database_url).get("dbname")
    except Error:
        raise ConfigurationError(f"{url_name} must be a valid PostgreSQL connection string.") from None

    if not isinstance(database_name, str) or not database_name:
        raise ConfigurationError(f"{url_name} must specify a database name.")
    if demo and not database_name.endswith("_demo"):
        raise ConfigurationError("The demo database name must end in _demo.")
    if not demo and database_name.endswith("_demo"):
        raise ConfigurationError("Database names ending in _demo are reserved for demo mode.")

    owner = Actor(_required("ASSISTANT_OWNER_ID"))
    workspace_id = _required("ASSISTANT_WORKSPACE_ID")
    target_os = _required("ASSISTANT_TARGET_OS")
    if target_os not in ("linux", "windows"):
        raise ConfigurationError("ASSISTANT_TARGET_OS must be linux or windows.")

    grants = frozenset(
        grant for part in os.environ.get("ASSISTANT_ALLOWED_GRANTS", "").split(",") if (grant := part.strip())
    )
    binding = WorkspaceBinding(
        cast(TargetOS, target_os), _required("ASSISTANT_WORKSPACE_VERSION"), frozenset() if demo else grants
    )
    settings = RuntimeSettings(owner, {workspace_id: binding}, _required("ASSISTANT_POLICY_VERSION"))

    return PostgresStore(database_url, database_name=database_name), settings, workspace_id


async def _demo_turn(scope: Scope, text: str, *, deadline: float) -> TurnOutput:
    return TurnOutput(({"role": "user", "content": text}, {"role": "assistant", "content": f"[DEMO echo] {text}"}))


class _DaemonWatchdog:
    """Keep process deadlines armed even when the daemon's event loop is blocked."""

    def __init__(self) -> None:
        self._deadline: float | None = None
        self._shutdown_deadline: float | None = None

    @contextmanager
    def limit(self, seconds: float) -> Iterator[None]:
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
            remaining = max(0.000001, min(deadlines) - monotonic()) if deadlines else 0
            signal.setitimer(signal.ITIMER_REAL, remaining)
            # A signal handler can add a shutdown deadline while an operation arms its timer.
            if shutdown == self._shutdown_deadline:
                return


async def _serve(
    store: PostgresStore,
    settings: RuntimeSettings,
    workspace_id: str,
    build_executors: BuildExecutors,
    stop: asyncio.Event,
    watchdog: _DaemonWatchdog,
    grace: float,
) -> None:
    executors: ExecutorBundle | None = None
    try:
        with watchdog.limit(grace + 5):
            await store.open()

        with watchdog.limit(grace + 20):
            executors = await build_executors(store, settings, workspace_id)
        worker = Worker(
            store,
            settings,
            run_turn=executors.run_turn,
            run_effect=executors.run_effect,
            watchdog=watchdog.limit,
        )
        await worker.run(stop)
    finally:
        try:
            if executors is not None:
                with watchdog.limit(grace):
                    await executors.aclose()
        finally:
            with watchdog.limit(grace):
                await store.close()


def _run_daemon(
    store: PostgresStore,
    settings: RuntimeSettings,
    workspace_id: str,
    build_executors: BuildExecutors,
) -> None:
    stop = asyncio.Event()
    watchdog = _DaemonWatchdog()
    runner = asyncio.Runner()
    loop = runner.get_loop()
    stopping = False

    def request_shutdown(signum: int, frame: FrameType | None) -> None:
        nonlocal stopping
        if stopping:
            os._exit(128 + signum)

        stopping = True
        # Allow a cleanup interval plus time for database finalization and resource closure.
        watchdog.shutdown_after(2 * settings.shutdown_grace + settings.guard_timeout)
        loop.call_soon_threadsafe(stop.set)

    alarm = signal.signal(signal.SIGALRM, signal.SIG_DFL)
    interrupt = signal.signal(signal.SIGINT, request_shutdown)
    terminate = signal.signal(signal.SIGTERM, request_shutdown)
    try:
        runner.run(
            _serve(
                store,
                settings,
                workspace_id,
                build_executors,
                stop,
                watchdog,
                settings.shutdown_grace,
            )
        )
    finally:
        try:
            with watchdog.limit(settings.shutdown_grace):
                runner.close()
        finally:
            signal.signal(signal.SIGINT, interrupt)
            signal.signal(signal.SIGTERM, terminate)
            signal.setitimer(signal.ITIMER_REAL, 0)
            signal.signal(signal.SIGALRM, alarm)


class _JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        fields = {"level": record.levelname, "event": record.msg}
        for key in ("task_id", "source", "kind", "status", "recovered_count", "reason"):
            if key in record.__dict__:
                fields[key] = record.__dict__[key]

        return dumps(fields)


def _configure_logging() -> None:
    handler = logging.StreamHandler()
    handler.addFilter(logging.Filter("assistant"))
    handler.setFormatter(_JsonFormatter())
    # Driver diagnostics can contain connection details or values from SQL errors.
    logging.basicConfig(level=logging.INFO, handlers=[handler], force=True)


async def _build_demo_executors(
    store: PostgresStore,
    settings: RuntimeSettings,
    workspace_id: str,
) -> ExecutorBundle:
    async def close() -> None:
        return None

    return ExecutorBundle(_demo_turn, None, close)


def main() -> int:
    parser = argparse.ArgumentParser(prog="assistant", description="BarmaleyAI")
    commands = parser.add_subparsers(dest="command")
    commands.add_parser("serve", help="Run the task daemon").add_argument(
        "--demo", action="store_true", help="Run the demo echo executor against the disposable demo database"
    )
    commands.add_parser("chat", help="Open the interactive CLI").add_argument(
        "--demo", action="store_true", help="Use the disposable demo database"
    )
    args = parser.parse_args()
    if args.command is None:
        parser.print_help()
        return 0

    _configure_logging()
    try:
        factory = _PRODUCTION_EXECUTORS

        store, settings, workspace_id = _load_configuration(args.demo)
        if args.command == "chat":
            with asyncio.Runner() as runner:
                try:
                    runner.run(store.open())
                    CLI(AgentService(store, settings), settings, workspace_id, demo=args.demo).run(runner)
                finally:
                    runner.run(store.close())
        elif args.demo:
            _run_daemon(store, settings, workspace_id, _build_demo_executors)
        else:
            _run_daemon(store, settings, workspace_id, factory)
    except (ConfigurationError, ExecutorConfigurationError, WorkerGuardError, WorkerError) as exc:
        _log.error("application_failed", extra={"reason": str(exc)})
        return 1
    except PoolTimeout:
        _log.error("application_failed", extra={"reason": "Database pool did not become ready in time."})
        return 1
    except Exception:
        _log.error("application_failed", extra={"reason": "Unexpected startup or runtime failure."})
        return 1
    except KeyboardInterrupt:
        return 130

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
