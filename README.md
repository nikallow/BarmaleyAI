# BarmaleyAI

Personal AI assistant. Python 3.14, uv, PostgreSQL, LiteLLM, Docker.

## Development

```sh
mise install
mise run sync
mise run check
uv run assistant --help
```

## Infrastructure

Copy `.env.example` and `deploy/.env.example` to `.env` and `deploy/.env`. Fill credentials and the OpenAI-compatible upstream URL, model and key, then run `mise run up`.

- LiteLLM: http://127.0.0.1:4000/ui (`assistant-chat`)
- Jaeger: http://127.0.0.1:16686
- PostgreSQL: `127.0.0.1:5432` (`assistant_db`, `litellm_db`)

Create a restricted virtual key in LiteLLM and put it in `.env`. Configure `assistant-embedding` separately when an embedding endpoint is available.

Set `ASSISTANT_DATABASE_URL` in the environment or `.env` and run `mise run migrate` to apply the application schema.
`mise run down` stops services. DB initialization runs only on a fresh volume.

## Sandbox image

The sandbox runner (`src/assistant/sandbox.py`) uses the local Docker CLI (`unix://` daemon, no image auto-pull) to run temporary, isolated Linux containers for `file_tree`, `file_read`, `file_replace`, and `shell_run` against an operator-configured dedicated workspace directory (`ASSISTANT_WORKSPACE_PATH`).

Build the sandbox image once (or after modifying `deploy/sandbox/`):

```sh
mise run sandbox-build
```

The image (`barmaley-sandbox:latest`, configurable via `ASSISTANT_SANDBOX_IMAGE`) includes Python 3.14, Bash, PowerShell 7+, basic Linux utilities, the trusted file helper (`/opt/sandbox/fs_helper.py`), and a shared shell entrypoint (`/opt/sandbox/pwsh_helper.py`). Both shells read the script from a private file in the container's `/tmp` and receive `/dev/null` as stdin. Select the active shell profile at daemon startup via `ASSISTANT_SHELL=bash` (default) or `ASSISTANT_SHELL=pwsh`. Restart the daemon after switching shells and bump `ASSISTANT_WORKSPACE_VERSION`.

Containers run without network access (`--network=none`), as the host non-root UID/GID (or `1000:1000` when invoked as root), with a read-only root filesystem, dropped capabilities, `no-new-privileges`, bounded CPU/memory/PIDs/tmpfs/shm/combined output (`256 KiB`), and empty proxy environment overrides. Only the configured workspace is mounted (read-only for `file_tree`, `file_read`, and `shell_run`; writable only for `file_replace`). On Fedora with SELinux enforcing, create a fresh dedicated directory owned by your host user outside the source checkout and home root; do not disable SELinux.

Verify the local sandbox build and run the Docker acceptance tests:

```sh
mise run sandbox-build
uv run pytest -m docker -v
```

## Isolated MCP runtime

The MCP launch runtime (`src/assistant/mcp_runtime.py`) provides `ServerProfile`, `MCPLaunchSpec`, `MCPRuntime`, and `DockerMCPRuntime` for running the trusted Everything MCP server over stdio inside a single-use isolated Docker container. It requires a local `unix://` Docker daemon and the official Python MCP SDK v2 (`mcp>=2,<3`, locked in `uv.lock`).

Prepare the verified Everything image explicitly before startup (no runtime image auto-pull; a missing image or MCP incompatibility disables MCP only without affecting unrelated assistant features or falling back to host Node/npx):

```sh
docker pull mcp/everything@sha256:330885a0c4b2eed6f0cd3aae0f0b37152ccdf2852e2f6af6d616a5d5c1e9817d
docker tag mcp/everything@sha256:330885a0c4b2eed6f0cd3aae0f0b37152ccdf2852e2f6af6d616a5d5c1e9817d mcp/everything:latest
docker image inspect --format '{{.Id}}' mcp/everything:latest
```

Configure the local image reference via `ASSISTANT_MCP_IMAGE` (default `mcp/everything:latest`, or the pinned digest directly). At startup, `DockerMCPRuntime.verify_ready()` resolves and pins the local `unix://` Docker socket, resolves the image reference to its immutable local `sha256:...` ID, rejects images that declare Docker `VOLUME`s, checks for leftover `barmaley-mcp-*` containers, and stores the approved `ServerProfile` (`allowed_tools=frozenset({"echo"})`).

Each session uses `async with runtime.prepare(profile, deadline=...) as spec:` with the startup-approved profile. `prepare()` runs `docker create` explicitly against the pinned local socket (with `barmaley-mcp-` naming, `--network=none`, explicit non-root `--user=1000:1000` required because `mcp/everything` has empty image `USER`, `--read-only`, `--cap-drop=ALL`, `--security-opt=no-new-privileges:true`, sandbox CPU/memory/PIDs/tmpfs/shm limits, empty proxy overrides, `--pull=never`, `--no-healthcheck`, `--interactive`, `--init`, no TTY, and no mounts or secrets), then yields `docker --host=<socket> start --attach --interactive <name>` and the pinned sanitized env under `asyncio.timeout_at(effective_deadline)`. Open the official v2 `mcp.Client` over `stdio_client(StdioServerParameters(command=spec.argv[0], args=list(spec.argv[1:]), env=spec.env), errlog=...)` (passing `errlog` keeps container stderr separate from daemon JSON logs). For tool calls, use the single-attempt `client.session.call_tool(...)` API (default `allow_input_required=False`, `allow_claimed=False`) rather than high-level `Client.call_tool()`, so modern `2026-07-28` servers cannot trigger silent relist/resend on `HEADER_MISMATCH` or multi-round `InputRequiredResult` flows without adapter validation. Always close the SDK client before exiting `prepare()`, which runs bounded container cleanup outside the operation deadline on the same pinned socket and blocks further MCP launches if creation or removal cannot be confirmed.

Known SDK limitation: in `mcp==2.3.0`, `stdio_client` buffers newline-delimited stdout frames in memory until `\n` before JSON parsing and does not expose a pre-decode byte limit. For MVP this is mitigated by allowing only the startup-approved Everything image, container resource caps, and operation deadlines; arbitrary MCP servers are not supported.

Reproduce the real Docker MCP smoke test (protocol negotiation, tool discovery, real `echo` call, isolation inspection, active-call timeout/cancellation, startup interruption, and unconfirmed-cleanup blocking):

```sh
docker pull mcp/everything@sha256:330885a0c4b2eed6f0cd3aae0f0b37152ccdf2852e2f6af6d616a5d5c1e9817d
docker tag mcp/everything@sha256:330885a0c4b2eed6f0cd3aae0f0b37152ccdf2852e2f6af6d616a5d5c1e9817d mcp/everything:latest
uv run pytest tests/integration/test_mcp_docker.py -m docker -v --junitxml=/tmp/mcp-smoke.xml
```

Part A integration status: only the isolated MCP runtime and SDK smoke boundary are implemented and verified on this branch. Agent-level MCP adapter wiring, tool registration, schema fingerprinting, and dispatcher integration remain pending Part A publication.

## Interactive CLI and daemon

Configure one trusted owner (`ASSISTANT_OWNER_ID`) and one workspace (`ASSISTANT_WORKSPACE_ID`).
Set `ASSISTANT_TARGET_OS` to `linux` or `windows` and set `ASSISTANT_POLICY_VERSION` and
`ASSISTANT_WORKSPACE_VERSION` to match the trusted policy and workspace configuration. Set
`ASSISTANT_ALLOWED_GRANTS` only for permissions the owner is authorized to use. It accepts a
comma-separated list and defaults to no grants. Use the same settings in both terminals.

The daemon and client own separate connections to the same database. Start them in separate terminals after migrating.

```sh
# Terminal 1
uv run --env-file .env assistant serve

# Terminal 2
uv run --env-file .env assistant chat
```

Normal `serve` exits before touching the queue until Part A supplies the real executors in
`src/assistant/main.py`. Use the isolated demo below to exercise the runtime today.
`uv run assistant --help` works without runtime settings or a database.

### Isolated demo

The demo needs only PostgreSQL. Copy the application and deploy environment templates if you have not already.
Set the three database passwords in `deploy/.env`. Compose also requires nonempty LiteLLM and upstream values
when it reads the file. For a PostgreSQL-only run, keep the example upstream URL and model and use placeholder
values for `LITELLM_MASTER_KEY`, `LITELLM_SALT_KEY`, and `UPSTREAM_CHAT_API_KEY`. No working LLM credentials
are required.

```sh
docker compose --env-file deploy/.env -f deploy/compose.yaml up -d --wait postgres
```

Create a separate, disposable PostgreSQL database with a name ending in `_demo` and enable pgvector in it.
An administrator can run these commands once after PostgreSQL is healthy.

```sh
docker compose --env-file deploy/.env -f deploy/compose.yaml exec -T postgres \
  psql -U postgres -d postgres -v ON_ERROR_STOP=1 -c 'CREATE DATABASE assistant_demo OWNER assistant'
docker compose --env-file deploy/.env -f deploy/compose.yaml exec -T postgres \
  psql -U postgres -d assistant_demo -v ON_ERROR_STOP=1 -c 'CREATE EXTENSION vector'
```

Set `ASSISTANT_DEMO_DATABASE_URL` in `.env` to the connection string for that database. Keep its explicit database
name distinct from the database used by `ASSISTANT_DATABASE_URL`. Apply the migrations to the demo database, then
start the demo daemon and client in separate terminals.

```sh
dbmate -e ASSISTANT_DEMO_DATABASE_URL -d migrations --no-dump-schema migrate --strict

# Terminal 1
uv run --env-file .env assistant serve --demo

# Terminal 2
uv run --env-file .env assistant chat --demo
```

Demo turns return a visibly marked echo. Demo mode grants no permissions and disables confirmation and external execution.
Both modes check the name of the connected database. The application leaves database creation and removal to the operator.

### Commands

| Command | Action |
|---|---|
| `/new [title]` | Create and select a conversation. |
| `/list` | List conversations with their IDs. |
| `/use <conversation_id>` | Select or resume a conversation. |
| `/history` | Display messages and application events in sequence. |
| `/status <task_id>` | Display a task's current status and any final result. |
| `/cancel <task_id>` | Request cancellation. |
| `/confirm <proposal_id>` | View the stored preview and arguments, then type `yes` to approve. Unavailable in demo mode. |
| `/help` | Show available commands. |
| `/exit` | Close the client. EOF also closes it. |

Enter ordinary text to submit a turn in the selected conversation. The CLI prints the task ID before waiting.
Ctrl+C while waiting returns to the prompt and the task continues. Use `/cancel` to request cancellation and
`/status` to inspect the outcome. Closing the client leaves submitted tasks in the queue or running.
Completed external actions remain in effect after failed or cancelled tasks. Check the outcome of an uncertain action
before repeating it.

On Linux, SIGINT and SIGTERM ask the daemon to stop claiming jobs and clean up its active execution. If cleanup
exceeds the grace period, the watchdog terminates the process so startup recovery can resolve the interrupted task.
The watchdog also bounds advisory lock acquisition and cleanup, and execution cleanup after cancellation or deadline expiry.
A second signal terminates the daemon immediately.

The pool waits up to five seconds for a connection. PostgreSQL applies a separate three-second timeout to each
statement. If the daemon cannot establish the durable outcome of a database operation, it stops processing the queue.
The daemon writes JSON logs to stderr. The client writes conversation output to stdout.

`src/assistant/` — application; `deploy/` — infrastructure; `migrations/` — SQL; `tests/` — tests.
