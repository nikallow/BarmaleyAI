# BarmaleyAI

Personal AI assistant. Python 3.14, uv, PostgreSQL, LiteLLM, Podman.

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

`src/assistant/` — application; `deploy/` — infrastructure; `migrations/` — SQL; `tests/` — tests.
