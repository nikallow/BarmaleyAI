-- migrate:up

CREATE TABLE conversations (
  id UUID PRIMARY KEY,
  owner_id TEXT NOT NULL,
  title TEXT NOT NULL,
  workspace_id TEXT NOT NULL,
  target_os TEXT NOT NULL CHECK (target_os IN ('linux', 'windows')),
  last_seq BIGINT NOT NULL DEFAULT 0 CHECK (last_seq >= 0),
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  UNIQUE (id, owner_id)
);

CREATE INDEX conversations_owner_created_idx ON conversations (owner_id, created_at DESC, id DESC);

CREATE TABLE tasks (
  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  conversation_id UUID NOT NULL,
  owner_id TEXT NOT NULL,
  source TEXT NOT NULL CHECK (source IN ('cli', 'telegram')),
  delivery_key TEXT NOT NULL,
  text JSON NOT NULL CHECK (json_typeof(text) = 'string'),
  workspace_id TEXT NOT NULL,
  target_os TEXT NOT NULL CHECK (target_os IN ('linux', 'windows')),
  grants TEXT[] NOT NULL,
  status TEXT NOT NULL DEFAULT 'queued',
  cancel_requested BOOLEAN NOT NULL DEFAULT FALSE,
  final_text JSON CHECK (json_typeof(final_text) = 'string'),
  error_code TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  deadline_at TIMESTAMPTZ NOT NULL,
  started_at TIMESTAMPTZ,
  finished_at TIMESTAMPTZ,
  UNIQUE (owner_id, source, delivery_key),
  UNIQUE (conversation_id, id),
  FOREIGN KEY (conversation_id, owner_id) REFERENCES conversations (id, owner_id),
  CHECK (status IN ('queued', 'running', 'completed', 'failed', 'cancelled', 'uncertain')),
  CHECK (status <> 'queued' OR started_at IS NULL),
  CHECK (started_at IS NOT NULL OR status IN ('queued', 'cancelled')),
  CHECK ((finished_at IS NULL) = (status IN ('queued', 'running'))),
  CHECK (NOT cancel_requested OR (status IN ('running', 'cancelled') AND started_at IS NOT NULL)),
  CHECK ((final_text IS NOT NULL) = (status = 'completed')),
  CHECK (status NOT IN ('failed', 'uncertain') OR error_code IS NOT NULL),
  CHECK (status IN ('failed', 'cancelled', 'uncertain') OR error_code IS NULL)
);

CREATE INDEX tasks_queued_idx ON tasks (id) WHERE status = 'queued';

CREATE TABLE history_items (
  conversation_id UUID NOT NULL,
  seq BIGINT NOT NULL CHECK (seq > 0),
  task_id BIGINT NOT NULL,
  data JSON NOT NULL CHECK (json_typeof(data) = 'object'),
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (conversation_id, seq),
  FOREIGN KEY (conversation_id, task_id) REFERENCES tasks (conversation_id, id)
);

CREATE TABLE deliveries (
  task_id BIGINT PRIMARY KEY REFERENCES tasks (id),
  channel TEXT NOT NULL CHECK (channel IN ('cli', 'telegram')),
  text JSON NOT NULL CHECK (json_typeof(text) = 'string'),
  status TEXT NOT NULL DEFAULT 'pending' CHECK (status = 'pending'),
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- migrate:down

DROP TABLE deliveries;
DROP TABLE history_items;
DROP TABLE tasks;
DROP TABLE conversations;
