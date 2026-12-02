-- migrate:up

ALTER TABLE history_items
  ADD COLUMN kind TEXT NOT NULL DEFAULT 'message' CHECK (kind IN ('message', 'event')),
  ADD CONSTRAINT history_items_source_kind_key UNIQUE (conversation_id, seq, kind);

CREATE INDEX history_items_task_seq_idx ON history_items (conversation_id, task_id, seq);

CREATE TABLE summaries (
  conversation_id UUID PRIMARY KEY REFERENCES conversations (id),
  through_seq BIGINT NOT NULL,
  text TEXT NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  FOREIGN KEY (conversation_id, through_seq) REFERENCES history_items (conversation_id, seq)
);

CREATE TABLE memories (
  id UUID PRIMARY KEY,
  source_conversation_id UUID NOT NULL,
  source_seq BIGINT NOT NULL,
  source_kind TEXT GENERATED ALWAYS AS ('message'::text) STORED,
  visibility TEXT NOT NULL CHECK (visibility IN ('conversation', 'owner')),
  content TEXT NOT NULL,
  embedding_model TEXT NOT NULL CHECK (btrim(embedding_model) <> ''),
  embedding_dim INTEGER NOT NULL CHECK (embedding_dim > 0),
  embedding VECTOR NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  FOREIGN KEY (source_conversation_id, source_seq, source_kind)
    REFERENCES history_items (conversation_id, seq, kind),
  CHECK (embedding_dim = vector_dims(embedding)),
  CHECK (vector_norm(embedding) > 0)
);

CREATE INDEX memories_source_space_idx ON memories (source_conversation_id, embedding_model, embedding_dim);

CREATE TABLE proposals (
  id UUID PRIMARY KEY,
  origin_task_id BIGINT NOT NULL REFERENCES tasks (id),
  tool_name TEXT NOT NULL,
  arguments_json TEXT NOT NULL CHECK (arguments_json IS JSON OBJECT),
  preview JSON NOT NULL,
  policy_version TEXT NOT NULL,
  workspace_version TEXT NOT NULL,
  grants TEXT[] NOT NULL,
  expires_at TIMESTAMPTZ NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- PostgreSQL 18 names the original cancellation check tasks_check3.
ALTER TABLE tasks
  DROP CONSTRAINT tasks_check3,
  ADD COLUMN kind TEXT NOT NULL DEFAULT 'turn',
  ADD COLUMN proposal_id UUID UNIQUE REFERENCES proposals (id),
  ALTER COLUMN text DROP NOT NULL,
  ADD CONSTRAINT tasks_kind_input_check CHECK (
    (kind = 'turn' AND text IS NOT NULL AND proposal_id IS NULL)
    OR (kind = 'effect' AND text IS NULL AND proposal_id IS NOT NULL)
  ),
  ADD CONSTRAINT tasks_cancellation_state_check CHECK (
    NOT cancel_requested OR (status IN ('running', 'cancelled', 'uncertain') AND started_at IS NOT NULL)
  );

CREATE TABLE effects (
  id UUID PRIMARY KEY,
  task_id BIGINT NOT NULL REFERENCES tasks (id),
  invocation_key TEXT NOT NULL,
  tool_name TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'succeeded', 'failed', 'uncertain')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  finished_at TIMESTAMPTZ,
  UNIQUE (task_id, invocation_key),
  CHECK ((finished_at IS NULL) = (status = 'pending'))
);

-- migrate:down

LOCK TABLE tasks, proposals, conversations, history_items, summaries, memories, effects IN ACCESS EXCLUSIVE MODE;

DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM tasks WHERE kind = 'effect' OR (status = 'uncertain' AND cancel_requested))
    OR EXISTS (SELECT 1 FROM history_items WHERE kind = 'event')
    OR EXISTS (SELECT 1 FROM proposals)
    OR EXISTS (SELECT 1 FROM summaries)
    OR EXISTS (SELECT 1 FROM memories)
    OR EXISTS (SELECT 1 FROM effects)
  THEN
    RAISE EXCEPTION 'Cannot roll back: persisted context or effect data requires this migration';
  END IF;
END
$$;

DROP TABLE effects;

ALTER TABLE tasks
  DROP CONSTRAINT tasks_cancellation_state_check,
  DROP CONSTRAINT tasks_kind_input_check,
  DROP COLUMN proposal_id,
  DROP COLUMN kind,
  ALTER COLUMN text SET NOT NULL,
  ADD CONSTRAINT tasks_check3 CHECK (
    NOT cancel_requested OR (status IN ('running', 'cancelled') AND started_at IS NOT NULL)
  );

DROP TABLE proposals;
DROP TABLE memories;
DROP TABLE summaries;
DROP INDEX history_items_task_seq_idx;
ALTER TABLE history_items DROP CONSTRAINT history_items_source_kind_key, DROP COLUMN kind;
