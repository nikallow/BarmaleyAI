-- migrate:up

CREATE TABLE conversations (
    id UUID PRIMARY KEY,
    owner_id TEXT NOT NULL CHECK (btrim(owner_id) <> ''),
    title TEXT NOT NULL CHECK (btrim(title) <> ''),
    workspace_id TEXT NOT NULL CHECK (btrim(workspace_id) <> ''),
    last_seq BIGINT NOT NULL DEFAULT 0 CHECK (last_seq >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT conversations_binding_key UNIQUE (id, owner_id, workspace_id),
    CONSTRAINT conversations_owner_key UNIQUE (id, owner_id)
);
CREATE INDEX conversations_owner_created_idx ON conversations (owner_id, created_at DESC, id);

CREATE TABLE tasks (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    conversation_id UUID NOT NULL,
    owner_id TEXT NOT NULL,
    workspace_id TEXT NOT NULL,
    source TEXT NOT NULL CHECK (source IN ('cli', 'telegram')),
    kind TEXT NOT NULL CHECK (kind IN ('turn', 'effect')),
    text TEXT,
    proposal_id UUID UNIQUE,
    grants TEXT[] NOT NULL DEFAULT '{}',
    policy_version TEXT NOT NULL CHECK (btrim(policy_version) <> ''),
    workspace_version TEXT NOT NULL CHECK (btrim(workspace_version) <> ''),
    status TEXT NOT NULL DEFAULT 'queued',
    cancel_requested BOOLEAN NOT NULL DEFAULT FALSE,
    queue_expires_at TIMESTAMPTZ NOT NULL,
    execution_deadline_at TIMESTAMPTZ,
    final_text TEXT,
    error_code TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    CONSTRAINT tasks_conversation_fk FOREIGN KEY (conversation_id, owner_id, workspace_id)
        REFERENCES conversations (id, owner_id, workspace_id),
    CONSTRAINT tasks_conversation_key UNIQUE (conversation_id, id),
    CONSTRAINT tasks_origin_key UNIQUE (id, conversation_id, owner_id, kind),
    CONSTRAINT tasks_kind_input_check CHECK (
        (kind = 'turn' AND text IS NOT NULL AND btrim(text) <> '' AND proposal_id IS NULL)
        OR (kind = 'effect' AND text IS NULL AND proposal_id IS NOT NULL)
    ),
    CONSTRAINT tasks_grants_check CHECK (
        grants <@ ARRAY['file.write', 'shell.execute', 'reminder.write']::TEXT[]
        AND array_position(grants, NULL) IS NULL
    ),
    CONSTRAINT tasks_status_check CHECK (status IN ('queued', 'running', 'completed', 'failed', 'cancelled', 'uncertain')),
    CONSTRAINT tasks_queue_deadline_check CHECK (queue_expires_at > created_at),
    CONSTRAINT tasks_execution_clock_check CHECK (
        (started_at IS NULL AND execution_deadline_at IS NULL)
        OR (started_at IS NOT NULL AND execution_deadline_at IS NOT NULL
            AND started_at >= created_at AND started_at < queue_expires_at AND execution_deadline_at > started_at)
    ),
    CONSTRAINT tasks_lifecycle_check CHECK (
        (status = 'queued' AND started_at IS NULL AND finished_at IS NULL)
        OR (status = 'running' AND started_at IS NOT NULL AND finished_at IS NULL)
        OR (status IN ('completed', 'uncertain') AND started_at IS NOT NULL AND finished_at IS NOT NULL)
        OR (status IN ('failed', 'cancelled') AND finished_at IS NOT NULL)
    ),
    CONSTRAINT tasks_finished_clock_check CHECK (
        finished_at IS NULL OR finished_at >= COALESCE(started_at, created_at)
    ),
    CONSTRAINT tasks_cancel_check CHECK (
        NOT cancel_requested OR (started_at IS NOT NULL AND status IN ('running', 'cancelled', 'uncertain'))
    ),
    CONSTRAINT tasks_result_check CHECK (
        (status = 'completed' AND final_text IS NOT NULL AND btrim(final_text) <> '' AND error_code IS NULL)
        OR (status IN ('failed', 'uncertain') AND final_text IS NULL AND error_code IS NOT NULL)
        OR (status = 'cancelled' AND final_text IS NULL)
        OR (status IN ('queued', 'running') AND final_text IS NULL AND error_code IS NULL)
    )
);
CREATE INDEX tasks_fifo_idx ON tasks (id) WHERE status = 'queued';
CREATE INDEX tasks_queue_expiry_idx ON tasks (queue_expires_at, id) WHERE status = 'queued';
CREATE INDEX tasks_conversation_idx ON tasks (conversation_id, id DESC);

CREATE TABLE history_items (
    conversation_id UUID NOT NULL,
    seq BIGINT NOT NULL CHECK (seq > 0),
    task_id BIGINT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('message', 'event')),
    data JSONB NOT NULL CHECK (jsonb_typeof(data) = 'object'),
    rememberable BOOLEAN GENERATED ALWAYS AS (
        COALESCE(kind = 'message' AND jsonb_typeof(data->'content') = 'string'
            AND btrim(data->>'content') <> ''
            AND (data->>'role' = 'user' OR (data->>'role' = 'assistant' AND NOT (data ? 'tool_calls'))), FALSE)
    ) STORED,
    is_boundary BOOLEAN GENERATED ALWAYS AS (
        COALESCE(kind = 'event' OR (kind = 'message' AND data->>'role' = 'assistant'
            AND NOT (data ? 'tool_calls') AND jsonb_typeof(data->'content') = 'string'), FALSE)
    ) STORED,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT history_pk PRIMARY KEY (conversation_id, seq),
    CONSTRAINT history_task_fk FOREIGN KEY (conversation_id, task_id) REFERENCES tasks (conversation_id, id),
    CONSTRAINT history_memory_key UNIQUE (conversation_id, seq, rememberable),
    CONSTRAINT history_boundary_key UNIQUE (conversation_id, seq, is_boundary),
    CONSTRAINT history_payload_check CHECK (
        (kind = 'message' AND COALESCE(data->>'role' IN ('user', 'assistant', 'tool'), FALSE))
        OR (kind = 'event' AND NOT (data ? 'role') AND COALESCE(jsonb_typeof(data->'name') = 'string', FALSE))
    )
);
CREATE INDEX history_task_idx ON history_items (conversation_id, task_id, seq);

CREATE TABLE summaries (
    conversation_id UUID PRIMARY KEY REFERENCES conversations (id),
    through_seq BIGINT NOT NULL,
    required_boundary BOOLEAN GENERATED ALWAYS AS (TRUE) STORED,
    text TEXT NOT NULL CHECK (btrim(text) <> ''),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT summaries_boundary_fk FOREIGN KEY (conversation_id, through_seq, required_boundary)
        REFERENCES history_items (conversation_id, seq, is_boundary)
);

CREATE TABLE memories (
    id UUID PRIMARY KEY,
    source_conversation_id UUID NOT NULL,
    source_seq BIGINT NOT NULL,
    required_source BOOLEAN GENERATED ALWAYS AS (TRUE) STORED,
    visibility TEXT NOT NULL CHECK (visibility IN ('conversation', 'owner')),
    content TEXT NOT NULL CHECK (btrim(content) <> ''),
    embedding_model TEXT NOT NULL CHECK (btrim(embedding_model) <> ''),
    embedding_dim INTEGER NOT NULL CHECK (embedding_dim BETWEEN 1 AND 16000),
    embedding VECTOR NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT memories_source_fk FOREIGN KEY (source_conversation_id, source_seq, required_source)
        REFERENCES history_items (conversation_id, seq, rememberable),
    CONSTRAINT memories_dedup_key UNIQUE (source_conversation_id, source_seq, visibility, embedding_model, embedding_dim),
    CONSTRAINT memories_vector_check CHECK (embedding_dim = vector_dims(embedding) AND vector_norm(embedding) > 0)
);
CREATE INDEX memories_space_idx ON memories (embedding_model, embedding_dim, source_conversation_id);

CREATE TABLE proposals (
    id UUID PRIMARY KEY,
    origin_task_id BIGINT NOT NULL,
    conversation_id UUID NOT NULL,
    owner_id TEXT NOT NULL,
    origin_kind TEXT GENERATED ALWAYS AS ('turn'::TEXT) STORED,
    tool_name TEXT NOT NULL CHECK (tool_name IN ('file_replace', 'create_reminder', 'cancel_reminder')),
    arguments JSONB NOT NULL CHECK (jsonb_typeof(arguments) = 'object'),
    preview JSONB NOT NULL CHECK (jsonb_typeof(preview) = 'object'),
    grants TEXT[] NOT NULL,
    policy_version TEXT NOT NULL CHECK (btrim(policy_version) <> ''),
    workspace_version TEXT NOT NULL CHECK (btrim(workspace_version) <> ''),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    expires_at TIMESTAMPTZ NOT NULL,
    CONSTRAINT proposals_origin_fk FOREIGN KEY (origin_task_id, conversation_id, owner_id, origin_kind)
        REFERENCES tasks (id, conversation_id, owner_id, kind),
    CONSTRAINT proposals_scope_key UNIQUE (id, conversation_id, owner_id),
    CONSTRAINT proposals_expiry_check CHECK (expires_at > created_at),
    CONSTRAINT proposals_grants_check CHECK (
        grants <@ ARRAY['file.write', 'shell.execute', 'reminder.write']::TEXT[]
        AND array_position(grants, NULL) IS NULL
        AND CASE WHEN tool_name = 'file_replace' THEN 'file.write' = ANY(grants)
            ELSE 'reminder.write' = ANY(grants) END
    )
);
CREATE INDEX proposals_origin_idx ON proposals (origin_task_id);
ALTER TABLE tasks ADD CONSTRAINT tasks_proposal_scope_fk FOREIGN KEY (proposal_id, conversation_id, owner_id)
    REFERENCES proposals (id, conversation_id, owner_id);

CREATE TABLE effects (
    id UUID PRIMARY KEY,
    task_id BIGINT NOT NULL REFERENCES tasks (id),
    invocation_key TEXT NOT NULL CHECK (btrim(invocation_key) <> ''),
    tool_name TEXT NOT NULL CHECK (btrim(tool_name) <> ''),
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'succeeded', 'failed', 'uncertain')),
    result JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    finished_at TIMESTAMPTZ,
    CONSTRAINT effects_invocation_key UNIQUE (task_id, invocation_key),
    CONSTRAINT effects_lifecycle_check CHECK (
        (status = 'pending' AND finished_at IS NULL AND result IS NULL)
        OR (status <> 'pending' AND finished_at IS NOT NULL AND finished_at >= created_at
            AND result IS NOT NULL AND jsonb_typeof(result) = 'object')
    )
);

CREATE TABLE reminders (
    id UUID PRIMARY KEY,
    origin_task_id BIGINT NOT NULL UNIQUE,
    conversation_id UUID NOT NULL,
    owner_id TEXT NOT NULL,
    origin_kind TEXT GENERATED ALWAYS AS ('effect'::TEXT) STORED,
    message TEXT NOT NULL CHECK (btrim(message) <> '' AND char_length(message) <= 3000),
    scheduled_at TIMESTAMPTZ NOT NULL,
    timezone TEXT NOT NULL CHECK (btrim(timezone) <> ''),
    status TEXT NOT NULL DEFAULT 'scheduled' CHECK (status IN ('scheduled', 'enqueued', 'cancelled')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT reminders_origin_fk FOREIGN KEY (origin_task_id, conversation_id, owner_id, origin_kind)
        REFERENCES tasks (id, conversation_id, owner_id, kind),
    CONSTRAINT reminders_owner_key UNIQUE (id, owner_id),
    CONSTRAINT reminders_future_check CHECK (scheduled_at > created_at)
);
CREATE INDEX reminders_due_idx ON reminders (scheduled_at, id) WHERE status = 'scheduled';
CREATE INDEX reminders_owner_idx ON reminders (owner_id, scheduled_at, id);

CREATE TABLE deliveries (
    id UUID PRIMARY KEY,
    task_id BIGINT UNIQUE REFERENCES tasks (id),
    reminder_id UUID UNIQUE REFERENCES reminders (id),
    destination BIGINT NOT NULL CHECK (destination > 0),
    text TEXT NOT NULL CHECK (btrim(text) <> '' AND char_length(text) <= 4096),
    buttons JSONB NOT NULL DEFAULT '[]'::JSONB CHECK (jsonb_typeof(buttons) = 'array'),
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'sending', 'sent', 'failed', 'uncertain')),
    attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count BETWEEN 0 AND 3),
    next_attempt_at TIMESTAMPTZ DEFAULT clock_timestamp(),
    external_message_id BIGINT CHECK (external_message_id > 0),
    error_code TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    finished_at TIMESTAMPTZ,
    CONSTRAINT deliveries_origin_check CHECK (num_nonnulls(task_id, reminder_id) = 1),
    CONSTRAINT deliveries_attempt_check CHECK (status = 'pending' OR attempt_count > 0),
    CONSTRAINT deliveries_pending_check CHECK (status <> 'pending' OR attempt_count < 3),
    CONSTRAINT deliveries_lifecycle_check CHECK (
        (status = 'pending' AND next_attempt_at IS NOT NULL AND finished_at IS NULL)
        OR (status = 'sending' AND next_attempt_at IS NULL AND finished_at IS NULL)
        OR (status IN ('sent', 'failed', 'uncertain') AND next_attempt_at IS NULL AND finished_at IS NOT NULL
            AND finished_at >= created_at)
    ),
    CONSTRAINT deliveries_result_check CHECK (
        (status = 'sent' AND external_message_id IS NOT NULL AND error_code IS NULL)
        OR (status IN ('failed', 'uncertain') AND external_message_id IS NULL AND error_code IS NOT NULL)
        OR (status IN ('pending', 'sending') AND external_message_id IS NULL)
    )
);
CREATE INDEX deliveries_due_idx ON deliveries (next_attempt_at, id) WHERE status = 'pending';

CREATE TABLE incoming_requests (
    owner_id TEXT NOT NULL CHECK (btrim(owner_id) <> ''),
    channel TEXT NOT NULL CHECK (channel IN ('cli', 'telegram')),
    request_key TEXT NOT NULL CHECK (btrim(request_key) <> ''),
    operation TEXT NOT NULL CHECK (btrim(operation) <> ''),
    payload_fingerprint TEXT NOT NULL CHECK (payload_fingerprint ~ '^[0-9a-f]{64}$'),
    status TEXT NOT NULL DEFAULT 'reserved' CHECK (status IN ('reserved', 'completed', 'uncertain')),
    result JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    finished_at TIMESTAMPTZ,
    CONSTRAINT incoming_requests_pk PRIMARY KEY (owner_id, channel, request_key),
    CONSTRAINT incoming_requests_result_check CHECK (
        (status = 'reserved' AND result IS NULL AND finished_at IS NULL)
        OR (status <> 'reserved' AND result IS NOT NULL AND jsonb_typeof(result) = 'object'
            AND finished_at IS NOT NULL AND finished_at >= created_at)
    )
);

CREATE TABLE telegram_checkpoint (
    bot_id BIGINT PRIMARY KEY CHECK (bot_id > 0),
    generation UUID NOT NULL,
    next_offset BIGINT CHECK (next_offset >= 0),
    last_update_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT telegram_checkpoint_offset_check CHECK (next_offset IS NULL OR last_update_at IS NOT NULL)
);

-- migrate:down

DO $$ BEGIN
    RAISE EXCEPTION 'Baseline rollback is destructive. Use an explicitly prepared disposable database.';
END $$;
