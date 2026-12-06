"""Parameterized SQL for the critical transactions. Callers own the transaction boundary."""

LOCK_NEXT_TASK = """
SELECT id FROM tasks WHERE status = 'queued' ORDER BY id LIMIT 1 FOR UPDATE
"""

CLAIM = """
WITH moment AS MATERIALIZED (SELECT clock_timestamp() AS ts)
UPDATE tasks t SET status = 'running', started_at = m.ts,
    execution_deadline_at = m.ts + %(seconds)s * INTERVAL '1 second'
FROM moment m WHERE t.id = %(task_id)s AND t.status = 'queued' AND t.queue_expires_at > m.ts
RETURNING t.*
"""

EXPIRE_QUEUED = """
SELECT id, conversation_id, owner_id, source FROM tasks
WHERE status = 'queued' AND queue_expires_at <= clock_timestamp()
ORDER BY id FOR UPDATE
"""

LOCK_TASK = """
SELECT * FROM tasks WHERE id = %(task_id)s AND owner_id = %(owner_id)s FOR UPDATE
"""

APPEND_HISTORY = """
UPDATE conversations SET last_seq = last_seq + %(count)s
WHERE id = %(conversation_id)s AND owner_id = %(owner_id)s RETURNING last_seq
"""

LOCK_PROPOSAL_ORIGIN = """
SELECT t.*, p.arguments, p.preview, p.expires_at, p.tool_name,
    p.policy_version AS proposal_policy_version, p.workspace_version AS proposal_workspace_version,
    p.grants AS proposal_grants
FROM proposals p JOIN tasks t ON t.id = p.origin_task_id
WHERE p.id = %(proposal_id)s AND p.owner_id = %(owner_id)s FOR UPDATE OF t, p
"""

RESERVE_REQUEST = """
INSERT INTO incoming_requests (owner_id, channel, request_key, operation, payload_fingerprint)
VALUES (%(owner_id)s, %(channel)s, %(request_key)s, %(operation)s, %(fingerprint)s)
ON CONFLICT (owner_id, channel, request_key) DO NOTHING RETURNING request_key
"""

READ_REQUEST = """
SELECT operation, payload_fingerprint, status, result FROM incoming_requests
WHERE owner_id = %(owner_id)s AND channel = %(channel)s AND request_key = %(request_key)s
"""

LOCK_REQUEST = READ_REQUEST + " FOR UPDATE"

FINISH_REQUEST = """
UPDATE incoming_requests SET status = %(status)s, result = %(result)s, finished_at = clock_timestamp()
WHERE owner_id = %(owner_id)s AND channel = %(channel)s AND request_key = %(request_key)s
    AND status = 'reserved' RETURNING request_key
"""

RECORD_INTENT = """
INSERT INTO effects (id, task_id, invocation_key, tool_name)
VALUES (%(id)s, %(task_id)s, %(invocation_key)s, %(tool_name)s)
ON CONFLICT (task_id, invocation_key) DO NOTHING RETURNING id
"""

RECORD_OUTCOME = """
UPDATE effects SET status = %(status)s, result = %(result)s, finished_at = clock_timestamp()
WHERE id = %(effect_id)s AND status = 'pending' RETURNING id
"""

UNRESOLVED_EFFECTS = """
SELECT EXISTS (SELECT 1 FROM effects WHERE task_id = %(task_id)s AND status IN ('pending', 'uncertain'))
"""

KNOWN_EFFECTS = """
SELECT id, invocation_key, tool_name, status, result
FROM effects
WHERE task_id = %(task_id)s AND status IN ('succeeded', 'failed')
ORDER BY created_at, id
"""

FINALIZE_PENDING_EFFECTS = """
UPDATE effects SET status = 'uncertain', result = '{"code":"interrupted_effect"}'::jsonb,
    finished_at = clock_timestamp()
WHERE task_id = %(task_id)s AND status = 'pending'
"""

DUE_REMINDERS = """
SELECT * FROM reminders WHERE status = 'scheduled' AND scheduled_at <= clock_timestamp()
ORDER BY scheduled_at, id LIMIT %(limit)s FOR UPDATE
"""

CANCEL_REMINDER = """
UPDATE reminders SET status = 'cancelled'
WHERE id = %(id)s AND owner_id = %(owner_id)s AND status = 'scheduled' RETURNING id
"""

CLAIM_DELIVERY = """
WITH candidate AS (
    SELECT id FROM deliveries WHERE status = 'pending' AND next_attempt_at <= clock_timestamp()
    ORDER BY next_attempt_at, id LIMIT 1 FOR UPDATE
)
UPDATE deliveries d SET status = 'sending', attempt_count = attempt_count + 1, next_attempt_at = NULL
FROM candidate c WHERE d.id = c.id RETURNING d.*
"""

RECOVER_DELIVERIES = """
UPDATE deliveries SET status = 'uncertain', error_code = 'delivery_interrupted', finished_at = clock_timestamp()
WHERE status = 'sending'
"""

SEARCH_MEMORIES = """
SELECT m.id, m.content, m.embedding <=> %(embedding)s AS distance
FROM memories m JOIN conversations c ON c.id = m.source_conversation_id
WHERE c.owner_id = %(owner_id)s AND (m.visibility = 'owner' OR m.source_conversation_id = %(conversation_id)s)
    AND m.embedding_model = %(space)s AND m.embedding_dim = %(dimension)s
ORDER BY distance, m.id LIMIT %(limit)s
"""

LOCK_SUMMARY_SNAPSHOT = """
SELECT last_seq FROM conversations WHERE id = %(conversation_id)s AND owner_id = %(owner_id)s FOR UPDATE
"""

SAVE_SUMMARY = """
INSERT INTO summaries (conversation_id, through_seq, text) VALUES (%(conversation_id)s, %(through_seq)s, %(text)s)
ON CONFLICT (conversation_id) DO UPDATE SET through_seq = EXCLUDED.through_seq, text = EXCLUDED.text,
    updated_at = clock_timestamp()
WHERE summaries.through_seq = %(expected_summary_seq)s AND summaries.through_seq < EXCLUDED.through_seq
RETURNING through_seq
"""

FINISH_TASK = """
UPDATE tasks SET status = %(status)s, final_text = %(final_text)s, error_code = %(error_code)s,
    finished_at = clock_timestamp(), cancel_requested = %(cancel_requested)s
WHERE id = %(task_id)s AND status = 'running' RETURNING id
"""

EXPIRE_TASK = """
UPDATE tasks SET status = 'failed', error_code = 'queue_expired', finished_at = clock_timestamp()
WHERE id = %(task_id)s AND status = 'queued' AND queue_expires_at <= clock_timestamp() RETURNING id
"""

CANCEL_QUEUED = """
UPDATE tasks SET status = 'cancelled', error_code = 'cancelled', finished_at = clock_timestamp()
WHERE id = %(task_id)s AND owner_id = %(owner_id)s AND status = 'queued' RETURNING id
"""

REQUEST_CANCEL = """
UPDATE tasks SET cancel_requested = TRUE
WHERE id = %(task_id)s AND owner_id = %(owner_id)s AND status = 'running' RETURNING id
"""

ENQUEUE_REMINDER = """
UPDATE reminders SET status = 'enqueued' WHERE id = %(id)s AND status = 'scheduled' RETURNING id
"""

FINISH_DELIVERY = """
UPDATE deliveries SET status = %(status)s, external_message_id = %(external_message_id)s,
    error_code = %(error_code)s, next_attempt_at = %(next_attempt_at)s,
    finished_at = CASE WHEN %(status)s = 'pending' THEN NULL ELSE clock_timestamp() END
WHERE id = %(id)s AND status = 'sending' AND attempt_count = %(attempt_count)s RETURNING id
"""

RECOVER_PENDING_EFFECTS = """
UPDATE effects SET status = 'uncertain', result = '{"code":"interrupted_effect"}'::jsonb,
    finished_at = clock_timestamp()
WHERE status = 'pending' AND task_id IN (SELECT id FROM tasks WHERE status = 'running')
"""

RECOVER_REQUESTS = """
UPDATE incoming_requests SET status = 'uncertain', result = '{"code":"request_interrupted"}'::jsonb,
    finished_at = clock_timestamp()
WHERE status = 'reserved' AND owner_id = %(owner_id)s AND channel = %(channel)s AND request_key = %(request_key)s
"""
