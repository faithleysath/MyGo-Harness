CREATE INDEX IF NOT EXISTS calls_by_input_head ON llm_calls(input_head) WHERE input_head IS NOT NULL;
CREATE INDEX IF NOT EXISTS codemode_messages ON items(id)
    WHERE kind='codemode_event' AND json_extract(payload,'$.event')='message';
DROP INDEX IF EXISTS item_attachments_by_session;
CREATE INDEX IF NOT EXISTS item_attachments_by_session_item ON item_attachments(session_id, item_id, attachment_id);
CREATE INDEX IF NOT EXISTS sessions_local_active ON sessions(id) WHERE local_status IS NOT NULL;
CREATE INDEX IF NOT EXISTS pending_inputs_by_kind ON pending_inputs(session_id, kind, item_id);
CREATE INDEX IF NOT EXISTS session_leaves_by_depth ON session_leaves(session_id, depth DESC, head_id DESC);
PRAGMA user_version = 5;
