ALTER TABLE llm_calls ADD COLUMN request_bytes INTEGER CHECK(request_bytes IS NULL OR request_bytes>=0);
ALTER TABLE llm_calls ADD COLUMN response_bytes INTEGER CHECK(response_bytes IS NULL OR response_bytes>=0);
ALTER TABLE llm_calls ADD COLUMN ttfb_ms INTEGER CHECK(ttfb_ms IS NULL OR ttfb_ms>=0);
ALTER TABLE llm_calls ADD COLUMN ttft_ms INTEGER CHECK(ttft_ms IS NULL OR ttft_ms>=0);
ALTER TABLE llm_calls ADD COLUMN reasoning_tokens INTEGER CHECK(reasoning_tokens IS NULL OR reasoning_tokens>=0);
ALTER TABLE llm_calls ADD COLUMN retry_count INTEGER NOT NULL DEFAULT 0 CHECK(retry_count>=0);
ALTER TABLE llm_calls ADD COLUMN metrics TEXT CHECK(metrics IS NULL OR json_type(metrics)='object');
CREATE INDEX IF NOT EXISTS calls_by_started ON llm_calls(started_at, id);
PRAGMA user_version = 2;
