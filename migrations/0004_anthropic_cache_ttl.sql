ALTER TABLE llm_models ADD COLUMN cache_ttls TEXT NOT NULL DEFAULT '[]' CHECK(json_type(cache_ttls)='array');
ALTER TABLE llm_models ADD COLUMN cache_ttls_ts TEXT NOT NULL DEFAULT '';
DROP VIEW IF EXISTS model_catalog;
CREATE VIEW model_catalog AS
SELECT m.id,
       m.provider_id,
       m.model_key,
       m.context_window_tokens,
       m.max_output_tokens,
       m.input_modalities,
       m.reasoning_efforts,
       m.cache_ttls,
       m.pricing,
       m.archived_at,
       p.archived_at AS provider_archived_at,
       p.protocol,
       (m.archived_at IS NULL AND p.archived_at IS NULL) AS available
FROM llm_models m
JOIN llm_providers p ON p.id = m.provider_id;
ALTER TABLE sessions ADD COLUMN cache_ttl TEXT CHECK (cache_ttl IS NULL OR cache_ttl IN ('5m','1h'));
ALTER TABLE llm_calls ADD COLUMN cache_ttl TEXT CHECK (cache_ttl IS NULL OR cache_ttl IN ('5m','1h'));
ALTER TABLE llm_calls ADD COLUMN cache_write_1h_tokens INTEGER CHECK(cache_write_1h_tokens IS NULL OR cache_write_1h_tokens>=0);
PRAGMA user_version = 4;
