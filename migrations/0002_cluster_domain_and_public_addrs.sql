ALTER TABLE local_node ADD COLUMN domain TEXT NOT NULL DEFAULT '';
ALTER TABLE local_node ADD COLUMN last_public_addrs TEXT NOT NULL DEFAULT '[]' CHECK (json_type(last_public_addrs) = 'array');
ALTER TABLE cluster_peers ADD COLUMN domain TEXT NOT NULL DEFAULT '';
PRAGMA user_version = 2;
