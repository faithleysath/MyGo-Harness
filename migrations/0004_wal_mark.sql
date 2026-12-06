ALTER TABLE local_node ADD COLUMN wal_mark INTEGER NOT NULL DEFAULT 0 CHECK (wal_mark >= 0);
PRAGMA user_version = 4;
