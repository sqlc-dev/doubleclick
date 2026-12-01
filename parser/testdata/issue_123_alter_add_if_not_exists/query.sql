-- https://github.com/sqlc-dev/doubleclick/issues/123
ALTER TABLE events ADD INDEX IF NOT EXISTS idx_name name TYPE bloom_filter(0.01) GRANULARITY 1;
ALTER TABLE events ADD PROJECTION IF NOT EXISTS by_name (SELECT * ORDER BY name);
ALTER TABLE events ADD CONSTRAINT IF NOT EXISTS positive CHECK value > 0;
ALTER TABLE events ADD INDEX idx_name name TYPE bloom_filter(0.01) GRANULARITY 1;
