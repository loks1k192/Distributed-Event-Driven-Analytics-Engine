-- Initialize ClickHouse database and tables

CREATE DATABASE IF NOT EXISTS analytics;

USE analytics;

CREATE TABLE IF NOT EXISTS processed_events (
    event_id String,
    event_type String,
    timestamp DateTime,
    source String,
    processed_at DateTime,
    metadata String,
    payload String,
    created_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (timestamp, event_type, source)
PARTITION BY toYYYYMM(timestamp)
TTL timestamp + INTERVAL 1 YEAR
SETTINGS index_granularity = 8192;

-- Dead Letter Queue table for failed events
CREATE TABLE IF NOT EXISTS dlq_events (
    event_id String,
    event_type String,
    original_timestamp DateTime,
    source String,
    failed_at DateTime DEFAULT now(),
    error_message String,
    original_payload String
) ENGINE = MergeTree()
ORDER BY (failed_at, source)
PARTITION BY toYYYYMM(failed_at)
SETTINGS index_granularity = 8192;
