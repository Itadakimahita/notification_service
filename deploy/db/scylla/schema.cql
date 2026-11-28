-- ScyllaDB model: one table per query. Single node, so RF=1. Tablets are disabled because
-- ScyllaDB 6.2 does not support LWT or counters on tablet keyspaces, and both are used here.
CREATE KEYSPACE IF NOT EXISTS notif
  WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}
  AND tablets = {'enabled': false};

-- Get by id: point read on the partition key.
CREATE TABLE IF NOT EXISTS notif.notifications (
  id uuid PRIMARY KEY,
  producer text, user_id text, template_id text, category text, priority text,
  channels list<text>, data map<text, text>, created_at timestamp, status text, status_rank int
) WITH default_time_to_live = 2592000;

-- Per-channel status, updated with LWT (IF rank < ?).
CREATE TABLE IF NOT EXISTS notif.notification_channels (
  notification_id uuid, channel text, status text, rank int, detail text,
  PRIMARY KEY (notification_id, channel)
) WITH default_time_to_live = 2592000;

-- Same data, ordered by write timestamp = created_at + rank hours (from the UUIDv7 id), so the highest rank wins without a read.
CREATE TABLE IF NOT EXISTS notif.notification_channels_ts (
  notification_id uuid, channel text, status text, rank int, detail text,
  PRIMARY KEY (notification_id, channel)
) WITH default_time_to_live = 2592000;

-- Idempotency: INSERT ... IF NOT EXISTS, expires after 24 hours.
CREATE TABLE IF NOT EXISTS notif.idempotency_keys (
  producer text, key text, notification_id uuid,
  PRIMARY KEY ((producer, key))
) WITH default_time_to_live = 86400;

-- Inbox: a user's partition, newest first. TWCS plus TTL drops whole expired SSTables, no DELETE.
CREATE TABLE IF NOT EXISTS notif.inbox (
  user_id text, created_at timestamp, notification_id uuid, title text, body text, read boolean,
  PRIMARY KEY (user_id, created_at, notification_id)
) WITH CLUSTERING ORDER BY (created_at DESC, notification_id DESC)
  AND default_time_to_live = 2592000
  AND compaction = {'class': 'TimeWindowCompactionStrategy', 'compaction_window_unit': 'DAYS', 'compaction_window_size': 1};

-- Unread badge as a counter, maintained on write instead of counted on read.
CREATE TABLE IF NOT EXISTS notif.inbox_unread (user_id text PRIMARY KEY, unread counter);

CREATE TABLE IF NOT EXISTS notif.bench_meta (k int PRIMARY KEY, dataset text);
