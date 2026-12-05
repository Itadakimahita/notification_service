-- SIS #4 live keyspace used by the running service (separate from the SIS #3 benchmark keyspace "notif").
CREATE KEYSPACE IF NOT EXISTS notif_live
  WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}
  AND tablets = {'enabled': false};

-- Notification row, written blind by the persister: the id is deterministic, so a retry is an overwrite, not a duplicate.
CREATE TABLE IF NOT EXISTS notif_live.notifications (
  id uuid PRIMARY KEY,
  producer text, user_id text, template_id text, category text, priority text,
  channels list<text>, data map<text, text>, created_at timestamp, send_at bigint, expires_at bigint
) WITH default_time_to_live = 2592000;

-- Per-channel status ordered by write timestamp = constant base + rank hours, so the highest rank wins without a read.
CREATE TABLE IF NOT EXISTS notif_live.notification_channels_ts (
  notification_id uuid, channel text, status text, rank int, detail text,
  PRIMARY KEY (notification_id, channel)
) WITH default_time_to_live = 2592000;

-- Inbox: a user's partition, newest first. TWCS plus TTL drops whole expired SSTables, no DELETE.
CREATE TABLE IF NOT EXISTS notif_live.inbox (
  user_id text, created_at timestamp, notification_id uuid, title text, body text, read boolean,
  PRIMARY KEY (user_id, created_at, notification_id)
) WITH CLUSTERING ORDER BY (created_at DESC, notification_id DESC)
  AND default_time_to_live = 2592000
  AND compaction = {'class': 'TimeWindowCompactionStrategy', 'compaction_window_unit': 'DAYS', 'compaction_window_size': 1};

-- Unread badge as a counter, maintained on write instead of counted on read.
CREATE TABLE IF NOT EXISTS notif_live.inbox_unread (user_id text PRIMARY KEY, unread counter);
