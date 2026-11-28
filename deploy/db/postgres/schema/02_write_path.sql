-- Step 2: schema for the write path. About 8 status events arrive per notification, most of them
-- per channel. Updating a key inside a jsonb column rewrites the whole wide row (data, channels,
-- the map itself) and every index entry. A narrow row per (notification, channel) makes each
-- event a small write, and fillfactor leaves room on the page for HOT updates.
CREATE TABLE notification_channels (
    notification_id uuid     NOT NULL,
    channel         text     NOT NULL,
    status          text     NOT NULL,
    rank            smallint NOT NULL,
    detail          text     NOT NULL DEFAULT '',
    PRIMARY KEY (notification_id, channel)
) WITH (fillfactor = 80);

INSERT INTO notification_channels (notification_id, channel, status, rank, detail)
SELECT n.id, c.key, c.value->>'status', (c.value->>'rank')::smallint, coalesce(c.value->>'detail', '')
FROM notifications n, jsonb_each(n.channel_status) c;

ALTER TABLE notifications DROP COLUMN channel_status;
ALTER TABLE notifications SET (fillfactor = 90);
VACUUM FULL notifications;
ANALYZE;
