-- Step 3: daily range partitions on created_at for notifications, their channel rows and the inbox.
-- created_at equals the timestamp inside the UUIDv7 id, so a lookup by id knows its partition.
-- Retention becomes DROP TABLE of a day instead of DELETE. idempotency_keys stays unpartitioned:
-- it needs a global unique (producer, key) and only holds 24 hours of rows.
CREATE TABLE notifications_p (LIKE notifications INCLUDING DEFAULTS) PARTITION BY RANGE (created_at);
ALTER TABLE notifications_p ADD PRIMARY KEY (id, created_at);

CREATE TABLE notification_channels_p (
    notification_id uuid        NOT NULL,
    channel         text        NOT NULL,
    status          text        NOT NULL,
    rank            smallint    NOT NULL,
    detail          text        NOT NULL DEFAULT '',
    created_at      timestamptz NOT NULL,
    PRIMARY KEY (notification_id, channel, created_at)
) PARTITION BY RANGE (created_at);

CREATE TABLE inbox_p (LIKE inbox INCLUDING DEFAULTS) PARTITION BY RANGE (created_at);
ALTER TABLE inbox_p ADD PRIMARY KEY (id, created_at);

DO $$
DECLARE
    d  date;
    hi date;
BEGIN
    SELECT min(created_at)::date, max(created_at)::date + 7 INTO d, hi FROM notifications;
    WHILE d <= hi LOOP
        EXECUTE format('CREATE TABLE notifications_p_%s PARTITION OF notifications_p FOR VALUES FROM (%L) TO (%L) WITH (fillfactor = 90)',
                       to_char(d, 'YYYYMMDD'), d, d + 1);
        EXECUTE format('CREATE TABLE notification_channels_p_%s PARTITION OF notification_channels_p FOR VALUES FROM (%L) TO (%L) WITH (fillfactor = 80)',
                       to_char(d, 'YYYYMMDD'), d, d + 1);
        EXECUTE format('CREATE TABLE inbox_p_%s PARTITION OF inbox_p FOR VALUES FROM (%L) TO (%L)',
                       to_char(d, 'YYYYMMDD'), d, d + 1);
        d := d + 1;
    END LOOP;
END $$;

INSERT INTO notifications_p SELECT * FROM notifications;
INSERT INTO notification_channels_p (notification_id, channel, status, rank, detail, created_at)
SELECT c.notification_id, c.channel, c.status, c.rank, c.detail, n.created_at
FROM notification_channels c JOIN notifications n ON n.id = c.notification_id;
INSERT INTO inbox_p SELECT * FROM inbox;

ALTER SEQUENCE inbox_id_seq OWNED BY NONE;
DROP TABLE notifications, notification_channels, inbox;
ALTER TABLE notifications_p RENAME TO notifications;
ALTER TABLE notification_channels_p RENAME TO notification_channels;
ALTER TABLE inbox_p RENAME TO inbox;
ALTER SEQUENCE inbox_id_seq OWNED BY inbox.id;

-- The step 1 indexes, recreated on the partitioned parents (each partition gets its own).
-- The created_at indexes are gone: pruning and DROP TABLE replace them.
CREATE INDEX inbox_user_created_idx ON inbox (user_id, created_at DESC, id DESC);
CREATE INDEX inbox_unread_idx ON inbox (user_id) WHERE NOT read;
CREATE INDEX notifications_sent_idx ON notifications (created_at) WHERE status = 'SENT';
ANALYZE;
