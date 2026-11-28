-- Step 0: a naive port of the DynamoDB model. One wide row per notification, per-channel
-- status in a jsonb map, only primary keys. Plausible first version, not a strawman.
CREATE TABLE notifications (
    id             uuid PRIMARY KEY,
    producer       text        NOT NULL,
    user_id        text        NOT NULL,
    template_id    text        NOT NULL,
    category       text        NOT NULL,
    priority       text        NOT NULL,
    channels       text[]      NOT NULL,
    data           jsonb       NOT NULL DEFAULT '{}',
    created_at     timestamptz NOT NULL,
    status         text        NOT NULL,
    status_rank    smallint    NOT NULL DEFAULT 0,
    channel_status jsonb       NOT NULL DEFAULT '{}'
);

CREATE TABLE idempotency_keys (
    producer        text        NOT NULL,
    key             text        NOT NULL,
    notification_id uuid        NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (producer, key)
);

CREATE TABLE inbox (
    id              bigserial PRIMARY KEY,
    user_id         text        NOT NULL,
    notification_id uuid        NOT NULL,
    title           text        NOT NULL,
    body            text        NOT NULL,
    read            boolean     NOT NULL DEFAULT false,
    created_at      timestamptz NOT NULL
);
