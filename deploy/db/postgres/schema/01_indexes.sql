-- Step 1: indexes designed from the queries.
-- Inbox page: equality on user, newest first, tie-break on id so cursor paging is stable.
CREATE INDEX inbox_user_created_idx ON inbox (user_id, created_at DESC, id DESC);
-- Unread badge: partial index holds only unread rows, so it stays small as users read.
CREATE INDEX inbox_unread_idx ON inbox (user_id) WHERE NOT read;
-- Sweeper for notifications stuck in SENT: partial index over the rare state only.
CREATE INDEX notifications_sent_idx ON notifications (created_at) WHERE status = 'SENT';
-- Retention deletes by age.
CREATE INDEX notifications_created_idx ON notifications (created_at);
CREATE INDEX inbox_created_idx ON inbox (created_at);
CREATE INDEX idempotency_created_idx ON idempotency_keys (created_at);
ANALYZE;
