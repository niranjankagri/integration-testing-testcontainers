-- An event Kafka can never accept (too large, invalid topic) is parked: it leaves the relay's queue with its error,
-- so it no longer holds back every other order's events. It still holds back later events of the same order, and an
-- operator sends it again after fixing the cause (docs/outbox-failures.md).

ALTER TABLE outbox_events
    ADD COLUMN parked_at  TIMESTAMPTZ,
    ADD COLUMN last_error TEXT,
    -- A parked event is unpublished and unclaimed; only a parked event carries an error.
    ADD CONSTRAINT outbox_events_parked_unpublished CHECK (parked_at IS NULL OR published_at IS NULL),
    ADD CONSTRAINT outbox_events_parked_unclaimed CHECK (parked_at IS NULL OR claim_token IS NULL),
    ADD CONSTRAINT outbox_events_error_only_when_parked CHECK ((last_error IS NULL) = (parked_at IS NULL));

CREATE INDEX outbox_events_parked ON outbox_events (parked_at) WHERE parked_at IS NOT NULL;
