-- Payment events carry a version per order (1, 2, 3, ...), so an old event that arrives late can be recognised.
-- Null while the order is PLACED, and for a payment whose producer does not send versions yet.

ALTER TABLE orders ADD COLUMN payment_version BIGINT;

-- Payment results that contradict what the order already says, for example a successful payment for a cancelled
-- order: the customer was charged. A person decides; resolved_at closes the conflict.

CREATE TABLE payment_conflicts (
    event_id              UUID        PRIMARY KEY,
    order_id              BIGINT      NOT NULL REFERENCES orders (id),
    order_status          VARCHAR(20) NOT NULL,
    payment_result        VARCHAR(20) NOT NULL,
    order_payment_version BIGINT,
    event_payment_version BIGINT,
    detected_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    resolved_at           TIMESTAMPTZ
);

CREATE INDEX payment_conflicts_open ON payment_conflicts (detected_at) WHERE resolved_at IS NULL;
