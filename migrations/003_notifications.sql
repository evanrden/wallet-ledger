-- The outbox: every payment writes its notifications here, in the same database
-- transaction as the money. A background worker sends them to the notification
-- service later. So a payment can never be saved without its notification, and a
-- notification is never sent for a payment that was rolled back.
CREATE TABLE notifications (
    id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    transaction_id  bigint NOT NULL REFERENCES transactions (id),
    wallet_id       bigint NOT NULL REFERENCES accounts (id),
    event           text NOT NULL CHECK (event IN ('topup.received', 'transfer.sent', 'transfer.received')),
    payload         jsonb NOT NULL,
    -- pending: waiting to be sent (or retried); sent: delivered;
    -- dead: gave up after too many failures, waits for a person (like failed_jobs).
    status          text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'sent', 'dead')),
    attempts        int NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    last_error      text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    sent_at         timestamptz,
    CONSTRAINT sent_ones_have_a_time CHECK ((status = 'sent') = (sent_at IS NOT NULL))
);

-- The worker's question is always "which pending ones are due?"
CREATE INDEX notifications_due ON notifications (next_attempt_at, id) WHERE status = 'pending';
CREATE INDEX notifications_by_status ON notifications (status, id);
