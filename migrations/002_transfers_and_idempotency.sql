-- Transfers between wallets can carry a short note ("makan siang").
ALTER TABLE transactions
    ADD COLUMN note text
    CHECK (note IS NULL OR (btrim(note) <> '' AND char_length(note) <= 140));

-- Idempotency keys: the app sends a unique key with each payment. If the same
-- request arrives twice (the user taps "Pay" twice, or the phone retries after a
-- timeout), the second one gets the first one's answer instead of paying again.
--
-- The key is claimed in the same database transaction as the payment, so either
-- both are saved or neither is. A refused payment (not enough money, say) saves
-- nothing, so the app can retry it with the same key later.
CREATE TABLE idempotency_keys (
    scope          text NOT NULL CHECK (scope IN ('topup', 'transfer')),
    key            text NOT NULL,
    -- A fingerprint of the request, to catch the same key reused for a
    -- different payment (a bug in the app, which must not be "replayed").
    request_hash   text NOT NULL,
    transaction_id bigint REFERENCES transactions (id),
    response       jsonb,
    created_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (scope, key)
);
