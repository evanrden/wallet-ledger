-- Double-entry ledger. Money is whole rupiah in bigint, never decimals.
--
-- Every movement of money is one row in "transactions" plus at least two rows in
-- "entries" that add up to zero: a top-up of Rp 50,000 is +50,000 on the user's
-- wallet and -50,000 on the bank account that funds top-ups. Money can only move,
-- so the sum of all entries is always zero.

CREATE TABLE accounts (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kind       text NOT NULL CHECK (kind IN ('user', 'system')),
    -- System accounts are found by code ('bank'); user wallets don't have one.
    code       text UNIQUE,
    name       text NOT NULL CHECK (btrim(name) <> '' AND char_length(name) <= 100),
    -- Cached balance, kept for user wallets only. The bank account takes part in
    -- every top-up, so caching its balance would make all top-ups queue on one row.
    -- Its balance is the sum of its entries instead.
    balance    bigint,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT user_wallets_have_a_balance CHECK ((kind = 'user') = (balance IS NOT NULL)),
    CONSTRAINT system_accounts_have_a_code CHECK ((kind = 'system') = (code IS NOT NULL)),
    CONSTRAINT balance_not_negative CHECK (balance >= 0)
);

INSERT INTO accounts (kind, code, name) VALUES ('system', 'bank', 'Bank (funds top-ups)');

CREATE TABLE transactions (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kind       text NOT NULL CHECK (kind IN ('topup', 'transfer')),
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE entries (
    id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    transaction_id bigint NOT NULL REFERENCES transactions (id),
    account_id     bigint NOT NULL REFERENCES accounts (id),
    amount         bigint NOT NULL CHECK (amount <> 0),
    created_at     timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX entries_by_account ON entries (account_id, id);
CREATE INDEX entries_by_transaction ON entries (transaction_id);

-- Entries are history: they can be added, never changed or removed. A mistake is
-- fixed with a new transaction that reverses it, like a bank does.
CREATE FUNCTION entries_are_append_only() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'ledger entries cannot be changed or deleted'
        USING ERRCODE = 'restrict_violation';
END
$$;

CREATE TRIGGER entries_no_update_or_delete
    BEFORE UPDATE OR DELETE ON entries
    FOR EACH ROW EXECUTE FUNCTION entries_are_append_only();

CREATE TRIGGER entries_no_truncate
    BEFORE TRUNCATE ON entries
    FOR EACH STATEMENT EXECUTE FUNCTION entries_are_append_only();

-- Each transaction must add up to zero and have at least two entries. The check
-- runs at COMMIT (deferred), after all of the transaction's entries are written,
-- so a half-written transaction can never be saved.
CREATE FUNCTION transaction_must_balance() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    total numeric;
    lines int;
BEGIN
    SELECT coalesce(sum(amount), 0), count(*) INTO total, lines
    FROM entries WHERE transaction_id = NEW.transaction_id;

    IF total <> 0 OR lines < 2 THEN
        RAISE EXCEPTION 'transaction % does not balance: entries add up to % over % line(s)',
            NEW.transaction_id, total, lines
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NULL;
END
$$;

CREATE CONSTRAINT TRIGGER entries_must_balance
    AFTER INSERT ON entries
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION transaction_must_balance();
