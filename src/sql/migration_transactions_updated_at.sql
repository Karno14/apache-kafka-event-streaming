-- Migration: Add updated_at tracking for realtime INSERT & UPDATE CDC
-- Target database: belajar_db

-- 1. Add updated_at column to bronze.transactions (instant metadata-only in PG 16)
ALTER TABLE bronze.transactions
    ADD COLUMN IF NOT EXISTS updated_at TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT NOW();

-- 2. Add updated_at column to datamart_analytic.transactions
ALTER TABLE datamart_analytic.transactions
    ADD COLUMN IF NOT EXISTS updated_at TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT NOW();

-- 3. Align existing datamart_analytic.transactions rows with bronze.transactions updated_at
UPDATE datamart_analytic.transactions d
SET updated_at = b.updated_at
FROM bronze.transactions b
WHERE d.txn_id = b.txn_id;

-- 4. Create trigger function to auto-refresh updated_at on INSERT or UPDATE
CREATE OR REPLACE FUNCTION bronze.set_transactions_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_transactions_set_updated_at ON bronze.transactions;
CREATE TRIGGER trg_transactions_set_updated_at
    BEFORE INSERT OR UPDATE ON bronze.transactions
    FOR EACH ROW
    EXECUTE FUNCTION bronze.set_transactions_updated_at();

-- 5. Composite index for fast keyset polling: WHERE (updated_at, txn_id) > (%s, %s)
CREATE INDEX IF NOT EXISTS idx_bronze_transactions_updated_txn
    ON bronze.transactions (updated_at ASC, txn_id ASC);

CREATE INDEX IF NOT EXISTS idx_datamart_transactions_updated_txn
    ON datamart_analytic.transactions (updated_at DESC, txn_id DESC);
