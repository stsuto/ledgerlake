-- Not part of the schema: the first rows ever written to the source. Runs as ledger_app.
--
-- `dev up` runs this only after the replication slot exists, or the change stream would miss
-- these rows (SPEC.md, "Architecture", step 6). It can be run again: an account that exists
-- is left alone.
--
-- Four accounts per currency. A platform account may go negative; only a merchant account
-- may not.
INSERT INTO accounts (code, merchant_id, currency, normal_side, allow_negative, created_at)
SELECT code, NULL, currency, normal_side, true, now()
  FROM (VALUES ('PROCESSOR_RECEIVABLE', 'DEBIT'),
               ('BANK_CASH', 'DEBIT'),
               ('FEE_REVENUE', 'CREDIT'),
               ('SUSPENSE', 'CREDIT')) AS platform_accounts (code, normal_side)
 CROSS JOIN (VALUES ('EUR'), ('USD'), ('JPY')) AS currencies (currency)
    ON CONFLICT (code, merchant_id, currency) DO NOTHING;
