-- The platform's own accounts: the first rows ever written to the source.
-- Run only after the replication slot exists, or the change stream would miss them.
INSERT INTO accounts (code, merchant_id, currency, normal_side, allow_negative, created_at)
SELECT code, NULL, currency, normal_side, true, now()
  FROM (VALUES ('PROCESSOR_RECEIVABLE', 'DEBIT'),
               ('BANK_CASH', 'DEBIT'),
               ('FEE_REVENUE', 'CREDIT'),
               ('SUSPENSE', 'CREDIT')) AS platform_accounts (code, normal_side)
 CROSS JOIN (VALUES ('EUR'), ('USD'), ('JPY')) AS currencies (currency);
