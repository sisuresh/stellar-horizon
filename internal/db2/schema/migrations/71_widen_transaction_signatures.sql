-- +migrate Up

ALTER TABLE history_transactions
  ALTER COLUMN signatures TYPE text[],
  ALTER COLUMN inner_signatures TYPE text[];

ALTER TABLE history_transactions_filtered_tmp
  ALTER COLUMN signatures TYPE text[],
  ALTER COLUMN inner_signatures TYPE text[];

-- +migrate Down

ALTER TABLE history_transactions
  ALTER COLUMN signatures TYPE character varying(96)[],
  ALTER COLUMN inner_signatures TYPE character varying(96)[];

ALTER TABLE history_transactions_filtered_tmp
  ALTER COLUMN signatures TYPE character varying(96)[],
  ALTER COLUMN inner_signatures TYPE character varying(96)[];
