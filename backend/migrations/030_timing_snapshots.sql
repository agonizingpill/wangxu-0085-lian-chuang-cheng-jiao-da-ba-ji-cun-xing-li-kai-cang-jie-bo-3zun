-- Snapshot watermark for hatch timing estimates and idempotent estimate orders.

-- Monotonic insertion sequence.  An estimate accepted at watermark W only sees
-- archived checks with seq <= W; records archived later feed the next estimate.
ALTER TABLE archived_bag_checks
    ADD COLUMN IF NOT EXISTS seq bigint GENERATED ALWAYS AS IDENTITY;

-- Same-bay / same-count-band selection and the 30-second hazard aggregation.
CREATE INDEX IF NOT EXISTS archived_bag_checks_bay_bag_count_idx
    ON archived_bag_checks (bay, bag_count);

CREATE INDEX IF NOT EXISTS archived_bag_checks_bay_seq_idx
    ON archived_bag_checks (bay, seq);

-- Identity of one accepted estimate order:
--   * client-supplied Idempotency-Key (retries of the same order), or
--   * group + sample watermark (a bare retry before new checks are archived).
-- Retrying an accepted order returns the same jobs row, so no result version
-- is added.  NULL keys are allowed for the generic queue path.
ALTER TABLE jobs
    ADD COLUMN IF NOT EXISTS estimate_key text;

CREATE UNIQUE INDEX IF NOT EXISTS jobs_estimate_key_uidx
    ON jobs (estimate_key);
