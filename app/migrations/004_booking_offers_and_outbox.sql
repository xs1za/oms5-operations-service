-- ---------------------------------------------------------------------------
-- 004: unified booking/cancel/absence/outcome-corrections, payables and
--      versioned offer/shift outbox events
-- ---------------------------------------------------------------------------

CREATE EXTENSION IF NOT EXISTS btree_gist;

-- ---------------------------------------------------------------------------
-- shift_assignments: catalog bookings, cancellations and payment/time snapshot
-- ---------------------------------------------------------------------------
DO $$
DECLARE
    constraint_row RECORD;
    index_row RECORD;
BEGIN
    IF EXISTS (SELECT 1 FROM information_schema.columns
               WHERE table_name = 'shift_assignments' AND column_name = 'offer_id') THEN
        ALTER TABLE shift_assignments ALTER COLUMN offer_id DROP NOT NULL;
    END IF;
    FOR constraint_row IN
        SELECT conname
        FROM pg_constraint
        WHERE conrelid = 'shift_assignments'::regclass
          AND contype = 'u'
          AND conkey = ARRAY[
              (SELECT attnum FROM pg_attribute
               WHERE attrelid = 'shift_assignments'::regclass AND attname = 'offer_id')
          ]::smallint[]
    LOOP
        EXECUTE format('ALTER TABLE shift_assignments DROP CONSTRAINT IF EXISTS %I', constraint_row.conname);
    END LOOP;
    FOR index_row IN
        SELECT indexname
        FROM pg_indexes
        WHERE tablename = 'shift_assignments' AND indexname LIKE '%offer_id%'
    LOOP
        EXECUTE format('DROP INDEX IF EXISTS %I', index_row.indexname);
    END LOOP;
END $$;

ALTER TABLE shift_assignments
    ADD COLUMN IF NOT EXISTS source VARCHAR(16),
    ADD COLUMN IF NOT EXISTS cancelled_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS cancel_reason_code VARCHAR(64),
    ADD COLUMN IF NOT EXISTS cancel_comment TEXT,
    ADD COLUMN IF NOT EXISTS cancelled_by VARCHAR(16),
    ADD COLUMN IF NOT EXISTS pay_rate NUMERIC(12, 2),
    ADD COLUMN IF NOT EXISTS pay_currency CHAR(3),
    ADD COLUMN IF NOT EXISTS pay_unit VARCHAR(8),
    ADD COLUMN IF NOT EXISTS pay_total NUMERIC(12, 2),
    ADD COLUMN IF NOT EXISTS starts_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS ends_at TIMESTAMPTZ;

UPDATE shift_assignments sa
SET source = COALESCE(sa.source, 'offer'),
    starts_at = COALESCE(sa.starts_at, s.starts_at),
    ends_at = COALESCE(sa.ends_at, s.ends_at),
    pay_rate = COALESCE(sa.pay_rate, s.pay_rate),
    pay_currency = COALESCE(sa.pay_currency, s.pay_currency, 'RUB'),
    pay_unit = COALESCE(sa.pay_unit, s.pay_unit, 'shift'),
    pay_total = COALESCE(
        sa.pay_total,
        CASE
            WHEN COALESCE(sa.pay_rate, s.pay_rate) IS NULL THEN NULL
            WHEN COALESCE(sa.pay_unit, s.pay_unit, 'shift') = 'shift'
                THEN COALESCE(sa.pay_rate, s.pay_rate)
            ELSE ROUND(
                COALESCE(sa.pay_rate, s.pay_rate) * (
                    EXTRACT(EPOCH FROM (
                        COALESCE(sa.ends_at, s.ends_at) - COALESCE(sa.starts_at, s.starts_at)
                    )) / 3600
                ),
                2
            )
        END
    ),
    status = CASE WHEN sa.completed_at IS NOT NULL AND sa.status = 'assigned' THEN 'completed' ELSE sa.status END
FROM shifts s
WHERE s.id = sa.shift_id;

ALTER TABLE shift_assignments
    ALTER COLUMN source SET NOT NULL;

ALTER TABLE shift_assignments
    ALTER COLUMN id TYPE UUID USING id::uuid;

ALTER TABLE shift_assignments
    ADD COLUMN IF NOT EXISTS engagement_type VARCHAR(32);

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'shift_assignments_source_ck') THEN
        ALTER TABLE shift_assignments
            ADD CONSTRAINT shift_assignments_source_ck CHECK (source IN ('catalog', 'offer'));
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'shift_assignments_status_ck') THEN
        ALTER TABLE shift_assignments
            ADD CONSTRAINT shift_assignments_status_ck CHECK (status IN ('assigned', 'completed', 'cancelled'));
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'shift_assignments_cancelled_by_ck') THEN
        ALTER TABLE shift_assignments
            ADD CONSTRAINT shift_assignments_cancelled_by_ck
            CHECK (cancelled_by IS NULL OR cancelled_by IN ('performer', 'operator', 'client', 'system'));
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'shift_assignments_pay_unit_ck') THEN
        ALTER TABLE shift_assignments
            ADD CONSTRAINT shift_assignments_pay_unit_ck
            CHECK (pay_unit IS NULL OR pay_unit IN ('shift', 'hour'));
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'shift_assignments_pay_currency_ck') THEN
        ALTER TABLE shift_assignments
            ADD CONSTRAINT shift_assignments_pay_currency_ck
            CHECK (pay_currency IS NULL OR pay_currency = 'RUB');
    END IF;
END $$;

CREATE UNIQUE INDEX IF NOT EXISTS uq_active_shift_assignment
    ON shift_assignments (shift_id) WHERE status = 'assigned';

CREATE UNIQUE INDEX IF NOT EXISTS uq_active_performer_shift_assignment
    ON shift_assignments (performer_id, shift_id) WHERE status = 'assigned';

CREATE UNIQUE INDEX IF NOT EXISTS uq_active_offer_assignment
    ON shift_assignments (offer_id)
    WHERE status = 'assigned' AND offer_id IS NOT NULL;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'shift_assignments_no_overlap') THEN
        ALTER TABLE shift_assignments
            ADD CONSTRAINT shift_assignments_no_overlap
            EXCLUDE USING gist (
                performer_id WITH =,
                tstzrange(starts_at, ends_at) WITH &&
            ) WHERE (status = 'assigned');
    END IF;
END $$;

-- ---------------------------------------------------------------------------
-- Performer booking mutex rows
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS performer_booking_locks (
    performer_id VARCHAR(36) PRIMARY KEY REFERENCES performers(id) ON DELETE CASCADE,
    locked_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------------
-- Idempotency records
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS api_idempotency_records (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    scope VARCHAR(64) NOT NULL,
    key VARCHAR(128) NOT NULL,
    request_hash VARCHAR(64) NOT NULL,
    status VARCHAR(16) NOT NULL DEFAULT 'in_progress'
        CHECK (status IN ('in_progress', 'completed')),
    response_status INTEGER,
    response_body JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at TIMESTAMPTZ NOT NULL,
    UNIQUE (scope, key)
);

CREATE INDEX IF NOT EXISTS ix_api_idempotency_expires
    ON api_idempotency_records (expires_at);

-- ---------------------------------------------------------------------------
-- Absence decisions and outcome corrections
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS absence_decisions (
    shift_id VARCHAR(36) NOT NULL REFERENCES shifts(id) ON DELETE CASCADE,
    revision INTEGER NOT NULL,
    decision VARCHAR(16) NOT NULL CHECK (decision IN ('confirmed', 'rejected')),
    comment TEXT,
    decided_by_user_id VARCHAR(36),
    decided_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (shift_id, revision)
);

CREATE TABLE IF NOT EXISTS shift_outcome_corrections (
    id UUID PRIMARY KEY,
    shift_id VARCHAR(36) NOT NULL REFERENCES shifts(id) ON DELETE CASCADE,
    revision INTEGER NOT NULL,
    close_reason VARCHAR(32) NOT NULL,
    failure_reason VARCHAR(64),
    previous_rating_effect VARCHAR(16) NOT NULL
        CHECK (previous_rating_effect IN ('none', 'completed', 'no_show')),
    rating_effect VARCHAR(16) NOT NULL
        CHECK (rating_effect IN ('none', 'completed', 'no_show')),
    reason TEXT NOT NULL,
    corrected_by_user_id VARCHAR(36),
    corrected_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (shift_id, revision)
);

-- ---------------------------------------------------------------------------
-- shifts: verification and rating outcome fields
-- ---------------------------------------------------------------------------
ALTER TABLE shifts
    ADD COLUMN IF NOT EXISTS verification_required BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS verification_reason VARCHAR(64),
    ADD COLUMN IF NOT EXISTS outcome_revision INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS rating_effect VARCHAR(16) NOT NULL DEFAULT 'none',
    ADD COLUMN IF NOT EXISTS version BIGINT NOT NULL DEFAULT 0;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'shifts_rating_effect_ck') THEN
        ALTER TABLE shifts
            ADD CONSTRAINT shifts_rating_effect_ck
            CHECK (rating_effect IN ('none', 'completed', 'no_show'));
    END IF;
END $$;

-- ---------------------------------------------------------------------------
-- shift_offers: versioned offer aggregate and encrypted capability URL
-- ---------------------------------------------------------------------------
ALTER TABLE shift_offers
    ADD COLUMN IF NOT EXISTS version BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS delivery_url_encrypted TEXT,
    ADD COLUMN IF NOT EXISTS notification_requested_at TIMESTAMPTZ;

-- ---------------------------------------------------------------------------
-- performer_payables: platform obligation to a performer
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS performer_payables (
    id UUID PRIMARY KEY,
    assignment_id UUID NOT NULL UNIQUE REFERENCES shift_assignments(id) ON DELETE CASCADE,
    shift_id UUID NOT NULL,
    person_id BIGINT NOT NULL,
    performer_id VARCHAR(36) NOT NULL,
    client_id VARCHAR(36) NOT NULL,
    amount NUMERIC(12, 2) NOT NULL,
    currency CHAR(3) NOT NULL DEFAULT 'RUB' CHECK (currency = 'RUB'),
    status VARCHAR(16) NOT NULL CHECK (status IN ('owed', 'paid', 'cancelled')),
    reason VARCHAR(32) NOT NULL
        CHECK (reason IN ('shift_completed', 'client_timesheet_missing', 'manual_adjustment')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    paid_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS ix_performer_payables_status_created
    ON performer_payables (status, created_at);
CREATE INDEX IF NOT EXISTS ix_performer_payables_person_created
    ON performer_payables (person_id, created_at);
CREATE INDEX IF NOT EXISTS ix_performer_payables_shift
    ON performer_payables (shift_id);

-- ---------------------------------------------------------------------------
-- operations_outbox: topic, aggregate_version, dead-letter state and backfill
-- ---------------------------------------------------------------------------
ALTER TABLE operations_outbox
    ADD COLUMN IF NOT EXISTS topic VARCHAR(120),
    ADD COLUMN IF NOT EXISTS aggregate_version BIGINT,
    ADD COLUMN IF NOT EXISTS dead BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT now();

ALTER TABLE operations_outbox
    ALTER COLUMN aggregate_id TYPE VARCHAR(64),
    ALTER COLUMN person_id DROP NOT NULL;

WITH ranked AS (
    SELECT id,
           'operations.performer.v1'::varchar AS topic,
           ROW_NUMBER() OVER (
               PARTITION BY COALESCE(aggregate_type, 'performer'), aggregate_id
               ORDER BY created_at, id
           ) AS aggregate_version
    FROM operations_outbox
    WHERE topic IS NULL OR aggregate_version IS NULL
)
UPDATE operations_outbox o
SET topic = ranked.topic,
    aggregate_version = ranked.aggregate_version,
    payload = jsonb_set(
        jsonb_set(
            COALESCE(o.payload, '{}'::jsonb),
            '{topic}', to_jsonb(ranked.topic), true
        ),
        '{aggregate_version}', to_jsonb(ranked.aggregate_version), true
    ),
    updated_at = COALESCE(o.updated_at, o.created_at)
FROM ranked
WHERE o.id = ranked.id;

ALTER TABLE operations_outbox
    ALTER COLUMN topic SET NOT NULL,
    ALTER COLUMN aggregate_version SET NOT NULL;

ALTER TABLE operations_outbox
    ALTER COLUMN updated_at SET DEFAULT now();

DROP INDEX IF EXISTS uq_operations_outbox_assignment_event;
CREATE UNIQUE INDEX IF NOT EXISTS uq_operations_outbox_funnel_assignment_event
    ON operations_outbox (event_type, assignment_id)
    WHERE topic = 'operations.performer.v1' AND assignment_id IS NOT NULL;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'operations_outbox_topic_version_unique') THEN
        ALTER TABLE operations_outbox
            ADD CONSTRAINT operations_outbox_topic_version_unique
            UNIQUE (topic, aggregate_id, aggregate_version);
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS ix_operations_outbox_pending_v2
    ON operations_outbox (available_at, created_at, id)
    WHERE published_at IS NULL AND dead = FALSE;

CREATE TABLE IF NOT EXISTS operations_aggregate_versions (
    topic VARCHAR(120) NOT NULL,
    aggregate_type VARCHAR(32) NOT NULL,
    aggregate_id VARCHAR(64) NOT NULL,
    version BIGINT NOT NULL,
    PRIMARY KEY (topic, aggregate_type, aggregate_id)
);

INSERT INTO operations_aggregate_versions (topic, aggregate_type, aggregate_id, version)
SELECT topic, aggregate_type, aggregate_id, MAX(aggregate_version)
FROM operations_outbox
GROUP BY topic, aggregate_type, aggregate_id
ON CONFLICT (topic, aggregate_type, aggregate_id) DO UPDATE
SET version = GREATEST(operations_aggregate_versions.version, EXCLUDED.version);

INSERT INTO schema_migrations (version)
VALUES ('004_booking_offers_and_outbox')
ON CONFLICT (version) DO NOTHING;
