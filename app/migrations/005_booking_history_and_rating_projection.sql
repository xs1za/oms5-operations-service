-- ---------------------------------------------------------------------------
-- 005: booking history, rating projection and person consumer failed events
-- ---------------------------------------------------------------------------

ALTER TABLE performers
    ADD COLUMN IF NOT EXISTS rating NUMERIC(5, 2) NOT NULL DEFAULT 4.00,
    ADD COLUMN IF NOT EXISTS booking_blocked BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS block_reason VARCHAR(64),
    ADD COLUMN IF NOT EXISTS documents_status VARCHAR(16);

CREATE TABLE IF NOT EXISTS booking_events (
    id UUID PRIMARY KEY,
    assignment_id UUID NOT NULL,
    shift_id UUID NOT NULL,
    person_id BIGINT NOT NULL,
    event_type VARCHAR(24) NOT NULL
        CHECK (event_type IN (
            'booked',
            'started',
            'completed',
            'cancelled',
            'rating_pending',
            'rating_applied'
        )),
    source_event_id UUID,
    occurred_at TIMESTAMPTZ NOT NULL,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    rating_event_id UUID UNIQUE,
    applied_delta NUMERIC(5, 2),
    rating_status VARCHAR(16),
    rating_delta NUMERIC(5, 2),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_booking_events_rating_pending_source
    ON booking_events (assignment_id, source_event_id)
    WHERE event_type = 'rating_pending';

CREATE UNIQUE INDEX IF NOT EXISTS uq_booking_events_rating_applied_source
    ON booking_events (assignment_id, source_event_id)
    WHERE event_type = 'rating_applied';

CREATE UNIQUE INDEX IF NOT EXISTS uq_booking_events_timeline
    ON booking_events (assignment_id, event_type)
    WHERE event_type IN ('booked', 'started', 'completed', 'cancelled');

CREATE INDEX IF NOT EXISTS ix_booking_events_assignment_occurred
    ON booking_events (assignment_id, occurred_at, id);

CREATE INDEX IF NOT EXISTS ix_booking_events_person_occurred
    ON booking_events (person_id, occurred_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS ix_booking_events_event_type
    ON booking_events (event_type);

DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = 'shift_assignments'
          AND column_name = 'id'
          AND data_type = 'uuid'
    ) AND NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'booking_events_assignment_id_fkey'
    ) THEN
        ALTER TABLE booking_events
            ADD CONSTRAINT booking_events_assignment_id_fkey
            FOREIGN KEY (assignment_id) REFERENCES shift_assignments(id) ON DELETE CASCADE;
    END IF;
END $$;

CREATE TABLE IF NOT EXISTS person_event_failed (
    event_id UUID PRIMARY KEY,
    topic VARCHAR(120) NOT NULL,
    partition INTEGER NOT NULL,
    "offset" BIGINT NOT NULL,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    error_code VARCHAR(100) NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 1,
    failed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    resolved_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS ix_person_event_failed_failed_at
    ON person_event_failed (failed_at DESC);

CREATE INDEX IF NOT EXISTS ix_person_event_failed_topic_failed_at
    ON person_event_failed (topic, failed_at DESC);

CREATE INDEX IF NOT EXISTS ix_performer_payables_shift_assignment
    ON performer_payables (shift_id, assignment_id);

INSERT INTO schema_migrations (version)
VALUES ('005_booking_history_and_rating_projection')
ON CONFLICT (version) DO NOTHING;
