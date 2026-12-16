-- ---------------------------------------------------------------------------
-- 003: shift catalog, pay rate cards, ops settings and eligibility projection
-- ---------------------------------------------------------------------------

ALTER TABLE clients
    ADD COLUMN IF NOT EXISTS city VARCHAR(255);

ALTER TABLE performers
    ADD COLUMN IF NOT EXISTS rating NUMERIC(5, 2) NOT NULL DEFAULT 4.00,
    ADD COLUMN IF NOT EXISTS booking_blocked BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS block_reason VARCHAR(64),
    ADD COLUMN IF NOT EXISTS documents_status VARCHAR(16);

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'performers_documents_status_ck') THEN
        ALTER TABLE performers
            ADD CONSTRAINT performers_documents_status_ck
            CHECK (documents_status IS NULL
                   OR documents_status IN ('none', 'pending', 'rejected', 'verified'));
    END IF;
END $$;

CREATE TABLE IF NOT EXISTS client_rate_cards (
    id UUID PRIMARY KEY,
    client_id VARCHAR(36) NOT NULL REFERENCES clients(id),
    name VARCHAR(120) NOT NULL,
    currency CHAR(3) NOT NULL DEFAULT 'RUB'
        CHECK (currency = 'RUB'),
    status VARCHAR(16) NOT NULL DEFAULT 'draft'
        CHECK (status IN ('draft', 'active', 'archived')),
    valid_from DATE NOT NULL,
    valid_to DATE,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    CHECK (valid_to IS NULL OR valid_to >= valid_from)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_client_rate_card_active
    ON client_rate_cards (client_id)
    WHERE status = 'active';

CREATE INDEX IF NOT EXISTS ix_client_rate_cards_client
    ON client_rate_cards (client_id, status);

CREATE TABLE IF NOT EXISTS client_rate_lines (
    id UUID PRIMARY KEY,
    card_id UUID NOT NULL REFERENCES client_rate_cards(id) ON DELETE CASCADE,
    engagement_type VARCHAR(32) NOT NULL
        CHECK (engagement_type IN ('self_employed', 'gph')),
    pay_unit VARCHAR(8) NOT NULL DEFAULT 'shift'
        CHECK (pay_unit IN ('shift', 'hour')),
    pay_rate NUMERIC(12, 2) NOT NULL CHECK (pay_rate > 0),
    UNIQUE (card_id, engagement_type, pay_unit)
);

CREATE TABLE IF NOT EXISTS ops_settings (
    key VARCHAR(64) PRIMARY KEY,
    value JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_by_user_id VARCHAR(255)
);

INSERT INTO ops_settings (key, value)
VALUES ('cancellation_deadline_hours', '24'::jsonb)
ON CONFLICT (key) DO NOTHING;

ALTER TABLE shifts
    ADD COLUMN IF NOT EXISTS publish_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS required_engagement_type VARCHAR(32),
    ADD COLUMN IF NOT EXISTS required_medical_book_status VARCHAR(16),
    ADD COLUMN IF NOT EXISTS pay_rate NUMERIC(12, 2),
    ADD COLUMN IF NOT EXISTS pay_currency CHAR(3) NOT NULL DEFAULT 'RUB',
    ADD COLUMN IF NOT EXISTS pay_unit VARCHAR(8) NOT NULL DEFAULT 'shift',
    ADD COLUMN IF NOT EXISTS rate_line_id UUID,
    ADD COLUMN IF NOT EXISTS description TEXT,
    ADD COLUMN IF NOT EXISTS on_site_contact TEXT,
    ADD COLUMN IF NOT EXISTS version BIGINT NOT NULL DEFAULT 0;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'shifts_required_engagement_type_ck') THEN
        ALTER TABLE shifts
            ADD CONSTRAINT shifts_required_engagement_type_ck
            CHECK (required_engagement_type IS NULL
                   OR required_engagement_type IN ('self_employed', 'gph'));
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'shifts_required_medical_book_status_ck') THEN
        ALTER TABLE shifts
            ADD CONSTRAINT shifts_required_medical_book_status_ck
            CHECK (required_medical_book_status IS NULL
                   OR required_medical_book_status IN ('none', 'non_food', 'food'));
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'shifts_pay_rate_ck') THEN
        ALTER TABLE shifts
            ADD CONSTRAINT shifts_pay_rate_ck
            CHECK (pay_rate IS NULL OR pay_rate > 0);
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'shifts_pay_currency_ck') THEN
        ALTER TABLE shifts
            ADD CONSTRAINT shifts_pay_currency_ck
            CHECK (pay_currency = 'RUB');
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'shifts_pay_unit_ck') THEN
        ALTER TABLE shifts
            ADD CONSTRAINT shifts_pay_unit_ck
            CHECK (pay_unit IN ('shift', 'hour'));
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'shifts_rate_line_id_fk') THEN
        ALTER TABLE shifts
            ADD CONSTRAINT shifts_rate_line_id_fk
            FOREIGN KEY (rate_line_id) REFERENCES client_rate_lines(id);
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS ix_shifts_catalog
    ON shifts (status, publish_at, starts_at, id);

INSERT INTO schema_migrations (version)
VALUES ('003_pay_rate_cards_and_catalog')
ON CONFLICT (version) DO NOTHING;
