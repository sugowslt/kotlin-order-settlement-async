CREATE TABLE approval_settlements (
    payment_id BIGINT NOT NULL PRIMARY KEY,
    event_id VARCHAR(100) NOT NULL UNIQUE,
    requested_at_epoch_ms BIGINT NOT NULL,
    recorded_at_epoch_ms BIGINT NOT NULL,
    currency CHAR(3) NOT NULL,
    gross_amount DECIMAL(18, 2) NOT NULL,
    settlement_amount DECIMAL(18, 2) NOT NULL
);

CREATE INDEX idx_approval_settlements_requested_at ON approval_settlements (requested_at_epoch_ms);
