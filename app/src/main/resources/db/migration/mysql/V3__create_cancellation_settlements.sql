CREATE TABLE cancellation_settlements (
    cancellation_id BIGINT NOT NULL PRIMARY KEY,
    payment_id BIGINT NOT NULL,
    event_id VARCHAR(100) NOT NULL UNIQUE,
    requested_at_epoch_ms BIGINT NOT NULL,
    recorded_at_epoch_ms BIGINT NOT NULL,
    gross_amount DECIMAL(18, 2) NOT NULL,
    settlement_amount DECIMAL(18, 2) NOT NULL
);

CREATE INDEX idx_cancellation_settlements_requested_at ON cancellation_settlements (requested_at_epoch_ms);
