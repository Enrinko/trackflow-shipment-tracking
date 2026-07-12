-- +goose Up
CREATE TABLE shipments (
    id              uuid PRIMARY KEY,
    tracking_number text NOT NULL,
    origin          text NOT NULL,
    destination     text NOT NULL,
    status          text NOT NULL CHECK (status IN (
        'REGISTERED', 'PICKED_UP', 'IN_TRANSIT', 'AT_HUB',
        'OUT_FOR_DELIVERY', 'DELIVERED', 'CANCELLED')),
    last_event_at   timestamptz,
    created_at      timestamptz NOT NULL,
    updated_at      timestamptz NOT NULL,
    CONSTRAINT shipments_tracking_number_key UNIQUE (tracking_number)
);

CREATE TABLE tracking_events (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id    uuid NOT NULL,
    shipment_id uuid NOT NULL REFERENCES shipments (id),
    type        text NOT NULL CHECK (type IN (
        'PICKED_UP', 'DEPARTED', 'ARRIVED_AT_HUB',
        'OUT_FOR_DELIVERY', 'DELIVERED', 'CANCELLED')),
    location    text NOT NULL DEFAULT '',
    occurred_at timestamptz NOT NULL,
    applied     boolean NOT NULL,
    recorded_at timestamptz NOT NULL,
    -- The consumer-side idempotency backstop: redeliveries and retries hit
    -- this constraint no matter how late they arrive.
    CONSTRAINT tracking_events_event_id_key UNIQUE (event_id)
);

-- Serves "history of one shipment, newest first" with id-cursor pagination.
CREATE INDEX tracking_events_shipment_history_idx
    ON tracking_events (shipment_id, id DESC);

-- +goose Down
DROP TABLE tracking_events;
DROP TABLE shipments;
