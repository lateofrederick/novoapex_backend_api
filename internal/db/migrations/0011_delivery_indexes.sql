-- Queue publication leases let dispatchers release database connections before
-- contacting Redis. Expired leases are reclaimable after a crashed dispatcher.
ALTER TABLE domain_events ADD COLUMN payload_bytes BYTEA;
ALTER TABLE domain_events ADD COLUMN dispatch_token TEXT;
ALTER TABLE domain_events ADD COLUMN dispatch_expires_at TIMESTAMP(3);
ALTER TABLE domain_events ADD COLUMN next_attempt_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP;

CREATE INDEX domain_events_pending_dispatch_idx
    ON domain_events (next_attempt_at, occurred_at) WHERE status = 'PENDING';
CREATE INDEX customers_business_contact_id_idx
    ON customers (business_id, last_contact_at DESC, id DESC);
CREATE INDEX customers_business_created_idx ON customers (business_id, created_at);
