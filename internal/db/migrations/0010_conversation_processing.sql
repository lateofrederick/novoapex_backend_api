-- Fence conversation turns without holding a database connection while the model runs.
ALTER TABLE conversations
    ADD COLUMN processing_generation BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN inbound_version BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN processed_inbound_version BIGINT NOT NULL DEFAULT -1,
    ADD COLUMN processing_token TEXT,
    ADD COLUMN processing_expires_at TIMESTAMP(3);

CREATE FUNCTION bump_conversation_inbound_version() RETURNS trigger AS $$
BEGIN
    IF NEW.conversation_id IS NOT NULL AND
       (TG_OP = 'INSERT' OR OLD.conversation_id IS DISTINCT FROM NEW.conversation_id) THEN
        UPDATE conversations SET inbound_version = inbound_version + 1
         WHERE id = NEW.conversation_id;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;
CREATE TRIGGER inbound_message_version AFTER INSERT OR UPDATE OF conversation_id
ON inbound_messages FOR EACH ROW EXECUTE FUNCTION bump_conversation_inbound_version();

-- Existing linked history is one initial version; the next turn still processes it.
UPDATE conversations SET inbound_version = 1
WHERE EXISTS (SELECT 1 FROM inbound_messages WHERE conversation_id = conversations.id);

CREATE INDEX inbound_messages_conversation_timestamp_idx
    ON inbound_messages (conversation_id, "timestamp" DESC, id DESC);
CREATE INDEX inbound_messages_phone_pair_idx
    ON inbound_messages (recipient_phone, sender_phone);
CREATE INDEX outbound_messages_conversation_timestamp_idx
    ON outbound_messages (conversation_id, created_at DESC);

-- Durable outbound claims survive a crash or failed post-send status write.
ALTER TABLE outbound_messages ADD COLUMN automation_generation BIGINT,
    ADD COLUMN delivery_token TEXT,
    ADD COLUMN delivery_started_at TIMESTAMP(3);

CREATE TABLE conversation_delivery_leases (
    conversation_id TEXT PRIMARY KEY REFERENCES conversations(id) ON DELETE CASCADE,
    token TEXT NOT NULL,
    expires_at TIMESTAMP(3) NOT NULL
);
