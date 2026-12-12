-- Payment receipts and their customer delivery are committed atomically.
-- Successful receipts that cannot safely fulfill an order remain visible in
-- the ledger, but are held out of withdrawable revenue pending reconciliation.
ALTER TABLE payments ADD COLUMN reconciliation_required BOOLEAN NOT NULL DEFAULT false;
ALTER TABLE payments ADD COLUMN reconciliation_reason TEXT;
ALTER TABLE outbound_messages ADD COLUMN delivery_key TEXT;
CREATE UNIQUE INDEX outbound_messages_delivery_key_key ON outbound_messages (delivery_key) WHERE delivery_key IS NOT NULL;
-- A reversal is authoritative and must not be undone by a delayed success.
ALTER TABLE payouts ADD COLUMN transfer_reversed_at TIMESTAMP(3);
-- Preserve the delivery marker for invoices generated before this migration.
-- Use the earliest matching message, leaving historical duplicates untouched.
UPDATE outbound_messages m SET delivery_key = 'invoice:' || invoice.order_id
FROM (
 SELECT DISTINCT ON (o.id) o.id AS order_id, om.id AS message_id
 FROM orders o JOIN outbound_messages om ON om.business_id=o.business_id
 AND om.conversation_id=o.conversation_id AND om.message_type='text'
 AND position(o.payment_url in om.text_content)>0
 WHERE o.payment_url IS NOT NULL AND o.payment_url<>''
 ORDER BY o.id,om.created_at,om.id
) invoice WHERE m.id=invoice.message_id;
