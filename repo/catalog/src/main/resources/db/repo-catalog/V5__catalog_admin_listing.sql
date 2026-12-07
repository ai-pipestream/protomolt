-- Read-only administration uses bounded keyset pages over existing authoritative rows.
CREATE INDEX catalog_writer_grants_account_page ON catalog_writer_grants
    (account_id, grant_id COLLATE "C");
CREATE INDEX catalog_outcomes_recent ON catalog_operation_outcomes
    (account_id, recorded_at DESC, operation_id COLLATE "C");
-- Rejections have no accession identity; recordRejection is the only writer of these rows.
CREATE INDEX catalog_outcomes_rejected_recent ON catalog_operation_outcomes
    (account_id, recorded_at DESC, operation_id COLLATE "C") WHERE document_id IS NULL;
-- Seek within successes even when the surrounding history is dominated by rejections.
CREATE INDEX catalog_outcomes_succeeded_recent ON catalog_operation_outcomes
    (account_id, recorded_at DESC, operation_id COLLATE "C") WHERE document_id IS NOT NULL;
CREATE INDEX catalog_outbox_pending_document ON catalog_outbox
    (document_id, created_at) WHERE relayed_at IS NULL;
