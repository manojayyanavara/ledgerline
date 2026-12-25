-- A reviewer can turn a document down: not an invoice, or one already entered.
ALTER TABLE document DROP CONSTRAINT document_status_check;
ALTER TABLE document ADD CONSTRAINT document_status_check CHECK (
    status IN ('RECEIVED', 'PROCESSING', 'ACCEPTED', 'NEEDS_REVIEW', 'REJECTED', 'FAILED'));

ALTER TABLE document
    ADD COLUMN rejected_by       text,
    ADD COLUMN rejection_reason  text,
    ADD CONSTRAINT document_rejection_recorded CHECK (
        (status = 'REJECTED') = (rejected_by IS NOT NULL)
        AND (rejected_by IS NULL) = (rejection_reason IS NULL));
