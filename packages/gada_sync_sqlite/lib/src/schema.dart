part of '../gada_sync_sqlite.dart';

const _schemaVersion = 2;

// Explicit indexed columns make queue, catalog, and status reads bounded.
// Full wire/storage models remain versioned JSON inside the encrypted database.
const _createSchema = [
  '''CREATE TABLE metadata (
    name TEXT PRIMARY KEY, value TEXT NOT NULL
  ) WITHOUT ROWID''',
  '''CREATE TABLE forms (
    form_id TEXT NOT NULL, version INTEGER NOT NULL, body TEXT NOT NULL,
    PRIMARY KEY(form_id, version)
  ) WITHOUT ROWID''',
  '''CREATE TABLE form_availability (
    form_id TEXT PRIMARY KEY, sort_key BLOB NOT NULL, state TEXT NOT NULL
  ) WITHOUT ROWID''',
  '''CREATE INDEX form_available_order ON form_availability(state, sort_key)''',
  '''CREATE TABLE form_bindings (
    form_id TEXT NOT NULL, form_version INTEGER NOT NULL,
    dataset_id TEXT NOT NULL, dataset_version INTEGER NOT NULL,
    PRIMARY KEY(form_id, form_version, dataset_id, dataset_version),
    FOREIGN KEY(form_id, form_version) REFERENCES forms(form_id, version)
  ) WITHOUT ROWID''',
  '''CREATE TABLE dataset_availability (
    dataset_id TEXT PRIMARY KEY, state TEXT NOT NULL
  ) WITHOUT ROWID''',
  '''CREATE TABLE dataset_versions (
    dataset_id TEXT NOT NULL, version INTEGER NOT NULL, complete INTEGER NOT NULL,
    body TEXT NOT NULL, PRIMARY KEY(dataset_id, version)
  ) WITHOUT ROWID''',
  '''CREATE TABLE dataset_items (
    dataset_id TEXT NOT NULL, version INTEGER NOT NULL, item_id TEXT NOT NULL,
    sort_key BLOB NOT NULL, label_search TEXT NOT NULL, id_search TEXT NOT NULL,
    body TEXT NOT NULL,
    PRIMARY KEY(dataset_id, version, item_id),
    FOREIGN KEY(dataset_id, version) REFERENCES dataset_versions(dataset_id, version)
  ) WITHOUT ROWID''',
  '''CREATE INDEX dataset_item_order ON dataset_items(dataset_id, version, sort_key)''',
  '''CREATE TABLE drafts (
    operation_id TEXT PRIMARY KEY, client_id TEXT NOT NULL UNIQUE,
    form_id TEXT NOT NULL, has_review INTEGER NOT NULL, body TEXT NOT NULL
  ) WITHOUT ROWID''',
  '''CREATE INDEX draft_form_order ON drafts(form_id, operation_id)''',
  '''CREATE TABLE operations (
    operation_id TEXT PRIMARY KEY, client_id TEXT NOT NULL,
    form_id TEXT NOT NULL, form_version INTEGER NOT NULL, state TEXT NOT NULL,
    is_current INTEGER NOT NULL, due_us INTEGER, enqueued_us INTEGER NOT NULL,
    body TEXT NOT NULL
  ) WITHOUT ROWID''',
  '''CREATE UNIQUE INDEX current_client ON operations(client_id) WHERE is_current=1''',
  '''CREATE INDEX operation_state_order ON operations(is_current, state, operation_id)''',
  '''CREATE INDEX operation_due ON operations(is_current, state, due_us, enqueued_us, operation_id)''',
  '''CREATE TABLE commands (
    command_id TEXT PRIMARY KEY, state TEXT NOT NULL,
    pending_ack INTEGER NOT NULL, body TEXT NOT NULL
  ) WITHOUT ROWID''',
  '''CREATE INDEX command_receipt_order ON commands(pending_ack, command_id)''',
  '''CREATE INDEX command_state_order ON commands(state, command_id)''',
];

// All selection/statistics queries use the same eligibility predicate. The
// predicate references the operations table as `o` and respects pinned versions.
const _formEligible = '''EXISTS (
  SELECT 1 FROM forms f JOIN form_availability a ON a.form_id=f.form_id
  WHERE f.form_id=o.form_id AND f.version=o.form_version
    AND a.state IN ('available','archived')
) AND NOT EXISTS (
  SELECT 1 FROM form_bindings b
  WHERE b.form_id=o.form_id AND b.form_version=o.form_version
    AND NOT EXISTS (
      SELECT 1 FROM dataset_versions d
        JOIN dataset_availability a ON a.dataset_id=d.dataset_id
      WHERE d.dataset_id=b.dataset_id AND d.version=b.dataset_version
        AND d.complete=1 AND a.state IN ('available','archived')
    )
)''';

// Version 2 adds encrypted file chunks and explicit retained references. Old
// operations and drafts have no attachment IDs, so no payload rewrite is needed.
const _attachmentSchema = [
  '''CREATE TABLE attachments (attachment_id TEXT PRIMARY KEY, client_id TEXT NOT NULL,
    state TEXT NOT NULL, due_us INTEGER, body TEXT NOT NULL
  ) WITHOUT ROWID''',
  'CREATE INDEX attachment_due ON attachments(state,due_us,attachment_id)',
  'CREATE INDEX attachment_client ON attachments(client_id,attachment_id)',
  '''CREATE TABLE attachment_chunks (attachment_id TEXT NOT NULL, offset_bytes INTEGER NOT NULL, bytes BLOB NOT NULL,
    PRIMARY KEY(attachment_id,offset_bytes),
    FOREIGN KEY(attachment_id) REFERENCES attachments(attachment_id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED
  ) WITHOUT ROWID''',
  '''CREATE TABLE draft_attachments (operation_id TEXT NOT NULL, attachment_id TEXT NOT NULL,
    PRIMARY KEY(operation_id,attachment_id),
    FOREIGN KEY(operation_id) REFERENCES drafts(operation_id) ON DELETE CASCADE,
    FOREIGN KEY(attachment_id) REFERENCES attachments(attachment_id)
  ) WITHOUT ROWID''',
  'CREATE INDEX draft_attachment_reference ON draft_attachments(attachment_id)',
  '''CREATE TABLE operation_attachments (operation_id TEXT NOT NULL, attachment_id TEXT NOT NULL, retained INTEGER NOT NULL,
    PRIMARY KEY(operation_id,attachment_id),
    FOREIGN KEY(operation_id) REFERENCES operations(operation_id) ON DELETE CASCADE,
    FOREIGN KEY(attachment_id) REFERENCES attachments(attachment_id)
  ) WITHOUT ROWID''',
  'CREATE INDEX operation_attachment_reference ON operation_attachments(attachment_id,retained)',
];

const _eligible =
    "($_formEligible) AND NOT EXISTS (SELECT 1 FROM operation_attachments r JOIN attachments a ON a.attachment_id=r.attachment_id WHERE r.operation_id=o.operation_id AND a.state!='accepted')";

const _attachmentEligible =
    "EXISTS (SELECT 1 FROM operation_attachments r JOIN operations o ON o.operation_id=r.operation_id WHERE r.attachment_id=a.attachment_id AND o.is_current=1 AND o.state='pending' AND ($_formEligible))";
