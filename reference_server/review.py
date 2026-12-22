"""Durable, single-installation review command and correction semantics."""

from datetime import datetime, timezone
import uuid

from .protocol import RequestError, canonical, decode, message, validate_wire

MIGRATION = """
CREATE TABLE IF NOT EXISTS review_commands (
    scope_id INTEGER NOT NULL REFERENCES scopes(id),
    command_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    action TEXT NOT NULL,
    expected_revision INTEGER NOT NULL,
    body TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('pending','deferred','applied','rejected')),
    delivered INTEGER NOT NULL DEFAULT 0,
    deliveries INTEGER NOT NULL DEFAULT 0,
    used_operation TEXT,
    PRIMARY KEY(scope_id, command_id),
    FOREIGN KEY(scope_id,client_id) REFERENCES submissions(scope_id,client_id)
);
CREATE INDEX IF NOT EXISTS review_delivery ON review_commands(scope_id,state,client_id);
CREATE TABLE IF NOT EXISTS review_receipts (
    scope_id INTEGER NOT NULL,
    command_id TEXT NOT NULL,
    body TEXT NOT NULL,
    PRIMARY KEY(scope_id,command_id,body),
    FOREIGN KEY(scope_id,command_id) REFERENCES review_commands(scope_id,command_id)
);
PRAGMA user_version=2;
"""


def _current_record(db, scope, client_id):
    return db.execute(
        """SELECT s.* FROM submissions s JOIN resources r ON
           s.scope_id=r.scope_id AND r.kind='forms' AND s.form_id=r.resource_id
           WHERE s.scope_id=? AND s.client_id=? AND r.state IN ('available','archived')""",
        (scope, client_id),
    ).fetchone()


def _original_upload(db, scope, client_id, revision):
    row = db.execute(
        """SELECT body FROM operations WHERE scope_id=? AND client_id=?
           AND body IS NOT NULL AND json_extract(receipt,'$.revision')=?""",
        (scope, client_id, revision),
    ).fetchone()
    if row is None:
        raise RequestError(409, "revision_unavailable")
    return decode(row["body"])


def issue(db, scope, client_id, action, reason=None, fields=None, due_at=None):
    record = _current_record(db, scope, client_id)
    if record is None:
        raise RequestError(404, "record_unavailable")
    if action not in ("return_to_draft", "delete_submission"):
        raise RequestError(400, "unsupported_review_action")
    if action == "delete_submission" and any(
        value is not None for value in (reason, fields, due_at)
    ):
        raise RequestError(400, "invalid_review_details")
    existing = db.execute(
        """SELECT 1 FROM review_commands WHERE scope_id=? AND client_id=? AND expected_revision=?
           AND (state IN ('pending','deferred') OR
                (action='return_to_draft' AND state='applied' AND used_operation IS NULL))""",
        (scope, client_id, record["revision"]),
    ).fetchone()
    if existing is not None:
        raise RequestError(409, "review_already_open")
    command = {
        "commandId": str(uuid.uuid4()),
        "clientId": client_id,
        "submissionId": record["submission_id"],
        "expectedRevision": record["revision"],
        "issuedAt": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "action": action,
    }
    if action == "return_to_draft":
        original = _original_upload(db, scope, client_id, record["revision"])
        command["reason"] = reason
        command["snapshot"] = {
            key: original[key]
            for key in ("formId", "formVersion", "collectedAt", "data")
        }
        if fields is not None:
            if len(fields) != len(set(fields)):
                raise RequestError(400, "duplicate_review_field")
            command["fields"] = fields
        if due_at is not None:
            command["dueAt"] = due_at
    validate_wire(message("command_batch", commands=[command]), "command_batch")
    db.execute(
        """INSERT INTO review_commands(scope_id,command_id,client_id,action,expected_revision,body,state)
           VALUES(?,?,?,?,?,?,'pending')""",
        (
            scope,
            command["commandId"],
            client_id,
            action,
            record["revision"],
            canonical(command),
        ),
    )
    return command


def download(db, scope, limit):
    rows = db.execute(
        """SELECT c.command_id,c.body FROM review_commands c
           JOIN submissions s ON s.scope_id=c.scope_id AND s.client_id=c.client_id
           JOIN resources r ON r.scope_id=s.scope_id AND r.kind='forms' AND r.resource_id=s.form_id
           WHERE c.scope_id=? AND c.state IN ('pending','deferred')
              AND c.expected_revision=s.revision AND r.state IN ('available','archived')
           ORDER BY c.deliveries,c.rowid LIMIT ?""",
        (scope, limit),
    ).fetchall()
    db.executemany(
        "UPDATE review_commands SET delivered=1,deliveries=deliveries+1 WHERE scope_id=? AND command_id=?",
        [(scope, row["command_id"]) for row in rows],
    )
    return message("command_batch", commands=[decode(row["body"]) for row in rows])


def acknowledge(db, scope, receipts):
    validate_wire(receipts, "command_receipts")
    results = receipts["results"]
    if len({receipt["commandId"] for receipt in results}) != len(results):
        raise RequestError(400, "duplicate_command_receipt")
    echoed = []
    for receipt in results:
        command_id = receipt["commandId"]
        command = db.execute(
            "SELECT * FROM review_commands WHERE scope_id=? AND command_id=? AND delivered=1",
            (scope, command_id),
        ).fetchone()
        if command is None:
            # A partial acknowledgement never grants access to another scope.
            continue
        status = (
            "applied" if receipt["status"] == "already_applied" else receipt["status"]
        )
        previous = command["state"]
        if (
            previous == "rejected"
            and status == "rejected"
            and db.execute(
                "SELECT 1 FROM review_receipts WHERE scope_id=? AND command_id=? AND body=?",
                (scope, command_id, canonical(receipt)),
            ).fetchone()
            is None
        ):
            continue
        if previous in ("applied", "rejected") and status not in (previous, "deferred"):
            # A conflicting terminal result cannot replace a prior outcome.
            continue
        db.execute(
            "INSERT INTO review_receipts(scope_id,command_id,body) VALUES(?,?,?) ON CONFLICT DO NOTHING",
            (scope, command_id, canonical(receipt)),
        )
        if previous in ("pending", "deferred"):
            db.execute(
                "UPDATE review_commands SET state=? WHERE scope_id=? AND command_id=?",
                (status, scope, command_id),
            )
        echoed.append(receipt)
    return message("command_receipt_acknowledgements", results=echoed)


def accept_correction(db, scope, item):
    """Apply an already schema-validated correction or return no authorization."""
    correction = item["correction"]
    record = _current_record(db, scope, item["clientId"])
    if (
        record is None
        or record["revision"] != correction["baseRevision"]
        or (
            record["form_id"] != item["formId"]
            or record["version"] != item["formVersion"]
        )
    ):
        return None
    command = db.execute(
        """SELECT * FROM review_commands WHERE scope_id=? AND command_id=? AND client_id=?
           AND action='return_to_draft' AND expected_revision=? AND delivered=1
           AND state IN ('pending','deferred','applied') AND used_operation IS NULL""",
        (scope, correction["commandId"], item["clientId"], record["revision"]),
    ).fetchone()
    if command is None or record["revision"] >= 2147483647:
        return None
    original = _original_upload(db, scope, item["clientId"], record["revision"])
    if original["collectedAt"] != item["collectedAt"]:
        return None
    next_revision = record["revision"] + 1
    db.execute(
        "UPDATE submissions SET revision=? WHERE scope_id=? AND client_id=?",
        (next_revision, scope, item["clientId"]),
    )
    db.execute(
        """UPDATE review_commands SET state='applied',used_operation=?
           WHERE scope_id=? AND command_id=?""",
        (item["operationId"], scope, correction["commandId"]),
    )
    return {
        "operationId": item["operationId"],
        "clientId": item["clientId"],
        "status": "accepted",
        "submissionId": record["submission_id"],
        "revision": next_revision,
    }


def list_commands(db, scope, limit):
    rows = db.execute(
        """SELECT command_id,body,state,delivered,used_operation FROM review_commands
           WHERE scope_id=? ORDER BY rowid DESC LIMIT ?""",
        (scope, limit),
    ).fetchall()
    return [
        {
            "command": decode(row["body"]),
            "state": row["state"],
            "delivered": bool(row["delivered"]),
            "correctionOperationId": row["used_operation"],
            "receipts": [
                decode(receipt["body"])
                for receipt in db.execute(
                    "SELECT body FROM review_receipts WHERE scope_id=? AND command_id=? ORDER BY rowid",
                    (scope, row["command_id"]),
                )
            ],
        }
        for row in rows
    ]
