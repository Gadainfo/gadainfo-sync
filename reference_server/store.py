"""Transactional local reference persistence; all operations are scope-fenced."""

from contextlib import contextmanager
import hashlib
import os
import secrets
import sqlite3
import time
import uuid

from . import review
from .protocol import (
    RequestError,
    canonical,
    decode,
    message,
    pointer_value,
    validate_definition,
    validate_response,
    validate_wire,
)

SCHEMA = """
CREATE TABLE IF NOT EXISTS scopes (
    id INTEGER PRIMARY KEY,
    organization TEXT NOT NULL,
    principal TEXT NOT NULL,
    installation TEXT NOT NULL,
    UNIQUE(organization, principal, installation)
);
CREATE TABLE IF NOT EXISTS credentials (
    digest TEXT PRIMARY KEY,
    scope_id INTEGER NOT NULL REFERENCES scopes(id),
    expires INTEGER NOT NULL,
    revoked INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS resources (
    scope_id INTEGER NOT NULL REFERENCES scopes(id),
    kind TEXT NOT NULL,
    resource_id TEXT NOT NULL,
    state TEXT NOT NULL,
    latest_version INTEGER NOT NULL,
    last_event INTEGER NOT NULL,
    PRIMARY KEY(scope_id, kind, resource_id)
);
CREATE TABLE IF NOT EXISTS versions (
    scope_id INTEGER NOT NULL REFERENCES scopes(id),
    kind TEXT NOT NULL,
    resource_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    body TEXT NOT NULL,
    PRIMARY KEY(scope_id, kind, resource_id, version)
);
CREATE TABLE IF NOT EXISTS events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    scope_id INTEGER NOT NULL REFERENCES scopes(id),
    kind TEXT NOT NULL,
    resource_id TEXT NOT NULL,
    body TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS event_feed ON events(scope_id, kind, seq);
CREATE TABLE IF NOT EXISTS cursors (
    token TEXT PRIMARY KEY,
    scope_id INTEGER NOT NULL REFERENCES scopes(id),
    feed TEXT NOT NULL,
    position INTEGER NOT NULL,
    UNIQUE(scope_id, feed, position)
);
CREATE TABLE IF NOT EXISTS dataset_items (
    scope_id INTEGER NOT NULL REFERENCES scopes(id),
    dataset_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    position INTEGER NOT NULL,
    item_id TEXT NOT NULL,
    body TEXT NOT NULL,
    PRIMARY KEY(scope_id, dataset_id, version, item_id),
    UNIQUE(scope_id, dataset_id, version, position)
);
CREATE TABLE IF NOT EXISTS submissions (
    scope_id INTEGER NOT NULL REFERENCES scopes(id),
    client_id TEXT NOT NULL,
    submission_id TEXT NOT NULL UNIQUE,
    form_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    revision INTEGER NOT NULL,
    PRIMARY KEY(scope_id, client_id)
);
CREATE TABLE IF NOT EXISTS operations (
    scope_id INTEGER NOT NULL REFERENCES scopes(id),
    operation_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    body TEXT,
    receipt TEXT NOT NULL,
    PRIMARY KEY(scope_id, operation_id)
);
PRAGMA user_version=1;
"""


def connect(path):
    db = sqlite3.connect(path, timeout=10, isolation_level=None)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA foreign_keys=ON")
    return db


@contextmanager
def transaction(path):
    db = connect(path)
    try:
        db.execute("BEGIN IMMEDIATE")
        yield db
        db.commit()
    except BaseException:
        db.rollback()
        raise
    finally:
        db.close()


def initialize(path):
    try:
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        os.close(fd)
    except FileExistsError:
        pass
    db = connect(path)
    try:
        version = db.execute("PRAGMA user_version").fetchone()[0]
        if version == 0:
            if db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchone():
                raise RequestError(409, "unsupported_database")
            db.executescript(
                "BEGIN IMMEDIATE;\n" + SCHEMA + review.MIGRATION + "\nCOMMIT;"
            )
        elif version == 1:
            db.executescript("BEGIN IMMEDIATE;\n" + review.MIGRATION + "\nCOMMIT;")
        elif version != 2:
            raise RequestError(409, "unsupported_database")
    finally:
        db.close()


def enroll(db, organization, principal, installation, ttl_seconds=86400):
    if any(
        not value.strip() or len(value) > 256
        for value in (organization, principal, installation)
    ):
        raise RequestError(400, "invalid_scope")
    if not 1 <= ttl_seconds <= 365 * 86400:
        raise RequestError(400, "invalid_expiry")
    db.execute(
        "INSERT INTO scopes(organization,principal,installation) VALUES(?,?,?) ON CONFLICT DO NOTHING",
        (organization, principal, installation),
    )
    scope = db.execute(
        "SELECT id FROM scopes WHERE organization=? AND principal=? AND installation=?",
        (organization, principal, installation),
    ).fetchone()["id"]
    token = secrets.token_urlsafe(32)
    db.execute(
        "INSERT INTO credentials(digest,scope_id,expires) VALUES(?,?,?)",
        (
            hashlib.sha256(token.encode()).hexdigest(),
            scope,
            int(time.time()) + ttl_seconds,
        ),
    )
    return scope, token


def authenticate(db, header):
    if (
        not isinstance(header, str)
        or not header.startswith("Bearer ")
        or len(header) > 512
    ):
        raise RequestError(401, "authentication_required")
    digest = hashlib.sha256(header[7:].encode()).hexdigest()
    row = db.execute(
        "SELECT scope_id FROM credentials WHERE digest=? AND revoked=0 AND expires>?",
        (digest, int(time.time())),
    ).fetchone()
    if row is None:
        raise RequestError(401, "authentication_required")
    return row["scope_id"]


def revoke(db, scope):
    db.execute("UPDATE credentials SET revoked=1 WHERE scope_id=?", (scope,))


def resource(db, scope, kind, resource_id):
    return db.execute(
        "SELECT * FROM resources WHERE scope_id=? AND kind=? AND resource_id=?",
        (scope, kind, resource_id),
    ).fetchone()


def version_body(db, scope, kind, resource_id, version):
    found = db.execute(
        "SELECT body FROM versions WHERE scope_id=? AND kind=? AND resource_id=? AND version=?",
        (scope, kind, resource_id, version),
    ).fetchone()
    return None if found is None else decode(found["body"])


def record_event(db, scope, kind, resource_id, state, version, body):
    seq = db.execute(
        "INSERT INTO events(scope_id,kind,resource_id,body) VALUES(?,?,?,?)",
        (scope, kind, resource_id, canonical(body)),
    ).lastrowid
    db.execute(
        """INSERT INTO resources(scope_id,kind,resource_id,state,latest_version,last_event)
           VALUES(?,?,?,?,?,?) ON CONFLICT(scope_id,kind,resource_id) DO UPDATE SET
           state=excluded.state,latest_version=excluded.latest_version,last_event=excluded.last_event""",
        (scope, kind, resource_id, state, version, seq),
    )


def publish_version(db, scope, kind, resource_id, version, body):
    current = resource(db, scope, kind, resource_id)
    stored = version_body(db, scope, kind, resource_id, version)
    if stored is not None and canonical(stored) != canonical(body):
        raise RequestError(409, "immutable_version_conflict")
    if current is not None and version < current["latest_version"]:
        raise RequestError(409, "version_rollback")
    if stored is None:
        db.execute(
            "INSERT INTO versions(scope_id,kind,resource_id,version,body) VALUES(?,?,?,?,?)",
            (scope, kind, resource_id, version, canonical(body)),
        )
    if (
        current is None
        or version != current["latest_version"]
        or current["state"] != "available"
    ):
        key = "formId" if kind == "forms" else "datasetId"
        value_key = "definition" if kind == "forms" else "manifest"
        record_event(
            db,
            scope,
            kind,
            resource_id,
            "available",
            version,
            {key: resource_id, "availability": "available", value_key: body},
        )
    return stored is None


def publish_form(db, scope, definition):
    validate_definition(definition)
    for binding in definition.get("datasetBindings", []):
        state = resource(db, scope, "datasets", binding["datasetId"])
        if (
            state is None
            or state["state"] not in ("available", "archived")
            or version_body(
                db, scope, "datasets", binding["datasetId"], binding["version"]
            )
            is None
        ):
            raise RequestError(400, "dataset_dependency_unavailable")
    publish_version(
        db, scope, "forms", definition["formId"], definition["version"], definition
    )


def publish_dataset(db, scope, manifest, items):
    # Validate each row with the public item-page schema, including a zero-row
    # dataset. The count and unique membership are checked across all pages.
    if not isinstance(items, list) or not isinstance(manifest, dict):
        raise RequestError(400, "invalid_dataset")
    validate_wire(
        message(
            "dataset_changes",
            fromCursor=None,
            nextCursor="validate",
            hasMore=False,
            changes=[
                {
                    "datasetId": manifest.get("datasetId"),
                    "availability": "available",
                    "manifest": manifest,
                }
            ],
        ),
        "dataset_changes",
    )
    dataset_id, version = manifest["datasetId"], manifest["version"]
    if len(items) != manifest["itemCount"]:
        raise RequestError(400, "dataset_count_mismatch")
    for offset in range(0, len(items), 500):
        validate_wire(
            message(
                "dataset_items",
                datasetId=dataset_id,
                version=version,
                fromCursor=None,
                nextCursor=None,
                items=items[offset : offset + 500],
            ),
            "dataset_items",
        )
    ids = [item["itemId"] for item in items]
    if len(ids) != len(set(ids)):
        raise RequestError(400, "duplicate_dataset_item")
    ordered = sorted(items, key=lambda item: item["itemId"])
    existing = version_body(db, scope, "datasets", dataset_id, version)
    if existing is not None:
        stored = db.execute(
            """SELECT body FROM dataset_items WHERE scope_id=? AND dataset_id=? AND version=?
               ORDER BY position""",
            (scope, dataset_id, version),
        ).fetchall()
        if [row["body"] for row in stored] != [canonical(item) for item in ordered]:
            raise RequestError(409, "immutable_version_conflict")
    inserted = publish_version(db, scope, "datasets", dataset_id, version, manifest)
    if inserted:
        db.executemany(
            "INSERT INTO dataset_items(scope_id,dataset_id,version,position,item_id,body) VALUES(?,?,?,?,?,?)",
            [
                (scope, dataset_id, version, i, item["itemId"], canonical(item))
                for i, item in enumerate(ordered, 1)
            ],
        )


def set_availability(db, scope, kind, resource_id, state):
    if kind not in ("forms", "datasets") or state not in (
        "archived",
        "revoked",
        "deleted",
    ):
        raise RequestError(400, "invalid_availability")
    current = resource(db, scope, kind, resource_id)
    if current is None:
        raise RequestError(404, "resource_unavailable")
    if state != current["state"]:
        key = "formId" if kind == "forms" else "datasetId"
        record_event(
            db,
            scope,
            kind,
            resource_id,
            state,
            current["latest_version"],
            {key: resource_id, "availability": state},
        )


def cursor_position(db, scope, feed, token):
    if token is None:
        return 0
    row = db.execute(
        "SELECT position FROM cursors WHERE token=? AND scope_id=? AND feed=?",
        (token, scope, feed),
    ).fetchone()
    if row is None:
        raise RequestError(400, "invalid_cursor")
    return row["position"]


def cursor_for(db, scope, feed, position):
    db.execute(
        "INSERT INTO cursors(token,scope_id,feed,position) VALUES(?,?,?,?) ON CONFLICT DO NOTHING",
        (secrets.token_urlsafe(24), scope, feed, position),
    )
    return db.execute(
        "SELECT token FROM cursors WHERE scope_id=? AND feed=? AND position=?",
        (scope, feed, position),
    ).fetchone()["token"]


def catalog_page(db, scope, kind, token, limit):
    position = cursor_position(db, scope, kind, token)
    rows = db.execute(
        """SELECT e.seq,e.body FROM events e JOIN resources r
           ON e.scope_id=r.scope_id AND e.kind=r.kind AND e.resource_id=r.resource_id
           WHERE e.scope_id=? AND e.kind=? AND e.seq>?
             AND (r.state IN ('available','archived') OR e.seq=r.last_event)
           ORDER BY e.seq LIMIT ?""",
        (scope, kind, position, limit + 1),
    ).fetchall()
    entries = rows[:limit]
    next_position = entries[-1]["seq"] if entries else position
    return message(
        "form_changes" if kind == "forms" else "dataset_changes",
        fromCursor=token,
        nextCursor=cursor_for(db, scope, kind, next_position),
        hasMore=len(rows) > limit,
        changes=[decode(row["body"]) for row in entries],
    )


def dataset_page(db, scope, dataset_id, version, token, limit):
    current = resource(db, scope, "datasets", dataset_id)
    if (
        current is None
        or current["state"] not in ("available", "archived")
        or version_body(db, scope, "datasets", dataset_id, version) is None
    ):
        raise RequestError(404, "dataset_unavailable")
    feed = canonical(["items", dataset_id, version])
    position = cursor_position(db, scope, feed, token)
    rows = db.execute(
        """SELECT position,body FROM dataset_items WHERE scope_id=? AND dataset_id=?
           AND version=? AND position>? ORDER BY position LIMIT ?""",
        (scope, dataset_id, version, position, limit + 1),
    ).fetchall()
    return message(
        "dataset_items",
        datasetId=dataset_id,
        version=version,
        fromCursor=token,
        nextCursor=(
            cursor_for(db, scope, feed, rows[limit - 1]["position"])
            if len(rows) > limit
            else None
        ),
        items=[decode(row["body"]) for row in rows[:limit]],
    )


def validate_memberships(db, scope, definition, data):
    for binding in definition.get("datasetBindings", []):
        dataset_id, version = binding["datasetId"], binding["version"]
        current = resource(db, scope, "datasets", dataset_id)
        if (
            current is None
            or current["state"] not in ("available", "archived")
            or version_body(db, scope, "datasets", dataset_id, version) is None
        ):
            return False
        value = pointer_value(data, binding["path"])
        if value is None:
            continue
        selections = [value] if binding["selection"] == "single" else value
        if not isinstance(selections, list) or any(
            not isinstance(item, str) for item in selections
        ):
            return False
        if len(selections) != len(set(selections)):
            return False
        for item in selections:
            if (
                db.execute(
                    "SELECT 1 FROM dataset_items WHERE scope_id=? AND dataset_id=? AND version=? AND item_id=?",
                    (scope, dataset_id, version, item),
                ).fetchone()
                is None
            ):
                return False
    return True


def rejected(item, code, explanation):
    return {
        "operationId": item["operationId"],
        "clientId": item["clientId"],
        "status": "rejected",
        "error": {"code": code, "message": explanation, "retryable": False},
    }


def accept_new(db, scope, item, definition):
    if item.get("attachmentIds"):
        return rejected(
            item,
            "attachment_unavailable",
            "Verified attachments are unavailable in this server release.",
        )
    if not validate_response(definition, item["data"]) or not validate_memberships(
        db, scope, definition, item["data"]
    ):
        return rejected(
            item,
            "invalid_response",
            "The response does not match the authorized form definition.",
        )
    if item.get("correction") is not None:
        receipt = review.accept_correction(db, scope, item)
        return (
            receipt
            if receipt is not None
            else rejected(
                item,
                "correction_conflict",
                "The correction is unavailable or no longer matches the current revision.",
            )
        )
    if db.execute(
        "SELECT 1 FROM submissions WHERE scope_id=? AND client_id=?",
        (scope, item["clientId"]),
    ).fetchone():
        return rejected(
            item,
            "record_conflict",
            "A new operation cannot replace an accepted record.",
        )
    submission_id = str(uuid.uuid4())
    db.execute(
        "INSERT INTO submissions(scope_id,client_id,submission_id,form_id,version,revision) VALUES(?,?,?,?,?,1)",
        (scope, item["clientId"], submission_id, item["formId"], item["formVersion"]),
    )
    return {
        "operationId": item["operationId"],
        "clientId": item["clientId"],
        "status": "accepted",
        "submissionId": submission_id,
        "revision": 1,
    }


def submit_one(db, scope, item):
    current = resource(db, scope, "forms", item["formId"])
    definition = version_body(db, scope, "forms", item["formId"], item["formVersion"])
    authorized = (
        current is not None
        and current["state"] in ("available", "archived")
        and definition is not None
    )
    payload = canonical(item)
    fingerprint = hashlib.sha256(payload.encode()).hexdigest()
    prior = db.execute(
        "SELECT fingerprint,receipt FROM operations WHERE scope_id=? AND operation_id=?",
        (scope, item["operationId"]),
    ).fetchone()
    if prior is not None:
        if not authorized:
            return rejected(
                item, "form_unavailable", "The form version is unavailable."
            )
        if prior["fingerprint"] != fingerprint:
            return rejected(
                item, "operation_conflict", "An operation ID cannot change its payload."
            )
        receipt = decode(prior["receipt"])
        return (
            {**receipt, "status": "already_accepted"}
            if receipt["status"] == "accepted"
            else receipt
        )
    receipt = (
        accept_new(db, scope, item, definition)
        if authorized
        else rejected(item, "form_unavailable", "The form version is unavailable.")
    )
    db.execute(
        "INSERT INTO operations(scope_id,operation_id,client_id,fingerprint,body,receipt) VALUES(?,?,?,?,?,?)",
        (
            scope,
            item["operationId"],
            item["clientId"],
            fingerprint,
            payload if receipt["status"] == "accepted" else None,
            canonical(receipt),
        ),
    )
    return receipt


def submit_batch(db, scope, batch):
    validate_wire(batch, "submission_batch")
    items = batch["submissions"]
    if any(
        len({item[key] for item in items}) != len(items)
        for key in ("operationId", "clientId")
    ):
        raise RequestError(400, "duplicate_batch_identity")
    return message(
        "submission_receipts", results=[submit_one(db, scope, item) for item in items]
    )


def list_submissions(db, scope, limit):
    rows = db.execute(
        "SELECT receipt,body FROM operations WHERE scope_id=? AND body IS NOT NULL ORDER BY rowid DESC LIMIT ?",
        (scope, limit),
    ).fetchall()
    return [
        {"receipt": decode(row["receipt"]), "submission": decode(row["body"])}
        for row in rows
    ]
