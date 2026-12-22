"""Protocol conformance checks through real loopback HTTP and durable SQLite."""

import copy
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import tempfile
import threading
import unittest
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from . import store, review
from .protocol import PROTOCOL, RequestError, message, validate_wire
from .server import ReferenceServer


def fixture(name):
    return json.loads((PROTOCOL / "examples" / f"{name}.json").read_text())


class ReferenceServerTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.database = Path(self.directory.name) / "reference.sqlite"
        store.initialize(self.database)
        with store.transaction(self.database) as db:
            self.scope, self.token = store.enroll(
                db, "fictional-a", "collector", "device"
            )
            self.other, self.other_token = store.enroll(
                db, "fictional-b", "collector", "device"
            )
            store.publish_form(db, self.scope, fixture("form-definition"))
        self.start()

    def start(self):
        self.server = ReferenceServer(self.database, 0)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.root = f"http://127.0.0.1:{self.server.server_port}/sync/v1"

    def stop(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()

    def tearDown(self):
        self.stop()
        self.directory.cleanup()

    def request(self, route, query=None, body=None, token=None):
        actual_token = self.token if token is None else token
        url = self.root + route + ("?" + urlencode(query) if query else "")
        headers = {"Authorization": f"Bearer {actual_token}"}
        data = None
        if body is not None:
            data = json.dumps(body).encode()
            headers["Content-Type"] = "application/json"
        request = Request(url, headers=headers, data=data)
        try:
            with urlopen(request, timeout=5) as response:
                return response.status, json.loads(response.read())
        except HTTPError as error:
            with error:
                return error.code, json.loads(error.read())

    def publish(self, definition, scope=None):
        with store.transaction(self.database) as db:
            store.publish_form(db, self.scope if scope is None else scope, definition)

    def test_catalog_paged_restart_scoped_and_feed_bound_cursors(self):
        second = copy.deepcopy(fixture("form-definition"))
        second.update(version=2, title="Fictional revision 2")
        self.publish(second)
        status, page = self.request("/forms", {"limit": 1})
        self.assertEqual(status, 200)
        validate_wire(page, "form_changes")
        self.assertTrue(page["hasMore"])
        self.assertEqual(page["changes"][0]["definition"]["version"], 1)
        cursor = page["nextCursor"]
        self.stop()
        self.start()
        status, page = self.request("/forms", {"limit": 1, "cursor": cursor})
        self.assertEqual(status, 200)
        self.assertEqual(page["changes"][0]["definition"]["version"], 2)
        self.assertFalse(page["hasMore"])
        final = page["nextCursor"]
        self.assertEqual(
            self.request("/forms", {"cursor": final})[1]["nextCursor"], final
        )
        self.assertEqual(
            self.request("/forms", {"cursor": cursor}, token=self.other_token)[0], 400
        )
        self.assertEqual(self.request("/datasets", {"cursor": cursor})[0], 400)
        self.assertEqual(
            self.request("/forms", token=self.other_token)[1]["changes"], []
        )

    def test_revocation_suppresses_previously_published_definition(self):
        original = fixture("form-definition")
        with store.transaction(self.database) as db:
            store.set_availability(
                db, self.scope, "forms", original["formId"], "revoked"
            )
        status, page = self.request("/forms")
        self.assertEqual(status, 200)
        self.assertEqual(
            page["changes"], [{"formId": original["formId"], "availability": "revoked"}]
        )
        denied = self.request("/submissions", body=fixture("submission-batch"))[1]
        self.assertTrue(
            all(
                item["error"]["code"] == "form_unavailable"
                for item in denied["results"]
            )
        )
        self.publish(original)
        updates = self.request("/forms", {"cursor": page["nextCursor"]})[1]
        self.assertEqual(updates["changes"][0]["definition"], original)

    def test_immutable_form_and_dataset_versions(self):
        changed = fixture("form-definition")
        changed["title"] = "Changed same version"
        with self.assertRaises(RequestError):
            self.publish(changed)
        self.assertEqual(
            self.request("/forms")[1]["changes"][0]["definition"],
            fixture("form-definition"),
        )
        manifest = fixture("dataset-changes")["changes"][0]["manifest"]
        items = fixture("dataset-items")["items"]
        with store.transaction(self.database) as db:
            store.publish_dataset(db, self.scope, manifest, items)
        changed_items = copy.deepcopy(items)
        changed_items[0]["label"] = "Conflicting value"
        with self.assertRaises(RequestError):
            with store.transaction(self.database) as db:
                store.publish_dataset(db, self.scope, manifest, changed_items)
        self.assertEqual(
            self.request(
                "/datasets/items",
                {
                    "datasetId": manifest["datasetId"],
                    "version": 1,
                },
            )[1]["items"],
            items,
        )

    def test_reference_dataset_pagination_and_membership(self):
        manifest = fixture("dataset-changes")["changes"][0]["manifest"]
        items = fixture("dataset-items")["items"]
        bound = fixture("dataset-bound-form")
        with store.transaction(self.database) as db:
            store.publish_dataset(db, self.scope, manifest, items)
            store.publish_form(db, self.scope, bound)
        query = {"datasetId": manifest["datasetId"], "version": 1, "limit": 1}
        status, first = self.request("/datasets/items", query)
        self.assertEqual(status, 200)
        validate_wire(first, "dataset_items")
        self.assertEqual(first["items"], items[:1])
        status, second = self.request(
            "/datasets/items", {**query, "cursor": first["nextCursor"]}
        )
        self.assertEqual(status, 200)
        self.assertEqual(second["items"], items[1:])
        self.assertIsNone(second["nextCursor"])
        self.assertEqual(
            self.request("/datasets/items", query, token=self.other_token)[0], 404
        )
        records = fixture("submission-batch")["submissions"]
        for item in records:
            item["formId"] = bound["formId"]
        records[1]["data"]["employeeId"] = "unknown"
        status, receipts = self.request(
            "/submissions", body=message("submission_batch", submissions=records)
        )
        self.assertEqual(status, 200)
        self.assertEqual(receipts["results"][0]["status"], "accepted")
        self.assertEqual(receipts["results"][1]["error"]["code"], "invalid_response")

    def test_durable_replay_conflicting_operations_and_partial_rejection(self):
        batch = fixture("submission-batch")
        batch["submissions"][1]["data"]["attendance"] = "invalid"
        status, result = self.request("/submissions", body=batch)
        self.assertEqual(status, 200)
        validate_wire(result, "submission_receipts")
        accepted, rejected = result["results"]
        self.assertEqual(accepted["status"], "accepted")
        self.assertEqual(rejected["status"], "rejected")
        self.stop()
        self.start()
        replay = self.request("/submissions", body=batch)[1]["results"]
        self.assertEqual(replay, [{**accepted, "status": "already_accepted"}, rejected])
        modified = copy.deepcopy(batch)
        modified["submissions"][0]["data"]["attendance"] = "absent"
        modified["submissions"][1]["data"]["attendance"] = "present"
        conflicted = self.request("/submissions", body=modified)[1]["results"]
        self.assertTrue(
            all(item["error"]["code"] == "operation_conflict" for item in conflicted)
        )
        with store.transaction(self.database) as db:
            self.assertEqual(len(store.list_submissions(db, self.scope, 10)), 1)

    def test_duplicate_batch_and_concurrent_replay(self):
        batch = fixture("submission-batch")
        malformed = copy.deepcopy(batch)
        malformed["submissions"][1]["operationId"] = malformed["submissions"][0][
            "operationId"
        ]
        self.assertEqual(self.request("/submissions", body=malformed)[0], 400)
        with ThreadPoolExecutor(max_workers=2) as workers:
            replies = list(
                workers.map(
                    lambda _: self.request("/submissions", body=batch), range(2)
                )
            )
        first, second = [body["results"] for _, body in replies]
        for a, b in zip(first, second):
            self.assertEqual(a["submissionId"], b["submissionId"])
            self.assertCountEqual(
                [a["status"], b["status"]], ["accepted", "already_accepted"]
            )

    def test_scope_and_credential_enforcement(self):
        self.assertEqual(self.request("/forms", token="invalid")[0], 401)
        batch = fixture("submission-batch")
        self.assertEqual(
            self.request("/submissions", body=batch, token=self.other_token)[1][
                "results"
            ][0]["error"]["code"],
            "form_unavailable",
        )
        self.assertEqual(
            self.request("/submissions", body=batch)[1]["results"][0]["status"],
            "accepted",
        )
        with store.transaction(self.database) as db:
            store.revoke(db, self.scope)
        self.assertEqual(self.request("/forms")[0], 401)
        self.assertEqual(self.request("/submissions", body=batch)[0], 401)
        self.assertEqual(self.request("/forms", token=self.other_token)[0], 200)

    def test_expiry_and_token_rotation_preserve_scope(self):
        with store.transaction(self.database) as db:
            db.execute(
                "UPDATE credentials SET expires=0 WHERE scope_id=?", (self.scope,)
            )
            same_scope, fresh_token = store.enroll(
                db, "fictional-a", "collector", "device"
            )
        self.assertEqual(same_scope, self.scope)
        self.assertEqual(self.request("/forms")[0], 401)
        self.assertEqual(
            self.request("/forms", token=fresh_token)[1]["changes"][0]["definition"],
            fixture("form-definition"),
        )

    def test_remote_refs_are_never_resolved_over_network(self):
        definition = fixture("form-definition")
        definition["version"] = 2
        definition["dataSchema"] = {
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "type": "object",
            "$ref": "http://127.0.0.1:1/never-fetch",
        }
        self.publish(definition)
        batch = fixture("submission-batch")
        batch["submissions"][0]["formVersion"] = 2
        status, result = self.request("/submissions", body=batch)
        self.assertEqual(status, 200)
        self.assertEqual(result["results"][0]["error"]["code"], "invalid_response")

    def test_review_command_replay_acknowledgement_and_correction_revision(self):
        batch = fixture("submission-batch")
        original = batch["submissions"][0]
        accepted = self.request("/submissions", body=batch)[1]["results"][0]
        with store.transaction(self.database) as db:
            command = review.issue(
                db,
                self.scope,
                original["clientId"],
                "return_to_draft",
                "Review fictional status",
                ["/attendance"],
            )
            with self.assertRaises(RequestError):
                review.issue(db, self.scope, original["clientId"], "delete_submission")
        self.assertEqual(
            self.request("/commands", token=self.other_token)[1]["commands"], []
        )
        self.assertEqual(self.request("/commands")[1]["commands"], [command])
        self.assertEqual(command["snapshot"]["data"], original["data"])
        deferred = {
            "commandId": command["commandId"],
            "status": "deferred",
            "code": "local_work_pending",
        }
        applied = {"commandId": command["commandId"], "status": "applied"}

        def acknowledge(receipt, token=None):
            return self.request(
                "/commands/receipts",
                body=message("command_receipts", results=[receipt]),
                token=token,
            )[1]["results"]

        self.assertEqual(acknowledge(deferred, self.other_token), [])
        self.assertEqual(acknowledge(deferred), [deferred])
        self.stop()
        self.start()
        self.assertEqual(self.request("/commands")[1]["commands"], [command])
        self.assertEqual(acknowledge(applied), [applied])
        self.assertEqual(acknowledge(deferred), [deferred])
        self.assertEqual(self.request("/commands")[1]["commands"], [])
        changed = fixture("correction-batch")["submissions"][0]
        changed["correction"]["commandId"] = command["commandId"]
        correction = message("submission_batch", submissions=[changed])
        receipt = self.request("/submissions", body=correction)[1]["results"][0]
        self.assertEqual(receipt["submissionId"], accepted["submissionId"])
        self.assertEqual(receipt["revision"], 2)
        self.assertEqual(
            self.request("/submissions", body=correction)[1]["results"][0],
            {**receipt, "status": "already_accepted"},
        )
        stale = copy.deepcopy(changed)
        stale["operationId"] = "00000099-1111-4111-8111-000000000099"
        result = self.request(
            "/submissions", body=message("submission_batch", submissions=[stale])
        )[1]["results"][0]
        self.assertEqual(result["error"]["code"], "correction_conflict")
        with store.transaction(self.database) as db:
            history = store.list_submissions(db, self.scope, 10)
            self.assertEqual(
                [
                    r["receipt"]["revision"]
                    for r in history
                    if r["submission"]["clientId"] == original["clientId"]
                ],
                [2, 1],
            )
            states = review.list_commands(db, self.scope, 10)
            self.assertEqual(states[0]["state"], "applied")
            self.assertEqual(states[0]["correctionOperationId"], changed["operationId"])
            delete = review.issue(
                db, self.scope, original["clientId"], "delete_submission"
            )
        self.assertEqual(delete["expectedRevision"], 2)
        self.assertEqual(self.request("/commands")[1]["commands"], [delete])
        deleted = {"commandId": delete["commandId"], "status": "applied"}
        self.assertEqual(acknowledge(deleted), [deleted])
        with store.transaction(self.database) as db:
            self.assertEqual(len(store.list_submissions(db, self.scope, 10)), 3)

    def test_correction_requires_delivered_authorization_and_preserves_historical_version(
        self,
    ):
        original = fixture("submission-batch")["submissions"][0]
        self.request(
            "/submissions", body=message("submission_batch", submissions=[original])
        )
        with store.transaction(self.database) as db:
            command = review.issue(
                db, self.scope, original["clientId"], "return_to_draft", "Review"
            )
        correction = fixture("correction-batch")["submissions"][0]
        correction["correction"]["commandId"] = command["commandId"]
        early = self.request(
            "/submissions", body=message("submission_batch", submissions=[correction])
        )[1]["results"][0]
        self.assertEqual(early["error"]["code"], "correction_conflict")
        self.request("/commands")
        new_form = fixture("form-definition")
        new_form["version"] = 2
        self.publish(new_form)
        incorrect_version = copy.deepcopy(correction)
        incorrect_version.update(
            operationId="00000097-1111-4111-8111-000000000097", formVersion=2
        )
        result = self.request(
            "/submissions",
            body=message("submission_batch", submissions=[incorrect_version]),
        )[1]["results"][0]
        self.assertEqual(result["error"]["code"], "correction_conflict")
        correction["operationId"] = "00000098-1111-4111-8111-000000000098"
        result = self.request(
            "/submissions", body=message("submission_batch", submissions=[correction])
        )[1]["results"][0]
        self.assertEqual(result["revision"], 2)

    def test_version_one_database_upgrade_preserves_accepted_records(self):
        legacy = Path(self.directory.name) / "legacy.sqlite"
        db = store.connect(legacy)
        try:
            db.executescript(store.SCHEMA)
        finally:
            db.close()
        with store.transaction(legacy) as db:
            scope, _ = store.enroll(db, "legacy", "collector", "device")
            store.publish_form(db, scope, fixture("form-definition"))
            accepted = store.submit_batch(db, scope, fixture("submission-batch"))[
                "results"
            ][0]
        store.initialize(legacy)
        with store.transaction(legacy) as db:
            self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], 2)
            self.assertEqual(
                store.submit_batch(db, scope, fixture("submission-batch"))["results"][
                    0
                ],
                {**accepted, "status": "already_accepted"},
            )
            command = review.issue(db, scope, accepted["clientId"], "delete_submission")
            self.assertEqual(command["submissionId"], accepted["submissionId"])

    def test_unsupported_optional_capabilities_fail_closed(self):
        self.assertEqual(self.request("/commands")[0], 200)
        self.assertEqual(self.request("/attachments/placeholder")[0], 501)
        batch = fixture("submission-with-attachments")
        self.assertEqual(
            self.request("/submissions", body=batch)[1]["results"][0]["error"]["code"],
            "attachment_unavailable",
        )


if __name__ == "__main__":
    unittest.main()
