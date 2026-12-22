"""Check the public protocol examples with an independent JSON Schema validator."""
import copy
import json
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker

ROOT = Path(__file__).resolve().parents[1] / "protocol" / "v1"
schema = json.loads((ROOT / "sync.schema.json").read_text())
Draft202012Validator.check_schema(schema)
validator = Draft202012Validator(schema, format_checker=FormatChecker())
examples = {
    path.stem: json.loads(path.read_text())
    for path in sorted((ROOT / "examples").glob("*.json"))
}
for name, message in examples.items():
    validator.validate(message)
    print(f"Valid protocol example: {name}")

form_schema = examples["form-definition"]["dataSchema"]
Draft202012Validator.check_schema(form_schema)
response_validator = Draft202012Validator(form_schema, format_checker=FormatChecker())
for batch in ("submission-batch", "correction-batch", "submission-with-attachments"):
    for submission in examples[batch]["submissions"]:
        response_validator.validate(submission["data"])


for path in sorted((ROOT / "invalid-examples").glob("*.json")):
    document = json.loads(path.read_text())
    if validator.is_valid(document):
        raise AssertionError(f"Invalid shared fixture {path.name} passed validation")
    print(f"Rejected protocol example: {path.stem}")


def invalid(name, mutate):
    document = copy.deepcopy(examples[name])
    mutate(document)
    if validator.is_valid(document):
        raise AssertionError(f"Invalid {name} fixture passed validation")


invalid("form-definition", lambda doc: doc["dataSchema"].update({"$schema": "invalid"}))
invalid("submission-batch", lambda doc: doc.update({"protocolVersion": "2.0"}))
invalid("submission-batch", lambda doc: doc["submissions"][0].pop("operationId"))
invalid("submission-batch", lambda doc: doc["submissions"][0].update({"collectedAt": "2026-02-30T09:00:00Z"}))
invalid("submission-receipts", lambda doc: doc["results"][1].pop("submissionId"))
invalid("command-batch", lambda doc: doc["commands"][0].update({"reason": "   "}))
invalid("command-batch", lambda doc: doc["commands"][0].update({"fields": ["not-a-pointer"]}))
invalid("command-batch", lambda doc: doc["commands"][1].update({"action": "execute"}))
invalid("command-receipts", lambda doc: doc["results"][1].pop("code"))
invalid("correction-batch", lambda doc: doc["submissions"][0]["correction"].pop("baseRevision"))
assert not response_validator.is_valid({"employeeId": "DEMO-001", "attendance": "unknown"})
print("Negative protocol and response-schema checks passed.")
