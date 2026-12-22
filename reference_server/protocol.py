"""Validate public wire messages and self-contained response schemas."""

import json
import math
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker
from jsonschema.exceptions import SchemaError
from referencing import Registry
from referencing.exceptions import Unresolvable

PROTOCOL = Path(__file__).resolve().parents[1] / "protocol" / "v1"
SCHEMA = json.loads((PROTOCOL / "sync.schema.json").read_text())
FORMAT_CHECKER = FormatChecker()
WIRE = Draft202012Validator(SCHEMA, format_checker=FORMAT_CHECKER, registry=Registry())


class RequestError(Exception):
    def __init__(self, status, code):
        super().__init__(code)
        self.status = status
        self.code = code


def canonical(value):
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False
    )


def reject_constant(_):
    raise ValueError("Nonfinite JSON number")


def finite_float(value):
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("Nonfinite JSON number")
    return number


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate JSON key")
        result[key] = value
    return result


def decode(value):
    try:
        return json.loads(
            value,
            parse_constant=reject_constant,
            parse_float=finite_float,
            object_pairs_hook=unique_object,
        )
    except (ValueError, RecursionError, UnicodeError):
        raise RequestError(400, "invalid_json") from None


def message(kind, **fields):
    return {"type": kind, "protocolVersion": "1.0", **fields}


def validate_wire(value, kind):
    try:
        valid = (
            isinstance(value, dict)
            and value.get("type") == kind
            and WIRE.is_valid(value)
        )
    except (ValueError, RecursionError):
        valid = False
    if not valid:
        raise RequestError(400, "invalid_message")


def validate_definition(definition):
    validate_wire(definition, "form_definition")
    paths = [binding["path"] for binding in definition.get("datasetBindings", [])]
    if len(paths) != len(set(paths)):
        raise RequestError(400, "duplicate_dataset_binding")
    try:
        Draft202012Validator.check_schema(definition["dataSchema"])
    except (SchemaError, RecursionError):
        raise RequestError(400, "invalid_response_schema") from None


def validate_response(definition, data):
    # Explicit empty registry disables remote schema fetching. In-document
    # references still resolve, including self-contained recursive schemas.
    try:
        return Draft202012Validator(
            definition["dataSchema"], format_checker=FORMAT_CHECKER, registry=Registry()
        ).is_valid(data)
    except (Unresolvable, RecursionError, ValueError):
        return False


def pointer_value(data, path):
    value = data
    for token in path[1:].split("/"):
        key = token.replace("~1", "/").replace("~0", "~")
        if isinstance(value, dict):
            value = value.get(key)
        elif (
            isinstance(value, list)
            and key.isascii()
            and key.isdecimal()
            and (key == "0" or not key.startswith("0"))
        ):
            if len(key) > 10 or int(key) >= len(value):
                return None
            value = value[int(key)]
        else:
            return None
    return value
