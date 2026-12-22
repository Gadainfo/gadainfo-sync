"""Loopback-only HTTP reference for the public synchronization contract."""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import sqlite3
from urllib.parse import parse_qs, urlsplit

from . import store, review
from .protocol import RequestError, canonical, decode

MAX_BODY = 16 * 1024 * 1024


def one(query, key, default=None):
    values = query.get(key)
    if values is None:
        return default
    if len(values) != 1:
        raise RequestError(400, "invalid_query")
    return values[0]


def integer(query, key, minimum, maximum, default=None):
    value = one(query, key, default)
    try:
        number = int(value)
    except (ValueError, TypeError):
        raise RequestError(400, "invalid_query") from None
    if not minimum <= number <= maximum:
        raise RequestError(400, "invalid_query")
    return number


class ReferenceHandler(BaseHTTPRequestHandler):
    # Avoid recording authentication, queries and submitted data in access logs.
    def log_message(self, *_):
        pass

    def setup(self):
        super().setup()
        self.connection.settimeout(10)

    def respond(self, status, data):
        body = canonical(data).encode()
        if len(body) > MAX_BODY:
            status, body = 413, b'{"error":"response_too_large"}'
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def read_json(self):
        if self.headers.get_content_type() != "application/json":
            raise RequestError(415, "unsupported_content_type")
        if (
            self.headers.get("Transfer-Encoding")
            or len(self.headers.get_all("Content-Length", [])) != 1
        ):
            raise RequestError(400, "invalid_content_length")
        try:
            length = int(self.headers["Content-Length"])
        except ValueError:
            raise RequestError(400, "invalid_content_length") from None
        if length < 1 or length > MAX_BODY:
            raise RequestError(413, "request_too_large")
        body = self.rfile.read(length)
        if len(body) != length:
            raise RequestError(400, "incomplete_request")
        return decode(body)

    def do_GET(self):
        self.dispatch()

    def do_POST(self):
        self.dispatch()

    def do_PUT(self):
        self.dispatch()

    def dispatch(self):
        try:
            # Read bounded request bodies before acquiring the transaction lock.
            parsed = urlsplit(self.path)
            query = parse_qs(parsed.query, keep_blank_values=True, max_num_fields=8)
            body = (
                self.read_json()
                if self.command == "POST"
                and parsed.path
                in ("/sync/v1/submissions", "/sync/v1/commands/receipts")
                else None
            )
            with store.transaction(self.server.database) as db:
                scope = store.authenticate(db, self.headers.get("Authorization"))
                result = self.route(db, scope, parsed.path, query, body)
            # Receipts only leave the server after the transaction has committed.
            self.respond(200, result)
        except RequestError as error:
            self.respond(error.status, {"error": error.code})
        except (ValueError, RecursionError):
            self.respond(400, {"error": "invalid_request"})
        except sqlite3.Error:
            self.respond(503, {"error": "storage_unavailable"})
        except (ConnectionError, TimeoutError):
            # Network peer disconnected; committed operations remain durable.
            pass

    def route(self, db, scope, path, query, body):
        if self.command == "GET" and path in ("/sync/v1/forms", "/sync/v1/datasets"):
            if set(query) - {"cursor", "limit"}:
                raise RequestError(400, "invalid_query")
            limit = integer(query, "limit", 1, 500, "100")
            return store.catalog_page(
                db, scope, path.split("/")[-1], one(query, "cursor"), limit
            )
        if self.command == "GET" and path == "/sync/v1/datasets/items":
            if set(query) - {"datasetId", "version", "cursor", "limit"}:
                raise RequestError(400, "invalid_query")
            dataset_id = one(query, "datasetId")
            if not dataset_id or len(dataset_id) > 256:
                raise RequestError(400, "invalid_query")
            return store.dataset_page(
                db,
                scope,
                dataset_id,
                integer(query, "version", 1, 2147483647),
                one(query, "cursor"),
                integer(query, "limit", 1, 500, "100"),
            )
        if self.command == "POST" and path == "/sync/v1/submissions":
            if query:
                raise RequestError(400, "invalid_query")
            return store.submit_batch(db, scope, body)
        if self.command == "GET" and path == "/sync/v1/commands":
            if set(query) - {"limit"}:
                raise RequestError(400, "invalid_query")
            return review.download(db, scope, integer(query, "limit", 1, 500, "100"))
        if self.command == "POST" and path == "/sync/v1/commands/receipts":
            if query:
                raise RequestError(400, "invalid_query")
            return review.acknowledge(db, scope, body)
        if path.startswith("/sync/v1/attachments"):
            raise RequestError(501, "capability_unavailable")
        raise RequestError(404, "route_unavailable")


class ReferenceServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, database, port=8108):
        store.initialize(database)
        self.database = database
        super().__init__(("127.0.0.1", port), ReferenceHandler)
