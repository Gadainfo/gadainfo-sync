"""Provision and operate the fictional-data reference server from a terminal."""

import argparse
import json
from pathlib import Path

from . import store, review
from .protocol import RequestError, decode
from .server import ReferenceServer


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, required=True)
    actions = parser.add_subparsers(dest="action", required=True)

    serve = actions.add_parser("serve")
    serve.add_argument("--port", type=int, default=8108)

    enroll = actions.add_parser("enroll")
    enroll.add_argument("--organization", required=True)
    enroll.add_argument("--principal", required=True)
    enroll.add_argument("--installation", required=True)
    enroll.add_argument("--ttl-seconds", type=int, default=86400)

    for action in (
        "publish-form",
        "publish-dataset",
        "availability",
        "revoke",
        "submissions",
        "issue-command",
        "commands",
    ):
        child = actions.add_parser(action)
        child.add_argument("--scope", required=True, type=int)
        if action == "publish-form":
            child.add_argument("definition", type=Path)
        if action == "publish-dataset":
            child.add_argument("manifest", type=Path)
            child.add_argument("items", type=Path)
        if action == "availability":
            child.add_argument("kind", choices=["forms", "datasets"])
            child.add_argument("resource")
            child.add_argument("state", choices=["archived", "revoked", "deleted"])
        if action == "issue-command":
            child.add_argument(
                "review_action", choices=["return_to_draft", "delete_submission"]
            )
            child.add_argument("--client-id", required=True)
            child.add_argument("--reason")
            child.add_argument("--field", action="append")
            child.add_argument("--due-at")
        if action in ("submissions", "commands"):
            child.add_argument(
                "--limit", type=int, choices=range(1, 501), default=100, metavar="1-500"
            )

    args = parser.parse_args()
    try:
        if args.action == "serve":
            with ReferenceServer(args.database, args.port) as server:
                print(
                    f"Reference server listening on http://127.0.0.1:{server.server_port}",
                    flush=True,
                )
                server.serve_forever()
            return
        store.initialize(args.database)
        with store.transaction(args.database) as db:
            if args.action == "enroll":
                scope, token = store.enroll(
                    db,
                    args.organization,
                    args.principal,
                    args.installation,
                    args.ttl_seconds,
                )
                result = {"scopeId": scope, "accessToken": token}
            else:
                if (
                    db.execute(
                        "SELECT 1 FROM scopes WHERE id=?", (args.scope,)
                    ).fetchone()
                    is None
                ):
                    raise RequestError(404, "scope_unavailable")
                if args.action == "publish-form":
                    store.publish_form(
                        db, args.scope, decode(args.definition.read_bytes())
                    )
                elif args.action == "publish-dataset":
                    store.publish_dataset(
                        db,
                        args.scope,
                        decode(args.manifest.read_bytes()),
                        decode(args.items.read_bytes()),
                    )
                elif args.action == "availability":
                    store.set_availability(
                        db, args.scope, args.kind, args.resource, args.state
                    )
                elif args.action == "revoke":
                    store.revoke(db, args.scope)
                if args.action == "submissions":
                    result = store.list_submissions(db, args.scope, args.limit)
                elif args.action == "commands":
                    result = review.list_commands(db, args.scope, args.limit)
                elif args.action == "issue-command":
                    result = review.issue(
                        db,
                        args.scope,
                        args.client_id,
                        args.review_action,
                        args.reason,
                        args.field,
                        args.due_at,
                    )
                else:
                    result = {"status": "ok"}
        print(json.dumps(result, indent=2))
    except RequestError as error:
        parser.exit(1, f"{error.code}\n")
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
