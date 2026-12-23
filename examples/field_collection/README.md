# Field collection example

A small Flutter application for inspecting fictional water points. It downloads a versioned JSON Schema from the independent reference server, collects text and single-choice values, saves data in encrypted SQLite through the SDK, and displays confirmed submission receipts and review requests.

The SDK integration lives in [field_session.dart](lib/field_session.dart), while [main.dart](lib/main.dart) contains the application entry point and schema-driven UI. The example runs against the included [Python/SQLite reference API](../../reference_server/README.md). It requires no hosted service or GadaInfo account.

## Quickstart

Use Flutter 3.47 or newer, Python 3.10+, and a configured Android or Linux Flutter toolchain. Linux requires a running secret-service provider and the native dependencies of `flutter_secure_storage`. Run these commands at the repository root:

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r tools/requirements.txt

DEMO_DIR="$(mktemp -d)"
python -m reference_server --database "$DEMO_DIR/server.sqlite" enroll \
  --organization fictional-org --principal collector --installation demo-device \
  > "$DEMO_DIR/enrollment.json"
python -m reference_server --database "$DEMO_DIR/server.sqlite" publish-form \
  --scope 1 examples/field_collection/fixtures/water-point.json
python -m reference_server --database "$DEMO_DIR/server.sqlite" serve --port 8108
```

Keep the server running and retain the temporary directory path. From a second terminal, activate the same Python environment and set `DEMO_DIR` to that path. Run the example with the generated, disposable credential.

```sh
DEMO_TOKEN="$(python -c 'import json,sys; print(json.load(open(sys.argv[1]))["accessToken"])' "$DEMO_DIR/enrollment.json")"
cd examples/field_collection
flutter pub get
flutter run -d linux --dart-define="DEMO_TOKEN=$DEMO_TOKEN"
```

For Android, connect an emulator or development device, run `adb reverse tcp:8108 tcp:8108`, then substitute its device ID for `linux` in the command. The debug runner allows local HTTP. The example transport permits insecure HTTP only at literal loopback addresses. Tokens passed through build-time definitions are suitable only for this fictional, disposable development example. Real host applications should use a runtime authenticated session and securely manage credentials.

## Try the complete workflow

1. Select **Sync now** to download the form. Enable **Offline mode**, open **Collect**, enter a fictional site identifier such as WP-014, select a condition, and save to the outbox.
2. Open **Records** and observe the pending record. Restarting the app retains it in the bound encrypted store.
3. Disable offline mode and select **Sync now**. The record shows the accepted receipt and revision number from the server.
4. From the repository root in the administrative terminal, inspect the reference server's accepted submissions:

   ```sh
   python -m reference_server --database "$DEMO_DIR/server.sqlite" submissions --scope 1
   ```

   Set `CLIENT_ID` to the record's `clientId` from the returned JSON and issue a review:

   ```sh
   CLIENT_ID="paste-the-client-id-here"
   python -m reference_server --database "$DEMO_DIR/server.sqlite" issue-command \
     --scope 1 return_to_draft --client-id "$CLIENT_ID" \
     --reason "Please confirm whether the pump is still usable." --field /condition
   ```

5. Synchronize again, open the returned draft, edit the condition and queue the correction. The next sync confirms revision 2 for the same logical submission.

The `uiSchema.order` array in the fictional form controls the display order for this example renderer. The SDK consumes the schema and verifies the payload and the server independently validates it. The app illustrates string and single-choice fields with a single form, manual sync, and single-installation review. It is a starting point for developers building their own UI.

The example uses an isolated SDK store scoped to the configured local endpoint and fictional installation. To repeat the complete journey with a new disposable server database, clear this example app's local storage and secure credentials through the development platform, or start it against a different local port using `DEMO_ENDPOINT`. Only use these reset procedures with disposable fictional data.

## Verify and regenerate screenshots

From this directory, with Python dependencies available and an installed Flutter toolchain:

```sh
flutter pub get
flutter analyze --no-pub --fatal-infos
flutter test --no-pub
flutter test --no-pub --dart-define=CAPTURE_SCREENSHOTS=true
```

The widget test starts the included reference API in a temporary directory, publishes the form, shuts down the server during collection, reopens the encrypted device store, obtains a real HTTP receipt, issues a review and resubmits a correction. It verifies the same server submission ID, revision 2, and both retained server revisions. Set `FLUTTER_ROOT` to the Flutter SDK directory if it is absent. The screenshot command uses the Flutter SDK's cached fonts and writes mobile-sized captures to [docs/screenshots](../../docs/screenshots). These are actual Flutter widget-test captures using fictional records and the independent API. Android and Linux runners are included for developer use; physical-device and native desktop UI validation remain open.

[Initial accepted receipt](../../docs/screenshots/03-accepted-receipt.png) · [Corrected receipt](../../docs/screenshots/05-correction-accepted.png)
