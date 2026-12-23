import 'package:flutter/material.dart';
import 'package:gada_sync_flutter/gada_sync_flutter.dart';
import 'field_session.dart';

const _ink = Color(0xff172b30);
const _green = Color(0xff126c59);
const _background = Color(0xfff7faf8);

Future<void> main() async {
  WidgetsFlutterBinding.ensureInitialized();
  const token = String.fromEnvironment('DEMO_TOKEN');
  const endpoint = String.fromEnvironment(
    'DEMO_ENDPOINT',
    defaultValue: 'http://127.0.0.1:8108',
  );
  if (token.isEmpty) {
    runApp(
      const MaterialApp(
        home: Scaffold(
          body: Center(
            child: Text('Set DEMO_TOKEN as described in the example README.'),
          ),
        ),
      ),
    );
    return;
  }
  final scope = SyncScope(
    backendId: endpoint,
    organizationId: 'fictional-org',
    principalId: 'collector',
    installationId: 'demo-device',
  );
  final store = await openFlutterSyncStore(scope: scope);
  final session = FieldSession(
    store: store,
    endpoint: Uri.parse(endpoint),
    token: token,
  );
  await session.reload();
  runApp(FieldCollectionApp(session: session));
}

class FieldCollectionApp extends StatelessWidget {
  const FieldCollectionApp({super.key, required this.session});
  final FieldSession session;

  @override
  Widget build(BuildContext context) => MaterialApp(
    debugShowCheckedModeBanner: false,
    theme: ThemeData(
      useMaterial3: true,
      fontFamily: 'Roboto',
      scaffoldBackgroundColor: _background,
      colorScheme: ColorScheme.fromSeed(
        seedColor: _green,
        surface: Colors.white,
      ),
      appBarTheme: const AppBarTheme(
        backgroundColor: _background,
        foregroundColor: _ink,
      ),
      inputDecorationTheme: InputDecorationTheme(
        filled: true,
        fillColor: Colors.white,
        border: OutlineInputBorder(
          borderRadius: BorderRadius.circular(12),
          borderSide: const BorderSide(color: Color(0xffd7e3dd)),
        ),
        enabledBorder: OutlineInputBorder(
          borderRadius: BorderRadius.circular(12),
          borderSide: const BorderSide(color: Color(0xffd7e3dd)),
        ),
      ),
    ),
    home: FieldHome(session: session),
  );
}

class FieldHome extends StatefulWidget {
  const FieldHome({super.key, required this.session});
  final FieldSession session;
  @override
  State<FieldHome> createState() => _FieldHomeState();
}

class _FieldHomeState extends State<FieldHome> {
  FieldSession get session => widget.session;
  bool collecting = false;
  bool showRecords = false;
  SubmissionDraft? editing;

  @override
  Widget build(BuildContext context) => ListenableBuilder(
    listenable: session,
    builder: (context, _) => Scaffold(
      appBar: AppBar(
        title: const Text(
          'Field collection',
          style: TextStyle(fontWeight: FontWeight.w600, letterSpacing: -0.6),
        ),
        actions: [
          Padding(
            padding: const EdgeInsets.only(right: 16),
            child: _Tag(
              text: session.offline ? 'Offline' : 'Online mode',
              color: session.offline ? const Color(0xff9b5a19) : _green,
            ),
          ),
        ],
      ),
      body: SafeArea(
        child: ListView(
          key: ValueKey(
            collecting
                ? editing?.operationId ?? 'new'
                : showRecords
                ? 'records'
                : 'overview',
          ),
          padding: const EdgeInsets.fromLTRB(20, 8, 20, 24),
          children: [
            if (session.error != null) ...[
              Text(session.error!, style: const TextStyle(color: Colors.red)),
              const SizedBox(height: 12),
            ],
            if (collecting && session.forms.isNotEmpty)
              _EntryForm(
                key: ValueKey(editing?.operationId ?? 'new'),
                form: editing == null
                    ? session.forms.first
                    : session.draftForms[editing!.operationId]!,
                draft: editing,
                session: session,
                onSaved: () => setState(() {
                  collecting = false;
                  showRecords = true;
                  editing = null;
                }),
              )
            else ...[
              Text(
                showRecords ? 'Your records' : 'Your fieldwork',
                style: TextStyle(
                  fontSize: 29,
                  fontWeight: FontWeight.w600,
                  letterSpacing: -1.1,
                  color: _ink,
                ),
              ),
              const SizedBox(height: 6),
              const Text(
                'Collect locally. Send when connected.',
                style: TextStyle(color: Color(0xff536b67), fontSize: 15),
              ),
              const SizedBox(height: 22),
              _Panel(
                child: Column(
                  crossAxisAlignment: CrossAxisAlignment.start,
                  children: [
                    const Text(
                      'Synchronization',
                      style: TextStyle(
                        fontSize: 17,
                        color: _ink,
                        fontWeight: FontWeight.w600,
                      ),
                    ),
                    const SizedBox(height: 18),
                    Row(
                      children: [
                        Expanded(
                          child: _Metric(
                            value: session.status?.pendingCount ?? 0,
                            label: 'Pending',
                            color: const Color(0xff9b5a19),
                          ),
                        ),
                        Expanded(
                          child: _Metric(
                            value: session.status?.acceptedCount ?? 0,
                            label: 'Accepted',
                            color: _green,
                          ),
                        ),
                        Expanded(
                          child: _Metric(
                            value: session.status?.reviewDraftCount ?? 0,
                            label: 'Review',
                            color: const Color(0xff466ca1),
                          ),
                        ),
                      ],
                    ),
                    const SizedBox(height: 18),
                    const Divider(height: 1),
                    SwitchListTile(
                      contentPadding: EdgeInsets.zero,
                      title: const Text('Offline mode'),
                      subtitle: const Text('Pause network requests'),
                      value: session.offline,
                      onChanged: session.busy ? null : session.setOffline,
                    ),
                    SizedBox(
                      width: double.infinity,
                      child: FilledButton.icon(
                        onPressed: session.offline || session.busy
                            ? null
                            : () => session.sync(),
                        icon: const Icon(Icons.sync),
                        label: Text(
                          session.busy ? 'Synchronizing…' : 'Sync now',
                        ),
                      ),
                    ),
                  ],
                ),
              ),
              const SizedBox(height: 22),
              if (!showRecords && session.forms.isNotEmpty) ...[
                const Text(
                  'Available form',
                  style: TextStyle(
                    fontSize: 16,
                    fontWeight: FontWeight.w600,
                    color: _ink,
                  ),
                ),
                const SizedBox(height: 10),
                _Panel(
                  child: Row(
                    children: [
                      const Icon(
                        Icons.description_outlined,
                        color: _green,
                        size: 29,
                      ),
                      const SizedBox(width: 12),
                      Expanded(
                        child: Column(
                          crossAxisAlignment: CrossAxisAlignment.start,
                          children: [
                            Text(
                              session.forms.first.title,
                              style: const TextStyle(
                                fontWeight: FontWeight.w600,
                                fontSize: 16,
                              ),
                            ),
                            Text(
                              'Version ${session.forms.first.version} · Saved on device',
                              style: const TextStyle(
                                fontSize: 12,
                                color: Color(0xff536b67),
                              ),
                            ),
                          ],
                        ),
                      ),
                      IconButton(
                        tooltip: 'New record',
                        onPressed: session.busy
                            ? null
                            : () => setState(() {
                                collecting = true;
                                editing = null;
                              }),
                        icon: const Icon(
                          Icons.add_circle_outline,
                          color: _green,
                        ),
                      ),
                    ],
                  ),
                ),
              ],
              if (session.drafts.isNotEmpty) ...[
                const SizedBox(height: 22),
                const Text(
                  'Returned for review',
                  style: TextStyle(fontWeight: FontWeight.w600, fontSize: 16),
                ),
                const SizedBox(height: 8),
                for (final draft in session.drafts)
                  _Panel(
                    child: Column(
                      crossAxisAlignment: CrossAxisAlignment.start,
                      children: [
                        _Tag(
                          text: draft.review == null
                              ? 'Draft'
                              : 'Needs correction',
                          color: const Color(0xff9b5a19),
                        ),
                        const SizedBox(height: 8),
                        Text(draft.review?.reason ?? 'Continue your draft'),
                        TextButton(
                          onPressed:
                              session.busy ||
                                  !session.draftForms.containsKey(
                                    draft.operationId,
                                  )
                              ? null
                              : () => setState(() {
                                  editing = draft;
                                  collecting = true;
                                }),
                          child: const Text('Open draft'),
                        ),
                      ],
                    ),
                  ),
              ],
              if (showRecords && session.records.isEmpty)
                const Text('No records yet.'),
              if (session.records.isNotEmpty) ...[
                const SizedBox(height: 22),
                const Text(
                  'Records',
                  style: TextStyle(fontSize: 16, fontWeight: FontWeight.w600),
                ),
                const SizedBox(height: 10),
                for (final record in session.records)
                  _Panel(
                    child: Column(
                      crossAxisAlignment: CrossAxisAlignment.start,
                      children: [
                        Row(
                          children: [
                            Expanded(
                              child: Text(
                                record.retainedUpload?.data['siteId']
                                        ?.toString() ??
                                    'Saved record',
                                style: const TextStyle(
                                  fontSize: 16,
                                  fontWeight: FontWeight.w600,
                                ),
                              ),
                            ),
                            _Tag(
                              text: switch (record.state) {
                                QueuedSubmissionState.accepted => 'Accepted',
                                QueuedSubmissionState.pending => 'Pending',
                                QueuedSubmissionState.failed =>
                                  'Needs attention',
                              },
                              color:
                                  record.state == QueuedSubmissionState.accepted
                                  ? _green
                                  : const Color(0xff9b5a19),
                            ),
                          ],
                        ),
                        const SizedBox(height: 8),
                        Text(
                          record.retainedUpload?.data['condition']
                                  ?.toString() ??
                              'Receipt retained',
                        ),
                        const SizedBox(height: 4),
                        Text(
                          record.receipt?.revision != null
                              ? 'Server receipt verified · Revision ${record.receipt!.revision}'
                              : 'Saved locally · Awaiting server receipt',
                          style: const TextStyle(
                            fontSize: 12,
                            color: Color(0xff536b67),
                          ),
                        ),
                      ],
                    ),
                  ),
              ],
            ],
          ],
        ),
      ),
      bottomNavigationBar: NavigationBar(
        backgroundColor: Colors.white,
        selectedIndex: collecting ? 1 : (showRecords ? 2 : 0),
        destinations: const [
          NavigationDestination(
            icon: Icon(Icons.home_outlined),
            label: 'Overview',
          ),
          NavigationDestination(
            icon: Icon(Icons.note_add_outlined),
            label: 'Collect',
          ),
          NavigationDestination(
            icon: Icon(Icons.list_alt_outlined),
            label: 'Records',
          ),
        ],
        onDestinationSelected: (index) {
          if (session.busy || (index == 1 && session.forms.isEmpty)) return;
          setState(() {
            collecting = index == 1;
            showRecords = index == 2;
            editing = null;
          });
        },
      ),
    ),
  );
}

class _EntryForm extends StatefulWidget {
  const _EntryForm({
    super.key,
    required this.form,
    required this.session,
    this.draft,
    required this.onSaved,
  });
  final FormDefinition form;
  final FieldSession session;
  final SubmissionDraft? draft;
  final VoidCallback onSaved;

  @override
  State<_EntryForm> createState() => _EntryFormState();
}

class _EntryFormState extends State<_EntryForm> {
  final _key = GlobalKey<FormState>();
  late final JsonObject data = {...?widget.draft?.data};

  @override
  Widget build(BuildContext context) {
    final properties = (widget.form.dataSchema['properties'] as JsonObject).map(
      (name, value) => MapEntry(name, value as JsonObject),
    );
    final order =
        (widget.form.uiSchema?['order'] as List<Object?>?)
            ?.whereType<String>()
            .where(properties.containsKey)
            .toList() ??
        properties.keys.toList();
    final orderedProperties = {
      for (final name in [...order, ...properties.keys])
        name: properties[name]!,
    };
    final requiredFields = widget.form.dataSchema['required'] as List<Object?>;
    return Form(
      key: _key,
      child: Column(
        crossAxisAlignment: CrossAxisAlignment.start,
        children: [
          Text(
            widget.form.title,
            style: const TextStyle(
              fontSize: 29,
              fontWeight: FontWeight.w600,
              letterSpacing: -1.0,
              color: _ink,
            ),
          ),
          const SizedBox(height: 7),
          Text(
            'Form version ${widget.form.version} · Stored on this device',
            style: const TextStyle(color: Color(0xff536b67)),
          ),
          const SizedBox(height: 22),
          if (widget.draft?.review case final review?) ...[
            _Panel(
              child: Column(
                crossAxisAlignment: CrossAxisAlignment.start,
                children: [
                  const _Tag(
                    text: 'Returned for correction',
                    color: Color(0xff9b5a19),
                  ),
                  const SizedBox(height: 10),
                  Text(
                    review.reason,
                    style: const TextStyle(fontSize: 15, color: _ink),
                  ),
                  const SizedBox(height: 5),
                  Text(
                    'Editing revision ${widget.draft!.correction!.baseRevision}',
                    style: const TextStyle(
                      fontSize: 12,
                      color: Color(0xff536b67),
                    ),
                  ),
                ],
              ),
            ),
            const SizedBox(height: 12),
          ],
          for (final MapEntry(key: name, value: value)
              in orderedProperties.entries) ...[
            Row(
              children: [
                Expanded(
                  child: Text(
                    value['title'] as String? ?? name,
                    style: const TextStyle(
                      fontSize: 15,
                      fontWeight: FontWeight.w600,
                    ),
                  ),
                ),
                if (widget.draft?.review?.fields.contains('/$name') ?? false)
                  const _Tag(text: 'Review', color: Color(0xff9b5a19)),
              ],
            ),
            const SizedBox(height: 8),
            if (value['enum'] case final List<Object?> options)
              FormField<Object>(
                initialValue: data[name],
                validator: requiredFields.contains(name)
                    ? (selected) => selected == null ? 'Choose an option' : null
                    : null,
                builder: (field) => Column(
                  children: [
                    for (final option in options)
                      Padding(
                        padding: const EdgeInsets.only(bottom: 8),
                        child: ChoiceChip(
                          label: SizedBox(
                            width: double.infinity,
                            child: Text(option.toString()),
                          ),
                          selected: data[name] == option,
                          onSelected: (_) {
                            field.didChange(option);
                            setState(() => data[name] = option);
                          },
                          shape: RoundedRectangleBorder(
                            borderRadius: BorderRadius.circular(10),
                          ),
                        ),
                      ),
                    if (field.hasError)
                      Text(
                        field.errorText!,
                        style: const TextStyle(color: Colors.red),
                      ),
                  ],
                ),
              )
            else
              TextFormField(
                key: ValueKey(name),
                initialValue: data[name]?.toString(),
                minLines: name == 'notes' ? 2 : 1,
                maxLines: name == 'notes' ? 3 : 1,
                onChanged: (value) => data[name] = value,
                validator: requiredFields.contains(name)
                    ? (value) => value == null || value.trim().isEmpty
                          ? 'Required'
                          : null
                    : null,
              ),
            const SizedBox(height: 12),
          ],
          SizedBox(
            width: double.infinity,
            child: FilledButton(
              onPressed: widget.session.busy
                  ? null
                  : () async {
                      if (!_key.currentState!.validate()) return;
                      if (await widget.session.save(
                            widget.form,
                            data,
                            draft: widget.draft,
                          ) &&
                          mounted) {
                        widget.onSaved();
                      }
                    },
              child: Text(
                widget.draft == null ? 'Save to outbox' : 'Queue correction',
              ),
            ),
          ),
          const SizedBox(height: 10),
          Text(
            widget.session.offline
                ? 'You can safely collect without a connection.'
                : 'Submission is queued until a server receipt is verified.',
            style: const TextStyle(color: Color(0xff536b67), fontSize: 12),
          ),
        ],
      ),
    );
  }
}

class _Panel extends StatelessWidget {
  const _Panel({required this.child});
  final Widget child;
  @override
  Widget build(BuildContext context) => Material(
    color: Colors.white,
    shape: RoundedRectangleBorder(
      borderRadius: BorderRadius.circular(16),
      side: const BorderSide(color: Color(0xffdce6e1)),
    ),
    child: Padding(padding: const EdgeInsets.all(16), child: child),
  );
}

class _Tag extends StatelessWidget {
  const _Tag({required this.text, required this.color});
  final String text;
  final Color color;
  @override
  Widget build(BuildContext context) => Container(
    decoration: BoxDecoration(
      color: color.withValues(alpha: .10),
      borderRadius: BorderRadius.circular(20),
    ),
    padding: const EdgeInsets.symmetric(horizontal: 10, vertical: 6),
    child: Text(
      text,
      style: TextStyle(fontSize: 12, fontWeight: FontWeight.w600, color: color),
    ),
  );
}

class _Metric extends StatelessWidget {
  const _Metric({
    required this.value,
    required this.label,
    required this.color,
  });
  final int value;
  final String label;
  final Color color;
  @override
  Widget build(BuildContext context) => Column(
    crossAxisAlignment: CrossAxisAlignment.start,
    children: [
      Text(
        '$value',
        style: TextStyle(
          fontSize: 30,
          color: color,
          fontWeight: FontWeight.w600,
        ),
      ),
      Text(
        label,
        style: const TextStyle(fontSize: 12, color: Color(0xff536b67)),
      ),
    ],
  );
}
