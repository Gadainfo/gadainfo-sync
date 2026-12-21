import 'package:json_schema/json_schema.dart';

import 'protocol.dart';

/// A user-facing location for a response validation error. Raw answer values
/// are excluded from the error so applications can safely report its location.
final class ResponseValidationIssue {
  final String instancePath;
  final String schemaPath;

  const ResponseValidationIssue(this.instancePath, this.schemaPath);
}

final class InvalidFormResponse implements Exception {
  final List<ResponseValidationIssue> issues;

  InvalidFormResponse(Iterable<ResponseValidationIssue> issues)
      : issues = List.unmodifiable(issues);

  @override
  String toString() => 'Response does not satisfy its pinned form schema';
}

final class UnsupportedFormSchema implements Exception {
  const UnsupportedFormSchema();

  @override
  String toString() =>
      'The pinned form schema cannot be resolved or validated offline';
}

/// Compile a self-contained Draft 2020-12 schema. References may resolve within
/// the document, including embedded resources, but no network or file lookup
/// is provided. This also prevents references from reaching arbitrary hosts.
final class FormResponseValidator {
  final JsonSchema _schema;

  FormResponseValidator(FormDefinition definition)
      : _schema = _compile(definition.dataSchema);

  static JsonSchema _compile(JsonObject schema) {
    try {
      return JsonSchema.create(schema,
          schemaVersion: SchemaVersion.draft2020_12,
          refProvider: RefProvider.sync((_) => null));
    } catch (_) {
      throw const UnsupportedFormSchema();
    }
  }

  List<ResponseValidationIssue> validate(JsonObject data) {
    try {
      final result = _schema.validate(data, validateFormats: true);
      return List.unmodifiable(result.errors.map((error) =>
          ResponseValidationIssue(error.instancePath, error.schemaPath)));
    } catch (_) {
      throw const UnsupportedFormSchema();
    }
  }

  void requireValid(JsonObject data) {
    final issues = validate(data);
    if (issues.isNotEmpty) throw InvalidFormResponse(issues);
  }
}
