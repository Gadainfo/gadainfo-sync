import 'dart:convert';

import 'package:crypto/crypto.dart';

import 'protocol.dart';

// Local, deterministic content identity. The full command may contain an
// authorized correction snapshot, which must not survive as duplicate data
// in the command ledger after application.
Object? _sortedJson(Object? value) {
  if (value is Map<String, Object?>) {
    final keys = value.keys.toList()..sort();
    return {for (final key in keys) key: _sortedJson(value[key])};
  }
  if (value is List<Object?>) return value.map(_sortedJson).toList();
  if (value is double && value.abs() <= 9007199254740991 && value % 1 == 0) {
    return value.toInt();
  }
  return value;
}

String commandDigest(ServerCommand command) => sha256
    .convert(utf8.encode(jsonEncode(_sortedJson(command.toJson()))))
    .toString();

/// Durable command outcome and receipt delivery state. Stores only the content
/// digest, address, result and timestamp, without duplicating a correction's answers.
final class CommandLedgerEntry {
  /// Null only for a cancellation recorded before the original command arrives.
  final String? digest;
  final CommandAddress? address;
  final CommandReceipt receipt;
  final bool pendingAcknowledgement;
  final DateTime updatedAt;

  CommandLedgerEntry(
      {required this.digest,
      this.address,
      required this.receipt,
      required this.pendingAcknowledgement,
      required this.updatedAt}) {
    final cancelled = receipt.status == CommandReceiptStatus.rejected &&
        receipt.code == 'command_cancelled';
    if ((digest == null
            ? !cancelled ||
                address == null ||
                address!.action == ServerCommandAction.cancelCommand
            : !RegExp(r'^[0-9a-f]{64}$').hasMatch(digest!)) ||
        !updatedAt.isUtc) {
      throw const FormatException('Invalid stored command identity');
    }
  }

  String get commandId => receipt.commandId;

  factory CommandLedgerEntry.fromJson(JsonObject json) {
    final format = json['formatVersion'];
    final fields = {
      'formatVersion',
      'digest',
      'receipt',
      'pendingAcknowledgement',
      'updatedAt',
      if (format == 2) 'address',
    };
    final digest = json['digest'];
    final pending = json['pendingAcknowledgement'];
    final timestamp = json['updatedAt'];
    final date = timestamp is String ? DateTime.tryParse(timestamp) : null;
    if ((format != 1 && format != 2) ||
        json.length != fields.length ||
        !json.keys.toSet().containsAll(fields) ||
        (digest is! String && (format == 1 || digest != null)) ||
        pending is! bool ||
        date == null ||
        !date.isUtc ||
        date.toIso8601String() != timestamp) {
      throw const FormatException('Invalid stored command outcome');
    }
    return CommandLedgerEntry(
        digest: digest as String?,
        address: json['address'] == null
            ? null
            : CommandAddress.fromJson(json['address']),
        receipt: CommandReceipt.fromJson(json['receipt']),
        pendingAcknowledgement: pending,
        updatedAt: date);
  }

  JsonObject toJson() => {
        'formatVersion': 2,
        'digest': digest,
        'address': address?.toJson(),
        'receipt': receipt.toJson(),
        'pendingAcknowledgement': pendingAcknowledgement,
        'updatedAt': updatedAt.toIso8601String()
      };

  CommandOutcomeStatus toStatus() => CommandOutcomeStatus(
      receipt: receipt,
      address: address,
      pendingAcknowledgement: pendingAcknowledgement,
      updatedAt: updatedAt);
}

/// Scoped local UI detail. Legacy ledger entries may lack the record address.
/// Contains no snapshot or content digest. Command outcomes describe local
/// effects; applied does not imply that a correction was resubmitted.
final class CommandOutcomeStatus {
  final CommandReceipt receipt;
  final CommandAddress? address;
  final bool pendingAcknowledgement;
  final DateTime updatedAt;

  const CommandOutcomeStatus(
      {required this.receipt,
      required this.address,
      required this.pendingAcknowledgement,
      required this.updatedAt});

  String get commandId => receipt.commandId;
  bool get cancelled =>
      receipt.status == CommandReceiptStatus.rejected &&
      receipt.code == 'command_cancelled';
}

/// Command outcomes and their acknowledgements share the same durable scoped
/// transaction as draft promotion and submission payload removal.
abstract interface class CommandTransaction {
  Future<CommandLedgerEntry?> findCommand(String commandId);
  Future<void> putCommand(CommandLedgerEntry entry);

  /// Scoped command history in ascending command-ID order, strictly after
  /// the optional cursor. The status filter uses the last committed receipt.
  Future<List<CommandLedgerEntry>> readCommands(int limit,
      {String? afterCommandId, CommandReceiptStatus? status});

  /// Pending receipts in deterministic command-ID order, at most [limit].
  Future<List<CommandLedgerEntry>> readPendingCommandReceipts(int limit);
}
