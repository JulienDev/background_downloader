import 'dart:async';
import 'dart:io';
import 'dart:isolate';

import 'package:flutter/services.dart';
import 'package:logging/logging.dart';
import 'package:path/path.dart' as path;
import 'package:path_provider/path_provider.dart';

import 'task.dart';

final _log = Logger('FileDownloader');

/// Logs a failure that must not stop the downloader.
///
/// Local patch: also printed, because log records of the storage isolate never
/// reach a listener of the app.
void reportFailure(Logger log, String message, Object error, StackTrace stack) {
  log.severe(message, error, stack);
  final text = '[background_downloader] $message: $error\n$stack';
  if (Platform.isWindows) {
    stderr.writeln(text);
  } else {
    // ignore: avoid_print
    print(text);
  }
}

Future<String>? _windowsDocumentsPath;

/// Local patch: path of the application documents directory.
///
/// Windows resolves `Documents` with a synchronous call that can block for a
/// long time, e.g. when the folder was moved to an unreachable network share.
/// The call therefore runs in its own isolate, for at most 10 seconds. While it
/// is still blocked, later callers get the same timeout at once.
Future<String> documentsDirectoryPath(RootIsolateToken? token) async {
  if (!Platform.isWindows || token == null) {
    return (await getApplicationDocumentsDirectory()).path;
  }
  final current = _windowsDocumentsPath;
  if (current != null) return current;
  final lookup = Isolate.run(() async {
    BackgroundIsolateBinaryMessenger.ensureInitialized(token);
    return (await getApplicationDocumentsDirectory()).path;
  });
  final result = lookup.timeout(const Duration(seconds: 10));
  _windowsDocumentsPath = result;
  lookup.then<void>(
    (documentsPath) {
      _windowsDocumentsPath = Future.value(documentsPath);
    },
    onError: (_) {
      _windowsDocumentsPath = null; // allow retry
    },
  );
  return result;
}

/// Return url String composed of the [url] and the
/// [urlQueryParameters], if given
String urlWithQueryParameters(
  String url,
  Map<String, String>? urlQueryParameters,
) {
  if (urlQueryParameters == null || urlQueryParameters.isEmpty) {
    return url;
  }
  final separator = url.contains('?') ? '&' : '?';
  return '$url$separator${urlQueryParameters.entries.map((e) => '${e.key}=${e.value}').join('&')}';
}

/// Parses the range in a Range header, and returns a Pair representing
/// the range. The format needs to be "bytes=10-20"
///
/// A missing lower range is substituted with 0, and a missing upper
/// range with null.  If the string cannot be parsed, returns (0, null)
(int, int?) parseRange(String rangeStr) {
  final regex = RegExp(r'bytes=(\d*)-(\d*)');
  final match = regex.firstMatch(rangeStr);
  if (match == null) {
    return (0, null);
  }

  final start = int.tryParse(match.group(1) ?? '') ?? 0;
  final end = int.tryParse(match.group(2) ?? '');
  return (start, end);
}

/// Returns the content length extracted from the [responseHeaders], or from
/// the [task] headers
int getContentLength(Map<String, String> responseHeaders, Task task) {
  // if response provides contentLength, return it
  final contentLength = int.tryParse(
    responseHeaders['Content-Length'] ??
        responseHeaders['content-length'] ??
        '-1',
  );
  if (contentLength != null && contentLength != -1) {
    return contentLength;
  }
  // try extracting it from Range header
  final taskRangeHeader = task.headers['Range'] ?? task.headers['range'] ?? '';
  final taskRange = parseRange(taskRangeHeader);
  if (taskRange.$2 != null) {
    var rangeLength = taskRange.$2! - taskRange.$1 + 1;
    _log.finest(
      'TaskId ${task.taskId} contentLength set to $rangeLength based on Range header',
    );
    return rangeLength;
  }
  // try extracting it from a special "Known-Content-Length" header
  var knownLength =
      int.tryParse(
        task.headers['Known-Content-Length'] ??
            task.headers['known-content-length'] ??
            '-1',
      ) ??
      -1;
  if (knownLength != -1) {
    _log.finest(
      'TaskId ${task.taskId} contentLength set to $knownLength based on Known-Content-Length header',
    );
  } else {
    _log.finest('TaskId ${task.taskId} contentLength undetermined');
  }
  return knownLength;
}

/// Returns a copy of the [task] with the [Task.filename] property changed
/// to the filename suggested by the server, or derived from the url, or
/// unchanged.
///
/// If [unique] is true, the filename is guaranteed not to already exist. This
/// is accomplished by adding a suffix to the suggested filename with a number,
/// e.g. "data (2).txt"
///
/// The server-suggested filename is obtained from the  [responseHeaders] entry
/// "Content-Disposition" according to RFC6266, or the last path segment of the
/// URL, or leaves the filename unchanged
Future<DownloadTask> taskWithSuggestedFilename(
  DownloadTask task,
  Map<String, String> responseHeaders,
  bool unique,
) {
  /// Returns [DownloadTask] with a filename similar to the one
  /// supplied, but unused.
  ///
  /// If [unique], filename will sequence up in "filename (8).txt" format,
  /// otherwise returns the [task]
  Future<DownloadTask> uniqueFilename(DownloadTask task, bool unique) async {
    if (!unique) {
      return task;
    }
    final sequenceRegEx = RegExp(r'\((\d+)\)\.?[^.]*$');
    final extensionRegEx = RegExp(r'\.[^.]*$');
    var newTask = task;
    var filePath = await newTask.filePath();
    var exists = await File(filePath).exists();
    while (exists) {
      final extension =
          extensionRegEx.firstMatch(newTask.filename)?.group(0) ?? '';
      final match = sequenceRegEx.firstMatch(newTask.filename);
      final newSequence = int.parse(match?.group(1) ?? "0") + 1;
      final newFilename =
          match == null
              ? '${path.basenameWithoutExtension(newTask.filename)} ($newSequence)$extension'
              : '${newTask.filename.substring(0, match.start - 1)} ($newSequence)$extension';
      newTask = newTask.copyWith(filename: newFilename);
      filePath = await newTask.filePath();
      exists = await File(filePath).exists();
    }
    return newTask;
  }

  // start of main function
  try {
    final disposition =
        responseHeaders.entries
            .firstWhere(
              (element) => element.key.toLowerCase() == 'content-disposition',
            )
            .value;
    // Try filename*=UTF-8'language'"encodedFilename"
    final encodedFilenameRegEx = RegExp(
      'filename\\*=\\s*([^\']+)\'([^\']*)\'"?([^"]+)"?',
      caseSensitive: false,
    );
    var match = encodedFilenameRegEx.firstMatch(disposition);
    if (match != null &&
        match.group(1)?.isNotEmpty == true &&
        match.group(3)?.isNotEmpty == true) {
      try {
        final suggestedFilename =
            match.group(1)?.toUpperCase() == 'UTF-8'
                ? Uri.decodeComponent(match.group(3)!)
                : match.group(3)!;
        return uniqueFilename(
          task.copyWith(filename: suggestedFilename),
          unique,
        );
      } on ArgumentError {
        _log.finest(
          'Could not interpret suggested filename (UTF-8 url encoded) ${match.group(3)}',
        );
      }
    }
    // Try filename="filename"
    final plainFilenameRegEx = RegExp(
      r'filename=\s*"?([^"]+)"?.*$',
      caseSensitive: false,
    );
    match = plainFilenameRegEx.firstMatch(disposition);
    if (match != null && match.group(1)?.isNotEmpty == true) {
      return uniqueFilename(task.copyWith(filename: match.group(1)), unique);
    }
  } catch (_) {}
  _log.finest('Could not determine suggested filename from server');
  // Try filename derived from last path segment of the url
  try {
    final suggestedFilename = Uri.parse(task.url).pathSegments.last;
    return uniqueFilename(task.copyWith(filename: suggestedFilename), unique);
  } catch (_) {}
  _log.finest('Could not parse URL pathSegment for suggested filename');
  // if everything fails, return the task with unchanged filename
  // except for possibly making it unique
  return uniqueFilename(task, unique);
}
