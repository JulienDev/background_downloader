import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'package:path/path.dart' as p;

import '../../utils.dart';
import '../localstore.dart';
import 'utils_impl.dart';
import 'package:logging/logging.dart';

final _log = Logger('Localstore');

final class Utils implements UtilsImpl {
  Utils._();

  static final Utils _utils = Utils._();
  static final lastPathComponentRegEx = RegExp(r'[^/\\]+[/\\]?$');

  static const _tempSuffix = '.tmp';

  static Utils get instance => _utils;
  final _storageCache = <String, StreamController<Map<String, dynamic>>>{};
  final _fileCache = <String, File>{};
  final _locks = <String, Future<void>>{};

  /// Clears the cache
  @override
  void clearCache() {
    _storageCache.clear();
    _fileCache.clear();
  }

  Future<T> _synchronized<T>(String path, Future<T> Function() action) async {
    final previous = _locks[path] ?? Future.value();
    final controller = Completer<T>();

    final newFuture = previous
        .then((_) async {
          try {
            final result = await action();
            controller.complete(result);
          } catch (e, st) {
            controller.completeError(e, st);
          }
        })
        .catchError((_) {});

    _locks[path] = newFuture;

    // Cleanup
    newFuture.whenComplete(() {
      if (_locks[path] == newFuture) {
        _locks.remove(path);
      }
    });

    return controller.future;
  }

  String _resolvePath(String dbPath, String path) {
    var relativePath = path;
    if (relativePath.startsWith('/') || relativePath.startsWith('\\')) {
      relativePath = relativePath.substring(1);
    }
    return p.join(dbPath, relativePath);
  }

  @override
  Future<Map<String, dynamic>?> get(
    String path, [
    bool? isCollection = false,
    List<List>? conditions,
  ]) async {
    // Fetch the documents for this collection
    if (isCollection != null && isCollection == true) {
      final dbDir = await Localstore.instance.databaseDirectory;
      final fullPath = _resolvePath(dbDir.path, path);
      final dir = Directory(fullPath);
      if (!await dir.exists()) {
        return {};
      }
      final entries = await dir.list(recursive: false).toList();
      return await _getAll(_documents(entries));
    } else {
      return _synchronized(path, () async {
        // Reads the document referenced by this [DocumentRef].
        final Map<String, dynamic>? data;
        try {
          data = await _readFile(path);
        } on FileSystemException {
          rethrow; // locked or protected: the document may be valid
        } catch (e, st) {
          // Counts as missing, so the next write replaces it
          reportFailure(_log, 'Cannot read document $path', e, st);
          return null;
        }
        if (data == null) return null;
        final key = path.replaceAll(lastPathComponentRegEx, '');
        // ignore: close_sinks
        final storage = _storageCache.putIfAbsent(key, () => _newStream(key));
        storage.add(data);
        return data;
      });
    }
  }

  @override
  Future<dynamic>? set(Map<String, dynamic> data, String path) {
    return _writeFile(data, path);
  }

  @override
  Future delete(String path) async {
    if (path.endsWith(Platform.pathSeparator)) {
      await _deleteDirectory(path);
    } else {
      await _synchronized(path, () => _deleteFile(path));
    }
  }

  @override
  Stream<Map<String, dynamic>> stream(String path, [List<List>? conditions]) {
    // ignore: close_sinks
    var storage = _storageCache[path];
    if (storage == null) {
      storage = _storageCache.putIfAbsent(path, () => _newStream(path));
    } else {
      _initStream(storage, path);
    }
    return storage.stream;
  }

  /// The documents in a directory listing, without unfinished writes
  List<File> _documents(List<FileSystemEntity> entries) =>
      entries
          .whereType<File>()
          .where((file) => !file.path.endsWith(_tempSuffix))
          .toList();

  Future<Map<String, dynamic>?> _getAll(List<File> entries) async {
    _log.finest('Getting all entries from ${entries.length} files');
    final items = <String, dynamic>{};
    final dbDir = await Localstore.instance.databaseDirectory;
    for (final e in entries) {
      final relativePath = p.relative(e.path, from: dbDir.path);
      final path =
          Platform.isWindows
              ? relativePath.replaceAll(p.separator, '/')
              : relativePath;

      await _synchronized(path, () async {
        try {
          final data = await _readFile(path);
          if (data != null) items[path] = data;
        } catch (e, st) {
          reportFailure(_log, 'Cannot read document $path', e, st);
        }
      });
    }

    if (items.isEmpty) return null;
    return items;
  }

  /// Streams all file in the path
  StreamController<Map<String, dynamic>> _newStream(String path) {
    final storage = StreamController<Map<String, dynamic>>.broadcast();
    _initStream(storage, path);

    return storage;
  }

  Future _initStream(
    StreamController<Map<String, dynamic>> storage,
    String path,
  ) async {
    try {
      final dbDir = await Localstore.instance.databaseDirectory;
      final dir = Directory(_resolvePath(dbDir.path, path));
      if (!await dir.exists()) return;
      final entries = await dir.list(recursive: false).toList();
      for (final e in _documents(entries)) {
        final relativePath = p.relative(e.path, from: dbDir.path);
        final filePath =
            Platform.isWindows
                ? relativePath.replaceAll(p.separator, '/')
                : relativePath;

        // We use synchronized reading
        await _synchronized(filePath, () async {
          final data = await _readFile(filePath);
          if (data != null) storage.add(data);
        });
      }
    } catch (e) {
      // ignore
    }
  }

  /// Returns the document at [path], or null if there is none.
  ///
  /// Local patch: opened for reading only, so a read never creates a file and
  /// works on a read-only one. Empty files, which earlier versions created
  /// when reading a missing document, count as missing.
  Future<Map<String, dynamic>?> _readFile(String path) async {
    final file = await _getFile(path);
    try {
      final contentText = utf8.decode(await file.readAsBytes());
      if (contentText.isEmpty) return null;
      return json.decode(contentText) as Map<String, dynamic>;
    } on PathNotFoundException {
      return null;
    }
  }

  Future<File> _getFile(String path) async {
    final cached = _fileCache[path];
    if (cached != null) return cached;
    final dbDir = await Localstore.instance.databaseDirectory;
    return _fileCache[path] = File(_resolvePath(dbDir.path, path));
  }

  /// Local patch: writes a temporary file, then renames it over the document,
  /// so an interrupted write leaves the previous version intact.
  Future _writeFile(Map<String, dynamic> data, String path) {
    return _synchronized(path, () async {
      final file = await _getFile(path);
      await file.parent.create(recursive: true);
      final temp = File('${file.path}$_tempSuffix');
      for (var attempt = 1; ; attempt++) {
        try {
          await temp.writeAsString(json.encode(data), flush: true);
          await temp.rename(file.path);
          break;
        } on FileSystemException {
          // Antivirus and indexers can briefly hold the file on Windows
          if (!Platform.isWindows || attempt == 20) rethrow;
          await Future.delayed(const Duration(milliseconds: 50));
        }
      }
      final key = path.replaceAll(lastPathComponentRegEx, '');
      // ignore: close_sinks
      final storage = _storageCache.putIfAbsent(key, () => _newStream(key));
      storage.add(data);
    });
  }

  Future _deleteFile(String path) async {
    final dbDir = await Localstore.instance.databaseDirectory;
    final file = File(_resolvePath(dbDir.path, path));
    if (await file.exists()) {
      try {
        await file.delete();
      } catch (e) {
        _log.finest(e);
      }
    }
    _fileCache.remove(path);
  }

  Future _deleteDirectory(String path) async {
    final dbDir = await Localstore.instance.databaseDirectory;
    final dir = Directory(_resolvePath(dbDir.path, path));
    if (await dir.exists()) {
      try {
        await dir.delete(recursive: true);
      } catch (e) {
        _log.finest(e);
      }
    }
    _fileCache.removeWhere((key, value) => key.startsWith(path));
  }
}
