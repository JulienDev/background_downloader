import 'package:background_downloader/background_downloader.dart';
import 'package:flutter_test/flutter_test.dart';

/// Storage that cannot be opened at startup, then works.
class _Storage implements PersistentStorage {
  @override
  Future<void> initialize() async => throw Exception('unavailable');

  @override
  Future<List<TaskRecord>> retrieveAllTaskRecords() async => [];

  @override
  dynamic noSuchMethod(Invocation invocation) =>
      throw UnsupportedError('${invocation.memberName}');
}

void main() {
  TestWidgetsFlutterBinding.ensureInitialized();

  test('a storage failure at startup does not disable the downloader', () async {
    final downloader = FileDownloader(persistentStorage: _Storage());

    expect(await downloader.ready, isTrue);
    await downloader.trackTasks();
    expect(downloader.downloaderForTesting.isTrackingTasks, isTrue);
  });
}
