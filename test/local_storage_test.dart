import 'dart:convert';
import 'dart:io';

import 'package:background_downloader/src/localstore/localstore.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:path/path.dart' as p;
// ignore: depend_on_referenced_packages
import 'package:path_provider_platform_interface/path_provider_platform_interface.dart';

class _Paths extends PathProviderPlatform {
  _Paths(this.path);

  final String path;

  @override
  Future<String?> getApplicationSupportPath() async => path;
}

void main() {
  late Directory directory;

  // Localstore looks its directory up once, so all tests share it.
  setUpAll(() async {
    directory = await Directory.systemTemp.createTemp('bd_local_storage');
    PathProviderPlatform.instance = _Paths(directory.path);
  });
  setUp(() async {
    Localstore.instance.clearCache();
    final records = Directory(p.join(directory.path, 'records'));
    if (await records.exists()) await records.delete(recursive: true);
  });
  tearDownAll(() => directory.delete(recursive: true));

  File file(String name) => File(p.join(directory.path, 'records', name));

  test('a write replaces the document and leaves no temporary file', () async {
    final document = Localstore.instance.collection('records').doc('a');
    await document.set({'value': 'a longer first version'});
    await document.set({'value': 2});

    expect(jsonDecode(await file('a').readAsString()), {'value': 2});
    expect(await file('a').parent.list().length, 1);
  });

  test('an interrupted write keeps the previous document', () async {
    final records = Localstore.instance.collection('records');
    await records.doc('a').set({'value': 1});
    await file('a.tmp').writeAsString('{"val');

    expect(await records.get(), {
      'records/a': {'value': 1},
    });
  });

  test('an unreadable document does not hide the others', () async {
    final records = Localstore.instance.collection('records');
    await records.doc('good').set({'value': 1});
    await file('bad').writeAsString('{"value":');
    await file('empty').writeAsString('');

    expect(await records.get(), {
      'records/good': {'value': 1},
    });
    // Reads as missing, so that the next update can replace it
    expect(await records.doc('bad').get(), null);
  });

  test('reading a missing document does not create it', () async {
    expect(
      await Localstore.instance.collection('records').doc('missing').get(),
      null,
    );
    expect(await file('missing').exists(), isFalse);
  });
}
