// Copyright (c) 2013, the Dart project authors.  Please see the AUTHORS file
// for details. All rights reserved. Use of this source code is governed by a
// BSD-style license that can be found in the LICENSE file.
// Ported from dart-lang/sdk tests/standalone/io/http_response_deadline_test.dart.
// ignore_for_file: unawaited_futures
import 'dart:async';
import 'dart:io';

import 'package:dox_http_native/src/response.dart';
import 'package:dox_http_native/src/server.dart';
import 'package:test/test.dart';

import 'util.dart';

void main() {
  test('simple deadline', () async {
    NativeHttpServer server = await serve((HttpRequest request) {
      request.response.deadline = const Duration(seconds: 1000);
      request.response.write('stuff');
      request.response.close();
    });
    HttpClient client = newClient();
    await Future.wait(<Future<void>>[
      for (int i = 0; i < 10; i++)
        client
            .get('127.0.0.1', server.port, '/')
            .then((HttpClientRequest r) => r.close())
            .then((HttpClientResponse r) => r.drain<void>()),
    ]);
  });

  test('exceeded deadline ends the answer with an error', () async {
    NativeHttpServer server = await serve((HttpRequest request) {
      request.response.deadline = const Duration(milliseconds: 100);
      request.response.contentLength = 10000;
      request.response.write('stuff');
    });
    HttpClient client = newClient();
    await Future.wait(<Future<void>>[
      for (int i = 0; i < 10; i++)
        client
            .get('127.0.0.1', server.port, '/')
            .then((HttpClientRequest r) => r.close())
            .then((HttpClientResponse r) => r.drain<void>())
            .then(
              (_) => fail('Expected error'),
              onError: (Object e) {
                // expected
              },
            ),
    ]).timeout(const Duration(seconds: 5));
  });

  test('deadline and detachSocket: the socket outlives the deadline', () async {
    NativeHttpServer server = await serve((HttpRequest request) async {
      request.response.deadline = const Duration(milliseconds: 50);
      Socket socket = await request.response.detachSocket();
      await Future<void>.delayed(const Duration(milliseconds: 200));
      socket.write('Some data');
      await socket.close();
    });
    String text = await raw(server.port, 'GET / HTTP/1.1\r\nHost: a\r\n\r\n');
    expect(statusOf(text), 200);
    expect(text, endsWith('Some data'));
  });

  test('a write after the deadline is dropped; done has the error', () async {
    Completer<Object?> result = Completer<Object?>();
    NativeHttpServer server = await serve((HttpRequest request) async {
      HttpResponse res = request.response;
      res.deadline = const Duration(milliseconds: 50);
      res.write('early');
      await res.flush();
      await Future<void>.delayed(const Duration(milliseconds: 150));
      try {
        res.write('late');
        await res.close();
        result.complete(null);
      } catch (e) {
        result.complete(e);
      }
    });
    await raw(server.port, 'GET / HTTP/1.1\r\nHost: a\r\n\r\n');
    expect(
      await result.future.timeout(const Duration(seconds: 5)),
      isA<HttpException>(),
    );
  });

  test(
    'deadline before the head with a bad length: 500, late writes dropped',
    () async {
      Completer<Object?> result = Completer<Object?>();
      NativeHttpServer server = await serve((HttpRequest request) async {
        HttpResponse res = request.response;
        res.deadline = const Duration(milliseconds: 50);
        res.contentLength = 2;
        res.write('too long');
        await Future<void>.delayed(const Duration(milliseconds: 150));
        try {
          res.write('late');
          await res.close();
          result.complete(null);
        } catch (e) {
          result.complete(e);
        }
      });
      String text = await raw(server.port, 'GET / HTTP/1.1\r\nHost: a\r\n\r\n');
      expect(statusOf(text), 500);
      expect(
        await result.future.timeout(const Duration(seconds: 5)),
        isA<HttpException>(),
      );
    },
  );

  test(
    'end() with a short body and no done reader: no uncaught error',
    () async {
      NativeHttpServer server = await serve((HttpRequest request) async {
        NativeResponse res = request.response as NativeResponse;
        res.contentLength = 10;
        res.write('abc');
        await res.flush();
        res.end();
      });
      await raw(server.port, 'GET / HTTP/1.1\r\nHost: a\r\n\r\n');
      await Future<void>.delayed(const Duration(milliseconds: 100));
    },
  );
}
