import 'dart:typed_data';

import 'client.dart';

/// A base class for a client that wraps another client or that is a fake,
/// like `BaseClient` of `package:http`. A subclass has one method,
/// [sendRequest], and works where a [DoxHttpClient] is expected: `get`,
/// `post`, [send], [sendStreamed] and the others all go through it.
///
/// ```dart
/// class TokenClient extends DoxHttpBaseClient {
///   TokenClient(this.inner, this.token);
///
///   final DoxHttpClient inner;
///   final String token;
///
///   @override
///   Future<DoxHttpClientStreamedResponse> sendRequest(
///     DoxHttpBaseRequest request,
///   ) {
///     request.headers['authorization'] = 'Bearer $token';
///     return inner.sendRequest(request);
///   }
///
///   @override
///   void close() => inner.close();
/// }
/// ```
///
/// A request that [sendRequest] gives to a [DoxHttpClient] has the options
/// of the call: the timeout, the redirects and the `abort` future. An
/// option that the call does not give is that of the [DoxHttpClient].
/// So a call goes the same way as with no wrapper. Send the request that
/// you got when you can: a new request object has the rules of
/// `package:http`, eg. a `POST` does not follow redirects.
///
/// The hooks [DoxHttpClient.requestHeaders] and
/// [DoxHttpClient.requestListener] run when a [DoxHttpClient] sends a
/// request on the network, and not for this class.
abstract class DoxHttpBaseClient with DoxHttpMethods implements DoxHttpClient {
  /// Sends [request] and gives the answer when its head is there. Call
  /// `request.finalize()` to get the body, or give the request to another
  /// client.
  @override
  Future<DoxHttpClientStreamedResponse> sendRequest(DoxHttpBaseRequest request);

  @override
  Future<DoxHttpClientResponse> send(
    String method,
    Uri url, {
    Map<String, String>? headers,
    String? body,
    Uint8List? bodyBytes,
    Duration? timeout,
    bool? followRedirects,
    int? maxRedirects,
  }) async {
    DoxHttpBaseRequest request = sendCall(
      method,
      url,
      headers,
      body,
      bodyBytes,
      timeout,
      followRedirects,
      maxRedirects,
    );
    return DoxHttpClientResponse.fromStream(await sendRequest(request));
  }

  @override
  Future<DoxHttpClientStreamedResponse> sendStreamed(
    String method,
    Uri url, {
    Map<String, String>? headers,
    Stream<List<int>>? body,
    int? contentLength,
    Duration? timeout,
    bool? followRedirects,
    int? maxRedirects,
    Future<void>? abort,
  }) {
    return sendRequest(
      sendStreamedCall(
        method,
        url,
        headers,
        body,
        contentLength,
        timeout,
        followRedirects,
        maxRedirects,
        abort,
      ),
    );
  }

  /// Only for code that reads it, like the next three. A wrapper can give
  /// those of its inner client.
  @override
  Duration get timeout => Duration.zero;

  @override
  bool get followRedirects => true;

  @override
  int get maxRedirects => 5;

  @override
  bool get http2 => true;

  /// Does nothing. A wrapper closes its inner client here.
  @override
  void close() {}
}
