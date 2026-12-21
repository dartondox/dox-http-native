part of 'client.dart';

/// One call of `send` of a client that wraps another one: it sends the
/// request and reads the whole answer, in the timeout of the call.
///
/// The timeout does nothing when a [DoxHttpClient] or a retry client took
/// the request itself: that one has the timeout of the call then. It is for
/// a wrapper that sends a new request instead, and for a fake.
class _WholeCall {
  _WholeCall(this._request, this._limit);

  final DoxHttpBaseRequest _request;
  final Duration _limit;
  final Completer<DoxHttpClientResponse> _done =
      Completer<DoxHttpClientResponse>();
  Timer? _timer;
  StreamSubscription<Uint8List>? _sub;
  late final DoxHttpClientStreamedResponse _res;
  late final BytesBuilder _bytes;

  Future<DoxHttpClientResponse> run(DoxHttpClient client) {
    if (_limit > Duration.zero) _timer = Timer(_limit, _onTimeout);
    unawaited(_start(client));
    return _done.future;
  }

  Future<void> _start(DoxHttpClient client) async {
    try {
      DoxHttpClientStreamedResponse res = await client.sendRequest(_request);
      if (_done.isCompleted) return _dropBody(res.body);
      _res = res;
      _bytes = res._newBuilder();
      _sub = res.body.listen(
        _bytes.add,
        onError: _fail,
        onDone: _onDone,
        cancelOnError: true,
      );
    } on Object catch (error, trace) {
      _fail(error, trace);
    }
  }

  void _onDone() {
    if (_done.isCompleted) return;
    _timer?.cancel();
    _done.complete(DoxHttpClientResponse._withHead(_res, _bytes.takeBytes()));
  }

  void _fail(Object error, StackTrace trace) {
    // an error after the timeout: nobody waits for it
    if (_done.isCompleted) return;
    _timer?.cancel();
    _done.completeError(error, trace);
  }

  void _onTimeout() {
    if (_request._taken) return;
    _fail(
      DoxHttpClientException(DoxHttpFailure.timeout, _request.url),
      StackTrace.current,
    );
    // this closes the connection
    _sub?.cancel().ignore();
  }
}

/// Sends [request], made by [sendCall], with [client] and gives the whole
/// answer. [timeout] is for a request with none. Not exported.
Future<DoxHttpClientResponse> runWhole(
  DoxHttpClient client,
  DoxHttpBaseRequest request,
  Duration timeout,
) {
  return _WholeCall(request, request._timeout ?? timeout).run(client);
}

/// Like [runWhole], for one try of a retry client. Not exported.
Future<DoxHttpClientStreamedResponse> runTry(
  DoxHttpClient client,
  DoxHttpBaseRequest request,
) async {
  if (!request._whole) return client.sendRequest(request);
  DoxHttpClientResponse res = await runWhole(client, request, client.timeout);
  return DoxHttpClientStreamedResponse._withHead(
    res,
    Stream<Uint8List>.value(res.bodyBytes),
  );
}

/// Says that the caller has the timeout of [request] now. Not exported.
void takeRequest(DoxHttpBaseRequest request) {
  request._taken = true;
}
