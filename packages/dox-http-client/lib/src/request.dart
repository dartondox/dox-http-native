part of 'client.dart';

/// A request that you make first and send later, like `BaseRequest` of
/// `package:http`. See [DoxHttpRequest], [DoxHttpStreamedRequest] and
/// [DoxHttpMultipartRequest].
///
/// A request can go out only once. After [send] (or [finalize]), you can
/// not change it.
abstract class DoxHttpBaseRequest {
  DoxHttpBaseRequest(String method, this.url)
    : method = _checkMethod(method),
      headers = LinkedHashMap<String, String>(
        equals: _sameName,
        hashCode: _nameHash,
      );

  /// The method, like `GET` or `POST`.
  final String method;

  /// The URL to send the request to.
  final Uri url;

  /// The headers of the request. The names have no case: `Content-Type`
  /// and `content-type` are the same header. The client sets
  /// `content-length` and `transfer-encoding` itself.
  final Map<String, String> headers;

  /// The length of the body in bytes, or null when it is not known. With
  /// null, the body goes out with `transfer-encoding: chunked`.
  int? get contentLength => _contentLength;
  int? _contentLength;
  set contentLength(int? value) {
    if (value != null && value < 0) {
      throw ArgumentError('Invalid content length $value.');
    }
    _checkFinalized();
    _contentLength = value;
  }

  /// If the client goes to the new address of a redirect. Like
  /// package:http on `dart:io`, only `GET` and `HEAD` follow redirects:
  /// other methods, and a request with a body, get the redirect answer.
  bool get followRedirects => _followRedirects;
  bool _followRedirects = true;
  set followRedirects(bool value) {
    _checkFinalized();
    _followRedirects = value;
  }

  /// The most redirects of this request.
  int get maxRedirects => _maxRedirects;
  int _maxRedirects = 5;
  set maxRedirects(int value) {
    _checkFinalized();
    _maxRedirects = value;
  }

  /// False sends `connection: close`: the server closes the connection
  /// after the answer, and the client does not use it again.
  bool get persistentConnection => _persistentConnection;
  bool _persistentConnection = true;
  set persistentConnection(bool value) {
    _checkFinalized();
    _persistentConnection = value;
  }

  /// True after [finalize] or [send].
  bool get finalized => _finalized;
  bool _finalized = false;

  /// Freezes the request and gives its body. [send] calls it: you do not
  /// need it yourself. It can be called once.
  Stream<List<int>> finalize() {
    if (_finalized) throw StateError("Can't finalize a finalized Request.");
    _finalized = true;
    return const Stream<List<int>>.empty();
  }

  /// Sends the request with [client] and gives the answer when its head is
  /// there. The body of the answer comes as a stream: read it with
  /// [DoxHttpClientResponse.fromStream], or listen to it.
  ///
  /// With no [client], the request makes a [DoxHttpClient] with no
  /// timeout for this request only. That client closes when the answer
  /// body ends or you cancel it, or when the request fails. So you must
  /// read the answer body or cancel it. For more than one request, give a
  /// [client]: it keeps its connections open for the next requests.
  ///
  /// The client hooks [DoxHttpClient.requestHeaders] and
  /// [DoxHttpClient.requestListener] get this request too.
  Future<DoxHttpClientStreamedResponse> send({DoxHttpClient? client}) async {
    if (client != null) return _sendWith(client);
    DoxHttpClient own = DoxHttpClient(timeout: Duration.zero);
    try {
      DoxHttpClientStreamedResponse res = await _sendWith(own);
      return DoxHttpClientStreamedResponse._(
        res.url,
        res.statusCode,
        res._lines,
        _ClosingBody(res.body, own).stream,
      );
    } catch (_) {
      own.close();
      rethrow;
    }
  }

  Future<DoxHttpClientStreamedResponse> _sendWith(DoxHttpClient client) async {
    int? length = contentLength;
    Stream<List<int>> body = finalize();
    // the native client sets these two itself
    Map<String, String> out = <String, String>{};
    for (MapEntry<String, String> header in headers.entries) {
      String name = header.key.toLowerCase();
      if (name == 'content-length' || name == 'transfer-encoding') continue;
      out[header.key] = header.value;
    }
    if (!persistentConnection) out['connection'] = 'close';
    // No body: the client sends `content-length: 0` for POST, PUT and
    // PATCH. A body that has bytes when its length is 0 is a mistake of
    // the caller: fail like a body that is too long.
    bool empty = length == 0;
    if (empty) {
      await for (List<int> part in body) {
        if (part.isNotEmpty) {
          throw DoxHttpClientException(DoxHttpFailure.badRequestBody, url);
        }
      }
    }
    // dart:io follows redirects only for GET and HEAD
    bool follow = followRedirects && (method == 'GET' || method == 'HEAD');
    return client.sendStreamed(
      method,
      url,
      headers: out,
      body: empty ? null : body,
      contentLength: empty ? null : length,
      followRedirects: follow,
      maxRedirects: maxRedirects,
    );
  }

  void _checkFinalized() {
    if (_finalized) throw StateError("Can't modify a finalized Request.");
  }

  static String _checkMethod(String method) {
    if (!DoxHttpClient._token.hasMatch(method)) {
      throw ArgumentError.value(method, 'method', 'Not a valid method');
    }
    return method;
  }

  static bool _sameName(String a, String b) {
    return a.toLowerCase() == b.toLowerCase();
  }

  static int _nameHash(String name) => name.toLowerCase().hashCode;

  @override
  String toString() => '$method $url';
}

/// Passes on the answer body of [DoxHttpBaseRequest.send] with no client,
/// and closes the client of the request when the body ends or is canceled.
class _ClosingBody {
  _ClosingBody(this._source, this._client) {
    _out = StreamController<Uint8List>(
      sync: true,
      onListen: _onListen,
      onCancel: _onCancel,
    );
  }

  final Stream<Uint8List> _source;
  final DoxHttpClient _client;
  late final StreamController<Uint8List> _out;
  StreamSubscription<Uint8List>? _sub;

  Stream<Uint8List> get stream => _out.stream;

  void _onListen() {
    StreamSubscription<Uint8List> sub = _source.listen(
      _out.add,
      onError: _out.addError,
      onDone: _onDone,
    );
    _sub = sub;
    _out
      ..onPause = sub.pause
      ..onResume = sub.resume;
  }

  void _onDone() {
    _client.close();
    _out.close();
  }

  Future<void> _onCancel() async {
    StreamSubscription<Uint8List>? sub = _sub;
    _sub = null;
    try {
      await sub?.cancel();
    } finally {
      _client.close();
    }
  }
}

/// A request with a body that is whole in memory, like `Request` of
/// `package:http`.
///
/// ```dart
/// DoxHttpRequest req = DoxHttpRequest('POST', url)
///   ..headers['accept'] = 'application/json'
///   ..body = '{"name":"dox"}';
/// DoxHttpClientResponse res = await DoxHttpClientResponse.fromStream(
///   await req.send(client: client),
/// );
/// ```
///
/// The text [body] uses [encoding]: the `charset` of the `content-type`
/// header, or UTF-8.
class DoxHttpRequest extends DoxHttpBaseRequest {
  DoxHttpRequest(super.method, super.url);

  /// The length of [bodyBytes]. You can not set it.
  @override
  int get contentLength => _bodyBytes.length;

  @override
  set contentLength(int? value) {
    throw UnsupportedError(
      'Cannot set the contentLength property of '
      'non-streaming Request objects.',
    );
  }

  /// The body as bytes.
  Uint8List get bodyBytes => _bodyBytes;
  Uint8List _bodyBytes = Uint8List(0);
  set bodyBytes(List<int> value) {
    _checkFinalized();
    _bodyBytes = value is Uint8List ? value : Uint8List.fromList(value);
  }

  /// The encoding of [body]: the `charset` of the `content-type` header,
  /// or [utf8] when there is none. Setting it changes that `charset`. A
  /// `charset` that Dart does not know throws a [FormatException].
  Encoding get encoding {
    String? charset = _charsetOf(headers['content-type']);
    if (charset == null) return _encoding;
    Encoding? known = Encoding.getByName(charset);
    if (known == null) {
      throw FormatException('Unsupported encoding "$charset".');
    }
    return known;
  }

  Encoding _encoding = utf8;
  set encoding(Encoding value) {
    _checkFinalized();
    _encoding = value;
    String? type = headers['content-type'];
    if (type == null) return;
    headers['content-type'] = '${_withoutCharset(type)}; charset=${value.name}';
  }

  /// The body as text, in [encoding].
  ///
  /// With no `content-type` header, setting it sets `content-type` to
  /// `text/plain; charset=<encoding>`. A text or XML `content-type` with
  /// no `charset` gets the `charset` of [encoding].
  String get body => encoding.decode(_bodyBytes);
  set body(String value) {
    bodyBytes = encoding.encode(value);
    String? type = headers['content-type'];
    if (type == null) {
      headers['content-type'] = 'text/plain; charset=${encoding.name}';
    } else if (_needsCharset(type) && !_hasCharset(type)) {
      headers['content-type'] = '$type; charset=${encoding.name}';
    }
  }

  /// The body as form fields (`application/x-www-form-urlencoded`).
  ///
  /// Setting it sets `content-type` to `application/x-www-form-urlencoded`
  /// when there is none. Another `content-type` throws a [StateError], and
  /// so does reading the fields of a request with another `content-type`.
  Map<String, String> get bodyFields {
    String? type = headers['content-type'];
    if (type == null || _mimeOf(type) != _form) {
      throw StateError(
        'Cannot access the body fields of a Request without '
        'content-type "$_form".',
      );
    }
    return Uri.splitQueryString(body, encoding: encoding);
  }

  set bodyFields(Map<String, String> fields) {
    String? type = headers['content-type'];
    if (type == null) {
      headers['content-type'] = _form;
    } else if (_mimeOf(type) != _form) {
      throw StateError(
        'Cannot set the body fields of a Request with '
        'content-type "${_mimeOf(type)}".',
      );
    }
    List<String> pairs = <String>[];
    for (MapEntry<String, String> field in fields.entries) {
      pairs.add(
        '${Uri.encodeQueryComponent(field.key, encoding: encoding)}='
        '${Uri.encodeQueryComponent(field.value, encoding: encoding)}',
      );
    }
    body = pairs.join('&');
  }

  @override
  Stream<List<int>> finalize() {
    super.finalize();
    return Stream<List<int>>.value(_bodyBytes);
  }

  static const String _form = 'application/x-www-form-urlencoded';

  /// `type/subtype` of a `content-type` value, in lower case.
  static String _mimeOf(String type) {
    int semi = type.indexOf(';');
    return (semi < 0 ? type : type.substring(0, semi)).trim().toLowerCase();
  }

  static bool _hasCharset(String type) => _charsetOf(type) != null;

  /// The `charset` of a `content-type` value, or null.
  static String? _charsetOf(String? type) {
    if (type == null) return null;
    for (String param in type.split(';').skip(1)) {
      String trimmed = param.trim();
      if (trimmed.toLowerCase().startsWith('charset=')) {
        String value = trimmed.substring(8).trim();
        if (value.length >= 2 && value.startsWith('"') && value.endsWith('"')) {
          value = value.substring(1, value.length - 1);
        }
        return value;
      }
    }
    return null;
  }

  /// A `content-type` value with its `charset` taken out.
  static String _withoutCharset(String type) {
    List<String> kept = <String>[];
    for (String param in type.split(';')) {
      if (!param.trim().toLowerCase().startsWith('charset=')) {
        kept.add(param.trim());
      }
    }
    return kept.join('; ');
  }

  /// The types that get a charset, like package:http.
  static bool _needsCharset(String type) {
    String mime = _mimeOf(type);
    return mime.startsWith('text/') ||
        mime == 'application/xml' ||
        mime == 'application/xml-external-parsed-entity' ||
        mime == 'application/xml-dtd' ||
        mime.endsWith('+xml');
  }
}

/// A request whose body you write to [sink] while it goes out, like
/// `StreamedRequest` of `package:http`.
///
/// ```dart
/// DoxHttpStreamedRequest req = DoxHttpStreamedRequest('PUT', url)
///   ..contentLength = 5;
/// Future<DoxHttpClientStreamedResponse> answer = req.send(client: client);
/// req.sink.add(utf8.encode('hello'));
/// await req.sink.close();
/// DoxHttpClientResponse res = await DoxHttpClientResponse.fromStream(
///   await answer,
/// );
/// ```
///
/// Set [contentLength] when you know it. With no [contentLength], the body
/// goes out with `transfer-encoding: chunked`. Close [sink] at the end of
/// the body.
// ponytail: an empty body with no contentLength still goes out chunked (a
// `0` chunk); set contentLength = 0 for no body.
class DoxHttpStreamedRequest extends DoxHttpBaseRequest {
  DoxHttpStreamedRequest(super.method, super.url)
    : _controller = StreamController<List<int>>(sync: true);

  final StreamController<List<int>> _controller;

  /// Write the body here, and close it at the end.
  StreamSink<List<int>> get sink => _controller.sink;

  @override
  Stream<List<int>> finalize() {
    super.finalize();
    return _controller.stream;
  }
}
