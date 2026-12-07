import 'dart:io';
import 'dart:typed_data';

/// a header value is ASCII text or tab, like dart:io. The response record
/// is split on `\n`, so a line break in a value would add a header.
String checkHeaderValue(String value) {
  for (int i = 0; i < value.length; i++) {
    int c = value.codeUnitAt(i);
    if ((c < 32 && c != 9) || c > 127) {
      throw FormatException('Invalid HTTP header field value', value, i);
    }
  }
  return value;
}

/// Throws when a value of [data] is not a byte (0 to 255), like dart:io.
/// Copying it into a byte buffer would cut it (256 becomes 0) and send
/// other bytes than the app wrote. A [Uint8List] has only bytes: no scan.
void checkBytes(List<int> data) {
  if (data is Uint8List || data is Uint8ClampedList) return;
  for (int i = 0; i < data.length; i++) {
    int b = data[i];
    if (b < 0 || b > 255) {
      throw ArgumentError.value(b, 'data[$i]', 'must be a byte (0 to 255)');
    }
  }
}

/// Header lines that are checked and encoded once, then sent with many
/// responses ([NativeResponse.addLines], [NativeResponse.trailerLines]).
///
/// A response that sets the same headers each time (eg. each gRPC call)
/// then copies no header map and encodes no line. Names are made lower
/// case. A `content-type` in the lines replaces the content type of the
/// response headers.
final class HeaderLines {
  /// Throws a [FormatException] for a bad name or value, and an
  /// [ArgumentError] for a name that Rust sets itself (`content-length`,
  /// `transfer-encoding`, `date`, `connection`), and for
  /// `content-encoding` and `content-range` (set them on the headers: the
  /// gzip check reads them there).
  factory HeaderLines(Map<String, String> lines) {
    BytesBuilder out = BytesBuilder(copy: false);
    String? type;
    lines.forEach((String name, String value) {
      name = NativeHeaders._checkName(name.toLowerCase());
      if (_rustOwned.contains(name)) {
        throw ArgumentError.value(name, 'lines', 'is set by the server');
      }
      if (_bodyOwned.contains(name)) {
        // the gzip check of the server reads these from the headers
        throw ArgumentError.value(name, 'lines', 'must be set on headers');
      }
      checkHeaderValue(value);
      if (name == HttpHeaders.contentTypeHeader) type = value;
      out.add(<int>[...name.codeUnits, 58, 32, ...value.codeUnits, 13, 10]);
    });
    return HeaderLines._(out.takeBytes(), type);
  }

  HeaderLines._(this.bytes, this.contentType);

  static const Set<String> _bodyOwned = <String>{
    HttpHeaders.contentEncodingHeader,
    HttpHeaders.contentRangeHeader,
  };

  static const Set<String> _rustOwned = <String>{
    HttpHeaders.contentLengthHeader,
    HttpHeaders.transferEncodingHeader,
    HttpHeaders.dateHeader,
    HttpHeaders.connectionHeader,
  };

  /// the lines as they go to Rust: `name: value\r\n` each
  final Uint8List bytes;

  /// the `content-type` of the lines, or null
  final String? contentType;

  /// true when the lines set `content-type`
  bool get hasContentType => contentType != null;
}

/// [HttpHeaders] for the native server.
///
/// Request headers are read from the raw bytes from Rust, one name at a
/// time, when the handler asks. Response headers share the server defaults
/// until the first change (copy on write), so a plain response copies
/// nothing.
class NativeHeaders implements HttpHeaders {
  /// Headers of a request, read from [raw] on use. Not mutable.
  /// [raw] is the header block of the request record (see lib.rs).
  NativeHeaders.request(Uint8List raw, {required this._http10})
    : _raw = raw,
      _mutable = false;

  /// Headers of a response. They start as a view of [defaults].
  NativeHeaders.response(NativeHeaders defaults)
    : _raw = null,
      _mutable = true,
      _http10 = false,
      _map = defaults._entries,
      _noFold = defaults._noFold,
      _case = defaults._case,
      _shared = true;

  /// An empty, mutable set (the server defaults).
  NativeHeaders.empty()
    : _raw = null,
      _mutable = true,
      _http10 = false,
      _map = <String, List<String>>{};

  // not final: [detach] swaps the view into the batch for a copy
  Uint8List? _raw;
  final bool _mutable;
  final bool _http10;

  /// null for request headers until a call needs all of them.
  Map<String, List<String>>? _map;
  bool _shared = false;
  int _contentLength = -1;
  bool _chunked = false;

  /// counts changes, so a cache of the encoded bytes knows when it is old
  int version = 0;

  /// the head of the response went out (a flush or a streamed body): a
  /// change is ignored, with a warning (see [warnHeadSent])
  bool sent = false;

  /// true when the change must be dropped: the head went out
  bool _locked() {
    if (!_mutable) throw HttpException('HTTP headers are not mutable');
    if (!sent) return false;
    warnHeadSent();
    return true;
  }

  /// a content type set while the headers were still the defaults. They
  /// stay shared: a response with only a new content type (eg. JSON)
  /// copies nothing.
  ContentType? _sharedType;
  String? _sharedTypeText;

  /// request headers: lookups done by scanning the raw bytes
  int _scans = 0;

  /// For the server. Request headers keep their own copy of the raw bytes,
  /// not a view into the batch of requests. Parsed headers need none.
  void detach() {
    Uint8List? raw = _raw;
    if (raw == null) return;
    _raw = _map == null ? Uint8List.fromList(raw) : null;
  }

  /// true while the headers are still the untouched server defaults
  bool get isShared => _shared && _sharedType == null;

  /// the content type, when the headers are the server defaults with only
  /// this content type set. Else null.
  ContentType? get sharedType => _shared ? _sharedType : null;

  Map<String, List<String>> get _entries {
    if (_sharedType != null) _unshare();
    return _map ??= _parse(_raw!);
  }

  // Raw request headers (from Rust): per header u16 name length, u16 value
  // length (little endian), the name (lowercase), the value.

  static Map<String, List<String>> _parse(Uint8List b) {
    Map<String, List<String>> out = <String, List<String>>{};
    int i = 0;
    while (i + 4 <= b.length) {
      int nameEnd = i + 4 + (b[i] | b[i + 1] << 8);
      int end = nameEnd + (b[i + 2] | b[i + 3] << 8);
      String name = String.fromCharCodes(b, i + 4, nameEnd);
      (out[name] ??= <String>[]).add(String.fromCharCodes(b, nameEnd, end));
      i = end;
    }
    return out;
  }

  /// lookups done by scanning the raw bytes before all headers are parsed
  /// into a map. A scan that finds nothing makes no object, and a few
  /// scans cost less than the map with a String per name and value.
  static const int _maxScans = 4;

  /// the values of one header. A request reads only that name from the
  /// raw bytes, so a handler that asks for a few headers parses no more.
  /// The lookup after [_maxScans] parses all headers into a map, as some
  /// handlers read many.
  List<String>? _get(String name) {
    String? type = _sharedTypeText;
    if (type != null && name == HttpHeaders.contentTypeHeader) {
      return <String>[type];
    }
    Map<String, List<String>>? map = _map;
    if (map != null) return map[name];
    if (++_scans > _maxScans) return (_map = _parse(_raw!))[name];
    return _scan(_raw!, name);
  }

  static List<String>? _scan(Uint8List b, String name) {
    List<String>? out;
    int len = name.length;
    int i = 0;
    while (i + 4 <= b.length) {
      int nameLen = b[i] | b[i + 1] << 8;
      int nameEnd = i + 4 + nameLen;
      int end = nameEnd + (b[i + 2] | b[i + 3] << 8);
      if (nameLen == len && _startsWith(b, i + 4, name)) {
        (out ??= <String>[]).add(String.fromCharCodes(b, nameEnd, end));
      }
      i = end;
    }
    return out;
  }

  static bool _startsWith(Uint8List b, int at, String name) {
    for (int k = 0; k < name.length; k++) {
      if (b[at + k] != name.codeUnitAt(k)) return false;
    }
    return true;
  }

  Map<String, List<String>> _own() {
    // the head went out: the change goes nowhere
    if (_locked()) return <String, List<String>>{};
    version++;
    if (_shared) _unshare();
    return _entries;
  }

  /// Copies the shared defaults, so they can change.
  void _unshare() {
    String? type = _sharedTypeText;
    _sharedType = null;
    _sharedTypeText = null;
    _shared = false;
    _map = <String, List<String>>{
      for (MapEntry<String, List<String>> e in _map!.entries)
        e.key: List<String>.of(e.value),
      if (type != null) HttpHeaders.contentTypeHeader: <String>[type],
    };
  }

  /// every header line, for the response record. content-length and
  /// transfer-encoding are left out: Rust sets them from the body. The
  /// values of a name go on one line, joined with ", ", like dart:io
  /// (not for set-cookie and the names of [noFolding]).
  void forEachLine(void Function(String name, String value) write) {
    for (MapEntry<String, List<String>> e in _entries.entries) {
      List<String> values = e.value;
      if (values.length > 1 && _folds(e.key)) {
        write(e.key, values.join(', '));
        continue;
      }
      for (String value in values) {
        write(e.key, value);
      }
    }
  }

  @override
  List<String>? operator [](String name) {
    name = name.toLowerCase();
    if (name == HttpHeaders.contentLengthHeader && _mutable) {
      return _contentLength < 0 ? null : <String>['$_contentLength'];
    }
    if (name == HttpHeaders.transferEncodingHeader && _mutable) {
      return _chunked ? <String>['chunked'] : null;
    }
    return _get(name);
  }

  /// The first value of [name], or null. A header on two lines gives
  /// its first value, like Go, hyper and Starlette. `dart:io` throws
  /// there, so a client could turn any read into a 500. All values:
  /// `this[name]`.
  @override
  String? value(String name) {
    List<String>? values = this[name];
    return values == null || values.isEmpty ? null : values[0];
  }

  @override
  void add(String name, Object value, {bool preserveHeaderCase = false}) {
    String lower = _checkName(name.toLowerCase());
    if (_single(lower)) {
      return set(name, value, preserveHeaderCase: preserveHeaderCase);
    }
    if (_special(lower, value, true)) return;
    // check all values first: a bad one changes nothing
    List<String> values = _values(value);
    (_own()[lower] ??= <String>[]).addAll(values);
    _keepCase(lower, name, preserveHeaderCase);
  }

  /// headers with one value, like dart:io: add replaces the value
  static bool _single(String name) {
    switch (name) {
      case HttpHeaders.dateHeader ||
          HttpHeaders.expiresHeader ||
          HttpHeaders.ifModifiedSinceHeader ||
          HttpHeaders.hostHeader ||
          HttpHeaders.contentTypeHeader:
        return true;
    }
    return false;
  }

  /// Like dart:io: with [preserve] the case of [original] is kept for the
  /// wire (HTTP/1.1) and [toString], without it the case is dropped.
  void _keepCase(String name, String original, bool preserve) {
    if (!_mutable || sent) return;
    Map<String, String>? map = _case;
    if (preserve && name != original) {
      // a new map: the one of the server defaults is shared
      if (map?[name] != original) {
        _case = <String, String>{...?map, name: original};
      }
    } else if (map != null && map.containsKey(name)) {
      _case = <String, String>{...map}..remove(name);
    }
  }

  /// the case of the names that were set with `preserveHeaderCase`: the
  /// wire name of each lower case name, or null
  Map<String, String>? get preservedCase => _case;
  Map<String, String>? _case;

  String _wireName(String name) => _case?[name] ?? name;

  /// the checked text of a value or of each value of a list
  static List<String> _values(Object value) {
    if (value is Iterable<Object?>) {
      return <String>[for (Object? v in value) checkHeaderValue(_text(v))];
    }
    return <String>[checkHeaderValue(_text(value))];
  }

  /// a name must be a token, like dart:io. Rust reads the record up to `:`.
  static String _checkName(String name) {
    if (name.isEmpty) {
      throw FormatException('Invalid HTTP header field name', name, 0);
    }
    for (int i = 0; i < name.length; i++) {
      int c = name.codeUnitAt(i);
      if (c <= 32 || c >= 127 || _isSeparator(c)) {
        throw FormatException('Invalid HTTP header field name', name, i);
      }
    }
    return name;
  }

  /// `"(),/:;<=>?@[\]{}`. A switch, not a Set: this runs for each letter
  /// of each header name that is set.
  static bool _isSeparator(int c) {
    switch (c) {
      case 34 || 40 || 41 || 44 || 47 || 58 || 59 || 60 || 61 || 62 || 63:
      case 64 || 91 || 92 || 93 || 123 || 125:
        return true;
    }
    return false;
  }

  @override
  void set(String name, Object value, {bool preserveHeaderCase = false}) {
    String lower = _checkName(name.toLowerCase());
    if (_special(lower, value)) return;
    // check first, so a bad value keeps the old one
    List<String> values = _values(value);
    _own()[lower] = values;
    _keepCase(lower, name, preserveHeaderCase);
  }

  /// content-length is kept as a number, like dart:io.
  bool _special(String name, Object value, [bool add = false]) {
    if (name == HttpHeaders.contentLengthHeader) {
      if (_locked()) return true;
      contentLength = _length(contentLength, value, add);
      return true;
    }
    if (name == HttpHeaders.transferEncodingHeader && _mutable) {
      // like dart:io: kept as chunkedTransferEncoding, not as a line (the
      // server writes its own framing)
      if (_locked()) return true;
      bool chunked = _values(value).any(_isChunked);
      if (chunked || !add) _chunked = chunked;
      return true;
    }
    return false;
  }

  /// content-length as dart:io takes it: digits only. With a list the last
  /// value wins; set of an empty list clears it, add of one keeps it.
  static int _length(int old, Object value, bool add) {
    if (value is! Iterable<Object?>) return _digits(value);
    int n = add ? old : -1;
    for (Object? v in value) {
      n = _digits(v);
    }
    return n;
  }

  static bool _isChunked(String v) => v.toLowerCase().contains('chunked');

  static int _digits(Object? v) {
    if (v is! int && v is! String) {
      throw HttpException('Unexpected type for header named content-length');
    }
    if (v is int && v >= 0) return v;
    if (v is String && v.isNotEmpty) {
      bool ok = true;
      for (int i = 0; i < v.length && ok; i++) {
        int c = v.codeUnitAt(i);
        ok = c >= 48 && c <= 57;
      }
      if (ok) return int.parse(v);
    }
    throw HttpException('Content-Length must contain only digits: $v');
  }

  static String _text(Object? value) {
    if (value is DateTime) return HttpDate.format(value);
    return '$value';
  }

  @override
  void remove(String name, Object value) {
    name = _checkName(name.toLowerCase());
    _values(value);
    if (name == HttpHeaders.contentLengthHeader) {
      contentLength = -1;
      return;
    }
    if (name == HttpHeaders.transferEncodingHeader && _mutable) {
      if (_isChunked(_text(value))) chunkedTransferEncoding = false;
      return;
    }
    List<String>? values = _own()[name];
    if (values == null) return;
    values.remove(_text(value));
    if (values.isEmpty) _entries.remove(name);
  }

  @override
  void removeAll(String name) {
    name = _checkName(name.toLowerCase());
    if (name == HttpHeaders.contentLengthHeader) {
      contentLength = -1;
      return;
    }
    if (name == HttpHeaders.transferEncodingHeader && _mutable) {
      chunkedTransferEncoding = false;
      return;
    }
    _own().remove(name);
    _keepCase(name, name, false);
  }

  @override
  void clear() {
    if (_locked()) return;
    _own().clear();
    _case = null;
    _contentLength = -1;
    _chunked = false;
  }

  @override
  void forEach(void Function(String name, List<String> values) action) {
    _entries.forEach(action);
    if (_mutable && _contentLength >= 0) {
      action(HttpHeaders.contentLengthHeader, <String>['$_contentLength']);
    }
    if (_mutable && _chunked) {
      action(HttpHeaders.transferEncodingHeader, <String>['chunked']);
    }
  }

  @override
  void noFolding(String name) {
    // a new set: the one of the server defaults is shared
    _noFold = <String>{...?_noFold, _checkName(name.toLowerCase())};
    // own lines (the cached lines of the defaults fold all names), and a
    // new version for the cache of the defaults
    if (_mutable) _own();
  }

  Set<String>? _noFold;

  bool _folds(String name) =>
      name != HttpHeaders.setCookieHeader &&
      !(_noFold?.contains(name) ?? false);

  @override
  int get contentLength {
    if (_mutable) return _contentLength;
    String? v = value(HttpHeaders.contentLengthHeader);
    return v == null ? -1 : int.tryParse(v) ?? -1;
  }

  @override
  set contentLength(int length) {
    if (_locked()) return;
    _contentLength = length;
  }

  ContentType? _contentType;
  String? _contentTypeOf;

  @override
  ContentType? get contentType {
    String? v = value(HttpHeaders.contentTypeHeader);
    if (v == null) return null;
    if (v != _contentTypeOf) {
      _contentType = ContentType.parse(v);
      _contentTypeOf = v;
    }
    return _contentType;
  }

  @override
  set contentType(ContentType? type) {
    if (_locked()) return;
    if (type == null) {
      removeAll(HttpHeaders.contentTypeHeader);
      return;
    }
    // apps set the same const types (eg. ContentType.json) again and
    // again. Keep the text of the last one, so it is not built each time.
    if (!identical(type, _lastType)) {
      // ContentType does not check its parts, so a line break there
      // would add a header. Checked once per type, as the text is kept.
      String checked = checkHeaderValue(type.toString());
      _lastType = type;
      _lastTypeText = checked;
    }
    String text = _lastTypeText!;
    if (_shared) {
      // no copy: send() uses cached bytes for defaults plus this type
      _sharedType = type;
      _sharedTypeText = text;
    } else {
      set(HttpHeaders.contentTypeHeader, text);
    }
    // the getter (and so `encoding`) then needs no parse
    _contentType = type;
    _contentTypeOf = text;
  }

  static ContentType? _lastType;
  static String? _lastTypeText;

  @override
  bool get chunkedTransferEncoding {
    if (_mutable) return _chunked;
    return value(HttpHeaders.transferEncodingHeader)
            ?.toLowerCase()
            .contains('chunked') ==
        true;
  }

  @override
  set chunkedTransferEncoding(bool chunked) {
    // request headers: a no-op, as before
    if (!_mutable || _locked()) return;
    _chunked = chunked;
  }

  @override
  bool get persistentConnection {
    String? c = _get(HttpHeaders.connectionHeader)?.join(',').toLowerCase();
    if (c == null) return !_http10;
    if (c.contains('close')) return false;
    return !_http10 || c.contains('keep-alive');
  }

  @override
  set persistentConnection(bool keep) {
    if (keep) {
      removeAll(HttpHeaders.connectionHeader);
    } else {
      set(HttpHeaders.connectionHeader, 'close');
    }
  }

  DateTime? _date(String name) {
    String? v = value(name);
    if (v == null) return null;
    try {
      return HttpDate.parse(v);
    } on Exception {
      return null;
    }
  }

  void _setDate(String name, DateTime? date) {
    if (date == null) {
      removeAll(name);
    } else {
      set(name, HttpDate.format(date.toUtc()));
    }
  }

  @override
  DateTime? get date => _date(HttpHeaders.dateHeader);

  @override
  set date(DateTime? date) => _setDate(HttpHeaders.dateHeader, date);

  @override
  DateTime? get expires => _date(HttpHeaders.expiresHeader);

  @override
  set expires(DateTime? expires) =>
      _setDate(HttpHeaders.expiresHeader, expires);

  @override
  DateTime? get ifModifiedSince => _date(HttpHeaders.ifModifiedSinceHeader);

  @override
  set ifModifiedSince(DateTime? date) {
    _setDate(HttpHeaders.ifModifiedSinceHeader, date);
  }

  @override
  String? get host {
    String? v = value(HttpHeaders.hostHeader);
    if (v == null) return null;
    // like dart:io: an IPv6 host keeps its brackets, no host is null
    if (v.startsWith('[')) {
      int end = v.indexOf(']');
      return end < 0 ? v : v.substring(0, end + 1);
    }
    int colon = v.indexOf(':');
    String h = colon < 0 ? v : v.substring(0, colon);
    return h.isEmpty ? null : h;
  }

  @override
  set host(String? host) {
    if (host == null) {
      removeAll(HttpHeaders.hostHeader);
    } else {
      int? p = port;
      bool plain = p == null || p == HttpClient.defaultHttpPort;
      set(HttpHeaders.hostHeader, plain ? host : '$host:$p');
    }
  }

  @override
  int? get port {
    String? v = value(HttpHeaders.hostHeader);
    if (v == null) return null;
    int colon = v.lastIndexOf(':');
    // no port: the default, like dart:io
    if (colon < 0 || colon < v.lastIndexOf(']')) {
      return HttpClient.defaultHttpPort;
    }
    return int.tryParse(v.substring(colon + 1));
  }

  @override
  set port(int? port) {
    String? h = host;
    if (h == null) return;
    bool plain = port == null || port == HttpClient.defaultHttpPort;
    set(HttpHeaders.hostHeader, plain ? h : '$h:$port');
  }

  @override
  String toString() {
    StringBuffer sb = StringBuffer();
    forEach((String name, List<String> values) {
      for (String v in values) {
        sb.write('${_wireName(name)}: $v\n');
      }
    });
    return sb.toString();
  }
}

bool _warnedHeadSent = false;

/// Logs once per isolate that a change of the headers or the status came
/// after the head went out, so it is ignored.
void warnHeadSent() {
  if (_warnedHeadSent) return;
  _warnedHeadSent = true;
  stderr.writeln(
    'dox_http_native: a header or status change after the response head '
    'was sent (flush or a streamed body) is ignored.',
  );
}
