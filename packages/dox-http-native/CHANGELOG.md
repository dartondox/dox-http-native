## Unreleased

- Fixed: when the server stopped, clients that had just connected could lose their request. Now the server accepts these clients and answers them before it stops. A graceful stop can take approximately 0.1 seconds longer.

## 3.2.12

- Changed: `headers.value()` gives the first value of a header that came on two lines. Before, it threw an `HttpException`, like `dart:io`. Thus a client could cause a `500` in Dox, for example with two `Content-Type`, `Accept-Language` or `X-Forwarded-For` lines. `headers[name]` gives all values. dox_http_server has the same change.

## 3.2.11

- Changed: the queue of new clients that the server did not accept yet (the listen backlog) is now 2048 (before, 1024). With 32,000 clients that connect at the same time, the slowest 0.1% of requests took 2.03 s before and 544 ms now. The number of requests each second did not change. The system cuts the value to its own limit (`net.core.somaxconn` on Linux).
- New: `HttpResponse.detachSocket()`. Your code gets the raw socket of an HTTP/1.1 connection, also on TLS. Rust stops parsing HTTP and sends the bytes as they are, both ways. Shelf `hijack` and `WebSocketTransformer.upgrade` of `dart:io` now work on `NativeHttpServer`. HTTP/2 throws an `UnsupportedError`. `flush()` and `addStream()` wait while more than 1 MiB is not sent to the client. Limits: a detach behind HTTP requests that the client pipelined after it, or while its body still comes, closes the connection. `close()` of the socket closes the whole connection once its bytes are sent. A graceful `close()` of the server sends the bytes that wait, then closes the socket. The ABI version is now 14.
- Changed: you can set the status code `101`. The server sends it only in the head that `detachSocket()` writes. A normal answer with `101` goes out as `500`.
- Security: a chunk size line with spaces or tabs after the size and no extension (`3 \r\n`) now gets 400. RFC 9112 allows that whitespace only before a `;` extension. Before, the server read it as the size, but other servers and proxies refuse it. A proxy and the server that do not agree on where a body ends can let an attacker hide a second request (request smuggling, as Netty's post-digit whitespace CVE). `3 ;ext` stays valid.
- Fixed: `headers.set` and `headers.add` accept a list for `content-length`, as dart:io does. Thus shelf runs on `NativeHttpServer` with `shelf_io.serveRequests`. Before, shelf got a `FormatException` on each response.
- Fixed: the server now acts like dart:io in more cases, so shelf's adapter tests pass. Repeated values of a header go on one line, joined with ", ". `set-cookie` and the names given to `noFolding` are not joined. The app's `date` header replaces the server date. `transfer-encoding: chunked` turns on chunked coding. `bufferOutput = false` sends each part at once. `statusCode` must be 100 to 999. A 1xx answer closes the connection.
- Fixed: more `dart:io` behavior, found with the skipped `dart:io` tests. 22 of these tests now run.
  - A custom `reasonPhrase` goes in the status line on HTTP/1.1. Before, the server always sent the standard phrase. A line break in the phrase throws a `FormatException`.
  - `HttpResponse.deadline` now works. When the deadline passes before the answer is done, the server cuts the connection and `done` completes with an `HttpException`. A detached socket stays open.
  - `request.contentLength` is `-1` when the request has no `Content-Length` and no body. Before, it was `0`.
  - `flush()` and `addStream()` complete with the response.
  - `response.persistentConnection` starts with the value of the request. Before, it was `true` until the app set it.
  - Headers: `add` replaces the value of `date`, `expires`, `if-modified-since`, `host` and `content-type`. `port` is 80 when `host` has no port, and `port = 80` removes the port from `host`. An IPv6 `host` keeps its brackets. `transfer-encoding` reads back as `chunkedTransferEncoding`. `remove` and `removeAll` check the name and the value. `preserveHeaderCase: true` keeps the case of the name on HTTP/1.1. A `content-length` value that is not a number or a string throws an `HttpException`.
  - WebSocket: `addError` closes the socket, and `done` completes with the error. When nothing listens, `close()` drains the messages, so a later `listen` throws a `StateError`.

## 3.2.10

- Security: a big request body need not stay in memory before the app sees the request. Before, Rust read each body whole before Dart got the request. The client's `Content-Type` selected the limit. Thus any client could send a `multipart/form-data` body of up to `maxMultipartSize` (100 MiB) to any path, also to a path with no route. Many such connections could use all the memory of the process. Set `streamBodies: true` in `NativeHttpServer.bind` to close this. dox_core sets it.
- New: `NativeHttpServer.bind(streamBodies: true)`. The default is false: then each body is read whole first, as before. With true, a body of more than 1 MiB streams to the handler, on HTTP/1.1 and HTTP/2. This applies to a `Content-Length` of more than 1 MiB, and to a body with no length after its first 1 MiB. Dart gets the request before the body. Then `NativeRequest.isStreamed` is true and `body` is empty: read the body from the request stream, or with `readBody`. A body of 1 MiB or less comes whole in the request, as before. Rust can keep 1 MiB of a streamed body, thus a smaller body uses no more memory when it is whole. A whole body is also faster: with a limit of 64 KiB, a body of 100 KiB was 9 times slower.
- New: `NativeRequest.readBody(max:)` gives the whole body in one buffer. For a streamed body, it copies the parts into one buffer of native memory, not into a list on the Dart heap. Thus a big body costs one copy and makes no garbage. A body that is not streamed comes with no copy. A body of more than `max` bytes gives `BodyTooLargeException` (new). Then Dart drops the remaining parts, and Rust drops the remaining bytes after the answer. `readBody` keeps only the bytes that came: it does not make a buffer for the `Content-Length` before the bytes come. A body that does not come whole gives an `HttpException`.
- Fixed: when a record of a batch throws in Dart, the native bodies of the records after it are freed. Before, their memory stayed. A body part among these records is lost, so its body now ends with an `HttpException`. Before, the body could look whole with bytes missing, or it could stop.
- A second read of a streamed body (the stream or `readBody`) gives a `StateError` that tells this.
- Faster streamed bodies: Rust gives each part of 4 KiB or more to Dart as native memory, with no copy. Dart also does not copy a part before the listener gets it, and it does not join the parts that wait. Dart joins only parts of less than 4 KiB, into chunks of 4 KiB. Before, Rust and Dart copied each part 3 times.
- With `streamBodies`, Rust keeps a maximum of 1 MiB of a streamed body that Dart did not read. On HTTP/1.1, Rust stops the read of the socket until Dart reads more (BODY_ACK). On HTTP/2, the stream window does the same, as for gRPC.
- With `streamBodies`, when the handler sends all of its answer before it reads a streamed body (for example a 404 for an unknown route, or a 401), Rust does not keep the rest. On HTTP/1.1, Rust reads and drops the rest, and the connection stays open for the next request. On HTTP/2, Rust resets the stream with `NO_ERROR` after the answer. A handler that reads the body after this gets an `HttpException`, so a cut body never looks whole. A gRPC request stream ends with no error, as before.
- With `streamBodies`, a handler that sends the head of its answer first (`flush`, a pipe, a proxy) and reads the body after gets all of the body. Only the end of the answer stops the body. This applies on HTTP/1.1 and HTTP/2.
- With `streamBodies`, the limits do not change. `maxBodySize` and `maxMultipartSize` also apply to a streamed body. A `Content-Length` over the limit gets 413, as before. A streamed body that goes over its limit gets 413, and a body with no bytes for `bodyTimeout` gets 408. If the handler answered already, the connection closes (HTTP/2: the stream resets). In all of these cases, the request stream ends with an `HttpException`. While Rust waits for Dart to read, `bodyTimeout` does not count.
- Fixed: a body that is over its limit is no longer kept in memory until its end. Rust now drops all of its bytes, then sends 413. This applies with and without `streamBodies`.
- With `streamBodies`, an HTTP/2 connection keeps a maximum of 16 MiB of the bodies that it reads whole (bodies of 1 MiB or less). Before, the limit was 4 times the body limit (400 MiB with the dox_core defaults), so a client could open 250 streams of almost 1 MiB each. A stream that goes over the limit gets `REFUSED_STREAM`, and the client can send it again.
- gRPC on HTTP/2 streams its body as before, with and without `streamBodies`.
- With `streamBodies`, on HTTP/1.1, a request with `Expect: 100-continue` and a streamed body gets `100 Continue` only when the handler starts to read the body. A handler that answers first (for example a 404) never makes the client upload the body.
- ABI 13: the new FFI function `dox_stream_bodies` sets the flag after `dox_bind`. The record layout did not change.

## 3.2.9

- Fixed: on HTTP/1.1, a connection with pipelined requests could stop with no answer. This occurred when two or more connections sent pipelined requests at the same time and the handlers were async. One counter gives the request ids of all connections, so the ids of one connection can have gaps. Rust then did not find the request of an answer, and dropped the answer as "client gone". Now Rust finds the request also when the ids have gaps. An answer never went to a different request. When the ids have no gap, the lookup is the same as before.
- New: `HeaderLines`, a set of header lines that the server checks and encodes one time. Set it on `NativeResponse.headerLines` (sent after the headers) or `NativeResponse.trailerLines` (sent after the trailers, HTTP/2 only). A response that sends the same headers each time then copies no header map and encodes no line. A `content-type` in `headerLines` replaces the content type of the headers. The constructor throws a `FormatException` for a bad name or value. It throws an `ArgumentError` for a name that Rust sets (`content-length`, `transfer-encoding`, `date`, `connection`). It also throws an `ArgumentError` for `content-encoding` and `content-range`: set these on the headers, because the gzip check reads them there. With `autoCompress`, the gzip check also reads the content type of the lines.
- Faster gRPC calls: when the HEADERS of a gRPC request and its body (one DATA frame with END_STREAM) come in the same read, Dart gets the request with its whole body. There is no BODY_PART record, no BODY_END record and no ack. Then `isStreamed` is false and `body` has the bytes. A body that comes in a later read, in more than one frame, that is bigger than the body limit, or that the cap of buffered bodies would refuse still streams. The usual unary call comes whole.
- Faster WebSocket and less memory: Rust now reads and writes the WebSocket frames itself, in place. Before, tungstenite made a new buffer for each message, and copied each message one more time. tungstenite still parses and writes the frame headers. Rust does the rest: unmask, messages in parts, ping and pong, and the close handshake. The read buffer of each WebSocket starts at 4 KiB. It grows for a big message, and goes back to 4 KiB after it. A message from Dart goes straight into the write buffer. Rust still drops a text message from `addUtf8Text` that is not UTF-8. One message over the queue cap still closes the WebSocket with 1008. On a local echo test with 2 server cores and 512 connections, the server memory goes from 34 MiB to 19 MiB. The Autobahn test suite gives the same results as with tungstenite (cases 12 and 13 are compression, which the server does not have). A new fuzz target, `ws_frames`, tests the frame reader.
- Faster: the maps of stream ids and WebSocket ids use a small multiply hash, not SipHash. Dart picks these ids, so a client can not choose them.
- Fixed: an empty header name now throws a `FormatException`, as all other bad names do.
- Faster WebSocket messages that come together. Before, Dart gave each message of a batch to the listener in its own microtask, and the server wrote the answer of each message to the socket alone. Now the server gives all messages of a batch to the listeners in one microtask, after the batch. The answers then go out in one write. On a local test with 2 server cores (gcannon, 16 messages in flight on each of 4,096 connections), the echo goes from approximately 430,000 to 2,500,000 messages a second. The listeners still run after the batch, as with `dart:io`. The order of the messages and of the close does not change.
- Faster: a WebSocket read that gets fewer bytes than it asked for does not read again. The socket is empty, and new bytes give a new event. This is the same rule as for HTTP. A plain WebSocket echo does approximately 3% more messages a second. TLS does not change.
- Faster: the check of a header name uses a `switch`, not a `Set`. Each header that a response sets does this check.

## 3.2.8

- New: `NativeResponse.addFile(path, start: 0, length: n)` sends a part of a file as the body. Rust opens and reads the file. No file byte goes through Dart. Nothing in this package uses it yet. `addStream`, `add`, `flush` and `autoCompress` do not change.
  - Rust reads one part of the file only when the connection can take it. On HTTP/1.1, a part of 64 kB goes into the write buffer only after the buffer is empty. On HTTP/2, a file stream reads one DATA frame when it has its turn and flow-control window, and when less than 64 kB waits to be written. Thus the file bytes in memory stay at approximately 80 kB for each connection, also with 32 file answers open on it. Before, with `addStream`, each streamed answer kept up to 1 MB in Rust.
  - The status and the headers are the ones that the handler set. The `content-length` is always `length`. A HEAD request gets only the head, with that length. It works on HTTP/1.1 and HTTP/2, with and without TLS.
  - The Future completes when all bytes went out. It fails with a `FileSystemException` when the file does not open (the client gets 404 with no body), or when the file has fewer bytes than `start + length` (HTTP/1.1 closes the connection, HTTP/2 resets the stream). It fails with an `HttpException` when the client leaves before the end.
  - With `autoCompress`, a file of more than 256 bytes and less than 64 kB gets gzip under the usual rules. Rust then reads the whole file and sends it as a buffered answer. Thus the bytes are the same as with `addStream(file.openRead())`. A file of `addOpened` gets gzip only when its open read all of the file.
  - The thread of the isolate reads only the file bytes that the OS has in memory. On Linux, it uses `preadv2` with `RWF_NOWAIT`. A file system with no `RWF_NOWAIT` (for example overlayfs in a Docker image) uses `mincore`, but only for a file that the user of the process owns. The file pool does all other reads, and all reads on macOS and Windows. Thus a slow disk does not stop the other connections. A file closes when its answer ends, when the client leaves or resets the stream, and when the server closes.
  - One connection reads a maximum of approximately 1 MB of file bytes from memory in one call of the server loop. Then the other connections and the new requests get their turn. Thus a big file to a fast client (for example a proxy on the same host) does not stop the server.
  - While a file still goes out, its request copies its bytes out of the batch of requests (as an open request does). Thus it does not keep the whole batch in memory until the file is sent.
  - A path that is not a regular file (for example a folder or a FIFO) gets 404. A FIFO does not stop the server.
- New: the file pool. It is one small set of threads for the whole process: all servers, all isolates and all isolate groups use it. The threads start with the first read or open that needs the disk. An app that has all its files in memory starts no thread.
  - Each folder of static files has a maximum of 4 threads. All files of controllers are one more folder. Set the maximum with `NativeFile.threads` (1 to 64). Thus a disk that does not answer stops only the files of its folder. One thread of a folder stays free for opens and first reads.
  - The connections take turns on the pool. When more than 32 MiB of file bytes are in memory for the whole process, each read is 4 KB. Thus 1,000 clients that do not read do not use all the memory.
  - On Linux, a connection that sends files keeps a maximum of 128 KiB of unsent bytes in the kernel (`TCP_NOTSENT_LOWAT`).
- New: `NativeFile.open(paths)` opens a file and gives its size and change time. On Linux, an open that needs no disk is done on the thread of the isolate (`openat2` with `RESOLVE_CACHED`), and the call gives the file immediately. Else the file pool opens the file, and the call gives a Future.
  - With more than one path, it opens the first of `paths[1..]` that is there, else `paths[0]`. Thus a precompressed `.br` or `.gz` file and its source need one call. If `paths[0]` is not there or is not a regular file, the result is null. If it can not be opened, the result is a `FileSystemException`.
  - The open also reads a file of a maximum of 64 KiB. Then `loaded` is true.
  - `NativeResponse.addOpened(file, start: 0, length: n)` sends the open file, as `addFile` does, but with no new open. A file that is not sent closes with `close()`, or when Dart frees the object.
- Lower latency with many new TLS connections. The first step of a TLS handshake signs with the private key, and this takes approximately 1 ms of CPU for an RSA 2048 key. Before, a burst of new connections (for example 4,096) did all of these steps in one call of the server loop, and this call took seconds. The first request of a connection comes with the last handshake message of the client, so it waited for the whole burst. Now one call does a maximum of 16 of these steps. After a HelloRetryRequest, the step that signs is the second step of the server, and it also counts. A step that writes nothing (for example a part of a ClientHello) does not count. The other new connections wait in order for the next calls, and the next call starts immediately. The last handshake step and the first request do not wait. On the HttpArena JSON TLS test (2 server cores, 4,096 connections), p99 goes from 1.1-1.4 s to 94-112 ms in an 8 s run, and from 585-835 ms to 76-148 ms in a 30 s run. Plain HTTP does not change.
- Fix: under a load that filled the buffer of new requests in each call (for example 8,192 HTTP/2 requests in flight), the messages to Dart waited behind the new requests and were not sent. These messages tell that a streamed answer sent bytes, that the client left, or that a request lost its connection. Their queue and the waiting Futures in Dart grew without a limit. Now requests and messages take turns. If messages stay in the queue after a call, the next call sends only messages. The call after it reads requests again. With 8,192 file answers in flight, the waiting `addFile` Futures stay at approximately 560, and the memory stays flat. Before, they grew to 482,000 in 8 seconds, and the memory grew from 143 MiB to 852 MiB.
- Fix: with `autoCompress`, a `206` answer, or an answer with a `content-range` header, was gzipped. The `content-range` header gives the positions of the bytes before gzip, so the client got wrong data. Now these answers are not gzipped.
- Security: on Linux, a file on a file system with no `RWF_NOWAIT` (for example overlayfs in a Docker image) keeps one memory map while its answer goes out. Many answers that do not go out (for example HTTP/2 streams with a window of 0) could use all the maps of the process (`vm.max_map_count`, default 65530). Then each new map failed, also for the Dart heap and new threads. Now the process keeps a maximum of 4,096 of these maps. Above this number, the file pool reads the file.
- Security: only the first 4 file answers in line on a connection keep the bytes that `NativeFile.open` read (a maximum of 64 KiB each). The answers after them read the file again at their turn. Before, 3 HTTP/2 connections that did not read could keep 250 answers of 64 KiB each, which is more than the 32 MiB limit of the process. Then all files of all clients were read in parts of 4 KB.
- ABI version 12 (was 11). The new answer record has kind 11. A library of an older version does not load. In a git checkout, run `cargo build --release` in `native/`.

## 3.2.7

- Fix: when an isolate stops without `close()` (for example, after an uncaught error), its server now frees all of its memory. Before, each such server kept 2 open files (the poll file) and its write buffers. The 2 Dart buffers of the server also stayed (192 kB). A worker isolate that Dox starts again after each crash thus used more open files each time. Now the idle thread frees the server when it finds that the isolate stopped, and a `NativeFinalizer` frees the Dart buffers. `dox_alloc_mem` and `dox_free_mem` are new in the native library for these buffers. The other native functions do not change.
- Less memory: the batch of requests that Dart takes from Rust in one call is 128 kB, not 256 kB. Dart copies each batch into a list. A full 256 kB copy was too big for the young space of the Dart heap, so it went to the old space and stayed there as garbage until a full GC. On the HttpArena json-h2c test (2 server cores, 1024 connections), the peak memory goes from 146 MiB to 69 MiB, with the same requests a second. On the pipelined test it goes from 33 MiB to 21 MiB, and the requests a second go down by approximately 5% (2.54M to 2.42M, median of 10 runs). A request that is bigger than the buffer still makes the buffer bigger, as before.
- Less memory: a request that the handler answers at once is not kept until the end of its batch. Before, the server kept every request of a batch (up to some thousand on a pipelined connection) until the batch ended. A garbage collection then found all of them still in use, so the Dart young space grew to 32 MB. On the HttpArena pipelined test (2 server cores), the young space now stays at 8 MB, and the peak memory of the server goes from 73 MiB to 37 MiB. The requests a second go from 2.00M to 2.38M.
- Less memory: a request makes fewer objects. The headers and the client address stay as offsets into the batch until a handler reads them. A request with no body uses one shared empty body. The buffer for a streamed body is made only when the first part comes. The pump callback is made one time, not one time for each batch. With the same change in dox_core, Dart allocates 1,024 bytes for each request on the HttpArena pipelined test. Before, it allocated 1,297 bytes.
- New: `NativeRequest.plainQuery()` gives the query of the target, with no `Uri`. It is always the same text as `uri.query`. For a target with `%`, a space, `#`, a character that is not ASCII, or a path that is not plain, it gives null. `NativeRequest.plainQueryOf(target)` gives the same for a target.
- Faster: pipelined HTTP/1.1 answers that come in order go straight into the write buffer of the connection. Before, each answer after the first one of a batch used a new buffer. That buffer became larger in steps, was then copied into the write buffer, and was then freed. An answer that comes before the answers in front of it still waits in its own buffer, as before. The bytes and the order of the answers do not change. On the HttpArena pipelined test (2 server cores, 16 requests for each write), Dox goes from 2.0M to 2.69M requests a second. hyper does 2.72M on the same machine.
- Faster: an answer reads the `content-length` line that Dart sent only for HEAD with no body. Before, each answer looked through all of its header lines for it. Rust also writes the length digits with no formatter.
- New: `NativeRequest.path` gives the path of the request, with no query. It is always the same as `uri.path`. For a plain target, like `/api/users?page=2`, it makes no `Uri`. It uses the text before `?` as it came. A target with `%`, `//`, `#`, a segment that starts with `.`, or a character that a path changes, uses `uri.path`. `NativeRequest.plainPath(target)` gives this plain path, or null.
- Less memory: a connection keeps a write buffer only while bytes wait in it. When all bytes are written, the buffer goes back to the server. The next connection that writes uses it again. Before, each connection kept a buffer of up to 64 kB, also when it had nothing to send. With many HTTP/2 or keep-alive connections, this memory became large. Each server keeps a maximum of 1 MB of these free buffers.
- Less memory: an HTTP/2 connection uses less memory for its streams. The map of the streams now keeps only the stream ids. The streams are in a slab that uses the free places again. A stream also became smaller: the fields that only gzip answers, streamed answers and streamed bodies use are in a separate part. Before, a connection with 100 open streams kept approximately 48 kB for its streams, and it did not make this memory free. Now it keeps approximately 15 kB. On the HttpArena baseline-h2c test (2 cores, 2048 connections), the peak memory of the server goes from 208 MiB to 116 MiB.
- Security: HTTP/2 answers send `set-cookie`, `cookie`, `authorization` and `proxy-authorization` as never indexed (RFC 7541 7.1.3). These lines do not go in the HPACK dynamic table. Before, they went in the table. An attacker who can add text to the same connection could then guess a secret from the sizes of the answers. An answer with one of these lines sends its other lines as plain literals too.
- Faster: HTTP/2 answers use the HPACK dynamic table for the header lines that repeat. The first answer adds them to the table of the client, and the next answers name each one with one byte. For the default headers of Dox, the header block of an answer goes from about 169 bytes to about 44 bytes. The server now also sends the table size update that a client needs after it sets `SETTINGS_HEADER_TABLE_SIZE` (RFC 7541 4.2). Before, a client that made the table smaller could get a block it refused.
- Faster: an HTTP/2 answer encodes its header lines one time for each connection, and then reuses the block while the lines and the status do not change. `content-length` is written with no `String`. A body that fits one frame and the flow windows goes out at once in one DATA frame, with no copy into the stream. A body that is bigger, or that waits behind another stream, uses the queue as before. On the HttpArena json-h2c test (2 cores), with a fixed-length list in the app, this gives 18% more requests a second.
- Faster: with `autoCompress`, an answer whose headers are still the server defaults (maybe with its own content type, like a JSON answer) is not copied to add `Vary` and `Content-Encoding`. The two lines go after the cached default lines. Before, the copy also stopped the use of the cached lines. On the HttpArena json-h2c test (2 cores), this gives 18% more requests a second.
- Faster: the send buffer of the answers keeps its size while the batches use it. Before, a buffer of more than 1 MB was freed after each batch, so each busy batch grew it again from 64 kB, with a new buffer and a copy for each doubling. It is made small again after a batch that uses less than a quarter of it. On the HttpArena json-h2c test (2 cores), this gives 2% more requests a second.
- Faster: `autoCompress` gzips with libdeflate, not with flate2. libdeflate compresses a whole body in one call. The native library builds it from C source, so no system library is necessary.
- New: `NativeHttpServer.compressLevel`, the gzip level of `autoCompress`, from 1 (fast) to 12 (small). The default is 1. A level that is not 1 to 12 throws a `RangeError`. For a 6.7 kB JSON body, the gzip time goes from 35.7 µs (flate2, level 6) to 13.5 µs (level 1). The body is 1,421 bytes, not 1,271 bytes. libdeflate at level 6 takes 32.6 µs for 1,270 bytes. Levels 10 to 12 are slow and use 9 MB each, and they make the other gzipped answers of the server wait. The client reads every level the same way. Set `compressLevel = 6` to get about the same size as before.

## 3.2.6

- New: HTTPS without a proxy. It is off by default. When it is off, a plain connection uses the same code as before.
  - `NativeHttpServer.bind(port, tls: TlsOptions(certificatePath: ..., keyPath: ...))` makes the port a TLS port. Rust does the TLS work with rustls and the `ring` crypto provider. There is no OpenSSL.
  - A bad certificate file or key file throws a `TlsException` at `bind`.
  - TLS 1.2 and TLS 1.3. With `http2: true`, ALPN selects HTTP/2 or HTTP/1.1. HTTP/1.1, HTTP/2, WebSocket and streamed answers work on the TLS port.
  - A plain HTTP client on the TLS port gets no answer. The handshake must end in `idleTimeout`.
  - `requestedUri` has the `https` scheme. A clean close sends the TLS `close_notify` alert.
  - `server.reloadCertificate()` reads the two files again. New connections get the new certificate, and open connections keep the old certificate. A bad file throws a `TlsException`, and the server keeps the old certificate. All servers in the process that use the same files get the new certificate.
  - `TlsOptions.check()` reads the two files as `bind` reads them, and throws a `TlsException` for a bad file. It opens no port. Use it to find a bad file before an app starts its isolates.
  - Not included: ACME, a redirect from port 80, mTLS and SNI.
- ABI version 11 (was 10). The new functions are `dox_tls` and `dox_tls_check`. A library of an older version does not load. From pub.dev, the correct library downloads automatically. In a git checkout, run `cargo build --release` in `native/`.

## 3.2.5

- Tests: the HTTP server tests of the Dart SDK (`tests/standalone/io`) now run against this server, in `test/dart_io/`.
- Fix: a client that sent more than 64 pipelined requests and then closed its send side got answers for only the first 64. The server closed the connection and dropped the requests that still waited in its read buffer. Now it reads on and answers all of them.
- Fix: a client that closed its connection in the middle of a request body kept the connection open until `bodyTimeout` (120 seconds by default), and a graceful `close()` waited for it. Now the connection closes at once, as no handler saw the request.
- Fix: `requestedUri` was wrong for a request line with an absolute URI (`GET http://example.com/ HTTP/1.1`). It gave `http://example.comhttp//example.com/`. Now it gives the URI of the request line.
- Fix: a chunked request body whose chunk size line was empty (`\r\n`) or started with `;` was read as the last chunk. Now the request gets `400`. A proxy that reads such a line as an error or skips it saw another end of the body, which is a request smuggling risk.
- Fix (security): a chunked request body with a control byte in a chunk size line or in a trailer was accepted, for example a lone `\n` in a chunk extension or in a trailer line. A proxy that ends the line at the lone `\n` sees another end of the body. This is a request smuggling risk (the same type as CVE-2025-55315). Now the request gets `400`. A tab is permitted.
- Fix: a handler that set a `Date` header made an answer with two `Date` headers (RFC 9110 allows one). The server now always sends its own `Date`, as it already did for `Content-Length` and `Transfer-Encoding`.
- Fix: `response.headers.clear()` did not reset `chunkedTransferEncoding`.
- Fix: `response.add` and `webSocket.add` with a list that holds a value outside 0 to 255 (for example `[256]` or a `Uint16List`) sent other bytes (256 became 0). Now they throw an `ArgumentError`, as dart:io does. A `Uint8List` is not checked.
- Fix: the answer to a `HEAD` request with a `contentLength` that the handler set, and no body, had `content-length: 0`. Now it has the length that the handler set, as for dart:io. This also applies to HTTP/2.
- Fix: `NativeWebSocket.upgrade(protocol:)` sent the protocol also when the client did not offer it (RFC 6455 section 4.2.2). Now, as in dart:io, the request gets `500` and `upgrade` throws a `WebSocketException`. When the client offers no protocol, the answer has no protocol.
- Fix: when the stream of `addStream` failed before the head went out, the request got no answer. A later `close()` sent the part of the body that came before the error, as a `200`. Now the request gets `500` with no body.

## 3.2.4

- New releases have the tag `dox_http_native-v<version>`, because the repository now holds more than one package. The build hook downloads the library from this tag first. When it is not there, the hook uses the old tag form `v<version>`.
- The ready-built Linux libraries do not need `libgcc_s.so.1`. They need only glibc 2.34 or newer, as before. A `FROM scratch` Docker image with the Dart `/runtime/` files does not need a copy of `libgcc_s.so.1` for this package. The release build now links the Linux libraries with `cargo zigbuild`, and CI does a check of each library.

## 3.2.3

- Faster: lower tail latency, and more requests a second when the server has idle CPU cores. After the server sends a whole answer and no request is open, it now waits up to 1 ms for the next requests in the same call. Before, it gave the sockets to the idle thread at once, and each return to Dart cost 2 thread wake-ups. Measured on 4 server cores with 64 connections: p99 goes from 2.4 ms to 0.3 ms, and requests a second go up 1% to 6%. With 256 connections, p99 goes from 2.8 ms to approximately 1 ms. On 2 server cores, the numbers do not change. There is no wait while a request or a streamed answer is open. A WebSocket message and a part of a streamed answer do not start a wait. The waits between 2 turns of the event loop are 1 ms in total, plus at most one more wait. Thus other work of the isolate (for example a timer) can start up to 2 ms later.
- Fix: a gzip answer did not go out until other traffic came, when the gzip thread finished while the server waited for socket events. The wait used the wake-up of the gzip thread, and then the server did not look for the finished answer. Now the server sends the answer in the same call.

## 3.2.2

- ABI version 10 (was 9). `dox_bind` has 4 new arguments: `http2`, `maxConcurrentStreams`, `http2ResetBurst` and `http2ResetRate`. A library of an older version does not load. From pub.dev, the correct library downloads automatically. In a git checkout, run `cargo build --release` in `native/`.
- New: HTTP/2 over plain TCP (h2c with prior knowledge). It is off by default. When it is off, nothing changes.
  - `NativeHttpServer.bind(port, http2: true)` makes the same port speak HTTP/1.1 and HTTP/2. A connection that starts with the HTTP/2 preface is HTTP/2. Handlers stay the same. `request.protocolVersion` is `2.0`, and answers go out in any order.
  - `maxConcurrentStreams` (default 250) caps the open requests of one connection. More requests get `REFUSED_STREAM`. A graceful `close()` sends GOAWAY and lets open streams finish. An HTTP/2 connection with no open stream for `idleTimeout` gets GOAWAY before it closes. A PING does not keep it open.
  - Request bodies: a body is read whole before the handler gets it, as on HTTP/1.1, with the same `maxBodySize`, `maxMultipartSize` and `bodyTimeout`. A body over the limit gets `413`, and a slow body gets `408`. Only that stream ends. The other streams and the connection continue. The server gives the flow-control window back as the body comes, so a big upload does not stall. A `content-length` that does not match the body is an error. Request trailers are read and dropped.
  - Streamed answers (`addStream`, `flush`) go out as DATA frames under the client's windows, with the same backpressure as on HTTP/1.1. A streamed answer that fails resets only its stream.
  - gRPC support: a request with `content-type: application/grpc` (or `application/grpc+proto` and similar) reaches the handler when its headers come, with `request.isStreamed` true. Its body then comes in parts while the handler runs. The client can send more only after the handler took the parts. A slow or paused handler, or one that does not read, holds the client back at the 1 MiB stream window. Such a body has no size limit and no body timeout. When the client resets the stream or the connection stops, the body stream ends with an `HttpException`. When the handler answers before the request body ended, the client gets `RST_STREAM NO_ERROR`.
  - New `NativeResponse.trailers`: headers sent after the body, for example `grpc-status`. They go out on HTTP/2 only. On HTTP/1.1 they are dropped.
  - Unread gRPC bodies do not hold the connection flow-control window. Only the stream window waits for the handler. The bytes that wait for handlers are capped at 16 MiB per connection. Over the cap, the stream with the most unread bytes is reset (`RST_STREAM ENHANCE_YOUR_CALM`, gRPC `RESOURCE_EXHAUSTED`). A handler that reads its body does not come near the cap.
  - Answer bytes that wait for a client that does not read are capped at 32 MiB per connection. Over the cap, new streams get `REFUSED_STREAM` until the client reads.
  - A request header block over 16 KiB (encoded) gets `431` on its stream, and the connection continues. Only a block over 64 KiB closes the connection. A `:path` that does not start with `/` is a malformed request (`RST_STREAM PROTOCOL_ERROR`). `*` is permitted for `OPTIONS`.
- New: HTTP/2 flood limits.
  - Resets (Rapid Reset, CVE-2023-44487 and CVE-2025-8671): over `http2ResetRate` resets a second (default 100) after a burst of `http2ResetBurst` (default 2 x `maxConcurrentStreams`, minimum 1000), the connection drains. It sends GOAWAY `NO_ERROR`, the open requests still get their answers, and new streams get `REFUSED_STREAM`. A proxy (for example Caddy or Envoy over h2c) then sends them again on a new connection. If the resets continue for one more burst, the connection closes with GOAWAY `ENHANCE_YOUR_CALM`. Streams that the server resets for a bad frame also count.
  - Each answer with a body gives back half a reset, so a busy gRPC client whose calls go over their deadline is not cut. Answers with no body (for example a gRPC error) give nothing back. A `RST_STREAM` for a stream that is already closed costs nothing, up to one burst a second.
  - Over 100 SETTINGS or 100 PINGs a second, over 10 SETTINGS or 100 PINGs with no read answer, or over 100 frames in a row with no work (for example empty DATA or CONTINUATION) close the connection at once with GOAWAY `ENHANCE_YOUR_CALM`. PINGs between DATA frames do not count. Protocol errors also close the connection at once.
  - A Dart handler can not be stopped. A request that the client reset counts toward `maxConcurrentStreams` until its handler answers, so fast resets can not pile up work in Dart. A handler that does not end stops counting after 30 seconds. A streamed answer that started counts until its last part. A refusal that only lost handlers cause costs a quarter of a reset.
  - A frame on a stream that the client reset is a `STREAM_CLOSED` error, as RFC 9113 says.
- New (internal): an HPACK decoder and encoder (RFC 7541) for HTTP/2 header compression. Tests use all RFC 7541 Appendix C examples. New fuzz targets `hpack` and `h2_conn`. The h2spec conformance suite (strict) runs in CI, and the HTTP/1.1 tests also run with HTTP/2 on.
- Faster streamed answers: parts that a handler makes together now go out in one write, not one write per part. A part is sent in the next event-loop turn. A whole answer, a stream end or a WebSocket message that comes while a part waits is also sent one event-loop turn later.
- New: `NativeResponse.hasRoom`. It is true when a streamed answer started and Rust has room for more, so `flush()` would complete at once.

## 3.2.1

- Fix (leak): a client that closed its connection while its request still waited for an answer kept the connection, its socket and its state for ever when the handler never answered (eg. a database call with no timeout). The same happened to a streamed answer (eg. server-sent events) that wrote nothing after the client left. Now, when the client closed its side and nothing was written for the idle time (`idleTimeout`, 30 seconds by default), the connection closes. A client that only closed its sending side and still waits gets its answer when it comes within that time. A late answer is dropped. This also holds for a connection that reads nothing while it waits (eg. a WebSocket upgrade request, or 64 open requests): the server sees the close in the poll. Note: a client that closed only its sending side (a half-close) now waits at most `idleTimeout` for its answer. Raise `idleTimeout` when such clients call slow handlers.
- Fix (leak): when the client of a streamed answer leaves, `addStream` now cancels its source at once. Before, it waited for the next part of the source, so a quiet source (eg. server-sent events with no news) stayed subscribed.
- Fix: `NativeWebSocket.pingInterval` did nothing. Now it works like in `dart:io`: when the client sent nothing for that long, the server sends a ping. When the client still sends nothing for one more interval, the socket closes with 1001 (going away). This finds clients that vanished with no close (eg. a phone that lost its network). Default: off (null), as before.
- New: accepted sockets get TCP keep-alive: after 60 seconds with no traffic the OS checks the client every 10 seconds. After 6 checks with no answer (about 2 minutes) the connection is dead and closes. A live client always answers these checks, so nothing changes for it. It is set once on the listening socket where accepted sockets inherit it (Linux, and all but the idle time on macOS), so an accept costs few extra system calls.
- Fix (leak): `response.done` never completed when the client left before the response was closed. So a handler that writes server-sent events with `response.add()` from its own timer kept the timer for ever. Now `done` completes (with no error) when the client is gone. Writes after that are dropped, as before. This also holds when `done` is first read after the client left. Only responses whose `done` is used before `close()` are tracked, so normal requests cost nothing more.
- Fix: `response.flush()` did nothing, so `add()` plus `flush()` (eg. server-sent events from a timer) sent nothing until `close()`. Now it works like in `dart:io`: the first flush sends the head and the bytes so far, and the body goes out in parts (chunked, or up to the `contentLength` when set). Later writes go out at once. It completes when the server has room for more, like `addStream`. An error (eg. more bytes than the content length) fails its Future. Once the head is out (a flush, or `addStream` past 64 KB), a change of a header, `statusCode` or `reasonPhrase` is ignored, and a warning is logged once to stderr. A flush that waits for room goes on when the response is closed. After `close()`, after the client left, or while `addStream` runs, flush does nothing. A response that never calls flush is sent as before.
- New: `NativeResponse.headSent`. It is true once the status and the headers went out (a flush, or `addStream` past 64 KB). Then an error handler can not send an error page any more.
- Fix: a streamed answer (`addStream` past 64 KB, or a flush) with status 1xx, 204 or 304 wrote a chunk end after the head. That broke the next answer on a keep-alive connection. Now only the head goes out, like for HEAD.

- New: `NativeResponse.end()`. It sends the response like `close()`, but makes no Future. `close()` makes a Future and a microtask per response. When the caller does not use that Future, it only keeps the request and its batch of bytes alive a bit longer, so under load the heap grows. Use `end()` when you do not await the response. `close()` works the same as before.
- Memory: each connection kept a 16 KB read buffer for its whole life. With 512 keep-alive connections that is 8 MB. Now all connections of one core read into one shared buffer. A connection keeps its own buffer only for a part of a request that did not come whole yet.
- Memory: after a big answer (up to 1 MB), a keep-alive connection kept a write buffer that big. Now a write buffer over 64 KB is freed once it is written.
- Memory: a request that is still open after its batch (an async handler, a stream, a WebSocket) kept the whole batch copy alive (up to 256 KB or more). Now such a request copies only its own headers and body bytes. Requests answered right away copy nothing.
- Speed: request headers now scan the raw bytes for the first 4 lookups (was 1) before they parse all headers into a map. A scan that finds nothing makes no object.

## 3.2.0

- Fix: each download try of the native library now has one time limit of 60 s, from connect to the last byte. Before, there was no limit while waiting for the answer, and the 60 s limit for the body only counted the gap between two chunks. So a slow server could hang the build for a long time. Now 3 tries take about 3 minutes at most.
- Fix: a chunked body with a chunk size line over 1024 bytes (with its extensions) now always gets `400`. Before, it got `400` only when the line came in small reads. When the whole line came in one read, it passed. A trailer over 16 KB now always gets `431` for the same reason. Found by the new fuzz tests.
- New: fuzz tests (cargo-fuzz) for the request parser and the chunked body reader, in `native/fuzz/`. CI runs them when `native/` changes.
- Fix: a method like `GOT`, `PUX` or `POOL` came to the app as `GET`, `PUT` or `POST`. Dart checked only the length and the first byte of the method. Now it checks every byte.
- Fix: `Transfer-Encoding` in an HTTP/1.0 request, or in two headers, now gets `400` (RFC 9112). Before, the body was read as chunked. A proxy in front could read the body another way (request smuggling).
- Fix: `Connection: close` in one header and `keep-alive` in another now closes the connection. Before, the last header won.
- Fix: a WebSocket key or version sent twice no longer upgrades (RFC 6455). A key that is not base64 of 16 bytes (24 characters, eg. an empty key) no longer upgrades either. These requests go to the app as normal requests. `websocket` in any `Upgrade` header and `100-continue` in any `Expect` header now count, not only in the last one.
- Fix: only `multipart/form-data` gets the multipart body limit. Before, any content type with the text `form-data` in it got it (eg. `multipart/x-form-data`).
- New: the fuzz tests now check the request record for Dart and the body framing against a reference, and fuzz a whole connection (`conn`) and the cookie decryption (`aead_open`).

## 3.0.4

- Fix: the build hook now tries the download of the native library up to 3 times (waits 1 s, then 3 s). Before, one bad answer from GitHub (eg. 503 or 504) meant no native library, and the app stopped at start. It tries again on a 5xx or 429 status, a connection error or timeout, and a wrong sha256. A 404 is not tried again. If all 3 tries fail, nothing changes: the hook falls back to cargo or adds no library.

## 3.0.3

- New: `NativeHttpServer.bind(idleTimeout: ...)`. A keep-alive connection with no new request for this time closes. A request head must also come whole in this time. Default: 30 seconds, as before. Behind a load balancer, set it longer than the idle timeout of the balancer (eg. 65 seconds for AWS ALB, which keeps connections for 60 seconds). Else the server may close a connection the balancer still uses, and clients get 502.
- The `idleTimeout` field now shows the value given to `bind`. Setting it later still has no effect, and it stays deprecated.
- Fix: with `autoCompress`, answers that could be gzipped now send `Vary: Accept-Encoding`, so a shared cache does not give a gzip body to a client that can not read it.
- Fix: `Accept-Encoding: gzip;q=0` means "no gzip", and is now read that way.
- Fix: bodies that are compressed already (images, audio, video, zip, gz, woff and so on) are not gzipped again. `image/svg+xml` is still gzipped.
- Native ABI 9 (`dox_bind` takes the idle timeout). The build hook gets the new native library.

## 3.0.2

- New: `AesGcm.seal` and `AesGcm.open`, AES-256-GCM in Rust. It uses the AES and carry-less multiply instructions of the CPU. dox_core uses it for encrypted cookies and `AESEncryptor`. One cookie took about 100 µs in pure Dart (pointycastle), and now takes under a few µs. The layout (nonce + ciphertext + tag) is the same, so values made before still open.
- Native ABI 8 (two new FFI calls). The build hook gets the new native library.

## 3.0.1

- Fix (Linux): a client that sent its request and then closed its sending side never had its connection closed. The close came in the same event as the request, and the server waited for a new event that never came. Now the server keeps the close from the event and reads on until it sees it. Test: a client that stops sending still gets its answer, and the connection closes.
- Fix: an answer that comes later (eg. after a database query) could wait up to seconds. The idle helper thread held the sockets, and Dart had to wait until the helper gave them back. Now the helper only watches the poll file (epoll or kqueue) and never holds the sockets, so Dart never waits for it. Tests: answers after a reply from another isolate, after timers of different lengths, a long async task next to fast requests, and a long synchronous task.
- Perf: one thread per isolate. The socket work (accept, read, parse, write) now runs on the isolate's own thread, in a loop of FFI calls (`dox_run`). Before, each isolate had its own Rust network thread, and every request and answer went from one thread to the other. A small helper thread now only watches the sockets while the isolate is idle, and wakes it when a request comes.
- All features stay the same: WebSocket (now the sync `tungstenite` crate), streamed answers, big bodies without a copy, gzip (on a helper thread), `Expect: 100-continue`, `400`/`413`/`431`/`408`, lingering close, graceful `close()` and `close(force: true)`.
- New: at most 64 requests of one connection wait for an answer. Then the server stops reading that connection until answers go out, so one client can not fill the memory with pipelined requests.
- New: a request head must arrive within 30 seconds, and a connection with no request for 30 seconds is closed (like hyper before).
- New: a request with both `Content-Length` and `Transfer-Encoding: chunked` gets `400`. A `Transfer-Encoding` other than `chunked` gets `501`.
- Removed: the hyper and tokio server and the `DOX_HTTP_THREAD=shared` setting.
- New: `NativeHttpServer.bind(maxConnections: ...)`. At the limit the server stops accepting until a connection closes. Default: no limit.
- Breaking: native ABI 7 (new FFI calls, the big bodies come as native memory with a finalizer, `dox_bind` takes the connection limit). The build hook gets the new native library.

### Security

- A WebSocket client that sent ping frames without end held the isolate, so other requests waited for seconds. Now one call reads at most 256 KB of one WebSocket, and each connection gets one turn per call.
- A WebSocket client that sent pings and never read the pongs made memory grow without limit. Now the server stops reading its frames while more than 256 KB waits to be written.
- A client that pipelined requests and never read the answers made memory grow without limit. Now the server stops reading its requests while 1 MB of answers waits.
- A client that never read its HTTP answer kept the connection open forever. Now a write with no progress for 30 seconds closes it.
- A streamed answer with a wrong `contentLength` could look like two answers to the client (response desync). Now Rust counts the bytes and closes the connection on a mismatch. In Dart, like `dart:io`, `add()` throws when the body passes the length, and `close()` fails when it is shorter.
- When the isolate died while it owned the sockets, the port stayed open and clients waited forever. Now the helper thread checks every 100 ms that the isolate lives, and closes the server when it is gone.
- `headers.contentType` with a line break in a part could add a header. Now it throws a `FormatException`.
- `Content-Length` took `+5` and other white space. Now only ASCII digits pass, else `400`.
- An idle connection no longer holds a 16 KB read buffer.
- The idle time of a keep-alive connection now counts from its last answer, not its last request.
- A huge `bodyTimeout` no longer overflows the clock (it is cut to one year). A port out of range throws an `ArgumentError`.
- A raw UTF-8 byte in the request target now reaches `req.uri` as `%XX` of that byte, not as Latin-1 text.

## 3.0.0

- README: streamed bodies (over 64 KB with `addStream`) are supported. The build hook has 4 steps, not 3.

## 3.0.0-alpha.8

- Perf: pipelined requests are faster. Before, hyper served the requests of one connection one at a time. So 16 pipelined requests needed 16 trips to Dart, one after the other, and 16 writes. Now Rust reads the pipelined GET and HEAD requests ahead and sends them to Dart in the same batch. The answers still go out in order, and the ones that are ready go out in one write. A request with a body, a chunked body, an upgrade or `Connection: close` stops the read ahead, and hyper serves the rest alone like before.
- Fix: `headers.set()` and `headers.add()` with a bad value (eg. a line break) threw, but `set()` had already removed the old value. Now all values are checked first, so a bad value leaves the headers unchanged.

## 3.0.0-alpha.7

- The package moved to its own repository: https://github.com/dartondox/dox-http-native. The ready-built libraries are on its releases (tag `v<version>`).

- New: a streamed response (`addStream`, eg. a file or a download) over 64 KB goes out in parts. Before, the whole body was kept in memory until `close()`, and the client got nothing until then. Now the client gets the first bytes early, and at most 1 MB waits in Rust. Dart reads more only when the client has read what was sent. When the client leaves, `addStream` stops reading the source. A small response still goes out in one piece. A streamed response with `contentLength` set sends `Content-Length`, else it is chunked.
- Perf: a request body of 64 KB or more goes to Dart without a copy (external typed data). Before, it was copied 3 times.
- Perf: `compress: true` gzips on a Rust thread, not on the isolate. Same output (gzip, default level). A streamed response is not compressed.
- Perf: a response with the default headers and one content type (eg. JSON) copies no headers, and its header bytes are cached.
- Perf: request headers are parsed into a map on the second lookup, not scanned again and again.
- Perf: a request path with no query skips the full `Uri.parse`. Rust takes the lock of the answers once per batch.
- Breaking: native ABI 6 (streamed body records, gzip flag, big bodies as their own part of the message). The build hook gets the new native library.

- New: WebSocket upgrade on the native server. `NativeWebSocket.upgrade(request, protocol: ..., maxMessageSize: ...)` accepts it and gives a `dart:io` `WebSocket`. Rust (tokio-tungstenite) speaks the protocol: ping and pong, the close handshake, the UTF-8 check and the size limit (a bigger message closes with `1009`). Compression is never agreed. `NativeWebSocket.isUpgradeRequest(request)` tells if a request asks for one.
- On a graceful `close()`, open WebSockets get close code `1001`.
- WebSocket limits, so a slow client or a busy isolate can not make memory grow forever:
  - Messages to a client wait in a queue. Over 4 times `maxMessageSize` (at least 1 MiB) the socket closes with `1008` (policy violation).
  - A message that can not be sent in 30 seconds drops the socket (`1006`). The close handshake (our close frame and the answer) has 5 seconds in all, then the socket is dropped (`1006`).
  - When Dart has more than 8 MiB of client messages not yet handled, Rust stops reading from WebSocket clients until it catches up. No message is lost. HTTP is not paused.
- New: `NativeHttpServer.ensureAvailable()` throws an error that says why the library did not load and how to fix it. `bind` throws the same error.
- Breaking: native ABI 5 (new WebSocket records, and an ack record from Dart). The build hook gets the new native library.
- Breaking: Dox has no `dart:io` server any more. When this library does not load, Dox stops at start with the reason.
- Security: a multipart form may be up to `maxMultipartSize` bytes (new `bind` option, default `maxBodySize`). Any other body, eg. JSON, raw or text, is limited to `maxBodySize`. Dox passes its own two limits, so a JSON body over 10 MB now gets `413` from Rust.
- Security: a body with a too big `Content-Length` and `Expect: 100-continue` gets `413` at once. Without `Expect`, Rust reads and drops the body (up to 64 MB more, no memory kept), then sends `413`, so the client sees the `413` and not a connection reset.
- Security: Rust no longer reserves memory from the client `Content-Length` (at most 64 KB up front).
- Security: new `bind` option `bodyTimeout` (default 120 seconds). It is the idle time with no body bytes: a client that sends nothing for that long gets `408`. A slow but steady upload is fine.
- Native ABI 4 (`dox_start` takes the multipart limit and the body timeout). Needs a new native library build.
- Security: response headers now refuse bad input with a `FormatException`, like `dart:io`. A header name must be a token. A header value must not hold a line break or other control byte. Before, a `\n` in a value (or a char like `\u010A`, written as its low byte) added one more header, eg. `Set-Cookie`, when an app put request input in a header. The same check now runs on `serverHeader` and on each cookie when the response closes, because `Cookie` does not check its domain.

## 3.0.0-alpha.6

- Version bump only, to match the other packages.

## 3.0.0-alpha.5

- New: `NativeHttpServer.bind(port, address: ...)` listens on one host, like `HttpServer.bind`. An `InternetAddress` or a host name. With no address it listens on all interfaces, as before. `server.address` is the real address.
- Fix: `close()` never finished when nobody called `listen()` on the server.
- Native ABI 3 (`dox_start` takes the host). Needs a new native library build. Until the next release, the build hook builds it with cargo.
- New: `close()` is graceful, like `dart:io`. The server stops taking connections at once, each open connection closes after its current answer, and the future completes when all are closed. `close(force: true)` closes every connection at once.

## 3.0.0-alpha.4

- Version bump only, to match the other packages.

## 3.0.0-alpha.3

- `DOX_HTTP_THREAD=shared` runs one `dox-http` thread for all isolates.
  Default is still one thread per isolate, which measured faster.
- Less work per request: request headers are read one name at a time,
  answers are not copied again in Rust, one wake per answer batch.
- Native ABI 2 (new header layout in the request record). Needs a new
  native library build.

## 3.0.0-alpha.2

- First release.
- Native HTTP/1.1 server: Rust (hyper, tokio) owns the sockets and parses
  HTTP. Handlers stay in Dart.
- Implements the `dart:io` `HttpServer`, `HttpRequest` and `HttpResponse`
  API, so code written for `dart:io` works unchanged.
- One server per isolate on the same port (`SO_REUSEPORT` on Linux and macOS).
- 400 for bad requests, 431 for big headers, 413 for big bodies.
- The build hook downloads a ready-built library. No Rust needed.
