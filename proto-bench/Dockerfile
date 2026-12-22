FROM dart:stable AS n
RUN apt-get update -qq && apt-get install -y -qq git cmake ninja-build g++ >/dev/null
COPY packages/dox-http-client/tool /tool
RUN /tool/build_native.sh /lib-out
FROM dart:stable AS b
WORKDIR /app
COPY . .
COPY --from=n /lib-out/libdox_client.so packages/dox-http-client/build/native/
RUN dart --version && dart pub get && cd packages/dox-http-client && dart build cli -t bin/load.dart -o /out && ls -la /out/bundle/lib
FROM debian:stable-slim
COPY --from=b /out/bundle /app
