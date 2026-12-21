FROM dart:stable AS b
WORKDIR /app
COPY . .
RUN dart --version && dart pub get && cd packages/dox-http-client && dart build cli -t bin/load.dart -o /out
FROM debian:stable-slim
COPY --from=b /out/bundle /app
