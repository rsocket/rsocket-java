#!/usr/bin/env bash

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

GRADLEW="$ROOT_DIR/gradlew"
TEST_CLASS_REQUEST_RESPONSE="io.rsocket.transport.netty.Http3Ping.requestResponseTest"
TEST_CLASS_REQUEST_STREAM="io.rsocket.transport.netty.Http3Ping.requestStreamTest"
TEST_CLASS_PING_PONG="io.rsocket.transport.netty.Http3PingPongIntegrationTest"

PORT="${RSOCKET_HTTP3_PORT:-7878}"
SERVER_BIND_HOST="${RSOCKET_HTTP3_BIND_HOST:-0.0.0.0}"
CLIENT_HOST="${RSOCKET_HTTP3_CLIENT_HOST:-127.0.0.1}"
ROUTE_PATH="${RSOCKET_HTTP3_PATH:-/rsocket}"
REQUEST_RESPONSE_INTERACTIONS="${RSOCKET_HTTP3_REQUEST_RESPONSE_INTERACTIONS:-1000}"
REQUEST_STREAM_INTERACTIONS="${RSOCKET_HTTP3_REQUEST_STREAM_INTERACTIONS:-100}"

JAVA_BIN="${JAVA_HOME:-}"
if [[ -z "$JAVA_BIN" ]] && command -v /usr/libexec/java_home >/dev/null 2>&1; then
  JAVA_BIN="$("/usr/libexec/java_home" -v 13)"
fi
if [[ -n "$JAVA_BIN" ]]; then
  export JAVA_HOME="$JAVA_BIN"
fi

TMP_DIR="$(mktemp -d)"
cleanup() {
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

cat >"$TMP_DIR/http3-javaexec-init.gradle" <<'EOF'
allprojects {
  afterEvaluate { project ->
    if (project.path == ':rsocket-transport-h3') {
      project.tasks.register('runHttp3PongServer', JavaExec) {
        classpath = project.sourceSets.test.runtimeClasspath
        mainClass = 'io.rsocket.transport.netty.Http3PongServer'
        systemProperties System.properties.findAll { key, value -> key.startsWith('RSOCKET_') }
      }
    }
  }
}
EOF

cat >"$TMP_DIR/http3-test-props-init.gradle" <<'EOF'
allprojects {
  tasks.withType(Test).configureEach {
    System.properties.findAll { key, value -> key.startsWith('RSOCKET_') || key == 'TEST_PERF_ENABLED' }
        .each { key, value ->
          systemProperty key.toString(), value
        }
  }
}
EOF

gradle_base() {
  "$GRADLEW" --no-daemon --console=plain "$@"
}

prepare_http3_build() {
  gradle_base \
    :rsocket-transport-netty:jar \
    :rsocket-transport-quic:jar \
    :rsocket-transport-h3:testClasses
}

wait_for_server() {
  for _ in $(seq 1 60); do
    if lsof -nP -iUDP:"$PORT" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "HTTP/3 pong server did not bind to UDP port $PORT in time" >&2
  return 1
}

start_server_background() {
  prepare_http3_build
  gradle_base \
    -DRSOCKET_TEST_HOST="$SERVER_BIND_HOST" \
    -DRSOCKET_TEST_PORT="$PORT" \
    -DRSOCKET_TEST_PATH="$ROUTE_PATH" \
    -I "$TMP_DIR/http3-javaexec-init.gradle" \
    :rsocket-transport-h3:runHttp3PongServer &
  SERVER_PID=$!
  trap 'stop_server; cleanup' EXIT
  wait_for_server
}

stop_server() {
  if [[ -n "${SERVER_PID:-}" ]]; then
    kill "$SERVER_PID" >/dev/null 2>&1 || true
    wait "$SERVER_PID" >/dev/null 2>&1 || true
    unset SERVER_PID
  fi
}

run_request_response_test() {
  TEST_PERF_ENABLED=true \
    gradle_base \
      -I "$TMP_DIR/http3-test-props-init.gradle" \
      -DRSOCKET_TEST_HOST="$CLIENT_HOST" \
      -DRSOCKET_TEST_PORT="$PORT" \
      -DRSOCKET_TEST_PATH="$ROUTE_PATH" \
      -DRSOCKET_HTTP3_INTERACTIONS="${1:-$REQUEST_RESPONSE_INTERACTIONS}" \
      :rsocket-transport-h3:test \
      --tests "$TEST_CLASS_REQUEST_RESPONSE"
}

run_request_stream_test() {
  TEST_PERF_ENABLED=true \
    gradle_base \
      -I "$TMP_DIR/http3-test-props-init.gradle" \
      -DRSOCKET_TEST_HOST="$CLIENT_HOST" \
      -DRSOCKET_TEST_PORT="$PORT" \
      -DRSOCKET_TEST_PATH="$ROUTE_PATH" \
      -DRSOCKET_HTTP3_INTERACTIONS="${1:-$REQUEST_STREAM_INTERACTIONS}" \
      :rsocket-transport-h3:test \
      --tests "$TEST_CLASS_REQUEST_STREAM"
}

run_integration_test() {
  gradle_base \
    :rsocket-transport-h3:test \
    --tests 'io.rsocket.transport.netty.Http3TransportIntegrationTest'
}

run_ping_pong_test() {
  gradle_base \
    :rsocket-transport-h3:test \
    --tests "$TEST_CLASS_PING_PONG"
}

usage() {
  cat <<EOF
Usage: $(basename "$0") <command> [interactions]

Commands:
  pong-server          Run Http3PongServer in the foreground
  ping-pong            Run the minimal Http3PingPongIntegrationTest
  request-response     Run Http3Ping.requestResponseTest against an existing pong server
  request-stream       Run Http3Ping.requestStreamTest against an existing pong server
  integration          Run Http3TransportIntegrationTest
  all                  Start pong server in the background and run ping-pong, integration, request-response, and request-stream

Environment overrides:
  RSOCKET_HTTP3_PORT                         UDP port to use (default: $PORT)
  RSOCKET_HTTP3_BIND_HOST                    Server bind host (default: $SERVER_BIND_HOST)
  RSOCKET_HTTP3_CLIENT_HOST                  Client target host (default: $CLIENT_HOST)
  RSOCKET_HTTP3_PATH                         HTTP/3 route path (default: $ROUTE_PATH)
  RSOCKET_HTTP3_REQUEST_RESPONSE_INTERACTIONS Default request-response count (default: $REQUEST_RESPONSE_INTERACTIONS)
  RSOCKET_HTTP3_REQUEST_STREAM_INTERACTIONS   Default request-stream count (default: $REQUEST_STREAM_INTERACTIONS)
EOF
}

COMMAND="${1:-}"
case "$COMMAND" in
  pong-server)
    prepare_http3_build
    exec gradle_base \
      -DRSOCKET_TEST_HOST="$SERVER_BIND_HOST" \
      -DRSOCKET_TEST_PORT="$PORT" \
      -DRSOCKET_TEST_PATH="$ROUTE_PATH" \
      -I "$TMP_DIR/http3-javaexec-init.gradle" \
      :rsocket-transport-h3:runHttp3PongServer
    ;;
  ping-pong)
    run_ping_pong_test
    ;;
  request-response)
    run_request_response_test "${2:-$REQUEST_RESPONSE_INTERACTIONS}"
    ;;
  request-stream)
    run_request_stream_test "${2:-$REQUEST_STREAM_INTERACTIONS}"
    ;;
  integration)
    run_integration_test
    ;;
  all)
    start_server_background
    run_ping_pong_test
    run_integration_test
    run_request_response_test "$REQUEST_RESPONSE_INTERACTIONS"
    run_request_stream_test "$REQUEST_STREAM_INTERACTIONS"
    ;;
  *)
    usage
    exit 1
    ;;
esac
