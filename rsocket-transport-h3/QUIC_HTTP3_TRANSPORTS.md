# QUIC and HTTP/3 transport notes

This module contains the prototype Netty HTTP/3 transport for:

- `h3://` via `Http3ClientTransport` and `Http3ServerTransport`

The shared QUIC transport now lives in the sibling `rsocket-transport-quic` artifact.

## Current HTTP/3 transport contract

The current `h3://` transport uses a long-lived HTTP/3 `POST` request stream:

- path defaults to `/rsocket`
- content type defaults to `application/rsocket`
- the request body carries raw RSocket frames in both directions once the server accepts the stream
- `Http3ClientTransport.connect()` completes only after the client receives a successful response headers frame

This is intentionally narrower than a general-purpose HTTP/3 tunnel, but it is the shape that is currently proven by the local integration tests in this repository.

## Why the transport still uses `POST`

An investigation was done into moving the transport to HTTP/3 `CONNECT`, including:

- switching the request method from `POST` to `CONNECT`
- enabling the HTTP/3 `ENABLE_CONNECT_PROTOCOL` setting on both peers
- trying the newer Netty incubator pair `netty-incubator-codec-http3:0.0.30.Final` and `netty-incubator-codec-classes-quic:0.0.73.Final`
- attempting an extended `CONNECT` request shape with the `:protocol` pseudo-header

Those experiments still caused the request stream to close before the client observed a successful handshake response, so they were not kept in the working transport implementation.

## Upstream findings that matter

The current Netty HTTP/3 codec line does model both regular and extended `CONNECT`, but the details are stricter than a simple method flip:

- regular `CONNECT` expects only `:method` and `:authority`
- extended `CONNECT` expects `:method`, `:scheme`, `:authority`, `:path`, and `:protocol`
- `ENABLE_CONNECT_PROTOCOL` is negotiated through HTTP/3 settings and is disabled by default

In practice, that means a future `CONNECT`-based RSocket transport likely needs a more complete negotiation flow than the current prototype has.

## Good next steps

- keep `POST` as the default transport contract until the `CONNECT` path is validated end-to-end
- if `CONNECT` is revisited, start with a dedicated experiment around response-header timing and remote settings negotiation
- add a focused handshake-level test before changing the public default again

## Repeatable local checks

The repository now includes a small helper script for the HTTP/3 ping/pong fixtures:

- [scripts/http3-pingpong.sh](../scripts/http3-pingpong.sh)

It creates the temporary Gradle init scripts needed to forward `RSOCKET_*` properties into both the
`Test` workers and the `JavaExec`-based pong server task, which makes the local loop repeatable.

Examples:

```bash
./scripts/http3-pingpong.sh integration
./scripts/http3-pingpong.sh pong-server
./scripts/http3-pingpong.sh ping-pong
./scripts/http3-pingpong.sh request-response 1000
./scripts/http3-pingpong.sh request-stream 100
./scripts/http3-pingpong.sh all
```

The `all` command starts the HTTP/3 pong server in the background, waits for the UDP port to bind,
then runs:

- `Http3PingPongIntegrationTest`
- `Http3TransportIntegrationTest`
- `Http3Ping.requestResponseTest`
- `Http3Ping.requestStreamTest`

Useful environment overrides:

- `RSOCKET_HTTP3_PORT`
- `RSOCKET_HTTP3_BIND_HOST`
- `RSOCKET_HTTP3_CLIENT_HOST`
- `RSOCKET_HTTP3_PATH`
- `RSOCKET_HTTP3_REQUEST_RESPONSE_INTERACTIONS`
- `RSOCKET_HTTP3_REQUEST_STREAM_INTERACTIONS`

## Minimal ping-pong example

For the clearest end-to-end HTTP/3 example in the repository, see:

- [Http3PingPongIntegrationTest.java](src/test/java/io/rsocket/transport/netty/Http3PingPongIntegrationTest.java)

That test keeps the scenario intentionally small:

- starts an `Http3ServerTransport`
- sends `"PING"` from the client with `requestResponse`
- asserts the server receives `"PING"`
- returns `"PONG"`
- asserts the client receives `"PONG"`

You can run just that test with:

```bash
JAVA_HOME=$(/usr/libexec/java_home -v 13) ./gradlew --no-daemon --console=plain \
  :rsocket-transport-h3:test \
  --tests 'io.rsocket.transport.netty.Http3PingPongIntegrationTest'
```
