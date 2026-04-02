/*
 * Copyright 2015-2020 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.rsocket.transport.netty.client;

import io.rsocket.DuplexConnection;
import io.rsocket.transport.ClientTransport;
import io.rsocket.transport.ServerTransport;
import io.rsocket.transport.netty.Http3TransportConfig;
import io.rsocket.transport.netty.internal.Http3TransportBootstrap;
import java.net.URI;
import java.util.Objects;
import reactor.core.publisher.Mono;

/**
 * An implementation of {@link ClientTransport} that connects to a {@link ServerTransport} over
 * HTTP/3.
 */
public final class Http3ClientTransport implements ClientTransport {

  private final String host;
  private final int port;
  private final Http3TransportConfig config;

  private Http3ClientTransport(String host, int port, Http3TransportConfig config) {
    this.host = Objects.requireNonNull(host, "host must not be null");
    this.port = port;
    this.config = Objects.requireNonNull(config, "config must not be null");
  }

  public static Http3ClientTransport create(String host, int port) {
    return new Http3ClientTransport(host, port, Http3TransportConfig.create());
  }

  public static Http3ClientTransport create(URI uri) {
    Objects.requireNonNull(uri, "uri must not be null");
    return new Http3ClientTransport(
        uri.getHost(), uri.getPort() == -1 ? Http3TransportConfig.DEFAULT_PORT : uri.getPort(),
        Http3TransportConfig.from(uri));
  }

  public Http3ClientTransport config(Http3TransportConfig config) {
    return new Http3ClientTransport(host, port, config);
  }

  public Http3TransportConfig configuration() {
    return config;
  }

  @Override
  public Mono<DuplexConnection> connect() {
    return Http3TransportBootstrap.connectClient(host, port, config);
  }
}
