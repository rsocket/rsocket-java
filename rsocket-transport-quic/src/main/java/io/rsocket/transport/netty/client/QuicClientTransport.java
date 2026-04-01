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
import io.rsocket.transport.netty.QuicTransportConfig;
import io.rsocket.transport.netty.internal.QuicTransportBootstrap;
import java.net.InetSocketAddress;
import java.net.URI;
import java.util.Objects;
import reactor.core.publisher.Mono;

/**
 * An implementation of {@link ClientTransport} that connects to a {@link ServerTransport} via
 * QUIC.
 */
public final class QuicClientTransport implements ClientTransport {

  private final String host;
  private final int port;
  private final QuicTransportConfig config;

  private QuicClientTransport(String host, int port, QuicTransportConfig config) {
    this.host = Objects.requireNonNull(host, "host must not be null");
    this.port = port;
    this.config = Objects.requireNonNull(config, "config must not be null");
  }

  public static QuicClientTransport create(int port) {
    return create("localhost", port);
  }

  public static QuicClientTransport create(String bindAddress, int port) {
    return new QuicClientTransport(bindAddress, port, QuicTransportConfig.create());
  }

  public static QuicClientTransport create(InetSocketAddress address) {
    Objects.requireNonNull(address, "address must not be null");
    return create(address.getHostString(), address.getPort());
  }

  public static QuicClientTransport create(URI uri) {
    Objects.requireNonNull(uri, "uri must not be null");
    return new QuicClientTransport(
        uri.getHost(), uri.getPort() == -1 ? QuicTransportConfig.DEFAULT_PORT : uri.getPort(),
        QuicTransportConfig.from(uri));
  }

  public QuicClientTransport config(QuicTransportConfig config) {
    return new QuicClientTransport(host, port, config);
  }

  public QuicTransportConfig configuration() {
    return config;
  }

  @Override
  public Mono<DuplexConnection> connect() {
    return QuicTransportBootstrap.connectClient(host, port, config);
  }
}
