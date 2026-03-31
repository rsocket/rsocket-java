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

package io.rsocket.transport.netty.server;

import io.rsocket.transport.ClientTransport;
import io.rsocket.transport.ServerTransport;
import io.rsocket.transport.netty.QuicTransportConfig;
import io.rsocket.transport.netty.internal.QuicTransportBootstrap;
import java.net.InetSocketAddress;
import java.util.Objects;
import reactor.core.publisher.Mono;

/**
 * An implementation of {@link ServerTransport} that connects to a {@link ClientTransport} via
 * QUIC.
 */
public final class QuicServerTransport implements ServerTransport<CloseableChannel> {

  private final String bindAddress;
  private final int port;
  private final QuicTransportConfig config;

  private QuicServerTransport(String bindAddress, int port, QuicTransportConfig config) {
    this.bindAddress = Objects.requireNonNull(bindAddress, "bindAddress must not be null");
    this.port = port;
    this.config = Objects.requireNonNull(config, "config must not be null");
  }

  public static QuicServerTransport create(int port) {
    return create("localhost", port);
  }

  public static QuicServerTransport create(String bindAddress, int port) {
    return new QuicServerTransport(bindAddress, port, QuicTransportConfig.create());
  }

  public static QuicServerTransport create(InetSocketAddress address) {
    Objects.requireNonNull(address, "address must not be null");
    return create(address.getHostString(), address.getPort());
  }

  public QuicServerTransport config(QuicTransportConfig config) {
    return new QuicServerTransport(bindAddress, port, config);
  }

  public QuicTransportConfig configuration() {
    return config;
  }

  @Override
  public Mono<CloseableChannel> start(ConnectionAcceptor acceptor) {
    Objects.requireNonNull(acceptor, "acceptor must not be null");
    return QuicTransportBootstrap.bindServer(bindAddress, port, config, acceptor);
  }
}
