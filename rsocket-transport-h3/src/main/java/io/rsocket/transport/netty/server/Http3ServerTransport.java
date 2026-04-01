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
import io.rsocket.transport.netty.Http3TransportConfig;
import io.rsocket.transport.netty.internal.Http3TransportBootstrap;
import java.net.InetSocketAddress;
import java.util.Objects;
import reactor.core.publisher.Mono;

/**
 * An implementation of {@link ServerTransport} that connects to a {@link ClientTransport} over
 * HTTP/3.
 */
public final class Http3ServerTransport implements ServerTransport<CloseableChannel> {

  private final String bindAddress;
  private final int port;
  private final Http3TransportConfig config;

  private Http3ServerTransport(String bindAddress, int port, Http3TransportConfig config) {
    this.bindAddress = Objects.requireNonNull(bindAddress, "bindAddress must not be null");
    this.port = port;
    this.config = Objects.requireNonNull(config, "config must not be null");
  }

  public static Http3ServerTransport create(int port) {
    return create("localhost", port);
  }

  public static Http3ServerTransport create(String bindAddress, int port) {
    return new Http3ServerTransport(bindAddress, port, Http3TransportConfig.create());
  }

  public static Http3ServerTransport create(InetSocketAddress address) {
    Objects.requireNonNull(address, "address must not be null");
    return create(address.getHostString(), address.getPort());
  }

  public Http3ServerTransport config(Http3TransportConfig config) {
    return new Http3ServerTransport(bindAddress, port, config);
  }

  public Http3TransportConfig configuration() {
    return config;
  }

  @Override
  public Mono<CloseableChannel> start(ConnectionAcceptor acceptor) {
    Objects.requireNonNull(acceptor, "acceptor must not be null");
    return Http3TransportBootstrap.bindServer(bindAddress, port, config, acceptor);
  }
}
