/*
 * Copyright 2015-2026 the original author or authors.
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

package io.rsocket.examples.transport.h3;

import io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import io.netty.handler.ssl.util.SelfSignedCertificate;
import io.netty.incubator.codec.http3.Http3;
import io.netty.incubator.codec.quic.QuicSslContext;
import io.netty.incubator.codec.quic.QuicSslContextBuilder;
import io.rsocket.transport.netty.Http3TransportConfig;
import io.rsocket.transport.netty.QuicTransportConfig;
import io.rsocket.transport.netty.client.Http3ClientTransport;
import io.rsocket.transport.netty.server.Http3ServerTransport;
import java.net.InetSocketAddress;

public final class Http3TransportFactory {

  private static final String DEFAULT_HOST = "localhost";
  private static final String DEFAULT_PATH = "/rsocket";
  private static final SelfSignedCertificate CERTIFICATE = createCertificate();
  private static final Http3TransportConfig SERVER_CONFIG = createServerConfig();
  private static final Http3TransportConfig CLIENT_CONFIG = createClientConfig();

  static {
    Runtime.getRuntime().addShutdownHook(new Thread(CERTIFICATE::delete));
  }

  private Http3TransportFactory() {}

  public static Http3ClientTransport client(int port) {
    return client(DEFAULT_HOST, port);
  }

  public static Http3ClientTransport client(String host, int port) {
    return Http3ClientTransport.create(host, port).config(CLIENT_CONFIG);
  }

  public static Http3ClientTransport client(InetSocketAddress address) {
    return client(address.getHostString(), address.getPort());
  }

  public static Http3ServerTransport server(int port) {
    return server(DEFAULT_HOST, port);
  }

  public static Http3ServerTransport server(String host, int port) {
    return Http3ServerTransport.create(host, port).config(SERVER_CONFIG);
  }

  private static SelfSignedCertificate createCertificate() {
    try {
      return new SelfSignedCertificate();
    } catch (Exception e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  private static Http3TransportConfig createServerConfig() {
    try {
      QuicSslContext serverSslContext =
          QuicSslContextBuilder.forServer(
                  CERTIFICATE.privateKey(), null, CERTIFICATE.certificate())
              .applicationProtocols(Http3.supportedApplicationProtocols())
              .build();

      return Http3TransportConfig.builder()
          .path(DEFAULT_PATH)
          .quicConfig(QuicTransportConfig.builder().sslContext(serverSslContext).build())
          .build();
    } catch (Exception e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  private static Http3TransportConfig createClientConfig() {
    try {
      QuicSslContext clientSslContext =
          QuicSslContextBuilder.forClient()
              .trustManager(InsecureTrustManagerFactory.INSTANCE)
              .applicationProtocols(Http3.supportedApplicationProtocols())
              .build();

      return Http3TransportConfig.builder()
          .path(DEFAULT_PATH)
          .quicConfig(
              QuicTransportConfig.builder()
                  .sslContext(clientSslContext)
                  .validateCertificates(false)
                  .build())
          .build();
    } catch (Exception e) {
      throw new ExceptionInInitializerError(e);
    }
  }
}
