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

package io.rsocket.examples.transport.quic;

import io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import io.netty.handler.ssl.util.SelfSignedCertificate;
import io.netty.incubator.codec.quic.QuicSslContext;
import io.netty.incubator.codec.quic.QuicSslContextBuilder;
import io.rsocket.transport.netty.QuicTransportConfig;
import io.rsocket.transport.netty.client.QuicClientTransport;
import io.rsocket.transport.netty.server.QuicServerTransport;
import java.net.InetSocketAddress;

public final class QuicTransportFactory {

  private static final String DEFAULT_HOST = "127.0.0.1";
  private static final SelfSignedCertificate CERTIFICATE = createCertificate();
  private static final QuicTransportConfig SERVER_CONFIG = createServerConfig();
  private static final QuicTransportConfig CLIENT_CONFIG = createClientConfig();

  static {
    Runtime.getRuntime().addShutdownHook(new Thread(CERTIFICATE::delete));
  }

  private QuicTransportFactory() {}

  public static QuicClientTransport client(int port) {
    return client(DEFAULT_HOST, port);
  }

  public static QuicClientTransport client(String host, int port) {
    return QuicClientTransport.create(host, port).config(CLIENT_CONFIG);
  }

  public static QuicClientTransport client(InetSocketAddress address) {
    return client(address.getHostString(), address.getPort());
  }

  public static QuicServerTransport server(int port) {
    return server(DEFAULT_HOST, port);
  }

  public static QuicServerTransport server(String host, int port) {
    return QuicServerTransport.create(host, port).config(SERVER_CONFIG);
  }

  private static SelfSignedCertificate createCertificate() {
    try {
      return new SelfSignedCertificate();
    } catch (Exception e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  private static QuicTransportConfig createServerConfig() {
    try {
      QuicSslContext serverSslContext =
          QuicSslContextBuilder.forServer(
                  CERTIFICATE.privateKey(), null, CERTIFICATE.certificate())
              .applicationProtocols("rsocket")
              .build();

      return QuicTransportConfig.builder().sslContext(serverSslContext).build();
    } catch (Exception e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  private static QuicTransportConfig createClientConfig() {
    try {
      QuicSslContext clientSslContext =
          QuicSslContextBuilder.forClient()
              .trustManager(InsecureTrustManagerFactory.INSTANCE)
              .applicationProtocols("rsocket")
              .build();

      return QuicTransportConfig.builder()
          .sslContext(clientSslContext)
          .validateCertificates(false)
          .build();
    } catch (Exception e) {
      throw new ExceptionInInitializerError(e);
    }
  }
}
