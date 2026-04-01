/*
 * Copyright 2015-2024 the original author or authors.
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

package io.rsocket.transport.netty;

import io.netty.handler.ssl.util.SelfSignedCertificate;
import io.netty.incubator.codec.http3.Http3;
import io.netty.incubator.codec.quic.QuicSslContext;
import io.netty.incubator.codec.quic.QuicSslContextBuilder;
import io.rsocket.core.RSocketServer;
import io.rsocket.frame.decoder.PayloadDecoder;
import io.rsocket.test.PingHandler;
import io.rsocket.transport.netty.server.Http3ServerTransport;

public final class Http3PongServer {
  private static final String bindAddress = System.getProperty("RSOCKET_TEST_HOST", "127.0.0.1");
  private static final int port =
      Integer.valueOf(
          System.getProperty(
              "RSOCKET_TEST_PORT", String.valueOf(Http3TransportConfig.DEFAULT_PORT)));
  private static final String path =
      System.getProperty("RSOCKET_TEST_PATH", Http3TransportConfig.DEFAULT_PATH);

  public static void main(String... args) throws Exception {
    System.out.println("Starting HTTP/3 ping-pong server");
    System.out.println("bind address: " + bindAddress);
    System.out.println("port: " + port);
    System.out.println("path: " + path);

    SelfSignedCertificate certificate = new SelfSignedCertificate();
    try {
      QuicSslContext serverSslContext =
          QuicSslContextBuilder.forServer(
                  certificate.privateKey(), null, certificate.certificate())
              .applicationProtocols(Http3.supportedApplicationProtocols())
              .build();

      Http3TransportConfig serverConfig =
          Http3TransportConfig.builder()
              .path(path)
              .quicConfig(QuicTransportConfig.builder().sslContext(serverSslContext).build())
              .build();

      RSocketServer.create(new PingHandler())
          .payloadDecoder(PayloadDecoder.ZERO_COPY)
          .bind(Http3ServerTransport.create(bindAddress, port).config(serverConfig))
          .block()
          .onClose()
          .block();
    } finally {
      certificate.delete();
    }
  }
}
