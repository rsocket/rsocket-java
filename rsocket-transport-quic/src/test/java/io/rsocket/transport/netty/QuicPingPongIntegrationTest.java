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

package io.rsocket.transport.netty;

import static org.assertj.core.api.Assertions.assertThat;

import io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import io.netty.handler.ssl.util.SelfSignedCertificate;
import io.netty.incubator.codec.quic.QuicSslContext;
import io.netty.incubator.codec.quic.QuicSslContextBuilder;
import io.rsocket.Payload;
import io.rsocket.RSocket;
import io.rsocket.core.RSocketConnector;
import io.rsocket.core.RSocketServer;
import io.rsocket.transport.netty.client.QuicClientTransport;
import io.rsocket.transport.netty.server.CloseableChannel;
import io.rsocket.transport.netty.server.QuicServerTransport;
import io.rsocket.util.DefaultPayload;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;

class QuicPingPongIntegrationTest {

  @Test
  void shouldReturnPongForPing() throws Exception {
    AtomicBoolean serverReceivedRequest = new AtomicBoolean();
    try (TestContext context =
        TestContext.create(
            new RSocket() {
              @Override
              public Mono<Payload> requestResponse(Payload payload) {
                serverReceivedRequest.set(true);
                try {
                  assertThat(payload.getDataUtf8()).isEqualTo("PING");
                } finally {
                  payload.release();
                }
                return Mono.just(DefaultPayload.create("PONG"));
              }
            })) {
      Throwable failure = null;
      String response = null;
      try {
        response =
            context.client
                .requestResponse(DefaultPayload.create("PING"))
                .map(QuicPingPongIntegrationTest::releaseToString)
                .block(Duration.ofSeconds(10));
      } catch (Throwable t) {
        failure = t;
      }

      assertThat(serverReceivedRequest)
          .withFailMessage("Server never observed the request before the client timed out")
          .matches(AtomicBoolean::get);
      assertThat(failure).isNull();
      assertThat(response).isEqualTo("PONG");
    }
  }

  private static String releaseToString(Payload payload) {
    try {
      return payload.getDataUtf8();
    } finally {
      payload.release();
    }
  }

  private static final class TestContext implements AutoCloseable {

    private final SelfSignedCertificate certificate;
    private final CloseableChannel server;
    private final io.rsocket.RSocket client;

    private TestContext(
        SelfSignedCertificate certificate, CloseableChannel server, io.rsocket.RSocket client) {
      this.certificate = certificate;
      this.server = server;
      this.client = client;
    }

    static TestContext create(RSocket responder) throws Exception {
      SelfSignedCertificate certificate = new SelfSignedCertificate();
      QuicSslContext serverSslContext =
          QuicSslContextBuilder.forServer(
                  certificate.privateKey(), null, certificate.certificate())
              .applicationProtocols("rsocket")
              .build();
      QuicSslContext clientSslContext =
          QuicSslContextBuilder.forClient()
              .trustManager(InsecureTrustManagerFactory.INSTANCE)
              .applicationProtocols("rsocket")
              .build();

      CloseableChannel server =
          RSocketServer.create((setup, sendingSocket) -> Mono.just(responder))
              .bind(
                  QuicServerTransport.create(0)
                      .config(QuicTransportConfig.builder().sslContext(serverSslContext).build()))
              .block(Duration.ofSeconds(10));

      io.rsocket.RSocket client =
          RSocketConnector.connectWith(
                  QuicClientTransport.create("127.0.0.1", server.address().getPort())
                      .config(
                          QuicTransportConfig.builder()
                              .sslContext(clientSslContext)
                              .validateCertificates(false)
                              .build()))
              .block(Duration.ofSeconds(10));

      return new TestContext(certificate, server, client);
    }

    @Override
    public void close() throws Exception {
      try {
        client.dispose();
      } finally {
        try {
          server.dispose();
        } finally {
          certificate.delete();
        }
      }
    }
  }
}
