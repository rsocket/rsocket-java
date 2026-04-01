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
import io.netty.incubator.codec.http3.Http3;
import io.netty.incubator.codec.quic.QuicSslContext;
import io.netty.incubator.codec.quic.QuicSslContextBuilder;
import io.rsocket.Payload;
import io.rsocket.RSocket;
import io.rsocket.core.RSocketConnector;
import io.rsocket.core.RSocketServer;
import io.rsocket.transport.netty.client.Http3ClientTransport;
import io.rsocket.transport.netty.server.CloseableChannel;
import io.rsocket.transport.netty.server.Http3ServerTransport;
import io.rsocket.util.DefaultPayload;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Publisher;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

class Http3PingPongIntegrationTest {

  @Test
  void shouldReturnPongForPing() throws Exception {
    try (TestContext context =
        TestContext.create(
            new RSocket() {
              @Override
              public Mono<Payload> requestResponse(Payload payload) {
                assertPing(payload);
                return Mono.just(DefaultPayload.create("PONG"));
              }
            })) {
      String response =
          context.client
              .requestResponse(DefaultPayload.create("PING"))
              .map(Http3PingPongIntegrationTest::releaseToString)
              .block(Duration.ofSeconds(10));

      assertThat(response).isEqualTo("PONG");
    }
  }

  @Test
  void shouldReturnPongsForRequestStream() throws Exception {
    try (TestContext context =
        TestContext.create(
            new RSocket() {
              @Override
              public Flux<Payload> requestStream(Payload payload) {
                assertPing(payload);
                return Flux.just(
                    DefaultPayload.create("PONG"),
                    DefaultPayload.create("PONG"),
                    DefaultPayload.create("PONG"));
              }
            })) {
      List<String> responses =
          context.client
              .requestStream(DefaultPayload.create("PING"))
              .map(Http3PingPongIntegrationTest::releaseToString)
              .collectList()
              .block(Duration.ofSeconds(10));

      assertThat(responses).containsExactly("PONG", "PONG", "PONG");
    }
  }

  @Test
  void shouldDeliverPingForFireAndForget() throws Exception {
    CountDownLatch received = new CountDownLatch(1);

    try (TestContext context =
        TestContext.create(
            new RSocket() {
              @Override
              public Mono<Void> fireAndForget(Payload payload) {
                assertPing(payload);
                received.countDown();
                return Mono.empty();
              }
            })) {
      context.client.fireAndForget(DefaultPayload.create("PING")).block(Duration.ofSeconds(10));

      assertThat(received.await(10, TimeUnit.SECONDS)).isTrue();
    }
  }

  @Test
  void shouldReturnPongsForRequestChannel() throws Exception {
    try (TestContext context =
        TestContext.create(
            new RSocket() {
              @Override
              public Flux<Payload> requestChannel(Publisher<Payload> payloads) {
                return Flux.from(payloads)
                    .map(
                        payload -> {
                          assertPing(payload);
                          return DefaultPayload.create("PONG");
                        });
              }
            })) {
      List<String> responses =
          context.client
              .requestChannel(
                  Flux.just(
                      DefaultPayload.create("PING"),
                      DefaultPayload.create("PING"),
                      DefaultPayload.create("PING")))
              .map(Http3PingPongIntegrationTest::releaseToString)
              .collectList()
              .block(Duration.ofSeconds(10));

      assertThat(responses).containsExactlyElementsOf(Arrays.asList("PONG", "PONG", "PONG"));
    }
  }

  private static void assertPing(Payload payload) {
    try {
      assertThat(payload.getDataUtf8()).isEqualTo("PING");
    } finally {
      payload.release();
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
              .applicationProtocols(Http3.supportedApplicationProtocols())
              .build();
      QuicSslContext clientSslContext =
          QuicSslContextBuilder.forClient()
              .trustManager(InsecureTrustManagerFactory.INSTANCE)
              .applicationProtocols(Http3.supportedApplicationProtocols())
              .build();

      Http3TransportConfig serverConfig =
          Http3TransportConfig.builder()
              .path("/rsocket")
              .quicConfig(QuicTransportConfig.builder().sslContext(serverSslContext).build())
              .build();
      Http3TransportConfig clientConfig =
          Http3TransportConfig.builder()
              .path("/rsocket")
              .quicConfig(
                  QuicTransportConfig.builder()
                      .sslContext(clientSslContext)
                      .validateCertificates(false)
                      .build())
              .build();

      CloseableChannel server =
          RSocketServer.create((setup, sendingSocket) -> Mono.just(responder))
              .bind(Http3ServerTransport.create(0).config(serverConfig))
              .block(Duration.ofSeconds(10));

      io.rsocket.RSocket client =
          RSocketConnector.connectWith(
                  Http3ClientTransport.create("127.0.0.1", server.address().getPort())
                      .config(clientConfig))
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
