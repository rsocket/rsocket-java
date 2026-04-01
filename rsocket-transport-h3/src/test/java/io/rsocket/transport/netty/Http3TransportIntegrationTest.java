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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import io.netty.handler.ssl.util.SelfSignedCertificate;
import io.netty.incubator.codec.http3.Http3;
import io.netty.incubator.codec.quic.QuicSslContext;
import io.netty.incubator.codec.quic.QuicSslContextBuilder;
import io.rsocket.DuplexConnection;
import io.rsocket.transport.netty.client.Http3ClientTransport;
import io.rsocket.transport.netty.server.CloseableChannel;
import io.rsocket.transport.netty.server.Http3ServerTransport;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Sinks;

class Http3TransportIntegrationTest {

  @Test
  void shouldConnectAndExchangeFrames() throws Exception {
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

    Sinks.One<DuplexConnection> accepted = Sinks.one();
    CloseableChannel server =
        Http3ServerTransport.create(0)
            .config(serverConfig)
            .start(
                connection -> {
                  accepted.tryEmitValue(connection);
                  return connection.onClose();
                })
            .block(Duration.ofSeconds(10));

    DuplexConnection client =
        Http3ClientTransport.create("127.0.0.1", server.address().getPort())
            .config(clientConfig)
            .connect()
            .block(Duration.ofSeconds(10));

    DuplexConnection serverConnection = accepted.asMono().block(Duration.ofSeconds(10));

    client.sendFrame(1, Unpooled.wrappedBuffer(new byte[] {4, 3, 2, 1}));
    ByteBuf serverReceived = serverConnection.receive().next().block(Duration.ofSeconds(10));
    try {
      assertThat(serverReceived.readableBytes()).isEqualTo(4);
      assertThat(serverReceived.readByte()).isEqualTo((byte) 4);
      assertThat(serverReceived.readByte()).isEqualTo((byte) 3);
      assertThat(serverReceived.readByte()).isEqualTo((byte) 2);
      assertThat(serverReceived.readByte()).isEqualTo((byte) 1);
    } finally {
      serverReceived.release();
    }

    serverConnection.sendFrame(1, Unpooled.wrappedBuffer(new byte[] {7, 8, 9, 10}));
    ByteBuf clientReceived = client.receive().next().block(Duration.ofSeconds(10));
    try {
      assertThat(clientReceived.readableBytes()).isEqualTo(4);
      assertThat(clientReceived.readByte()).isEqualTo((byte) 7);
      assertThat(clientReceived.readByte()).isEqualTo((byte) 8);
      assertThat(clientReceived.readByte()).isEqualTo((byte) 9);
      assertThat(clientReceived.readByte()).isEqualTo((byte) 10);
    } finally {
      clientReceived.release();
      client.dispose();
      serverConnection.dispose();
      server.dispose();
      certificate.delete();
    }
  }

  @Test
  void shouldFailConnectWhenServerRejectsHandshake() throws Exception {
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
            .path("/wrong")
            .quicConfig(
                QuicTransportConfig.builder()
                    .sslContext(clientSslContext)
                    .validateCertificates(false)
                    .build())
            .build();

    CloseableChannel server =
        Http3ServerTransport.create(0)
            .config(serverConfig)
            .start(connection -> connection.onClose())
            .block(Duration.ofSeconds(10));

    try {
      assertThatThrownBy(
              () ->
                  Http3ClientTransport.create("127.0.0.1", server.address().getPort())
                      .config(clientConfig)
                      .connect()
                      .block(Duration.ofSeconds(10)))
          .hasMessageContaining("HTTP/3 transport rejected with status 404");
    } finally {
      server.dispose();
      certificate.delete();
    }
  }
}
