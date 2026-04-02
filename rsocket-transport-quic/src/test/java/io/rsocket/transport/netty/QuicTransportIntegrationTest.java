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

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import io.netty.handler.ssl.util.SelfSignedCertificate;
import io.netty.incubator.codec.quic.QuicSslContext;
import io.netty.incubator.codec.quic.QuicSslContextBuilder;
import io.rsocket.DuplexConnection;
import io.rsocket.transport.netty.client.QuicClientTransport;
import io.rsocket.transport.netty.server.CloseableChannel;
import io.rsocket.transport.netty.server.QuicServerTransport;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Sinks;

class QuicTransportIntegrationTest {

  @Test
  void shouldConnectAndExchangeFrames() throws Exception {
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

    Sinks.One<DuplexConnection> accepted = Sinks.one();
    CloseableChannel server =
        QuicServerTransport.create(0)
            .config(QuicTransportConfig.builder().sslContext(serverSslContext).build())
            .start(
                connection -> {
                  accepted.tryEmitValue(connection);
                  return connection.onClose();
                })
            .block(Duration.ofSeconds(10));

    DuplexConnection client =
        QuicClientTransport.create("127.0.0.1", server.address().getPort())
            .config(
                QuicTransportConfig.builder()
                    .sslContext(clientSslContext)
                    .validateCertificates(false)
                    .build())
            .connect()
            .block(Duration.ofSeconds(10));

    client.sendFrame(1, Unpooled.wrappedBuffer(new byte[] {9, 8, 7, 6}));
    DuplexConnection serverConnection = accepted.asMono().block(Duration.ofSeconds(10));

    ByteBuf serverReceived = serverConnection.receive().next().block(Duration.ofSeconds(10));
    try {
      assertThat(serverReceived.readableBytes()).isEqualTo(4);
      assertThat(serverReceived.readByte()).isEqualTo((byte) 9);
      assertThat(serverReceived.readByte()).isEqualTo((byte) 8);
      assertThat(serverReceived.readByte()).isEqualTo((byte) 7);
      assertThat(serverReceived.readByte()).isEqualTo((byte) 6);
    } finally {
      serverReceived.release();
    }

    serverConnection.sendFrame(1, Unpooled.wrappedBuffer(new byte[] {1, 2, 3, 4}));
    ByteBuf received = client.receive().next().block(Duration.ofSeconds(10));
    try {
      assertThat(received.readableBytes()).isEqualTo(4);
      assertThat(received.readByte()).isEqualTo((byte) 1);
      assertThat(received.readByte()).isEqualTo((byte) 2);
      assertThat(received.readByte()).isEqualTo((byte) 3);
      assertThat(received.readByte()).isEqualTo((byte) 4);
    } finally {
      received.release();
      client.dispose();
      serverConnection.dispose();
      server.dispose();
      certificate.delete();
    }
  }

  @Test
  void shouldReceiveMultipleFramesFromClient() throws Exception {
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

    Sinks.One<DuplexConnection> accepted = Sinks.one();
    CloseableChannel server =
        QuicServerTransport.create(0)
            .config(QuicTransportConfig.builder().sslContext(serverSslContext).build())
            .start(
                connection -> {
                  accepted.tryEmitValue(connection);
                  return connection.onClose();
                })
            .block(Duration.ofSeconds(10));

    DuplexConnection client =
        QuicClientTransport.create("127.0.0.1", server.address().getPort())
            .config(
                QuicTransportConfig.builder()
                    .sslContext(clientSslContext)
                    .validateCertificates(false)
                    .build())
            .connect()
            .block(Duration.ofSeconds(10));

    client.sendFrame(1, Unpooled.wrappedBuffer(new byte[] {1, 2, 3, 4}));
    client.sendFrame(3, Unpooled.wrappedBuffer(new byte[] {5, 6, 7, 8}));

    DuplexConnection serverConnection = accepted.asMono().block(Duration.ofSeconds(10));

    java.util.List<ByteBuf> received =
        serverConnection.receive().take(2).collectList().block(Duration.ofSeconds(10));
    assertThat(received).hasSize(2);
    ByteBuf first = received.get(0);
    ByteBuf second = received.get(1);

    try {
      assertThat(first.readableBytes()).isEqualTo(4);
      assertThat(first.readByte()).isEqualTo((byte) 1);
      assertThat(first.readByte()).isEqualTo((byte) 2);
      assertThat(first.readByte()).isEqualTo((byte) 3);
      assertThat(first.readByte()).isEqualTo((byte) 4);

      assertThat(second.readableBytes()).isEqualTo(4);
      assertThat(second.readByte()).isEqualTo((byte) 5);
      assertThat(second.readByte()).isEqualTo((byte) 6);
      assertThat(second.readByte()).isEqualTo((byte) 7);
      assertThat(second.readByte()).isEqualTo((byte) 8);
    } finally {
      first.release();
      second.release();
      client.dispose();
      serverConnection.dispose();
      server.dispose();
      certificate.delete();
    }
  }
}
