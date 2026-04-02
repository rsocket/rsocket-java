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

import io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import io.netty.incubator.codec.http3.Http3;
import io.netty.incubator.codec.quic.QuicSslContext;
import io.netty.incubator.codec.quic.QuicSslContextBuilder;
import io.rsocket.RSocket;
import io.rsocket.core.RSocketConnector;
import io.rsocket.frame.decoder.PayloadDecoder;
import io.rsocket.test.PerfTest;
import io.rsocket.test.PingClient;
import io.rsocket.transport.netty.client.Http3ClientTransport;
import java.time.Duration;
import org.HdrHistogram.Recorder;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;

@PerfTest
public final class Http3Ping {
  private static final int INTERACTIONS_COUNT =
      Integer.valueOf(System.getProperty("RSOCKET_HTTP3_INTERACTIONS", "1000000000"));
  private static final String host = System.getProperty("RSOCKET_TEST_HOST", "127.0.0.1");
  private static final int port =
      Integer.valueOf(
          System.getProperty(
              "RSOCKET_TEST_PORT", String.valueOf(Http3TransportConfig.DEFAULT_PORT)));
  private static final String path =
      System.getProperty("RSOCKET_TEST_PATH", Http3TransportConfig.DEFAULT_PATH);

  @BeforeEach
  void setUp() {
    System.out.println("Starting ping-pong test (HTTP/3 transport)");
    System.out.println("host: " + host);
    System.out.println("port: " + port);
    System.out.println("path: " + path);
  }

  @Test
  void requestResponseTest() throws Exception {
    PingClient pingClient = newPingClient();
    Recorder recorder = pingClient.startTracker(Duration.ofSeconds(1));

    pingClient
        .requestResponsePingPong(INTERACTIONS_COUNT, recorder)
        .doOnTerminate(() -> System.out.println("Sent " + INTERACTIONS_COUNT + " messages."))
        .blockLast();
  }

  @Test
  void requestStreamTest() throws Exception {
    PingClient pingClient = newPingClient();
    Recorder recorder = pingClient.startTracker(Duration.ofSeconds(1));

    pingClient
        .requestStreamPingPong(INTERACTIONS_COUNT, recorder)
        .doOnTerminate(() -> System.out.println("Sent " + INTERACTIONS_COUNT + " messages."))
        .blockLast();
  }

  private static PingClient newPingClient() throws Exception {
    QuicSslContext clientSslContext =
        QuicSslContextBuilder.forClient()
            .trustManager(InsecureTrustManagerFactory.INSTANCE)
            .applicationProtocols(Http3.supportedApplicationProtocols())
            .build();

    Http3TransportConfig clientConfig =
        Http3TransportConfig.builder()
            .path(path)
            .quicConfig(
                QuicTransportConfig.builder()
                    .sslContext(clientSslContext)
                    .validateCertificates(false)
                    .build())
            .build();

    Mono<RSocket> rSocket =
        RSocketConnector.create()
            .payloadDecoder(PayloadDecoder.ZERO_COPY)
            .keepAlive(Duration.ofMinutes(1), Duration.ofMinutes(30))
            .connect(Http3ClientTransport.create(host, port).config(clientConfig));

    return new PingClient(rSocket);
  }
}
