package io.rsocket.transport.netty.client;

import static org.assertj.core.api.Assertions.assertThat;

import io.rsocket.transport.netty.QuicTransportConfig;
import java.net.URI;
import org.junit.jupiter.api.Test;

class QuicClientTransportTest {

  @Test
  void shouldApplyQuicDefaultsFromUri() {
    QuicClientTransport transport = QuicClientTransport.create(URI.create("quic://localhost"));

    assertThat(transport.configuration().secure()).isTrue();
    assertThat(transport.configuration().alpn()).isEqualTo(QuicTransportConfig.DEFAULT_ALPN);
  }
}
