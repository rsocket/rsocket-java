package io.rsocket.transport.netty.client;

import static org.assertj.core.api.Assertions.assertThat;

import io.rsocket.transport.netty.Http3TransportConfig;
import java.net.URI;
import org.junit.jupiter.api.Test;

class Http3ClientTransportTest {

  @Test
  void shouldDerivePathFromUri() {
    Http3ClientTransport transport = Http3ClientTransport.create(URI.create("h3://localhost/demo"));

    assertThat(transport.configuration().path()).isEqualTo("/demo");
    assertThat(transport.configuration().contentType())
        .isEqualTo(Http3TransportConfig.DEFAULT_CONTENT_TYPE);
  }
}
