/*
 * Copyright 2015-2020 the original author or authors.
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

import io.netty.incubator.codec.quic.QuicSslContext;
import java.net.URI;

/** Immutable configuration for QUIC based transports. */
public final class QuicTransportConfig {

  public static final int DEFAULT_PORT = 443;
  public static final String DEFAULT_ALPN = "rsocket";

  private final QuicSslContext sslContext;
  private final String alpn;
  private final boolean secure;
  private final boolean validateCertificates;
  private final long idleTimeoutMillis;
  private final long maxBidirectionalStreams;
  private final long maxData;
  private final long maxStreamDataBidirectionalLocal;
  private final long maxStreamDataBidirectionalRemote;

  private QuicTransportConfig(Builder builder) {
    this.sslContext = builder.sslContext;
    this.alpn = builder.alpn;
    this.secure = builder.secure;
    this.validateCertificates = builder.validateCertificates;
    this.idleTimeoutMillis = builder.idleTimeoutMillis;
    this.maxBidirectionalStreams = builder.maxBidirectionalStreams;
    this.maxData = builder.maxData;
    this.maxStreamDataBidirectionalLocal = builder.maxStreamDataBidirectionalLocal;
    this.maxStreamDataBidirectionalRemote = builder.maxStreamDataBidirectionalRemote;
  }

  public static QuicTransportConfig create() {
    return builder().build();
  }

  public static Builder builder() {
    return new Builder();
  }

  public static QuicTransportConfig from(URI uri) {
    return builder().build();
  }

  public QuicSslContext sslContext() {
    return sslContext;
  }

  public String alpn() {
    return alpn;
  }

  public boolean secure() {
    return secure;
  }

  public boolean validateCertificates() {
    return validateCertificates;
  }

  public long idleTimeoutMillis() {
    return idleTimeoutMillis;
  }

  public long maxBidirectionalStreams() {
    return maxBidirectionalStreams;
  }

  public long maxData() {
    return maxData;
  }

  public long maxStreamDataBidirectionalLocal() {
    return maxStreamDataBidirectionalLocal;
  }

  public long maxStreamDataBidirectionalRemote() {
    return maxStreamDataBidirectionalRemote;
  }

  public Builder mutate() {
    return builder()
        .sslContext(sslContext)
        .alpn(alpn)
        .secure(secure)
        .validateCertificates(validateCertificates)
        .idleTimeoutMillis(idleTimeoutMillis)
        .maxBidirectionalStreams(maxBidirectionalStreams)
        .maxData(maxData)
        .maxStreamDataBidirectionalLocal(maxStreamDataBidirectionalLocal)
        .maxStreamDataBidirectionalRemote(maxStreamDataBidirectionalRemote);
  }

  public static final class Builder {
    private QuicSslContext sslContext;
    private String alpn = DEFAULT_ALPN;
    private boolean secure = true;
    private boolean validateCertificates = true;
    private long idleTimeoutMillis = 30_000;
    private long maxBidirectionalStreams = 1;
    private long maxData = 10_000_000;
    private long maxStreamDataBidirectionalLocal = 1_000_000;
    private long maxStreamDataBidirectionalRemote = 1_000_000;

    public Builder sslContext(QuicSslContext sslContext) {
      this.sslContext = sslContext;
      return this;
    }

    public Builder alpn(String alpn) {
      this.alpn = alpn;
      return this;
    }

    public Builder secure(boolean secure) {
      this.secure = secure;
      return this;
    }

    public Builder validateCertificates(boolean validateCertificates) {
      this.validateCertificates = validateCertificates;
      return this;
    }

    public Builder idleTimeoutMillis(long idleTimeoutMillis) {
      this.idleTimeoutMillis = idleTimeoutMillis;
      return this;
    }

    public Builder maxBidirectionalStreams(long maxBidirectionalStreams) {
      this.maxBidirectionalStreams = maxBidirectionalStreams;
      return this;
    }

    public Builder maxData(long maxData) {
      this.maxData = maxData;
      return this;
    }

    public Builder maxStreamDataBidirectionalLocal(long maxStreamDataBidirectionalLocal) {
      this.maxStreamDataBidirectionalLocal = maxStreamDataBidirectionalLocal;
      return this;
    }

    public Builder maxStreamDataBidirectionalRemote(long maxStreamDataBidirectionalRemote) {
      this.maxStreamDataBidirectionalRemote = maxStreamDataBidirectionalRemote;
      return this;
    }

    public QuicTransportConfig build() {
      return new QuicTransportConfig(this);
    }
  }
}
