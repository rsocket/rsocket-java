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

import java.net.URI;
import java.util.Objects;

/** Immutable configuration for HTTP/3 based transports. */
public final class Http3TransportConfig {

  public static final int DEFAULT_PORT = 443;
  public static final String DEFAULT_PATH = "/rsocket";
  public static final String DEFAULT_METHOD = "POST";
  public static final String DEFAULT_CONTENT_TYPE = "application/rsocket";

  private final QuicTransportConfig quicConfig;
  private final String path;
  private final String method;
  private final String contentType;

  private Http3TransportConfig(Builder builder) {
    this.quicConfig = builder.quicConfig;
    this.path = builder.path;
    this.method = builder.method;
    this.contentType = builder.contentType;
  }

  public static Http3TransportConfig create() {
    return builder().build();
  }

  public static Builder builder() {
    return new Builder();
  }

  public static Http3TransportConfig from(URI uri) {
    final String uriPath = uri.getPath();
    return builder()
        .path(uriPath == null || uriPath.isEmpty() ? DEFAULT_PATH : uriPath)
        .build();
  }

  public QuicTransportConfig quicConfig() {
    return quicConfig;
  }

  public String path() {
    return path;
  }

  public String method() {
    return method;
  }

  public String contentType() {
    return contentType;
  }

  public Builder mutate() {
    return builder()
        .quicConfig(quicConfig)
        .path(path)
        .method(method)
        .contentType(contentType);
  }

  public static final class Builder {
    private QuicTransportConfig quicConfig =
        QuicTransportConfig.builder().alpn("h3").secure(true).build();
    private String path = DEFAULT_PATH;
    private String method = DEFAULT_METHOD;
    private String contentType = DEFAULT_CONTENT_TYPE;

    public Builder quicConfig(QuicTransportConfig quicConfig) {
      this.quicConfig = Objects.requireNonNull(quicConfig, "quicConfig must not be null");
      return this;
    }

    public Builder path(String path) {
      Objects.requireNonNull(path, "path must not be null");
      this.path = path.startsWith("/") ? path : "/" + path;
      return this;
    }

    public Builder method(String method) {
      this.method = Objects.requireNonNull(method, "method must not be null");
      return this;
    }

    public Builder contentType(String contentType) {
      this.contentType = Objects.requireNonNull(contentType, "contentType must not be null");
      return this;
    }

    public Http3TransportConfig build() {
      return new Http3TransportConfig(this);
    }
  }
}
