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

package io.rsocket.transport.netty.internal;

import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioDatagramChannel;
import io.netty.incubator.codec.http3.DefaultHttp3HeadersFrame;
import io.netty.incubator.codec.http3.Http3;
import io.netty.incubator.codec.http3.Http3ClientConnectionHandler;
import io.netty.incubator.codec.http3.Http3DataFrame;
import io.netty.incubator.codec.http3.Http3HeadersFrame;
import io.netty.incubator.codec.http3.Http3RequestStreamInboundHandler;
import io.netty.incubator.codec.http3.Http3ServerConnectionHandler;
import io.netty.incubator.codec.quic.InsecureQuicTokenHandler;
import io.netty.incubator.codec.quic.Quic;
import io.netty.incubator.codec.quic.QuicChannel;
import io.netty.incubator.codec.quic.QuicSslContext;
import io.netty.incubator.codec.quic.QuicSslContextBuilder;
import io.netty.incubator.codec.quic.QuicStreamChannel;
import io.rsocket.DuplexConnection;
import io.rsocket.transport.ServerTransport.ConnectionAcceptor;
import io.rsocket.transport.netty.Http3DuplexConnection;
import io.rsocket.transport.netty.Http3TransportConfig;
import io.rsocket.transport.netty.server.CloseableChannel;
import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;
import reactor.core.publisher.Sinks;
import reactor.core.publisher.Mono;
import reactor.netty.Connection;

public final class Http3TransportBootstrap {
  private Http3TransportBootstrap() {}

  public static Mono<DuplexConnection> connectClient(
      String host, int port, Http3TransportConfig config) {
    return Mono.create(
        sink -> {
          Quic.ensureAvailability();

          final EventLoopGroup group = new NioEventLoopGroup(1);
          final ChannelFuture bindFuture;
          try {
            bindFuture =
                new Bootstrap()
                    .group(group)
                    .channel(NioDatagramChannel.class)
                    .handler(
                        Http3.newQuicClientCodecBuilder()
                            .sslContext(createClientSslContext(config))
                            .maxIdleTimeout(
                                config.quicConfig().idleTimeoutMillis(), TimeUnit.MILLISECONDS)
                            .initialMaxData(config.quicConfig().maxData())
                            .initialMaxStreamDataBidirectionalLocal(
                                config.quicConfig().maxStreamDataBidirectionalLocal())
                            .initialMaxStreamDataBidirectionalRemote(
                                config.quicConfig().maxStreamDataBidirectionalRemote())
                            .build())
                    .bind(0);
          } catch (Exception e) {
            group.shutdownGracefully();
            sink.error(e);
            return;
          }

          bindFuture.addListener(
              future -> {
                if (!future.isSuccess()) {
                  group.shutdownGracefully();
                  sink.error(future.cause());
                  return;
                }

                final Channel datagramChannel = ((ChannelFuture) future).channel();
                QuicChannel.newBootstrap(datagramChannel)
                    .handler(new Http3ClientConnectionHandler())
                    .remoteAddress(new InetSocketAddress(host, port))
                    .connect()
                    .addListener(
                        quicFuture -> {
                          if (!quicFuture.isSuccess()) {
                            datagramChannel.close();
                            group.shutdownGracefully();
                            sink.error(quicFuture.cause());
                            return;
                          }

                          final QuicChannel quicChannel = (QuicChannel) quicFuture.getNow();
                          final Http3DuplexConnection[] holder = new Http3DuplexConnection[1];
                          final Sinks.One<Http3DuplexConnection> established = Sinks.one();

                          Http3.newRequestStream(
                                  quicChannel,
                                  new Http3RequestStreamInboundHandler() {
                                    @Override
                                    protected void channelRead(
                                        ChannelHandlerContext ctx, Http3HeadersFrame frame) {
                                      if (!isSuccessful(frame)) {
                                        IllegalStateException error =
                                            new IllegalStateException(
                                                "HTTP/3 transport rejected with status "
                                                    + frame.headers().status());
                                        established.tryEmitError(error);
                                        if (holder[0] != null) {
                                          holder[0].handleError(error);
                                        }
                                        ctx.close();
                                        return;
                                      }

                                      if (holder[0] != null) {
                                        established.tryEmitValue(holder[0]);
                                        holder[0].handleHeaders(frame);
                                      }
                                    }

                                    @Override
                                    protected void channelRead(
                                        ChannelHandlerContext ctx, Http3DataFrame frame) {
                                      if (holder[0] != null) {
                                        holder[0].handleData(frame);
                                      } else {
                                        frame.release();
                                      }
                                    }

                                    @Override
                                    protected void channelInputClosed(ChannelHandlerContext ctx) {
                                      if (holder[0] != null) {
                                        holder[0].handleInputClosed();
                                      } else {
                                        established.tryEmitError(
                                            new IllegalStateException(
                                                "HTTP/3 transport closed before handshake completed"));
                                      }
                                    }

                                    @Override
                                    public void exceptionCaught(
                                        ChannelHandlerContext ctx, Throwable cause) {
                                      established.tryEmitError(cause);
                                      if (holder[0] != null) {
                                        holder[0].handleError(cause);
                                      } else {
                                        sink.error(cause);
                                      }
                                    }
                                  })
                              .addListener(
                                  streamFuture -> {
                                    if (!streamFuture.isSuccess()) {
                                      quicChannel.close();
                                      datagramChannel.close();
                                      group.shutdownGracefully();
                                      sink.error(streamFuture.cause());
                                      return;
                                    }

                                    final QuicStreamChannel streamChannel =
                                        (QuicStreamChannel) streamFuture.getNow();
                                    final Http3DuplexConnection connection =
                                        new Http3DuplexConnection("client", streamChannel);
                                    holder[0] = connection;

                                    sendRequestHeaders(streamChannel, host, port, config)
                                        .addListener(
                                            requestFuture -> {
                                              if (!requestFuture.isSuccess()) {
                                                quicChannel.close();
                                                datagramChannel.close();
                                                group.shutdownGracefully();
                                                sink.error(requestFuture.cause());
                                                return;
                                              }
                                              established
                                                  .asMono()
                                                  .subscribe(
                                                      sink::success,
                                                      error -> {
                                                        quicChannel.close();
                                                        datagramChannel.close();
                                                        group.shutdownGracefully();
                                                        sink.error(error);
                                                      });
                                            });

                                    streamChannel
                                        .closeFuture()
                                        .addListener(
                                            __ -> {
                                              quicChannel.close();
                                              datagramChannel.close();
                                              group.shutdownGracefully();
                                            });
                                  });
                        });
              });
        });
  }

  public static Mono<CloseableChannel> bindServer(
      String bindAddress, int port, Http3TransportConfig config, ConnectionAcceptor acceptor) {
    return Mono.create(
        sink -> {
          Quic.ensureAvailability();

          final EventLoopGroup group = new NioEventLoopGroup(1);
          final ChannelFuture bindFuture;
          try {
            bindFuture =
                new Bootstrap()
                    .group(group)
                    .channel(NioDatagramChannel.class)
                    .handler(
                        Http3.newQuicServerCodecBuilder()
                            .sslContext(createServerSslContext(config))
                            .maxIdleTimeout(
                                config.quicConfig().idleTimeoutMillis(), TimeUnit.MILLISECONDS)
                            .initialMaxData(config.quicConfig().maxData())
                            .initialMaxStreamDataBidirectionalLocal(
                                config.quicConfig().maxStreamDataBidirectionalLocal())
                            .initialMaxStreamDataBidirectionalRemote(
                                config.quicConfig().maxStreamDataBidirectionalRemote())
                            .initialMaxStreamsBidirectional(
                                config.quicConfig().maxBidirectionalStreams())
                            .tokenHandler(InsecureQuicTokenHandler.INSTANCE)
                            .handler(
                                new ChannelInitializer<QuicChannel>() {
                                  @Override
                                  protected void initChannel(QuicChannel ch) {
                                    ch.pipeline()
                                        .addLast(
                                            new Http3ServerConnectionHandler(
                                                new ChannelInitializer<QuicStreamChannel>() {
                                                  @Override
                                                  protected void initChannel(
                                                      QuicStreamChannel ch) {
                                                    final Http3DuplexConnection connection =
                                                        new Http3DuplexConnection("server", ch);
                                                    ch.pipeline()
                                                        .addLast(
                                                            new ServerStreamHandler(
                                                                config, connection, acceptor));
                                                  }
                                                }));
                                  }
                                })
                            .build())
                    .bind(new InetSocketAddress(bindAddress, port));
          } catch (Exception e) {
            group.shutdownGracefully();
            sink.error(e);
            return;
          }

          bindFuture.addListener(
              future -> {
                if (!future.isSuccess()) {
                  group.shutdownGracefully();
                  sink.error(future.cause());
                  return;
                }

                final Channel datagramChannel = ((ChannelFuture) future).channel();
                datagramChannel.closeFuture().addListener(__ -> group.shutdownGracefully());
                sink.success(CloseableChannel.from(Connection.from(datagramChannel)));
              });
        });
  }

  private static QuicSslContext createClientSslContext(Http3TransportConfig config) throws Exception {
    if (config.quicConfig().sslContext() != null) {
      return config.quicConfig().sslContext();
    }

    QuicSslContextBuilder builder =
        QuicSslContextBuilder.forClient().applicationProtocols(Http3.supportedApplicationProtocols());
    if (!config.quicConfig().validateCertificates()) {
      builder.trustManager(io.netty.handler.ssl.util.InsecureTrustManagerFactory.INSTANCE);
    }
    return builder.build();
  }

  private static QuicSslContext createServerSslContext(Http3TransportConfig config) {
    if (config.quicConfig().sslContext() == null) {
      throw new IllegalStateException(
          "HTTP/3 server requires an explicit QuicSslContext configured via Http3TransportConfig");
    }
    return config.quicConfig().sslContext();
  }

  private static ChannelFuture sendRequestHeaders(
      QuicStreamChannel streamChannel, String host, int port, Http3TransportConfig config) {
    DefaultHttp3HeadersFrame frame = new DefaultHttp3HeadersFrame();
    frame.headers()
        .method(config.method())
        .path(config.path())
        .authority(host + ":" + port)
        .scheme("https")
        .add("content-type", config.contentType());
    return streamChannel.writeAndFlush(frame);
  }

  private static boolean isSuccessful(Http3HeadersFrame frame) {
    CharSequence status = frame.headers().status();
    return status != null && status.length() > 0 && status.charAt(0) == '2';
  }

  private static boolean matches(Http3HeadersFrame frame, Http3TransportConfig config) {
    CharSequence method = frame.headers().method();
    CharSequence path = frame.headers().path();
    CharSequence contentType = frame.headers().get("content-type");
    return method != null
        && path != null
        && config.method().contentEquals(method)
        && config.path().contentEquals(path)
        && (contentType == null || config.contentType().contentEquals(contentType));
  }

  private static final class ServerStreamHandler extends Http3RequestStreamInboundHandler {
    private final Http3TransportConfig config;
    private final Http3DuplexConnection connection;
    private final ConnectionAcceptor acceptor;
    private boolean established;

    private ServerStreamHandler(
        Http3TransportConfig config, Http3DuplexConnection connection, ConnectionAcceptor acceptor) {
      this.config = config;
      this.connection = connection;
      this.acceptor = acceptor;
    }

    @Override
    protected void channelRead(ChannelHandlerContext ctx, Http3HeadersFrame frame) {
      if (!established) {
        if (!matches(frame, config)) {
          DefaultHttp3HeadersFrame response = new DefaultHttp3HeadersFrame();
          response.headers().status("404");
          ctx.writeAndFlush(response).addListener(QuicStreamChannel.SHUTDOWN_OUTPUT);
          ctx.close();
          return;
        }

        DefaultHttp3HeadersFrame response = new DefaultHttp3HeadersFrame();
        response.headers().status("200").add("content-type", config.contentType());
        ctx.writeAndFlush(response);
        established = true;
        acceptor.apply(connection).subscribe(null, t -> ctx.close());
        connection.onClose().doFinally(__ -> ctx.close()).subscribe();
        return;
      }

      connection.handleHeaders(frame);
    }

    @Override
    protected void channelRead(ChannelHandlerContext ctx, Http3DataFrame frame) {
      if (established) {
        connection.handleData(frame);
      } else {
        frame.release();
      }
    }

    @Override
    protected void channelInputClosed(ChannelHandlerContext ctx) {
      connection.handleInputClosed();
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
      connection.handleError(cause);
      ctx.close();
    }
  }
}
