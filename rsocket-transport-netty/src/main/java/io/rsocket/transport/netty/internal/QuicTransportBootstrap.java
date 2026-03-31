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
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioDatagramChannel;
import io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import io.netty.incubator.codec.quic.InsecureQuicTokenHandler;
import io.netty.incubator.codec.quic.Quic;
import io.netty.incubator.codec.quic.QuicChannel;
import io.netty.incubator.codec.quic.QuicClientCodecBuilder;
import io.netty.incubator.codec.quic.QuicServerCodecBuilder;
import io.netty.incubator.codec.quic.QuicSslContext;
import io.netty.incubator.codec.quic.QuicSslContextBuilder;
import io.netty.incubator.codec.quic.QuicStreamChannel;
import io.netty.incubator.codec.quic.QuicStreamType;
import io.rsocket.DuplexConnection;
import io.rsocket.transport.ServerTransport.ConnectionAcceptor;
import io.rsocket.transport.netty.QuicDuplexConnection;
import io.rsocket.transport.netty.QuicTransportConfig;
import io.rsocket.transport.netty.server.CloseableChannel;
import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;
import reactor.netty.Connection;
import reactor.core.publisher.Mono;

public final class QuicTransportBootstrap {

  private QuicTransportBootstrap() {}

  public static Mono<DuplexConnection> connectClient(
      String host, int port, QuicTransportConfig config) {
    return Mono.create(
        sink -> {
          Quic.ensureAvailability();

          final EventLoopGroup group = new NioEventLoopGroup(1);
          final ChannelHandler codec;
          try {
            codec =
                new QuicClientCodecBuilder()
                    .sslContext(createClientSslContext(config))
                    .maxIdleTimeout(config.idleTimeoutMillis(), TimeUnit.MILLISECONDS)
                    .initialMaxData(config.maxData())
                    .initialMaxStreamDataBidirectionalLocal(config.maxStreamDataBidirectionalLocal())
                    .initialMaxStreamDataBidirectionalRemote(config.maxStreamDataBidirectionalRemote())
                    .build();
          } catch (Exception e) {
            group.shutdownGracefully();
            sink.error(e);
            return;
          }

          new Bootstrap()
              .group(group)
              .channel(NioDatagramChannel.class)
              .handler(codec)
              .bind(0)
              .addListener(
                  bindFuture -> {
                    if (!bindFuture.isSuccess()) {
                      group.shutdownGracefully();
                      sink.error(bindFuture.cause());
                      return;
                    }

                    final Channel datagramChannel = ((ChannelFuture) bindFuture).channel();
                    QuicChannel.newBootstrap(datagramChannel)
                        .handler(NOOP_HANDLER)
                        .streamHandler(NOOP_HANDLER)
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
                              quicChannel
                                  .createStream(QuicStreamType.BIDIRECTIONAL, null)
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

                                        final DuplexConnection connection =
                                            new QuicDuplexConnection("client", streamChannel);

                                        streamChannel
                                            .closeFuture()
                                            .addListener(
                                                __ -> {
                                                  quicChannel.close();
                                                  datagramChannel.close();
                                                  group.shutdownGracefully();
                                                });

                                        sink.success(connection);
                                      });
                            });
                  });
        });
  }

  public static Mono<CloseableChannel> bindServer(
      String bindAddress, int port, QuicTransportConfig config, ConnectionAcceptor acceptor) {
    return Mono.create(
        sink -> {
          Quic.ensureAvailability();

          final EventLoopGroup group = new NioEventLoopGroup(1);
          final ChannelHandler codec;
          try {
            codec =
                new QuicServerCodecBuilder()
                    .sslContext(createServerSslContext(config))
                    .maxIdleTimeout(config.idleTimeoutMillis(), TimeUnit.MILLISECONDS)
                    .initialMaxData(config.maxData())
                    .initialMaxStreamDataBidirectionalLocal(config.maxStreamDataBidirectionalLocal())
                    .initialMaxStreamDataBidirectionalRemote(config.maxStreamDataBidirectionalRemote())
                    .initialMaxStreamsBidirectional(config.maxBidirectionalStreams())
                    .tokenHandler(InsecureQuicTokenHandler.INSTANCE)
                    .handler(NOOP_HANDLER)
                    .streamHandler(
                        new ChannelInitializer<QuicStreamChannel>() {
                          @Override
                          protected void initChannel(QuicStreamChannel ch) {
                            final DuplexConnection connection =
                                new QuicDuplexConnection("server", ch);
                            acceptor
                                .apply(connection)
                                .doFinally(__ -> ch.close())
                                .subscribe(null, t -> ch.close());
                          }
                        })
                    .build();
          } catch (Exception e) {
            group.shutdownGracefully();
            sink.error(e);
            return;
          }

          new Bootstrap()
              .group(group)
              .channel(NioDatagramChannel.class)
              .handler(codec)
              .bind(new InetSocketAddress(bindAddress, port))
              .addListener(
                  bindFuture -> {
                    if (!bindFuture.isSuccess()) {
                      group.shutdownGracefully();
                      sink.error(bindFuture.cause());
                      return;
                    }

                    final Channel datagramChannel = ((ChannelFuture) bindFuture).channel();
                    datagramChannel
                        .closeFuture()
                        .addListener(__ -> group.shutdownGracefully());

                    sink.success(CloseableChannel.from(Connection.from(datagramChannel)));
                  });
        });
  }

  private static QuicSslContext createClientSslContext(QuicTransportConfig config) throws Exception {
    if (config.sslContext() != null) {
      return config.sslContext();
    }

    final QuicSslContextBuilder builder =
        QuicSslContextBuilder.forClient().applicationProtocols(config.alpn());
    if (!config.validateCertificates()) {
      builder.trustManager(InsecureTrustManagerFactory.INSTANCE);
    }
    return builder.build();
  }

  private static QuicSslContext createServerSslContext(QuicTransportConfig config) {
    if (config.sslContext() == null) {
      throw new IllegalStateException(
          "QUIC server requires an explicit QuicSslContext configured via QuicTransportConfig");
    }
    return config.sslContext();
  }

  private static final ChannelInboundHandlerAdapter NOOP_HANDLER =
      new ChannelInboundHandlerAdapter() {
        @Override
        public boolean isSharable() {
          return true;
        }

        @Override
        public void channelActive(ChannelHandlerContext ctx) {}
      };
}
