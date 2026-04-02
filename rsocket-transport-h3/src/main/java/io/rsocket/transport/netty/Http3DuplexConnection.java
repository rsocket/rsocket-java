/*
 * Copyright 2015-2021 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.rsocket.transport.netty;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.incubator.codec.http3.DefaultHttp3DataFrame;
import io.netty.incubator.codec.http3.Http3DataFrame;
import io.netty.incubator.codec.http3.Http3HeadersFrame;
import io.netty.incubator.codec.quic.QuicChannel;
import io.netty.incubator.codec.quic.QuicStreamChannel;
import io.rsocket.DuplexConnection;
import io.rsocket.RSocketErrorException;
import io.rsocket.frame.ErrorFrameCodec;
import io.rsocket.frame.FrameLengthCodec;
import io.rsocket.internal.BaseDuplexConnection;
import io.rsocket.internal.UnboundedProcessor;
import java.net.SocketAddress;
import java.util.Objects;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** An implementation of {@link DuplexConnection} that connects via HTTP/3. */
public final class Http3DuplexConnection extends BaseDuplexConnection {
  private final String side;
  private final Channel connection;
  private final UnboundedProcessor inbound;
  private final Object inboundBufferLock = new Object();
  private boolean handlingInboundData;
  private boolean inboundBufferReleasePending;
  private ByteBuf inboundBuffer;

  public Http3DuplexConnection(Channel connection) {
    this("unknown", connection);
  }

  public Http3DuplexConnection(String side, Channel connection) {
    this.connection = Objects.requireNonNull(connection, "connection must not be null");
    this.side = side;
    this.inbound = new UnboundedProcessor();
    this.connection
        .closeFuture()
        .addListener(
            future -> {
              releaseInboundBuffer();
              if (future.isSuccess()) {
                onClose.tryEmitEmpty();
              } else {
                onClose.tryEmitError(future.cause());
              }
            });

    Flux.from(sender)
        .concatMap(
            frame ->
                Mono.<Void>create(
                    sink ->
                        this.connection
                            .writeAndFlush(new DefaultHttp3DataFrame(frame))
                            .addListener(
                                future -> {
                                  if (future.isSuccess()) {
                                    sink.success();
                                  } else {
                                    sink.error(future.cause());
                                  }
                                })),
            1)
        .doOnError(
            throwable -> {
              releaseInboundBuffer();
              inbound.tryEmitError(throwable);
              onClose.tryEmitError(throwable);
              this.connection.close();
            })
        .doFinally(
            __ -> {
              if (this.connection instanceof QuicStreamChannel) {
                ((QuicStreamChannel) this.connection)
                    .shutdownOutput()
                    .addListener(ChannelFutureListener.CLOSE);
              } else {
                this.connection.close();
              }
            })
        .subscribe();
  }

  @Override
  public ByteBufAllocator alloc() {
    return connection.alloc();
  }

  @Override
  public SocketAddress remoteAddress() {
    if (connection.parent() instanceof QuicChannel) {
      return ((QuicChannel) connection.parent()).remoteSocketAddress();
    }
    return connection.remoteAddress();
  }

  @Override
  protected void doOnClose() {
    releaseInboundBuffer();
    connection.close();
  }

  @Override
  public Mono<Void> onClose() {
    return super.onClose();
  }

  @Override
  public Flux<ByteBuf> receive() {
    return inbound;
  }

  @Override
  public void sendErrorAndClose(RSocketErrorException e) {
    final ByteBuf errorFrame = ErrorFrameCodec.encode(alloc(), 0, e);
    sender.tryEmitFinal(FrameLengthCodec.encode(alloc(), errorFrame.readableBytes(), errorFrame));
  }

  @Override
  public void sendFrame(int streamId, ByteBuf frame) {
    super.sendFrame(streamId, FrameLengthCodec.encode(alloc(), frame.readableBytes(), frame));
  }

  public void handleHeaders(Http3HeadersFrame frame) {
  }

  public void handleData(Http3DataFrame frame) {
    final ByteBuf buffer;
    try {
      ByteBuf content = frame.content();
      if (!content.isReadable()) {
        return;
      }

      synchronized (inboundBufferLock) {
        if (inboundBuffer == null) {
          inboundBuffer = alloc().buffer(content.readableBytes());
        }
        buffer = inboundBuffer;
        handlingInboundData = true;
      }

      buffer.writeBytes(content, content.readerIndex(), content.readableBytes());

      while (buffer.readableBytes() >= FrameLengthCodec.FRAME_LENGTH_SIZE) {
        buffer.markReaderIndex();
        int frameLength = FrameLengthCodec.length(buffer);
        if (buffer.readableBytes() < FrameLengthCodec.FRAME_LENGTH_SIZE + frameLength) {
          buffer.resetReaderIndex();
          break;
        }

        buffer.skipBytes(FrameLengthCodec.FRAME_LENGTH_SIZE);
        inbound.tryEmitNormal(buffer.readRetainedSlice(frameLength));
      }

      boolean shouldRelease;
      synchronized (inboundBufferLock) {
        handlingInboundData = false;
        if (!inboundBufferReleasePending && buffer.isReadable()) {
          buffer.discardReadBytes();
        }

        shouldRelease = inboundBufferReleasePending || !buffer.isReadable();
        if (shouldRelease) {
          inboundBufferReleasePending = false;
          if (inboundBuffer == buffer) {
            inboundBuffer = null;
          }
        }
      }

      if (shouldRelease) {
        buffer.release();
      }
    } finally {
      frame.release();
    }
  }

  public void handleError(Throwable cause) {
    releaseInboundBuffer();
    inbound.tryEmitError(cause);
    onClose.tryEmitError(cause);
  }

  public void handleInputClosed() {
    // HTTP/3 request streams can observe half-close on the inbound side while the
    // opposite direction is still expected to deliver response frames.
  }

  private void releaseInboundBuffer() {
    final ByteBuf bufferToRelease;
    synchronized (inboundBufferLock) {
      if (inboundBuffer == null) {
        return;
      }

      if (handlingInboundData) {
        inboundBufferReleasePending = true;
        return;
      }

      bufferToRelease = inboundBuffer;
      inboundBuffer = null;
      inboundBufferReleasePending = false;
    }

    bufferToRelease.release();
  }

  @Override
  public String toString() {
    return "Http3DuplexConnection{" + "side='" + side + '\'' + ", connection=" + connection + '}';
  }
}
