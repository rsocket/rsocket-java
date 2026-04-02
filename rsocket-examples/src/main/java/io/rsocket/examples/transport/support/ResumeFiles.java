/*
 * Copyright 2015-2026 the original author or authors.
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

package io.rsocket.examples.transport.support;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.rsocket.Payload;
import java.io.BufferedInputStream;
import java.io.File;
import java.io.FileNotFoundException;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.function.Consumer;
import java.util.function.IntConsumer;
import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.SynchronousSink;

public final class ResumeFiles {
  private static final Logger logger = LoggerFactory.getLogger(ResumeFiles.class);

  private ResumeFiles() {}

  public static Flux<ByteBuf> fileSource(String fileName, int chunkSizeBytes) {
    return Flux.generate(
        () -> new FileState(fileName, chunkSizeBytes), FileState::consumeNext, FileState::dispose);
  }

  public static Subscriber<Payload> fileSink(String fileName, int windowSize) {
    return fileSink(fileName, windowSize, __ -> {}, () -> {}, __ -> {});
  }

  public static Subscriber<Payload> fileSink(
      String fileName, int windowSize, Runnable onComplete, Consumer<Throwable> onError) {
    return fileSink(fileName, windowSize, __ -> {}, onComplete, onError);
  }

  public static Subscriber<Payload> fileSink(
      String fileName,
      int windowSize,
      IntConsumer onChunkReceived,
      Runnable onComplete,
      Consumer<Throwable> onError) {
    return new Subscriber<Payload>() {
      Subscription s;
      int requests = windowSize;
      OutputStream outputStream;
      int receivedBytes;
      int receivedCount;

      @Override
      public void onSubscribe(Subscription s) {
        this.s = s;
        this.s.request(requests);
      }

      @Override
      public void onNext(Payload payload) {
        ByteBuf data = payload.data();
        receivedBytes += data.readableBytes();
        receivedCount += 1;
        logger.debug("Received file chunk: " + receivedCount + ". Total size: " + receivedBytes);
        if (outputStream == null) {
          outputStream = open(fileName);
        }
        write(outputStream, data);
        payload.release();
        onChunkReceived.accept(receivedCount);

        requests--;
        if (requests == windowSize / 2) {
          requests += windowSize;
          s.request(windowSize);
        }
      }

      private void write(OutputStream outputStream, ByteBuf byteBuf) {
        try {
          byteBuf.readBytes(outputStream, byteBuf.readableBytes());
        } catch (IOException e) {
          throw new RuntimeException(e);
        }
      }

      @Override
      public void onError(Throwable t) {
        close(outputStream);
        onError.accept(t);
      }

      @Override
      public void onComplete() {
        close(outputStream);
        onComplete.run();
      }

      private OutputStream open(String filename) {
        try {
          File file = new File(filename);
          File parent = file.getParentFile();
          if (parent != null && !parent.exists() && !parent.mkdirs() && !parent.exists()) {
            throw new IOException("Could not create directory " + parent);
          }
          return new FileOutputStream(file);
        } catch (FileNotFoundException e) {
          throw new RuntimeException(e);
        } catch (IOException e) {
          throw new RuntimeException(e);
        }
      }

      private void close(OutputStream stream) {
        if (stream != null) {
          try {
            stream.close();
          } catch (IOException e) {
          }
        }
      }
    };
  }

  private static class FileState {
    private final String fileName;
    private final int chunkSizeBytes;
    private BufferedInputStream inputStream;
    private byte[] chunkBytes;

    FileState(String fileName, int chunkSizeBytes) {
      this.fileName = fileName;
      this.chunkSizeBytes = chunkSizeBytes;
    }

    FileState consumeNext(SynchronousSink<ByteBuf> sink) {
      if (inputStream == null) {
        InputStream in = getClass().getClassLoader().getResourceAsStream(fileName);
        if (in == null) {
          sink.error(new FileNotFoundException(fileName));
          return this;
        }
        inputStream = new BufferedInputStream(in);
        chunkBytes = new byte[chunkSizeBytes];
      }
      try {
        int consumedBytes = inputStream.read(chunkBytes);
        if (consumedBytes == -1) {
          sink.complete();
        } else {
          sink.next(Unpooled.copiedBuffer(chunkBytes, 0, consumedBytes));
        }
      } catch (IOException e) {
        sink.error(e);
      }
      return this;
    }

    void dispose() {
      if (inputStream != null) {
        try {
          inputStream.close();
        } catch (IOException e) {
        }
      }
    }
  }
}
