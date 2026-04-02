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

import io.rsocket.Payload;
import io.rsocket.RSocket;
import io.rsocket.core.Resume;
import io.rsocket.transport.netty.server.CloseableChannel;
import java.nio.channels.ClosedChannelException;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntConsumer;
import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;
import org.slf4j.Logger;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Hooks;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.util.retry.Retry;

public final class ResumeExampleSupport {
  private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(1);

  private ResumeExampleSupport() {}

  public static HookHandle suppressExpectedShutdownErrors(
      AtomicBoolean shuttingDown, Logger logger) {
    Hooks.onErrorDropped(
        t -> {
          if (!(shuttingDown.get() && causedByClosedChannel(t))) {
            logger.error("Unexpected dropped error", t);
          }
        });
    return new HookHandle();
  }

  private static boolean causedByClosedChannel(Throwable throwable) {
    Throwable current = throwable;
    while (current != null) {
      if (current instanceof ClosedChannelException) {
        return true;
      }
      current = current.getCause();
    }
    return false;
  }

  public static Resume resume(
      Duration retryDelay, AtomicBoolean shuttingDown, Logger logger) {
    return new Resume()
        .sessionDuration(Duration.ofMinutes(5))
        .retry(
            Retry.fixedDelay(Long.MAX_VALUE, retryDelay)
                .doBeforeRetry(
                    s -> {
                      if (!shuttingDown.get()) {
                        logger.debug("Disconnected. Trying to resume...");
                      }
                    }));
  }

  public static Mono<Void> runRequestStream(
      RSocket client, Payload request, Subscriber<Payload> subscriber) {
    return Mono.create(
        sink ->
            client
                .requestStream(request)
                .log("client")
                .subscribe(
                    new Subscriber<Payload>() {
                      @Override
                      public void onSubscribe(Subscription s) {
                        subscriber.onSubscribe(s);
                      }

                      @Override
                      public void onNext(Payload payload) {
                        subscriber.onNext(payload);
                      }

                      @Override
                      public void onError(Throwable t) {
                        try {
                          subscriber.onError(t);
                        } finally {
                          sink.error(t);
                        }
                      }

                      @Override
                      public void onComplete() {
                        try {
                          subscriber.onComplete();
                        } finally {
                          sink.success();
                        }
                      }
                    }));
  }

  public static IntConsumer chunkDisconnectTrigger(
      Set<Integer> disconnectChunks,
      DisconnectableClientTransport clientTransport,
      Duration disconnectCooldown,
      AtomicBoolean shuttingDown,
      Logger logger) {
    AtomicInteger disconnectAttempts = new AtomicInteger();
    return receivedChunk -> {
      if (!shuttingDown.get()
          && disconnectChunks.contains(receivedChunk)
          && clientTransport.isConnected()) {
        int attempt = disconnectAttempts.incrementAndGet();
        logger.debug("Simulating transport disconnect #{}", attempt);
        clientTransport.disconnectFor(disconnectCooldown);
      }
    };
  }

  public static Disposable intervalDisconnectSimulation(
      Duration disconnectInterval,
      long attempts,
      DisconnectableClientTransport clientTransport,
      Duration disconnectCooldown,
      AtomicBoolean shuttingDown,
      Logger logger) {
    return Flux.interval(disconnectInterval)
        .take(attempts)
        .subscribe(
            attempt -> {
              if (!shuttingDown.get() && clientTransport.isConnected()) {
                logger.debug("Simulating transport disconnect #{}", attempt + 1);
                clientTransport.disconnectFor(disconnectCooldown);
              }
            });
  }

  public static void shutdown(
      AtomicBoolean shuttingDown,
      RSocket client,
      DisconnectableClientTransport clientTransport,
      CloseableChannel server,
      Logger logger) {
    shuttingDown.set(true);

    try {
      clientTransport.dispose();
    } catch (Throwable t) {
      logger.debug("Failed to dispose client transport cleanly", t);
    }

    shutdown(client, server, logger);
  }

  public static void shutdown(RSocket client, CloseableChannel server, Logger logger) {
    try {
      client.dispose();
    } catch (Throwable t) {
      logger.debug("Failed to dispose client cleanly", t);
    }

    try {
      client.onClose().block(CLOSE_TIMEOUT);
    } catch (Throwable t) {
      logger.debug("Client close timed out", t);
    }

    try {
      server.dispose();
    } catch (Throwable t) {
      logger.debug("Failed to dispose server cleanly", t);
    }

    try {
      server.onClose().block(CLOSE_TIMEOUT);
    } catch (Throwable t) {
      logger.debug("Server close timed out", t);
    }

    Schedulers.shutdownNow();
  }

  public static final class HookHandle implements AutoCloseable {
    public void keep() {}

    @Override
    public void close() {
      Hooks.resetOnErrorDropped();
    }
  }
}
