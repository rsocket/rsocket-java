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

import io.rsocket.Closeable;
import java.time.Duration;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;

public final class ExampleLifecycle {

  private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(5);

  private ExampleLifecycle() {}

  public static void close(Closeable closeable) {
    if (closeable == null) {
      return;
    }

    closeable.dispose();
    closeable.onClose().onErrorResume(__ -> Mono.empty()).block(CLOSE_TIMEOUT);
  }

  public static void close(DisposableServer server) {
    if (server == null) {
      return;
    }

    server.disposeNow(CLOSE_TIMEOUT);
  }

  public static void interrupt(Thread thread) {
    if (thread == null) {
      return;
    }

    thread.interrupt();
    try {
      thread.join(CLOSE_TIMEOUT.toMillis());
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
