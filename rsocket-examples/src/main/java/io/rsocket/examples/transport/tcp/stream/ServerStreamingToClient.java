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

package io.rsocket.examples.transport.tcp.stream;

import static io.rsocket.SocketAcceptor.forRequestStream;

import io.rsocket.Payload;
import io.rsocket.RSocket;
import io.rsocket.core.RSocketConnector;
import io.rsocket.core.RSocketServer;
import io.rsocket.examples.transport.support.ExampleLifecycle;
import io.rsocket.transport.netty.client.TcpClientTransport;
import io.rsocket.transport.netty.server.CloseableChannel;
import io.rsocket.transport.netty.server.TcpServerTransport;
import io.rsocket.util.DefaultPayload;
import java.time.Duration;
import reactor.core.publisher.Sinks;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public final class ServerStreamingToClient {

  public static void main(String[] args) {
    Sinks.Empty<Void> completion = Sinks.empty();

    CloseableChannel server =
        RSocketServer.create(
                (setup, rsocket) -> {
                  rsocket
                      .requestStream(DefaultPayload.create("Hello-Bidi"))
                      .map(Payload::getDataUtf8)
                      .log()
                      .take(10)
                      .doFinally(
                          signalType -> {
                            rsocket.dispose();
                            completion.tryEmitEmpty();
                          })
                      .subscribe();

                  return Mono.just(new RSocket() {});
                })
            .bindNow(TcpServerTransport.create("localhost", 7000));

    RSocket rsocket =
        RSocketConnector.create()
            .acceptor(
                forRequestStream(
                    payload ->
                        Flux.interval(Duration.ofSeconds(1))
                            .map(aLong -> DefaultPayload.create("Bi-di Response => " + aLong))))
            .connect(TcpClientTransport.create("localhost", 7000))
            .block();

    try {
      completion.asMono().block();
    } finally {
      ExampleLifecycle.close(rsocket);
      ExampleLifecycle.close(server);
    }
  }
}
