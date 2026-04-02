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

package io.rsocket.examples.transport.quic.resume;

import io.rsocket.Payload;
import io.rsocket.RSocket;
import io.rsocket.SocketAcceptor;
import io.rsocket.core.RSocketConnector;
import io.rsocket.core.RSocketServer;
import io.rsocket.core.Resume;
import io.rsocket.examples.transport.quic.QuicTransportFactory;
import io.rsocket.examples.transport.support.DisconnectableClientTransport;
import io.rsocket.examples.transport.support.ResumeExampleSupport;
import io.rsocket.examples.transport.support.ResumeFiles;
import io.rsocket.examples.transport.support.ResumeRequest;
import io.rsocket.examples.transport.support.ResumeRequestCodec;
import io.rsocket.transport.netty.server.CloseableChannel;
import io.rsocket.util.DefaultPayload;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.IntConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public class ResumeFileTransfer {
  private static final String HOST = "127.0.0.1";
  private static final int CHUNK_SIZE = 16;
  private static final String INPUT_FILE = "lorem.txt";
  private static final String OUTPUT_FILE = "build/lorem_output_quic.txt";

  /*amount of file chunks requested by subscriber: n, refilled on n/2 of received items*/
  private static final int PREFETCH_WINDOW_SIZE = 4;
  private static final Duration FILE_CHUNK_DELAY = Duration.ofMillis(50);
  private static final Duration DISCONNECT_COOLDOWN = Duration.ofMillis(500);
  private static final Duration RESUME_RETRY_DELAY = Duration.ofMillis(250);
  private static final Set<Integer> DISCONNECT_CHUNKS = Set.of(24, 96);
  private static final Logger logger = LoggerFactory.getLogger(ResumeFileTransfer.class);

  public static void main(String[] args) {
    AtomicBoolean shuttingDown = new AtomicBoolean();

    try (ResumeExampleSupport.HookHandle hookHandle =
        ResumeExampleSupport.suppressExpectedShutdownErrors(shuttingDown, logger)) {
      hookHandle.keep();
      Resume resume = ResumeExampleSupport.resume(RESUME_RETRY_DELAY, shuttingDown, logger);

      ResumeRequestCodec codec = new ResumeRequestCodec();

      CloseableChannel server =
          RSocketServer.create(
                  SocketAcceptor.forRequestStream(
                      payload -> {
                        ResumeRequest request = codec.decode(payload);
                        payload.release();

                        Flux<Long> ticks = Flux.interval(FILE_CHUNK_DELAY).onBackpressureDrop();

                        return ResumeFiles.fileSource(request.getFileName(), request.getChunkSize())
                            .map(DefaultPayload::create)
                            .zipWith(ticks, (p, tick) -> p)
                            .log("server");
                      }))
              .resume(resume)
              .bindNow(QuicTransportFactory.server(HOST, 0));

      DisconnectableClientTransport clientTransport =
          new DisconnectableClientTransport(
              QuicTransportFactory.client(HOST, server.address().getPort()));

      RSocket client =
          RSocketConnector.create()
              .resume(resume)
              .connect(clientTransport)
              .block();

      Mono.delay(Duration.ofMillis(250)).block();
      IntConsumer disconnectTrigger =
          ResumeExampleSupport.chunkDisconnectTrigger(
              DISCONNECT_CHUNKS,
              clientTransport,
              DISCONNECT_COOLDOWN,
              shuttingDown,
              logger);

      try {
        ResumeExampleSupport.runRequestStream(
                client,
                codec.encode(new ResumeRequest(CHUNK_SIZE, INPUT_FILE)),
                ResumeFiles.fileSink(
                    OUTPUT_FILE,
                    PREFETCH_WINDOW_SIZE,
                    disconnectTrigger,
                    () -> {},
                    __ -> {}))
            .block();
      } finally {
        ResumeExampleSupport.shutdown(shuttingDown, client, clientTransport, server, logger);
      }
    }
  }

}
