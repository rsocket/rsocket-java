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

package io.rsocket.examples.transport.tcp.resume;

import io.rsocket.Payload;
import io.rsocket.RSocket;
import io.rsocket.SocketAcceptor;
import io.rsocket.core.RSocketConnector;
import io.rsocket.core.RSocketServer;
import io.rsocket.core.Resume;
import io.rsocket.examples.transport.support.ResumeExampleSupport;
import io.rsocket.examples.transport.support.ResumeFiles;
import io.rsocket.examples.transport.support.ResumeRequest;
import io.rsocket.examples.transport.support.ResumeRequestCodec;
import io.rsocket.transport.netty.client.TcpClientTransport;
import io.rsocket.transport.netty.server.CloseableChannel;
import io.rsocket.transport.netty.server.TcpServerTransport;
import io.rsocket.util.DefaultPayload;
import java.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.util.retry.Retry;

public class ResumeFileTransfer {
  private static final String HOST = "localhost";
  private static final int CHUNK_SIZE = 16;
  private static final String INPUT_FILE = "lorem.txt";
  private static final String OUTPUT_FILE = "build/lorem_output_tcp.txt";

  /*amount of file chunks requested by subscriber: n, refilled on n/2 of received items*/
  private static final int PREFETCH_WINDOW_SIZE = 4;
  private static final Duration FILE_CHUNK_DELAY = Duration.ofMillis(50);
  private static final Logger logger = LoggerFactory.getLogger(ResumeFileTransfer.class);

  public static void main(String[] args) {

    Resume resume =
        new Resume()
            .sessionDuration(Duration.ofMinutes(5))
            .retry(
                Retry.fixedDelay(Long.MAX_VALUE, Duration.ofSeconds(1))
                    .doBeforeRetry(s -> logger.debug("Disconnected. Trying to resume...")));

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
            .bindNow(TcpServerTransport.create(HOST, 0));

    RSocket client =
        RSocketConnector.create()
            .resume(resume)
            .connect(TcpClientTransport.create(HOST, server.address().getPort()))
            .block();

    try {
      ResumeExampleSupport.runRequestStream(
              client,
              codec.encode(new ResumeRequest(CHUNK_SIZE, INPUT_FILE)),
              ResumeFiles.fileSink(OUTPUT_FILE, PREFETCH_WINDOW_SIZE, () -> {}, __ -> {}))
          .block();
    } finally {
      ResumeExampleSupport.shutdown(client, server, logger);
    }
  }
}
