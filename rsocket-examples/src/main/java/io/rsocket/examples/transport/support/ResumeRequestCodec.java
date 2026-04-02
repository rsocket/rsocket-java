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
import io.rsocket.util.DefaultPayload;

public final class ResumeRequestCodec {

  public Payload encode(ResumeRequest request) {
    String encoded = request.getChunkSize() + ":" + request.getFileName();
    return DefaultPayload.create(encoded);
  }

  public ResumeRequest decode(Payload payload) {
    String encoded = payload.getDataUtf8();
    String[] chunkSizeAndFileName = encoded.split(":");
    int chunkSize = Integer.parseInt(chunkSizeAndFileName[0]);
    String fileName = chunkSizeAndFileName[1];
    return new ResumeRequest(chunkSize, fileName);
  }
}
