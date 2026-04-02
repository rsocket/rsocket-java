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

public final class ResumeRequest {
  private final int chunkSize;
  private final String fileName;

  public ResumeRequest(int chunkSize, String fileName) {
    this.chunkSize = chunkSize;
    this.fileName = fileName;
  }

  public int getChunkSize() {
    return chunkSize;
  }

  public String getFileName() {
    return fileName;
  }
}
