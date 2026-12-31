/*
 * Copyright 2018 Confluent Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.confluent.kafka.schemaregistry.client.rest.exceptions;

import java.time.Duration;

public class RestClientException extends Exception {

  // As computed before retryAfter was added, to stay serialization-compatible
  private static final long serialVersionUID = 4862598761130608676L;

  private final int status;
  private final int errorCode;
  private final Duration retryAfter;

  public RestClientException(final String message, final int status, final int errorCode) {
    this(message, status, errorCode, null);
  }

  /**
   * @param retryAfter the wait the response's Retry-After header requested, or null
   */
  public RestClientException(final String message, final int status, final int errorCode,
                             final Duration retryAfter) {
    super(message + "; error code: " + errorCode);
    this.status = status;
    this.errorCode = errorCode;
    this.retryAfter = retryAfter;
  }

  public int getStatus() {
    return status;
  }

  public int getErrorCode() {
    return errorCode;
  }

  /**
   * The wait the response's Retry-After header requested, or null if it had none usable.
   */
  public Duration getRetryAfter() {
    return retryAfter;
  }
}
