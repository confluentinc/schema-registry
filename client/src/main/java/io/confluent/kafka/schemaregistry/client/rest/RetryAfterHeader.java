/*
 * Copyright 2026 Confluent Inc.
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

package io.confluent.kafka.schemaregistry.client.rest;

import java.net.HttpURLConnection;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.util.regex.Pattern;
import org.apache.hc.core5.http.Header;
import org.apache.hc.core5.http.HttpResponse;

/**
 * Reads the {@code Retry-After} response header (RFC 9110 section 10.2.3): a number of seconds
 * or an HTTP date. A missing or unusable value is null, so the caller falls back to its usual
 * backoff; parsing never throws.
 */
final class RetryAfterHeader {

  static final String NAME = "Retry-After";

  // Java's \d is ASCII-only, unlike Long.parseLong, which also accepts a sign and other digits
  private static final Pattern DELTA_SECONDS = Pattern.compile("\\d+");

  private RetryAfterHeader() {
  }

  static Duration from(HttpURLConnection connection) {
    return parse(connection.getHeaderField(NAME), Instant.now());
  }

  static Duration from(HttpResponse response) {
    Header header = response.getFirstHeader(NAME);
    return header != null ? parse(header.getValue(), Instant.now()) : null;
  }

  /**
   * Returns the requested wait (zero for a date already past), or null if none is given.
   */
  static Duration parse(String value, Instant now) {
    if (value == null) {
      return null;
    }
    String trimmed = value.trim();
    if (DELTA_SECONDS.matcher(trimmed).matches()) {
      try {
        return Duration.ofSeconds(Long.parseLong(trimmed));
      } catch (NumberFormatException tooLarge) {
        return Duration.ofSeconds(Long.MAX_VALUE); // all digits, so too long a wait, not invalid
      }
    }
    try {
      Duration until = Duration.between(
          now, Instant.from(DateTimeFormatter.RFC_1123_DATE_TIME.parse(trimmed)));
      return until.isNegative() ? Duration.ZERO : until;
    } catch (DateTimeException invalid) {
      return null;
    }
  }
}
