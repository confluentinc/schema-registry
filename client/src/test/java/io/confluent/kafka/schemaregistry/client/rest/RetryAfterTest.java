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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import java.net.SocketTimeoutException;
import java.time.Duration;
import java.time.Instant;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hc.client5.http.classic.methods.HttpGet;
import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.protocol.HttpClientContext;
import org.apache.hc.core5.http.NoHttpResponseException;
import org.apache.hc.core5.http.message.BasicHttpResponse;
import org.junit.Test;

/**
 * Unit tests for honouring {@code Retry-After} (DGS-25969). {@link RetryAfterHttpTest} covers
 * each transport end to end.
 */
public class RetryAfterTest {

  private static final Instant NOW = Instant.parse("2026-12-17T12:00:00Z"); // a Thursday

  @Test
  public void parsesSecondsAndHttpDates() {
    assertEquals(Duration.ofSeconds(30), RetryAfterHeader.parse("30", NOW));
    assertEquals(Duration.ofSeconds(5), RetryAfterHeader.parse("  5 ", NOW));
    assertEquals(Duration.ZERO, RetryAfterHeader.parse("0", NOW));
    assertEquals(Duration.ofSeconds(90),
        RetryAfterHeader.parse("Thu, 17 Dec 2026 12:01:30 GMT", NOW));
    assertEquals(Duration.ofSeconds(90),
        RetryAfterHeader.parse("thu, 17 dec 2026 12:01:30 gmt", NOW));
    // A date already past means retry now
    assertEquals(Duration.ZERO, RetryAfterHeader.parse("Thu, 17 Dec 2026 11:58:30 GMT", NOW));
    // Too many digits for a long is a very long wait, not an invalid one; the delay caps it
    assertEquals(Duration.ofSeconds(Long.MAX_VALUE),
        RetryAfterHeader.parse("99999999999999999999999", NOW));
  }

  @Test
  public void missingOrInvalidValueIsNoHint() {
    String[] values = {
        null, "", "   ", "soon",
        // delta-seconds is 1*DIGIT, though Long.parseLong accepts the sign and non-ASCII digits
        "+5", "-5", "1.5", "\u0665",
        // ISO 8601, out-of-range fields, a weekday contradicting the date
        "2026-12-17T12:01:30Z", "Thu, 32 Dec 2026 12:01:30 GMT",
        "Thu, 17 Dec 2026 25:01:30 GMT", "Mon, 17 Dec 2026 12:01:30 GMT"
    };
    for (String value : values) {
      assertNull(value, RetryAfterHeader.parse(value, NOW));
    }
  }

  @Test
  public void exceptionCarriesRetryAfterOnlyWhenGiven() {
    assertNull(new RestClientException("boom", 429, 42901).getRetryAfter());
    String body = "{\"error_code\": 42901, \"message\": \"Too many requests\"}";
    RestClientException e = RestService.errorResponse(429, body, Duration.ofSeconds(30));
    assertEquals(429, e.getStatus());
    assertEquals(42901, e.getErrorCode());
    assertEquals(Duration.ofSeconds(30), e.getRetryAfter());
  }

  @Test
  public void retryAfterReplacesBackoffWithUpToTenPercentJitter() {
    // Never sooner than asked, on any retriable status, even where backoff would be longer
    assertEquals(Duration.ofSeconds(5), delay(minRandom(), 0, throttled(Duration.ofSeconds(5))));
    assertEquals(Duration.ofMillis(5500), delay(maxRandom(), 0, throttled(Duration.ofSeconds(5))));
    assertEquals(Duration.ofSeconds(1), delay(minRandom(), 4, throttled(Duration.ofSeconds(1))));
    assertEquals(Duration.ofSeconds(7), delay(minRandom(), 0,
        new RestClientException("unavailable", 503, 50301, Duration.ofSeconds(7))));
  }

  @Test
  public void delayNeverExceedsMaxWait() {
    assertEquals(Duration.ofSeconds(20),
        delay(maxRandom(), 0, throttled(Duration.ofMillis(19500))));
    // Longer waits are cut to within 10% below the maximum, so clients cut to it spread out
    Duration[] retryAfters = {
        Duration.ofSeconds(20), Duration.ofHours(1), Duration.ofSeconds(Long.MAX_VALUE)};
    for (Duration retryAfter : retryAfters) {
      assertEquals(Duration.ofSeconds(20), delay(minRandom(), 0, throttled(retryAfter)));
      assertEquals(Duration.ofSeconds(18), delay(maxRandom(), 0, throttled(retryAfter)));
    }
  }

  @Test
  public void waitsJustBelowMaxWaitStaySpreadOut() {
    // The jitter is bounded by the 500ms left below the maximum, not sampled and then clamped,
    // which would put about 74% of these retries at exactly 20s
    RetryExecutor executor = new RetryExecutor(3, 1000, 20000, new Random(42));
    int atMaxWait = 0;
    for (int i = 0; i < 10_000; i++) {
      long delayMs = executor.computeDelayBeforeNextRetry(
          0, throttled(Duration.ofMillis(19500))).toMillis();
      assertTrue(String.valueOf(delayMs), delayMs >= 19500 && delayMs <= 20000);
      atMaxWait += delayMs == 20000 ? 1 : 0;
    }
    assertTrue(atMaxWait + " of 10000 at the maximum", atMaxWait < 100);
  }

  @Test
  public void withoutRetryAfterTheBackoffIsUnchanged() {
    RetryExecutor executor = new RetryExecutor(3, 1000, 20000, maxRandom());
    Throwable[] causes = {
        new RestClientException("boom", 429, 42901), new SocketTimeoutException(), null,
        // Zero, or under a millisecond (an HTTP date about to pass), would retry at once with no
        // jitter; negative is only possible through the public constructor
        throttled(Duration.ZERO), throttled(Duration.ofNanos(500_000)),
        throttled(Duration.ofSeconds(-5))
    };
    for (int attempt = 0; attempt < 6; attempt++) {
      for (Throwable cause : causes) {
        assertEquals(executor.computeDelayBeforeNextRetry(attempt),
            executor.computeDelayBeforeNextRetry(attempt, cause));
      }
    }
  }

  @Test
  public void retryAfterDoesNotGrantExtraAttempts() {
    RetryExecutor executor = new RetryExecutor(2, 1, 1000, new Random());
    AtomicInteger attempts = new AtomicInteger();
    assertThrows(RestClientException.class, () -> executor.retry(() -> {
      attempts.incrementAndGet();
      throw throttled(Duration.ZERO);
    }));
    assertEquals(3, attempts.get());
  }

  @Test
  public void apacheClientRetriesOnlyStaleConnectionsItself() {
    RestService.IoOnlyRetryStrategy strategy = RestService.IoOnlyRetryStrategy.INSTANCE;
    HttpClientContext context = HttpClientContext.create();
    // 429 and 503 are left to RetryExecutor
    assertFalse(strategy.retryRequest(new BasicHttpResponse(429), 1, context));
    assertFalse(strategy.retryRequest(new BasicHttpResponse(503), 1, context));
    // As before: an idempotent request on a closed pooled connection is resent once, a POST never
    NoHttpResponseException stale = new NoHttpResponseException("stale");
    HttpGet get = new HttpGet("http://localhost/subjects");
    assertTrue(strategy.retryRequest(get, stale, 1, context));
    assertFalse(strategy.retryRequest(get, stale, 2, context));
    assertFalse(
        strategy.retryRequest(new HttpPost("http://localhost/subjects"), stale, 1, context));
  }

  private static Duration delay(Random random, int attempt, Throwable cause) {
    return new RetryExecutor(3, 1000, 20000, random).computeDelayBeforeNextRetry(attempt, cause);
  }

  private static RestClientException throttled(Duration retryAfter) {
    return new RestClientException("Too many requests", 429, 42901, retryAfter);
  }

  private static Random minRandom() {
    Random random = mock(Random.class);
    when(random.nextInt(anyInt())).thenReturn(0);
    return random;
  }

  private static Random maxRandom() {
    Random random = mock(Random.class);
    when(random.nextInt(anyInt())).thenAnswer(inv -> (int) inv.getArgument(0) - 1);
    return random;
  }
}
