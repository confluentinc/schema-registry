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
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClientConfig;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.schemaregistry.client.rest.utils.UrlList;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameter;
import org.junit.runners.Parameterized.Parameters;

/**
 * End-to-end tests for honouring {@code Retry-After} (DGS-25969) against a local HTTP server,
 * once per transport, as each reads response headers through a different API.
 */
@RunWith(Parameterized.class)
public class RetryAfterHttpTest {

  private static final String BODY_429 =
      "{\"error_code\": 42901, \"message\": \"Too many requests\"}";
  private static final String BODY_OK = "{\"schema\": \"\\\"string\\\"\"}";

  public enum Transport { HTTP_URL_CONNECTION, APACHE_SYNC, APACHE_ASYNC }

  @Parameters(name = "{0}")
  public static Collection<Transport> transports() {
    return Arrays.asList(Transport.values());
  }

  @Parameter
  public Transport transport;

  private FakeRegistry registry;

  @Before
  public void setUp() throws IOException {
    registry = new FakeRegistry();
  }

  @After
  public void tearDown() {
    registry.server.stop(0);
  }

  @Test
  public void retryAfterIsAttachedToException() {
    registry.enqueue(429, BODY_429, "7");
    RestClientException e = getIdFails(configs(0));
    assertEquals(429, e.getStatus());
    assertEquals(42901, e.getErrorCode());
    assertEquals(Duration.ofSeconds(7), e.getRetryAfter());
    // With max.retries=0 nothing may resend it, including the HTTP library itself
    assertEquals(1, registry.arrivals.size());

    registry.enqueue(429, null, "7"); // gateways often send a bare 429 with only the header
    assertEquals(Duration.ofSeconds(7), getIdFails(configs(0)).getRetryAfter());

    registry.enqueue(429, BODY_429, null);
    assertNull(getIdFails(configs(0)).getRetryAfter());

    String in60s = DateTimeFormatter.RFC_1123_DATE_TIME.format(
        ZonedDateTime.now(ZoneOffset.UTC).plusSeconds(60));
    registry.enqueue(503, null, in60s); // the HTTP-date form
    Duration untilDate = getIdFails(configs(0)).getRetryAfter();
    assertTrue(String.valueOf(untilDate),
        untilDate.getSeconds() >= 50 && untilDate.getSeconds() <= 60);
  }

  @Test
  public void waitsForRetryAfterThenSucceeds() throws Exception {
    registry.enqueue(429, BODY_429, "1");
    registry.enqueue(200, BODY_OK, null);
    getId(configs(1));
    assertGapMs(900, 5000);
  }

  @Test
  public void everyRetriableStatusWaitsForRetryAfter() throws Exception {
    for (int status : new int[] {408, 429, 500, 502, 503, 504}) {
      registry.arrivals.clear();
      registry.enqueue(status, null, "1");
      registry.enqueue(200, BODY_OK, null);
      getId(configs(1));
      assertGapMs(900, 5000);
    }
    registry.arrivals.clear();
    registry.enqueue(404, null, "1"); // not retriable, so the header never causes a retry
    RestClientException e = getIdFails(configs(1));
    assertEquals(404, e.getStatus());
    assertEquals(1, registry.arrivals.size());
  }

  @Test(timeout = 15_000) // would hang if the hour were waited out
  public void retryAfterBeyondMaxWaitIsCutToRetriesMaxWaitMs() throws Exception {
    registry.enqueue(429, BODY_429, "3600");
    registry.enqueue(200, BODY_OK, null);
    Map<String, Object> configs = configs(1);
    configs.put(SchemaRegistryClientConfig.RETRIES_MAX_WAIT_MS_CONFIG, 300);
    getId(configs);
    assertGapMs(250, 5000);
  }

  @Test
  public void exhaustedRetriesSurfaceTheLastRetryAfter() {
    registry.enqueue(429, BODY_429, "1");
    registry.enqueue(429, BODY_429, "2");
    Map<String, Object> configs = configs(1);
    configs.put(SchemaRegistryClientConfig.RETRIES_MAX_WAIT_MS_CONFIG, 50);
    assertEquals(Duration.ofSeconds(2), getIdFails(configs).getRetryAfter());
    assertEquals(2, registry.arrivals.size());
  }

  @Test
  public void withoutRetryAfterTheUsualBackoffApplies() throws Exception {
    registry.enqueue(429, BODY_429, null); // e.g. SR's DoS filter
    registry.enqueue(200, BODY_OK, null);
    getId(configs(1));
    assertGapMs(0, 900);
  }

  private Map<String, Object> configs(int maxRetries) {
    Map<String, Object> configs = new HashMap<>();
    configs.put(SchemaRegistryClientConfig.MAX_RETRIES_CONFIG, maxRetries);
    configs.put(SchemaRegistryClientConfig.RETRIES_WAIT_MS_CONFIG, 1);
    configs.put(SchemaRegistryClientConfig.RETRIES_MAX_WAIT_MS_CONFIG, 5000);
    configs.put(SchemaRegistryClientConfig.USE_APACHE_HTTP_CLIENT,
        transport == Transport.APACHE_SYNC);
    return configs;
  }

  private void getId(Map<String, Object> configs) throws Exception {
    if (transport != Transport.APACHE_ASYNC) {
      try (RestService restService = new RestService(registry.url())) {
        restService.configure(configs);
        restService.getId(1);
      }
      return;
    }
    try (AsyncRestService restService = new AsyncRestService(
        new UrlList(Collections.singletonList(registry.url())), configs, null, null, null)) {
      restService.getId(1, null).get(30, TimeUnit.SECONDS);
    } catch (ExecutionException e) {
      throw (Exception) e.getCause();
    }
  }

  private RestClientException getIdFails(Map<String, Object> configs) {
    return assertThrows(RestClientException.class, () -> getId(configs));
  }

  private void assertGapMs(long min, long max) {
    assertEquals(2, registry.arrivals.size());
    long gapMs = Duration.ofNanos(registry.arrivals.get(1) - registry.arrivals.get(0)).toMillis();
    assertTrue("retried after " + gapMs + "ms", gapMs >= min && gapMs < max);
  }

  /** Replies with queued responses, recording when each request arrives. */
  private static class FakeRegistry {
    final HttpServer server;
    final List<Long> arrivals = Collections.synchronizedList(new ArrayList<>());
    private final Queue<String[]> responses = new ConcurrentLinkedQueue<>();

    FakeRegistry() throws IOException {
      server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
      server.createContext("/", this::handle);
      server.start();
    }

    String url() {
      return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    void enqueue(int status, String body, String retryAfter) {
      responses.add(new String[] {String.valueOf(status), body, retryAfter});
    }

    private void handle(HttpExchange exchange) throws IOException {
      arrivals.add(System.nanoTime());
      exchange.getRequestBody().readAllBytes();
      String[] response = responses.poll();
      if (response[2] != null) {
        exchange.getResponseHeaders().set(RetryAfterHeader.NAME, response[2]);
      }
      int status = Integer.parseInt(response[0]);
      if (response[1] == null) {
        exchange.sendResponseHeaders(status, -1);
      } else {
        byte[] bytes = response[1].getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
          os.write(bytes);
        }
      }
      exchange.close();
    }
  }
}
