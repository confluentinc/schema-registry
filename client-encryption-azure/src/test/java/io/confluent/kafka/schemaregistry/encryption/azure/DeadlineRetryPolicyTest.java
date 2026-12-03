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

package io.confluent.kafka.schemaregistry.encryption.azure;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.azure.core.exception.AzureException;
import com.azure.core.http.HttpClient;
import com.azure.core.http.HttpHeaderName;
import com.azure.core.http.HttpHeaders;
import com.azure.core.http.HttpMethod;
import com.azure.core.http.HttpPipeline;
import com.azure.core.http.HttpPipelineBuilder;
import com.azure.core.http.HttpRequest;
import com.azure.core.http.HttpResponse;
import com.azure.core.http.policy.RetryStrategy;
import com.azure.core.util.Context;
import com.azure.security.keyvault.keys.cryptography.CryptographyClient;
import com.azure.security.keyvault.keys.cryptography.CryptographyClientBuilder;
import com.azure.security.keyvault.keys.cryptography.models.EncryptionAlgorithm;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.IntFunction;
import org.junit.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public class DeadlineRetryPolicyTest {

  private static final Duration ATTEMPT = Duration.ofSeconds(15);
  private static final Duration BUDGET = Duration.ofSeconds(30);

  private static final RetryStrategy NO_BACKOFF = new RetryStrategy() {
    @Override
    public int getMaxRetries() {
      return 5;
    }

    @Override
    public Duration calculateRetryDelay(int retryAttempts) {
      return Duration.ZERO;
    }
  };

  private static final class FakeVault {
    final AtomicLong nanos = new AtomicLong();
    final List<HttpRequest> requests = Collections.synchronizedList(new ArrayList<>());
    final HttpClient client;

    FakeVault(Duration costPerAttempt, IntFunction<Object> outcomes) {
      this.client = request -> {
        int attempt = requests.size();
        requests.add(request);
        nanos.addAndGet(costPerAttempt.toNanos());
        Object outcome = outcomes.apply(attempt);
        if (outcome instanceof Throwable) {
          return Mono.error((Throwable) outcome);
        }
        return Mono.just(new FakeResponse(request, (Integer) outcome, new HttpHeaders()));
      };
    }

    HttpPipeline pipeline(Duration budget) {
      return new HttpPipelineBuilder()
          .httpClient(client)
          .policies(new DeadlineRetryPolicy(NO_BACKOFF, ATTEMPT, budget, nanos::get))
          .build();
    }
  }

  private static HttpRequest request() {
    HttpRequest request = new HttpRequest(HttpMethod.POST, "https://vault.example/keys/k/wrap");
    request.setBody("{\"alg\":\"RSA-OAEP-256\"}");
    return request;
  }

  @Test
  public void fastFailuresGetEveryRetryTheCapAllows() {
    FakeVault vault = new FakeVault(Duration.ofMillis(10), attempt -> 429);
    HttpResponse response = vault.pipeline(BUDGET).sendSync(request(), Context.NONE);
    assertEquals(429, response.getStatusCode());
    assertEquals(6, vault.requests.size());
  }

  @Test
  public void asyncPathAppliesTheSameRule() {
    FakeVault vault = new FakeVault(Duration.ofMillis(10), attempt -> 503);
    HttpResponse response = vault.pipeline(BUDGET).send(request()).block();
    assertEquals(503, response.getStatusCode());
    assertEquals(6, vault.requests.size());
  }

  @Test
  public void asyncRetriableStatusThenExceptionsStaysWithinTheCap() {
    // The exhausted chain's error must not be retried again by the first attempt's handler.
    FakeVault vault = new FakeVault(Duration.ofMillis(10),
        attempt -> attempt == 0 ? (Object) 503 : new TimeoutException("response timed out"));
    assertThrows(RuntimeException.class, () -> vault.pipeline(BUDGET).send(request()).block());
    assertEquals(6, vault.requests.size());
  }

  @Test
  public void asyncRetriableExceptionsThenStatusesStaysWithinTheCap() {
    FakeVault vault = new FakeVault(Duration.ofMillis(10),
        attempt -> attempt < 2 ? (Object) new TimeoutException("response timed out") : 503);
    HttpResponse response = vault.pipeline(BUDGET).send(request()).block();
    assertEquals(503, response.getStatusCode());
    assertEquals(6, vault.requests.size());
  }

  @Test
  public void callsInOneOperationShareTheBudget() {
    // 8s per attempt: the first call gets two attempts (16s), so the second call cannot fit a
    // 15s attempt in what is left of 30s and is not sent.
    FakeVault vault = new FakeVault(Duration.ofSeconds(8), attempt -> 503);
    HttpPipeline pipeline = vault.pipeline(BUDGET);
    try (DeadlineRetryPolicy.OperationScope scope = DeadlineRetryPolicy.beginOperation()) {
      assertEquals(503, pipeline.sendSync(request(), Context.NONE).getStatusCode());
      assertEquals(2, vault.requests.size());
      assertThrows(AzureException.class, () -> pipeline.sendSync(request(), Context.NONE));
      assertThrows(AzureException.class, () -> pipeline.send(request()).block());
      assertEquals(2, vault.requests.size());
    }
    // The scope is gone, so the next call starts a budget of its own.
    assertEquals(503, pipeline.sendSync(request(), Context.NONE).getStatusCode());
    assertEquals(4, vault.requests.size());
  }

  @Test
  public void laterCallInAnOperationIsRefusedOnceTheFirstUsedTheBudget() {
    FakeVault vault = new FakeVault(Duration.ofSeconds(4), attempt -> 503);
    HttpPipeline pipeline = vault.pipeline(BUDGET);
    try (DeadlineRetryPolicy.OperationScope scope = DeadlineRetryPolicy.beginOperation()) {
      pipeline.sendSync(request(), Context.NONE);
      // 4, 8, 12 fit (12 + 15 = 27); after the fourth attempt 16 + 15 = 31 does not.
      assertEquals(4, vault.requests.size());
      // 16s used: nothing more is sent, where a fresh budget would have allowed four attempts.
      assertThrows(AzureException.class, () -> pipeline.sendSync(request(), Context.NONE));
      assertEquals(4, vault.requests.size());
    }
  }

  @Test
  public void fastCallsInOneOperationAllRun() {
    FakeVault vault = new FakeVault(Duration.ofMillis(10), attempt -> 200);
    HttpPipeline pipeline = vault.pipeline(BUDGET);
    try (DeadlineRetryPolicy.OperationScope scope = DeadlineRetryPolicy.beginOperation();
        DeadlineRetryPolicy.OperationScope nested = DeadlineRetryPolicy.beginOperation()) {
      for (int i = 0; i < 3; i++) {
        assertEquals(200, pipeline.sendSync(request(), Context.NONE).getStatusCode());
      }
    }
    assertEquals(3, vault.requests.size());
  }

  @Test
  public void withoutABudgetAnOperationScopeChangesNothing() {
    FakeVault vault = new FakeVault(Duration.ofHours(1), attempt -> 503);
    HttpPipeline pipeline = vault.pipeline(null);
    try (DeadlineRetryPolicy.OperationScope scope = DeadlineRetryPolicy.beginOperation()) {
      pipeline.sendSync(request(), Context.NONE);
      pipeline.sendSync(request(), Context.NONE);
    }
    assertEquals(12, vault.requests.size());
  }

  @Test
  public void aeadEncryptSharesOneBudgetAcrossTheKeyFetchAndTheCryptoCall() {
    // Through the real CryptographyClient: it fetches the key (GET) and then encrypts (POST).
    // The hung-ish vault uses up the budget on the GET, so the POST must not be sent.
    FakeVault vault = new FakeVault(Duration.ofSeconds(8), attempt -> 503);
    CryptographyClient client = new CryptographyClientBuilder()
        .pipeline(vault.pipeline(BUDGET))
        .keyIdentifier("https://vault.example/keys/key1/0123456789abcdef0123456789abcdef")
        .buildClient();
    AzureKmsAead aead = new AzureKmsAead(client, EncryptionAlgorithm.RSA_OAEP_256);

    assertThrows(GeneralSecurityException.class, () -> aead.encrypt(new byte[] {1}, new byte[0]));
    assertEquals(2, vault.requests.size());
    for (HttpRequest sent : vault.requests) {
      assertEquals(HttpMethod.GET, sent.getHttpMethod());
    }

    // The next operation starts a budget of its own.
    assertThrows(GeneralSecurityException.class, () -> aead.decrypt(new byte[] {1}, new byte[0]));
    assertTrue(vault.requests.size() > 2);
  }

  @Test
  public void hungAttemptEndsTheOperation() {
    // This strategy has no backoff, so the margin is added to the attempt.
    FakeVault vault = new FakeVault(ATTEMPT.plusMillis(1), attempt -> 503);
    HttpResponse response = vault.pipeline(BUDGET).sendSync(request(), Context.NONE);
    assertEquals(503, response.getStatusCode());
    assertEquals(1, vault.requests.size());
  }

  @Test
  public void retryIsGrantedOnlyWhileAnotherWorstCaseAttemptFits() {
    // 8s per attempt: after one, 8 + 15 = 23 fits; after two, 16 + 15 = 31 does not.
    FakeVault vault = new FakeVault(Duration.ofSeconds(8), attempt -> 503);
    vault.pipeline(BUDGET).sendSync(request(), Context.NONE);
    assertEquals(2, vault.requests.size());
  }

  @Test
  public void successAndNonRetriableStatusesReturnImmediately() {
    FakeVault ok = new FakeVault(Duration.ofMillis(10), attempt -> 200);
    assertEquals(200, ok.pipeline(BUDGET).sendSync(request(), Context.NONE).getStatusCode());
    assertEquals(1, ok.requests.size());

    FakeVault badRequest = new FakeVault(Duration.ofMillis(10), attempt -> 400);
    assertEquals(400,
        badRequest.pipeline(BUDGET).sendSync(request(), Context.NONE).getStatusCode());
    assertEquals(1, badRequest.requests.size());
  }

  @Test
  public void retriableExceptionsAreRetriedThenTheResponseIsReturned() {
    FakeVault vault = new FakeVault(Duration.ofMillis(10),
        attempt -> attempt < 2 ? new TimeoutException("response timed out") : 200);
    HttpResponse response = vault.pipeline(BUDGET).sendSync(request(), Context.NONE);
    assertEquals(200, response.getStatusCode());
    assertEquals(3, vault.requests.size());
  }

  @Test
  public void exhaustedRetriesRethrowTheLastException() {
    FakeVault vault = new FakeVault(Duration.ofMillis(10),
        attempt -> new TimeoutException("response timed out"));
    assertThrows(RuntimeException.class,
        () -> vault.pipeline(BUDGET).sendSync(request(), Context.NONE));
    assertEquals(6, vault.requests.size());
  }

  @Test
  public void withoutABudgetRetriesAreCountedOnly() {
    FakeVault vault = new FakeVault(Duration.ofHours(1), attempt -> 503);
    vault.pipeline(null).sendSync(request(), Context.NONE);
    assertEquals(6, vault.requests.size());
  }

  @Test
  public void everyRetryResendsTheOriginalBody() {
    FakeVault vault = new FakeVault(Duration.ofMillis(10), attempt -> 503);
    vault.pipeline(BUDGET).sendSync(request(), Context.NONE);
    for (HttpRequest sent : vault.requests) {
      assertEquals("{\"alg\":\"RSA-OAEP-256\"}", sent.getBodyAsBinaryData().toString());
    }
  }

  @Test
  public void retryAfterIsHonouredWhenItFitsAndEndsTheOperationWhenItDoesNot() {
    AtomicLong nanos = new AtomicLong();
    DeadlineRetryPolicy policy = new DeadlineRetryPolicy(NO_BACKOFF, ATTEMPT, BUDGET, nanos::get);
    HttpRequest request = request();

    HttpHeaders fits = new HttpHeaders().set(HttpHeaderName.RETRY_AFTER_MS, "2500");
    assertEquals(Duration.ofMillis(2500),
        policy.retryDelay(new FakeResponse(request, 429, fits), null, 0, 0L));

    // 20s Retry-After + 15s attempt does not fit in 30s.
    HttpHeaders tooLong = new HttpHeaders().set(HttpHeaderName.RETRY_AFTER, "20");
    assertNull(policy.retryDelay(new FakeResponse(request, 429, tooLong), null, 0, 0L));

    DeadlineRetryPolicy unbounded = new DeadlineRetryPolicy(NO_BACKOFF, null, null, nanos::get);
    assertEquals(Duration.ofSeconds(20),
        unbounded.retryDelay(new FakeResponse(request, 429, tooLong), null, 0, 0L));
  }

  @Test
  public void retryAfterHeaderParsing() {
    assertEquals(Duration.ofMillis(750), DeadlineRetryPolicy.retryAfter(
        new HttpHeaders().set(HttpHeaderName.X_MS_RETRY_AFTER_MS, "750")));
    assertEquals(Duration.ofSeconds(3), DeadlineRetryPolicy.retryAfter(
        new HttpHeaders().set(HttpHeaderName.RETRY_AFTER, "3")));
    assertEquals(Duration.ZERO, DeadlineRetryPolicy.retryAfter(
        new HttpHeaders().set(HttpHeaderName.RETRY_AFTER, "Wed, 21 Oct 2015 07:28:00 GMT")));
    assertNull(DeadlineRetryPolicy.retryAfter(
        new HttpHeaders().set(HttpHeaderName.RETRY_AFTER, "soon")));
    assertNull(DeadlineRetryPolicy.retryAfter(new HttpHeaders()));
    assertNull(DeadlineRetryPolicy.retryAfter(null));
  }

  private static final class FakeResponse extends HttpResponse {
    private final int status;
    private final HttpHeaders headers;

    FakeResponse(HttpRequest request, int status, HttpHeaders headers) {
      super(request);
      this.status = status;
      this.headers = headers;
    }

    @Override
    public int getStatusCode() {
      return status;
    }

    @Override
    public String getHeaderValue(String name) {
      return headers.getValue(HttpHeaderName.fromString(name));
    }

    @Override
    public HttpHeaders getHeaders() {
      return headers;
    }

    @Override
    public Flux<ByteBuffer> getBody() {
      return Flux.empty();
    }

    @Override
    public Mono<byte[]> getBodyAsByteArray() {
      return Mono.just(new byte[0]);
    }

    @Override
    public Mono<String> getBodyAsString() {
      return getBodyAsString(StandardCharsets.UTF_8);
    }

    @Override
    public Mono<String> getBodyAsString(Charset charset) {
      return Mono.just("");
    }
  }
}
