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

import static io.confluent.kafka.schemaregistry.client.rest.RestService.DEFAULT_REQUEST_PROPERTIES;
import static java.lang.String.format;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClientConfig;
import io.confluent.kafka.schemaregistry.client.rest.entities.Association;
import io.confluent.kafka.schemaregistry.client.rest.entities.Config;
import io.confluent.kafka.schemaregistry.client.rest.entities.LifecyclePolicy;
import io.confluent.kafka.schemaregistry.client.rest.entities.Schema;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaString;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationBatchGetRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationBatchRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationBatchResponse;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationCreateOrUpdateRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationResponse;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.CompatibilityCheckResponse;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.RegisterSchemaRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.RegisterSchemaResponse;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.schemaregistry.client.rest.utils.UrlList;
import io.confluent.kafka.schemaregistry.client.security.basicauth.BasicAuthCredentialProvider;
import io.confluent.kafka.schemaregistry.client.security.basicauth.BasicAuthCredentialProviderFactory;
import io.confluent.kafka.schemaregistry.client.security.bearerauth.BearerAuthCredentialProvider;
import io.confluent.kafka.schemaregistry.client.security.bearerauth.BearerAuthCredentialProviderFactory;
import io.confluent.kafka.schemaregistry.utils.ExceptionUtils;
import io.confluent.kafka.schemaregistry.utils.JacksonMapper;
import java.io.Closeable;
import java.io.IOException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Supplier;
import javax.net.ssl.HostnameVerifier;
import javax.net.ssl.SSLContext;
import org.apache.hc.client5.http.async.methods.SimpleHttpResponse;
import org.apache.hc.client5.http.async.methods.SimpleRequestBuilder;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.impl.async.CloseableHttpAsyncClient;
import org.apache.hc.client5.http.impl.async.HttpAsyncClientBuilder;
import org.apache.hc.client5.http.impl.async.HttpAsyncClients;
import org.apache.hc.client5.http.impl.nio.PoolingAsyncClientConnectionManagerBuilder;
import org.apache.hc.client5.http.ssl.ClientTlsStrategyBuilder;
import org.apache.hc.core5.concurrent.FutureCallback;
import org.apache.hc.core5.http.HttpHost;
import org.apache.hc.core5.util.Timeout;
import org.apache.kafka.common.config.ConfigException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Non-blocking REST access layer for sending requests to the schema registry, backed by
 * Apache HttpClient's async client. The async counterpart of {@link RestService}.
 *
 * <p>Unlike {@link RestService}, all configuration is supplied at construction and cannot be
 * changed afterwards. By default the underlying client (and its I/O reactor threads) is built and
 * started once and only torn down by {@link #close()}. Alternatively, many instances can share one
 * client that the caller owns, and with it a connection pool: see
 * {@link #AsyncRestService(CloseableHttpAsyncClient, UrlList, Map, Map, Executor)}.
 *
 * <p>Auth header resolution, response parsing, retries and URL failover run on the supplied
 * {@link Executor}, never on the calling thread or the HTTP client's I/O threads. Resolving auth
 * headers may block if the configured bearer token provider needs to fetch a token.
 *
 * <p>The executor defaults to the common fork-join pool, which is small and shared across the JVM.
 * Callers that chain blocking work onto the returned futures should supply their own executor.
 */
public class AsyncRestService implements Closeable {

  private static final Logger log = LoggerFactory.getLogger(AsyncRestService.class);

  private static final TypeReference<RegisterSchemaResponse> REGISTER_RESPONSE_TYPE =
      new TypeReference<RegisterSchemaResponse>() {
      };
  private static final TypeReference<Config> GET_CONFIG_RESPONSE_TYPE =
      new TypeReference<Config>() {
      };
  private static final TypeReference<SchemaString> GET_SCHEMA_BY_ID_RESPONSE_TYPE =
      new TypeReference<SchemaString>() {
      };
  private static final TypeReference<Schema> GET_SCHEMA_RESPONSE_TYPE =
      new TypeReference<Schema>() {
      };
  private static final TypeReference<CompatibilityCheckResponse>
      COMPATIBILITY_CHECK_RESPONSE_TYPE_REFERENCE =
      new TypeReference<CompatibilityCheckResponse>() {
      };
  private static final TypeReference<List<Association>> ASSOCIATIONS_RESPONSE_TYPE =
      new TypeReference<List<Association>>() {
      };
  private static final TypeReference<AssociationResponse> ASSOCIATION_RESPONSE_TYPE =
      new TypeReference<AssociationResponse>() {
      };
  private static final TypeReference<AssociationBatchResponse> ASSOCIATION_BATCH_RESPONSE_TYPE =
      new TypeReference<AssociationBatchResponse>() {
      };
  private static final TypeReference<Void> VOID_RESPONSE_TYPE =
      new TypeReference<Void>() {
      };

  private static final ObjectMapper jsonDeserializer = JacksonMapper.INSTANCE;

  private final UrlList baseUrls;
  private final Map<String, String> httpHeaders;
  private final int maxRetries;
  private final RetryExecutor retryExecutor;
  private final BasicAuthCredentialProvider basicAuthCredentialProvider;
  private final BearerAuthCredentialProvider bearerAuthCredentialProvider;
  private final Executor executor;
  private final CloseableHttpAsyncClient httpClient;
  private final boolean ownsHttpClient;

  /**
   * Creates and starts the service, using the common fork-join pool to run callbacks.
   *
   * @param baseUrls          schema registry URLs to fail over between
   * @param configs           client configs, without the {@code schema.registry.} prefix
   * @param sslContext        TLS context, or null to use the JVM default
   * @param hostnameVerifier  hostname verifier, or null to use the default
   * @param httpHeaders       extra headers to send on every request, or null
   */
  public AsyncRestService(UrlList baseUrls,
                          Map<String, ?> configs,
                          SSLContext sslContext,
                          HostnameVerifier hostnameVerifier,
                          Map<String, String> httpHeaders) {
    this(baseUrls, configs, sslContext, hostnameVerifier, httpHeaders, ForkJoinPool.commonPool());
  }

  /**
   * Creates and starts the service.
   *
   * @param executor  runs auth header resolution, response parsing, retries and failover
   */
  public AsyncRestService(UrlList baseUrls,
                          Map<String, ?> configs,
                          SSLContext sslContext,
                          HostnameVerifier hostnameVerifier,
                          Map<String, String> httpHeaders,
                          Executor executor) {
    this(baseUrls, configs, httpHeaders, executor,
        () -> startHttpClient(configs, sslContext, hostnameVerifier), true);
  }

  /**
   * Creates the service on an HTTP client that the caller owns, so that many instances, such as
   * one per identity, can share its connections and I/O threads.
   *
   * <p>The client must already be started. It is used as is: the connect and read timeouts, proxy
   * and TLS settings in {@code configs} are ignored, and must be set on the client's builder
   * instead. The retry, auth and URL settings in {@code configs} still apply. When building the
   * client:
   * <ul>
   *   <li>Call {@code disableAutomaticRetries()}, as the client otherwise resends a request itself,
   *   including on a 429 or 503, in addition to the retries done here.</li>
   *   <li>Call {@code disableCookieManagement()} if the instances have different identities, as
   *   the client otherwise keeps one cookie store, and sends cookies set for one identity with the
   *   requests of another.</li>
   *   <li>Size its connection pool for all the instances together, as they share its limits. The
   *   default is only 5 connections per host, and further requests wait for a free one.</li>
   *   <li>Set a response timeout, as there is none by default, and a request to a server that
   *   never responds may then never complete.</li>
   * </ul>
   *
   * <p>The client is never closed or replaced here; if it isn't running, requests fail. The caller
   * closes it once the futures of all outstanding requests have completed. The future of a request
   * that is in flight when the client is closed may never complete, and a graceful close only waits
   * a few seconds for such requests.
   *
   * @param httpClient   a started client, which {@link #close()} leaves open
   * @param baseUrls     schema registry URLs to fail over between
   * @param configs      client configs, without the {@code schema.registry.} prefix
   * @param httpHeaders  extra headers to send on every request, or null
   * @param executor     runs auth header resolution, response parsing, retries and failover
   */
  public AsyncRestService(CloseableHttpAsyncClient httpClient,
                          UrlList baseUrls,
                          Map<String, ?> configs,
                          Map<String, String> httpHeaders,
                          Executor executor) {
    this(baseUrls, configs, httpHeaders, executor,
        requireClient(httpClient), false);
  }

  // Checks for null now, not in the supplier, which is only called once the credential providers
  // have been created, and would be leaked
  private static Supplier<CloseableHttpAsyncClient> requireClient(
      CloseableHttpAsyncClient httpClient) {
    Objects.requireNonNull(httpClient, "httpClient");
    return () -> httpClient;
  }

  // The client comes from a supplier so that none is built, and leaked, if the configs are invalid
  private AsyncRestService(UrlList baseUrls,
                           Map<String, ?> configs,
                           Map<String, String> httpHeaders,
                           Executor executor,
                           Supplier<CloseableHttpAsyncClient> httpClientSupplier,
                           boolean ownsHttpClient) {
    this.baseUrls = baseUrls;
    this.httpHeaders = httpHeaders;
    this.executor = executor;

    this.maxRetries = SchemaRegistryClientConfig.getMaxRetries(configs);
    this.retryExecutor = new RetryExecutor(
        maxRetries,
        SchemaRegistryClientConfig.getRetriesWaitMs(configs),
        SchemaRegistryClientConfig.getRetriesMaxWaitMs(configs));

    String basicCredentialsSource = configs == null ? null
        : (String) configs.get(SchemaRegistryClientConfig.BASIC_AUTH_CREDENTIALS_SOURCE);
    String bearerCredentialsSource = configs == null ? null
        : (String) configs.get(SchemaRegistryClientConfig.BEARER_AUTH_CREDENTIALS_SOURCE);
    if (RestService.isNonEmpty(basicCredentialsSource)
        && RestService.isNonEmpty(bearerCredentialsSource)) {
      throw new ConfigException(format(
          "Only one of '%s' and '%s' may be specified",
          SchemaRegistryClientConfig.BASIC_AUTH_CREDENTIALS_SOURCE,
          SchemaRegistryClientConfig.BEARER_AUTH_CREDENTIALS_SOURCE));
    }
    this.basicAuthCredentialProvider = RestService.isNonEmpty(basicCredentialsSource)
        ? BasicAuthCredentialProviderFactory.getBasicAuthCredentialProvider(
            basicCredentialsSource, configs)
        : null;
    this.bearerAuthCredentialProvider = RestService.isNonEmpty(bearerCredentialsSource)
        ? BearerAuthCredentialProviderFactory.getBearerAuthCredentialProvider(
            bearerCredentialsSource, configs)
        : null;

    if (SchemaRegistryClientConfig.getUrlRandomize(configs)) {
      baseUrls.randomizeIndex();
    }

    this.httpClient = httpClientSupplier.get();
    this.ownsHttpClient = ownsHttpClient;
  }

  private static CloseableHttpAsyncClient startHttpClient(Map<String, ?> configs,
                                                          SSLContext sslContext,
                                                          HostnameVerifier hostnameVerifier) {
    CloseableHttpAsyncClient client = createHttpClient(configs, sslContext, hostnameVerifier);
    // Unlike the classic client, the async client must be started before it can send requests
    client.start();
    return client;
  }

  private static CloseableHttpAsyncClient createHttpClient(Map<String, ?> configs,
                                                           SSLContext sslContext,
                                                           HostnameVerifier hostnameVerifier) {
    RequestConfig requestConfig = RequestConfig.custom()
        .setResponseTimeout(Timeout.ofMilliseconds(
            SchemaRegistryClientConfig.getHttpReadTimeoutMs(configs)))
        .build();

    PoolingAsyncClientConnectionManagerBuilder connectionManagerBuilder =
        PoolingAsyncClientConnectionManagerBuilder.create()
            .setDefaultConnectionConfig(ConnectionConfig.custom()
                .setConnectTimeout(Timeout.ofMilliseconds(
                    SchemaRegistryClientConfig.getHttpConnectTimeoutMs(configs)))
                .build());

    // Either may be null, in which case the builder falls back to the default for it
    if (sslContext != null || hostnameVerifier != null) {
      connectionManagerBuilder.setTlsStrategy(ClientTlsStrategyBuilder.create()
          .setSslContext(sslContext)
          .setHostnameVerifier(hostnameVerifier)
          .buildAsync());
    }

    HttpAsyncClientBuilder httpClientBuilder = HttpAsyncClients.custom()
        .disableAutomaticRetries()
        .setDefaultRequestConfig(requestConfig)
        .setConnectionManager(connectionManagerBuilder.build());

    HttpHost proxy = proxy(configs);
    if (proxy != null) {
      httpClientBuilder.setProxy(proxy);
    }
    return httpClientBuilder.build();
  }

  private static HttpHost proxy(Map<String, ?> configs) {
    if (configs == null) {
      return null;
    }
    String proxyHost = (String) configs.get(SchemaRegistryClientConfig.PROXY_HOST);
    Integer proxyPort = RestService.proxyPort(configs);
    return RestService.isValidProxyConfig(proxyHost, proxyPort)
        ? RestService.toHttpHost(proxyHost, proxyPort)
        : null;
  }

  public UrlList getBaseUrls() {
    return baseUrls;
  }

  /**
   * The executor that callbacks run on, for callers to run their own work on as well.
   */
  public Executor getExecutor() {
    return executor;
  }

  public CompletableFuture<SchemaString> getId(int id, String subject) {
    UriBuilder builder = UriBuilder.fromPath("/schemas/ids/{id}")
        .queryParam("fetchMaxId", false);
    if (subject != null) {
      builder.queryParam("subject", subject);
    }
    String path = builder.build(id).toString();

    return httpRequest(path, "GET", null, GET_SCHEMA_BY_ID_RESPONSE_TYPE);
  }

  public CompletableFuture<SchemaString> getByGuid(String guid, String format) {
    UriBuilder builder = UriBuilder.fromPath("/schemas/guids/{guid}");
    if (format != null) {
      builder.queryParam("format", format);
    }
    String path = builder.build(guid).toString();

    return httpRequest(path, "GET", null, GET_SCHEMA_BY_ID_RESPONSE_TYPE);
  }

  public CompletableFuture<Schema> getVersion(String subject, int version,
                                              boolean lookupDeletedSchema) {
    String path = UriBuilder.fromPath("/subjects/{subject}/versions/{version}")
        .queryParam("deleted", lookupDeletedSchema)
        .build(subject, version).toString();

    return httpRequest(path, "GET", null, GET_SCHEMA_RESPONSE_TYPE);
  }

  public CompletableFuture<Schema> getLatestVersion(String subject) {
    String path = UriBuilder.fromPath("/subjects/{subject}/versions/latest")
        .build(subject).toString();

    return httpRequest(path, "GET", null, GET_SCHEMA_RESPONSE_TYPE);
  }

  public CompletableFuture<Schema> getLatestWithMetadata(String subject,
                                                         Map<String, String> metadata,
                                                         boolean lookupDeletedSchema) {
    UriBuilder builder = UriBuilder.fromPath("/subjects/{subject}/metadata");
    for (Map.Entry<String, String> entry : metadata.entrySet()) {
      builder.queryParam("key", entry.getKey());
      builder.queryParam("value", entry.getValue());
    }
    builder.queryParam("deleted", lookupDeletedSchema);
    String path = builder.build(subject).toString();

    return httpRequest(path, "GET", null, GET_SCHEMA_RESPONSE_TYPE);
  }

  public CompletableFuture<RegisterSchemaResponse> registerSchema(
      RegisterSchemaRequest registerSchemaRequest, String subject, boolean normalize) {
    String path = UriBuilder.fromPath("/subjects/{subject}/versions")
        .queryParam("normalize", normalize)
        .build(subject).toString();

    return postJson(path, registerSchemaRequest, REGISTER_RESPONSE_TYPE);
  }

  public CompletableFuture<Schema> lookUpSubjectVersion(
      RegisterSchemaRequest registerSchemaRequest, String subject, boolean normalize,
      boolean lookupDeletedSchema) {
    String path = UriBuilder.fromPath("/subjects/{subject}")
        .queryParam("normalize", normalize)
        .queryParam("deleted", lookupDeletedSchema)
        .build(subject).toString();

    return postJson(path, registerSchemaRequest, GET_SCHEMA_RESPONSE_TYPE);
  }

  /**
   * Returns an empty list if the schema is compatible, otherwise the reasons it is not.
   */
  public CompletableFuture<List<String>> testCompatibility(
      RegisterSchemaRequest registerSchemaRequest, String subject, String version,
      boolean normalize, boolean verbose) {
    String path;
    if (version != null) {
      path = UriBuilder.fromPath("/compatibility/subjects/{subject}/versions/{version}")
          .queryParam("normalize", normalize)
          .queryParam("verbose", verbose)
          .build(subject, version).toString();
    } else {
      path = UriBuilder.fromPath("/compatibility/subjects/{subject}/versions/")
          .queryParam("normalize", normalize)
          .queryParam("verbose", verbose)
          .build(subject).toString();
    }

    return postJson(path, registerSchemaRequest, COMPATIBILITY_CHECK_RESPONSE_TYPE_REFERENCE)
        .thenApply(response -> {
          if (response.getIsCompatible()) {
            return Collections.<String>emptyList();
          }
          return Optional.ofNullable(response.getMessages())
              .filter(it -> !it.isEmpty())
              .orElseGet(() -> Collections.singletonList("Schemas are incompatible"));
        });
  }

  public CompletableFuture<Config> getConfig(String subject, boolean defaultToGlobal) {
    String path = subject != null
        ? UriBuilder.fromPath("/config/{subject}")
        .queryParam("defaultToGlobal", defaultToGlobal).build(subject).toString()
        : UriBuilder.fromPath("/config")
        .queryParam("defaultToGlobal", defaultToGlobal).build().toString();

    return httpRequest(path, "GET", null, GET_CONFIG_RESPONSE_TYPE);
  }

  public CompletableFuture<List<Association>> getAssociationsBySubject(
      String subject, String resourceType, List<String> associationTypes,
      LifecyclePolicy lifecycle, int offset, int limit) {
    UriBuilder builder = UriBuilder.fromPath("/associations/subjects/{subject}");
    if (resourceType != null) {
      builder.queryParam("resourceType", resourceType);
    }
    for (String associationType : associationTypes) {
      builder.queryParam("associationType", associationType);
    }
    if (lifecycle != null) {
      builder.queryParam("lifecycle", lifecycle.toString());
    }
    if (offset > 0) {
      builder.queryParam("offset", offset);
    }
    if (limit >= 0) {
      builder.queryParam("limit", limit);
    }
    String path = builder.build(subject).toString();

    return httpRequest(path, "GET", null, ASSOCIATIONS_RESPONSE_TYPE);
  }

  public CompletableFuture<List<Association>> getAssociationsByResourceId(
      String resourceId, String resourceType, List<String> associationTypes,
      LifecyclePolicy lifecycle, int offset, int limit) {
    UriBuilder builder = UriBuilder.fromPath("/associations/resources/{resourceId}");
    if (resourceType != null) {
      builder.queryParam("resourceType", resourceType);
    }
    for (String associationType : associationTypes) {
      builder.queryParam("associationType", associationType);
    }
    if (lifecycle != null) {
      builder.queryParam("lifecycle", lifecycle.toString());
    }
    if (offset > 0) {
      builder.queryParam("offset", offset);
    }
    if (limit >= 1) {
      builder.queryParam("limit", limit);
    }
    String path = builder.build(resourceId).toString();

    return httpRequest(path, "GET", null, ASSOCIATIONS_RESPONSE_TYPE);
  }

  public CompletableFuture<List<Association>> getAssociationsByResourceName(
      String resourceName, String resourceNamespace, String resourceType,
      List<String> associationTypes, LifecyclePolicy lifecycle, int offset, int limit) {
    UriBuilder builder =
        UriBuilder.fromPath("/associations/resources/{resourceNamespace}/{resourceName}");
    if (resourceType != null) {
      builder.queryParam("resourceType", resourceType);
    }
    for (String associationType : associationTypes) {
      builder.queryParam("associationType", associationType);
    }
    if (lifecycle != null) {
      builder.queryParam("lifecycle", lifecycle.toString());
    }
    if (offset > 0) {
      builder.queryParam("offset", offset);
    }
    if (limit >= 1) {
      builder.queryParam("limit", limit);
    }
    String path = builder.build(resourceNamespace, resourceName).toString();

    return httpRequest(path, "GET", null, ASSOCIATIONS_RESPONSE_TYPE);
  }

  public CompletableFuture<AssociationResponse> createAssociation(
      String context, Boolean dryRun, AssociationCreateOrUpdateRequest request) {
    UriBuilder builder = UriBuilder.fromPath("/associations");
    if (context != null) {
      builder.queryParam("context", context);
    }
    if (dryRun != null) {
      builder.queryParam("dryRun", dryRun);
    }
    String path = builder.build().toString();

    return sendJson(path, "POST", request::toJson, ASSOCIATION_RESPONSE_TYPE);
  }

  public CompletableFuture<AssociationResponse> createOrUpdateAssociation(
      String context, Boolean dryRun, AssociationCreateOrUpdateRequest request) {
    UriBuilder builder = UriBuilder.fromPath("/associations/resources/{resourceId}");
    if (context != null) {
      builder.queryParam("context", context);
    }
    if (dryRun != null) {
      builder.queryParam("dryRun", dryRun);
    }
    String path = builder.build(request.getResourceId()).toString();

    return sendJson(path, "PUT", request::toJson, ASSOCIATION_RESPONSE_TYPE);
  }

  public CompletableFuture<Void> deleteAssociations(
      String resourceId, String resourceType, List<String> associationTypes,
      boolean cascadeLifecycle, Boolean dryRun) {
    UriBuilder builder = UriBuilder.fromPath("/associations/resources/{resourceId}");
    if (resourceType != null) {
      builder.queryParam("resourceType", resourceType);
    }
    for (String associationType : associationTypes) {
      builder.queryParam("associationType", associationType);
    }
    builder.queryParam("cascadeLifecycle", cascadeLifecycle);
    if (dryRun != null) {
      builder.queryParam("dryRun", dryRun);
    }
    String path = builder.build(resourceId).toString();

    return httpRequest(path, "DELETE", null, VOID_RESPONSE_TYPE);
  }

  public CompletableFuture<AssociationBatchResponse> batchGetAssociations(
      boolean includeSchemas, AssociationBatchGetRequest request) {
    UriBuilder builder = UriBuilder.fromPath("/associations:batchGet");
    if (includeSchemas) {
      builder.queryParam("includeSchemas", true);
    }
    String path = builder.build().toString();

    return sendJson(path, "POST", request::toJson, ASSOCIATION_BATCH_RESPONSE_TYPE);
  }

  public CompletableFuture<AssociationBatchResponse> mutateAssociations(
      String context, Boolean dryRun, AssociationBatchRequest request) {
    UriBuilder builder = UriBuilder.fromPath("/associations:batchMutate");
    if (context != null) {
      builder.queryParam("context", context);
    }
    if (dryRun != null) {
      builder.queryParam("dryRun", dryRun);
    }
    String path = builder.build().toString();

    return sendJson(path, "POST", request::toJson, ASSOCIATION_BATCH_RESPONSE_TYPE);
  }

  // Serializes the request body and sends it; a serialization failure completes exceptionally.
  private <T> CompletableFuture<T> sendJson(
      String path, String method, Callable<String> toJson, TypeReference<T> responseFormat) {
    byte[] body;
    try {
      body = toJson.call().getBytes(StandardCharsets.UTF_8);
    } catch (Exception e) {
      return CompletableFuture.failedFuture(e);
    }
    return httpRequest(path, method, body, responseFormat);
  }

  private <T> CompletableFuture<T> postJson(String path,
                                            RegisterSchemaRequest request,
                                            TypeReference<T> responseFormat) {
    byte[] requestBodyData;
    try {
      requestBodyData = request.toJson().getBytes(StandardCharsets.UTF_8);
    } catch (IOException e) {
      return CompletableFuture.failedFuture(e);
    }
    return httpRequest(path, "POST", requestBodyData, responseFormat);
  }

  /**
   * Sends a request, retrying against the current URL and then failing over to the next one,
   * following the same policy as {@link RestService#httpRequest}.
   */
  private <T> CompletableFuture<T> httpRequest(String path,
                                               String method,
                                               byte[] requestBodyData,
                                               TypeReference<T> responseFormat) {
    // Started on the executor, as resolving the auth headers may fetch a token over the network
    try {
      return CompletableFuture.supplyAsync(
              () -> httpRequestWithFailover(0, path, method, requestBodyData, responseFormat),
              executor)
          .thenCompose(Function.identity());
    } catch (RejectedExecutionException e) {
      // supplyAsync throws to the caller, but the future is what reports failure
      return CompletableFuture.failedFuture(e);
    }
  }

  private <T> CompletableFuture<T> httpRequestWithFailover(int urlAttempt,
                                                           String path,
                                                           String method,
                                                           byte[] requestBodyData,
                                                           TypeReference<T> responseFormat) {
    String baseUrl = baseUrls.current();
    String requestUrl = RestService.buildRequestUrl(baseUrl, path);
    return sendWithRetries(0,
        () -> sendHttpRequest(requestUrl, method, requestBodyData, responseFormat))
        .<CompletableFuture<T>>handleAsync((result, error) -> {
          if (error == null) {
            return CompletableFuture.completedFuture(result);
          }
          Throwable cause = unwrap(error);
          if (isNonRetriableException(cause)) {
            return CompletableFuture.<T>failedFuture(cause);
          }
          log.warn("Request to URL {} failed with error: {}. "
                  + "Failing over to next URL if available...",
              requestUrl, cause.toString());
          // As in RestService, so that after every URL fails the index is back where it began
          baseUrls.fail(baseUrl);
          if (urlAttempt >= baseUrls.size() - 1) {
            return CompletableFuture.<T>failedFuture(cause);
          }
          return httpRequestWithFailover(
              urlAttempt + 1, path, method, requestBodyData, responseFormat);
        }, executor)
        .thenCompose(Function.identity());
  }

  /**
   * Async equivalent of {@link RetryExecutor#retry}: same retriability rules and backoff, but
   * waits between attempts by scheduling rather than sleeping.
   */
  private <T> CompletableFuture<T> sendWithRetries(int attempt,
                                                   Supplier<CompletableFuture<T>> send) {
    return send.get()
        .<CompletableFuture<T>>handleAsync((result, error) -> {
          if (error == null) {
            return CompletableFuture.completedFuture(result);
          }
          Throwable cause = unwrap(error);
          if (!isRetriableAttempt(cause) || attempt >= maxRetries) {
            return CompletableFuture.<T>failedFuture(cause);
          }
          long delayMs = retryExecutor.computeDelayBeforeNextRetry(attempt).toMillis();
          log.debug("Retriable error on attempt {}/{}: {}. Retrying in {} ms...",
              attempt + 1, maxRetries + 1, cause.toString(), delayMs);
          // The delay hands off to the executor in a stage, as a rejection submitted from the
          // delay scheduler itself would be lost. The no-op runs on the default executor so that
          // a rejection then fails callbacks there, not on the JVM's shared delay scheduler.
          Executor delayed = CompletableFuture.delayedExecutor(delayMs, TimeUnit.MILLISECONDS);
          return CompletableFuture.runAsync(() -> { }, delayed)
              .thenComposeAsync(ignored -> sendWithRetries(attempt + 1, send), executor);
        }, executor)
        .thenCompose(Function.identity());
  }

  private <T> CompletableFuture<T> sendHttpRequest(String requestUrl,
                                                   String method,
                                                   byte[] requestBodyData,
                                                   TypeReference<T> responseFormat) {
    CompletableFuture<SimpleHttpResponse> responseFuture = new CompletableFuture<>();
    try {
      SimpleRequestBuilder builder = SimpleRequestBuilder.create(method).setUri(requestUrl);

      Map<String, String> headers = RestService.getAuthHeaders(
          new URL(requestUrl), basicAuthCredentialProvider, bearerAuthCredentialProvider);
      headers.putAll(DEFAULT_REQUEST_PROPERTIES);
      if (httpHeaders != null) {
        headers.putAll(httpHeaders);
      }
      headers.forEach(builder::setHeader);

      if (requestBodyData != null) {
        // Content type comes from the headers set above, as in RestService
        builder.setBody(requestBodyData, null);
      }

      log.debug("Sending {} with input {} to {} using Apache Http Async Client",
          method,
          requestBodyData == null ? "null" : new String(requestBodyData, StandardCharsets.UTF_8),
          requestUrl);

      httpClient.execute(builder.build(), new FutureCallback<SimpleHttpResponse>() {
        @Override
        public void completed(SimpleHttpResponse response) {
          responseFuture.complete(response);
        }

        @Override
        public void failed(Exception e) {
          log.error("Failed to send HTTP request to endpoint: {}", requestUrl, e);
          // How the client reports that it was never started, which would otherwise look as if the
          // request had been cancelled
          responseFuture.completeExceptionally(
              !ownsHttpClient && e instanceof CancellationException
                  ? new IllegalStateException(
                      "The supplied HTTP client is not running; start it before use", e)
                  : e);
        }

        @Override
        public void cancelled() {
          responseFuture.cancel(false);
        }
      });
    } catch (IOException | RuntimeException e) {
      return CompletableFuture.failedFuture(e);
    }
    return responseFuture.thenApplyAsync(
        response -> readResponse(response, responseFormat), executor);
  }

  private static <T> T readResponse(SimpleHttpResponse response,
                                    TypeReference<T> responseFormat) {
    int responseCode = response.getCode();
    // JSON is UTF-8; getBodyText() falls back to ISO-8859-1 when the response has no charset
    byte[] responseBytes = response.getBodyBytes();
    String responseBody = responseBytes == null
        ? null
        : new String(responseBytes, StandardCharsets.UTF_8);
    try {
      if (responseCode == 200 || responseCode == 207) {
        return jsonDeserializer.readValue(responseBody, responseFormat);
      } else if (responseCode == 204) {
        return null;
      }
      // An empty body is treated as no body, as in RestService's Apache client path
      throw RestService.errorResponse(
          responseCode, RestService.isNonEmpty(responseBody) ? responseBody : null);
    } catch (IOException | RestClientException e) {
      // Checked exceptions can't escape a lambda; unwrap() strips this again
      throw new CompletionException(e);
    }
  }

  /**
   * Whether a failed attempt should be retried against the same URL, matching
   * {@link RetryExecutor#retry}.
   */
  private boolean isRetriableAttempt(Throwable e) {
    if (e instanceof RestClientException) {
      return retryExecutor.isRetriable((RestClientException) e);
    }
    return e instanceof IOException;
  }

  /**
   * Whether a failed request should not be retried against the next base URL, matching
   * {@link RestService}'s failover.
   */
  private boolean isNonRetriableException(Throwable e) {
    if (e instanceof RestClientException) {
      return !retryExecutor.isRetriable((RestClientException) e);
    }
    return !ExceptionUtils.isNetworkConnectionException(e);
  }

  private static Throwable unwrap(Throwable e) {
    while ((e instanceof CompletionException || e instanceof ExecutionException)
        && e.getCause() != null) {
      e = e.getCause();
    }
    return e;
  }

  /**
   * Closes the credential provider and, unless the caller supplied it, the HTTP client along with
   * its I/O reactor threads.
   *
   * <p>Call this once all outstanding requests have completed, and don't use the instance
   * afterwards. The future of a request still in flight may never complete, and one that is
   * retried would use the closed credential provider.
   */
  @Override
  public void close() throws IOException {
    try {
      if (bearerAuthCredentialProvider != null) {
        bearerAuthCredentialProvider.close();
      }
    } finally {
      if (ownsHttpClient) {
        httpClient.close();
      }
    }
  }
}
