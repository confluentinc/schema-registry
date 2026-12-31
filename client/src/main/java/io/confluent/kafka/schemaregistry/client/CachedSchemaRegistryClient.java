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

package io.confluent.kafka.schemaregistry.client;

import com.google.common.base.Ticker;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.ImmutableMap;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaProvenance;
import io.confluent.kafka.schemaregistry.client.rest.entities.Association;
import io.confluent.kafka.schemaregistry.client.rest.entities.LifecyclePolicy;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaRegistryServerVersion;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationBatchGetRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationBatchRequest;

import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationBatchResponse;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationCreateOrUpdateRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationResponse;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.RegisterSchemaRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.RegisterSchemaResponse;
import io.confluent.kafka.schemaregistry.utils.QualifiedSubject;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.common.config.SslConfigs;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.SchemaProvider;
import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.avro.AvroSchemaProvider;
import io.confluent.kafka.schemaregistry.client.rest.RestService;
import io.confluent.kafka.schemaregistry.client.rest.entities.Config;
import io.confluent.kafka.schemaregistry.client.rest.entities.Schema;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaReference;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaRegistryDeployment;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaString;
import io.confluent.kafka.schemaregistry.client.rest.entities.SubjectVersion;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.ConfigUpdateRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.Mode;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.ModeUpdateRequest;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.schemaregistry.client.security.SslFactory;

import javax.net.ssl.HostnameVerifier;


/**
 * Thread-safe Schema Registry Client with client side caching.
 */
public class CachedSchemaRegistryClient implements SchemaRegistryClient {

  private static final Logger log = LoggerFactory.getLogger(CachedSchemaRegistryClient.class);

  private final RestService restService;
  private final int cacheCapacity;
  private final Cache<String, Cache<SchemaAndNormalize, RegisterSchemaResponse>>
      schemaToResponseCache;
  private final Cache<String, Cache<RequestAndNormalize, RegisterSchemaResponse>>
      requestToResponseCache;
  private final Cache<String, Cache<SchemaAndNormalize, Integer>> schemaToIdCache;
  private final Cache<String, Cache<Integer, Schema>> idToSchemaCache;
  private final Cache<String, ParsedSchema> guidToSchemaCache;
  // The schema with each GUID as fetched, unparsed, to parse as of the subject a caller reads it
  // under.
  private final Cache<String, Schema> guidToSchemaEntityCache;
  private final Cache<String, Cache<SchemaAndNormalize, String>> schemaToGuidCache;
  private final Cache<String, Cache<SchemaAndNormalize, Integer>> schemaToVersionCache;
  private final Cache<String, Cache<Integer, Schema>> versionToSchemaCache;
  private final Cache<String, SchemaMetadata> latestVersionCache;
  private final Cache<SubjectAndMetadata, SchemaMetadata> latestWithMetadataCache;
  private final Cache<SubjectAndSchema, Long> missingSchemaCache;
  private final Cache<SubjectAndInt, Long> missingIdCache;
  private final Cache<String, Long> missingGuidCache;
  private final Cache<SubjectAndInt, Long> missingVersionCache;
  private final Cache<Schema, ParsedSchema> parsedSchemaCache;
  private final Map<String, SchemaProvider> providers;
  private final Ticker ticker;

  static final String NO_SUBJECT = "";
  static final int HTTP_NOT_FOUND = 404;
  static final int VERSION_NOT_FOUND_ERROR_CODE = 40402;
  static final int SCHEMA_NOT_FOUND_ERROR_CODE = 40403;
  private static final int SUBJECT_NOT_FOUND_ERROR_CODE = 40401;

  public static final Map<String, String> DEFAULT_REQUEST_PROPERTIES;

  static {
    DEFAULT_REQUEST_PROPERTIES = RestService.DEFAULT_REQUEST_PROPERTIES;
  }

  public CachedSchemaRegistryClient(String baseUrl, int cacheCapacity) {
    this(defaultRestService(baseUrl), cacheCapacity);
  }

  public CachedSchemaRegistryClient(List<String> baseUrls, int cacheCapacity) {
    this(defaultRestService(baseUrls), cacheCapacity);
  }

  public CachedSchemaRegistryClient(RestService restService, int cacheCapacity) {
    this(restService, cacheCapacity, null);
  }

  public CachedSchemaRegistryClient(
      String baseUrl,
      int cacheCapacity,
      Map<String, ?> originals) {
    this(baseUrl, cacheCapacity, originals, null);
  }

  public CachedSchemaRegistryClient(
      List<String> baseUrls,
      int cacheCapacity,
      Map<String, ?> originals) {
    this(baseUrls, cacheCapacity, originals, null);
  }

  public CachedSchemaRegistryClient(
      List<String> baseUrls,
      int cacheCapacity,
      List<SchemaProvider> providers,
      Map<String, ?> originals) {
    this(defaultRestService(baseUrls), cacheCapacity, providers, originals, null);
  }

  public CachedSchemaRegistryClient(
      String baseUrls,
      int identityMapCapacity,
      List<SchemaProvider> providers,
      Map<String, ?> originals) {
    this(defaultRestService(baseUrls), identityMapCapacity, providers, originals, null);
  }

  public CachedSchemaRegistryClient(
      RestService restService,
      int cacheCapacity,
      Map<String, ?> configs) {
    this(restService, cacheCapacity, null, configs, null);
  }

  public CachedSchemaRegistryClient(
      String baseUrl,
      int cacheCapacity,
      Map<String, ?> originals,
      Map<String, String> httpHeaders) {
    this(defaultRestService(baseUrl), cacheCapacity, null, originals, httpHeaders);
  }

  public CachedSchemaRegistryClient(
      List<String> baseUrls,
      int cacheCapacity,
      Map<String, ?> originals,
      Map<String, String> httpHeaders) {
    this(defaultRestService(baseUrls), cacheCapacity, null, originals, httpHeaders);
  }

  public CachedSchemaRegistryClient(
      List<String> baseUrls,
      int cacheCapacity,
      List<SchemaProvider> providers,
      Map<String, ?> originals,
      Map<String, String> httpHeaders) {
    this(defaultRestService(baseUrls), cacheCapacity, providers, originals, httpHeaders);
  }

  public CachedSchemaRegistryClient(
          String baseUrls,
          int cacheCapacity,
          List<SchemaProvider> providers,
          Map<String, ?> originals,
          Map<String, String> httpHeaders) {
    this(defaultRestService(baseUrls), cacheCapacity, providers, originals, httpHeaders);
  }

  public CachedSchemaRegistryClient(
      RestService restService,
      int cacheCapacity,
      Map<String, ?> originals,
      Map<String, String> httpHeaders) {
    this(restService, cacheCapacity, null, originals, httpHeaders);
  }

  public CachedSchemaRegistryClient(
      RestService restService,
      int cacheCapacity,
      List<SchemaProvider> providers,
      Map<String, ?> configs,
      Map<String, String> httpHeaders) {
    this(restService, cacheCapacity, providers, configs, httpHeaders, Ticker.systemTicker());
  }

  // URL-based constructors build their own RestService, so apply the safer defaults
  // here. A caller-supplied RestService keeps whatever configuration it already has,
  // and explicit configs passed to this client still override the defaults below.
  private static RestService defaultRestService(String baseUrl) {
    RestService restService = new RestService(baseUrl);
    restService.configure(Collections.emptyMap());
    return restService;
  }

  private static RestService defaultRestService(List<String> baseUrls) {
    RestService restService = new RestService(baseUrls);
    restService.configure(Collections.emptyMap());
    return restService;
  }

  public CachedSchemaRegistryClient(
      RestService restService,
      int cacheCapacity,
      List<SchemaProvider> providers,
      Map<String, ?> configs,
      Map<String, String> httpHeaders,
      Ticker ticker) {
    this.cacheCapacity = cacheCapacity;
    this.schemaToResponseCache = CacheBuilder.newBuilder()
        .maximumSize(cacheCapacity)
        .build();
    this.requestToResponseCache = CacheBuilder.newBuilder()
        .maximumSize(cacheCapacity)
        .build();
    this.schemaToIdCache = CacheBuilder.newBuilder()
        .maximumSize(cacheCapacity)
        .build();
    this.idToSchemaCache = CacheBuilder.newBuilder()
        .maximumSize(cacheCapacity)
        .build();
    this.schemaToGuidCache = CacheBuilder.newBuilder()
        .maximumSize(cacheCapacity)
        .build();
    this.guidToSchemaCache = CacheBuilder.newBuilder()
        .maximumSize(cacheCapacity)
        .build();
    this.guidToSchemaEntityCache = CacheBuilder.newBuilder()
        .maximumSize(cacheCapacity)
        .build();
    this.schemaToVersionCache = CacheBuilder.newBuilder()
        .maximumSize(cacheCapacity)
        .build();
    this.versionToSchemaCache = CacheBuilder.newBuilder()
        .maximumSize(cacheCapacity)
        .build();
    this.restService = restService;
    this.ticker = ticker;

    long latestTTL = SchemaRegistryClientConfig.getLatestTTL(configs);

    CacheBuilder<Object, Object> latestVersionBuilder = CacheBuilder.newBuilder()
        .maximumSize(cacheCapacity)
        .ticker(ticker);
    if (latestTTL >= 0) {
      latestVersionBuilder = latestVersionBuilder.expireAfterWrite(
          latestTTL, TimeUnit.SECONDS);
    }
    this.latestVersionCache = latestVersionBuilder.build();
    CacheBuilder<Object, Object> latestWithMetadataBuilder = CacheBuilder.newBuilder()
        .maximumSize(cacheCapacity)
        .ticker(ticker);
    if (latestTTL >= 0) {
      latestWithMetadataBuilder = latestWithMetadataBuilder.expireAfterWrite(
          latestTTL, TimeUnit.SECONDS);
    }
    this.latestWithMetadataCache = latestWithMetadataBuilder.build();

    int maxMissingCacheSize = SchemaRegistryClientConfig.getMaxMissingCacheSize(configs);

    long missingSchemaTTL = SchemaRegistryClientConfig.getMissingSchemaTTL(configs);
    this.missingSchemaCache = CacheBuilder.newBuilder()
        .maximumSize(maxMissingCacheSize)
        .ticker(ticker)
        .expireAfterWrite(missingSchemaTTL, TimeUnit.SECONDS)
        .build();

    long missingIdTTL = SchemaRegistryClientConfig.getMissingIdTTL(configs);
    this.missingIdCache = CacheBuilder.newBuilder()
        .maximumSize(maxMissingCacheSize)
        .ticker(ticker)
        .expireAfterWrite(missingIdTTL, TimeUnit.SECONDS)
        .build();

    this.missingGuidCache = CacheBuilder.newBuilder()
        .maximumSize(maxMissingCacheSize)
        .ticker(ticker)
        .expireAfterWrite(missingIdTTL, TimeUnit.SECONDS)
        .build();

    long missingVersionTTL = SchemaRegistryClientConfig.getMissingVersionTTL(configs);
    this.missingVersionCache = CacheBuilder.newBuilder()
        .maximumSize(maxMissingCacheSize)
        .ticker(ticker)
        .expireAfterWrite(missingVersionTTL, TimeUnit.SECONDS)
        .build();

    this.providers = configureProviders(providers, configs, this);

    this.parsedSchemaCache = CacheBuilder.newBuilder()
        .maximumSize(cacheCapacity)
        .build();

    if (httpHeaders != null) {
      restService.setHttpHeaders(httpHeaders);
    }
    if (configs != null && !configs.isEmpty()) {
      Map<String, Object> restConfigs = configs.entrySet().stream()
          .collect(Collectors.toMap(
              e -> e.getKey().startsWith(SchemaRegistryClientConfig.CLIENT_NAMESPACE)
                  ? e.getKey().substring(SchemaRegistryClientConfig.CLIENT_NAMESPACE.length())
                  : e.getKey(),
              Map.Entry::getValue,
              (existing, replacement) -> replacement));
      restService.configure(restConfigs);

      Map<String, Object> sslConfigs = configs.entrySet().stream()
          .filter(e -> e.getKey().startsWith(SchemaRegistryClientConfig.CLIENT_NAMESPACE))
          .collect(Collectors.toMap(
              e -> e.getKey().substring(SchemaRegistryClientConfig.CLIENT_NAMESPACE.length()),
              Map.Entry::getValue));
      SslFactory sslFactory = new SslFactory(sslConfigs);
      if (sslFactory.sslContext() != null) {
        restService.setSslSocketFactory(sslFactory.sslContext().getSocketFactory());
        restService.setHostnameVerifier(getHostnameVerifier(sslConfigs));
      }
    }
  }

  /**
   * Indexes {@code providers} by schema type, defaulting to Avro alone, and configures each with
   * the {@code schema.providers.}-prefixed entries of {@code configs} and with {@code fetcher} for
   * resolving references. Shared with {@link CachedAsyncSchemaRegistryClient}.
   */
  static Map<String, SchemaProvider> configureProviders(
      List<SchemaProvider> providers, Map<String, ?> configs, SchemaVersionFetcher fetcher) {
    Map<String, SchemaProvider> providersByType = providers != null && !providers.isEmpty()
        ? providers.stream().collect(Collectors.toMap(SchemaProvider::schemaType, p -> p))
        : Collections.singletonMap(AvroSchema.TYPE, new AvroSchemaProvider());
    Map<String, Object> schemaProviderConfigs = new HashMap<>();
    if (configs != null) {
      String prefix = SchemaProvider.SCHEMA_PROVIDERS_PREFIX + ".";
      for (Map.Entry<String, ?> entry : configs.entrySet()) {
        if (entry.getKey().startsWith(prefix)) {
          schemaProviderConfigs.put(
              entry.getKey().substring(prefix.length()), entry.getValue());
        }
      }
    }
    schemaProviderConfigs.put(SchemaProvider.SCHEMA_VERSION_FETCHER_CONFIG, fetcher);
    for (SchemaProvider provider : providersByType.values()) {
      provider.configure(schemaProviderConfigs);
    }
    return providersByType;
  }

  @Override
  public Ticker ticker() {
    return ticker;
  }

  private HostnameVerifier getHostnameVerifier(Map<String, Object> config) {
    String sslEndpointIdentificationAlgo =
            (String) config.get(SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG);

    if (sslEndpointIdentificationAlgo == null
            || sslEndpointIdentificationAlgo.equals("none")
            || sslEndpointIdentificationAlgo.isEmpty()) {
      return (hostname, session) -> true;
    }

    return null;
  }

  @Override
  public Optional<ParsedSchema> parseSchema(
      String schemaType,
      String schemaString,
      List<SchemaReference> references) {
    return parseSchema(new Schema(null, null, null, schemaType, references, schemaString));
  }

  @Override
  public Optional<ParsedSchema> parseSchema(Schema schema) {
    try {
      return Optional.of(parseSchemaOrElseThrow(schema));
    } catch (IOException e) {
      return Optional.empty();
    }
  }

  static Schema contentCacheKey(Map<String, SchemaProvider> providers, Schema schema) {
    // The subject is part of the key only for a provider whose result depends on it, so that two
    // subjects sharing a body do not share the first one's parse. A reference's subject without a
    // context resolves in its referrer's, so a schema with references is keyed by its context.
    SchemaProvider provider = providers.get(
        schema.getSchemaType() != null ? schema.getSchemaType() : AvroSchema.TYPE);
    String subject = provider != null && provider.isSubjectDependent(schema)
        ? schema.getSubject()
        : schema.getReferences() != null && !schema.getReferences().isEmpty()
            ? QualifiedSubject.qualifiedContextFor(
                QualifiedSubject.DEFAULT_TENANT, schema.getSubject())
            : null;
    return new Schema(
        subject, null, null, schema.getSchemaType(), schema.getReferences(),
        schema.getMetadata(), schema.getRuleSet(), schema.getSchema());
  }

  @Override
  public ParsedSchema parseSchemaOrElseThrow(Schema schema) throws IOException {
    // Use a content-based cache key by stripping subject, version, and id,
    // so the same schema content produces the same cache entry regardless of subject
    Schema cacheKey = contentCacheKey(providers, schema);
    try {
      return parsedSchemaCache.get(cacheKey, () -> {
        String schemaType = schema.getSchemaType();
        if (schemaType == null) {
          schemaType = AvroSchema.TYPE;
        }
        SchemaProvider schemaProvider = providers.get(schemaType);
        if (schemaProvider == null) {
          log.error("Invalid schema type {}", schemaType);
          throw new IllegalArgumentException("Invalid schema type " + schemaType);
        }
        return schemaProvider.parseSchemaOrElseThrow(schema, false, false);
      });
    } catch (ExecutionException e) {
      Throwable cause = e.getCause();
      if (cause != null) {
        throw new IOException(cause);
      }
      throw new IOException(e);
    }
  }

  public Map<String, SchemaProvider> getSchemaProviders() {
    return providers;
  }

  private RegisterSchemaRequest toRegisterSchemaRequest(
      ParsedSchema schema, int version, int id, boolean propagateSchemaTags) {
    RegisterSchemaRequest request = new RegisterSchemaRequest(schema);
    if (id >= 0) {
      request.setVersion(version);
      request.setId(id);
    }
    if (propagateSchemaTags) {
      request.setPropagateSchemaTags(true);
    }
    return request;
  }

  /**
   * Registers the request and records the resulting schema by id, shared by the schema- and
   * request-based register paths. Each caller owns its own response cache; only the call itself
   * and the id bookkeeping are common.
   */
  private RegisterSchemaResponse doRegister(
      String subject, RegisterSchemaRequest request, boolean normalize)
      throws IOException, RestClientException, ExecutionException {
    RegisterSchemaResponse response = restService.registerSchema(request, subject, normalize);
    if (response.getSchema() != null) {
      String context = toQualifiedContext(subject);
      final Cache<Integer, Schema> idSchemaMap = idToSchemaCache.get(
          context, () -> CacheBuilder.newBuilder()
              .maximumSize(cacheCapacity)
              .build());
      idSchemaMap.put(response.getId(), new Schema(subject, response));
    }
    // Invalidate latest version cache since a new schema version was registered
    latestVersionCache.invalidate(subject);
    latestWithMetadataCache.invalidateAll();
    return response;
  }

  @Deprecated
  protected ParsedSchema getSchemaByIdFromRegistry(int id, String subject)
      throws IOException, RestClientException {
    Schema schema = getSchemaEntityByIdFromRegistry(id, subject);
    return parseSchemaOrElseThrow(schema);
  }

  protected Schema getSchemaEntityByIdFromRegistry(int id, String subject)
      throws IOException, RestClientException {
    if (missingIdCache.getIfPresent(new SubjectAndInt(subject, id)) != null) {
      throw new RestClientException("Schema " + id + " not found",
          HTTP_NOT_FOUND, SCHEMA_NOT_FOUND_ERROR_CODE);
    }

    SchemaString restSchema;
    try {
      restSchema = restService.getId(id, subject);
    } catch (RestClientException rce) {
      if (isSchemaOrSubjectNotFoundException(rce)) {
        missingIdCache.put(new SubjectAndInt(subject, id), System.currentTimeMillis());
      }
      throw rce;
    }
    return new Schema(restSchema.getSubject(), restSchema.getVersion(), id, restSchema);
  }

  protected ParsedSchema getSchemaByGuidFromRegistry(String guid, String format)
      throws IOException, RestClientException {
    Schema schema = getSchemaEntityByGuid(guid, format);
    Optional<ParsedSchema> parsed = parseSchema(schema);
    return parsed.orElseThrow(() -> new IOException("Invalid schema " + schema.getSchema()
        + " with refs " + schema.getReferences()
        + " of type " + schema.getSchemaType()));
  }

  protected Schema getSchemaEntityByGuidFromRegistry(String guid, String format)
      throws IOException, RestClientException {
    String cacheKey = format != null ? guid + ":" + format : guid;
    if (missingGuidCache.getIfPresent(cacheKey) != null) {
      throw new RestClientException("Schema " + guid + " not found",
          HTTP_NOT_FOUND, SCHEMA_NOT_FOUND_ERROR_CODE);
    }

    SchemaString restSchema;
    try {
      restSchema = restService.getByGuid(guid, format);
    } catch (RestClientException rce) {
      if (isSchemaOrSubjectNotFoundException(rce)) {
        missingGuidCache.put(cacheKey, System.currentTimeMillis());
      }
      throw rce;
    }
    return new Schema(null, null, null, restSchema);
  }

  private int getVersionFromRegistry(String subject, ParsedSchema schema, boolean normalize)
      throws IOException, RestClientException {
    return getIdWithResponseFromRegistry(subject, schema, normalize, true).getVersion();
  }

  private int getIdFromRegistry(String subject, ParsedSchema schema, boolean normalize)
      throws IOException, RestClientException {
    return getIdWithResponseFromRegistry(subject, schema, normalize, false).getId();
  }

  private String getGuidFromRegistry(String subject, ParsedSchema schema, boolean normalize)
      throws IOException, RestClientException {
    return getIdWithResponseFromRegistry(subject, schema, normalize, false).getGuid();
  }

  private RegisterSchemaResponse getIdWithResponseFromRegistry(
      String subject, ParsedSchema schema, boolean normalize, boolean lookupDeletedSchema)
      throws IOException, RestClientException {
    checkMissingSchemaCache(subject, schema, normalize);

    io.confluent.kafka.schemaregistry.client.rest.entities.Schema schemaEntity;
    RegisterSchemaResponse response;
    try {
      RegisterSchemaRequest request = new RegisterSchemaRequest(schema);
      schemaEntity = restService.lookUpSubjectVersion(
          request, subject, normalize, lookupDeletedSchema);
      response = new RegisterSchemaResponse(schemaEntity);
    } catch (RestClientException rce) {
      if (isSchemaOrSubjectNotFoundException(rce)) {
        missingSchemaCache.put(
            new SubjectAndSchema(subject, schema, normalize), System.currentTimeMillis());
      }
      throw rce;
    }
    return response;
  }

  @Override
  public int register(String subject, ParsedSchema schema)
      throws IOException, RestClientException {
    return register(subject, schema, 0, -1);
  }

  @Override
  public int register(String subject, ParsedSchema schema, boolean normalize)
      throws IOException, RestClientException {
    return registerWithResponse(subject, schema, 0, -1, normalize, false).getId();
  }

  @Override
  public int register(String subject, ParsedSchema schema, int version, int id)
      throws IOException, RestClientException {
    return registerWithResponse(subject, schema, version, id, false, false).getId();
  }

  @Override
  public RegisterSchemaResponse registerWithResponse(
      String subject, ParsedSchema schema, boolean normalize, boolean propagateSchemaTags)
      throws IOException, RestClientException {
    return registerWithResponse(subject, schema, 0, -1, normalize, propagateSchemaTags);
  }

  private RegisterSchemaResponse registerWithResponse(
      String subject, ParsedSchema schema, int version, int id,
      boolean normalize, boolean propagateSchemaTags)
      throws IOException, RestClientException {
    try {
      final Cache<SchemaAndNormalize, RegisterSchemaResponse> schemaResponseMap =
          schemaToResponseCache.get(subject, () -> CacheBuilder.newBuilder()
              .maximumSize(cacheCapacity)
              .build());

      SchemaAndNormalize cacheKey = new SchemaAndNormalize(schema, normalize);
      RegisterSchemaResponse cachedResponse = schemaResponseMap.getIfPresent(cacheKey);
      if (cachedResponse != null && (id < 0 || id == cachedResponse.getId())) {
        return cachedResponse;
      }

      synchronized (this) {
        cachedResponse = schemaResponseMap.getIfPresent(cacheKey);
        if (cachedResponse != null && (id < 0 || id == cachedResponse.getId())) {
          return cachedResponse;
        }

        final RegisterSchemaResponse retrievedResponse = doRegister(
            subject,
            toRegisterSchemaRequest(schema, version, id, propagateSchemaTags),
            normalize);
        schemaResponseMap.put(cacheKey, retrievedResponse);
        return retrievedResponse;
      }
    } catch (ExecutionException e) {
      throw new IOException("Error accessing cache", e);
    }
  }

  @Override
  public RegisterSchemaResponse registerWithRequestResponse(
      String subject, RegisterSchemaRequest request, boolean normalize)
      throws IOException, RestClientException {
    try {
      final Cache<RequestAndNormalize, RegisterSchemaResponse> requestResponseMap =
          requestToResponseCache.get(subject, () -> CacheBuilder.newBuilder()
              .maximumSize(cacheCapacity)
              .build());

      RequestAndNormalize cacheKey =
          new RequestAndNormalize(request.copy(), normalize);
      int id = request.getId() != null ? request.getId() : -1;
      RegisterSchemaResponse cachedResponse = requestResponseMap.getIfPresent(cacheKey);
      if (cachedResponse != null && (id < 0 || id == cachedResponse.getId())) {
        return cachedResponse;
      }

      synchronized (this) {
        cachedResponse = requestResponseMap.getIfPresent(cacheKey);
        if (cachedResponse != null && (id < 0 || id == cachedResponse.getId())) {
          return cachedResponse;
        }

        final RegisterSchemaResponse retrievedResponse = doRegister(subject, request, normalize);
        requestResponseMap.put(cacheKey, retrievedResponse);
        return retrievedResponse;
      }
    } catch (ExecutionException e) {
      throw new IOException("Error accessing cache", e);
    }
  }

  @Override
  public ParsedSchema getSchemaById(int id) throws IOException, RestClientException {
    return getSchemaBySubjectAndId(NO_SUBJECT, id);
  }

  @Override
  public ParsedSchema getSchemaBySubjectAndId(String subject, int id)
      throws IOException, RestClientException {
    Schema schema = getSchemaEntityBySubjectAndId(subject, id);
    return parseSchemaOrElseThrow(schema);
  }

  @Override
  public Schema getSchemaEntityBySubjectAndId(String subject, int id)
      throws IOException, RestClientException {
    if (subject == null) {
      subject = NO_SUBJECT;
    }

    try {
      final Cache<Integer, Schema> idSchemaMap = idToSchemaCache.get(
          subject, () -> CacheBuilder.newBuilder()
              .maximumSize(cacheCapacity)
              .build());

      Schema cachedSchema = idSchemaMap.getIfPresent(id);
      if (cachedSchema != null) {
        return cachedSchema;
      }

      synchronized (this) {
        cachedSchema = idSchemaMap.getIfPresent(id);
        if (cachedSchema != null) {
          return cachedSchema;
        }

        final Schema retrievedSchema = getSchemaEntityByIdFromRegistry(id, subject);
        idSchemaMap.put(id, retrievedSchema);
        return retrievedSchema;
      }
    } catch (ExecutionException e) {
      throw new IOException("Error accessing cache", e);
    }
  }

  @Override
  public ParsedSchema getSchemaByGuid(String guid, String format)
      throws IOException, RestClientException {
    String cacheKey = format != null ? guid + ":" + format : guid;
    ParsedSchema cachedSchema = guidToSchemaCache.getIfPresent(cacheKey);
    if (cachedSchema != null) {
      return cachedSchema;
    }
    // Parsed without holding the client's lock, which only its fetch takes: a parse fetching the
    // references takes it, so another thread's parse of the same schema would wait on this one.
    ParsedSchema retrievedSchema = getSchemaByGuidFromRegistry(guid, format);
    guidToSchemaCache.put(cacheKey, retrievedSchema);
    return retrievedSchema;
  }

  @Override
  public ParsedSchema getSchemaBySubjectAndGuid(String subject, String guid, String format)
      throws IOException, RestClientException {
    if (subject == null || subject.isEmpty()) {
      return getSchemaByGuid(guid, format);
    }
    return parseSchemaOrElseThrow(asOf(subject, getSchemaEntityByGuid(guid, format)));
  }

  // The schema with the GUID as fetched, fetched once however it is then read.
  private Schema getSchemaEntityByGuid(String guid, String format)
      throws IOException, RestClientException {
    String cacheKey = format != null ? guid + ":" + format : guid;
    Schema schema = guidToSchemaEntityCache.getIfPresent(cacheKey);
    if (schema == null) {
      synchronized (this) {
        schema = guidToSchemaEntityCache.getIfPresent(cacheKey);
        if (schema == null) {
          schema = getSchemaEntityByGuidFromRegistry(guid, format);
          guidToSchemaEntityCache.put(cacheKey, schema);
        }
      }
    }
    return schema;
  }

  // A schema read as of the subject, in whose context its references resolve, and which a
  // provider whose parse reads the subject is given; the parse cache keys by it only if so.
  static Schema asOf(String subject, Schema schema) {
    return new Schema(subject, null, null, schema.getSchemaType(), schema.getReferences(),
        schema.getMetadata(), schema.getRuleSet(), schema.getSchema());
  }

  @Override
  public List<ParsedSchema> getSchemas(
          String subjectPrefix,
          boolean lookupDeletedSchema,
          boolean latestOnly)
          throws IOException, RestClientException {
    List<Schema> restSchemas = restService.getSchemas(
            subjectPrefix,
            lookupDeletedSchema,
            latestOnly);
    return restSchemas.stream()
        .map(this::parseSchema)
        .filter(Optional::isPresent)
        .map(Optional::get)
        .collect(Collectors.toList());
  }

  @Override
  public List<Schema> getSchemaEntities(
          String subjectPrefix,
          boolean lookupDeletedSchema,
          boolean latestOnly)
          throws IOException, RestClientException {
    return restService.getSchemas(
            subjectPrefix,
            lookupDeletedSchema,
            latestOnly);
  }

  @Override
  public Collection<String> getAllSubjectsById(int id) throws IOException, RestClientException {
    return restService.getAllSubjectsById(id);
  }

  @Override
  public Collection<SubjectVersion> getAllVersionsById(int id) throws IOException,
      RestClientException {
    return restService.getAllVersionsById(id);
  }

  @Override
  public Schema getByVersion(String subject, int version, boolean lookupDeletedSchema) {
    try {
      return getSchemaByVersion(subject, version, lookupDeletedSchema);
    } catch (IOException | RestClientException e) {
      throw new RuntimeException(e);
    }
  }

  private Schema getSchemaByVersion(String subject, int version, boolean lookupDeletedSchema)
      throws IOException, RestClientException {
    try {
      final Cache<Integer, Schema> versionSchemaMap = versionToSchemaCache.get(
          subject, () -> CacheBuilder.newBuilder()
              .maximumSize(cacheCapacity)
              .build());

      // The cache is only used when lookupDeletedSchema is true
      Schema cachedSchema = lookupDeletedSchema ? versionSchemaMap.getIfPresent(version) : null;
      if (cachedSchema != null) {
        return cachedSchema;
      }

      synchronized (this) {
        cachedSchema = lookupDeletedSchema ? versionSchemaMap.getIfPresent(version) : null;
        if (cachedSchema != null) {
          return cachedSchema;
        }

        final Schema retrievedSchema = getSchemaByVersionFromRegistry(
            subject, version, lookupDeletedSchema);
        // The cache is only used when lookupDeletedSchema is true
        if (lookupDeletedSchema) {
          versionSchemaMap.put(version, retrievedSchema);
        }
        return retrievedSchema;
      }
    } catch (ExecutionException e) {
      throw new IOException("Error accessing cache", e);
    }
  }

  private Schema getSchemaByVersionFromRegistry(
      String subject, int version, boolean lookupDeletedSchema)
      throws IOException, RestClientException {
    if (lookupDeletedSchema
        && missingVersionCache.getIfPresent(new SubjectAndInt(subject, version)) != null) {
      throw new RestClientException("Version " + version + " not found",
          HTTP_NOT_FOUND, VERSION_NOT_FOUND_ERROR_CODE);
    }

    Schema restSchema;
    try {
      restSchema = restService.getVersion(subject, version, lookupDeletedSchema);
    } catch (RestClientException rce) {
      if (lookupDeletedSchema && isVersionNotFoundException(rce)) {
        missingVersionCache.put(new SubjectAndInt(subject, version), System.currentTimeMillis());
      }
      throw rce;
    }

    return restSchema;
  }

  @Override
  public SchemaMetadata getSchemaMetadata(String subject, int version)
      throws IOException, RestClientException {
    return getSchemaMetadata(subject, version, false);
  }

  @Override
  public SchemaMetadata getSchemaMetadata(String subject, int version, boolean lookupDeletedSchema)
      throws IOException, RestClientException {
    io.confluent.kafka.schemaregistry.client.rest.entities.Schema response
        = getSchemaByVersion(subject, version, lookupDeletedSchema);
    return new SchemaMetadata(response);
  }

  @Override
  public SchemaMetadata getSchemaMetadata(String subject, int version, String format)
      throws IOException, RestClientException {
    return getSchemaMetadata(subject, version, format, false);
  }

  @Override
  public SchemaMetadata getSchemaMetadata(String subject, int version, String format,
      boolean lookupDeletedSchema) throws IOException, RestClientException {
    if (format == null) {
      return getSchemaMetadata(subject, version, lookupDeletedSchema);
    }
    io.confluent.kafka.schemaregistry.client.rest.entities.Schema response =
        restService.getVersion(DEFAULT_REQUEST_PROPERTIES, subject, version, format,
            lookupDeletedSchema, null);
    return new SchemaMetadata(response);
  }

  @Override
  public SchemaMetadata getLatestSchemaMetadata(String subject)
      throws IOException, RestClientException {
    SchemaMetadata schema = latestVersionCache.getIfPresent(subject);
    if (schema != null) {
      return schema;
    }

    io.confluent.kafka.schemaregistry.client.rest.entities.Schema response
        = restService.getLatestVersion(subject);
    schema = new SchemaMetadata(response);
    latestVersionCache.put(subject, schema);
    return schema;
  }

  @Override
  public SchemaMetadata getLatestSchemaMetadata(String subject, String format)
      throws IOException, RestClientException {
    return getLatestSchemaMetadata(subject, format, false);
  }

  @Override
  public SchemaMetadata getLatestSchemaMetadata(String subject, boolean lookupDeletedSchema)
      throws IOException, RestClientException {
    return getLatestSchemaMetadata(subject, null, lookupDeletedSchema);
  }

  @Override
  public SchemaMetadata getLatestSchemaMetadata(String subject, String format,
      boolean lookupDeletedSchema) throws IOException, RestClientException {
    if (format == null && !lookupDeletedSchema) {
      return getLatestSchemaMetadata(subject);
    }
    io.confluent.kafka.schemaregistry.client.rest.entities.Schema response =
        restService.getLatestVersion(
            DEFAULT_REQUEST_PROPERTIES, subject, format, lookupDeletedSchema, null);
    return new SchemaMetadata(response);
  }

  @Override
  public SchemaMetadata getLatestWithMetadata(String subject, Map<String, String> metadata,
      boolean lookupDeletedSchema) throws IOException, RestClientException {
    SubjectAndMetadata subjectAndMetadata = new SubjectAndMetadata(subject, metadata);
    SchemaMetadata schema = latestWithMetadataCache.getIfPresent(subjectAndMetadata);
    if (schema != null) {
      return schema;
    }

    io.confluent.kafka.schemaregistry.client.rest.entities.Schema response
        = restService.getLatestWithMetadata(subject, metadata, lookupDeletedSchema);
    schema = new SchemaMetadata(response);
    latestWithMetadataCache.put(subjectAndMetadata, schema);
    return schema;
  }

  @Override
  public int getVersion(String subject, ParsedSchema schema)
      throws IOException, RestClientException {
    return getVersion(subject, schema, false);
  }

  @Override
  public int getVersion(String subject, ParsedSchema schema, boolean normalize)
      throws IOException, RestClientException {
    try {
      final Cache<SchemaAndNormalize, Integer> schemaVersionMap = schemaToVersionCache.get(
          subject, () -> CacheBuilder.newBuilder()
              .maximumSize(cacheCapacity)
              .build());

      SchemaAndNormalize cacheKey = new SchemaAndNormalize(schema, normalize);
      Integer cachedVersion = schemaVersionMap.getIfPresent(cacheKey);
      if (cachedVersion != null) {
        return cachedVersion;
      }

      synchronized (this) {
        cachedVersion = schemaVersionMap.getIfPresent(cacheKey);
        if (cachedVersion != null) {
          return cachedVersion;
        }

        final int retrievedVersion = getVersionFromRegistry(subject, schema, normalize);
        schemaVersionMap.put(cacheKey, retrievedVersion);
        return retrievedVersion;
      }
    } catch (ExecutionException e) {
      throw new IOException("Error accessing cache", e);
    }
  }

  @Override
  public List<Integer> getAllVersions(String subject)
      throws IOException, RestClientException {
    return restService.getAllVersions(subject);
  }

  @Override
  public List<Integer> getAllVersions(String subject, boolean lookupDeletedSchema)
      throws IOException, RestClientException {
    return restService.getAllVersions(RestService.DEFAULT_REQUEST_PROPERTIES,
        subject, lookupDeletedSchema);
  }

  /**
   * Not cached here: the registry caches provenance per subject history, and a caller holding a
   * mapping caches that.
   */
  @Override
  public SchemaProvenance getProvenanceById(String subject, int fromId, int toId,
      boolean includeInterior)
      throws IOException, RestClientException {
    return restService.getProvenanceById(RestService.DEFAULT_REQUEST_PROPERTIES,
        subject, fromId, toId, includeInterior);
  }

  @Override
  public SchemaProvenance getProvenanceById(String subject, int fromId, int toId,
      boolean includeInterior, String compatibilityPolicy)
      throws IOException, RestClientException {
    return restService.getProvenanceById(RestService.DEFAULT_REQUEST_PROPERTIES,
        subject, fromId, toId, includeInterior, compatibilityPolicy);
  }

  @Override
  public SchemaProvenance getProvenanceByVersion(String subject, String fromVersion,
      String toVersion, boolean includeInterior)
      throws IOException, RestClientException {
    return restService.getProvenanceByVersion(RestService.DEFAULT_REQUEST_PROPERTIES, subject,
        fromVersion, toVersion, includeInterior);
  }

  @Override
  public SchemaProvenance getProvenanceByVersion(String subject, String fromVersion,
      String toVersion, boolean includeInterior,
      String compatibilityPolicy) throws IOException, RestClientException {
    return restService.getProvenanceByVersion(RestService.DEFAULT_REQUEST_PROPERTIES, subject,
        fromVersion, toVersion, includeInterior, compatibilityPolicy);
  }

  @Override
  public SchemaProvenance getProvenanceByVersion(String subject, String fromVersion,
      String toVersion, boolean includeInterior, String compatibilityPolicy, boolean ifEnabled)
      throws IOException, RestClientException {
    return restService.getProvenanceByVersion(RestService.DEFAULT_REQUEST_PROPERTIES, subject,
        fromVersion, toVersion, includeInterior, compatibilityPolicy, ifEnabled);
  }

  @Override
  public SchemaProvenance getProvenanceToVersion(String subject, int fromId, int toVersion,
      boolean includeInterior)
      throws IOException, RestClientException {
    return restService.getProvenanceToVersion(RestService.DEFAULT_REQUEST_PROPERTIES, subject,
        fromId, toVersion, includeInterior);
  }

  @Override
  public SchemaProvenance getProvenanceToVersion(String subject, int fromId, int toVersion,
      boolean includeInterior, String compatibilityPolicy)
      throws IOException, RestClientException {
    return restService.getProvenanceToVersion(RestService.DEFAULT_REQUEST_PROPERTIES, subject,
        fromId, toVersion, includeInterior, compatibilityPolicy);
  }

  @Override
  public int getId(String subject, ParsedSchema schema)
      throws IOException, RestClientException {
    return getId(subject, schema, false);
  }

  @Override
  public int getId(String subject, ParsedSchema schema, boolean normalize)
      throws IOException, RestClientException {
    try {
      final Cache<SchemaAndNormalize, Integer> schemaIdMap = schemaToIdCache.get(
          subject, () -> CacheBuilder.newBuilder()
              .maximumSize(cacheCapacity)
              .build());

      SchemaAndNormalize cacheKey = new SchemaAndNormalize(schema, normalize);
      Integer cachedId = schemaIdMap.getIfPresent(cacheKey);
      if (cachedId != null) {
        return cachedId;
      }

      synchronized (this) {
        cachedId = schemaIdMap.getIfPresent(cacheKey);
        if (cachedId != null) {
          return cachedId;
        }

        final RegisterSchemaResponse retrievedResponse =
            getIdWithResponseFromRegistry(subject, schema, normalize, false);
        final int retrievedId = retrievedResponse.getId();
        schemaIdMap.put(cacheKey, retrievedId);
        if (retrievedResponse.getSchema() != null) {
          String context = toQualifiedContext(subject);
          final Cache<Integer, Schema> idSchemaMap = idToSchemaCache.get(
              context, () -> CacheBuilder.newBuilder()
                  .maximumSize(cacheCapacity)
                  .build());
          idSchemaMap.put(retrievedId, new Schema(subject, retrievedResponse));
        }
        return retrievedId;
      }
    } catch (ExecutionException e) {
      throw new IOException("Error accessing cache", e);
    }
  }

  public String getGuid(String subject, ParsedSchema schema)
      throws IOException, RestClientException {
    return getGuid(subject, schema, false);
  }

  public String getGuid(
      String subject, ParsedSchema schema, boolean normalize)
      throws IOException, RestClientException {
    try {
      final Cache<SchemaAndNormalize, String> guidMap = schemaToGuidCache.get(
          subject, () -> CacheBuilder.newBuilder()
              .maximumSize(cacheCapacity)
              .build());

      SchemaAndNormalize cacheKey = new SchemaAndNormalize(schema, normalize);
      String cachedGuid = guidMap.getIfPresent(cacheKey);
      if (cachedGuid != null) {
        return cachedGuid;
      }

      synchronized (this) {
        cachedGuid = guidMap.getIfPresent(cacheKey);
        if (cachedGuid != null) {
          return cachedGuid;
        }

        final String retrievedGuid = getGuidFromRegistry(subject, schema, normalize);
        // A registry omits the guid of a stored schema without a body; caches reject null
        if (retrievedGuid == null) {
          throw new IOException(
              "Schema registry returned no guid for the schema under subject " + subject);
        }
        guidMap.put(cacheKey, retrievedGuid);
        // A schema with references is the caller's, read in its subject's context; a read by
        // GUID alone reads them in the default context, so it fetches its own.
        if (schema.references().isEmpty()) {
          guidToSchemaCache.put(retrievedGuid, schema);
        }
        return retrievedGuid;
      }
    } catch (ExecutionException e) {
      throw new IOException("Error accessing cache", e);
    }
  }

  @Override
  public RegisterSchemaResponse getIdWithResponse(
      String subject, ParsedSchema schema, boolean normalize)
      throws IOException, RestClientException {
    try {
      final Cache<SchemaAndNormalize, RegisterSchemaResponse> schemaResponseMap =
          schemaToResponseCache.get(subject, () -> CacheBuilder.newBuilder()
              .maximumSize(cacheCapacity)
              .build());

      SchemaAndNormalize cacheKey = new SchemaAndNormalize(schema, normalize);
      RegisterSchemaResponse cachedResponse = schemaResponseMap.getIfPresent(cacheKey);
      if (cachedResponse != null) {
        // Allow the schema to be looked up again if version is not valid
        // This is for backward compatibility with versions before CP 8.0
        if (cachedResponse.getVersion() != null && cachedResponse.getVersion() > 0) {
          return cachedResponse;
        }
      }

      synchronized (this) {
        cachedResponse = schemaResponseMap.getIfPresent(cacheKey);
        if (cachedResponse != null) {
          // Allow the schema to be looked up again if version is not valid
          // This is for backward compatibility with versions before CP 8.0
          if (cachedResponse.getVersion() != null && cachedResponse.getVersion() > 0) {
            return cachedResponse;
          }
        }

        final RegisterSchemaResponse retrievedResponse =
            getIdWithResponseFromRegistry(subject, schema, normalize, false);
        schemaResponseMap.put(cacheKey, retrievedResponse);
        if (retrievedResponse.getSchema() != null) {
          String context = toQualifiedContext(subject);
          final Cache<Integer, Schema> idSchemaMap = idToSchemaCache.get(
              context, () -> CacheBuilder.newBuilder()
                  .maximumSize(cacheCapacity)
                  .build());
          idSchemaMap.put(retrievedResponse.getId(), new Schema(subject, retrievedResponse));
        }
        return retrievedResponse;
      }
    } catch (ExecutionException e) {
      throw new IOException("Error accessing cache", e);
    }
  }

  /**
   * Unlike {@link #getIdWithResponse(String, ParsedSchema, boolean)}, this does not consult the
   * missing-schema cache: that cache is keyed by parsed schema, and a request carrying a body no
   * provider can parse has none. A lookup of a known-missing schema therefore reaches the registry
   * rather than short-circuiting, which costs a round trip but returns the same result.
   */
  @Override
  public RegisterSchemaResponse getIdWithRequestResponse(
      String subject, RegisterSchemaRequest request, boolean normalize)
      throws IOException, RestClientException {
    try {
      final Cache<RequestAndNormalize, RegisterSchemaResponse> requestResponseMap =
          requestToResponseCache.get(subject, () -> CacheBuilder.newBuilder()
              .maximumSize(cacheCapacity)
              .build());

      RequestAndNormalize cacheKey =
          new RequestAndNormalize(request.copy(), normalize);
      RegisterSchemaResponse cachedResponse = requestResponseMap.getIfPresent(cacheKey);
      if (cachedResponse != null) {
        // Allow the schema to be looked up again if version is not valid
        // This is for backward compatibility with versions before CP 8.0
        if (cachedResponse.getVersion() != null && cachedResponse.getVersion() > 0) {
          return cachedResponse;
        }
      }

      synchronized (this) {
        cachedResponse = requestResponseMap.getIfPresent(cacheKey);
        if (cachedResponse != null) {
          // Allow the schema to be looked up again if version is not valid
          // This is for backward compatibility with versions before CP 8.0
          if (cachedResponse.getVersion() != null && cachedResponse.getVersion() > 0) {
            return cachedResponse;
          }
        }

        Schema schemaEntity = restService.lookUpSubjectVersion(request, subject, normalize, false);
        final RegisterSchemaResponse retrievedResponse = new RegisterSchemaResponse(schemaEntity);
        requestResponseMap.put(cacheKey, retrievedResponse);
        if (retrievedResponse.getSchema() != null) {
          String context = toQualifiedContext(subject);
          final Cache<Integer, Schema> idSchemaMap = idToSchemaCache.get(
              context, () -> CacheBuilder.newBuilder()
                  .maximumSize(cacheCapacity)
                  .build());
          idSchemaMap.put(retrievedResponse.getId(), new Schema(subject, retrievedResponse));
        }
        return retrievedResponse;
      }
    } catch (ExecutionException e) {
      throw new IOException("Error accessing cache", e);
    }
  }

  @Override
  public List<Integer> deleteSubject(String subject,
           boolean isPermanent) throws IOException, RestClientException {
    return deleteSubject(DEFAULT_REQUEST_PROPERTIES, subject, isPermanent);
  }

  @Override
  public synchronized List<Integer> deleteSubject(
      Map<String, String> requestProperties, String subject, boolean isPermanent)
      throws IOException, RestClientException {
    Objects.requireNonNull(subject, "subject");
    schemaToVersionCache.invalidate(subject);
    if (isPermanent) {
      versionToSchemaCache.invalidate(subject);
    }
    idToSchemaCache.invalidate(subject);
    schemaToIdCache.invalidate(subject);
    schemaToResponseCache.invalidate(subject);
    requestToResponseCache.invalidate(subject);
    latestVersionCache.invalidate(subject);
    latestWithMetadataCache.invalidateAll();
    return restService.deleteSubject(requestProperties, subject, isPermanent);
  }

  @Override
  public Integer deleteSchemaVersion(String subject, String version, boolean isPermanent)
      throws IOException, RestClientException {
    return deleteSchemaVersion(DEFAULT_REQUEST_PROPERTIES, subject, version, isPermanent);
  }

  @Override
  public synchronized Integer deleteSchemaVersion(
      Map<String, String> requestProperties,
      String subject,
      String version,
      boolean isPermanent)
      throws IOException, RestClientException {
    Cache<SchemaAndNormalize, Integer> versionCache = schemaToVersionCache.getIfPresent(subject);
    if (versionCache != null) {
      versionCache.asMap().values().remove(Integer.valueOf(version));
    }
    if (isPermanent) {
      Cache<Integer, Schema> schemaCache = versionToSchemaCache.getIfPresent(subject);
      if (schemaCache != null) {
        schemaCache.invalidate(Integer.valueOf(version));
      }
    }
    latestVersionCache.invalidate(subject);
    latestWithMetadataCache.invalidateAll();
    return restService.deleteSchemaVersion(requestProperties, subject, version, isPermanent);
  }

  @Override
  public boolean testCompatibility(String subject, ParsedSchema schema)
      throws IOException, RestClientException {
    RegisterSchemaRequest request = new RegisterSchemaRequest(schema);
    return restService.testCompatibility(request, subject, "latest", false, false).isEmpty();
  }

  @Override
  public List<String> testCompatibilityVerbose(String subject, ParsedSchema schema)
          throws IOException, RestClientException {
    RegisterSchemaRequest request = new RegisterSchemaRequest(schema);
    return restService.testCompatibility(request, subject, "latest", false, true);
  }

  @Override
  public List<String> testCompatibilityVerbose(
      String subject, ParsedSchema schema, boolean normalize)
      throws IOException, RestClientException {
    RegisterSchemaRequest request = new RegisterSchemaRequest(schema);
    return restService.testCompatibility(request, subject, "latest", normalize, true);
  }

  @Override
  public List<String> testCompatibilityVerboseWithRequest(
      String subject, RegisterSchemaRequest request, boolean normalize)
      throws IOException, RestClientException {
    return restService.testCompatibility(request, subject, "latest", normalize, true);
  }

  @Override
  public Config updateConfig(String subject, Config config)
      throws IOException, RestClientException {
    ConfigUpdateRequest response = restService.updateConfig(
        new ConfigUpdateRequest(config), subject);
    return new Config(response);
  }

  @Override
  public Config getConfig(String subject) throws IOException, RestClientException {
    return restService.getConfig(subject);
  }

  @Override
  public Config getConfig(
      String subject, boolean defaultToGlobal) 
      throws IOException, RestClientException {
    return restService.getConfig(subject, defaultToGlobal);
  }

  @Override
  public void deleteConfig(String subject) throws IOException, RestClientException {
    restService.deleteConfig(subject);
  }

  @Override
  public String setMode(String mode)
      throws IOException, RestClientException {
    ModeUpdateRequest response = restService.setMode(mode);
    return response.getMode();
  }

  @Override
  public String setMode(String mode, String subject)
      throws IOException, RestClientException {
    ModeUpdateRequest response = restService.setMode(mode, subject);
    return response.getMode();
  }

  @Override
  public String setMode(String mode, String subject, boolean force)
      throws IOException, RestClientException {
    ModeUpdateRequest response = restService.setMode(mode, subject, force);
    return response.getMode();
  }

  @Override
  public String getMode() throws IOException, RestClientException {
    Mode response = restService.getMode();
    return response.getMode();
  }

  @Override
  public String getMode(String subject) throws IOException, RestClientException {
    Mode response = restService.getMode(subject);
    return response.getMode();
  }

  @Override
  public void deleteMode(String subject) throws IOException, RestClientException {
    restService.deleteSubjectMode(subject);
  }

  @Override
  public Collection<String> getAllContexts() throws IOException, RestClientException {
    return restService.getAllContexts();
  }

  @Override
  public SchemaRegistryDeployment getSchemaRegistryDeployment() 
      throws IOException, RestClientException {
    return restService.getSchemaRegistryDeployment();
  }

  @Override
  public SchemaRegistryServerVersion getSchemaRegistryServerVersion()
      throws IOException, RestClientException {
    return restService.getSchemaRegistryServerVersion();
  }

  @Override
  public Collection<String> getAllSubjects() throws IOException, RestClientException {
    return restService.getAllSubjects();
  }

  @Override
  public Collection<String> getAllSubjects(boolean lookupDeletedSubject)
      throws IOException, RestClientException {
    return restService.getAllSubjects(lookupDeletedSubject);
  }

  @Override
  public Collection<String> getAllSubjectsByPrefix(String subjectPrefix) throws IOException,
      RestClientException {
    return restService.getAllSubjects(subjectPrefix, false);
  }

  @Override
  public synchronized void reset() {
    schemaToResponseCache.invalidateAll();
    requestToResponseCache.invalidateAll();
    schemaToIdCache.invalidateAll();
    idToSchemaCache.invalidateAll();
    schemaToVersionCache.invalidateAll();
    versionToSchemaCache.invalidateAll();
    schemaToGuidCache.invalidateAll();
    guidToSchemaCache.invalidateAll();
    guidToSchemaEntityCache.invalidateAll();
    latestVersionCache.invalidateAll();
    latestWithMetadataCache.invalidateAll();
    missingSchemaCache.invalidateAll();
    missingIdCache.invalidateAll();
    missingGuidCache.invalidateAll();
    missingVersionCache.invalidateAll();
  }

  @Override
  public void close() throws IOException {
    if (restService != null) {
      restService.close();
    }
  }

  @Override
  public AssociationResponse createAssociation(AssociationCreateOrUpdateRequest request)
      throws IOException, RestClientException {
    return restService.createAssociation(DEFAULT_REQUEST_PROPERTIES, null, false, request);
  }

  @Override
  public AssociationResponse createOrUpdateAssociation(AssociationCreateOrUpdateRequest request)
      throws IOException, RestClientException {
    return restService.createOrUpdateAssociation(DEFAULT_REQUEST_PROPERTIES, null, false, request);
  }

  @Override
  public List<Association> getAssociationsBySubject(String subject,
      String resourceType, List<String> associationTypes, String lifecycle, int offset, int limit)
      throws IOException, RestClientException {
    LifecyclePolicy lifecyclePolicy = lifecycle != null ? LifecyclePolicy.valueOf(lifecycle) : null;
    return restService.getAssociationsBySubject(
        DEFAULT_REQUEST_PROPERTIES, subject, resourceType, associationTypes, lifecyclePolicy,
        offset, limit);
  }

  @Override
  public List<Association> getAssociationsByResourceId(String resourceId,
      String resourceType, List<String> associationTypes, String lifecycle, int offset, int limit)
      throws IOException, RestClientException {
    LifecyclePolicy lifecyclePolicy = lifecycle != null ? LifecyclePolicy.valueOf(lifecycle) : null;
    return restService.getAssociationsByResourceId(
        DEFAULT_REQUEST_PROPERTIES, resourceId, resourceType, associationTypes, lifecyclePolicy,
        offset, limit);
  }

  @Override
  public List<Association> getAssociationsByResourceName(String resourceName,
      String resourceNamespace, String resourceType, List<String> associationTypes,
      String lifecycle, int offset, int limit) throws IOException, RestClientException {
    LifecyclePolicy lifecyclePolicy = lifecycle != null ? LifecyclePolicy.valueOf(lifecycle) : null;
    return restService.getAssociationsByResourceName(
        DEFAULT_REQUEST_PROPERTIES, resourceName, resourceNamespace, resourceType, associationTypes,
        lifecyclePolicy, offset, limit);
  }

  @Override
  public void deleteAssociations(String resourceId, String resourceType,
                                  List<String> associationTypes, boolean cascadeLifecycle)
      throws IOException, RestClientException {
    restService.deleteAssociations(DEFAULT_REQUEST_PROPERTIES,
        resourceId, resourceType, associationTypes, cascadeLifecycle, false);
  }

  @Override
  public AssociationBatchResponse batchGetAssociations(
      boolean includeSchemas, AssociationBatchGetRequest request)
      throws IOException, RestClientException {
    return restService.batchGetAssociations(DEFAULT_REQUEST_PROPERTIES, includeSchemas, request);
  }

  @Override
  public AssociationBatchResponse mutateAssociations(
      String context, Boolean dryRun, AssociationBatchRequest request)
      throws IOException, RestClientException {
    return restService.mutateAssociations(DEFAULT_REQUEST_PROPERTIES, context, dryRun, request);
  }

  private void checkMissingSchemaCache(String subject, ParsedSchema schema, boolean normalize)
      throws RestClientException {
    if (missingSchemaCache.getIfPresent(
        new SubjectAndSchema(subject, schema, normalize)) != null) {
      throw new RestClientException("Schema not found",
          HTTP_NOT_FOUND, SCHEMA_NOT_FOUND_ERROR_CODE);
    }
  }

  static boolean isVersionNotFoundException(RestClientException rce) {
    return rce.getStatus() == HTTP_NOT_FOUND && rce.getErrorCode() == VERSION_NOT_FOUND_ERROR_CODE;
  }

  static boolean isSchemaOrSubjectNotFoundException(RestClientException rce) {
    return rce.getStatus() == HTTP_NOT_FOUND
        && (rce.getErrorCode() == SCHEMA_NOT_FOUND_ERROR_CODE
        || rce.getErrorCode() == SUBJECT_NOT_FOUND_ERROR_CODE);
  }

  static String toQualifiedContext(String subject) {
    QualifiedSubject qualifiedSubject =
        QualifiedSubject.create(QualifiedSubject.DEFAULT_TENANT, subject);
    return qualifiedSubject != null ? qualifiedSubject.toQualifiedContext() : NO_SUBJECT;
  }

  static class SchemaAndNormalize {
    private final ParsedSchema schema;
    private final boolean normalize;

    SchemaAndNormalize(ParsedSchema schema, boolean normalize) {
      this.schema = schema;
      this.normalize = normalize;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      SchemaAndNormalize that = (SchemaAndNormalize) o;
      return normalize == that.normalize && schema.equals(that.schema);
    }

    @Override
    public int hashCode() {
      return Objects.hash(schema, normalize);
    }
  }

  static class RequestAndNormalize {
    private final RegisterSchemaRequest request;
    private final boolean normalize;

    RequestAndNormalize(RegisterSchemaRequest request, boolean normalize) {
      this.request = request;
      this.normalize = normalize;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      RequestAndNormalize that = (RequestAndNormalize) o;
      return normalize == that.normalize && request.equals(that.request);
    }

    @Override
    public int hashCode() {
      return Objects.hash(request, normalize);
    }
  }

  static class SubjectAndSchema {
    private final String subject;
    private final ParsedSchema schema;
    private final boolean normalize;

    public SubjectAndSchema(String subject, ParsedSchema schema, boolean normalize) {
      this.subject = subject;
      this.schema = schema;
      this.normalize = normalize;
    }

    public String subject() {
      return subject;
    }

    public ParsedSchema schema() {
      return schema;
    }

    public boolean normalize() {
      return normalize;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      SubjectAndSchema that = (SubjectAndSchema) o;
      return Objects.equals(subject, that.subject) && schema.equals(that.schema)
          && normalize == that.normalize;
    }

    @Override
    public int hashCode() {
      return Objects.hash(subject, schema, normalize);
    }

    @Override
    public String toString() {
      return "SubjectAndSchema{" + "subject='" + subject + '\'' + ", schema=" + schema
          + ", normalize=" + normalize + '}';
    }
  }

  static class SubjectAndInt {
    private final String subject;
    private final int id;

    public SubjectAndInt(String subject, int id) {
      this.subject = subject;
      this.id = id;
    }

    public String subject() {
      return subject;
    }

    public int id() {
      return id;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      SubjectAndInt that = (SubjectAndInt) o;
      return Objects.equals(subject, that.subject) && id == that.id;
    }

    @Override
    public int hashCode() {
      return Objects.hash(subject, id);
    }

    @Override
    public String toString() {
      return "SubjectAndId{" + "subject='" + subject + '\'' + ", id=" + id + '}';
    }
  }

  static class SubjectAndMetadata {
    private final String subject;
    private final Map<String, String> metadata;

    public SubjectAndMetadata(String subject, Map<String, String> metadata) {
      this.subject = subject;
      this.metadata = ImmutableMap.copyOf(metadata);
    }

    public String subject() {
      return subject;
    }

    public Map<String, String> metadata() {
      return metadata;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      SubjectAndMetadata that = (SubjectAndMetadata) o;
      return Objects.equals(subject, that.subject) && Objects.equals(metadata, that.metadata);
    }

    @Override
    public int hashCode() {
      return Objects.hash(subject, metadata);
    }

    @Override
    public String toString() {
      return "SubjectAndMetadata{" + "subject='" + subject + '\'' + ", metadata=" + metadata + '}';
    }
  }
}
