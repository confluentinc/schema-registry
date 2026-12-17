/*
 * Copyright 2025 Confluent Inc.
 *
 * Licensed under the Confluent Community License (the "License"); you may not use
 * this file except in compliance with the License.  You may obtain a copy of the
 * License at
 *
 * http://www.confluent.io/confluent-community-license
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OF ANY KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations under the License.
 */

package io.confluent.kafka.schemaregistry.storage;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.LoadingCache;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Sets;
import io.confluent.kafka.schemaregistry.CompatibilityLevel;
import io.confluent.kafka.schemaregistry.CompatibilityPolicy;
import io.confluent.kafka.schemaregistry.storage.ProvenancePolicyChecker.PairBy;
import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.ParsedSchemaHolder;
import io.confluent.kafka.schemaregistry.ProvenanceAlgorithm;
import io.confluent.kafka.schemaregistry.SchemaProvider;
import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.avro.AvroSchemaProvider;
import io.confluent.kafka.schemaregistry.client.rest.entities.Association;
import io.confluent.kafka.schemaregistry.client.rest.entities.Config;
import io.confluent.kafka.schemaregistry.client.rest.entities.ContextId;
import io.confluent.kafka.schemaregistry.client.rest.entities.ErrorMessage;
import io.confluent.kafka.schemaregistry.client.rest.entities.ExtendedSchema;
import io.confluent.kafka.schemaregistry.client.rest.entities.LifecyclePolicy;
import io.confluent.kafka.schemaregistry.client.rest.entities.Metadata;
import io.confluent.kafka.schemaregistry.client.rest.entities.OpType;
import io.confluent.kafka.schemaregistry.client.rest.entities.Rule;
import io.confluent.kafka.schemaregistry.client.rest.entities.RuleSet;
import io.confluent.kafka.schemaregistry.client.rest.entities.Schema;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaEntity;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaReference;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaString;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaTags;
import io.confluent.kafka.schemaregistry.client.rest.entities.SubjectVersion;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationBatchGetRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationBatchRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationBatchResponse;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationCreateOrUpdateInfo;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationCreateOrUpdateOp;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationCreateOrUpdateRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationDeleteOp;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationGetRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationInfo;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationOp;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationOpRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationResponse;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationResult;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.ModeUpdateRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.RegisterSchemaRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.TagSchemaRequest;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.IllegalPropertyException;
import io.confluent.kafka.schemaregistry.exceptions.AssociationBatchLimitExceededException;
import io.confluent.kafka.schemaregistry.exceptions.AssociationForResourceExistsException;
import io.confluent.kafka.schemaregistry.exceptions.AssociationForSubjectExistsException;
import io.confluent.kafka.schemaregistry.exceptions.AssociationFrozenException;
import io.confluent.kafka.schemaregistry.exceptions.IncompatibleSchemaException;
import io.confluent.kafka.schemaregistry.exceptions.NoActiveSubjectVersionExistsException;
import io.confluent.kafka.schemaregistry.exceptions.OperationNotPermittedException;
import io.confluent.kafka.schemaregistry.exceptions.ReferenceExistsException;
import io.confluent.kafka.schemaregistry.exceptions.SchemaRegistryStoreException;
import io.confluent.kafka.schemaregistry.exceptions.SchemaTooLargeException;
import io.confluent.kafka.schemaregistry.exceptions.StrongAssociationForSubjectExistsException;
import io.confluent.kafka.schemaregistry.exceptions.TooManyAssociationsException;
import io.confluent.kafka.schemaregistry.json.JsonSchema;
import io.confluent.kafka.schemaregistry.json.JsonSchemaProvider;
import io.confluent.kafka.schemaregistry.protobuf.ProtobufSchemaProvider;
import io.confluent.kafka.schemaregistry.type.logical.LogicalSchemaProvider;
import io.confluent.kafka.schemaregistry.type.logical.policy.Incompatibility;
import io.confluent.kafka.schemaregistry.client.security.SslFactory;
import io.confluent.kafka.schemaregistry.exceptions.InvalidSchemaException;
import io.confluent.kafka.schemaregistry.exceptions.InvalidVersionException;
import io.confluent.kafka.schemaregistry.exceptions.SchemaRegistryException;
import io.confluent.kafka.schemaregistry.metrics.MetricsContainer;
import io.confluent.kafka.schemaregistry.metrics.SchemaRegistryMetric;
import io.confluent.kafka.schemaregistry.rest.SchemaRegistryConfig;
import io.confluent.kafka.schemaregistry.rest.exceptions.Errors;
import io.confluent.kafka.schemaregistry.rest.VersionId;
import io.confluent.kafka.schemaregistry.rest.extensions.SchemaRegistryResourceExtension;
import io.confluent.kafka.schemaregistry.rest.handlers.CompositeUpdateRequestHandler;
import io.confluent.kafka.schemaregistry.rest.handlers.UpdateRequestHandler;
import io.confluent.kafka.schemaregistry.storage.encoder.MetadataEncoderService;
import io.confluent.kafka.schemaregistry.storage.exceptions.StoreException;
import io.confluent.kafka.schemaregistry.utils.JacksonMapper;
import io.confluent.kafka.schemaregistry.utils.QualifiedSubject;
import io.confluent.rest.NamedURI;
import io.confluent.rest.RestConfig;
import io.confluent.rest.exceptions.RestConstraintViolationException;
import io.confluent.rest.exceptions.RestException;
import io.confluent.rest.exceptions.RestServerErrorException;
import java.util.Comparator;
import java.util.HashSet;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.utils.Time;
import org.eclipse.jetty.server.Handler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.net.ssl.HostnameVerifier;
import java.security.KeyStore;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Lock;
import java.util.function.BiFunction;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static io.confluent.kafka.schemaregistry.rest.exceptions.Errors.ASSOCIATION_FOR_RESOURCE_EXISTS_ERROR_CODE;
import static io.confluent.kafka.schemaregistry.rest.exceptions.Errors.ASSOCIATION_FOR_RESOURCE_EXISTS_MESSAGE_FORMAT;
import static io.confluent.kafka.schemaregistry.rest.exceptions.Errors.ASSOCIATION_FOR_SUBJECT_EXISTS_ERROR_CODE;
import static io.confluent.kafka.schemaregistry.rest.exceptions.Errors.ASSOCIATION_FOR_SUBJECT_EXISTS_MESSAGE_FORMAT;
import static io.confluent.kafka.schemaregistry.rest.exceptions.Errors.ASSOCIATION_FROZEN_ERROR_CODE;
import static io.confluent.kafka.schemaregistry.rest.exceptions.Errors.ASSOCIATION_FROZEN_MESSAGE_FORMAT;
import static io.confluent.kafka.schemaregistry.rest.exceptions.Errors.INCOMPATIBLE_SCHEMA_ERROR_CODE;
import static io.confluent.kafka.schemaregistry.rest.exceptions.Errors.INVALID_ASSOCIATION_ERROR_CODE;
import static io.confluent.kafka.schemaregistry.rest.exceptions.Errors.NO_ACTIVE_SUBJECT_VERSION_EXISTS_ERROR_CODE;
import static io.confluent.kafka.schemaregistry.rest.exceptions.Errors.NO_ACTIVE_SUBJECT_VERSION_EXISTS_MESSAGE_FORMAT;
import static io.confluent.kafka.schemaregistry.rest.exceptions.Errors.OPERATION_NOT_PERMITTED_ERROR_CODE;
import static io.confluent.kafka.schemaregistry.rest.exceptions.Errors.REFERENCE_EXISTS_ERROR_CODE;
import static io.confluent.kafka.schemaregistry.rest.exceptions.Errors.SCHEMA_TOO_LARGE_ERROR_CODE;
import static io.confluent.kafka.schemaregistry.rest.exceptions.Errors.STRONG_ASSOCIATION_FOR_SUBJECT_EXISTS_ERROR_CODE;
import static io.confluent.kafka.schemaregistry.rest.exceptions.Errors.STRONG_ASSOCIATION_FOR_SUBJECT_EXISTS_MESSAGE_FORMAT;
import static io.confluent.kafka.schemaregistry.rest.exceptions.RestInvalidAssociationException.INVALID_ASSOCIATION_MESSAGE_FORMAT;
import static io.confluent.kafka.schemaregistry.rest.exceptions.RestReferenceExistsException.REFERENCE_EXISTS_MESSAGE_FORMAT;

import static io.confluent.kafka.schemaregistry.client.rest.entities.Metadata.mergeMetadata;
import static io.confluent.kafka.schemaregistry.client.rest.entities.RuleSet.mergeRuleSets;
import static io.confluent.kafka.schemaregistry.storage.FilteredIterator.filter;
import static io.confluent.kafka.schemaregistry.storage.TransformedIterator.transform;
import static io.confluent.kafka.schemaregistry.utils.QualifiedSubject.CONTEXT_DELIMITER;
import static io.confluent.kafka.schemaregistry.utils.QualifiedSubject.CONTEXT_PREFIX;
import static io.confluent.kafka.schemaregistry.utils.QualifiedSubject.CONTEXT_WILDCARD;
import static io.confluent.kafka.schemaregistry.utils.QualifiedSubject.DEFAULT_CONTEXT;
import static io.confluent.kafka.schemaregistry.utils.QualifiedSubject.GLOBAL_CONTEXT_NAME;
import static io.confluent.kafka.schemaregistry.utils.QualifiedSubject.WILDCARD;

/**
 * Abstract base class for SchemaRegistry implementations that provides common state management
 * and shared functionality.
 */
public abstract class AbstractSchemaRegistry implements SchemaRegistry,
        SslFactory.SslFactoryCreated {

  private static final Logger log = LoggerFactory.getLogger(AbstractSchemaRegistry.class);

  // A beforeVersion bounding nothing: the candidate comes after every stored version.
  private static final int AFTER_LATEST = Integer.MAX_VALUE;

  private static final long CASCADE_DELETE_SHUTDOWN_TIMEOUT_MS = 10_000;

  protected static final Lock NO_OP_LOCK = new Lock() {

    @Override
    public void lock() {
    }

    @Override
    public void lockInterruptibly() {
    }

    @Override
    public boolean tryLock() {
      return true;
    }

    @Override
    public boolean tryLock(long time, TimeUnit unit) {
      return true;
    }

    @Override
    public void unlock() {
    }

    @Override
    public java.util.concurrent.locks.Condition newCondition() {
      throw new UnsupportedOperationException();
    }
  };

  protected Store<SchemaRegistryKey, SchemaRegistryValue> store;

  protected final SchemaRegistryConfig config;
  protected final Map<String, Object> props;
  protected final MetricsContainer metricsContainer;
  protected final Map<String, SchemaProvider> providers;
  protected final List<SchemaRegistryResourceExtension> resourceExtensions;
  protected final List<Handler.Singleton> customHandler;
  protected final List<UpdateRequestHandler> updateRequestHandlers;
  protected final SslFactory sslFactory;
  protected final LoadingCache<RawSchema, ParsedSchema> newSchemaCache;
  protected final LoadingCache<RawSchema, ParsedSchema> oldSchemaCache;
  protected final CompatibilityLevel defaultCompatibilityLevel;
  protected final boolean defaultValidateFields;
  /**
   * The logical checks for a subject without provenance: every check.
   */
  static final Set<Incompatibility.Rule> LOGICAL_CHECKS =
      Collections.unmodifiableSet(Incompatibility.Rule.defaults());
  /**
   * The logical checks for a subject with provenanceAlgorithm=ENABLED: fields may be deleted,
   * renamed and reordered, as provenance pairs them by check id.
   */
  static final Set<Incompatibility.Rule> PROVENANCE_CHECKS = Collections.unmodifiableSet(
      LogicalPolicyChecker.parseChecks(
          Arrays.asList("-FIELD_DELETED", "-FIELD_RENAMED", "-FIELD_REORDERED")));

  /**
   * The provenanceAlgorithm of a subject that sets none, or null for DISABLED.
   */
  protected final ProvenanceAlgorithm defaultProvenanceAlgorithm;
  protected final boolean defaultValidateNewSchemas;
  protected final Mode defaultMode;
  protected final int schemaSearchDefaultLimit;
  protected final int schemaSearchMaxLimit;
  protected final int subjectVersionSearchDefaultLimit;
  protected final int subjectVersionSearchMaxLimit;
  protected final int subjectSearchDefaultLimit;
  protected final int contextSearchMaxLimit;
  protected final int contextSearchDefaultLimit;
  protected final int subjectSearchMaxLimit;
  protected final boolean allowModeChanges;
  protected final AtomicBoolean initialized;
  protected final Time time;

  protected LookupCache<SchemaRegistryKey, SchemaRegistryValue> lookupCache;
  // Set only where it is invalidated from the schemas topic, so not by subclasses
  private volatile LookupMissCache lookupMissCache;
  protected MetadataEncoderService metadataEncoder;
  protected RuleSetHandler ruleSetHandler;

  private final LockChainedExecutor cascadeDeleteExecutor;
  // Queued cascaded deletes that have not finished, one entry per delete
  private final Set<CascadeDeleteTask> pendingCascadeDeletes = ConcurrentHashMap.newKeySet();

  /**
   * Constructs an AbstractSchemaRegistry with the given configuration.
   *
   * @param config the schema registry configuration
   * @param metricsContainer the metrics container for tracking metrics
   */
  protected AbstractSchemaRegistry(SchemaRegistryConfig config, MetricsContainer metricsContainer)
          throws SchemaRegistryException {
    this.config = config;
    this.props = new ConcurrentHashMap<>();
    this.metricsContainer = metricsContainer;
    this.cascadeDeleteExecutor = new LockChainedExecutor(
        config.associationDeleteAsyncThreads(), "sr-association-cascade-delete");
    this.providers = initProviders();
    this.resourceExtensions = initResourceExtensions();
    this.customHandler = new CopyOnWriteArrayList<>();
    this.updateRequestHandlers = new CopyOnWriteArrayList<>();
    this.ruleSetHandler = new RuleSetHandler();
    String interInstanceListenerNameConfig = config.interInstanceListenerName();
    NamedURI internalListener = getInterInstanceListener(config.getListeners(),
            interInstanceListenerNameConfig,
            config.interInstanceProtocol());
    Map<String, Object> sslConfig = config.getOverriddenSslConfigs(internalListener);
    this.sslFactory =
            new SslFactory(ConfigDef.convertToStringMapWithPasswordValues(sslConfig), this);
    this.newSchemaCache = Caffeine.newBuilder()
            .maximumSize(config.getInt(SchemaRegistryConfig.SCHEMA_CACHE_SIZE_CONFIG) / 2)
            .expireAfterAccess(config.getInt(SchemaRegistryConfig.SCHEMA_CACHE_EXPIRY_SECS_CONFIG),
                    TimeUnit.SECONDS)
            .build(s -> loadSchema(s.getSchema(), s.isValidateAsnew(), s.isNormalize()));
    this.oldSchemaCache = Caffeine.newBuilder()
            .maximumSize(config.getInt(SchemaRegistryConfig.SCHEMA_CACHE_SIZE_CONFIG) / 2)
            .expireAfterAccess(config.getInt(SchemaRegistryConfig.SCHEMA_CACHE_EXPIRY_SECS_CONFIG),
                    TimeUnit.SECONDS)
            .build(s -> loadSchema(s.getSchema(), s.isValidateAsnew(), s.isNormalize()));
    this.defaultCompatibilityLevel = config.compatibilityType();
    this.defaultValidateFields =
        config.getBoolean(SchemaRegistryConfig.SCHEMA_VALIDATE_FIELDS_CONFIG);
    this.defaultValidateNewSchemas =
        config.getBoolean(SchemaRegistryConfig.SCHEMA_VALIDATE_NEW_SCHEMAS_CONFIG);
    this.defaultProvenanceAlgorithm =
        ProvenanceAlgorithm.isEnabled(config.provenanceAlgorithm())
            ? ProvenanceAlgorithm.ENABLED : null;
    this.defaultMode = Mode.READWRITE;
    this.schemaSearchDefaultLimit =
        config.getInt(SchemaRegistryConfig.SCHEMA_SEARCH_DEFAULT_LIMIT_CONFIG);
    this.schemaSearchMaxLimit =
        config.getInt(SchemaRegistryConfig.SCHEMA_SEARCH_MAX_LIMIT_CONFIG);
    this.subjectVersionSearchDefaultLimit =
        config.getInt(SchemaRegistryConfig.SUBJECT_VERSION_SEARCH_DEFAULT_LIMIT_CONFIG);
    this.subjectVersionSearchMaxLimit =
        config.getInt(SchemaRegistryConfig.SUBJECT_VERSION_SEARCH_MAX_LIMIT_CONFIG);
    this.subjectSearchDefaultLimit =
        config.getInt(SchemaRegistryConfig.SUBJECT_SEARCH_DEFAULT_LIMIT_CONFIG);
    this.contextSearchMaxLimit =
        config.getInt(SchemaRegistryConfig.CONTEXT_SEARCH_MAX_LIMIT_CONFIG);
    this.contextSearchDefaultLimit =
        config.getInt(SchemaRegistryConfig.CONTEXT_SEARCH_DEFAULT_LIMIT_CONFIG);
    this.subjectSearchMaxLimit =
        config.getInt(SchemaRegistryConfig.SUBJECT_SEARCH_MAX_LIMIT_CONFIG);
    this.allowModeChanges = config.getBoolean(SchemaRegistryConfig.MODE_MUTABILITY);
    this.initialized = new AtomicBoolean(false);
    this.time = config.getTime();
  }

  protected List<SchemaRegistryResourceExtension> initResourceExtensions() {
    return config.getConfiguredInstances(
        config.definedResourceExtensionConfigName(),
        SchemaRegistryResourceExtension.class);
  }

  /**
   * <p>This method returns a listener to be used for inter-instance communication.
   * It iterates through the list of listeners until it finds one whose name
   * matches the inter.instance.listener.name config. If no such listener is found,
   * it returns the last listener matching the requested scheme.
   * </p>
   * <p>When there is no matching named listener, in theory, any port from any listener
   * would be sufficient. Choosing the last, instead of say the first, is arbitrary.
   * The port used by this listener also forms the identity of the schema registry instance
   * along with the host name.
   * </p>
   */
  // TODO: once RestConfig.PORT_CONFIG is deprecated, remove the port parameter.
  public static NamedURI getInterInstanceListener(List<NamedURI> listeners,
                                                   String interInstanceListenerName,
                                                   String requestedScheme)
      throws SchemaRegistryException {
    if (requestedScheme.isEmpty()) {
      requestedScheme = SchemaRegistryConfig.HTTP;
    }

    NamedURI internalListener = null;
    for (NamedURI listener : listeners) {
      String listenerName = listener.getName();
      if (listenerName != null && listenerName.equalsIgnoreCase(interInstanceListenerName)) {
        internalListener = listener;
        break;
      } else if (listener.getUri().getScheme().equalsIgnoreCase(requestedScheme)) {
        internalListener = listener;
      }
    }
    if (internalListener == null) {
      throw new SchemaRegistryException(" No listener configured with requested scheme "
          + requestedScheme);
    }
    return internalListener;
  }

  protected Map<String, SchemaProvider> initProviders() {
    Map<String, Object> schemaProviderConfigs =
        config.originalsWithPrefix(SchemaRegistryConfig.SCHEMA_PROVIDERS_CONFIG + ".");
    schemaProviderConfigs.put(SchemaProvider.SCHEMA_VERSION_FETCHER_CONFIG, this);
    schemaProviderConfigs.put(JsonSchemaProvider.FETCH_REMOTE_REFS,
        config.getBoolean(SchemaRegistryConfig.SCHEMA_PROVIDERS_JSON_FETCH_REMOTE_REFS_CONFIG));
    List<SchemaProvider> defaultSchemaProviders = Arrays.asList(
        new AvroSchemaProvider(), new JsonSchemaProvider(), new ProtobufSchemaProvider()
    );
    Map<String, SchemaProvider> providerMap = new HashMap<>();
    registerProviders(providerMap,
        withLogicalTypes(defaultSchemaProviders, schemaProviderConfigs));
    List<SchemaProvider> customSchemaProviders =
        config.getConfiguredInstances(SchemaRegistryConfig.SCHEMA_PROVIDERS_CONFIG,
            SchemaProvider.class,
            schemaProviderConfigs);
    // Allow custom providers to override default providers
    registerProviders(providerMap,
        withLogicalTypes(customSchemaProviders, schemaProviderConfigs));
    metricsContainer.getCustomSchemaProviderCount().record(customSchemaProviders.size());
    return providerMap;
  }

  /**
   * Wraps each provider so that a logical types DDL body is read as the native schema it denotes,
   * whatever format the provider itself reads. Reading a schema is where that belongs: every path
   * that parses one -- register, lookup, compatibility -- then accepts DDL alike, and a custom
   * provider does not have to know about logical types to be usable with them.
   *
   * <p>Configuring happens after wrapping, because the wrapper resolves a DDL body's references
   * itself and so needs the version fetcher too, not only the provider it wraps. A provider that
   * arrives already configured is configured again, which configuring is expected to tolerate.
   */
  private List<SchemaProvider> withLogicalTypes(
      List<SchemaProvider> providers, Map<String, Object> configs) {
    List<SchemaProvider> wrapped = new ArrayList<>(providers.size());
    for (SchemaProvider provider : providers) {
      SchemaProvider logical = provider instanceof LogicalSchemaProvider
          ? provider : new LogicalSchemaProvider(provider);
      logical.configure(configs);
      wrapped.add(logical);
    }
    return wrapped;
  }

  protected void registerProviders(
      Map<String, SchemaProvider> providerMap,
      List<SchemaProvider> schemaProviders
  ) {
    for (SchemaProvider schemaProvider : schemaProviders) {
      log.info("Registering schema provider for {}: {}",
          schemaProvider.schemaType(),
          schemaProvider.getClass().getName()
      );
      providerMap.put(schemaProvider.schemaType(), schemaProvider);
    }
  }

  /**
   * Loads a schema from the cache or parses it if not cached.
   */
  protected ParsedSchema loadSchema(Schema schema, boolean validateAsNew, boolean normalize)
          throws InvalidSchemaException {
    String schemaType = schema.getSchemaType();
    if (schemaType == null) {
      schemaType = AvroSchema.TYPE;
    }
    SchemaProvider provider = schemaProvider(schemaType);
    if (provider == null) {
      String errMsg = "Invalid schema type " + schemaType;
      log.error(errMsg);
      throw new InvalidSchemaException(errMsg);
    }
    final String type = schemaType;

    try {
      return provider.parseSchemaOrElseThrow(schema, validateAsNew, normalize);
    } catch (Exception e) {
      // Logged here because this is the last point that holds the cause: the exception below
      // carries it on, but the resource layer reports only a message to the client. A provider
      // does not log a parse failure itself, since a caller may be parsing a body it expects to
      // read another way.
      String errMsg = "Invalid schema of type " + type + ", details: " + e.getMessage();
      log.error(errMsg, e);
      throw new InvalidSchemaException(errMsg, e);
    }
  }

  public Schema register(String subject, RegisterSchemaRequest request, boolean normalize)
          throws SchemaRegistryException {
    return register(subject, request, normalize, false);
  }

  public Schema register(String subject, RegisterSchemaRequest request, boolean normalize,
          boolean force) throws SchemaRegistryException {
    try {
      Schema schema = toSchemaWithTags(subject, request);
      return register(subject, schema, normalize, force, request.doPropagateSchemaTags());
    } catch (IllegalArgumentException e) {
      throw new InvalidSchemaException(e);
    }
  }

  /**
   * Converts a request to the schema it asks to be registered, applying any schema tags that the
   * request adds or removes.  Callers that inspect a requested schema (compatibility checks,
   * lookups) need to see the same schema that registration would store, otherwise the tags are
   * silently dropped.
   */
  protected Schema toSchemaWithTags(String subject, RegisterSchemaRequest request)
          throws SchemaRegistryException {
    // Applying tags throws an unchecked exception when an entity path does not resolve against
    // the schema, so convert it here rather than at each caller, otherwise a bad tag path
    // surfaces as a server error instead of an invalid schema.
    try {
      Schema schema = new Schema(subject, request);
      if (!request.hasSchemaTagsToAddOrRemove()) {
        return schema;
      }
      ParsedSchema parsedSchema = parseSchema(schema);
      ParsedSchema newSchema = parsedSchema
              .copy(TagSchemaRequest.schemaTagsListToMap(request.getSchemaTagsToAdd()),
                      TagSchemaRequest.schemaTagsListToMap(request.getSchemaTagsToRemove()));
      // If a version was not specified, then use the latest version
      // to ensure that the confluent:version metadata is added
      int version = request.getVersion() != null ? request.getVersion() : -1;
      return new Schema(subject, version, schema.getId(), newSchema);
    } catch (IllegalArgumentException e) {
      throw new InvalidSchemaException(e);
    }
  }

  protected boolean isReadOnlyMode(String subject) throws SchemaRegistryStoreException {
    Mode subjectMode = getModeInScope(subject);
    return subjectMode == Mode.READONLY || subjectMode == Mode.READONLY_OVERRIDE;
  }

  protected void checkRegisterMode(
          String subject, Schema schema
  ) throws OperationNotPermittedException, SchemaRegistryStoreException {
    String context = QualifiedSubject.qualifiedContextFor(tenant(), subject);
    if (isReadOnlyMode(subject)) {
      throw new OperationNotPermittedException("Subject " + subject
              + " in context " + context + " is in read-only mode");
    }

    if (schema.getId() >= 0) {
      if (!getModeInScope(subject).isImportOrForwardMode()) {
        throw new OperationNotPermittedException("Subject " + subject
                + " in context " + context + " is not in import mode");
      }
    } else {
      if (getModeInScope(subject) != Mode.READWRITE) {
        throw new OperationNotPermittedException(
                "Subject " + subject + " in context "
                        + context + " is not in read-write mode"
        );
      }
    }
  }

  private boolean maybePropagateSchemaTags(
          Schema schema, ParsedSchemaHolder previousSchema, boolean propagateSchemaTags)
          throws InvalidSchemaException {
    if (!propagateSchemaTags || previousSchema == null) {
      return false;
    }
    Map<SchemaEntity, Set<String>> schemaTags = previousSchema.schema().inlineTaggedEntities();
    if (schemaTags.isEmpty()) {
      return false;
    }
    ParsedSchema parsedSchema = parseSchema(schema);
    parsedSchema = parsedSchema.copy(schemaTags, Collections.emptyMap());
    schema.setSchema(parsedSchema.canonicalString());
    return true;
  }

  private String getConfluentVersion(Metadata metadata) {
    return metadata != null ? metadata.getConfluentVersion() : null;
  }

  protected boolean maybeSetMetadataRuleSet(
          Config config, Schema schema, Schema previousSchema, Integer newVersion) {
    io.confluent.kafka.schemaregistry.client.rest.entities.Metadata specificMetadata = null;
    if (schema.getMetadata() != null) {
      specificMetadata = schema.getMetadata();
    } else if (previousSchema != null) {
      specificMetadata = previousSchema.getMetadata();
    }
    io.confluent.kafka.schemaregistry.client.rest.entities.Metadata mergedMetadata;
    io.confluent.kafka.schemaregistry.client.rest.entities.Metadata defaultMetadata;
    io.confluent.kafka.schemaregistry.client.rest.entities.Metadata overrideMetadata;
    defaultMetadata = config.getDefaultMetadata();
    overrideMetadata = config.getOverrideMetadata();
    mergedMetadata =
            mergeMetadata(mergeMetadata(defaultMetadata, specificMetadata), overrideMetadata);
    io.confluent.kafka.schemaregistry.client.rest.entities.RuleSet specificRuleSet = null;
    if (schema.getRuleSet() != null) {
      specificRuleSet = schema.getRuleSet();
    } else if (previousSchema != null) {
      specificRuleSet = previousSchema.getRuleSet();
    }
    io.confluent.kafka.schemaregistry.client.rest.entities.RuleSet mergedRuleSet;
    io.confluent.kafka.schemaregistry.client.rest.entities.RuleSet defaultRuleSet;
    io.confluent.kafka.schemaregistry.client.rest.entities.RuleSet overrideRuleSet;
    defaultRuleSet = config.getDefaultRuleSet();
    overrideRuleSet = config.getOverrideRuleSet();
    mergedRuleSet = mergeRuleSets(mergeRuleSets(defaultRuleSet, specificRuleSet), overrideRuleSet);

    // Set confluent:version if passed in version is not 0,
    // or update confluent:version if it already exists in the metadata
    if (newVersion != null
            && (schema.getVersion() != 0 || getConfluentVersion(mergedMetadata) != null)) {
      mergedMetadata = Metadata.setConfluentVersion(mergedMetadata, newVersion);
    }

    if (mergedMetadata != null || mergedRuleSet != null) {
      schema.setMetadata(mergedMetadata);
      schema.setRuleSet(mergedRuleSet);
      return true;
    }
    return false;
  }

  protected boolean maybePopulateFromPrevious(
          Config config, Schema schema, List<ParsedSchemaHolder> undeletedVersions, int newVersion,
          boolean propagateSchemaTags)
          throws SchemaRegistryException {
    boolean populatedSchema = false;
    SchemaValueHolder previousSchemaHolder = !undeletedVersions.isEmpty()
            ? (SchemaValueHolder) undeletedVersions.get(0)
            : null;
    Schema previousSchema = previousSchemaHolder != null
            ? toSchemaEntity(previousSchemaHolder.schemaValue())
            : null;
    if (schema == null
            || schema.getSchema() == null
            || schema.getSchema().trim().isEmpty()) {
      if (previousSchema != null) {
        schema.setSchema(previousSchema.getSchema());
        schema.setSchemaType(previousSchema.getSchemaType());
        schema.setReferences(previousSchema.getReferences());
        populatedSchema = true;
      } else {
        throw new InvalidSchemaException("Empty schema");
      }
    }
    boolean populatedSchemaTags = maybePropagateSchemaTags(
            schema, previousSchemaHolder, propagateSchemaTags);
    boolean populatedMetadataRuleSet = maybeSetMetadataRuleSet(
            config, schema, previousSchema, newVersion);
    return populatedSchema || populatedSchemaTags || populatedMetadataRuleSet;
  }

  private RuleSet maybeModifyPreviousRuleSet(String subject, TagSchemaRequest request)
          throws SchemaRegistryException {
    if (request.getRulesToMerge() == null && request.getRulesToRemove() == null) {
      return request.getRuleSet();
    }
    int oldVersion = request.getNewVersion() != null ? request.getNewVersion() - 1 : -1;
    Schema oldSchema = get(subject, oldVersion, false);
    // Use the previous ruleSet instead of the passed in one
    RuleSet ruleSet = oldSchema != null ? oldSchema.getRuleSet() : null;
    if (request.getRulesToMerge() != null) {
      ruleSet = mergeRuleSets(ruleSet, request.getRulesToMerge());
    }
    if (ruleSet != null && request.getRulesToRemove() != null) {
      List<String> rulesToRemove = request.getRulesToRemove();
      List<io.confluent.kafka.schemaregistry.client.rest.entities.Rule> migrationRules =
              ruleSet.getMigrationRules();
      if (migrationRules != null) {
        migrationRules = migrationRules.stream()
                .filter(r -> !rulesToRemove.contains(r.getName()))
                .collect(Collectors.toList());
      }
      List<io.confluent.kafka.schemaregistry.client.rest.entities.Rule> domainRules =
              ruleSet.getDomainRules();
      if (domainRules != null) {
        domainRules = domainRules.stream()
                .filter(r -> !rulesToRemove.contains(r.getName()))
                .collect(Collectors.toList());
      }
      List<Rule> encodingRules = ruleSet.getEncodingRules();
      if (encodingRules != null) {
        encodingRules = encodingRules.stream()
                .filter(r -> !rulesToRemove.contains(r.getName()))
                .collect(Collectors.toList());
      }
      ruleSet = new RuleSet(migrationRules, domainRules, encodingRules, ruleSet.getEnableAt());
    }
    return ruleSet;
  }

  public Schema modifySchemaTags(String subject, Schema schema, TagSchemaRequest request)
          throws SchemaRegistryException {
    ParsedSchema parsedSchema = parseSchema(schema);
    int newVersion = request.getNewVersion() != null ? request.getNewVersion() : 0;

    Metadata mergedMetadata = request.getMetadata() != null
            ? request.getMetadata()
            : parsedSchema.metadata();
    mergedMetadata = Metadata.setConfluentVersion(mergedMetadata, newVersion);

    RuleSet ruleSet = maybeModifyPreviousRuleSet(subject, request);

    try {
      ParsedSchema newSchema = parsedSchema
              .copy(TagSchemaRequest.schemaTagsListToMap(request.getTagsToAdd()),
                      TagSchemaRequest.schemaTagsListToMap(request.getTagsToRemove()))
              .copy(mergedMetadata, ruleSet)
              .copy(newVersion);
      return register(subject, new Schema(subject, newVersion, -1, newSchema), false);
    } catch (IllegalArgumentException e) {
      throw new InvalidSchemaException(e);
    }
  }

  protected void logSchemaOp(Schema schema, String operation) {
    log.info("Resource association log - (tenant, id, subject, operation): ({}, {}, {}, {})",
            tenant(), schema.getId(), schema.getSubject(), operation);
  }

  protected boolean isSchemaFieldValidationEnabled(Config config) {
    return config.isValidateFields() != null ? config.isValidateFields() : defaultValidateFields;
  }

  protected boolean isSchemaNewSchemaValidationEnabled(Config config) {
    return config.isValidateNewSchemas() != null
        ? config.isValidateNewSchemas()
        : defaultValidateNewSchemas;
  }

  protected ParsedSchema maybeValidateAndNormalizeSchema(ParsedSchema parsedSchema,
                                                         Schema schema,
                                                         Config config,
                                                         boolean normalize)
          throws InvalidSchemaException {
    try {
      Mode mode = getModeInScope(schema.getSubject());
      if (!mode.isImportOrForwardMode()) {
        parsedSchema.validate(isSchemaFieldValidationEnabled(config));
        if (normalize) {
          parsedSchema = parsedSchema.normalize();
        }
      } else {
        enforceRemoteRefBlockOnImport(parsedSchema);
      }
    } catch (Exception e) {
      String errMsg = "Invalid schema " + schema + ", details: " + e.getMessage();
      log.error(errMsg, e);
      throw new InvalidSchemaException(errMsg, e);
    }
    schema.setSchemaType(parsedSchema.schemaType());
    schema.setSchema(parsedSchema.canonicalString());
    // A schema must have a non-empty canonical body
    if (schema.getSchema() == null || schema.getSchema().trim().isEmpty()) {
      throw new InvalidSchemaException("Empty schema");
    }
    schema.setReferences(parsedSchema.references());
    // Merged rather than replaced: a conversion records metadata of its own that has to reach
    // storage, but a provider that does not carry the requested metadata onto what it parses
    // must not thereby erase it.
    schema.setMetadata(mergeMetadata(schema.getMetadata(), parsedSchema.metadata()));
    return parsedSchema;
  }

  // IMPORT skips validation, so force $ref resolution to fire the block; other parse failures are
  // swallowed to preserve IMPORT's leniency for storing quirky schemas.
  private void enforceRemoteRefBlockOnImport(ParsedSchema parsedSchema)
          throws InvalidSchemaException {
    if (!"JSON".equals(parsedSchema.schemaType())
        || config.getBoolean(
            SchemaRegistryConfig.SCHEMA_PROVIDERS_JSON_FETCH_REMOTE_REFS_CONFIG)) {
      return;
    }
    try {
      parsedSchema.rawSchema();
    } catch (RuntimeException e) {
      if (isBlockedRemoteRef(e)) {
        throw new InvalidSchemaException("Invalid schema of type " + parsedSchema.schemaType()
            + ", details: " + e.getMessage(), e);
      }
    }
  }

  protected ParsedSchema canonicalizeSchema(Schema schema,
                                  Config config,
                                  boolean validateAsNew,
                                  boolean normalize) throws SchemaRegistryException {
    if (schema == null
            || schema.getSchema() == null
            || schema.getSchema().trim().isEmpty()) {
      return null;
    }
    if (schema.getId() != null && schema.getId() >= 0
        && getModeInScope(schema.getSubject()) != Mode.IMPORT) {
      schema.setId(-1);
    }
    ParsedSchema parsedSchema = parseSchema(schema, validateAsNew, normalize);
    return maybeValidateAndNormalizeSchema(parsedSchema, schema, config, normalize);
  }

  protected boolean isSubjectVersionDeleted(String subject, int version)
          throws SchemaRegistryException {
    try {
      SchemaValue schemaValue = (SchemaValue) this.store.get(new SchemaKey(subject, version));
      return schemaValue == null || schemaValue.isDeleted();
    } catch (StoreException e) {
      throw new SchemaRegistryStoreException(
              "Error while retrieving schema from the backend Kafka"
                      + " store", e);
    }
  }

  protected Schema validateDeleteSchemaVersion(String subject,
                                                int version,
                                                boolean permanentDelete)
      throws SchemaRegistryException {
    Schema schema = null;
    // Retrieve and validate schema
    VersionId versionId = new VersionId(version);
    String errorMessage =
        "Error while retrieving schema for subject "
            + subject
            + " with version "
            + version
            + " from the schema registry";
    try {
      if (schemaVersionExists(subject, versionId, true)) {
        if (!permanentDelete
            && !schemaVersionExists(subject,
            versionId, false)) {
          throw Errors.schemaVersionSoftDeletedException(subject, String.valueOf(version));
        }
      }
      schema = get(subject, versionId.getVersionId(), true);
      if (schema == null) {
        if (!hasSubjects(subject, true)) {
          throw Errors.subjectNotFoundException(subject);
        } else {
          throw Errors.versionNotFoundException(versionId.getVersionId());
        }
      }
    } catch (SchemaRegistryStoreException e) {
      log.debug(errorMessage, e);
      throw Errors.storeException(errorMessage, e);
    } catch (InvalidVersionException e) {
      throw Errors.invalidVersionException(e.getMessage());
    } catch (SchemaRegistryException e) {
      throw Errors.schemaRegistryException(errorMessage, e);
    }
    return schema;
  }

  private CloseableIterator<SchemaRegistryValue> allVersionsFromAllContexts(
          BiFunction<String, Integer, SchemaRegistryKey> keyCreator,
          String tenantPrefix, String unqualifiedSubjectOrPrefix, boolean isPrefix)
          throws SchemaRegistryException {
    List<SchemaRegistryValue> versions = new ArrayList<>();
    // Add versions from default context
    try (CloseableIterator<SchemaRegistryValue> iter =
                 allVersions(keyCreator, tenantPrefix + unqualifiedSubjectOrPrefix, isPrefix)) {
      while (iter.hasNext()) {
        versions.add(iter.next());
      }
    }
    List<ContextValue> contexts = new ArrayList<>();
    try (CloseableIterator<SchemaRegistryValue> iter = allLookupContexts()) {
      while (iter.hasNext()) {
        contexts.add((ContextValue) iter.next());
      }
    }
    for (ContextValue v : contexts) {
      QualifiedSubject qualSub =
              new QualifiedSubject(v.getTenant(), v.getContext(), unqualifiedSubjectOrPrefix);
      try (CloseableIterator<SchemaRegistryValue> subiter =
                   allVersions(keyCreator, qualSub.toQualifiedSubject(), isPrefix)) {
        while (subiter.hasNext()) {
          versions.add(subiter.next());
        }
      }
    }
    return new DelegatingIterator<>(versions.iterator());
  }

  private CloseableIterator<SchemaRegistryValue> allVersions(
          BiFunction<String, Integer, SchemaRegistryKey> keyCreator,
          String subjectOrPrefix, boolean isPrefix) throws SchemaRegistryException {
    try {
      String start;
      String end;
      int idx = subjectOrPrefix.indexOf(CONTEXT_WILDCARD);
      if (idx >= 0) {
        // Context wildcard match (prefix may contain tenant)
        String tenantPrefix = subjectOrPrefix.substring(0, idx);
        String unqualifiedSubjectOrPrefix =
                subjectOrPrefix.substring(idx + CONTEXT_WILDCARD.length());
        if (!unqualifiedSubjectOrPrefix.isEmpty()) {
          return allVersionsFromAllContexts(
                  keyCreator, tenantPrefix, unqualifiedSubjectOrPrefix, isPrefix);
        }
        start = tenantPrefix + CONTEXT_PREFIX + CONTEXT_DELIMITER;
        end = tenantPrefix + CONTEXT_PREFIX + Character.MAX_VALUE + CONTEXT_DELIMITER;
      } else {
        start = subjectOrPrefix;
        end = isPrefix ? subjectOrPrefix + Character.MAX_VALUE : subjectOrPrefix;
      }
      SchemaRegistryKey key1 = keyCreator.apply(start, MIN_VERSION);
      SchemaRegistryKey key2 = keyCreator.apply(end, MAX_VERSION);
      return filter(transform(store.getAll(key1, key2), v -> {
        if (v instanceof SchemaValue && metadataEncoder != null) {
          try {
            metadataEncoder.decodeMetadata(((SchemaValue) v));
          } catch (SchemaRegistryStoreException e) {
            log.error("Failed to decode metadata for schema id {}", ((SchemaValue) v).getId(), e);
            return null;
          }
        }
        return v;
      }), Objects::nonNull);
    } catch (StoreException e) {
      throw new SchemaRegistryStoreException(
              "Error from the backend Kafka store", e);
    }
  }

  private CloseableIterator<SchemaRegistryValue> allVersions(
          String subjectOrPrefix, boolean isPrefix) throws SchemaRegistryException {
    return allVersions(SchemaKey::new, subjectOrPrefix, isPrefix);
  }

  private static boolean shouldInclude(boolean isDeleted, LookupFilter filter) {
    return switch (filter) {
      case DEFAULT -> !isDeleted;
      case INCLUDE_DELETED -> true;
      case DELETED_ONLY -> isDeleted;
      case DELETED_AS_NEGATIVE -> true;
    };
  }

  private List<SchemaKey> schemaKeysByVersion(CloseableIterator<SchemaRegistryValue> schemas,
                                              LookupFilter filter) {
    List<SchemaKey> schemaList = new ArrayList<>();
    while (schemas.hasNext()) {
      SchemaValue schemaValue = (SchemaValue) schemas.next();
      boolean shouldInclude = shouldInclude(schemaValue.isDeleted(), filter);
      if (!shouldInclude) {
        continue;
      }
      SchemaKey schemaKey = schemaValue.toKey();
      if (filter == LookupFilter.DELETED_AS_NEGATIVE && schemaValue.isDeleted()) {
        schemaKey = new SchemaKey(schemaKey.getSubject(), -schemaKey.getVersion());
      }
      schemaList.add(schemaKey);
    }
    return schemaList;
  }

  LookupMissCache lookupMissCache() {
    return lookupMissCache;
  }

  void setLookupMissCache(LookupMissCache lookupMissCache) {
    this.lookupMissCache = lookupMissCache;
  }

  /**
   * Returns false only if the subject has no versions that a lookup could match, soft-deleted
   * ones counting only if it looks them up, so the lookup can skip it.
   */
  protected boolean mayHaveVersions(String subject, boolean lookupDeletedSchema)
          throws SchemaRegistryException {
    return true;
  }

  protected List<SchemaKey> getAllSchemaKeysDescending(String subject)
          throws SchemaRegistryException {
    try (CloseableIterator<SchemaRegistryValue> allVersions = allVersions(subject, false)) {
      List<SchemaKey> schemaKeys = schemaKeysByVersion(allVersions, LookupFilter.INCLUDE_DELETED);
      schemaKeys.sort(Collections.reverseOrder());
      return schemaKeys;
    }
  }

  protected Schema lookUpSchemaUnderSubject(
          Config config, String subject, Schema schema, boolean normalize,
          boolean lookupDeletedSchema, boolean lookupLatestOnly) throws SchemaRegistryException {
    try {
      // Pass a copy of the schema so the original is not modified during normalization
      // to ensure that invalid defaults are not dropped since default validation is disabled
      Schema newSchema = schema != null ? schema.copy() : null;
      ParsedSchema parsedSchema = canonicalizeSchema(newSchema, config, false, normalize);
      if (parsedSchema != null && !lookupLatestOnly) {
        SchemaIdAndSubjects schemaIdAndSubjects = this.lookupCache.schemaIdAndSubjects(newSchema);
        if (schemaIdAndSubjects != null) {
          if (schemaIdAndSubjects.hasSubject(subject)
                  && (lookupDeletedSchema || !isSubjectVersionDeleted(subject, schemaIdAndSubjects
                  .getVersion(subject)))) {
            Schema matchingSchema = newSchema.copy();
            matchingSchema.setSubject(subject);
            matchingSchema.setVersion(schemaIdAndSubjects.getVersion(subject));
            matchingSchema.setId(schemaIdAndSubjects.getSchemaId());
            return matchingSchema;
          }
        }
      }

      if (lookupLatestOnly) {
        Schema prev = getLatestVersion(subject);
        if (prev != null
                && parsedSchema != null
                && parsedSchema.canLookup(parseSchema(prev), this)) {
          // This handles the case where a schema is sent with all references resolved
          // or without confluent:version
          return prev;
        }
      } else {
        List<SchemaKey> allVersions = getAllSchemaKeysDescending(subject);

        for (SchemaKey schemaKey : allVersions) {
          Schema prev = get(schemaKey.getSubject(), schemaKey.getVersion(), lookupDeletedSchema);
          if (prev != null
                  && parsedSchema != null
                  && parsedSchema.canLookup(parseSchema(prev), this)) {
            // This handles the case where a schema is sent with all references resolved
            // or without confluent:version
            return prev;
          }
        }
      }

      return null;
    } catch (StoreException e) {
      throw new SchemaRegistryStoreException(
              "Error from the backend Kafka store", e);
    }
  }

  /**
   * Checks if given schema was ever registered under a subject. If found, it returns the version of
   * the schema under the subject. If not, returns -1
   */
  @Override
  public Schema lookUpSchemaUnderSubject(
          String subject, Schema schema, boolean normalize, boolean lookupDeletedSchema)
          throws SchemaRegistryException {
    if (schema == null) {
      return null;
    }
    Config config = getConfigInScope(subject);
    Schema existingSchema = lookUpSchemaUnderSubject(
            config, subject, schema, normalize, lookupDeletedSchema, false);
    if (existingSchema != null) {
      return existingSchema;
    }
    Schema prev = getLatestVersion(subject);
    if (prev == null) {
      return null;
    }
    Schema next = schema.copy();
    // If a previous schema is available, possibly populate the new schema with the
    // metadata and rule set and perform another lookup.
    // This mimics the additional lookup during schema registration.
    maybeSetMetadataRuleSet(config, next, prev, null);
    if (next.equals(schema)) {
      return null;
    }
    return lookUpSchemaUnderSubject(
            config, subject, next, normalize, lookupDeletedSchema, false);
  }

  public void checkIfSchemaWithIdExist(int id, Schema schema)
          throws SchemaRegistryException, StoreException {
    String qctx = QualifiedSubject.qualifiedContextFor(tenant(), schema.getSubject());
    SchemaKey existingKey = this.lookupCache.schemaKeyById(id, qctx);
    if (existingKey != null) {
      SchemaRegistryValue existingValue = this.lookupCache.get(existingKey);
      if (existingValue instanceof SchemaValue existingSchemaValue) {
        Schema existingSchema = toSchemaEntity(existingSchemaValue);
        Schema schemaCopy = schema.copy();
        schemaCopy.setId(existingSchema.getId());
        schemaCopy.setSubject(existingSchema.getSubject());
        schemaCopy.setVersion(existingSchema.getVersion());
        if (!existingSchema.equals(schemaCopy)) {
          String context = QualifiedSubject.qualifiedContextFor(tenant(), schema.getSubject());
          throw new OperationNotPermittedException(
                  String.format("Overwrite new schema with id %s in context"
                                  + " %s is not permitted.",
                          id, context)
          );
        }
      }
    }
  }

  protected CloseableIterator<SchemaRegistryValue> allContexts() throws SchemaRegistryException {
    try {
      ContextKey key1 = new ContextKey(tenant(), String.valueOf(Character.MIN_VALUE));
      ContextKey key2 = new ContextKey(tenant(), String.valueOf(Character.MAX_VALUE));
      return lookupCache.getAll(key1, key2);
    } catch (StoreException e) {
      throw new SchemaRegistryStoreException(
              "Error from the backend Kafka store", e);
    }
  }

  /**
   * Returns all contexts except the wildcard context, which can be created by registering
   * a subject such as ":*:foo". Qualifying a subject with the wildcard context yields
   * another wildcard subject, so lookups that iterate over contexts must skip it to avoid
   * unbounded recursion in allVersionsFromAllContexts.
   */
  private CloseableIterator<SchemaRegistryValue> allLookupContexts()
          throws SchemaRegistryException {
    return filter(allContexts(), v -> !WILDCARD.equals(((ContextValue) v).getContext()));
  }

  SchemaKey getSchemaKeyUsingContexts(int id, String subject)
          throws StoreException, SchemaRegistryException {
    QualifiedSubject qs = QualifiedSubject.create(tenant(), subject);
    boolean isQualifiedSubject = qs != null && !DEFAULT_CONTEXT.equals(qs.getContext());
    SchemaKey subjectVersionKey = lookupCache.schemaKeyById(id, subject);
    if (qs == null
            || qs.getSubject().isEmpty()
            || isQualifiedSubject
            || subjectVersionKey != null) {
      return subjectVersionKey;
    }
    // Try qualifying the subject with each known context
    try (CloseableIterator<SchemaRegistryValue> iter = allLookupContexts()) {
      while (iter.hasNext()) {
        ContextValue v = (ContextValue) iter.next();
        QualifiedSubject qualSub =
                new QualifiedSubject(v.getTenant(), v.getContext(), qs.getSubject());
        SchemaKey key = lookupCache.schemaKeyById(id, qualSub.toQualifiedSubject());
        if (key != null) {
          return key;
        }
      }
    }
    // Could not find the id in subjects in other contexts,
    // just return the id in the given context if found
    return lookupCache.schemaKeyById(id, qs.toQualifiedContext());
  }

  private Map.Entry<Integer, String> getIdUsingContexts(String guid)
          throws StoreException, SchemaRegistryException {
    Integer id = lookupCache.idByGuid(guid, DEFAULT_CONTEXT);
    if (id != null) {
      return new AbstractMap.SimpleEntry<>(id, DEFAULT_CONTEXT);
    }
    try (CloseableIterator<SchemaRegistryValue> iter = allLookupContexts()) {
      while (iter.hasNext()) {
        ContextValue v = (ContextValue) iter.next();
        QualifiedSubject qualSub = new QualifiedSubject(v.getTenant(), v.getContext(), null);
        String ctx = qualSub.toQualifiedContext();
        id = lookupCache.idByGuid(guid, ctx);
        if (id != null) {
          return new AbstractMap.SimpleEntry<>(id, ctx);
        }
      }
    }
    return null;
  }

  private Set<String> extractUniqueSubjects(Iterator<SchemaRegistryValue> allVersions,
                                            LookupFilter filter) {
    Map<String, Boolean> subjects = new HashMap<>();
    while (allVersions.hasNext()) {
      SchemaValue value = (SchemaValue) allVersions.next();
      subjects.merge(value.getSubject(), value.isDeleted(), (v1, v2) -> v1 && v2);
    }

    return subjects.keySet().stream()
            .filter(k -> shouldInclude(subjects.get(k), filter))
            .sorted()
            .collect(Collectors.toCollection(LinkedHashSet::new));
  }

  public List<SubjectVersion> listVersionsForId(int id, String subject)
          throws SchemaRegistryException {
    return listVersionsForId(id, subject, false);
  }

  @Override
  public List<SubjectVersion> listVersionsForId(int id, String subject, boolean lookupDeleted)
          throws SchemaRegistryException {
    SchemaValue schema;
    try {
      SchemaKey subjectVersionKey = getSchemaKeyUsingContexts(id, subject);
      if (subjectVersionKey == null) {
        return null;
      }
      schema = (SchemaValue) store.get(subjectVersionKey);
      if (schema == null) {
        return null;
      }
      Schema schemaEntity = toSchemaEntity(schema);
      logSchemaOp(schemaEntity, "READ");

      // Every version of each subject carrying the ID, not only the latest that
      // schemaIdAndSubjects names: a soft-deleted version re-registered keeps the same ID.
      Map<String, ? extends Set<Integer>> subjectVersions =
              this.lookupCache.subjectVersionsById(id, subjectVersionKey.getSubject());
      if (subjectVersions == null) {
        // A cache that does not index them; each subject's latest, as before.
        SchemaIdAndSubjects schemaIdAndSubjects =
                this.lookupCache.schemaIdAndSubjects(schemaEntity);
        subjectVersions = schemaIdAndSubjects == null ? Collections.emptyMap()
                : schemaIdAndSubjects.allSubjectVersions().entrySet().stream()
                    .collect(Collectors.toMap(Map.Entry::getKey,
                        e -> Collections.singleton(e.getValue())));
      }
      if (subjectVersions.isEmpty()) {
        return null;
      }
      List<SubjectVersion> versions = new ArrayList<>();
      for (Map.Entry<String, ? extends Set<Integer>> entry : subjectVersions.entrySet()) {
        for (int version : entry.getValue()) {
          try {
            SchemaValue schemaValue =
                    (SchemaValue) store.get(new SchemaKey(entry.getKey(), version));
            if (schemaValue != null && (!schemaValue.isDeleted() || lookupDeleted)) {
              versions.add(new SubjectVersion(entry.getKey(), version));
            }
          } catch (StoreException e) {
            // Skipped, as a version that cannot be read always has been.
          }
        }
      }
      // By subject, then version, whatever order the cache's map iterates in.
      Collections.sort(versions);
      return versions;
    } catch (StoreException e) {
      throw new SchemaRegistryStoreException("Error while retrieving schema with id "
              + id + " from the backend Kafka store", e);
    }
  }

  // Looked up by the ID itself, not its content's hash, and in the subject alone.
  @Override
  public Integer latestVersionWithId(int id, String subject) throws SchemaRegistryException {
    try {
      SchemaKey key = lookupCache.schemaKeyById(id, subject);
      return key != null && key.getSubject().equals(subject) ? key.getVersion() : null;
    } catch (StoreException e) {
      throw new SchemaRegistryStoreException("Error while retrieving schema with id "
              + id + " from the backend Kafka store", e);
    }
  }

  // As latestVersionWithId; a cache that does not index every version reads them the default way.
  @Override
  public Integer earliestVersionWithId(int id, String subject) throws SchemaRegistryException {
    Map<String, ? extends Set<Integer>> subjectVersions;
    try {
      subjectVersions = lookupCache.subjectVersionsById(id, subject);
    } catch (StoreException e) {
      throw new SchemaRegistryStoreException("Error while retrieving schema with id "
              + id + " from the backend Kafka store", e);
    }
    if (subjectVersions == null) {
      return SchemaRegistry.super.earliestVersionWithId(id, subject);
    }
    Set<Integer> versions = subjectVersions.get(subject);
    return versions == null ? null : versions.stream().min(Integer::compare).orElse(null);
  }

  private CloseableIterator<SchemaRegistryValue> allConfigs(
          String subjectOrPrefix, boolean isPrefix) throws SchemaRegistryException {
    return allVersions((s, v) -> new ConfigKey(s), subjectOrPrefix, isPrefix);
  }

  private Map<String, List<String>> getAliases(String subjectPrefix)
          throws SchemaRegistryException {
    try (CloseableIterator<SchemaRegistryValue> iter = allConfigs(subjectPrefix, true)) {
      Map<String, List<String>> subjectToAliases = new HashMap<>();
      while (iter.hasNext()) {
        ConfigValue configValue = (ConfigValue) iter.next();
        String alias = configValue.getAlias();
        if (alias == null) {
          continue;
        }
        // Use the subject of the configValue as the qualifying parent (not the subjectPrefix)
        QualifiedSubject qualAlias = QualifiedSubject.qualifySubjectWithParent(
                tenant(), configValue.getSubject(), alias, true);
        List<String> aliases = subjectToAliases.computeIfAbsent(
                qualAlias.toQualifiedSubject(), k -> new ArrayList<>());
        aliases.add(configValue.getSubject());
      }
      return subjectToAliases;
    }
  }

  private Map<String, List<ExtendedSchema>> schemasByVersion(
          Map<String, List<String>> subjectByAliases,
          CloseableIterator<SchemaRegistryValue> schemas,
          LookupFilter filter,
          boolean returnLatestOnly,
          Predicate<Schema> postFilter) {
    Map<String, List<ExtendedSchema>> schemaMap = new HashMap<>();
    ExtendedSchema previousSchema = null;
    while (schemas.hasNext()) {
      SchemaValue schemaValue = (SchemaValue) schemas.next();
      boolean shouldInclude = shouldInclude(schemaValue.isDeleted(), filter);
      if (!shouldInclude) {
        continue;
      }
      Schema schemaEntity;
      try {
        schemaEntity = toSchemaEntity(schemaValue);
      } catch (SchemaRegistryStoreException e) {
        log.error("Failed to decode metadata for schema id {}", schemaValue.getId(), e);
        continue;
      }
      List<String> aliases = subjectByAliases.get(schemaValue.getSubject());
      ExtendedSchema schema = new ExtendedSchema(schemaEntity, aliases, null);
      List<ExtendedSchema> schemaList = schemaMap.computeIfAbsent(
              schemaValue.getSubject(), k -> new ArrayList<>());
      if (returnLatestOnly) {
        if (previousSchema != null && !schema.getSubject().equals(previousSchema.getSubject())) {
          schemaList.add(previousSchema);
        }
      } else {
        schemaList.add(schema);
      }
      previousSchema = schema;
    }
    if (returnLatestOnly && previousSchema != null) {
      // handle last subject
      List<ExtendedSchema> schemaList = schemaMap.computeIfAbsent(
              previousSchema.getSubject(), k -> new ArrayList<>());
      schemaList.add(previousSchema);
    }
    if (postFilter != null) {
      for (Map.Entry<String, List<ExtendedSchema>> entry : schemaMap.entrySet()) {
        List<ExtendedSchema> schemaList = entry.getValue();
        schemaList = schemaList.stream()
                .filter(postFilter)
                .collect(Collectors.toList());
        entry.setValue(schemaList);
      }
    }
    return schemaMap;
  }

  public Iterator<ExtendedSchema> allVersionsIncludingAliasesWithSubjectPrefix(
          String prefix, LookupFilter filter, boolean returnLatestOnly,
          Predicate<Schema> postFilter) throws SchemaRegistryException {
    Map<String, List<String>> aliases = getAliases(prefix);
    try (CloseableIterator<SchemaRegistryValue> allVersions = allVersions(prefix, true)) {
      Map<String, List<ExtendedSchema>> schemas = schemasByVersion(
              aliases, allVersions, filter, returnLatestOnly, postFilter);
      List<ExtendedSchema> result = new ArrayList<>();
      for (List<ExtendedSchema> schemaList : schemas.values()) {
        result.addAll(schemaList);
      }
      for (Map.Entry<String, List<String>> entry : aliases.entrySet()) {
        String subject = entry.getKey();
        if (!schemas.containsKey(subject)) {
          // Collect schemas for the aliased subject
          try (CloseableIterator<SchemaRegistryValue> subVersions = allVersions(subject, false)) {
            Map<String, List<ExtendedSchema>> subSchemas = schemasByVersion(
                    aliases, subVersions, filter, returnLatestOnly, postFilter);
            for (List<ExtendedSchema> schemaList : subSchemas.values()) {
              result.addAll(schemaList);
            }
          }
        }
      }
      Collections.sort(result);
      return result.iterator();
    }
  }

  private Iterator<ExtendedSchema> allVersionsWithSubjectPrefix(String prefix,
                                                                LookupFilter filter,
                                                                boolean returnLatestOnly,
                                                                Predicate<Schema> postFilter)
          throws SchemaRegistryException {
    try (CloseableIterator<SchemaRegistryValue> allVersions = allVersions(prefix, true)) {
      Map<String, List<ExtendedSchema>> schemas = schemasByVersion(
              Collections.emptyMap(), allVersions, filter, returnLatestOnly, postFilter);
      List<ExtendedSchema> result = new ArrayList<>();
      for (List<ExtendedSchema> schemaList : schemas.values()) {
        result.addAll(schemaList);
      }
      Collections.sort(result);
      return result.iterator();
    }
  }

  private Schema getLatestVersionFromSubjectSchemas(
          CloseableIterator<SchemaRegistryValue> schemas, boolean returnDeletedSchema)
          throws SchemaRegistryException {
    int latestVersionId = -1;
    SchemaValue latestSchemaValue = null;

    while (schemas.hasNext()) {
      SchemaValue schemaValue = (SchemaValue) schemas.next();
      if (schemaValue.isDeleted() && !returnDeletedSchema) {
        continue;
      }
      if (schemaValue.getVersion() > latestVersionId) {
        latestVersionId = schemaValue.getVersion();
        latestSchemaValue = schemaValue;
      }
    }

    return latestSchemaValue != null ? toSchemaEntity(latestSchemaValue) : null;
  }

  private List<String> validateReservedFields(ParsedSchema currentSchema,
                                              ParsedSchemaHolder previousSchema) {
    List<String> errorMessages = new ArrayList<>();
    Set<String> updatedReservedFields = currentSchema.getReservedFields();
    if (previousSchema != null) {
      // check to ensure that original reserved fields are not removed in the updated version
      Sets.SetView<String> removedFields =
              Sets.difference(previousSchema.schema().getReservedFields(), updatedReservedFields);
      if (!removedFields.isEmpty()) {
        removedFields.forEach(field -> errorMessages.add(String.format(RESERVED_FIELD_REMOVED,
                field)));
      }
    }
    updatedReservedFields.forEach(reservedField -> {
      // check if updated fields conflict with reserved fields
      if (currentSchema.hasTopLevelField(reservedField)) {
        errorMessages.add(String.format(FIELD_CONFLICTS_WITH_RESERVED_FIELD, reservedField));
      }
    });
    return errorMessages;
  }

  private static String getCompatibilityGroupValue(
          ParsedSchema parsedSchema, String compatibilityGroup) {
    if (parsedSchema.metadata() != null && parsedSchema.metadata().getProperties() != null) {
      return parsedSchema.metadata().getProperties().get(compatibilityGroup);
    }
    return null;
  }

  /**
   * A logical policy's findings with the members of two versions paired by their provenance
   * check ids
   * ({@link ProvenancePolicyChecker}). Provenance is computed over the subject's versions from the
   * oldest one the level compares to the last below {@code beforeVersion}, soft-deleted ones
   * included, the candidate after them: the caller's holders are reused and any other version in
   * that range is loaded, as is another compatibility group's. Holders that do not say which
   * version they are are checked by name, as before. A stored version judged at a non-transitive
   * level is given the version just before it, so the range is that version alone.
   */
  private List<String> logicalFindings(ParsedSchema parsedSchema,
      List<ParsedSchemaHolder> previousSchemas, CompatibilityLevel level, int beforeVersion,
      Set<Incompatibility.Rule> checks, CompatibilityPolicy policy) {
    if (previousSchemas.isEmpty() || level == null || level == CompatibilityLevel.NONE) {
      return LogicalPolicyChecker.check(parsedSchema, previousSchemas, level, checks,
              policy);
    }
    try {
      String subject = null;
      Map<Integer, ParsedSchemaHolder> passed = new HashMap<>();
      for (ParsedSchemaHolder holder : previousSchemas) {
        if (!(holder instanceof SchemaValueHolder)) {
          return LogicalPolicyChecker.check(parsedSchema, previousSchemas, level, checks,
              policy);
        }
        SchemaValue value = ((SchemaValueHolder) holder).schemaValue();
        subject = value.getSubject();
        passed.put(value.getVersion(), holder);
      }
      List<Integer> passedVersions = new ArrayList<>(passed.keySet());
      Collections.sort(passedVersions);
      // A non-transitive level compares the latest version passed only.
      int oldest = LogicalPolicyChecker.isTransitive(level)
          ? passedVersions.get(0) : passedVersions.get(passedVersions.size() - 1);
      List<Integer> numbers = new ArrayList<>();
      if (beforeVersion != AFTER_LATEST && !LogicalPolicyChecker.isTransitive(level)) {
        numbers.add(oldest);
      } else {
        Iterator<SchemaKey> keys = getAllVersions(subject, LookupFilter.INCLUDE_DELETED);
        while (keys.hasNext()) {
          int version = keys.next().getVersion();
          if (version >= oldest && version < beforeVersion) {
            numbers.add(version);
          }
        }
        Collections.sort(numbers);
      }
      if (!numbers.containsAll(passed.keySet().stream()
          .filter(version -> version >= oldest).collect(Collectors.toList()))) {
        // The caller's versions are not the subject's, as they are for every caller today.
        return LogicalPolicyChecker.check(parsedSchema, previousSchemas, level, checks,
              policy);
      }
      List<ParsedSchemaHolder> range = new ArrayList<>(numbers.size());
      List<Integer> compared = new ArrayList<>();
      for (int i = 0; i < numbers.size(); i++) {
        int version = numbers.get(i);
        ParsedSchemaHolder holder = passed.get(version);
        if (holder != null) {
          compared.add(i);
        } else {
          holder = new LazyParsedSchemaHolder(this, new SchemaKey(subject, version));
        }
        range.add(holder);
      }
      // The version judged, or the number registration gives the schema after the last.
      int candidateNumber = beforeVersion != AFTER_LATEST ? beforeVersion
          : numbers.get(numbers.size() - 1) + 1;
      return ProvenancePolicyChecker.check(subject, parsedSchema, range, numbers, compared,
          level, PairBy.CHECK_ID, candidateNumber, beforeVersion == AFTER_LATEST, checks,
          policy);
    } catch (SchemaRegistryException e) {
      // As a lazy holder reports a version it cannot read.
      throw new IllegalStateException(e);
    }
  }

  @Override
  public List<String> isLogicallyCompatibleByProvenance(String subject, int version,
      int previous) throws SchemaRegistryException {
    return isLogicallyCompatibleByProvenance(subject, version, previous,
        CompatibilityPolicy.LOGICAL);
  }

  @Override
  public List<String> isLogicallyCompatibleByProvenance(String subject, int version,
      int previous, CompatibilityPolicy policy) throws SchemaRegistryException {
    if (!CompatibilityPolicy.isLogical(policy)) {
      throw new IllegalArgumentException("Not a logical compatibilityPolicy: " + policy);
    }
    // A table applies versions one at a time, so the subject's level, group and field
    // validation do not apply; its provenanceAlgorithm picks the checks, as at registration.
    Config config = new Config(CompatibilityLevel.BACKWARD.name);
    config.setCompatibilityPolicy(policy.name());
    config.setValidateFields(false);
    boolean provenance = ProvenanceAlgorithm.isEnabled(
        ProvenanceAlgorithm.forName(getConfigInScope(subject).getProvenanceAlgorithm()));
    ParsedSchema parsedSchema = parseSchema(get(subject, version, true));
    List<ParsedSchemaHolder> previousSchemas = previous == 0
        ? Collections.emptyList()
        : Collections.singletonList(
            new LazyParsedSchemaHolder(this, new SchemaKey(subject, previous)));
    try {
      return isCompatibleWithPrevious(config, parsedSchema, previousSchemas, PairBy.CHECK_ID,
          provenance ? PROVENANCE_CHECKS : LOGICAL_CHECKS, version);
    } catch (IllegalStateException e) {
      if (e.getCause() instanceof SchemaRegistryException) {
        throw (SchemaRegistryException) e.getCause();
      }
      throw e;
    }
  }

  protected List<String> isCompatibleWithPrevious(Config config,
                                        ParsedSchema parsedSchema,
                                        List<ParsedSchemaHolder> previousSchemas) {
    // With provenance, fields pair by check id and may be deleted, renamed and reordered;
    // without it, they pair by name under every check. The endpoint's flag still checks at
    // BACKWARD against the version just before, so for transitive, grouped or validateFields
    // subjects the two will still differ.
    boolean provenance = ProvenanceAlgorithm.isEnabled(
        ProvenanceAlgorithm.forName(config.getProvenanceAlgorithm()));
    return isCompatibleWithPrevious(config, parsedSchema, previousSchemas,
        provenance ? PairBy.CHECK_ID : PairBy.NAME,
        provenance ? PROVENANCE_CHECKS : LOGICAL_CHECKS, AFTER_LATEST);
  }

  /**
   * As registration checks {@code parsedSchema} after {@code previousSchemas}, LOGICAL's members
   * paired by {@code pairBy} under {@code checks}. By check id, provenance covers only the
   * versions below {@code beforeVersion}: the stored version being judged, or
   * {@link #AFTER_LATEST} for a candidate after every stored one, as at registration.
   */
  private List<String> isCompatibleWithPrevious(Config config, ParsedSchema parsedSchema,
      List<ParsedSchemaHolder> previousSchemas, PairBy pairBy, Set<Incompatibility.Rule> checks,
      int beforeVersion) {
    List<String> errorMessages = new ArrayList<>();
    ParsedSchemaHolder previousSchemaHolder = !previousSchemas.isEmpty()
            ? previousSchemas.get(previousSchemas.size() - 1)
            : null;
    if (isSchemaFieldValidationEnabled(config)) {
      errorMessages.addAll(validateReservedFields(parsedSchema, previousSchemaHolder));
    }
    CompatibilityLevel compatibility = CompatibilityLevel.forName(config.getCompatibilityLevel());
    CompatibilityPolicy compatibilityPolicy =
            CompatibilityPolicy.forName(config.getCompatibilityPolicy());
    if (CompatibilityPolicy.isLogical(compatibilityPolicy)
            && !LogicalPolicyChecker.supportsLevel(compatibility)) {
      // A logical policy requires a backward-compatible level (Iceberg supports only backward
      // evolution), so any other level is rejected regardless of the schema being registered.
      errorMessages.add(
          LogicalPolicyChecker.unsupportedLevelMessage(compatibility, compatibilityPolicy));
      return errorMessages;
    }
    String compatibilityGroup = config.getCompatibilityGroup();
    if (compatibilityGroup != null) {
      String groupValue = getCompatibilityGroupValue(parsedSchema, compatibilityGroup);
      // Only check compatibility against schemas with the same compatibility group value,
      // which may be null.
      previousSchemas = previousSchemas.stream()
              .filter(s -> Objects.equals(groupValue,
                      getCompatibilityGroupValue(s.schema(), compatibilityGroup)))
              .collect(Collectors.toList());
    }
    if (CompatibilityPolicy.isLogical(compatibilityPolicy)) {
      // Additive: the native check below still runs, as LENIENT; a logical policy layers the
      // Flink/Iceberg logical-type checks on top, so it can only make registration stricter than
      // LENIENT.
      // A group selects the versions compared; provenance, as the endpoint's ids, ignores groups.
      errorMessages.addAll(pairBy == PairBy.CHECK_ID
              ? logicalFindings(parsedSchema, previousSchemas, compatibility, beforeVersion,
                  checks, compatibilityPolicy)
              : LogicalPolicyChecker.check(parsedSchema, previousSchemas, compatibility,
                  checks, compatibilityPolicy));
    }
    errorMessages.addAll(
            parsedSchema.isCompatible(compatibility, compatibilityPolicy, previousSchemas));
    // A stored version judged is checked whatever the subject's config, which this would misstate.
    if (!errorMessages.isEmpty() && beforeVersion == AFTER_LATEST) {
      try {
        errorMessages.add(String.format("{validateFields: '%b', compatibility: '%s'}",
                isSchemaFieldValidationEnabled(config),
                compatibility));
      } catch (UnsupportedOperationException e) {
        // Ignore and return errorMessages
        log.warn("Failed to append 'compatibility' to error messages");
      }
    }
    return errorMessages;
  }

  public void removeCustomHandler(Handler.Singleton handler) {
    customHandler.remove(handler);
  }

  public int normalizeLimit(int suppliedLimit, int defaultLimit, int maxLimit) {
    int limit = defaultLimit;
    if (suppliedLimit > 0 && suppliedLimit <= maxLimit) {
      limit = suppliedLimit;
    }
    return limit;
  }

  @Override
  public void clearNewSchemaCache() {
    newSchemaCache.invalidateAll();
  }

  @Override
  public void clearOldSchemaCache() {
    oldSchemaCache.invalidateAll();
  }

  @Override
  public void invalidateFromNewSchemaCache(Schema schemaKey) {
    newSchemaCache.invalidate(new RawSchema(schemaKey, true, false));
    newSchemaCache.invalidate(new RawSchema(schemaKey, true, true));
  }

  protected void invalidateFromOldSchemaCache(Schema schemaKey) {
    oldSchemaCache.invalidate(new RawSchema(schemaKey, false, false));
    oldSchemaCache.invalidate(new RawSchema(schemaKey, false, true));
  }

  @Override
  public int normalizeSchemaLimit(int suppliedLimit) {
    return normalizeLimit(suppliedLimit, schemaSearchDefaultLimit, schemaSearchMaxLimit);
  }

  @Override
  public int normalizeSubjectLimit(int suppliedLimit) {
    return normalizeLimit(suppliedLimit, subjectSearchDefaultLimit, subjectSearchMaxLimit);
  }

  @Override
  public int normalizeContextLimit(int suppliedLimit) {
    return normalizeLimit(suppliedLimit, contextSearchDefaultLimit, contextSearchMaxLimit);
  }

  @Override
  public int normalizeSubjectVersionLimit(int suppliedLimit) {
    return normalizeLimit(suppliedLimit,
            subjectVersionSearchDefaultLimit, subjectVersionSearchMaxLimit);
  }

  @Override
  public HostnameVerifier getHostnameVerifier() throws SchemaRegistryStoreException {
    String sslEndpointIdentificationAlgo =
            config.getString(RestConfig.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG);

    if (sslEndpointIdentificationAlgo == null
            || sslEndpointIdentificationAlgo.equals("none")
            || sslEndpointIdentificationAlgo.isEmpty()) {
      return (hostname, session) -> true;
    }

    if (sslEndpointIdentificationAlgo.equalsIgnoreCase("https")) {
      return null;
    }

    throw new SchemaRegistryStoreException(
            RestConfig.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG
                    + " "
                    + sslEndpointIdentificationAlgo
                    + " not supported");
  }

  @Override
  public SchemaString get(int id, String subject) throws SchemaRegistryException {
    return get(id, subject, null, false);
  }

  @Override
  public Schema get(String subject, int version, boolean returnDeletedSchema)
          throws SchemaRegistryException {
    VersionId versionId = new VersionId(version);
    if (versionId.isLatest()) {
      return getLatestVersion(subject);
    } else {
      SchemaValue schemaValue = getSchemaValue(new SchemaKey(subject, version));
      Schema schema = null;
      if (schemaValue != null && (!schemaValue.isDeleted() || returnDeletedSchema)) {
        schema = toSchemaEntity(schemaValue);
      }
      return schema;
    }
  }

  @Override
  public void setMode(String subject, ModeUpdateRequest mode) throws SchemaRegistryException {
    setMode(subject, mode, false);
  }

  @Override
  public Mode getModeInScope(String subject) throws SchemaRegistryStoreException {
    try {
      return lookupCache.mode(subject, true, defaultMode);
    } catch (StoreException e) {
      throw new SchemaRegistryStoreException(
          "Failed to get mode in scope for " + subject, e);
    }
  }

  @Override
  public Mode getMode(String subject) throws SchemaRegistryStoreException {
    try {
      return lookupCache.mode(subject, false, defaultMode);
    } catch (StoreException e) {
      throw new SchemaRegistryStoreException("Failed to get mode for " + subject, e);
    }
  }

  /**
   * @param previousSchemas Full schema history in chronological order
   */
  @Override
  public List<String> isCompatible(String subject,
                                   Schema newSchema,
                                   List<SchemaKey> previousSchemas,
                                   boolean normalize)
          throws SchemaRegistryException {

    if (previousSchemas == null) {
      log.error("Previous schema not provided");
      throw new InvalidSchemaException("Previous schema not provided");
    }

    try {
      List<ParsedSchemaHolder> prevParsedSchemas = new ArrayList<>(previousSchemas.size());
      for (SchemaKey previousSchema : previousSchemas) {
        prevParsedSchemas.add(new LazyParsedSchemaHolder(this, previousSchema));
      }

      Config config = getConfigInScope(subject);
      boolean doValidation = isSchemaNewSchemaValidationEnabled(config);
      ParsedSchema parsedSchema = canonicalizeSchema(newSchema, config, doValidation, normalize);
      if (parsedSchema == null) {
        log.error("Empty schema");
        throw new InvalidSchemaException("Empty schema");
      }
      return isCompatibleWithPrevious(config, parsedSchema, prevParsedSchemas);
    } catch (IllegalStateException e) {
      if (e.getCause() instanceof SchemaRegistryException) {
        throw (SchemaRegistryException) e.getCause();
      }
      throw e;
    }
  }

  @Override
  public Config getConfigInScope(String subject)
          throws SchemaRegistryStoreException {
    try {
      // Every scope resolves through one field-by-field merge of the same tiers, so a scope
      // inherits each unset field independently rather than taking the nearest record whole:
      // the global context (itself falling back to the deployment default) underneath, then
      // either the owning custom context or the deployment-wide config, then the scope's own
      // values on top. A missing record at any tier simply contributes nothing.
      //
      // Each record is read with no default of its own, so an unset compatibilityLevel stays
      // null and falls through the chain instead of being pre-filled with the deployment
      // default before the inheritance runs.
      Config defaultForTopLevel = new Config(defaultCompatibilityLevel.name);
      String globalContext = QualifiedSubject.createFromUnqualified(
              tenant(), CONTEXT_DELIMITER + GLOBAL_CONTEXT_NAME + CONTEXT_DELIMITER)
          .toQualifiedContext();
      Config resolved = lookupCache.config(globalContext, false, defaultForTopLevel);

      // Only a leaf subject has an intermediate tier; a bare context is itself that tier.
      QualifiedSubject qs = subject != null ? QualifiedSubject.create(tenant(), subject) : null;
      if (subject != null && (qs == null || !qs.getSubject().isEmpty())) {
        resolved = Config.mergeConfigs(resolved, lookupCache.config(midScopeOf(qs), false, null));
      }
      resolved = Config.mergeConfigs(resolved, lookupCache.config(subject, false, null));
      // The deployment's provenanceAlgorithm sits at the top of the chain. Only ENABLED is
      // filled in: DISABLED reads as unset, as before the field.
      if (defaultProvenanceAlgorithm != null && resolved.getProvenanceAlgorithm() == null) {
        Config provenanceDefault = new Config();
        provenanceDefault.setProvenanceAlgorithm(defaultProvenanceAlgorithm.name);
        resolved = Config.mergeConfigs(provenanceDefault, resolved);
      }
      return resolved;
    } catch (StoreException e) {
      throw new SchemaRegistryStoreException(
          "Failed to get config in scope for " + subject, e);
    }
  }

  /**
   * The scope a leaf subject inherits from before the global context: its own custom context, or
   * the deployment-wide config for a subject in the default context.
   *
   * <p>Which key holds that deployment-wide config is a deployment concern, not a subject one: a
   * multi-tenant registry keeps a separate one per tenant rather than the single unqualified
   * record used here. Subclasses that partition config that way override this.
   */
  protected String midScopeOf(QualifiedSubject qs) {
    return qs != null && !DEFAULT_CONTEXT.equals(qs.getContext())
        ? qs.toQualifiedContext()
        : null;
  }

  protected QualifiedSubject replaceAlias(String context, String subject) {
    QualifiedSubject qs = QualifiedSubject.create(tenant(), context, subject);
    String qualifiedSubject = qs.toQualifiedSubject();
    Config config = null;
    try {
      config = getConfig(qualifiedSubject);
    } catch (Exception e) {
      // fall through
    }
    if (config == null) {
      return qs;
    }
    String alias = config.getAlias();
    if (alias != null && !alias.isEmpty()) {
      return QualifiedSubject.qualifySubjectWithParent(tenant(), qualifiedSubject, alias, true);
    } else {
      return qs;
    }
  }

  @Override
  public Config getConfig(String subject)
          throws SchemaRegistryStoreException {
    try {
      return lookupCache.config(subject, false, new Config(defaultCompatibilityLevel.name));
    } catch (StoreException e) {
      throw new SchemaRegistryStoreException("Failed to get config for " + subject, e);
    }
  }

  @Override
  public Schema getLatestVersion(String subject, boolean returnDeletedSchema)
      throws SchemaRegistryException {
    try (CloseableIterator<SchemaRegistryValue> allVersions = allVersions(subject, false)) {
      return getLatestVersionFromSubjectSchemas(allVersions, returnDeletedSchema);
    }
  }

  @Override
  public Iterator<ExtendedSchema> getVersionsWithSubjectPrefix(String prefix,
                                                               boolean includeAliases,
                                                               LookupFilter filter,
                                                               boolean returnLatestOnly,
                                                               Predicate<Schema> postFilter)
          throws SchemaRegistryException {
    if (includeAliases) {
      return allVersionsIncludingAliasesWithSubjectPrefix(
              prefix, filter, returnLatestOnly, postFilter);
    } else {
      return allVersionsWithSubjectPrefix(prefix, filter, returnLatestOnly, postFilter);
    }
  }

  @Override
  public Iterator<SchemaKey> getAllVersions(String subject, LookupFilter filter)
          throws SchemaRegistryException {
    try (CloseableIterator<SchemaRegistryValue> allVersions = allVersions(subject, false)) {
      List<SchemaKey> schemaKeys = schemaKeysByVersion(allVersions, filter);
      // sort schemaKeys by the absolute value of version in ascending order
      schemaKeys.sort(Comparator.comparingInt(k -> Math.abs(k.getVersion())));
      return schemaKeys.iterator();
    }
  }

  @Override
  public boolean hasSubjects(String subject,
                             boolean lookupDeletedSubjects)
          throws SchemaRegistryStoreException {
    try {
      return lookupCache.hasSubjects(subject, lookupDeletedSubjects);
    } catch (StoreException e) {
      throw new SchemaRegistryStoreException(
              "Error from the backend Kafka store", e);
    }
  }

  @Override
  public Set<String> subjects(String subject,
                              boolean lookupDeletedSubjects)
          throws SchemaRegistryStoreException {
    try {
      return lookupCache.subjects(subject, lookupDeletedSubjects);
    } catch (StoreException e) {
      throw new SchemaRegistryStoreException(
              "Error from the backend Kafka store", e);
    }
  }

  @Override
  public Set<String> listSubjectsForId(int id, String subject, boolean returnDeleted)
          throws SchemaRegistryException {
    List<SubjectVersion> versions = listVersionsForId(id, subject, returnDeleted);
    return versions != null
            ? versions.stream()
            .map(SubjectVersion::getSubject)
            .collect(Collectors.toCollection(LinkedHashSet::new))
            : null;
  }

  @Override
  public Set<String> listSubjectsForId(int id, String subject) throws SchemaRegistryException {
    return listSubjectsForId(id, subject, false);
  }

  @Override
  public List<String> listContexts() throws SchemaRegistryException {
    List<String> contexts = new ArrayList<>();
    contexts.add(DEFAULT_CONTEXT);
    try (CloseableIterator<SchemaRegistryValue> iter = allContexts()) {
      while (iter.hasNext()) {
        ContextValue contextValue = (ContextValue) iter.next();
        contexts.add(contextValue.getContext());
      }
    }
    return contexts;
  }

  @Override
  public Set<String> listSubjectsWithPrefix(String prefix, LookupFilter filter)
          throws SchemaRegistryException {
    try (CloseableIterator<SchemaRegistryValue> allVersions = allVersions(prefix, true)) {
      return extractUniqueSubjects(allVersions, filter);
    }
  }

  @Override
  public Set<String> listSubjects(LookupFilter filter)
          throws SchemaRegistryException {
    return listSubjectsWithPrefix(CONTEXT_WILDCARD, filter);
  }

  @Override
  public List<ContextId> getReferencedBy(
      String subject, VersionId versionId, boolean lookupDeletedSchema)
      throws SchemaRegistryException {
    try {
      int version = versionId.getVersionId();
      if (versionId.isLatest()) {
        version = getLatestVersion(subject).getVersion();
      }
      SchemaKey key = new SchemaKey(subject, version);
      List<ContextId> ids = new ArrayList<>(getReferencedBy(key, lookupDeletedSchema));
      Collections.sort(ids);
      return ids;
    } catch (StoreException e) {
      throw new SchemaRegistryStoreException(
          "Error from the backend Kafka store", e);
    }
  }

  protected Set<ContextId> getReferencedBy(SchemaKey key, boolean lookupDeletedSchema)
      throws StoreException, SchemaRegistryException {
    Set<ContextId> ids = lookupCache.referencesSchema(key);
    if (lookupDeletedSchema) {
      return ids;
    }
    // Filter out references that are soft-deleted
    Set<ContextId> undeletedIds = new HashSet<>();
    for (ContextId id : ids) {
      String ctx = CONTEXT_DELIMITER + id.getContext() + CONTEXT_DELIMITER;
      List<SubjectVersion> versions = listVersionsForId(id.getId(), ctx, false);
      if (versions != null && !versions.isEmpty()) {
        undeletedIds.add(id);
      }
    }
    return undeletedIds;
  }

  /**
   * Returns the set of subjects that have at least one schema version referencing the given key.
   * When {@code lookupDeletedSchema} is false, references from soft-deleted schema versions
   * are excluded.
   */
  protected Set<String> getReferencedBySubjects(SchemaKey key, boolean lookupDeletedSchema)
      throws StoreException, SchemaRegistryException {
    Set<ContextId> ids = lookupCache.referencesSchema(key);
    Set<String> subjects = new HashSet<>();
    for (ContextId id : ids) {
      String ctx = CONTEXT_DELIMITER + id.getContext() + CONTEXT_DELIMITER;
      List<SubjectVersion> versions = listVersionsForId(id.getId(), ctx, lookupDeletedSchema);
      if (versions != null) {
        versions.stream().map(SubjectVersion::getSubject).forEach(subjects::add);
      }
    }
    return subjects;
  }

  /**
   * Whether any version of the subject is a reference target of another schema, counting soft-
   * deleted versions and referrers since a soft delete can be restored.
   */
  protected boolean isSubjectReferenced(String subject) throws SchemaRegistryException {
    try {
      // Use getAllVersions rather than getAllSchemaKeysDescending: subclasses can override the
      // former with a store-native version lookup, whereas the latter's range scan over
      // SchemaKeys is not implemented by every backing store. Order is irrelevant here.
      Iterator<SchemaKey> versions = getAllVersions(subject, LookupFilter.INCLUDE_DELETED);
      while (versions.hasNext()) {
        if (!getReferencedBy(versions.next(), true).isEmpty()) {
          return true;
        }
      }
      return false;
    } catch (StoreException e) {
      throw new SchemaRegistryStoreException(
          "Error while checking references for subject " + subject, e);
    }
  }

  /**
   * Whether any inline schema in the request declares a reference resolving to the given strong
   * subject.  A multi-association create validates every association before any of its schemas are
   * registered, so a referrer added in the same request is not yet visible to
   * {@link #isSubjectReferenced}; this catches it before the associations are written.
   */
  private boolean requestReferencesSubject(
      AssociationCreateOrUpdateRequest request, String strongSubject) {
    for (AssociationCreateOrUpdateInfo other : request.getAssociations()) {
      RegisterSchemaRequest schema = other.getSchema();
      if (schema == null || schema.getReferences() == null || other.getSubject() == null) {
        continue;
      }
      String referrer = QualifiedSubject.createFromUnqualified(tenant(), other.getSubject())
          .toQualifiedSubject();
      for (SchemaReference ref : schema.getReferences()) {
        // build the tenant-qualified subject
        QualifiedSubject target = QualifiedSubject.qualifySubjectWithParent(
            tenant(), referrer, ref.getSubject(), true);
        if (target != null && strongSubject.equals(target.toQualifiedSubject())) {
          return true;
        }
      }
    }
    return false;
  }

  /**
   * A schema reference and a STRONG (topic-owned) association are mutually exclusive: a subject
   * claimed by its topic cannot be a reference target. Enforced in every mode, including IMPORT,
   * so cluster linking cannot replicate a schema into the forbidden state. Shared here so every
   * concrete registry's {@code register} enforces the same rule.
   */
  protected void validateReferencesNotStronglyAssociated(String subject, Schema schema)
      throws SchemaRegistryException {
    for (SchemaReference ref : schema.getReferences()) {
      // build the tenant-qualified subject
      QualifiedSubject refSubject = QualifiedSubject.qualifySubjectWithParent(
          tenant(), subject, ref.getSubject(), true);
      if (refSubject != null && !getAssociationsBySubject(
          refSubject.toQualifiedSubject(), null, null, LifecyclePolicy.STRONG).isEmpty()) {
        throw new OperationNotPermittedException("Subject '" + ref.getSubject()
            + "' has a strong association and cannot be referenced");
      }
    }
  }

  @Override
  public List<ContextId> listIdsForGuid(String guid)
          throws SchemaRegistryException {
    try {
      List<ContextId> ids = new ArrayList<>();
      Integer id = lookupCache.idByGuid(guid, DEFAULT_CONTEXT);
      if (id != null) {
        ids.add(new ContextId(DEFAULT_CONTEXT, id));
      }
      try (CloseableIterator<SchemaRegistryValue> iter = allLookupContexts()) {
        while (iter.hasNext()) {
          ContextValue v = (ContextValue) iter.next();
          QualifiedSubject qualSub = new QualifiedSubject(v.getTenant(), v.getContext(), null);
          String ctx = qualSub.toQualifiedContext();
          id = lookupCache.idByGuid(guid, ctx);
          if (id != null) {
            ids.add(new ContextId(qualSub.getContext(), id));
          }
        }
      }
      Collections.sort(ids);
      return ids;
    } catch (StoreException e) {
      throw new SchemaRegistryStoreException("Error while retrieving schema with guid "
              + guid + " from the backend Kafka store", e);
    }
  }

  @Override
  public SchemaString getByGuid(String guid, String format) throws SchemaRegistryException {
    try {
      Map.Entry<Integer, String> id = getIdUsingContexts(guid);
      if (id == null) {
        return null;
      }
      SchemaString schema = get(id.getKey(), id.getValue(), format, false);
      schema.setSubject(null);
      schema.setVersion(null);
      return schema;
    } catch (StoreException e) {
      throw new SchemaRegistryStoreException(
              "Error while retrieving schema with guid "
                      + guid
                      + " from the backend Kafka"
                      + " store", e);
    }
  }

  @Override
  public SchemaValue getSchemaValue(SchemaKey key)
          throws SchemaRegistryException {
    try {
      return (SchemaValue) store.get(key);
    } catch (StoreException e) {
      throw new SchemaRegistryStoreException(
              "Error while retrieving schema from the backend Kafka"
                      + " store", e);
    }
  }

  @Override
  public Schema toSchemaEntity(SchemaValue schemaValue) throws SchemaRegistryStoreException {
    if (metadataEncoder != null) {
      metadataEncoder.decodeMetadata(schemaValue);
    }
    return schemaValue.toSchemaEntity();
  }

  @Override
  public boolean schemaVersionExists(String subject, VersionId versionId, boolean
          returnDeletedSchema) throws SchemaRegistryException {
    final int version = versionId.getVersionId();
    Schema schema = this.get(subject, version, returnDeletedSchema);
    return (schema != null);
  }

  /**
   * As {@link #get}, except that "latest" is the highest version, a soft-deleted one included,
   * if {@code returnDeletedSchema}.
   */
  private Schema getForRead(String subject, int version, boolean returnDeletedSchema)
          throws SchemaRegistryException {
    if (returnDeletedSchema && new VersionId(version).isLatest()) {
      return getLatestVersion(subject, true);
    }
    return get(subject, version, returnDeletedSchema);
  }

  @Override
  public Schema getUsingContexts(String subject, int version, boolean
          returnDeletedSchema) throws SchemaRegistryException {
    Schema schema = getForRead(subject, version, returnDeletedSchema);
    if (schema != null) {
      logSchemaOp(schema, "READ");
      return schema;
    }
    QualifiedSubject qs = QualifiedSubject.create(tenant(), subject);
    boolean isQualifiedSubject = qs != null && !DEFAULT_CONTEXT.equals(qs.getContext());
    if (isQualifiedSubject) {
      return null;
    }
    // Try qualifying the subject with each known context
    try (CloseableIterator<SchemaRegistryValue> iter = allLookupContexts()) {
      while (iter.hasNext()) {
        ContextValue v = (ContextValue) iter.next();
        QualifiedSubject qualSub =
                new QualifiedSubject(v.getTenant(), v.getContext(), qs.getSubject());
        schema = getForRead(qualSub.toQualifiedSubject(), version, returnDeletedSchema);
        if (schema != null) {
          logSchemaOp(schema, "READ");
          return schema;
        }
      }
    }
    return null;
  }

  @Override
  public ParsedSchema parseSchema(
          Schema schema,
          boolean validateAsNew,
          boolean normalize) throws InvalidSchemaException {
    try {
      AbstractSchemaRegistry.RawSchema rawSchema = new AbstractSchemaRegistry.RawSchema(
          schema.toHashKey(!validateAsNew), validateAsNew, normalize);
      ParsedSchema parsedSchema = validateAsNew
              ? newSchemaCache.get(rawSchema)
              : oldSchemaCache.get(rawSchema);
      if (schema.getVersion() != null) {
        parsedSchema = parsedSchema.copy(schema.getVersion());
      }
      return parsedSchema;
    } catch (Exception e) {
      Throwable cause = e.getCause();
      if (cause instanceof InvalidSchemaException) {
        throw (InvalidSchemaException) cause;
      } else {
        throw new InvalidSchemaException(e);
      }
    }
  }

  @Override
  public ParsedSchema parseSchema(Schema schema) throws InvalidSchemaException {
    return parseSchema(schema, false, false);
  }

  @Override
  public void extractSchemaTags(Schema schema, List<String> tags)
          throws SchemaRegistryException {
    ParsedSchema parsedSchema = parseSchema(schema);
    boolean isWildcard = tags.contains("*");
    List<SchemaTags> schemaTags;
    try {
      schemaTags = parsedSchema.inlineTaggedEntities().entrySet()
              .stream()
              .filter(e -> isWildcard || !Collections.disjoint(tags, e.getValue()))
              .map(e -> new SchemaTags(e.getKey(), new ArrayList<>(e.getValue())))
              .collect(Collectors.toList());
    } catch (RuntimeException e) {
      if (isBlockedRemoteRef(e)) {
        throw new InvalidSchemaException("Invalid schema of type " + schema.getSchemaType()
            + ", details: " + e.getMessage(), e);
      }
      throw e;
    }
    schema.setSchemaTags(schemaTags);
  }

  private static boolean isBlockedRemoteRef(Throwable t) {
    for (Throwable c = t; c != null; c = c.getCause()) {
      if (c.getMessage() != null
          && c.getMessage().contains(JsonSchema.REMOTE_REF_DISABLED_MESSAGE)) {
        return true;
      }
    }
    return false;
  }

  @Override
  public Schema lookUpSchemaUnderSubjectUsingContexts(
          String subject, Schema schema, boolean normalize, boolean lookupDeletedSchema)
          throws SchemaRegistryException {
    LookupMissCache missCache = lookupMissCache;
    // Without a tenant, no write would be known to drop the miss
    String tenant = tenant();
    LookupMissCache.Key missKey = missCache != null && schema != null && tenant != null
        ? LookupMissCache.key(tenant, subject, schema, normalize, lookupDeletedSchema)
        : null;
    if (missKey == null) {
      return lookUpUsingContexts(subject, schema, normalize, lookupDeletedSchema);
    }
    // Taken before the lookup, so that a write applied during it leaves the miss unserved
    LookupMissCache.Tag tag = missCache.tag(tenant);
    if (missCache.isMiss(missKey, tag)) {
      return null;
    }
    Schema matchingSchema = lookUpUsingContexts(subject, schema, normalize, lookupDeletedSchema);
    if (matchingSchema == null) {
      missCache.putMiss(missKey, tag);
    }
    return matchingSchema;
  }

  private Schema lookUpUsingContexts(
          String subject, Schema schema, boolean normalize, boolean lookupDeletedSchema)
          throws SchemaRegistryException {
    Schema matchingSchema =
            lookUpSchemaUnderSubject(subject, schema, normalize, lookupDeletedSchema);
    if (matchingSchema != null) {
      logSchemaOp(matchingSchema, "READ");
      return matchingSchema;
    }
    QualifiedSubject qs = QualifiedSubject.create(tenant(), subject);
    boolean isQualifiedSubject = qs != null && !DEFAULT_CONTEXT.equals(qs.getContext());
    if (isQualifiedSubject) {
      return null;
    }
    // Try qualifying the subject with each known context
    try (CloseableIterator<SchemaRegistryValue> iter = allLookupContexts()) {
      while (iter.hasNext()) {
        ContextValue v = (ContextValue) iter.next();
        QualifiedSubject qualSub =
                new QualifiedSubject(v.getTenant(), v.getContext(), qs.getSubject());
        // A context without a version of the subject to match is skipped, saving its parse
        if (!mayHaveVersions(qualSub.toQualifiedSubject(), lookupDeletedSchema)) {
          continue;
        }
        Schema qualSchema = schema.copy();
        qualSchema.setSubject(qualSub.toQualifiedSubject());
        try {
          matchingSchema = lookUpSchemaUnderSubject(
                  qualSub.toQualifiedSubject(), qualSchema, normalize, lookupDeletedSchema);
        } catch (InvalidSchemaException e) {
          // ignore
        }
        if (matchingSchema != null) {
          logSchemaOp(matchingSchema, "READ");
          return matchingSchema;
        }
      }
    }
    return null;
  }

  @Override
  public Schema getLatestWithMetadata(
          String subject, Map<String, String> metadata, boolean lookupDeletedSchema)
          throws SchemaRegistryException {
    List<SchemaKey> allVersions = getAllSchemaKeysDescending(subject);

    for (SchemaKey schemaKey : allVersions) {
      Schema schema = get(schemaKey.getSubject(), schemaKey.getVersion(), lookupDeletedSchema);
      if (schema != null) {
        logSchemaOp(schema, "READ");
        if (schema.getMetadata() != null) {
          Map<String, String> props = schema.getMetadata().getProperties();
          if (props != null && props.entrySet().containsAll(metadata.entrySet())) {
            return schema;
          }
        }
      }
    }

    return null;
  }

  /**
   * {@inheritDoc}
   *
   * <p>Governed by {@link SchemaRegistryConfig#SCHEMA_REJECT_EMPTY_SUBJECT_CONFIG}, which despite
   * its name also gates the pure-wildcard ({@code *}) subject, not just the empty-string subject.
   */
  @Override
  public boolean allowEmptySubject() {
    return !config().getBoolean(SchemaRegistryConfig.SCHEMA_REJECT_EMPTY_SUBJECT_CONFIG);
  }

  @Override
  public LookupCache<SchemaRegistryKey, SchemaRegistryValue> getLookupCache() {
    return lookupCache;
  }

  @Override
  public Set<String> schemaTypes() {
    return providers.keySet();
  }

  @Override
  public SchemaRegistryConfig config() {
    return config;
  }

  @Override
  public Map<String, Object> properties() {
    return props;
  }

  @Override
  public MetadataEncoderService getMetadataEncoder() {
    return metadataEncoder;
  }

  @Override
  public void addUpdateRequestHandler(UpdateRequestHandler updateRequestHandler) {
    updateRequestHandlers.add(updateRequestHandler);
  }

  @Override
  public UpdateRequestHandler getCompositeUpdateRequestHandler() {
    List<UpdateRequestHandler> handlers = new ArrayList<>();
    handlers.add(ruleSetHandler);
    handlers.addAll(updateRequestHandlers);
    return new CompositeUpdateRequestHandler(handlers);
  }

  @Override
  public List<Handler.Singleton> getCustomHandler() {
    return customHandler;
  }

  @Override
  public void addCustomHandler(Handler.Singleton handler) {
    customHandler.add(handler);
  }

  @Override
  public MetricsContainer getMetricsContainer() {
    return metricsContainer;
  }

  @Override
  public List<SchemaRegistryResourceExtension> getResourceExtensions() {
    return resourceExtensions;
  }

  /**
   * Looks a provider up by schema type, falling back to a case-insensitive match. A logical types
   * body used to reach its converter whatever the case of its declared type, because the
   * conversion upper-cased it; resolving the provider case-insensitively keeps that true now that
   * the provider is what converts.
   */
  @Override
  public SchemaProvider schemaProvider(String schemaType) {
    SchemaProvider provider = providers.get(schemaType);
    if (provider != null || schemaType == null) {
      return provider;
    }
    return providers.get(schemaType.toUpperCase(Locale.ROOT));
  }

  @Override
  public RuleSetHandler getRuleSetHandler() {
    return ruleSetHandler;
  }

  @Override
  public void setRuleSetHandler(RuleSetHandler ruleSetHandler) {
    this.ruleSetHandler = ruleSetHandler;
  }

  @Override
  public SslFactory getSslFactory() {
    return sslFactory;
  }

  @Override
  public void onKeystoreCreated(KeyStore keystore) {
    metricsContainer.emitCertificateExpirationMetric(
            keystore, metricsContainer.getCertificateExpirationKeystore());
  }

  @Override
  public void onTruststoreCreated(KeyStore truststore) {
    metricsContainer.emitCertificateExpirationMetric(
            truststore, metricsContainer.getCertificateExpirationTruststore());
  }

  // --------------- Association hook methods ---------------

  protected void syncBeforeAssociationWrite(String qualifiedSubject)
      throws SchemaRegistryStoreException {
  }

  protected void putAssociation(AssociationValue associationValue)
      throws SchemaRegistryException {
    throw new UnsupportedOperationException("putAssociation not implemented");
  }

  protected void deleteAssociationEntry(Association oldAssociation)
      throws SchemaRegistryException {
    throw new UnsupportedOperationException("deleteAssociationEntry not implemented");
  }

  protected Lock lockForAssociation(String context) {
    return NO_OP_LOCK;
  }

  /**
   * Returns the lock that {@link #mutateAssociations} holds while it applies one op request.
   * The default is {@link #lockForAssociation(String)} whether or not the request is a dry run;
   * a subclass whose dry runs need no lock can override this.
   */
  protected Lock lockForAssociation(String context, boolean dryRun) {
    return lockForAssociation(context);
  }

  protected CloseableIterator<SchemaRegistryValue> listAssociationValuesByResourceName(
      String resourceName, String resourceNamespace, String resourceType)
      throws StoreException {
    String tenant = tenant();
    String minResourceNamespace = resourceNamespace != null
        && !resourceNamespace.equals(RESOURCE_WILDCARD)
        ? resourceNamespace
        : String.valueOf(Character.MIN_VALUE);
    String maxResourceNamespace = resourceNamespace != null
        && !resourceNamespace.equals(RESOURCE_WILDCARD)
        ? resourceNamespace
        : String.valueOf(Character.MAX_VALUE);
    String minResourceType = resourceType != null
        ? resourceType
        : String.valueOf(Character.MIN_VALUE);
    String maxResourceType = resourceType != null
        ? resourceType
        : String.valueOf(Character.MAX_VALUE);
    String minAssociationType = String.valueOf(Character.MIN_VALUE);
    String maxAssociationType = String.valueOf(Character.MAX_VALUE);
    String minSubject = String.valueOf(Character.MIN_VALUE);
    String maxSubject = String.valueOf(Character.MAX_VALUE);

    AssociationKey key1 = new AssociationKey(tenant, resourceName, minResourceNamespace,
        minResourceType, minAssociationType, minSubject);
    AssociationKey key2 = new AssociationKey(tenant, resourceName, maxResourceNamespace,
        maxResourceType, maxAssociationType, maxSubject);
    return store.getAll(key1, key2);
  }

  protected CloseableIterator<SchemaRegistryValue> listAssociationValuesByResourceNamespace(
      String resourceNamespace, String resourceType) throws StoreException {
    String tenant = tenant();
    String minResourceName = String.valueOf(Character.MIN_VALUE);
    String maxResourceName = String.valueOf(Character.MAX_VALUE);
    String minResourceNamespace = !resourceNamespace.equals(RESOURCE_WILDCARD)
        ? resourceNamespace
        : String.valueOf(Character.MIN_VALUE);
    String maxResourceNamespace = !resourceNamespace.equals(RESOURCE_WILDCARD)
        ? resourceNamespace
        : String.valueOf(Character.MAX_VALUE);
    String minResourceType = resourceType != null
        ? resourceType
        : String.valueOf(Character.MIN_VALUE);
    String maxResourceType = resourceType != null
        ? resourceType
        : String.valueOf(Character.MAX_VALUE);
    String minAssociationType = String.valueOf(Character.MIN_VALUE);
    String maxAssociationType = String.valueOf(Character.MAX_VALUE);
    String minSubject = String.valueOf(Character.MIN_VALUE);
    String maxSubject = String.valueOf(Character.MAX_VALUE);

    AssociationKey key1 = new AssociationKey(tenant, minResourceName, minResourceNamespace,
        minResourceType, minAssociationType, minSubject);
    AssociationKey key2 = new AssociationKey(tenant, maxResourceName, maxResourceNamespace,
        maxResourceType, maxAssociationType, maxSubject);
    return store.getAll(key1, key2);
  }

  // --------------- Association mutation methods ---------------

  public AssociationResponse createAssociation(
      String context, boolean dryRun, AssociationCreateOrUpdateRequest request)
      throws SchemaRegistryException {
    return createOrUpdateAssociation(context, dryRun, request, true);
  }

  public AssociationResponse createOrUpdateAssociation(
      String context, boolean dryRun, AssociationCreateOrUpdateRequest request)
      throws SchemaRegistryException {
    return createOrUpdateAssociation(context, dryRun, request, false);
  }

  public AssociationResponse createOrUpdateAssociation(
      String context, boolean dryRun, AssociationCreateOrUpdateRequest request,
      boolean isCreate)
      throws SchemaRegistryException {
    String defaultSubjectPrefix = QualifiedSubject.CONTEXT_PREFIX + request.getResourceNamespace()
        + QualifiedSubject.CONTEXT_DELIMITER + request.getResourceName() + "-";
    for (AssociationCreateOrUpdateInfo info : request.getAssociations()) {
      String unqualifiedSubject = info.getSubject();
      if (unqualifiedSubject != null) {
        QualifiedSubject qs = replaceAlias(context, unqualifiedSubject);
        String qualifiedSubject = qs.toQualifiedSubject();
        if (isReadOnlyMode(qualifiedSubject)) {
          throw new OperationNotPermittedException("Subject " + qs.getSubject() + " in context "
              + qs.getContext() + " is in read-only mode");
        }

        info.setSubject(qs.toUnqualifiedSubject());

        syncBeforeAssociationWrite(qualifiedSubject);
      }
    }

    Map<String, AssociationCreateOrUpdateInfo> infosByType = new LinkedHashMap<>();
    for (AssociationCreateOrUpdateInfo info : request.getAssociations()) {
      String associationType = info.getAssociationType();
      if (infosByType.containsKey(associationType)) {
        throw new IllegalPropertyException(
            "associationType",
            "may only appear once per request, but '" + associationType + "' appears more"
                + " than once");
      }
      infosByType.put(associationType, info);
    }

    List<Association> associations = getAssociationsByResourceId(
        request.getResourceId(), request.getResourceType(),
        new ArrayList<>(infosByType.keySet()), null);

    Map<String, Association> assocsByType;
    if (associations.isEmpty() && isCreate && dryRun && request.getResourceId() == null) {
      // At validate-phase the caller may not yet have a resourceId.
      // Fall back to (name, namespace, type) so the equivalence check below can recognize an
      // idempotent retry.
      List<Association> fallback = getAssociationsByResourceName(
          request.getResourceName(), request.getResourceNamespace(),
          request.getResourceType(), new ArrayList<>(infosByType.keySet()), null);
      // The fallback matches on (name, namespace, type) and so can span resourceIds. Narrow to
      // a single resource, otherwise the equivalence, subject-change and frozen checks below
      // could each be comparing against a different one.
      assocsByType = mostRecentlyUpdatedResource(fallback).stream()
          .collect(Collectors.toMap(Association::getAssociationType, a -> a));
    } else {
      // By-resourceId guarantees one row per associationType. Keep fail-fast on duplicates
      assocsByType = associations.stream()
          .collect(Collectors.toMap(Association::getAssociationType, a -> a));
    }
    Set<String> assocTypesToSkip = new HashSet<>();
    for (AssociationCreateOrUpdateInfo info : request.getAssociations()) {
      String associationType = info.getAssociationType();
      Association association = assocsByType.get(associationType);

      if (association == null && !isCreate) {
        info.applyDefaults(false);
      }

      String unqualifiedSubject = info.getSubject();
      String defaultSubject = defaultSubjectPrefix + associationType;
      if (unqualifiedSubject == null) {
        if (association != null) {
          unqualifiedSubject = association.getSubject();
        } else if (info.getLifecycle() == LifecyclePolicy.STRONG) {
          unqualifiedSubject = defaultSubject;
        } else {
          throw new IllegalPropertyException(
              "subject", "must be provided for WEAK associations");
        }
        info.setSubject(unqualifiedSubject);
      }

      String qualifiedSubject = unqualifiedSubject != null
          ? QualifiedSubject.createFromUnqualified(tenant(), unqualifiedSubject)
              .toQualifiedSubject()
          : null;

      LifecyclePolicy effectiveLifecycle = info.getLifecycle() != null
          ? info.getLifecycle()
          : (association != null ? association.getLifecycle() : null);
      if (effectiveLifecycle == null) {
        throw new IllegalPropertyException("lifecycle", "lifecycle must be set");
      }
      if (effectiveLifecycle == LifecyclePolicy.WEAK) {
        if (info.getSchema() != null) {
          throw new IllegalPropertyException(
              "lifecycle", "cannot be WEAK when schema is provided");
        }
        if (unqualifiedSubject != null && unqualifiedSubject.equals(defaultSubject)) {
          throw new IllegalPropertyException(
              "subject", "WEAK associations cannot use subject '" + defaultSubject + "'");
        }
      }

      boolean isFrozen = association != null
          ? association.isFrozen() : Boolean.TRUE.equals(info.getFrozen());
      // STRONG is frozen and WEAK is not. applyDefaults settles this on create but not on
      // update, so the invariant is checked here against the state the request asks for.
      // This is what rejects promoting a WEAK association to a non-frozen STRONG one.
      boolean requestedFrozen = info.getFrozen() != null ? info.getFrozen() : isFrozen;
      if (requestedFrozen != (effectiveLifecycle == LifecyclePolicy.STRONG)) {
        throw new IllegalPropertyException("frozen",
            String.format("association with lifecycle of %s cannot be frozen=%s",
                effectiveLifecycle, requestedFrozen));
      }
      if (isFrozen && unqualifiedSubject != null
          && !unqualifiedSubject.equals(defaultSubject)) {
        throw new IllegalPropertyException(
            "subject", "frozen associations must use subject '" + defaultSubject + "'");
      }

      if (association == null) {
        // A STRONG association is owned by its topic and can only be created together with the
        // topic, never by an upsert. Subjects in IMPORT mode are exempt, since cluster linking
        // replicates associations that were already established on the source.
        if (!isCreate && effectiveLifecycle == LifecyclePolicy.STRONG
            && (qualifiedSubject == null || getModeInScope(qualifiedSubject) != Mode.IMPORT)) {
          throw new IllegalPropertyException(
              "lifecycle", "cannot be STRONG when creating an association; "
                  + "STRONG associations must be created with the topic");
        }
        if (Boolean.TRUE.equals(info.getFrozen()) && qualifiedSubject != null
            && getModeInScope(qualifiedSubject) != Mode.IMPORT) {
          if (isCreate && info.getSchema() == null) {
            throw new IllegalPropertyException(
                "schema", "schema must be provided when creating a frozen association");
          }
          Schema latestSchema = getLatestVersion(qualifiedSubject);
          if (latestSchema != null) {
            boolean normalize = Boolean.TRUE.equals(info.getNormalize());
            if (info.getSchema() == null
                || latestSchema.getVersion() != 1
                || lookUpSchemaUnderSubject(qualifiedSubject,
                    toSchemaWithTags(qualifiedSubject, info.getSchema()),
                    normalize, false) == null) {
              throw new IllegalPropertyException(
                  "frozen", "cannot create a frozen association when schemas already exist "
                      + "in the subject");
            }
          }
        }
        continue;
      }
      if (association.isEquivalent(info)) {
        if (isCreate && info.getSchema() != null) {
          boolean normalize = Boolean.TRUE.equals(info.getNormalize());
          Schema oldSchema = lookUpSchemaUnderSubject(
              qualifiedSubject, toSchemaWithTags(qualifiedSubject, info.getSchema()),
              normalize, false);
          if (oldSchema == null) {
            throw new AssociationForResourceExistsException(
                association.getAssociationType(), association.getResourceName());
          }
        }
        assocTypesToSkip.add(info.getAssociationType());
        continue;
      }
      if (isCreate) {
        throw new AssociationForResourceExistsException(
            association.getAssociationType(), association.getResourceName());
      }
      if (info.getLifecycle() == null && info.getSchema() == null) {
        throw new IllegalPropertyException(
            "lifecycle", "at least lifecycle or schema must be provided for update");
      }
      if (unqualifiedSubject != null
          && !association.getSubject().equals(unqualifiedSubject)) {
        throw new IllegalPropertyException(
            "subject", "subject of association cannot be changed from '"
                + association.getSubject() + "' to '" + unqualifiedSubject + "'");
      }
      if (association.getLifecycle() == LifecyclePolicy.STRONG
          && info.getLifecycle() == LifecyclePolicy.WEAK
          && association.getSubject().equals(defaultSubject)) {
        throw new IllegalPropertyException(
            "lifecycle", "cannot change to WEAK when subject matches default format '"
                + defaultSubject + "'");
      }
      if (info.getFrozen() != null && association.isFrozen() != info.getFrozen()) {
        throw new IllegalPropertyException(
            "frozen", "frozen attribute of association cannot be changed");
      }
      if (association.isFrozen()) {
        throw new AssociationFrozenException(
            association.getAssociationType(), association.getSubject());
      }
    }

    checkUniformLifecycle(request);

    for (AssociationCreateOrUpdateInfo info : request.getAssociations()) {
      String unqualifiedSubject = info.getSubject();
      QualifiedSubject qs = QualifiedSubject.createFromUnqualified(tenant(), unqualifiedSubject);
      String qualifiedSubject = qs.toQualifiedSubject();
      String associationType = info.getAssociationType();
      Association association = assocsByType.get(associationType);
      // A subject in IMPORT mode is being replicated and its versions arrive on their own, so a
      // schema passed alongside the association would be dropped rather than registered.
      // Rejecting it here also keeps the check below honest: with no schema to register, the
      // association is only accepted once the subject's versions have actually landed.
      if (info.getSchema() != null && getModeInScope(qualifiedSubject) == Mode.IMPORT) {
        log.debug("Rejecting schema for subject '{}' because it is in IMPORT mode",
            qualifiedSubject);
        throw new IllegalPropertyException(
            "schema", "cannot be provided while subject '" + unqualifiedSubject
                + "' is in IMPORT mode");
      }
      if (info.getSchema() == null && getLatestVersion(qualifiedSubject) == null) {
        throw new NoActiveSubjectVersionExistsException(unqualifiedSubject);
      }
      List<Association> assocsBySubject = getAssociationsBySubject(
          qualifiedSubject, null, Collections.emptyList(), null).stream()
          .filter(a -> association == null
              || !(a.getResourceId().equals(association.getResourceId())
                   && a.getResourceType().equals(association.getResourceType())
                   && a.getAssociationType().equals(association.getAssociationType())))
          .collect(Collectors.toList());
      LifecyclePolicy lifecycle = info.getLifecycle() != null
          ? info.getLifecycle()
          : (association != null ? association.getLifecycle() : null);
      if (lifecycle == null) {
        throw new IllegalPropertyException("lifecycle", "lifecycle must be set");
      }
      switch (lifecycle) {
        case STRONG:
          if (!assocsBySubject.isEmpty()) {
            throw new AssociationForSubjectExistsException(unqualifiedSubject);
          }
          // A STRONG association and a schema reference are mutually exclusive: a referenced
          // subject cannot be claimed as topic-owned. The frozen guard above has already rejected
          // subjects with more than one active version, so isSubjectReferenced iterates a single
          // version here and is O(1) in practice despite the loop. requestReferencesSubject also
          // catches a referrer added in this same request, which is not registered yet and so is
          // invisible to isSubjectReferenced. Enforced in every mode, including IMPORT, so
          // replication cannot introduce the forbidden state.
          if (isSubjectReferenced(qualifiedSubject)
              || requestReferencesSubject(request, qualifiedSubject)) {
            throw new ReferenceExistsException(unqualifiedSubject);
          }
          break;
        case WEAK:
          if (Boolean.TRUE.equals(info.getFrozen())) {
            throw new IllegalPropertyException(
                "frozen", "association with lifecycle of WEAK cannot be frozen");
          }
          if (assocsBySubject.stream()
              .anyMatch(assoc -> assoc.getLifecycle() == LifecyclePolicy.STRONG)) {
            throw new StrongAssociationForSubjectExistsException(unqualifiedSubject);
          }
          break;
        default:
          break;
      }
    }

    for (AssociationCreateOrUpdateInfo info : request.getAssociations()) {
      String unqualifiedSubject = info.getSubject();
      QualifiedSubject qs = QualifiedSubject.createFromUnqualified(tenant(), unqualifiedSubject);
      String qualifiedSubject = qs.toQualifiedSubject();
      RegisterSchemaRequest schema = info.getSchema();
      if (schema == null) {
        continue;
      }
      boolean normalize = Boolean.TRUE.equals(info.getNormalize());

      List<SchemaKey> previousSchemas = new ArrayList<>();
      getAllVersions(qualifiedSubject, LookupFilter.DEFAULT).forEachRemaining(previousSchemas::add);

      List<String> errorLogs = isCompatible(qualifiedSubject,
          toSchemaWithTags(qualifiedSubject, schema), previousSchemas, normalize);
      if (!errorLogs.isEmpty()) {
        log.warn("Rejected association schema registration for subject '{}': {}",
            qualifiedSubject, errorLogs);
        throw new IncompatibleSchemaException(errorLogs.toString());
      }
    }

    if (dryRun) {
      return new AssociationResponse(
          request.getResourceName(),
          request.getResourceNamespace(),
          request.getResourceId(),
          request.getResourceType(),
          Collections.emptyList()
      );
    }

    Map<String, Schema> registeredSchemas = new HashMap<>();
    for (AssociationCreateOrUpdateInfo info : request.getAssociations()) {
      String associationType = info.getAssociationType();
      String unqualifiedSubject = info.getSubject();
      QualifiedSubject qs = QualifiedSubject.createFromUnqualified(tenant(), unqualifiedSubject);
      String qualifiedSubject = qs.toQualifiedSubject();
      RegisterSchemaRequest schema = info.getSchema();
      if (schema == null) {
        continue;
      }
      Mode subjectMode = getModeInScope(qualifiedSubject);
      if (subjectMode == Mode.IMPORT) {
        continue;
      }
      boolean normalize = Boolean.TRUE.equals(info.getNormalize());
      // Register through the request overload so that schemaTagsToAdd/schemaTagsToRemove and
      // propagateSchemaTags on the request are honored, as they are for a plain registration.
      Schema registeredSchema = register(qualifiedSubject, schema, normalize);
      registeredSchemas.put(associationType, registeredSchema);
    }

    List<AssociationValue> associationValues =
        AssociationValue.fromAssociationCreateOrUpdateRequest(
            tenant(), request, associations, assocTypesToSkip);
    for (AssociationValue associationValue : associationValues) {
      putAssociation(associationValue);
    }
    return Association.toAssociationResponse(
        request.getResourceName(), request.getResourceNamespace(),
        request.getResourceId(), request.getResourceType(),
        associationValues.stream()
            .map(AssociationValue::toAssociationEntity)
            .collect(Collectors.toList()),
        registeredSchemas);
  }

  /**
   * Keeps only the associations belonging to the most-recently-updated resource, so that
   * entries from several resources sharing a name and namespace are never treated as one.
   */
  private static List<Association> mostRecentlyUpdatedResource(List<Association> associations) {
    if (associations.isEmpty()) {
      return associations;
    }
    // Timestamps alone do not order these: two resources can be written within the same
    // millisecond, and the list arrives sorted by name/type, which would let the winner depend
    // on association type. Fall through to the creation time and then the id so the choice is
    // always defined.
    Comparator<Association> byRecency = Comparator
        .comparing(Association::getUpdateTimestamp, Comparator.nullsFirst(Long::compareTo))
        .thenComparing(Association::getCreateTimestamp, Comparator.nullsFirst(Long::compareTo))
        .thenComparing(Association::getResourceId, Comparator.nullsFirst(String::compareTo));
    String resourceId = associations.stream()
        .max(byRecency)
        .map(Association::getResourceId)
        .orElse(null);
    return associations.stream()
        .filter(a -> Objects.equals(a.getResourceId(), resourceId))
        .collect(Collectors.toList());
  }

  /**
   * Rejects a request that would leave a resource holding more than one lifecycle: a topic is
   * either topic-owned (STRONG) or shared (WEAK) across all of its association types.
   *
   * <p>Each type is judged by the lifecycle it would end up with — from the request where it
   * supplies one, otherwise from the stored association — so converting every type at once is
   * allowed, while converting only one of several is not.
   */
  private void checkUniformLifecycle(AssociationCreateOrUpdateRequest request)
      throws SchemaRegistryException {
    Map<String, LifecyclePolicy> lifecycleByType = currentLifecyclesByType(
        request.getResourceId(), request.getResourceName(),
        request.getResourceNamespace(), request.getResourceType());
    for (AssociationCreateOrUpdateInfo info : request.getAssociations()) {
      LifecyclePolicy lifecycle = info.getLifecycle() != null
          ? info.getLifecycle()
          : lifecycleByType.get(info.getAssociationType());
      if (lifecycle != null) {
        lifecycleByType.put(info.getAssociationType(), lifecycle);
      }
    }
    if (new HashSet<>(lifecycleByType.values()).size() > 1) {
      String detail = lifecycleByType.entrySet().stream()
          .map(e -> e.getKey() + "=" + e.getValue())
          .collect(Collectors.joining(", "));
      // The conflict can come from stored associations the caller never sent, so record which
      // resource it was and what the combined state looked like.
      log.warn("Rejecting association request for resource '{}' in namespace '{}': "
              + "mixed lifecycles {}",
          request.getResourceName(), request.getResourceNamespace(), detail);
      throw new IllegalPropertyException(
          "lifecycle", "all associations for a resource must have the same lifecycle, but got "
              + detail);
    }
  }

  /**
   * Returns the stored lifecycle of every association type on a resource. At the validate phase
   * the caller may not yet have a resourceId, so the resource is matched by (name, namespace)
   * instead — narrowed to a single resource, since several can share a name and namespace.
   */
  private Map<String, LifecyclePolicy> currentLifecyclesByType(
      String resourceId, String resourceName, String resourceNamespace, String resourceType)
      throws SchemaRegistryException {
    List<Association> existing;
    if (resourceId != null) {
      existing = getAssociationsByResourceId(
          resourceId, resourceType, Collections.emptyList(), null);
    } else {
      existing = mostRecentlyUpdatedResource(getAssociationsByResourceName(
          resourceName, resourceNamespace, resourceType, Collections.emptyList(), null));
    }
    Map<String, LifecyclePolicy> lifecycleByType = new LinkedHashMap<>();
    for (Association association : existing) {
      lifecycleByType.put(association.getAssociationType(), association.getLifecycle());
    }
    return lifecycleByType;
  }

  protected void checkDeleteAssociation(
      Association oldAssociation, boolean cascadeLifecycle)
      throws SchemaRegistryException {
    String unqualifiedSubject = oldAssociation.getSubject();
    QualifiedSubject qs = QualifiedSubject.createFromUnqualified(tenant(), unqualifiedSubject);
    String qualifiedSubject = qs.toQualifiedSubject();
    if (isReadOnlyMode(qualifiedSubject)) {
      throw new OperationNotPermittedException("Subject " + qs.getSubject() + " in context "
          + qs.getContext() + " is in read-only mode");
    }

    if (!cascadeLifecycle && oldAssociation.isFrozen()) {
      throw new AssociationFrozenException(
          oldAssociation.getAssociationType(), oldAssociation.getSubject());
    }
  }

  public void deleteAssociations(
      String resourceId, String resourceType, List<String> associationTypes,
      boolean cascadeLifecycle, boolean dryRun)
      throws SchemaRegistryException {
    List<Association> associations = validateDeleteAssociations(
        resourceId, resourceType, associationTypes, cascadeLifecycle);
    if (dryRun) {
      return;
    }
    for (Association association : associations) {
      deleteAssociationEntry(association);
      String qualifiedSubject = subjectToCascadeDelete(association, cascadeLifecycle);
      if (qualifiedSubject != null) {
        cascadeDeleteSubject(qualifiedSubject);
      }
    }
  }

  /**
   * Returns the associations to delete for a resource, after checking that every one of them
   * can be deleted. Shared by the synchronous and asynchronous delete paths.
   */
  protected List<Association> validateDeleteAssociations(
      String resourceId, String resourceType, List<String> associationTypes,
      boolean cascadeLifecycle)
      throws SchemaRegistryException {
    List<Association> associations = getAssociationsByResourceId(resourceId,
        resourceType, associationTypes, null);
    for (Association association : associations) {
      checkDeleteAssociation(association, cascadeLifecycle);
    }
    return associations;
  }

  /**
   * Deletes the associations for a resource and leaves any cascaded subject deletes to run in
   * the background. It is never called for a dry run. The caller holds the tenant's store lock:
   * {@code lockForAssociation(context, false)} from {@code mutateAssociations}, or the
   * subclass's own delete lock. Each queued delete takes {@link #lockForAssociation(String)} for
   * its subject's tenant-qualified context, the form {@code mutateAssociations} locks with, so a
   * subclass whose lock covers the tenant makes a queued delete wait for the request that queued
   * it. A subclass whose {@code isLeader()} stays false reports every queued delete as not run.
   */
  protected void deleteAssociationsAndQueueCascade(
      String resourceId, String resourceType, List<String> associationTypes,
      boolean cascadeLifecycle)
      throws SchemaRegistryException {
    List<Association> associations = validateDeleteAssociations(
        resourceId, resourceType, associationTypes, cascadeLifecycle);
    List<String> queued = new ArrayList<>();
    // Queue each subject as soon as its association is deleted, as the synchronous path
    // cascades each one in turn, so a failed write leaves no deleted association unqueued
    for (Association association : associations) {
      String qualifiedSubject = subjectToCascadeDelete(association, cascadeLifecycle);
      deleteAssociationEntry(association);
      if (qualifiedSubject != null) {
        enqueueCascadeDelete(qualifiedSubject, resourceId);
        queued.add(qualifiedSubject);
      }
    }
    if (!queued.isEmpty()) {
      log.info("Queued {} cascaded subject deletes for resource {}: {}",
          queued.size(), resourceId, queued);
    }
  }

  private void enqueueCascadeDelete(String qualifiedSubject, String resourceId) {
    String tenant = tenant();
    CascadeDeleteTask delete = new CascadeDeleteTask(qualifiedSubject, resourceId);
    pendingCascadeDeletes.add(delete);
    boolean queued = cascadeDeleteExecutor.submit(
        lockForAssociation(QualifiedSubject.qualifiedContextFor(tenant, qualifiedSubject)), () -> {
        try {
          // If close() already reported this delete as not run, it must not also run
          if (delete.state.compareAndSet(CascadeDeleteTask.QUEUED, CascadeDeleteTask.RUNNING)) {
            withRequestContext(tenant, () -> runCascadeDelete(delete));
          }
        } finally {
          // Once done, close() can no longer report this delete as still running
          delete.state.compareAndSet(CascadeDeleteTask.RUNNING, CascadeDeleteTask.DONE);
          pendingCascadeDeletes.remove(delete);
        }
      });
    if (!queued) {
      pendingCascadeDeletes.remove(delete);
      if (delete.state.compareAndSet(CascadeDeleteTask.QUEUED, CascadeDeleteTask.REPORTED)) {
        recordCascadeNotDeleted(qualifiedSubject, resourceId, "schema registry is shutting down");
      }
    }
  }

  /**
   * Returns whether any queued cascaded subject delete has not finished yet. Lets tests wait
   * for background deletes to complete before checking that a subject was kept.
   */
  @VisibleForTesting
  public boolean hasPendingCascadeDeletes() {
    return !pendingCascadeDeletes.isEmpty();
  }

  /**
   * A queued cascaded subject delete. The task, the enqueue rejection path and close() race to
   * move it out of its current state, and only the one that wins reports it, so each delete is
   * reported as failed at most once and never runs after it was reported.
   */
  private static final class CascadeDeleteTask {
    static final int QUEUED = 0;
    static final int RUNNING = 1;
    static final int REPORTED = 2;
    static final int DONE = 3;

    final String subject;
    final String resourceId;
    final AtomicInteger state = new AtomicInteger(QUEUED);

    CascadeDeleteTask(String subject, String resourceId) {
      this.subject = subject;
      this.resourceId = resourceId;
    }

    /**
     * Claims the right to report this running delete as failed, so that close() does not also
     * report it.
     */
    boolean claimFailure() {
      return state.compareAndSet(RUNNING, REPORTED);
    }
  }

  private void recordCascadeNotDeleted(String qualifiedSubject, String resourceId,
      String reason) {
    metricsContainer.getAssociationDeleteAsyncCascadeFailure().record();
    log.error("Cascaded delete of subject {} for resource {} did not run since {}; the subject "
        + "was not deleted", qualifiedSubject, resourceId, reason);
  }

  /**
   * Runs a background task with the request's context restored on the current thread.
   * Subclasses can override this to restore additional per-request state.
   */
  protected void withRequestContext(String tenant, Runnable task) {
    setTenant(tenant);
    try {
      task.run();
    } finally {
      setTenant(null);
    }
  }

  @VisibleForTesting
  void runCascadeDelete(String qualifiedSubject, String resourceId) {
    CascadeDeleteTask delete = new CascadeDeleteTask(qualifiedSubject, resourceId);
    delete.state.set(CascadeDeleteTask.RUNNING);
    runCascadeDelete(delete);
  }

  // Each failure is reported only if close() has not already reported this delete
  private void runCascadeDelete(CascadeDeleteTask delete) {
    String qualifiedSubject = delete.subject;
    String resourceId = delete.resourceId;
    Lock lock = lockForAssociation(
        QualifiedSubject.qualifiedContextFor(tenant(), qualifiedSubject));
    try {
      // Interruptible so that shutdown can stop a task still waiting behind a store lock
      lock.lockInterruptibly();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      if (delete.claimFailure()) {
        recordCascadeNotDeleted(qualifiedSubject, resourceId,
            "it was interrupted while waiting for the subject lock");
      }
      return;
    }
    try {
      if (!isLeader()) {
        if (delete.claimFailure()) {
          recordCascadeNotDeleted(qualifiedSubject, resourceId,
              "this instance is no longer the leader");
        }
        return;
      }
      if (getModeInScope(qualifiedSubject) == Mode.IMPORT) {
        log.warn("Skipping cascaded delete of subject {} for resource {} since it is now in "
            + "IMPORT mode", qualifiedSubject, resourceId);
        return;
      }
      if (!getAllVersions(qualifiedSubject, LookupFilter.INCLUDE_DELETED).hasNext()) {
        log.debug("Skipping cascaded delete of subject {} for resource {} since it no longer "
            + "exists", qualifiedSubject, resourceId);
        return;
      }
      cascadeDeleteSubject(qualifiedSubject);
      log.info("Completed cascaded delete of subject {} for resource {}",
          qualifiedSubject, resourceId);
    } catch (AssociationForSubjectExistsException e) {
      log.warn("Skipping cascaded delete of subject {} for resource {} since it has been "
          + "re-associated", qualifiedSubject, resourceId);
    } catch (Exception e) {
      // Includes a delete interrupted by shutdown, which is reported here rather than by close()
      if (delete.claimFailure()) {
        metricsContainer.getAssociationDeleteAsyncCascadeFailure().record();
        log.error("Cascaded delete of subject {} for resource {} failed; it may be soft-deleted "
            + "but not hard-deleted", qualifiedSubject, resourceId, e);
      }
    } finally {
      lock.unlock();
    }
  }

  /**
   * Waits for queued cascaded deletes to finish, then reports each one that did not. Subclasses
   * must call this first in close(), while they can still write to the store.
   */
  protected void closeCascadeDeletes() {
    cascadeDeleteExecutor.close(CASCADE_DELETE_SHUTDOWN_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    // Report each delete that did not finish. A running delete is only reported if it outlived
    // the wait for termination, since otherwise it has already reported its own failure.
    boolean terminated = cascadeDeleteExecutor.isTerminated();
    for (CascadeDeleteTask delete : pendingCascadeDeletes) {
      if (delete.state.compareAndSet(CascadeDeleteTask.QUEUED, CascadeDeleteTask.REPORTED)) {
        recordCascadeNotDeleted(delete.subject, delete.resourceId,
            "schema registry shut down before it started");
      } else if (!terminated
          && delete.state.compareAndSet(CascadeDeleteTask.RUNNING, CascadeDeleteTask.REPORTED)) {
        recordCascadeNotDeleted(delete.subject, delete.resourceId,
            "it was still running when schema registry shut down");
      }
    }
    pendingCascadeDeletes.clear();
  }

  /**
   * Returns the qualified subject that should be deleted along with the given association,
   * or null if the subject should be kept.
   */
  protected String subjectToCascadeDelete(Association association, boolean cascadeLifecycle)
      throws SchemaRegistryException {
    if (!cascadeLifecycle || association.getLifecycle() != LifecyclePolicy.STRONG) {
      return null;
    }
    String unqualifiedSubject = association.getSubject();
    QualifiedSubject qs = QualifiedSubject.createFromUnqualified(tenant(), unqualifiedSubject);
    String qualifiedSubject = qs.toQualifiedSubject();
    if (getModeInScope(qualifiedSubject) == Mode.IMPORT) {
      return null;
    }
    return qualifiedSubject;
  }

  protected void cascadeDeleteSubject(String qualifiedSubject)
      throws SchemaRegistryException {
    deleteSubject(qualifiedSubject, false);
    deleteSubject(qualifiedSubject, true);
  }

  private void collectSchemas(AssociationResponse response, Map<String, Schema> schemas) {
    if (response != null && response.getAssociations() != null) {
      for (AssociationInfo info : response.getAssociations()) {
        if (info.getSchema() != null) {
          schemas.put(info.getAssociationType(), info.getSchema());
        }
      }
    }
  }

  public AssociationBatchResponse batchGetAssociations(
      boolean includeSchemas, AssociationBatchGetRequest request)
      throws SchemaRegistryException {
    List<List<Association>> limitLookups = checkAssociationBatchGetLimits(request);
    metricsContainer.getAssociationBatchGetBatchSize().record(request.getRequests().size());
    Map<String, Schema> latestBySubject = new HashMap<>();
    List<AssociationGetRequest> queries = request.getRequests();
    List<AssociationResult> results = new ArrayList<>(queries.size());
    for (int i = 0; i < queries.size(); i++) {
      AssociationGetRequest query = queries.get(i);
      try {
        query.validate();
        String resourceType = resourceTypeOrDefault(query.getResourceType());
        String resourceName = query.getResourceName();
        String resourceNamespace = query.getResourceNamespace();
        String resourceId = query.getResourceId();
        List<Association> associations = lookupFor(limitLookups, i, query);
        if (!associations.isEmpty()) {
          Association first = associations.get(0);
          if (resourceName == null) {
            resourceName = first.getResourceName();
          }
          if (resourceNamespace == null) {
            resourceNamespace = first.getResourceNamespace();
          }
          if (resourceId == null) {
            resourceId = first.getResourceId();
          }
        }
        Map<String, Schema> schemas = includeSchemas
            ? latestSchemas(associations, latestBySubject)
            : Collections.emptyMap();
        results.add(new AssociationResult(null,
            Association.toAssociationResponse(
                resourceName, resourceNamespace,
                resourceId, resourceType,
                associations, schemas)));
      } catch (Exception e) {
        ErrorMessage errMsg = new ErrorMessage(
            RestServerErrorException.DEFAULT_ERROR_CODE,
            "Error while getting associations: " + e.getMessage());
        results.add(new AssociationResult(errMsg, null));
      }
    }
    recordAssociationBatchMetrics(results,
        metricsContainer.getAssociationBatchGetSuccess(),
        metricsContainer.getAssociationBatchGetFailure());
    return new AssociationBatchResponse(results);
  }

  private List<Association> lookupFor(List<List<Association>> limitLookups, int index,
      AssociationGetRequest query) throws SchemaRegistryException {
    List<Association> found = index < limitLookups.size() ? limitLookups.get(index) : null;
    return found != null ? found : getAssociationsForQuery(query);
  }

  // One latest-version read per subject per batch; a subject with no latest version is
  // remembered too.
  private Map<String, Schema> latestSchemas(List<Association> associations,
      Map<String, Schema> latestBySubject) throws SchemaRegistryException {
    Map<String, Schema> schemas = new HashMap<>();
    for (Association association : associations) {
      String qualifiedSubject = QualifiedSubject.createFromUnqualified(
          tenant(), association.getSubject()).toQualifiedSubject();
      if (!latestBySubject.containsKey(qualifiedSubject)) {
        latestBySubject.put(qualifiedSubject, getLatestVersion(qualifiedSubject));
      }
      Schema schema = latestBySubject.get(qualifiedSubject);
      if (schema != null) {
        schemas.put(association.getAssociationType(), schema);
      }
    }
    return schemas;
  }

  private static String resourceTypeOrDefault(String resourceType) {
    return resourceType == null || resourceType.isEmpty()
        ? AssociationOpRequest.TOPIC_RESOURCE_TYPE
        : resourceType;
  }

  private List<Association> getAssociationsForQuery(AssociationGetRequest query)
      throws SchemaRegistryException {
    String resourceType = resourceTypeOrDefault(query.getResourceType());
    List<String> associationTypes = query.getAssociationTypes() != null
        ? query.getAssociationTypes()
        : Collections.emptyList();
    String resourceId = query.getResourceId();
    if (resourceId != null && !resourceId.isEmpty()) {
      return getAssociationsByResourceId(
          resourceId, resourceType, associationTypes, query.getLifecycle());
    }
    return getAssociationsByResourceName(
        query.getResourceName(), query.getResourceNamespace(),
        resourceType, associationTypes, query.getLifecycle());
  }

  /**
   * Enforces the batchGet limits and returns, by entry position, the lookups it made, so that
   * {@link #batchGetAssociations} doesn't repeat them. An entry it didn't look up (a null or
   * invalid entry) is null in the list. With limits off it looks nothing up and returns an empty
   * list.
   */
  List<List<Association>> checkAssociationBatchGetLimits(AssociationBatchGetRequest request)
      throws SchemaRegistryException {
    if (!config().associationBatchGetLimitsEnabled()) {
      return Collections.emptyList();
    }
    long requestPayloadBytes = jsonPayloadSize(request);
    long maxBatchBytes = config().maxAssociationGetBatchPayloadBytes();
    if (requestPayloadBytes > maxBatchBytes) {
      throw new AssociationBatchLimitExceededException(String.format(
          "Associations batchGet request has a payload size of %d bytes, exceeding the"
              + " configured maximum of %d bytes per batch", requestPayloadBytes, maxBatchBytes));
    }

    // Only associations that exist count, and the lookups stop as soon as the limit is passed.
    int maxNum = config().maxAssociationNumPerGetBatch();
    int numAssociations = 0;
    List<List<Association>> lookups = new ArrayList<>(request.getRequests().size());
    for (AssociationGetRequest query : request.getRequests()) {
      List<Association> found = lookUpIfValid(query);
      lookups.add(found);
      if (found == null) {
        continue;
      }
      numAssociations += found.size();
      if (numAssociations > maxNum) {
        throw new AssociationBatchLimitExceededException(String.format(
            "Associations batchGet request retrieves at least %d associations, exceeding the"
                + " configured maximum of %d associations per batch", numAssociations, maxNum));
      }
    }
    return lookups;
  }

  // Invalid entries look nothing up; the main loop reports them as per-entry errors.
  private List<Association> lookUpIfValid(AssociationGetRequest query)
      throws SchemaRegistryException {
    if (query == null) {
      return null;
    }
    try {
      query.validate();
    } catch (IllegalPropertyException e) {
      return null;
    }
    return getAssociationsForQuery(query);
  }

  private void recordAssociationBatchMetrics(
      List<AssociationResult> results,
      SchemaRegistryMetric successMetric,
      SchemaRegistryMetric failureMetric) {
    for (AssociationResult result : results) {
      if (result.getError() != null) {
        failureMetric.record();
      } else {
        successMetric.record();
      }
    }
  }

  public AssociationBatchResponse mutateAssociations(
      String context, boolean dryRun, AssociationBatchRequest request)
      throws SchemaRegistryException {
    checkAssociationBatchMutateLimits(dryRun, request);
    List<AssociationResult> results = new ArrayList<>();
    for (AssociationOpRequest req : request.getRequests()) {
      if (req.getError() != null) {
        results.add(new AssociationResult(req.getError(), null));
        continue;
      }
      Lock lock = lockForAssociation(context, dryRun);
      lock.lock();
      try {
        req.validate(dryRun);
        Map<String, Schema> schemas = new HashMap<>();
        List<? extends AssociationOp> ops = req.getAssociations();
        // A run of adjacent create-or-update ops is applied as one request rather than one at
        // a time. Validation there sees every association type in the run at once, so a batch
        // can convert them together, and nothing is written until all of them have passed.
        int index = 0;
        while (index < ops.size()) {
          AssociationOp op = ops.get(index);
          if (!(op instanceof AssociationCreateOrUpdateOp)) {
            if (op instanceof AssociationDeleteOp) {
              AssociationDeleteOp deleteOp = (AssociationDeleteOp) op;
              // An async delete still deletes the association entries here, but leaves its
              // cascaded subject deletes to run in the background
              if (Boolean.TRUE.equals(deleteOp.getAsync()) && !dryRun) {
                deleteAssociationsAndQueueCascade(
                    req.getResourceId(),
                    req.getResourceType(),
                    Collections.singletonList(deleteOp.getAssociationType()),
                    Boolean.TRUE.equals(deleteOp.getCascadeLifecycle())
                );
              } else {
                deleteAssociations(
                    req.getResourceId(),
                    req.getResourceType(),
                    Collections.singletonList(deleteOp.getAssociationType()),
                    Boolean.TRUE.equals(deleteOp.getCascadeLifecycle()), dryRun
                );
              }
              metricsContainer.getAssociationBatchMutateDelete().record();
            }
            index++;
            continue;
          }
          List<AssociationCreateOrUpdateOp> run = new ArrayList<>();
          run.add((AssociationCreateOrUpdateOp) op);
          int end = index + 1;
          while (end < ops.size()
              && ops.get(end).getType() == op.getType()
              && ops.get(end) instanceof AssociationCreateOrUpdateOp) {
            run.add((AssociationCreateOrUpdateOp) ops.get(end));
            end++;
          }
          if (log.isDebugEnabled()) {
            log.debug("Applying {} {} op(s) as one request for resource '{}'",
                run.size(), op.getType(), req.getResourceName());
          }
          if (op.getType() == OpType.CREATE) {
            if (run.size() == 1) {
              metricsContainer.getAssociationBatchMutateCreateSingle().record();
            } else {
              metricsContainer.getAssociationBatchMutateCreateMulti().record();
            }
            metricsContainer.getAssociationBatchMutateCreateBatchSize().record(run.size());
          } else {
            metricsContainer.getAssociationBatchMutateUpsert().record();
          }
          AssociationResponse response = createOrUpdateAssociation(context, dryRun,
              new AssociationCreateOrUpdateRequest(req, run),
              op.getType() == OpType.CREATE);
          collectSchemas(response, schemas);
          index = end;
        }
        List<Association> associations = null;
        if (!dryRun) {
          associations = getAssociationsByResourceId(
              req.getResourceId(), req.getResourceType(), Collections.emptyList(), null);
        }
        results.add(new AssociationResult(null,
            Association.toAssociationResponse(
                req.getResourceName(), req.getResourceNamespace(),
                req.getResourceId(), req.getResourceType(),
                associations, schemas)));
      } catch (IllegalPropertyException e) {
        ErrorMessage errMsg = new ErrorMessage(
            INVALID_ASSOCIATION_ERROR_CODE,
            String.format(INVALID_ASSOCIATION_MESSAGE_FORMAT, e.getPropertyName(), e.getDetail()));
        results.add(new AssociationResult(errMsg, null));
      } catch (AssociationForResourceExistsException e) {
        ErrorMessage errMsg = new ErrorMessage(
            ASSOCIATION_FOR_RESOURCE_EXISTS_ERROR_CODE,
            String.format(ASSOCIATION_FOR_RESOURCE_EXISTS_MESSAGE_FORMAT,
                e.getAssociationType(), e.getResource()));
        results.add(new AssociationResult(errMsg, null));
      } catch (AssociationForSubjectExistsException e) {
        ErrorMessage errMsg = new ErrorMessage(
            ASSOCIATION_FOR_SUBJECT_EXISTS_ERROR_CODE,
            String.format(ASSOCIATION_FOR_SUBJECT_EXISTS_MESSAGE_FORMAT, e.getMessage()));
        results.add(new AssociationResult(errMsg, null));
      } catch (AssociationFrozenException e) {
        ErrorMessage errMsg = new ErrorMessage(
            ASSOCIATION_FROZEN_ERROR_CODE,
            String.format(ASSOCIATION_FROZEN_MESSAGE_FORMAT,
                e.getAssociationType(), e.getSubject()));
        results.add(new AssociationResult(errMsg, null));
      } catch (NoActiveSubjectVersionExistsException e) {
        ErrorMessage errMsg = new ErrorMessage(
            NO_ACTIVE_SUBJECT_VERSION_EXISTS_ERROR_CODE,
            String.format(NO_ACTIVE_SUBJECT_VERSION_EXISTS_MESSAGE_FORMAT,
                e.getMessage()));
        results.add(new AssociationResult(errMsg, null));
      } catch (StrongAssociationForSubjectExistsException e) {
        ErrorMessage errMsg = new ErrorMessage(
            STRONG_ASSOCIATION_FOR_SUBJECT_EXISTS_ERROR_CODE,
            String.format(STRONG_ASSOCIATION_FOR_SUBJECT_EXISTS_MESSAGE_FORMAT, e.getMessage()));
        results.add(new AssociationResult(errMsg, null));
      } catch (ReferenceExistsException e) {
        ErrorMessage errMsg = new ErrorMessage(
            REFERENCE_EXISTS_ERROR_CODE,
            String.format(REFERENCE_EXISTS_MESSAGE_FORMAT, e.getMessage()));
        results.add(new AssociationResult(errMsg, null));
      } catch (TooManyAssociationsException e) {
        // TODO maxKeys
        //throw Errors.tooManyAssociationsException(schemaRegistry.config().maxKeys());
      } catch (InvalidSchemaException e) {
        ErrorMessage errMsg = new ErrorMessage(
            INVALID_ASSOCIATION_ERROR_CODE,
            e.getMessage());
        results.add(new AssociationResult(errMsg, null));
      } catch (SchemaTooLargeException e) {
        ErrorMessage errMsg = new ErrorMessage(
            SCHEMA_TOO_LARGE_ERROR_CODE,
            e.getMessage());
        results.add(new AssociationResult(errMsg, null));
      } catch (IncompatibleSchemaException e) {
        ErrorMessage errMsg = new ErrorMessage(
            INCOMPATIBLE_SCHEMA_ERROR_CODE,
            e.getMessage());
        results.add(new AssociationResult(errMsg, null));
      } catch (OperationNotPermittedException e) {
        ErrorMessage errMsg = new ErrorMessage(OPERATION_NOT_PERMITTED_ERROR_CODE, e.getMessage());
        results.add(new AssociationResult(errMsg, null));
      } catch (RestConstraintViolationException e) {
        // A REST exception, as a hook override may throw, keeps its own error code
        ErrorMessage errMsg = new ErrorMessage(e.getErrorCode(), e.getMessage());
        results.add(new AssociationResult(errMsg, null));
      } catch (RestException e) {
        ErrorMessage errMsg = new ErrorMessage(e.getErrorCode(), e.getMessage());
        results.add(new AssociationResult(errMsg, null));
      } catch (Exception e) {
        ErrorMessage errMsg = new ErrorMessage(
            RestServerErrorException.DEFAULT_ERROR_CODE,
            "Error while creating association: " + e.getMessage());
        results.add(new AssociationResult(errMsg, null));
      } finally {
        lock.unlock();
      }
    }
    recordAssociationBatchMetrics(results,
        metricsContainer.getAssociationBatchMutateSuccess(),
        metricsContainer.getAssociationBatchMutateFailure());
    return new AssociationBatchResponse(results);
  }

  void checkAssociationBatchMutateLimits(boolean dryRun, AssociationBatchRequest request)
      throws SchemaRegistryException {
    if (!config().associationBatchMutateLimitsEnabled()) {
      return;
    }
    long requestPayloadBytes = jsonPayloadSize(request);
    long maxBatchBytes = config().maxAssociationMutateBatchPayloadBytes();
    if (requestPayloadBytes > maxBatchBytes) {
      throw new AssociationBatchLimitExceededException(String.format(
          "Associations batchMutate request has a payload size of %d bytes, exceeding the"
              + " configured maximum of %d bytes per batch", requestPayloadBytes, maxBatchBytes));
    }

    // Invalid entries are not counted; the main loop reports them as per-entry errors.
    List<AssociationOpRequest> validRequests = new ArrayList<>();
    for (AssociationOpRequest req : request.getRequests()) {
      if (req.getError() != null) {
        continue;
      }
      try {
        req.validate(dryRun);
      } catch (RuntimeException e) {
        continue;
      }
      validRequests.add(req);
    }

    // CREATE and UPSERT counts need no cache lookups, so they are checked before any DELETE is
    // looked up.
    checkMutateOpCount(
        validRequests, OpType.CREATE, config().maxAssociationNumCreatePerMutateBatch());
    checkMutateOpCount(
        validRequests, OpType.UPSERT, config().maxAssociationNumUpsertPerMutateBatch());

    // Only DELETEs of associations that exist count, and the lookups stop as soon as the limit
    // is passed.
    int maxDeletes = config().maxAssociationNumDeletePerMutateBatch();
    int numDeletes = 0;
    for (AssociationOpRequest req : validRequests) {
      for (AssociationOp op : req.getAssociations()) {
        if (!(op instanceof AssociationDeleteOp)) {
          continue;
        }
        numDeletes += getAssociationsByResourceId(
            req.getResourceId(), req.getResourceType(),
            Collections.singletonList(((AssociationDeleteOp) op).getAssociationType()),
            null).size();
        if (numDeletes > maxDeletes) {
          throw new AssociationBatchLimitExceededException(String.format(
              "Associations batchMutate request has at least %d DELETE operations on existing"
                  + " associations, exceeding the configured maximum of %d DELETE operations"
                  + " per batch", numDeletes, maxDeletes));
        }
      }
    }
  }

  private static void checkMutateOpCount(
      List<AssociationOpRequest> requests, OpType opType, int maxOps)
      throws AssociationBatchLimitExceededException {
    int numOps = 0;
    for (AssociationOpRequest req : requests) {
      for (AssociationOp op : req.getAssociations()) {
        if (op.getType() == opType) {
          numOps++;
        }
      }
    }
    if (numOps > maxOps) {
      throw new AssociationBatchLimitExceededException(String.format(
          "Associations batchMutate request has %d %s operations, exceeding the configured"
              + " maximum of %d %s operations per batch", numOps, opType, maxOps, opType));
    }
  }

  private static long jsonPayloadSize(Object obj) {
    try {
      return JacksonMapper.INSTANCE.writeValueAsBytes(obj).length;
    } catch (JsonProcessingException e) {
      throw new IllegalStateException(
          "Unexpected error measuring payload size of an already-deserialized object", e);
    }
  }

  // --------------- Association query methods ---------------

  public Association getAssociationByGuid(String guid)
      throws SchemaRegistryException {
    try {
      AssociationValue associationValue = lookupCache.associationByGuid(guid);
      return associationValue != null ? associationValue.toAssociationEntity() : null;
    } catch (StoreException e) {
      throw new SchemaRegistryStoreException("Error while getting association for guid '"
          + guid + "' in the backend store", e);
    }
  }

  public List<Association> getAssociationsBySubject(
      String subject, String resourceType, List<String> associationTypes,
      LifecyclePolicy lifecycle) throws SchemaRegistryException {
    List<Association> associations = new ArrayList<>();
    if (subject == null) {
      return associations;
    }
    try (CloseableIterator<AssociationValue> iter = lookupCache.associationsBySubject(subject)) {
      while (iter.hasNext()) {
        AssociationValue value = iter.next();
        if ((resourceType == null || value.getResourceType().equals(resourceType))
            && (associationTypes == null || associationTypes.isEmpty()
            || associationTypes.contains(value.getAssociationType()))
            && (lifecycle == null || value.getLifecycle().toLifecyclePolicy() == lifecycle)) {
          associations.add(value.toAssociationEntity());
        }
      }
    } catch (StoreException e) {
      throw new SchemaRegistryStoreException("Error while getting associations for subject '"
          + subject + "' in the backend store", e);
    }
    Collections.sort(associations);
    return associations;
  }

  public List<Association> getAssociationsByResourceId(
      String resourceId, String resourceType, List<String> associationTypes,
      LifecyclePolicy lifecycle) throws SchemaRegistryException {
    List<Association> associations = new ArrayList<>();
    if (resourceId == null) {
      return associations;
    }
    try (CloseableIterator<AssociationValue> iter =
        lookupCache.associationsByResourceId(resourceId)) {
      while (iter.hasNext()) {
        AssociationValue value = iter.next();
        if ((resourceType == null || value.getResourceType().equals(resourceType))
            && (associationTypes == null || associationTypes.isEmpty()
            || associationTypes.contains(value.getAssociationType()))
            && (lifecycle == null || value.getLifecycle().toLifecyclePolicy() == lifecycle)) {
          associations.add(value.toAssociationEntity());
        }
      }
    } catch (StoreException e) {
      throw new SchemaRegistryStoreException("Error while getting associations for resource id '"
          + resourceId + "' in the backend store", e);
    }
    Collections.sort(associations);
    return associations;
  }

  public List<Association> getAssociationsByResourceName(
      String resourceName, String resourceNamespace,
      String resourceType, List<String> associationTypes, LifecyclePolicy lifecycle)
      throws SchemaRegistryException {
    List<Association> associations = new ArrayList<>();
    if (resourceName == null) {
      return associations;
    }
    try (CloseableIterator<SchemaRegistryValue> iter =
        listAssociationValuesByResourceName(resourceName, resourceNamespace, resourceType)) {
      while (iter.hasNext()) {
        AssociationValue value = (AssociationValue) iter.next();
        if ((associationTypes == null || associationTypes.isEmpty()
            || associationTypes.contains(value.getAssociationType()))
            && (lifecycle == null || value.getLifecycle().toLifecyclePolicy() == lifecycle)) {
          associations.add(value.toAssociationEntity());
        }
      }
    } catch (StoreException e) {
      throw new SchemaRegistryStoreException(
          "Error while retrieving associations from the backend store", e);
    }
    Collections.sort(associations);
    return associations;
  }

  public List<Association> getAssociationsByResourceNamespace(
          String resourceNamespace,
          String resourceType, List<String> associationTypes, LifecyclePolicy lifecycle)
          throws SchemaRegistryException {
    List<Association> associations = new ArrayList<>();
    if (resourceNamespace == null) {
      return associations;
    }
    try (CloseableIterator<SchemaRegistryValue> iter =
        listAssociationValuesByResourceNamespace(resourceNamespace, resourceType)) {
      while (iter.hasNext()) {
        AssociationValue value = (AssociationValue) iter.next();
        if ((associationTypes == null || associationTypes.isEmpty()
                || associationTypes.contains(value.getAssociationType()))
                && (lifecycle == null || value.getLifecycle().toLifecyclePolicy() == lifecycle)
                && (resourceNamespace.equals(RESOURCE_WILDCARD)
                || value.getResourceNamespace().equals(resourceNamespace))) {
          associations.add(value.toAssociationEntity());
        }
      }
    } catch (StoreException e) {
      throw new SchemaRegistryStoreException(
              "Error while retrieving associations from the backend store", e);
    }
    Collections.sort(associations);
    return associations;
  }

  /**
   * Internal class representing a raw schema with parsing options.
   */
  protected static class RawSchema {
    private final Schema schema;
    private final boolean validateAsNew;
    private final boolean normalize;

    public RawSchema(Schema schema, boolean validateAsNew, boolean normalize) {
      this.schema = schema;
      this.validateAsNew = validateAsNew;
      this.normalize = normalize;
    }

    public Schema getSchema() {
      return schema;
    }

    public boolean isValidateAsnew() {
      return validateAsNew;
    }

    public boolean isNormalize() {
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
      RawSchema that = (RawSchema) o;
      return validateAsNew == that.validateAsNew
          && normalize == that.normalize
          && Objects.equals(schema, that.schema);
    }

    @Override
    public int hashCode() {
      return Objects.hash(schema, validateAsNew, normalize);
    }

    @Override
    public String toString() {
      return "RawSchema{"
          + "schema=" + schema
          + ", isNew=" + validateAsNew
          + ", normalize=" + normalize
          + '}';
    }
  }

  public static class SchemeAndPort {
    public int port;
    public String scheme;

    public SchemeAndPort(String scheme, int port) {
      this.port = port;
      this.scheme = scheme;
    }
  }
}
