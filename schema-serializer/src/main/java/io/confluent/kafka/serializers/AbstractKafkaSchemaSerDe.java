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

package io.confluent.kafka.serializers;

import static io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig.RULE_ACTIONS;
import static io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig.RULE_EXECUTORS;
import static io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig.VALIDATION_RULES_EXECUTOR_CLASS;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.databind.ObjectWriter;
import com.fasterxml.jackson.dataformat.csv.CsvGenerator;
import com.fasterxml.jackson.dataformat.csv.CsvMapper;
import com.fasterxml.jackson.dataformat.csv.CsvParser;
import com.fasterxml.jackson.dataformat.csv.CsvSchema;
import com.google.common.base.Ticker;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.ImmutableList;
import io.confluent.kafka.schemaregistry.rules.RuleResult;
import io.confluent.kafka.schemaregistry.client.SchemaMetadata;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClientConfig;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClientFactory;
import io.confluent.kafka.schemaregistry.client.rest.entities.ExecutionEnvironment;
import io.confluent.kafka.schemaregistry.client.rest.entities.Rule;
import io.confluent.kafka.schemaregistry.client.rest.entities.RuleMode;
import io.confluent.kafka.schemaregistry.rules.ValidationRuleExecutor;
import io.confluent.kafka.schemaregistry.rules.RulePhase;
import io.confluent.kafka.schemaregistry.rules.ValidationRuleError;
import io.confluent.kafka.schemaregistry.client.rest.entities.Schema;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.RegisterSchemaResponse;
import io.confluent.kafka.schemaregistry.rules.DlqAction;
import io.confluent.kafka.schemaregistry.rules.ErrorAction;
import io.confluent.kafka.schemaregistry.rules.NoneAction;
import io.confluent.kafka.schemaregistry.rules.RuleAction;
import io.confluent.kafka.schemaregistry.rules.RuleConditionException;
import io.confluent.kafka.schemaregistry.rules.RuleContext;
import io.confluent.kafka.schemaregistry.rules.RuleException;
import io.confluent.kafka.schemaregistry.rules.RuleExecutor;
import io.confluent.kafka.schemaregistry.rules.RuleBase;
import io.confluent.kafka.serializers.metrics.RuleMetrics;
import io.confluent.kafka.serializers.schema.id.DualSchemaIdDeserializer;
import io.confluent.kafka.serializers.schema.id.SchemaIdDeserializer;
import io.confluent.kafka.serializers.schema.id.SchemaIdSerializer;
import io.confluent.kafka.serializers.schema.id.PrefixSchemaIdSerializer;
import io.confluent.kafka.serializers.schema.id.SchemaId;
import io.confluent.kafka.serializers.subject.AssociatedNameStrategy;
import java.io.Closeable;
import java.nio.charset.StandardCharsets;
import java.util.AbstractMap;
import java.util.AbstractMap.SimpleEntry;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Objects;

import io.confluent.kafka.schemaregistry.utils.QualifiedSubject;
import io.confluent.kafka.serializers.context.NullContextNameStrategy;
import io.confluent.kafka.serializers.context.strategy.ContextNameStrategy;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.avro.generic.GenericContainer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.ClusterResource;
import org.apache.kafka.common.ClusterResourceListener;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.DisconnectException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.ThrottlingQuotaExceededException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.metrics.Monitorable;
import org.apache.kafka.common.metrics.PluginMetrics;
import org.apache.kafka.common.utils.Utils;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.SchemaProvider;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.serializers.provenance.strategy.ProvenanceStrategy;
import io.confluent.kafka.serializers.subject.strategy.SubjectNameStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Common fields and helper methods for both the serializer and the deserializer.
 */
public abstract class AbstractKafkaSchemaSerDe
    implements ClusterResourceListener, Closeable, Monitorable {

  private static final Logger log = LoggerFactory.getLogger(AbstractKafkaSchemaSerDe.class);

  protected static final int DEFAULT_CACHE_CAPACITY = 1000;

  protected AbstractKafkaSchemaSerDeConfig config;
  protected Map<String, Object> configOriginals;
  protected SchemaRegistryClient schemaRegistry;
  protected Ticker ticker = Ticker.systemTicker();
  protected ContextNameStrategy contextNameStrategy = new NullContextNameStrategy();
  protected SubjectNameStrategy keySubjectNameStrategy = new AssociatedNameStrategy();
  protected SchemaIdSerializer keySchemaIdSerializer = new PrefixSchemaIdSerializer();
  protected SchemaIdDeserializer keySchemaIdDeserializer = new DualSchemaIdDeserializer();
  protected SubjectNameStrategy valueSubjectNameStrategy = new AssociatedNameStrategy();
  protected SchemaIdSerializer valueSchemaIdSerializer = new PrefixSchemaIdSerializer();
  protected SchemaIdDeserializer valueSchemaIdDeserializer = new DualSchemaIdDeserializer();
  protected Cache<SubjectSchema, ExtendedSchema> latestVersions;
  protected Cache<String, ExtendedSchema> latestWithMetadata;
  protected boolean useSchemaReflection;
  protected boolean useLatestVersion;
  // Whether deserializers read by provenance.
  protected boolean provenanceEnabled;
  // Whether, reading by provenance, Schema Registry decides which subjects do.
  protected boolean provenanceFromRegistry;
  protected int provenanceCacheSize;
  protected ProvenanceStrategy provenanceStrategy;
  private static final String LOGICAL_TYPE_CLASS =
      "io.confluent.kafka.schemaregistry.type.logical.LogicalType";
  protected int provenanceCacheTtlSec;
  protected Map<String, String> metadata;
  protected ExecutionEnvironment executionEnv;
  protected boolean enableRuleServiceLoader;
  protected Map<String, Map<String, RuleBase>> ruleExecutors;
  protected Map<String, Map<String, RuleBase>> ruleActions;
  protected boolean isKey;

  private volatile ValidationRuleExecutor validationRuleExecutor;
  private volatile boolean validationRulesFailFast;

  private Map<Rule, String> onSuccessActions;
  private Map<Rule, String> onFailureActions;
  private Map<Rule, Boolean> disabledFlags;

  private volatile PluginMetrics pluginMetrics;
  private volatile RuleMetrics ruleMetrics;
  // Default to false until configureClientProperties resolves the
  // rule.metrics.enable config. This guarantees that if withPluginMetrics
  // arrives before configure (a permitted ordering per the comment below),
  // we don't eagerly construct RuleMetrics with the field default and then
  // ignore a later configure-time disable. maybeBuildRuleMetrics() converges
  // both code paths.
  private volatile boolean ruleMetricsEnabled = false;

  private static final ErrorAction ERROR_ACTION = new ErrorAction();
  private static final NoneAction NONE_ACTION = new NoneAction();

  private static final String ON_SUCCESS = "onSuccess";
  private static final String ON_FAILURE = "onFailure";
  private static final String DISABLED = "disabled";

  private static final String PARAM = ".param.";

  // Track the key for use when deserializing/serializing the value, such as for a DLQ.
  // We take advantage of the fact the value serde is called after the key serde.
  private static final ThreadLocal<Object> key = new ThreadLocal<>();

  public static Object key() {
    return key.get();
  }

  public static void setKey(Object obj) {
    key.set(obj);
  }

  public static void clearKey() {
    key.remove();
  }

  protected Ticker ticker(SchemaRegistryClient client) {
    return client != null ? client.ticker() : Ticker.systemTicker();
  }

  @SuppressWarnings("unchecked")
  protected void configureClientProperties(
      AbstractKafkaSchemaSerDeConfig config,
      SchemaProvider provider) {
    this.config = config;
    this.configOriginals = config.originals();
    if (schemaRegistry == null) {
      List<String> urls = config.getSchemaRegistryUrls();
      int maxSchemaObject = config.getMaxSchemasPerSubject();
      Map<String, Object> originals = config.originalsWithPrefix("");
      schemaRegistry = SchemaRegistryClientFactory.newClient(
          urls,
          maxSchemaObject,
          Collections.singletonList(provider),
          originals,
          config.requestHeaders()
      );
    }

    contextNameStrategy = config.contextNameStrategy();
    keySubjectNameStrategy = config.keySubjectNameStrategy();
    keySubjectNameStrategy.setSchemaRegistryClient(schemaRegistry);
    keySchemaIdSerializer = config.keySchemaIdSerializer();
    keySchemaIdDeserializer = config.keySchemaIdDeserializer();
    valueSubjectNameStrategy = config.valueSubjectNameStrategy();
    valueSubjectNameStrategy.setSchemaRegistryClient(schemaRegistry);
    valueSchemaIdSerializer = config.valueSchemaIdSerializer();
    valueSchemaIdDeserializer = config.valueSchemaIdDeserializer();
    useSchemaReflection = config.useSchemaReflection();
    useLatestVersion = config.useLatestVersion();
    // Only a deserializer reads by provenance: a serializer sharing its config ignores it.
    provenanceEnabled = readsByProvenance() && config.isProvenanceEnabled();
    provenanceFromRegistry = provenanceEnabled && config.isProvenanceFromRegistry();
    if (provenanceEnabled) {
      requireLogicalTypes();
    }
    provenanceCacheSize = config.getProvenanceCacheSize();
    provenanceCacheTtlSec = config.getProvenanceCacheTtl();
    closeQuietly(provenanceStrategy, "provenance strategy");
    provenanceStrategy = provenanceEnabled ? config.provenanceStrategy() : null;
    validationRulesFailFast = config.getValidationRulesFailFast();
    int latestCacheSize = config.getLatestCacheSize();
    int latestCacheTtl = config.getLatestCacheTtl();
    CacheBuilder<Object, Object> latestVersionsBuilder = CacheBuilder.newBuilder()
        .maximumSize(latestCacheSize)
        .ticker(ticker);
    if (latestCacheTtl >= 0) {
      latestVersionsBuilder = latestVersionsBuilder.expireAfterWrite(
          latestCacheTtl, TimeUnit.SECONDS);
    }
    latestVersions = latestVersionsBuilder.build();
    CacheBuilder<Object, Object> latestWithMetadataBuilder = CacheBuilder.newBuilder()
        .maximumSize(latestCacheSize)
        .ticker(ticker);
    if (latestCacheTtl >= 0) {
      latestWithMetadataBuilder = latestWithMetadataBuilder.expireAfterWrite(
          latestCacheTtl, TimeUnit.SECONDS);
    }
    latestWithMetadata = latestWithMetadataBuilder.build();
    if (config.getLatestWithMetadataSpec() != null) {
      MapPropertyParser parser = new MapPropertyParser();
      metadata = parser.parse(config.getLatestWithMetadataSpec());
    }
    executionEnv = config.getExecutionEnvironment();
    enableRuleServiceLoader = config.enableRuleServiceLoader();
    ruleMetricsEnabled = config.enableRuleMetrics();
    maybeBuildRuleMetrics();
    ruleExecutors = initRuleObjects(
        config, RULE_EXECUTORS, RuleExecutor.class, enableRuleServiceLoader);
    ruleActions = initRuleObjects(
        config, RULE_ACTIONS, RuleAction.class, enableRuleServiceLoader);
    onSuccessActions = new ConcurrentHashMap<>();
    onFailureActions = new ConcurrentHashMap<>();
    disabledFlags = new ConcurrentHashMap<>();
    // If withPluginMetrics fired before configure, propagate the handle
    // to the executors/actions we just created.
    propagateMetricsToRuleObjects();
  }

  @Override
  public synchronized void withPluginMetrics(PluginMetrics metrics) {
    if (this.pluginMetrics != null) {
      return;
    }
    this.pluginMetrics = metrics;
    maybeBuildRuleMetrics();
    // If configure already ran, executors/actions are already built;
    // hand them the metrics handle now. If configure hasn't run yet,
    // configureClientProperties will call propagate at the end.
    propagateMetricsToRuleObjects();
  }

  private void maybeBuildRuleMetrics() {
    // Single chokepoint called from both configureClientProperties and
    // withPluginMetrics, which can fire in either order. Build RuleMetrics
    // only when both prerequisites are satisfied: configure has resolved
    // the rule.metrics.enable flag to true, and the host has handed us a
    // PluginMetrics. The field-level default of ruleMetricsEnabled is
    // false so that a withPluginMetrics arriving before configure cannot
    // race ahead with the field default and ignore a later disable.
    if (ruleMetrics == null && pluginMetrics != null && ruleMetricsEnabled) {
      ruleMetrics = new RuleMetrics(pluginMetrics);
    }
  }

  private void propagateMetricsToRuleObjects() {
    if (!ruleMetricsEnabled) {
      return;
    }
    PluginMetrics pm = pluginMetrics;
    if (pm == null) {
      return;
    }
    propagateTo(ruleExecutors, pm);
    propagateTo(ruleActions, pm);
  }

  private static void propagateTo(
      Map<String, Map<String, RuleBase>> objects, PluginMetrics pm) {
    if (objects == null) {
      return;
    }
    for (Map<String, RuleBase> byName : objects.values()) {
      for (RuleBase obj : byName.values()) {
        obj.withPluginMetrics(pm);
      }
    }
  }

  protected void postOp(Object payload) {
    if (isKey) {
      setKey(payload);
    } else {
      clearKey();
    }
  }

  private Map<String, Map<String, RuleBase>> initRuleObjects(
      AbstractKafkaSchemaSerDeConfig config, String configName,
      Class<? extends RuleBase> cls, boolean enableRuleServiceLoader) {
    List<String> names = config.getList(configName);
    Map<String, Map<String, RuleBase>> ruleObjects = names.stream()
        .flatMap(n -> initRuleObject(n, config, configName)
            .map(r -> new AbstractMap.SimpleEntry<>(n, r)))
        .collect(Collectors.groupingBy(e -> e.getValue().type(),
            Collectors.toMap(SimpleEntry::getKey, e -> {
              log.info("Registering rule object {} for {}: {}",
                  e.getKey(),
                  e.getValue().type(),
                  e.getValue().getClass().getName()
              );
              return e.getValue();
            }, (e1, e2) -> e1, LinkedHashMap::new)));
    if (enableRuleServiceLoader) {
      try {
        addRuleObjectsFromServiceLoader(ruleObjects, config, configName, cls,
            Thread.currentThread().getContextClassLoader());
      } catch (ServiceConfigurationError e) {
        // Try using the class loader of the given class
        addRuleObjectsFromServiceLoader(ruleObjects, config, configName, cls, cls.getClassLoader());
      }
    }
    return ruleObjects;
  }

  private Stream<RuleBase> initRuleObject(
      String name, AbstractKafkaSchemaSerDeConfig config, String configName) {
    String propertyName = configName + "." + name + ".class";
    Object propertyValue = configOriginals.get(propertyName);
    if (propertyValue == null) {
      return Stream.empty();
    }
    try {
      RuleBase ruleObject = propertyValue instanceof Class
          ? Utils.newInstance((Class<?>) propertyValue, RuleBase.class)
          : Utils.newInstance(propertyValue.toString(), RuleBase.class);
      configureRuleObject(ruleObject, name, config, configName);
      return Stream.of(ruleObject);
    } catch (ClassNotFoundException e) {
      log.error("Could not load rule object class {}", name, e);
      throw new ConfigException("Could not load rule object class " + name);
    }
  }

  private void addRuleObjectsFromServiceLoader(
      Map<String, Map<String, RuleBase>> ruleObjects,
      AbstractKafkaSchemaSerDeConfig config, String configName, Class<? extends RuleBase> cls,
      ClassLoader classLoader) {
    ServiceLoader<? extends RuleBase> serviceLoader = ServiceLoader.load(cls, classLoader);

    String name = RuleBase.DEFAULT_NAME;
    for (RuleBase ruleObject : serviceLoader) {
      configureRuleObject(ruleObject, name, config, configName);
      Map<String, RuleBase> rules = ruleObjects.computeIfAbsent(
          ruleObject.type(), k -> new LinkedHashMap<>());
      rules.put(name, ruleObject);
    }
  }

  private void configureRuleObject(
      RuleBase ruleObject, String name, AbstractKafkaSchemaSerDeConfig config, String configName) {
    Map<String, Object> params = new HashMap<>();
    if (ruleObject.addOriginalConfigs()) {
      params.putAll(configOriginals);
      // Don't propagate serializers
      params.remove(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG);
      params.remove(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG);
    } else {
      // copy props prefixed with "schema.registry."
      params.putAll(config.originalsWithPrefix(SchemaRegistryClientConfig.CLIENT_NAMESPACE, false));
    }
    // Add default params
    String prefix = configName + "." + RuleBase.DEFAULT_NAME + PARAM;
    params.putAll(config.originalsWithPrefix(prefix));
    // Add rule type specific params
    prefix = configName + "._" + ruleObject.type() + "_" + PARAM;
    params.putAll(config.originalsWithPrefix(prefix));
    // Add named params
    prefix = configName + "." + name + PARAM;
    params.putAll(config.originalsWithPrefix(prefix));
    ruleObject.setSchemaRegistryClient(schemaRegistry);
    ruleObject.configure(params);
  }

  public SchemaRegistryClient getSchemaRegistryClient() {
    return schemaRegistry;
  }

  // Visible for testing
  public Map<String, Map<String, RuleBase>> getRuleExecutors() {
    return ruleExecutors;
  }

  private RuleExecutor getRuleExecutor(RuleContext ctx) {
    return (RuleExecutor) getRuleObject(ctx, ruleExecutors, ctx.rule().getType());
  }

  // Visible for testing
  public Map<String, Map<String, RuleBase>> getRuleActions() {
    return ruleActions;
  }

  private RuleAction getRuleAction(RuleContext ctx, String actionName) {
    if (actionName.equals(ErrorAction.TYPE)) {
      return ERROR_ACTION;
    } else if (actionName.equals(NoneAction.TYPE)) {
      return NONE_ACTION;
    } else {
      return (RuleAction) getRuleObject(ctx, ruleActions, actionName);
    }
  }

  private RuleBase getRuleObject(
      RuleContext ctx, Map<String, Map<String, RuleBase>> ruleBases, String type) {
    Rule rule = ctx.rule();
    Map<String, RuleBase> ruleObjects = ruleBases.get(type.toUpperCase(Locale.ROOT));
    if (ruleObjects != null && !ruleObjects.isEmpty()) {
      // First try rule name qualified with subject
      RuleBase ruleObject = ruleObjects.get(ctx.subject() + ":" + rule.getName());
      if (ruleObject != null) {
        return ruleObject;
      }
      // Next try rule name
      ruleObject = ruleObjects.get(rule.getName());
      if (ruleObject != null) {
        return ruleObject;
      }
      // Finally try any rule object registered for the given rule type.
      // This is to allow multiple rules to use the same rule object.
      return ruleObjects.entrySet().iterator().next().getValue();
    }
    return null;
  }

  public boolean isKey() {
    return isKey;
  }

  protected Map<SubjectSchema, ExtendedSchema> latestVersionsCache() {
    return latestVersions != null ? latestVersions.asMap() : new HashMap<>();
  }

  protected Map<String, ExtendedSchema> latestWithMetadataCache() {
    return latestWithMetadata != null ? latestWithMetadata.asMap() : new HashMap<>();
  }

  protected ExtendedSchema getLatestWithMetadata(String subject)
      throws IOException, RestClientException {
    if (metadata == null || metadata.isEmpty()) {
      return null;
    }
    ExtendedSchema extendedSchema = latestWithMetadata.getIfPresent(subject);
    if (extendedSchema == null) {
      SchemaMetadata schemaMetadata = schemaRegistry.getLatestWithMetadata(subject, metadata, true);
      ParsedSchema schema =
          schemaRegistry.parseSchemaOrElseThrow(
              new io.confluent.kafka.schemaregistry.client.rest.entities.Schema(
                  subjectOf(schemaMetadata, subject), schemaMetadata));
      schema = schema.copy(schemaMetadata.getVersion());
      extendedSchema = new ExtendedSchema(
          schemaMetadata.getId(), schemaMetadata.getVersion(),
          schemaMetadata.getGuid(), schema
      );
      latestWithMetadata.put(subject, extendedSchema);
    }
    return extendedSchema;
  }

  private ParsedSchema getSchemaMetadata(String subject, int version)
      throws IOException, RestClientException {
    SchemaMetadata schemaMetadata = schemaRegistry.getSchemaMetadata(subject, version, true);
    ParsedSchema schema =
        schemaRegistry.parseSchemaOrElseThrow(
            new io.confluent.kafka.schemaregistry.client.rest.entities.Schema(
                subjectOf(schemaMetadata, subject), schemaMetadata));
    return schema.copy(schemaMetadata.getVersion());
  }

  protected List<Migration> getMigrations(
      String subject, ParsedSchema writerSchema, ParsedSchema readerSchema)
      throws IOException, RestClientException {
    RuleMode migrationMode = null;
    ParsedSchema first;
    ParsedSchema last;
    List<Migration> migrations = new ArrayList<>();
    if (writerSchema.version() < readerSchema.version()) {
      migrationMode = RuleMode.UPGRADE;
      first = writerSchema;
      last = readerSchema;
    } else if (writerSchema.version() > readerSchema.version()) {
      migrationMode = RuleMode.DOWNGRADE;
      first = readerSchema;
      last = writerSchema;
    } else {
      return migrations;
    }

    List<ParsedSchema> versions = getSchemasBetween(subject, first, last);
    ParsedSchema previous = null;
    for (int i = 0; i < versions.size(); i++) {
      ParsedSchema current = versions.get(i);
      if (i == 0) {
        // skip the first version
        previous = current;
        continue;
      }
      if (current.ruleSet() != null
          && current.ruleSet().hasRules(RulePhase.MIGRATION, migrationMode)) {
        Migration m;
        if (migrationMode == RuleMode.UPGRADE) {
          m = new Migration(migrationMode, previous, current);
        } else {
          m = new Migration(migrationMode, current, previous);
        }
        migrations.add(m);
      }
      previous = current;
    }
    if (migrationMode == RuleMode.DOWNGRADE) {
      Collections.reverse(migrations);
    }
    return migrations;
  }

  private List<ParsedSchema> getSchemasBetween(
      String subject, ParsedSchema first, ParsedSchema last)
      throws IOException, RestClientException {
    if (last.version() - first.version() <= 1) {
      return ImmutableList.of(first, last);
    }
    int version1 = first.version();
    int version2 = last.version();
    List<ParsedSchema> schemas = new ArrayList<>();
    schemas.add(first);
    for (int i = version1 + 1; i < version2; i++) {
      schemas.add(getSchemaMetadata(subject, i));
    }
    schemas.add(last);
    return schemas;
  }

  /**
   * Get the subject name for the given topic and value type.
   */
  protected String getSubjectName(String topic, boolean isKey, Object value, ParsedSchema schema) {
    SubjectNameStrategy subjectNameStrategy = subjectNameStrategy(isKey);
    String subject = subjectNameStrategy.subjectName(topic, isKey, schema);
    return getContextName(topic, subject);
  }

  protected String getContextName(String topic) {
    return getContextName(topic, null);
  }

  // Visible for testing
  protected String getContextName(String topic, String subject) {
    String contextName = contextNameStrategy.contextName(topic);
    if (contextName != null) {
      contextName = QualifiedSubject.normalizeContext(contextName);
      return subject != null ? contextName + subject : contextName;
    } else {
      return subject;
    }
  }

  protected boolean strategyUsesSchema(boolean isKey) {
    SubjectNameStrategy subjectNameStrategy = subjectNameStrategy(isKey);
    return subjectNameStrategy.usesSchema();
  }

  private SubjectNameStrategy subjectNameStrategy(boolean isKey) {
    return isKey ? keySubjectNameStrategy : valueSubjectNameStrategy;
  }

  protected SchemaIdSerializer schemaIdSerializer(boolean isKey) {
    return isKey ? keySchemaIdSerializer : valueSchemaIdSerializer;
  }

  protected SchemaIdDeserializer schemaIdDeserializer(boolean isKey) {
    return isKey ? keySchemaIdDeserializer : valueSchemaIdDeserializer;
  }

  /**
   * Get the subject name used by the old Encoder interface, which relies only on the value type
   * rather than the topic.
   */
  protected String getOldSubjectName(Object value) {
    if (value instanceof GenericContainer) {
      return ((GenericContainer) value).getSchema().getName() + "-value";
    } else {
      throw new SerializationException("Primitive types are not supported yet");
    }
  }

  @Deprecated
  public int register(String subject, org.apache.avro.Schema schema)
      throws IOException, RestClientException {
    return schemaRegistry.register(subject, schema);
  }

  public int register(String subject, ParsedSchema schema) throws IOException, RestClientException {
    return schemaRegistry.register(subject, schema);
  }

  public int register(String subject, ParsedSchema schema, boolean normalize)
      throws IOException, RestClientException {
    return schemaRegistry.register(subject, schema, normalize);
  }

  protected Schema registerWithResponse(String subject, ParsedSchema schema,
      boolean normalize, boolean propagateSchemaTags)
      throws IOException, RestClientException {
    RegisterSchemaResponse response =
        schemaRegistry.registerWithResponse(subject, schema, normalize, propagateSchemaTags);
    return new Schema(subject, response);
  }

  @Deprecated
  public org.apache.avro.Schema getById(int id) throws IOException, RestClientException {
    return schemaRegistry.getById(id);
  }

  public ParsedSchema getSchemaById(int id) throws IOException, RestClientException {
    return schemaRegistry.getSchemaById(id);
  }

  @Deprecated
  public org.apache.avro.Schema getBySubjectAndId(String subject, int id)
      throws IOException, RestClientException {
    return schemaRegistry.getBySubjectAndId(subject, id);
  }

  public ParsedSchema getSchemaBySubjectAndId(String subject, int id)
      throws IOException, RestClientException {
    return schemaRegistry.getSchemaBySubjectAndId(subject, id);
  }

  public Schema getSchemaEntityBySubjectAndId(String subject, int id)
      throws IOException, RestClientException {
    return schemaRegistry.getSchemaEntityBySubjectAndId(subject, id);
  }

  /**
   * The subject a version found under the given one belongs to: an alias's target, whose context
   * its references are read in, or the given subject if the registry does not say.
   */
  private static String subjectOf(SchemaMetadata schemaMetadata, String subject) {
    return schemaMetadata.getSubject() != null ? schemaMetadata.getSubject() : subject;
  }

  protected ParsedSchema getSchemaBySchemaId(String subject, SchemaId schemaId)
      throws IOException, RestClientException {
    if (schemaId.getId() != null) {
      return schemaRegistry.getSchemaBySubjectAndId(subject, schemaId.getId());
    } else if (schemaId.getGuid() != null) {
      return schemaRegistry.getSchemaBySubjectAndGuid(
          subject, schemaId.getGuid().toString(), null);
    } else {
      throw new SerializationException("Could not deserialize schema ID");
    }
  }

  @Deprecated
  protected ParsedSchema lookupSchemaBySubjectAndId(
      String subject, int id, ParsedSchema schema, boolean idCompatStrict)
      throws IOException, RestClientException {
    ParsedSchema lookupSchema = getSchemaBySubjectAndId(subject, id);
    if (idCompatStrict && !lookupSchema.isBackwardCompatible(schema).isEmpty()) {
      throw new IOException("Incompatible schema of type '" + lookupSchema.schemaType()
          + "'. Set id.compatibility.strict=false to disable this check");
    }
    return lookupSchema;
  }

  protected Schema lookupSchemaEntityBySubjectAndId(
      String subject, int id, ParsedSchema schema, boolean idCompatStrict)
      throws IOException, RestClientException {
    Schema lookupSchema = getSchemaEntityBySubjectAndId(subject, id);
    ParsedSchema lookupParsedSchema = schemaRegistry.parseSchemaOrElseThrow(lookupSchema);
    if (idCompatStrict && !lookupParsedSchema.isBackwardCompatible(schema).isEmpty()) {
      throw new IOException("Incompatible schema of type '" + lookupParsedSchema.schemaType()
          + "'. Set id.compatibility.strict=false to disable this check");
    }
    return lookupSchema;
  }

  protected ParsedSchema lookupSchemaByGuid(
      String guid, ParsedSchema schema, boolean idCompatStrict)
      throws IOException, RestClientException {
    return lookupSchemaByGuid(null, guid, schema, idCompatStrict);
  }

  /**
   * As {@link #lookupSchemaByGuid(String, ParsedSchema, boolean)}, read as of the subject, in
   * whose context the schema's references resolve.
   */
  protected ParsedSchema lookupSchemaByGuid(
      String subject, String guid, ParsedSchema schema, boolean idCompatStrict)
      throws IOException, RestClientException {
    ParsedSchema lookupSchema = schemaRegistry.getSchemaBySubjectAndGuid(subject, guid, null);
    if (idCompatStrict && !lookupSchema.isBackwardCompatible(schema).isEmpty()) {
      throw new IOException("Incompatible schema of type '" + lookupSchema.schemaType()
          + "'. Set id.compatibility.strict=false to disable this check");
    }
    return lookupSchema;
  }

  protected ExtendedSchema lookupLatestVersion(
      String subject, ParsedSchema schema, boolean latestCompatStrict)
      throws IOException, RestClientException {
    return lookupLatestVersion(
        schemaRegistry, subject, schema, latestVersionsCache(), latestCompatStrict);
  }

  protected static ExtendedSchema lookupLatestVersion(
      SchemaRegistryClient schemaRegistry,
      String subject,
      ParsedSchema schema,
      Map<SubjectSchema, ExtendedSchema> cache,
      boolean latestCompatStrict)
      throws IOException, RestClientException {
    SubjectSchema ss = new SubjectSchema(subject, schema);
    ExtendedSchema extendedSchema = null;
    if (cache != null) {
      extendedSchema = cache.get(ss);
    }
    if (extendedSchema == null) {
      SchemaMetadata schemaMetadata = schemaRegistry.getLatestSchemaMetadata(subject);
      ParsedSchema latestVersion =
          schemaRegistry.parseSchemaOrElseThrow(
              new io.confluent.kafka.schemaregistry.client.rest.entities.Schema(
                  subjectOf(schemaMetadata, subject), schemaMetadata));
      latestVersion = latestVersion.copy(schemaMetadata.getVersion());
      // Sanity check by testing latest is backward compatibility with schema
      // Don't test for forward compatibility so unions can be handled properly
      if (latestCompatStrict) {
        List<String> errorMessages = latestVersion.isBackwardCompatible(schema);
        if (!errorMessages.isEmpty()) {
          String baseMsg = "Incompatible schema of type '" + schemaMetadata.getSchemaType()
                  + "'. Set latest.compatibility.strict=false to disable this check.";
          log.error(baseMsg + " Error messages: " + String.join(",", errorMessages));
          throw new IOException(baseMsg + " See log file for more details.");
        }
      }
      extendedSchema = new ExtendedSchema(
          schemaMetadata.getId(), schemaMetadata.getVersion(),
          schemaMetadata.getGuid(), latestVersion
      );
      if (cache != null) {
        cache.put(ss, extendedSchema);
      }
    }
    return extendedSchema;
  }

  protected Object executeMigrations(
      List<Migration> migrations, String subject, String topic,
      Headers headers, Object message) throws IOException {
    for (int i = 0; i < migrations.size(); i++) {
      Migration m = migrations.get(i);
      if (i == 0) {
        // Migrations use JsonNode for both input and output
        message = m.getSource().toJson(message);
      }
      message = executeRules(
          subject, topic, headers, message, RulePhase.MIGRATION, m.getRuleMode(),
          m.getSource(), m.getTarget(), message
      );
    }
    return message;
  }

  protected Object executeRules(
      String subject, String topic, Headers headers,
      RuleMode ruleMode, ParsedSchema source, ParsedSchema target, Object message) {
    return executeRules(subject, topic, headers, message, ruleMode, source, target, message);
  }

  protected Object executeRules(
      String subject, String topic, Headers headers, Object original,
      RuleMode ruleMode, ParsedSchema source, ParsedSchema target, Object message) {
    return executeRules(
        subject, topic, headers, original, RulePhase.DOMAIN, ruleMode, source, target, message);
  }

  protected Object executeRules(
      String subject, String topic, Headers headers, Object original,
      RulePhase rulePhase, RuleMode ruleMode,
      ParsedSchema source, ParsedSchema target, Object message) {
    return executeRules(subject, topic, headers, original, rulePhase, ruleMode,
        source, target, message, null);
  }

  protected Object executeRules(
      String subject, String topic, Headers headers, Object original,
      RulePhase rulePhase, RuleMode ruleMode,
      ParsedSchema source, ParsedSchema target, Object message,
      List<RuleResult> ruleResults) {
    if (message == null || target == null) {
      return message;
    }
    ExecutionEnvironment enabledEnv = null;
    List<Rule> rules = Collections.emptyList();
    if (ruleMode == RuleMode.UPGRADE) {
      if (target.ruleSet() != null) {
        enabledEnv = target.ruleSet().getEnableAt();
        rules = target.ruleSet().getMigrationRules();
      }
    } else if (ruleMode == RuleMode.DOWNGRADE) {
      if (source.ruleSet() != null) {
        enabledEnv = source.ruleSet().getEnableAt();
        rules = new ArrayList<>(source.ruleSet().getMigrationRules());
        // Execute downgrade rules in reverse order for symmetry
        Collections.reverse(rules);
      }
    } else {
      if (target.ruleSet() != null) {
        enabledEnv = target.ruleSet().getEnableAt();
        rules = rulePhase == RulePhase.ENCODING
            ? target.ruleSet().getEncodingRules()
            : target.ruleSet().getDomainRules();
        if (ruleMode == RuleMode.READ) {
          rules = new ArrayList<>(rules);
          // Execute read rules in reverse order for symmetry
          Collections.reverse(rules);
        }
      }
    }
    RuleMetrics rm = ruleMetrics;
    for (int i = 0; i < rules.size(); i++) {
      Rule rule = rules.get(i);
      RuleContext ctx = new RuleContext(configOriginals, enabledEnv, source, target,
          subject, topic, headers,
          isKey ? original : key(),
          isKey ? null : original,
          isKey, ruleMode, rule, i, rules,
          ruleResults != null);
      if (skipRule(ctx, rule, headers)) {
        if (rm != null) {
          rm.recordSkipped(rule, ruleMode, subject);
        }
        appendRuleResult(ruleResults, rule, RuleResult.Result.SKIPPED, null, ctx);
        continue;
      }
      if (rule.getMode() == RuleMode.WRITEREAD) {
        if (ruleMode != RuleMode.READ && ruleMode != RuleMode.WRITE) {
          if (rm != null) {
            rm.recordSkipped(rule, ruleMode, subject);
          }
          appendRuleResult(ruleResults, rule, RuleResult.Result.SKIPPED, null, ctx);
          continue;
        }
      } else if (rule.getMode() == RuleMode.UPDOWN) {
        if (ruleMode != RuleMode.UPGRADE && ruleMode != RuleMode.DOWNGRADE) {
          if (rm != null) {
            rm.recordSkipped(rule, ruleMode, subject);
          }
          appendRuleResult(ruleResults, rule, RuleResult.Result.SKIPPED, null, ctx);
          continue;
        }
      } else if (ruleMode != rule.getMode()) {
        if (rm != null) {
          rm.recordSkipped(rule, ruleMode, subject);
        }
        appendRuleResult(ruleResults, rule, RuleResult.Result.SKIPPED, null, ctx);
        continue;
      }
      RuleExecutor ruleExecutor = getRuleExecutor(ctx);
      if (ruleExecutor != null) {
        try {
          Object output = ruleExecutor.transform(ctx, message);
          switch (rule.getKind()) {
            case CONDITION:
              if (Boolean.FALSE.equals(output)) {
                throw new RuleConditionException(rule);
              }
              break;
            case TRANSFORM:
              message = output;
              break;
            default:
              throw new IllegalArgumentException("Unsupported rule kind " + rule.getKind());
          }
          boolean ruleSucceeded = message != null;
          runAction(ctx, ruleMode, rule,
              ruleSucceeded ? getOnSuccess(rule) : getOnFailure(rule),
              message, null, ruleSucceeded ? null : ErrorAction.TYPE,
              ruleSucceeded, ruleResults);
        } catch (RuleException e) {
          runAction(ctx, ruleMode, rule, getOnFailure(rule), message, e,
              ErrorAction.TYPE, false, ruleResults);
        }
      } else {
        runAction(ctx, ruleMode, rule, getOnFailure(rule), message,
            new RuleException(rule,
                "Could not find rule executor of type " + rule.getType()),
            ErrorAction.TYPE, false, ruleResults);
      }
    }
    return message;
  }

  private static void appendRuleResult(
      List<RuleResult> ruleResults,
      Rule rule,
      RuleResult.Result result,
      String errorMessage,
      RuleContext ctx) {
    if (ruleResults == null) {
      return;
    }
    Map<String, String> messageMetadata = ctx.messageMetadata().isEmpty()
        ? Collections.emptyMap()
        : Collections.unmodifiableMap(new LinkedHashMap<>(ctx.messageMetadata()));
    Map<String, Map<String, String>> fieldMetadata;
    if (ctx.fieldMetadata().isEmpty()) {
      fieldMetadata = Collections.emptyMap();
    } else {
      Map<String, Map<String, String>> copy = new LinkedHashMap<>();
      for (Map.Entry<String, Map<String, String>> e : ctx.fieldMetadata().entrySet()) {
        copy.put(e.getKey(), Collections.unmodifiableMap(new LinkedHashMap<>(e.getValue())));
      }
      fieldMetadata = Collections.unmodifiableMap(copy);
    }
    ruleResults.add(new RuleResult(
        rule, result, errorMessage, messageMetadata, fieldMetadata));
  }

  protected Object executeValidationRules(
      String subject, String topic, Headers headers,
      ParsedSchema schema, Object message) {
    if (message == null || schema == null) {
      return message;
    }
    List<ValidationRuleError> violations =
        schema.validateMessage(validationRuleExecutor(), message, validationRulesFailFast);
    if (violations != null && !violations.isEmpty()) {
      throw new SerializationException(buildMessage(violations));
    }
    return message;
  }

  private static String buildMessage(List<ValidationRuleError> violations) {
    if (violations == null || violations.isEmpty()) {
      return "Validation rule failed (no detail)";
    }
    StringBuilder sb = new StringBuilder();
    sb.append("Validation rule failed (")
        .append(violations.size())
        .append(violations.size() == 1 ? " violation):" : " violations):");
    for (ValidationRuleError v : violations) {
      sb.append("\n  - ").append(v);
    }
    return sb.toString();
  }

  /**
   * Lazy per-serializer {@link ValidationRuleExecutor} — instantiated reflectively on
   * first validation call from the class named by
   * {@link AbstractKafkaSchemaSerDeConfig#VALIDATION_RULES_EXECUTOR_CLASS}.
   * Deserializer-only flows (which never call {@link #executeValidationRules}) pay nothing.
   */
  private ValidationRuleExecutor validationRuleExecutor() {
    ValidationRuleExecutor v = validationRuleExecutor;
    if (v == null) {
      v = loadValidationRuleExecutor();
      validationRuleExecutor = v;
    }
    return v;
  }

  /**
   * Eagerly load and cache the validation rule executor — call from a format-specific
   * {@code configure()} when {@code validation.rules.execution} is not DISABLED so that
   * a missing dependency surfaces at serializer construction time rather than at the
   * first record. Idempotent.
   */
  protected void initValidationRuleExecutor() {
    if (validationRuleExecutor == null) {
      validationRuleExecutor = loadValidationRuleExecutor();
    }
  }

  private ValidationRuleExecutor loadValidationRuleExecutor() {
    String className = config != null
        ? config.getString(VALIDATION_RULES_EXECUTOR_CLASS)
        : AbstractKafkaSchemaSerDeConfig.VALIDATION_RULES_EXECUTOR_CLASS_DEFAULT;
    try {
      ValidationRuleExecutor instance =
          Utils.newInstance(className, ValidationRuleExecutor.class);
      log.info("Loaded validation rule executor: {}", className);
      return instance;
    } catch (ClassNotFoundException e) {
      throw new ConfigException(
          "Validation rule executor class '" + className + "' could not be loaded — "
              + "ensure kafka-schema-rules is on the classpath, or set "
              + VALIDATION_RULES_EXECUTOR_CLASS + " to a different implementation.");
    } catch (KafkaException e) {
      // Utils.newInstance wraps the real failure (NoSuchMethodException,
      // InvocationTargetException, etc.) as the KafkaException cause; surface it.
      Throwable cause = e.getCause() != null ? e.getCause() : e;
      throw new ConfigException(
          "Validation rule executor class '" + className + "' could not be instantiated: "
              + cause.getMessage());
    }
  }

  private String getOnSuccess(Rule rule) {
    return onSuccessActions.computeIfAbsent(rule, r -> {
      Object propertyValue = getRuleConfig(rule.getName(), ON_SUCCESS);
      if (propertyValue != null) {
        return propertyValue.toString();
      }
      propertyValue = getRuleConfig("_" + rule.getType() + "_", ON_SUCCESS);
      if (propertyValue != null) {
        return propertyValue.toString();
      }
      propertyValue = getRuleConfig(RuleBase.DEFAULT_NAME, ON_SUCCESS);
      if (propertyValue != null) {
        return propertyValue.toString();
      }
      return rule.getOnSuccess();
    });
  }

  private String getOnFailure(Rule rule) {
    return onFailureActions.computeIfAbsent(rule, r -> {
      Object propertyValue = getRuleConfig(rule.getName(), ON_FAILURE);
      if (propertyValue != null) {
        return propertyValue.toString();
      }
      propertyValue = getRuleConfig("_" + rule.getType() + "_", ON_FAILURE);
      if (propertyValue != null) {
        return propertyValue.toString();
      }
      propertyValue = getRuleConfig(RuleBase.DEFAULT_NAME, ON_FAILURE);
      if (propertyValue != null) {
        return propertyValue.toString();
      }
      return rule.getOnFailure();
    });
  }

  private boolean isDisabled(RuleContext ctx, Rule rule) {
    return disabledFlags.computeIfAbsent(rule, r -> {
      // 1. Check config overrides
      Object propertyValue = getRuleConfig(rule.getName(), DISABLED);
      if (propertyValue != null) {
        return Boolean.parseBoolean(propertyValue.toString());
      }
      propertyValue = getRuleConfig("_" + rule.getType() + "_", DISABLED);
      if (propertyValue != null) {
        return Boolean.parseBoolean(propertyValue.toString());
      }
      propertyValue = getRuleConfig(RuleBase.DEFAULT_NAME, DISABLED);
      if (propertyValue != null) {
        return Boolean.parseBoolean(propertyValue.toString());
      }

      // 2. Check ruleSet setting
      ExecutionEnvironment enabledEnv = ctx.enabledEnv();
      if (enabledEnv == null) {
        enabledEnv = ExecutionEnvironment.ALL;
      }
      if (enabledEnv == ExecutionEnvironment.NONE) {
        return true;
      }
      if (enabledEnv != ExecutionEnvironment.ALL && enabledEnv != this.executionEnv) {
        return true;
      }

      // 3. Check rule setting
      return rule.isDisabled();
    });
  }

  private Object getRuleConfig(String name, String suffix) {
    String propertyName = RULE_EXECUTORS + "." + name + "." + suffix;
    return configOriginals.get(propertyName);
  }

  private boolean skipRule(RuleContext ctx, Rule rule, Headers headers) {
    if (isDisabled(ctx, rule)) {
      return true;
    }
    if (headers != null) {
      Header header = headers.lastHeader(DlqAction.RULE_NAME);
      if (header != null) {
        String ruleName = new String(header.value(), StandardCharsets.UTF_8);
        if (rule.getName().equals(ruleName)) {
          // If the rule name exists as a header, then we are deserializing from a DLQ.
          // In that case, we don't want deserialization to fail again,
          // so we ignore the rule that previously failed.
          return true;
        }
      }
    }
    return false;
  }

  private void runAction(RuleContext ctx, RuleMode ruleMode, Rule rule, String action,
      Object message, RuleException ex, String defaultAction, boolean ruleSucceeded,
      List<RuleResult> ruleResults) {
    RuleMetrics rm = ruleMetrics;
    if (rm != null) {
      rm.recordExecution(rule, ruleMode, ctx.subject());
      if (ruleSucceeded) {
        rm.recordSuccess(rule, ruleMode, ctx.subject());
      } else {
        rm.recordFailure(rule, ruleMode, ctx.subject());
      }
    }
    RuleResult.Result result = ruleSucceeded
        ? RuleResult.Result.SUCCESS
        : RuleResult.Result.FAILURE;
    String errorMessage = null;
    if (!ruleSucceeded && ex != null) {
      errorMessage = ex.getMessage() != null ? ex.getMessage() : ex.toString();
    }
    appendRuleResult(ruleResults, rule, result, errorMessage, ctx);
    String actionName = getRuleActionName(rule, ruleMode, action);
    if (actionName == null) {
      actionName = defaultAction;
    }
    if (actionName != null) {
      RuleAction ruleAction = getRuleAction(ctx, actionName);
      if (ruleAction == null) {
        log.error("Could not find rule action of type {}", actionName);
        throw new ConfigException("Could not find rule action of type " + actionName);
      }
      if (rm != null) {
        rm.recordAction(rule, ruleMode, ctx.subject(), actionName);
      }
      try {
        ruleAction.run(ctx, message, ex);
      } catch (RuleException e) {
        log.error("Could not run post-rule action {}", action, e);
      }
    }
  }

  private String getRuleActionName(Rule rule, RuleMode ruleMode, String actionName) {
    if ((rule.getMode() == RuleMode.WRITEREAD || rule.getMode() == RuleMode.UPDOWN)
        && actionName != null
        && actionName.contains(",")) {
      String[] parts = actionName.split(",");
      switch (ruleMode) {
        case WRITE:
        case UPGRADE:
          return parts[0];
        case READ:
        case DOWNGRADE:
          return parts[1];
        default:
          throw new IllegalArgumentException("Unsupported rule mode " + ruleMode);
      }
    } else {
      return actionName;
    }
  }

  @Override
  public void onUpdate(ClusterResource clusterResource) {
    if (clusterResource != null && clusterResource.clusterId() != null) {
      String clusterId = clusterResource.clusterId();
      keySubjectNameStrategy.setKafkaClusterId(clusterId);
      valueSubjectNameStrategy.setKafkaClusterId(clusterId);
    }
  }

  @Override
  public void close() throws IOException {
    closeRuleObjects(ruleActions);
    closeRuleObjects(ruleExecutors);
    closeQuietly(provenanceStrategy, "provenance strategy");
    if (schemaRegistry != null) {
      schemaRegistry.close();
    }
  }

  private void closeRuleObjects(Map<String, Map<String, RuleBase>> ruleBases) {
    if (ruleBases != null) {
      for (Map.Entry<String, Map<String, RuleBase>> outer : ruleBases.entrySet()) {
        for (Map.Entry<String, RuleBase> inner : outer.getValue().entrySet()) {
          closeQuietly(
              inner.getValue(), "rule object " + inner.getKey() + " for " + outer.getKey());
        }
      }
    }

  }

  /**
   * Whether this serde reads by provenance when {@code provenance.algorithm} is enabled.
   */
  protected boolean readsByProvenance() {
    return false;
  }

  // Reading by provenance compares schemas as logical types, which a separate artifact provides.
  private static void requireLogicalTypes() {
    try {
      Class.forName(LOGICAL_TYPE_CLASS, false, AbstractKafkaSchemaSerDe.class.getClassLoader());
    } catch (ClassNotFoundException | LinkageError e) {
      throw new ConfigException(AbstractKafkaSchemaSerDeConfig.PROVENANCE_ALGORITHM
          + " requires kafka-schema-registry-logical-types on the classpath");
    }
  }

  private static void closeQuietly(AutoCloseable closeable, String name) {
    if (closeable != null) {
      try {
        closeable.close();
      } catch (Throwable t) {
        log.error("Failed to close {} with type {}", name, closeable.getClass().getName(), t);
      }
    }
  }

  /**
   * {@code e} as a record's deserialization failure: a {@code SerializationException}, but for an
   * authentication or authorization failure, which stays one, as a schema fetch's does.
   */
  protected static RuntimeException toDeserializationException(Exception e,
      String errorMessage) {
    if (e instanceof AuthenticationException || e instanceof AuthorizationException) {
      return (RuntimeException) e;
    }
    return new SerializationException(errorMessage, e);
  }

  protected static KafkaException toKafkaException(RestClientException e, String errorMessage) {
    int status = e.getStatus();
    if (status == 401) {
      return new AuthenticationException(errorMessage, e);
    } else if (status == 403) {
      return new AuthorizationException(errorMessage, e);
    } else if (status == 429) {        // Too Many Requests
      return new ThrottlingQuotaExceededException(e.getMessage());
    } else if (status == 408    // Request Timeout
        || status == 500        // Internal Server Error (includes timeouts and forwarding errors)
        || status == 503        // Service Unavailable
        || status == 504) {     // Gateway Timeout
      return new TimeoutException(errorMessage, e);
    } else if (status == 502) { // Bad Gateway
      return new DisconnectException(errorMessage, e);
    } else {
      return new SerializationException(errorMessage, e);
    }
  }

  protected static class SubjectSchema {
    private final String subject;
    private final ParsedSchema schema;

    public SubjectSchema(String subject, ParsedSchema schema) {
      this.subject = subject;
      this.schema = schema;
    }

    public String getSubject() {
      return subject;
    }

    public ParsedSchema getSchema() {
      return schema;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      SubjectSchema that = (SubjectSchema) o;
      return subject.equals(that.subject)
          && schema.equals(that.schema);
    }

    @Override
    public int hashCode() {
      return Objects.hash(subject, schema);
    }
  }

  protected static class ExtendedSchema {
    private final Integer id;
    private final Integer version;
    private final String guid;
    private final ParsedSchema schema;

    public ExtendedSchema(Integer id, Integer version, String guid, ParsedSchema schema) {
      this.id = id;
      this.version = version;
      this.guid = guid;
      this.schema = schema;
    }

    public Integer getId() {
      return id;
    }

    public Integer getVersion() {
      return version;
    }

    public String getGuid() {
      return guid;
    }

    public ParsedSchema getSchema() {
      return schema;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      ExtendedSchema that = (ExtendedSchema) o;
      return id.equals(that.id)
          && version.equals(that.version)
          && Objects.equals(guid, that.guid)
          && schema.equals(that.schema);
    }

    @Override
    public int hashCode() {
      return Objects.hash(id, version, guid, schema);
    }
  }

  protected static class Migration {
    private final RuleMode ruleMode;
    private final ParsedSchema source;
    private final ParsedSchema target;

    public Migration(RuleMode ruleMode, ParsedSchema source, ParsedSchema target) {
      this.ruleMode = ruleMode;
      this.source = source;
      this.target = target;
    }

    public RuleMode getRuleMode() {
      return ruleMode;
    }

    public ParsedSchema getSource() {
      return source;
    }

    public ParsedSchema getTarget() {
      return target;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      Migration migration = (Migration) o;
      return ruleMode == migration.ruleMode
          && Objects.equals(source, migration.source)
          && Objects.equals(target, migration.target);
    }

    @Override
    public int hashCode() {
      return Objects.hash(ruleMode, source, target);
    }
  }

  static class ListPropertyParser {
    private static final char DELIM_CHAR = ',';
    private static final char QUOTE_CHAR = '\'';

    private final CsvMapper mapper;
    private final CsvSchema schema;

    public ListPropertyParser() {
      mapper = new CsvMapper()
          .enable(CsvGenerator.Feature.STRICT_CHECK_FOR_QUOTING)
          .enable(CsvParser.Feature.WRAP_AS_ARRAY);
      schema = CsvSchema.builder()
          .setColumnSeparator(DELIM_CHAR)
          .setQuoteChar(QUOTE_CHAR)
          .setLineSeparator("")
          .build();
    }

    public List<String> parse(String str) {
      try {
        ObjectReader reader = mapper.readerFor(String[].class).with(schema);
        Iterator<String[]> iter = reader.readValues(str);
        String[] strings = iter.hasNext() ? iter.next() : new String[0];
        return Arrays.asList(strings);
      } catch (IOException e) {
        throw new IllegalArgumentException("Could not parse string " + str, e);
      }
    }

    public String asString(List<String> list) {
      try {
        String[] array = list.toArray(new String[0]);
        ObjectWriter writer = mapper.writerFor(Object[].class).with(schema);
        return writer.writeValueAsString(array);
      } catch (JsonProcessingException e) {
        throw new IllegalArgumentException("Could not parse list " + list, e);
      }
    }
  }

  static class MapPropertyParser {
    private final ListPropertyParser parser;

    public MapPropertyParser() {
      parser = new ListPropertyParser();
    }

    public Map<String, String> parse(String str) {
      List<String> strings = parser.parse(str);
      return strings.stream()
          .collect(Collectors.toMap(
              s -> s.substring(0, s.indexOf('=')),
              s -> s.substring(s.indexOf('=') + 1))
          );
    }

    public String asString(Map<String, String> map) {
      List<String> entries = map.entrySet().stream()
          .map(e -> e.getKey() + "=" + e.getValue())
          .collect(Collectors.toList());
      return parser.asString(entries);
    }
  }
}
