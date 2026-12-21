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

import io.confluent.kafka.schemaregistry.client.rest.entities.ExecutionEnvironment;
import io.confluent.kafka.schemaregistry.utils.EnumRecommender;
import io.confluent.kafka.serializers.schema.id.DualSchemaIdDeserializer;
import io.confluent.kafka.serializers.schema.id.SchemaIdDeserializer;
import io.confluent.kafka.serializers.schema.id.SchemaIdSerializer;
import io.confluent.kafka.serializers.schema.id.PrefixSchemaIdSerializer;
import io.confluent.kafka.serializers.subject.AssociatedNameStrategy;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

import io.confluent.kafka.serializers.context.NullContextNameStrategy;
import io.confluent.kafka.serializers.context.strategy.ContextNameStrategy;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Range;
import org.apache.kafka.common.config.ConfigException;
import  org.apache.kafka.common.config.ConfigDef.Type;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClientConfig;
import io.confluent.kafka.serializers.provenance.strategy.ClientProvenanceStrategy;
import io.confluent.kafka.serializers.provenance.strategy.ProvenanceStrategy;
import io.confluent.kafka.serializers.subject.strategy.SubjectNameStrategy;

/**
 * Base class for configs for serializers and deserializers, defining a few common configs and
 * defaults.
 */
public class AbstractKafkaSchemaSerDeConfig extends AbstractConfig {

  public enum ValidationRulesExecution {
    DISABLED,
    BEFORE_DOMAIN_RULES,
    AFTER_DOMAIN_RULES
  }

  /**
   * Configurations beginning with this prefix can be used to specify headers to include in requests
   * made to Schema Registry. For example, to include an {@code Authorization} header with a value
   * of {@code Bearer NjksNDIw}, use the following configuration:
   * 
   * <p>{@code request.header.Authorization=Bearer NjksNDIw}
   */
  public static final String REQUEST_HEADER_PREFIX = "request.header.";

  public static final String SCHEMA_REGISTRY_URL_CONFIG = "schema.registry.url";
  public static final String
      SCHEMA_REGISTRY_URL_DOC =
      "Comma-separated list of URLs for schema registry instances that can be used to register "
      + "or look up schemas. "
      + "If you wish to get a connection to a mocked schema registry for testing, "
      + "you can specify a scope using the 'mock://' pseudo-protocol. For example, "
      + "'mock://my-scope-name' corresponds to "
      + "'MockSchemaRegistry.getClientForScope(\"my-scope-name\")'.";

  public static final String SCHEMA_REGISTRY_URL_RANDOMIZE_CONFIG =
      "schema.registry.url.randomize";
  public static final boolean SCHEMA_REGISTRY_URL_RANDOMIZE_DEFAULT =
      SchemaRegistryClientConfig.URL_RANDOMIZE_DEFAULT;
  public static final String SCHEMA_REGISTRY_URL_RANDOMIZE_DOC =
      "Whether to randomize the starting index of the schema registry URL list. This can help with"
          + " load balancing if many schema registry clients are using a shared configuration.";

  public static final String MAX_SCHEMAS_PER_SUBJECT_CONFIG = "max.schemas.per.subject";
  public static final int MAX_SCHEMAS_PER_SUBJECT_DEFAULT = 1000;
  public static final String MAX_SCHEMAS_PER_SUBJECT_DOC =
      "Maximum number of schemas to create or cache locally.";

  public static final String NORMALIZE_SCHEMAS = "normalize.schemas";
  public static final boolean NORMALIZE_SCHEMAS_DEFAULT = false;
  public static final String NORMALIZE_SCHEMAS_DOC =
      "Whether to normalize schemas, which generally ignores ordering when it is not significant";

  public static final String AUTO_REGISTER_SCHEMAS = "auto.register.schemas";
  public static final boolean AUTO_REGISTER_SCHEMAS_DEFAULT = true;
  public static final String AUTO_REGISTER_SCHEMAS_DOC =
      "Specify if the Serializer should attempt to register the Schema with Schema Registry";

  public static final String PROPAGATE_SCHEMA_TAGS = "propagate.schema.tags";
  public static final boolean PROPAGATE_SCHEMA_TAGS_DEFAULT = false;
  public static final String PROPAGATE_SCHEMA_TAGS_DOC =
      "Whether to propagate schema tags from a previous schema version during registration";

  public static final String USE_SCHEMA_ID = "use.schema.id";
  public static final int USE_SCHEMA_ID_DEFAULT = -1;
  public static final String USE_SCHEMA_ID_DOC = "Schema ID to use for serialization";

  public static final String USE_SCHEMA_GUID = "use.schema.guid";
  public static final String USE_SCHEMA_GUID_DOC = "Schema GUID to use for serialization";

  public static final String ID_COMPATIBILITY_STRICT = "id.compatibility.strict";
  public static final boolean ID_COMPATIBILITY_STRICT_DEFAULT = true;
  public static final String ID_COMPATIBILITY_STRICT_DOC =
      "Whether to check for backward compatibility between the schema with the given ID and "
      + " the schema of the object to be serialized";

  public static final String USE_LATEST_VERSION = "use.latest.version";
  public static final boolean USE_LATEST_VERSION_DEFAULT = false;
  public static final String USE_LATEST_VERSION_DOC =
      "Specify if the Serializer should use the latest subject version for serialization";

  public static final String PROVENANCE_ALGORITHM = "provenance.algorithm";
  public static final String PROVENANCE_ALGORITHM_DISABLED = "disabled";
  public static final String PROVENANCE_ALGORITHM_ENABLED = "enabled";
  public static final String PROVENANCE_ALGORITHM_REGISTRY = "registry";
  public static final String PROVENANCE_ALGORITHM_DEFAULT = PROVENANCE_ALGORITHM_DISABLED;
  public static final String PROVENANCE_ALGORITHM_DOC =
      "Whether the Deserializer pairs writer fields with reader fields by provenance rather than "
          + "by name or field number: 'enabled' to match each schema version by the provenance "
          + "algorithm it was registered under, today v1 for every version; 'disabled' to pair "
          + "them as usual; 'registry' to read a subject by provenance exactly when Schema "
          + "Registry says its provenanceAlgorithm is ENABLED, and as usual otherwise. A record "
          + "fails, rather than be read as usual, when the registry cannot say, unless it is "
          + "unreachable and last said not ENABLED. ENABLED is kept for good; 'not ENABLED' is "
          + "asked about again when a record brings a writer or reader schema not read since, as a "
          + "subject may become enabled, and after provenance.cache.ttl.sec. 'enabled' and "
          + "'registry' require kafka-schema-registry-logical-types on the classpath, or "
          + "configuration fails; with a SchemaRegistryClient that does not implement provenance, "
          + "'enabled' reads records as without it, with a warning";

  public static final String PROVENANCE_STRATEGY = "provenance.strategy";
  public static final Class<?> PROVENANCE_STRATEGY_DEFAULT = ClientProvenanceStrategy.class;
  public static final String PROVENANCE_STRATEGY_DOC =
      "Where the Deserializer reading by provenance gets it: an implementation of "
          + ProvenanceStrategy.class.getName() + ", by default one asking Schema Registry";

  public static final String PROVENANCE_CACHE_SIZE = "provenance.cache.size";
  public static final int PROVENANCE_CACHE_SIZE_DEFAULT = 1000;
  public static final String PROVENANCE_CACHE_SIZE_DOC =
      "The maximum size for caches holding provenance pairings and reader schema ids; 0 caches "
          + "nothing, so every record asks Schema Registry and logs every fallback";

  public static final String PROVENANCE_CACHE_TTL = "provenance.cache.ttl.sec";
  public static final int PROVENANCE_CACHE_TTL_DEFAULT = 300;
  public static final String PROVENANCE_CACHE_TTL_DOC =
      "The TTL for caches holding provenance pairings and reader schema ids, or -1 for no TTL, "
          + "which also keeps failures, such as a request Schema Registry rejects, until "
          + "the Deserializer is reconfigured; 0 caches nothing, so every record asks Schema "
          + "Registry and logs every fallback";

  public static final String USE_LATEST_WITH_METADATA = "use.latest.with.metadata";
  public static final String USE_LATEST_WITH_METADATA_DOC =
      "Specify if the Serializer or Deserializer should use the latest subject version with the "
          + "given metadata property and value, for example, 'application.version=v1'";

  public static final String LATEST_COMPATIBILITY_STRICT = "latest.compatibility.strict";
  public static final boolean LATEST_COMPATIBILITY_STRICT_DEFAULT = true;
  public static final String LATEST_COMPATIBILITY_STRICT_DOC =
      "Whether to check for backward compatibility between the latest subject version and "
      + " the Schema of the object to be serialized";
  
  public static final String HTTP_CONNECT_TIMEOUT_MS = SchemaRegistryClientConfig
      .HTTP_CONNECT_TIMEOUT_MS;
  public static final int HTTP_CONNECT_TIMEOUT_MS_DEFAULT =
      SchemaRegistryClientConfig.HTTP_CONNECT_TIMEOUT_MS_DEFAULT;
  public static final String HTTP_CONNECT_TIMEOUT_MS_DOC = "Specify the http connection timeout"
      + " in milliseconds for schema registry client";
  public static final String HTTP_READ_TIMEOUT_MS = SchemaRegistryClientConfig
      .HTTP_READ_TIMEOUT_MS;
  public static final int HTTP_READ_TIMEOUT_MS_DEFAULT =
      SchemaRegistryClientConfig.HTTP_READ_TIMEOUT_MS_DEFAULT;
  public static final String HTTP_READ_TIMEOUT_MS_DOC = "Specify the http read timeout"
      + " in milliseconds for schema registry client";

  public static final String MAX_RETRIES_CONFIG = SchemaRegistryClientConfig
      .MAX_RETRIES_CONFIG;
  public static final int MAX_RETRIES_DEFAULT =
      SchemaRegistryClientConfig.MAX_RETRIES_DEFAULT;
  public static final String MAX_RETRIES_DOC = "The maximum number of retries for a request";

  public static final String RETRIES_WAIT_MS_CONFIG = SchemaRegistryClientConfig
      .RETRIES_WAIT_MS_CONFIG;
  public static final int RETRIES_WAIT_MS_DEFAULT =
      SchemaRegistryClientConfig.RETRIES_WAIT_MS_DEFAULT;
  public static final String RETRIES_WAIT_MS_DOC = "The maximum time to wait for the first retry."
      + " When jitter is applied, the actual wait may be less.";

  public static final String RETRIES_MAX_WAIT_MS_CONFIG = SchemaRegistryClientConfig
      .RETRIES_MAX_WAIT_MS_CONFIG;
  public static final int RETRIES_MAX_WAIT_MS_DEFAULT =
      SchemaRegistryClientConfig.RETRIES_MAX_WAIT_MS_DEFAULT;
  public static final String RETRIES_MAX_WAIT_MS_DOC = "The maximum time to wait for any retry. "
      + "This also limits how long the client waits when the server asks it to wait longer "
      + "before retrying, through a Retry-After header.";

  public static final String LATEST_CACHE_SIZE = "latest.cache.size";
  public static final int LATEST_CACHE_SIZE_DEFAULT = 1000;
  public static final String LATEST_CACHE_SIZE_DOC =
      "The maximum size for caches holding latest schemas";

  public static final String LATEST_CACHE_TTL = SchemaRegistryClientConfig.LATEST_CACHE_TTL_CONFIG;
  public static final int LATEST_CACHE_TTL_DEFAULT = -1;
  public static final String LATEST_CACHE_TTL_DOC =
      "The TTL for caches holding latest schemas, or -1 for no TTL";

  public static final String SCHEMA_FORMAT = "schema.format";
  public static final String SCHEMA_FORMAT_DOC =
      "The schema format to use when registering or looking up schemas.";

  public static final String EXECUTION_ENVIRONMENT = "execution.environment";
  public static final String EXECUTION_ENVIRONMENT_DOCS =
      "The execution environment, one of ALL, CLIENT, GATEWAY, SERVER, or NONE";

  public static final String RULE_EXECUTORS = "rule.executors";
  public static final String RULE_EXECUTORS_DOCS =
      "A comma-separated list of rule executor names.";

  public static final String RULE_ACTIONS = "rule.actions";
  public static final String RULE_ACTIONS_DOCS =
      "A comma-separated list of rule action names.";

  public static final String RULE_SERVICE_LOADER_ENABLE = "rule.service.loader.enable";
  public static final String RULE_SERVICE_LOADER_ENABLE_DOCS =
      "Whether to enable the ServiceLoader for rule executors, defaults to true.";

  public static final String RULE_METRICS_ENABLE = "rule.metrics.enable";
  public static final boolean RULE_METRICS_ENABLE_DEFAULT = true;
  public static final String RULE_METRICS_ENABLE_DOCS =
      "Whether to register and emit rule-execution metrics from the schema-registry "
          + "serializer/deserializer. Defaults to true. Set to false to skip metric "
          + "registration entirely (no local registration, no JMX, no KIP-714 push).";

  public static final String VALIDATION_RULES_EXECUTOR_CLASS =
      "validation.rules.executor.class";
  public static final String VALIDATION_RULES_EXECUTOR_CLASS_DEFAULT =
      "io.confluent.kafka.schemaregistry.rules.cel.CelValidator";
  public static final String VALIDATION_RULES_EXECUTOR_CLASS_DOCS =
      "Fully-qualified class name of the ValidationRuleExecutor used to evaluate inline "
          + "validation rules. Loaded reflectively when validation.rules.execution is not "
          + "DISABLED. The default expects kafka-schema-rules to be on the classpath.";

  public static final String VALIDATION_RULES_FAIL_FAST = "validation.rules.fail.fast";
  public static final boolean VALIDATION_RULES_FAIL_FAST_DEFAULT = false;
  public static final String VALIDATION_RULES_FAIL_FAST_DOCS =
      "When true, validation stops at the first failed rule and reports only that "
          + "violation. When false (default), the walker visits every node and reports "
          + "the full set of violations.";

  public static final String BASIC_AUTH_CREDENTIALS_SOURCE = SchemaRegistryClientConfig
      .BASIC_AUTH_CREDENTIALS_SOURCE;
  public static final String BASIC_AUTH_CREDENTIALS_SOURCE_DEFAULT = "URL";
  public static final String BASIC_AUTH_CREDENTIALS_SOURCE_DOC =
      "Specify how to pick the credentials for Basic Auth header. "
      + "The supported values are URL, USER_INFO and SASL_INHERIT";

  public static final String BEARER_AUTH_CREDENTIALS_SOURCE = SchemaRegistryClientConfig
          .BEARER_AUTH_CREDENTIALS_SOURCE;
  public static final String BEARER_AUTH_CREDENTIALS_SOURCE_DEFAULT = "STATIC_TOKEN";
  public static final String BEARER_AUTH_CREDENTIALS_SOURCE_DOC =
          "Specify how to pick the credentials for Bearer Auth header. ";

  /**
   * @deprecated use {@link #USER_INFO_CONFIG} instead
   */
  @Deprecated
  public static final String SCHEMA_REGISTRY_USER_INFO_CONFIG =
      SchemaRegistryClientConfig.SCHEMA_REGISTRY_USER_INFO_CONFIG;
  public static final String SCHEMA_REGISTRY_USER_INFO_DEFAULT = "";
  public static final String SCHEMA_REGISTRY_USER_INFO_DOC =
      "Specify the user info for Basic Auth in the form of {username}:{password}";

  public static final String USER_INFO_CONFIG =
      SchemaRegistryClientConfig.USER_INFO_CONFIG;
  public static final String USER_INFO_DEFAULT = "";

  public static final String BEARER_AUTH_TOKEN_CONFIG = SchemaRegistryClientConfig
          .BEARER_AUTH_TOKEN_CONFIG;
  public static final String BEARER_AUTH_TOKEN_DEFAULT = "";
  public static final String BEARER_AUTH_TOKEN_DOC =
      "Specify the Bearer token to be used for authentication";
  public static final String BEARER_AUTH_ISSUER_ENDPOINT_URL = SchemaRegistryClientConfig
      .BEARER_AUTH_ISSUER_ENDPOINT_URL;
  public static final String BEARER_AUTH_ISSUER_ENDPOINT_URL_DOC = "The HTTP(S)-based URL for the "
      + "OAuth/OIDC identity provider which issues access token";
  public static final String BEARER_AUTH_CLIENT_ID = SchemaRegistryClientConfig
      .BEARER_AUTH_CLIENT_ID;
  public static final String BEARER_AUTH_CLIENT_ID_DOC = "Client Id used to obtain Client "
      + "Credentials Grant from OAuth/OIDC identity provider"
      + " <a href=\"rfc-editor.org/rfc/rfc6749.html#section-4.4\"> ";
  public static final String BEARER_AUTH_CLIENT_SECRET = SchemaRegistryClientConfig
      .BEARER_AUTH_CLIENT_SECRET;
  public static final String BEARER_AUTH_CLIENT_SECRET_DOC = "Client secret used to obtain Client "
      + "Credentials Grant from OAuth/OIDC identity provider "
      + "<a href=\"rfc-editor.org/rfc/rfc6749.html#section-4.4\"> ";
  public static final String BEARER_AUTH_SCOPE = SchemaRegistryClientConfig.BEARER_AUTH_SCOPE;
  public static final String BEARER_AUTH_SCOPE_DOC = "Access Token Scope used to obtain Client "
      + "Credentials Grant OAuth/OIDC identity provider "
      + "<a href=\"rfc-editor.org/rfc/rfc6749.html#section-3.3\"> ";
  public static final String BEARER_AUTH_SCOPE_CLAIM_NAME =
      SchemaRegistryClientConfig.BEARER_AUTH_SCOPE_CLAIM_NAME;
  public static final String DEFAULT_BEARER_AUTH_SCOPE_CLAIM_NAME =
      SchemaRegistryClientConfig.BEARER_AUTH_SCOPE_CLAIM_NAME_DEFAULT;
  public static final String BEARER_AUTH_SCOPE_CLAIM_NAME_DOC = "The OAuth claim for the scope "
      + "is often named \"" + DEFAULT_BEARER_AUTH_SCOPE_CLAIM_NAME + "\", but this (optional)"
      + " setting can provide a different name to use for the scope included in the JWT payload's"
      + " claims if the OAuth/OIDC provider uses a different"
      + " name for that claim.";
  public static final String BEARER_AUTH_SUB_CLAIM_NAME =
      SchemaRegistryClientConfig.BEARER_AUTH_SUB_CLAIM_NAME;
  public static final String DEFAULT_BEARER_AUTH_SUB_CLAIM_NAME =
      SchemaRegistryClientConfig.BEARER_AUTH_SUB_CLAIM_NAME_DEFAULT;
  public static final String BEARER_AUTH_SUB_CLAIM_NAME_DOC = "The OAuth claim for the subject is "
      + "often named \"" + DEFAULT_BEARER_AUTH_SUB_CLAIM_NAME + "\", but this (optional)"
      + " setting can provide a different name to use for the subject included in the JWT payload's"
      + " claims if the OAuth/OIDC provider uses a different name for that claim.";


  public static final String BEARER_AUTH_LOGICAL_CLUSTER = SchemaRegistryClientConfig
      .BEARER_AUTH_LOGICAL_CLUSTER;
  public static final String BEARER_AUTH_LOGICAL_CLUSTER_DOC = "Additional property which "
      + "can added in Request header to Schema Registry";
  public static final String BEARER_AUTH_IDENTITY_POOL_ID = SchemaRegistryClientConfig
      .BEARER_AUTH_IDENTITY_POOL_ID;
  public static final String BEARER_AUTH_IDENTITY_POOL_ID_DOC = "Additional property which "
      + "can added in Request header to Schema Registry. This maybe used as Principal Id for "
      + "Authorization";

  public static final String BEARER_AUTH_CACHE_EXPIRY_BUFFER_SECONDS =
      SchemaRegistryClientConfig.BEARER_AUTH_CACHE_EXPIRY_BUFFER_SECONDS;
  public static final Short BEARER_AUTH_CACHE_EXPIRY_BUFFER_SECONDS_DEFAULT =
      SchemaRegistryClientConfig.BEARER_AUTH_CACHE_EXPIRY_BUFFER_SECONDS_DEFAULT;
  public static final String BEARER_AUTH_CACHE_EXPIRY_BUFFER_SECONDS_DOC = "The amount of buffer "
      + "time between expiration times of the OAuth Token and corresponding cache which hold the "
      + "token. Ideally we would want to get a new token before the current one expires. Legal "
      + "values are between 0 and 3600 (1 hour); a default value of  300 (5 minutes) is used "
      + "if no value is specified. This value is ignored if it exceeds the remaining lifetime "
      + "of a token from the moment it is retrieved into schema registry.";

  public static final String BEARER_AUTH_CUSTOM_PROVIDER_CLASS = SchemaRegistryClientConfig
      .BEARER_AUTH_CUSTOM_PROVIDER_CLASS;
  public static final String BEARER_AUTH_CUSTOM_PROVIDER_CLASS_D0C =
      "Custom class which will provide the token credential. Needs to implement io.confluent.kafka"
          + ".schemaregistry.client.security.bearerauth.BearerAuthCredentialProvider interface";

  public static final String CONTEXT_NAME_STRATEGY = "context.name.strategy";
  public static final String CONTEXT_NAME_STRATEGY_DEFAULT =
      NullContextNameStrategy.class.getName();
  public static final String CONTEXT_NAME_STRATEGY_DOC =
      "A class used to determine the schema registry context.";

  public static final String KEY_SUBJECT_NAME_STRATEGY = "key.subject.name.strategy";
  public static final String KEY_SUBJECT_NAME_STRATEGY_DEFAULT =
      AssociatedNameStrategy.class.getName();
  public static final String KEY_SUBJECT_NAME_STRATEGY_DOC =
      "Determines how to construct the subject name under which the key schema is registered "
      + "with the schema registry. By default, <topic>-key is used as subject.";

  public static final String KEY_SCHEMA_ID_SERIALIZER = "key.schema.id.serializer";
  public static final String KEY_SCHEMA_ID_SERIALIZER_DEFAULT =
      PrefixSchemaIdSerializer.class.getName();
  public static final String KEY_SCHEMA_ID_SERIALIZER_DOC =
      "Determines how to serialize the ID for the key schema.";

  public static final String KEY_SCHEMA_ID_DESERIALIZER = "key.schema.id.deserializer";
  public static final String KEY_SCHEMA_ID_DESERIALIZER_DEFAULT =
      DualSchemaIdDeserializer.class.getName();
  public static final String KEY_SCHEMA_ID_DESERIALIZER_DOC =
      "Determines how to deserialize the ID for the key schema.";

  public static final String VALUE_SUBJECT_NAME_STRATEGY = "value.subject.name.strategy";
  public static final String VALUE_SUBJECT_NAME_STRATEGY_DEFAULT =
      AssociatedNameStrategy.class.getName();
  public static final String VALUE_SUBJECT_NAME_STRATEGY_DOC =
      "Determines how to construct the subject name under which the value schema is registered "
      + "with the schema registry. By default, <topic>-value is used as subject.";

  public static final String VALUE_SCHEMA_ID_SERIALIZER = "value.schema.id.serializer";
  public static final String VALUE_SCHEMA_ID_SERIALIZER_DEFAULT =
      PrefixSchemaIdSerializer.class.getName();
  public static final String VALUE_SCHEMA_ID_SERIALIZER_DOC =
      "Determines how to serialize the ID for the value schema.";

  public static final String VALUE_SCHEMA_ID_DESERIALIZER = "value.schema.id.deserializer";
  public static final String VALUE_SCHEMA_ID_DESERIALIZER_DEFAULT =
      DualSchemaIdDeserializer.class.getName();
  public static final String VALUE_SCHEMA_ID_DESERIALIZER_DOC =
      "Determines how to deserialize the ID for the value schema.";

  public static final String SCHEMA_REFLECTION_CONFIG = "schema.reflection";
  public static final boolean SCHEMA_REFLECTION_DEFAULT = false;
  public static final String SCHEMA_REFLECTION_DOC =
      "If true, uses the reflection API when serializing/deserializing ";

  public static final String PROXY_HOST = SchemaRegistryClientConfig.PROXY_HOST;
  public static final String PROXY_HOST_DEFAULT = "";
  public static final String PROXY_HOST_DOC =
      "The hostname, or address, of the proxy server that will be used to connect to the schema "
          + "registry instances.";

  public static final String PROXY_PORT = SchemaRegistryClientConfig.PROXY_PORT;
  public static final int PROXY_PORT_DEFAULT = -1;
  public static final String PROXY_PORT_DOC =
      "The port number of the proxy server that will be used to connect to the schema registry "
          + "instances.";

  public static ConfigDef baseConfigDef() {
    ConfigDef configDef = new ConfigDef()
        .define(SCHEMA_REGISTRY_URL_CONFIG, Type.LIST,
                Importance.HIGH, SCHEMA_REGISTRY_URL_DOC)
        .define(SCHEMA_REGISTRY_URL_RANDOMIZE_CONFIG, Type.BOOLEAN,
                SCHEMA_REGISTRY_URL_RANDOMIZE_DEFAULT,
                Importance.LOW, SCHEMA_REGISTRY_URL_RANDOMIZE_DOC)
        .define(MAX_SCHEMAS_PER_SUBJECT_CONFIG, Type.INT, MAX_SCHEMAS_PER_SUBJECT_DEFAULT,
                Importance.LOW, MAX_SCHEMAS_PER_SUBJECT_DOC)
        .define(NORMALIZE_SCHEMAS, Type.BOOLEAN, NORMALIZE_SCHEMAS_DEFAULT,
                Importance.MEDIUM, NORMALIZE_SCHEMAS_DOC)
        .define(AUTO_REGISTER_SCHEMAS, Type.BOOLEAN, AUTO_REGISTER_SCHEMAS_DEFAULT,
                Importance.MEDIUM, AUTO_REGISTER_SCHEMAS_DOC)
        .define(PROPAGATE_SCHEMA_TAGS, Type.BOOLEAN, PROPAGATE_SCHEMA_TAGS_DEFAULT,
                Importance.LOW, PROPAGATE_SCHEMA_TAGS_DOC)
        .define(USE_SCHEMA_ID, Type.INT, USE_SCHEMA_ID_DEFAULT,
                Importance.LOW, USE_SCHEMA_ID_DOC)
        .define(USE_SCHEMA_GUID, Type.STRING, null,
                Importance.LOW, USE_SCHEMA_GUID_DOC)
        .define(ID_COMPATIBILITY_STRICT, Type.BOOLEAN, ID_COMPATIBILITY_STRICT_DEFAULT,
                Importance.LOW, ID_COMPATIBILITY_STRICT_DOC)
        .define(USE_LATEST_VERSION, Type.BOOLEAN, USE_LATEST_VERSION_DEFAULT,
                Importance.LOW, USE_LATEST_VERSION_DOC)
        .define(PROVENANCE_ALGORITHM, Type.STRING, PROVENANCE_ALGORITHM_DEFAULT,
                PROVENANCE_ALGORITHM_VALIDATOR,
                Importance.LOW, PROVENANCE_ALGORITHM_DOC)
        .define(PROVENANCE_STRATEGY, Type.CLASS, PROVENANCE_STRATEGY_DEFAULT,
                Importance.LOW, PROVENANCE_STRATEGY_DOC)
        .define(PROVENANCE_CACHE_SIZE, Type.INT, PROVENANCE_CACHE_SIZE_DEFAULT,
                Range.atLeast(0), Importance.LOW, PROVENANCE_CACHE_SIZE_DOC)
        .define(PROVENANCE_CACHE_TTL, Type.INT, PROVENANCE_CACHE_TTL_DEFAULT,
                Range.atLeast(-1), Importance.LOW, PROVENANCE_CACHE_TTL_DOC)
        .define(LATEST_COMPATIBILITY_STRICT, Type.BOOLEAN, LATEST_COMPATIBILITY_STRICT_DEFAULT,
                Importance.LOW, LATEST_COMPATIBILITY_STRICT_DOC)
        .define(LATEST_CACHE_SIZE, Type.INT, LATEST_CACHE_SIZE_DEFAULT,
                Importance.LOW, LATEST_CACHE_SIZE_DOC)
        .define(LATEST_CACHE_TTL, Type.INT, LATEST_CACHE_TTL_DEFAULT,
                Importance.LOW, LATEST_CACHE_TTL_DOC)
        .define(USE_LATEST_WITH_METADATA, Type.STRING, null,
                Importance.LOW, USE_LATEST_WITH_METADATA_DOC)
        .define(SCHEMA_FORMAT, Type.STRING, null,
                Importance.LOW, SCHEMA_FORMAT_DOC)
        .define(EXECUTION_ENVIRONMENT, Type.STRING, null,
                EnumRecommender.in(ExecutionEnvironment.values()),
                Importance.MEDIUM, EXECUTION_ENVIRONMENT_DOCS)
        .define(RULE_EXECUTORS, Type.LIST, "",
                Importance.LOW, RULE_EXECUTORS_DOCS)
        .define(RULE_ACTIONS, Type.LIST, "",
                Importance.LOW, RULE_ACTIONS_DOCS)
        .define(RULE_SERVICE_LOADER_ENABLE, Type.BOOLEAN, true,
                Importance.LOW, RULE_SERVICE_LOADER_ENABLE_DOCS)
        .define(RULE_METRICS_ENABLE, Type.BOOLEAN, RULE_METRICS_ENABLE_DEFAULT,
                Importance.LOW, RULE_METRICS_ENABLE_DOCS)
        .define(VALIDATION_RULES_EXECUTOR_CLASS, Type.STRING,
                VALIDATION_RULES_EXECUTOR_CLASS_DEFAULT,
                Importance.LOW, VALIDATION_RULES_EXECUTOR_CLASS_DOCS)
        .define(VALIDATION_RULES_FAIL_FAST, Type.BOOLEAN,
                VALIDATION_RULES_FAIL_FAST_DEFAULT,
                Importance.LOW, VALIDATION_RULES_FAIL_FAST_DOCS)
        .define(BASIC_AUTH_CREDENTIALS_SOURCE, Type.STRING, BASIC_AUTH_CREDENTIALS_SOURCE_DEFAULT,
                Importance.MEDIUM, BASIC_AUTH_CREDENTIALS_SOURCE_DOC)
        .define(BEARER_AUTH_CREDENTIALS_SOURCE, Type.STRING, BEARER_AUTH_CREDENTIALS_SOURCE_DEFAULT,
                Importance.MEDIUM, BEARER_AUTH_CREDENTIALS_SOURCE_DOC)
        .define(SCHEMA_REGISTRY_USER_INFO_CONFIG, Type.PASSWORD, SCHEMA_REGISTRY_USER_INFO_DEFAULT,
                Importance.MEDIUM, SCHEMA_REGISTRY_USER_INFO_DOC)
        .define(USER_INFO_CONFIG, Type.PASSWORD, USER_INFO_DEFAULT,
                Importance.MEDIUM, SCHEMA_REGISTRY_USER_INFO_DOC)
        .define(BEARER_AUTH_TOKEN_CONFIG, Type.PASSWORD, BEARER_AUTH_TOKEN_DEFAULT,
                Importance.MEDIUM, BEARER_AUTH_TOKEN_DOC)
        .define(BEARER_AUTH_ISSUER_ENDPOINT_URL, Type.STRING,null, Importance.MEDIUM,
                BEARER_AUTH_ISSUER_ENDPOINT_URL_DOC)
        .define(BEARER_AUTH_CLIENT_ID, Type.STRING,null, Importance.MEDIUM,
                BEARER_AUTH_CLIENT_ID_DOC)
        .define(BEARER_AUTH_CLIENT_SECRET, Type.PASSWORD, null, Importance.MEDIUM,
                BEARER_AUTH_CLIENT_SECRET_DOC)
        .define(BEARER_AUTH_SCOPE, Type.STRING,null, Importance.MEDIUM ,
                BEARER_AUTH_SCOPE_DOC)
        .define(BEARER_AUTH_SCOPE_CLAIM_NAME, Type.STRING, DEFAULT_BEARER_AUTH_SCOPE_CLAIM_NAME,
                Importance.LOW, BEARER_AUTH_SCOPE_CLAIM_NAME_DOC)
        .define(BEARER_AUTH_SUB_CLAIM_NAME, Type.STRING, DEFAULT_BEARER_AUTH_SUB_CLAIM_NAME,
                Importance.LOW, BEARER_AUTH_SUB_CLAIM_NAME_DOC)
        .define(BEARER_AUTH_IDENTITY_POOL_ID, Type.STRING,null, Importance.MEDIUM,
                BEARER_AUTH_IDENTITY_POOL_ID_DOC)
        .define(BEARER_AUTH_LOGICAL_CLUSTER, Type.STRING,null, Importance.MEDIUM,
                BEARER_AUTH_LOGICAL_CLUSTER_DOC)
        .define(BEARER_AUTH_CACHE_EXPIRY_BUFFER_SECONDS,
                Type.SHORT, BEARER_AUTH_CACHE_EXPIRY_BUFFER_SECONDS_DEFAULT, Range.between(0, 3600),
                Importance.LOW,
                BEARER_AUTH_CACHE_EXPIRY_BUFFER_SECONDS_DOC)
        .define(BEARER_AUTH_CUSTOM_PROVIDER_CLASS, Type.STRING,null, Importance.MEDIUM,
            BEARER_AUTH_CUSTOM_PROVIDER_CLASS_D0C)
        .define(CONTEXT_NAME_STRATEGY, Type.CLASS, CONTEXT_NAME_STRATEGY_DEFAULT,
                Importance.MEDIUM, CONTEXT_NAME_STRATEGY_DOC)
        .define(KEY_SUBJECT_NAME_STRATEGY, Type.CLASS, KEY_SUBJECT_NAME_STRATEGY_DEFAULT,
                Importance.MEDIUM, KEY_SUBJECT_NAME_STRATEGY_DOC)
        .define(KEY_SCHEMA_ID_SERIALIZER, Type.CLASS, KEY_SCHEMA_ID_SERIALIZER_DEFAULT,
                Importance.MEDIUM, KEY_SCHEMA_ID_SERIALIZER_DOC)
        .define(KEY_SCHEMA_ID_DESERIALIZER, Type.CLASS, KEY_SCHEMA_ID_DESERIALIZER_DEFAULT,
                Importance.MEDIUM, KEY_SCHEMA_ID_DESERIALIZER_DOC)
        .define(VALUE_SUBJECT_NAME_STRATEGY, Type.CLASS, VALUE_SUBJECT_NAME_STRATEGY_DEFAULT,
                Importance.MEDIUM, VALUE_SUBJECT_NAME_STRATEGY_DOC)
        .define(VALUE_SCHEMA_ID_SERIALIZER, Type.CLASS, VALUE_SCHEMA_ID_SERIALIZER_DEFAULT,
                Importance.MEDIUM, VALUE_SCHEMA_ID_SERIALIZER_DOC)
        .define(VALUE_SCHEMA_ID_DESERIALIZER, Type.CLASS, VALUE_SCHEMA_ID_DESERIALIZER_DEFAULT,
                Importance.MEDIUM, VALUE_SCHEMA_ID_DESERIALIZER_DOC)
        .define(SCHEMA_REFLECTION_CONFIG, Type.BOOLEAN, SCHEMA_REFLECTION_DEFAULT,
                Importance.LOW, SCHEMA_REFLECTION_DOC)
        .define(PROXY_HOST, Type.STRING, PROXY_HOST_DEFAULT,
                Importance.LOW, PROXY_HOST_DOC)
        .define(PROXY_PORT, Type.INT, PROXY_PORT_DEFAULT,
                Importance.LOW, PROXY_PORT_DOC)
        .define(HTTP_CONNECT_TIMEOUT_MS, Type.INT,
            HTTP_CONNECT_TIMEOUT_MS_DEFAULT, Importance.LOW,
            HTTP_CONNECT_TIMEOUT_MS_DOC)
        .define(HTTP_READ_TIMEOUT_MS, Type.INT,
            HTTP_READ_TIMEOUT_MS_DEFAULT, Importance.LOW,
            HTTP_READ_TIMEOUT_MS_DOC)
        .define(MAX_RETRIES_CONFIG, Type.INT,
            MAX_RETRIES_DEFAULT, Importance.LOW,
            MAX_RETRIES_DOC)
        .define(RETRIES_WAIT_MS_CONFIG, Type.INT,
            RETRIES_WAIT_MS_DEFAULT, Importance.LOW,
            RETRIES_WAIT_MS_DOC)
        .define(RETRIES_MAX_WAIT_MS_CONFIG, Type.INT,
            RETRIES_MAX_WAIT_MS_DEFAULT, Importance.LOW,
            RETRIES_MAX_WAIT_MS_DOC);
    SchemaRegistryClientConfig.withClientSslSupport(
        configDef, SchemaRegistryClientConfig.CLIENT_NAMESPACE);
    return configDef;
  }

  public AbstractKafkaSchemaSerDeConfig(ConfigDef config, Map<?, ?> props) {
    super(config, props);
  }

  public AbstractKafkaSchemaSerDeConfig(ConfigDef definition, Map<?, ?> originals, boolean doLog) {
    super(definition, originals, doLog);
  }

  public int getMaxSchemasPerSubject() {
    return this.getInt(MAX_SCHEMAS_PER_SUBJECT_CONFIG);
  }

  public List<String> getSchemaRegistryUrls() {
    return this.getList(SCHEMA_REGISTRY_URL_CONFIG);
  }

  public boolean normalizeSchema() {
    return this.getBoolean(NORMALIZE_SCHEMAS);
  }

  public boolean autoRegisterSchema() {
    return this.getBoolean(AUTO_REGISTER_SCHEMAS);
  }

  public boolean propagateSchemaTags() {
    return this.getBoolean(PROPAGATE_SCHEMA_TAGS);
  }

  public int useSchemaId() {
    return this.getInt(USE_SCHEMA_ID);
  }

  public String useSchemaGuid() {
    return this.getString(USE_SCHEMA_GUID);
  }

  public boolean getIdCompatibilityStrict() {
    return this.getBoolean(ID_COMPATIBILITY_STRICT);
  }

  public boolean useLatestVersion() {
    return this.getBoolean(USE_LATEST_VERSION);
  }

  // Unset, empty, "disabled" or "enabled", in any case: a misspelt value fails configuration
  // rather than quietly reading without provenance. No version is named: a pin would disagree
  // with the Metastore once a schema version is registered under another algorithm.
  private static final ConfigDef.Validator PROVENANCE_ALGORITHM_VALIDATOR =
      new ConfigDef.Validator() {
        @Override
        public void ensureValid(String name, Object value) {
          String algorithm = value != null ? value.toString().trim() : "";
          if (!algorithm.isEmpty()
              && !PROVENANCE_ALGORITHM_DISABLED.equalsIgnoreCase(algorithm)
              && !PROVENANCE_ALGORITHM_ENABLED.equalsIgnoreCase(algorithm)
              && !PROVENANCE_ALGORITHM_REGISTRY.equalsIgnoreCase(algorithm)) {
            throw new ConfigException(name, value, "Not a provenance setting; one of " + this);
          }
        }

        @Override
        public String toString() {
          return Arrays.asList(PROVENANCE_ALGORITHM_DISABLED, PROVENANCE_ALGORITHM_ENABLED,
              PROVENANCE_ALGORITHM_REGISTRY).toString();
        }
      };

  /**
   * Whether the deserializer may read by provenance: 'enabled' for every subject, 'registry' for
   * the subjects Schema Registry says.
   */
  public boolean isProvenanceEnabled() {
    String value = this.getString(PROVENANCE_ALGORITHM);
    return value != null && (PROVENANCE_ALGORITHM_ENABLED.equalsIgnoreCase(value.trim())
        || PROVENANCE_ALGORITHM_REGISTRY.equalsIgnoreCase(value.trim()));
  }

  /**
   * Whether Schema Registry decides, subject by subject, whether to read by provenance.
   */
  public boolean isProvenanceFromRegistry() {
    String value = this.getString(PROVENANCE_ALGORITHM);
    return value != null && PROVENANCE_ALGORITHM_REGISTRY.equalsIgnoreCase(value.trim());
  }

  public int getProvenanceCacheSize() {
    return this.getInt(PROVENANCE_CACHE_SIZE);
  }

  public int getProvenanceCacheTtl() {
    return this.getInt(PROVENANCE_CACHE_TTL);
  }

  public boolean getLatestCompatibilityStrict() {
    return this.getBoolean(LATEST_COMPATIBILITY_STRICT);
  }

  public int getLatestCacheSize() {
    return this.getInt(LATEST_CACHE_SIZE);
  }

  public int getLatestCacheTtl() {
    return this.getInt(LATEST_CACHE_TTL);
  }

  public String getLatestWithMetadataSpec() {
    return this.getString(USE_LATEST_WITH_METADATA);
  }

  public boolean getValidationRulesFailFast() {
    return this.getBoolean(VALIDATION_RULES_FAIL_FAST);
  }

  public String getSchemaFormat() {
    return this.getString(SCHEMA_FORMAT);
  }

  public ExecutionEnvironment getExecutionEnvironment() {
    String envStr = this.getString(EXECUTION_ENVIRONMENT);
    return envStr != null ? ExecutionEnvironment.valueOf(envStr) : null;
  }

  public boolean enableRuleServiceLoader() {
    return this.getBoolean(RULE_SERVICE_LOADER_ENABLE);
  }

  public boolean enableRuleMetrics() {
    return this.getBoolean(RULE_METRICS_ENABLE);
  }

  public ContextNameStrategy contextNameStrategy() {
    return this.getConfiguredInstance(CONTEXT_NAME_STRATEGY, ContextNameStrategy.class);
  }

  public ProvenanceStrategy provenanceStrategy() {
    return this.getConfiguredInstance(PROVENANCE_STRATEGY, ProvenanceStrategy.class);
  }

  public SubjectNameStrategy keySubjectNameStrategy() {
    return subjectNameStrategyInstance(KEY_SUBJECT_NAME_STRATEGY);
  }

  public SchemaIdSerializer keySchemaIdSerializer() {
    return this.getConfiguredInstance(KEY_SCHEMA_ID_SERIALIZER, SchemaIdSerializer.class);
  }

  public SchemaIdDeserializer keySchemaIdDeserializer() {
    return this.getConfiguredInstance(KEY_SCHEMA_ID_DESERIALIZER, SchemaIdDeserializer.class);
  }

  public SubjectNameStrategy valueSubjectNameStrategy() {
    return subjectNameStrategyInstance(VALUE_SUBJECT_NAME_STRATEGY);
  }

  public SchemaIdSerializer valueSchemaIdSerializer() {
    return this.getConfiguredInstance(VALUE_SCHEMA_ID_SERIALIZER, SchemaIdSerializer.class);
  }

  public SchemaIdDeserializer valueSchemaIdDeserializer() {
    return this.getConfiguredInstance(VALUE_SCHEMA_ID_DESERIALIZER, SchemaIdDeserializer.class);
  }

  public boolean useSchemaReflection() {
    return this.getBoolean(SCHEMA_REFLECTION_CONFIG);
  }

  public Map<String, String> requestHeaders() {
    return originalsWithPrefix(REQUEST_HEADER_PREFIX).entrySet().stream()
        .collect(Collectors.toMap(Map.Entry::getKey, entry -> Objects.toString(entry.getValue())));
  }

  private SubjectNameStrategy subjectNameStrategyInstance(String config) {
    return this.getConfiguredInstance(config, SubjectNameStrategy.class);
  }

  public String basicAuthUserInfo() {
    String deprecatedValue = getString(SCHEMA_REGISTRY_USER_INFO_CONFIG);
    if (deprecatedValue != null && !deprecatedValue.isEmpty()) {
      return deprecatedValue;
    }
    return getString(USER_INFO_CONFIG);
  }
}
