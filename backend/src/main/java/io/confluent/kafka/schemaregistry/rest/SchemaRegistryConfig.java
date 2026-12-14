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

package io.confluent.kafka.schemaregistry.rest;

import io.confluent.kafka.schemaregistry.AbstractSchemaProvider;
import io.confluent.kafka.schemaregistry.CompatibilityLevel;
import io.confluent.kafka.schemaregistry.SchemaProvider;
import io.confluent.kafka.schemaregistry.storage.LogicalPolicyChecker;
import io.confluent.kafka.schemaregistry.storage.ProvenancePolicyChecker.PairBy;
import io.confluent.kafka.schemaregistry.utils.AppInfoParser;
import io.confluent.kafka.schemaregistry.utils.EnumRecommender;
import io.confluent.rest.metrics.RestMetricsContext;
import io.confluent.rest.NamedURI;
import io.confluent.rest.RestConfig;
import io.confluent.rest.RestConfigException;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileInputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.Properties;
import java.util.List;
import java.util.HashSet;
import java.util.Set;
import java.util.Map;
import java.util.Locale;
import java.util.Optional;

import static io.confluent.kafka.schemaregistry.client.rest.Versions.PREFERRED_RESPONSE_TYPES;
import static io.confluent.kafka.schemaregistry.client.rest.Versions.SCHEMA_REGISTRY_MOST_SPECIFIC_DEFAULT;
import static org.apache.kafka.common.config.ConfigDef.Range.atLeast;

public class SchemaRegistryConfig extends RestConfig {

  public static final String RESOURCE_LABEL_PREFIX = "resource.";
  public static final String RESOURCE_LABEL_GROUP_ID = RESOURCE_LABEL_PREFIX + "group.id";
  public static final String RESOURCE_LABEL_CLUSTER_ID = RESOURCE_LABEL_PREFIX + "cluster.id";
  public static final String RESOURCE_LABEL_TYPE = RESOURCE_LABEL_PREFIX + "type";
  public static final String RESOURCE_LABEL_VERSION = RESOURCE_LABEL_PREFIX + "version";
  public static final String RESOURCE_LABEL_COMMIT_ID = RESOURCE_LABEL_PREFIX + "commit.id";
  public static final String RESOURCE_CERT_LABEL_TYPE = RESOURCE_LABEL_PREFIX + "cert.type";
  public static final String RESOURCE_CERT_LABEL_NAME = RESOURCE_LABEL_PREFIX + "cert.name";

  private static final Logger log = LoggerFactory.getLogger(SchemaRegistryConfig.class);
  public static final String LISTENER_NAME_PREFIX = "listener.name.";

  private static final int SCHEMAREGISTRY_PORT_DEFAULT = 8081;
  // TODO: change this to "http://0.0.0.0:8081" when PORT_CONFIG is deleted.
  private static final String SCHEMAREGISTRY_LISTENERS_DEFAULT = "";

  public static final String SCHEMAREGISTRY_GROUP_ID_CONFIG = "schema.registry.group.id";

  @Deprecated
  public static final String KAFKASTORE_SECURITY_PROTOCOL_SSL = "SSL";
  @Deprecated
  public static final String KAFKASTORE_SECURITY_PROTOCOL_PLAINTEXT = "PLAINTEXT";

  @Deprecated
  public static final String KAFKASTORE_CONNECTION_URL_CONFIG = "kafkastore.connection.url";
  public static final String KAFKASTORE_BOOTSTRAP_SERVERS_CONFIG = "kafkastore.bootstrap.servers";
  public static final String KAFKASTORE_GROUP_ID_CONFIG = "kafkastore.group.id";
  /**
   * <code>kafkastore.topic</code>
   */
  public static final String KAFKASTORE_TOPIC_CONFIG = "kafkastore.topic";
  public static final String DEFAULT_KAFKASTORE_TOPIC = "_schemas";
  /**
   * <code>kafkastore.topic.skip.validation</code>
   */
  public static final String KAFKASTORE_TOPIC_SKIP_VALIDATION_CONFIG =
      "kafkastore.topic.skip.validation";
  public static final boolean DEFAULT_KAFKASTORE_TOPIC_SKIP_VALIDATION = false;
  /**
   * <code>kafkastore.topic.replication.factor</code>
   */
  public static final String KAFKASTORE_TOPIC_REPLICATION_FACTOR_CONFIG =
      "kafkastore.topic.replication.factor";
  public static final int DEFAULT_KAFKASTORE_TOPIC_REPLICATION_FACTOR = 3;
  /**
   * <code>kafkastore.write.max.retries</code>
   */
  public static final String KAFKASTORE_WRITE_MAX_RETRIES_CONFIG =
      "kafkastore.write.max.retries";
  public static final int DEFAULT_KAFKASTORE_WRITE_MAX_RETRIES = 5;
  /**
   * <code>kafkastore.timeout.ms</code>
   */
  public static final String KAFKASTORE_TIMEOUT_CONFIG = "kafkastore.timeout.ms";
  /**
   * <code>kafkastore.checkpoint.dir</code>
   */
  public static final String KAFKASTORE_CHECKPOINT_DIR_CONFIG = "kafkastore.checkpoint.dir";
  /**
   * <code>kafkastore.checkpoint.version</code>
   */
  public static final String KAFKASTORE_CHECKPOINT_VERSION_CONFIG = "kafkastore.checkpoint.version";
  /**
   * <code>kafkastore.init.timeout.ms</code>
   */
  public static final String KAFKASTORE_INIT_TIMEOUT_CONFIG = "kafkastore.init.timeout.ms";
  /**
   * <code>kafkastore.init.wait.for.reader</code>
   */
  public static final String KAFKASTORE_INIT_WAIT_FOR_READER_CONFIG =
      "kafkastore.init.wait.for.reader";
  /**
   * <code>kafkastore.update.handler</code>
   */
  public static final String KAFKASTORE_UPDATE_HANDLERS_CONFIG = "kafkastore.update.handlers";
  /**
   * <code>kafkagroup.rebalance.timeout.ms</code>
   */
  public static final String KAFKAGROUP_REBALANCE_TIMEOUT_MS_CONFIG =
      "kafkagroup.rebalance.timeout.ms";
  /**
   * <code>kafkagroup.session.timeout.ms</code>
   */
  public static final String KAFKAGROUP_SESSION_TIMEOUT_MS_CONFIG = "kafkagroup.session.timeout.ms";
  /**
   * <code>kafkagroup.heartbeat.interval.ms</code>
   */
  public static final String KAFKAGROUP_HEARTBEAT_INTERVAL_MS_CONFIG =
      "kafkagroup.heartbeat.interval.ms";

  /**
   * <code>leader.eligibility</code>*
   */
  @Deprecated
  public static final String MASTER_ELIGIBILITY = "master.eligibility";
  public static final String LEADER_ELIGIBILITY = "leader.eligibility";
  public static final boolean DEFAULT_LEADER_ELIGIBILITY = true;
  /**
   * <code>leader.connect.timeout.ms</code>*
   */
  public static final String LEADER_CONNECT_TIMEOUT_MS = "leader.connect.timeout.ms";
  public static final int DEFAULT_LEADER_CONNECT_TIMEOUT_MS = 60000;
  /**
   * <code>leader.read.timeout.ms</code>*
   */
  public static final String LEADER_READ_TIMEOUT_MS = "leader.read.timeout.ms";
  public static final int DEFAULT_LEADER_READ_TIMEOUT_MS = 60000;
  /**
   * <code>leader.connect.retries</code>*
   */
  public static final String LEADER_CONNECT_RETRIES = "leader.connect.retries";
  public static final int DEFAULT_LEADER_CONNECT_RETRIES = 0;
  /**
   * <code>leader.retries.wait.ms</code>*
   */
  public static final String LEADER_RETRIES_WAIT_MS = "leader.retries.wait.ms";
  public static final int DEFAULT_LEADER_RETRIES_WAIT_MS = 100;
  /**
   * <code>leader.retries.max.wait.ms</code>*
   */
  public static final String LEADER_RETRIES_MAX_WAIT_MS = "leader.retries.max.wait.ms";
  public static final int DEFAULT_LEADER_RETRIES_MAX_WAIT_MS = 1000;
  /**
   * <code>leader.election.delay</code>*
   */
  public static final String LEADER_ELECTION_DELAY = "leader.election.delay";
  public static final boolean DEFAULT_LEADER_ELECTION_DELAY = false;
  /**
   * <code>leader.election.sticky</code>*
   */
  public static final String LEADER_ELECTION_STICKY = "leader.election.sticky";
  public static final boolean DEFAULT_LEADER_ELECTION_STICKY = false;
  /**
   * <code>associations.enable</code>*
   */
  public static final String ASSOCIATIONS_ENABLE = "associations.enable";
  public static final boolean DEFAULT_ASSOCIATIONS_ENABLE = true;
  /**
   * <code>association.batch.mutate.limits.enabled</code>
   */
  public static final String ASSOCIATION_BATCH_MUTATE_LIMITS_ENABLED_CONFIG =
      "association.batch.mutate.limits.enabled";
  public static final boolean ASSOCIATION_BATCH_MUTATE_LIMITS_ENABLED_DEFAULT = false;
  /**
   * <code>association.batch.mutate.max.association.num.create.per.batch</code>
   */
  public static final String MAX_ASSOCIATION_NUM_CREATE_PER_MUTATE_BATCH_CONFIG =
      "association.batch.mutate.max.association.num.create.per.batch";
  public static final int MAX_ASSOCIATION_NUM_CREATE_PER_MUTATE_BATCH_DEFAULT = 2;
  /**
   * <code>association.batch.mutate.max.association.num.upsert.per.batch</code>
   */
  public static final String MAX_ASSOCIATION_NUM_UPSERT_PER_MUTATE_BATCH_CONFIG =
      "association.batch.mutate.max.association.num.upsert.per.batch";
  public static final int MAX_ASSOCIATION_NUM_UPSERT_PER_MUTATE_BATCH_DEFAULT = 2;
  /**
   * <code>association.batch.mutate.max.association.num.delete.per.batch</code>
   */
  public static final String MAX_ASSOCIATION_NUM_DELETE_PER_MUTATE_BATCH_CONFIG =
      "association.batch.mutate.max.association.num.delete.per.batch";
  public static final int MAX_ASSOCIATION_NUM_DELETE_PER_MUTATE_BATCH_DEFAULT = 2;
  /**
   * <code>association.batch.mutate.max.association.batch.payload.bytes</code>
   */
  public static final String MAX_ASSOCIATION_MUTATE_BATCH_PAYLOAD_BYTES_CONFIG =
      "association.batch.mutate.max.association.batch.payload.bytes";
  public static final int MAX_ASSOCIATION_MUTATE_BATCH_PAYLOAD_BYTES_DEFAULT = 1_048_576;
  /**
   * <code>association.batch.get.limits.enabled</code>
   */
  public static final String ASSOCIATION_BATCH_GET_LIMITS_ENABLED_CONFIG =
      "association.batch.get.limits.enabled";
  public static final boolean ASSOCIATION_BATCH_GET_LIMITS_ENABLED_DEFAULT = false;
  /**
   * <code>association.batch.get.max.association.num.per.batch</code>
   */
  public static final String MAX_ASSOCIATION_NUM_PER_GET_BATCH_CONFIG =
      "association.batch.get.max.association.num.per.batch";
  public static final int MAX_ASSOCIATION_NUM_PER_GET_BATCH_DEFAULT = 2;
  /**
   * <code>association.batch.get.max.association.batch.payload.bytes</code>
   */
  public static final String MAX_ASSOCIATION_GET_BATCH_PAYLOAD_BYTES_CONFIG =
      "association.batch.get.max.association.batch.payload.bytes";
  public static final int MAX_ASSOCIATION_GET_BATCH_PAYLOAD_BYTES_DEFAULT = 1_048_576;
  /**
   * <code>association.delete.async.threads</code>
   */
  public static final String ASSOCIATION_DELETE_ASYNC_THREADS_CONFIG =
      "association.delete.async.threads";
  public static final int ASSOCIATION_DELETE_ASYNC_THREADS_DEFAULT = 4;
  /**
   * <code>mode.mutability</code>*
   */
  public static final String MODE_MUTABILITY = "mode.mutability";
  public static final boolean DEFAULT_MODE_MUTABILITY = true;
  /**
   * <code>host.name</code>
   */
  public static final String HOST_NAME_CONFIG = "host.name";

  public static final String HOST_PORT_CONFIG = "host.port";

  public static final String SCHEMA_PROVIDERS_CONFIG = SchemaProvider.SCHEMA_PROVIDERS_PREFIX;

  /**
   * <code>schema.compatibility.level</code>
   */
  @Deprecated
  public static final String COMPATIBILITY_CONFIG = "avro.compatibility.level";
  public static final String SCHEMA_COMPATIBILITY_CONFIG = "schema.compatibility.level";

  public static final String SCHEMA_VALIDATE_FIELDS_CONFIG = "schema.validate.fields";
  public static final boolean SCHEMA_VALIDATE_FIELDS_DEFAULT = false;

  public static final String SCHEMA_VALIDATE_NEW_SCHEMAS_CONFIG = "schema.validate.new.schemas";
  public static final boolean SCHEMA_VALIDATE_NEW_SCHEMAS_DEFAULT = true;

  public static final String SCHEMA_LOGICAL_CHECKS_CONFIG = "schema.logical.checks";

  public static final String PROVENANCE_FIELD_PAIRING_CONFIG = "provenance.field.pairing";
  public static final String PROVENANCE_FIELD_PAIRING_DEFAULT = PairBy.NAME.name();

  public static final String SCHEMA_REJECT_EMPTY_SUBJECT_CONFIG = "schema.reject.empty.subject";
  public static final boolean SCHEMA_REJECT_EMPTY_SUBJECT_DEFAULT = false;

  public static final String REFERENCE_VERSIONS_STRICT_CONFIG =
      SCHEMA_PROVIDERS_CONFIG + "." + AbstractSchemaProvider.REFERENCE_VERSIONS_STRICT_CONFIG;
  public static final boolean REFERENCE_VERSIONS_STRICT_DEFAULT = false;

  public static final String SCHEMA_PROVIDERS_JSON_FETCH_REMOTE_REFS_CONFIG =
      "schema.providers.json.fetch.remote.schemas";
  public static final boolean SCHEMA_PROVIDERS_JSON_FETCH_REMOTE_REFS_DEFAULT = true;
  protected static final String SCHEMA_PROVIDERS_JSON_FETCH_REMOTE_REFS_DOC =
      "Determines whether the JSON Schema provider may fetch remote schema references. If "
      + "false, a newly registered JSON Schema must resolve its references from the registered "
      + "references, the classpath, local files, or the prepopulated meta-schemas, and any "
      + "attempt to fetch a remote URL (e.g. http, https, ftp, jar, or file with a host) is "
      + "rejected. The check applies to all schema parsing, including validation against "
      + "already-stored schemas.";
  /**
   * <code>schema.cache.size</code>
   */
  public static final String SCHEMA_CACHE_SIZE_CONFIG = "schema.cache.size";
  public static final int SCHEMA_CACHE_SIZE_DEFAULT = 1000;

  /**
   * <code>schema.cache.expiry.secs</code>
   */
  public static final String SCHEMA_CACHE_EXPIRY_SECS_CONFIG = "schema.cache.expiry.secs";
  public static final int SCHEMA_CACHE_EXPIRY_SECS_DEFAULT = 300;

  /**
   * <code>schema.missing.cache.size</code>
   */
  public static final String SCHEMA_MISSING_CACHE_SIZE_CONFIG = "schema.missing.cache.size";
  public static final int SCHEMA_MISSING_CACHE_SIZE_DEFAULT = 100000;

  /**
   * <code>schema.missing.cache.expiry.secs</code>
   */
  public static final String SCHEMA_MISSING_CACHE_EXPIRY_SECS_CONFIG =
      "schema.missing.cache.expiry.secs";
  public static final int SCHEMA_MISSING_CACHE_EXPIRY_SECS_DEFAULT = 300;

  /**
   * <code>size.limit.handler.enabled</code>
   */
  public static final String SIZE_LIMIT_FILTER_ENABLED_CONFIG = "size.limit.filter.enabled";
  public static final boolean SIZE_LIMIT_FILTER_ENABLED_DEFAULT = false;

  /**
   * <code>max.body.size</code>
   */
  public static final String MAX_REQ_BODY_SIZE_CONFIG = "size.limit.filter.max.request.body.size";
  public static final int MAX_REQ_BODY_SIZE_DEFAULT = 1048576; // 1MB


  /**
   * <code>schema.canonicalize.on.consume</code>
   */
  public static final String SCHEMA_CANONICALIZE_ON_CONSUME_CONFIG =
      "schema.canonicalize.on.consume";

  /**
   * <code>schema.search.default.limit</code>
   */
  public static final String SCHEMA_SEARCH_DEFAULT_LIMIT_CONFIG = "schema.search.default.limit";
  public static final int SCHEMA_SEARCH_DEFAULT_LIMIT_DEFAULT = 1000;

  /**
   * <code>schema.search.max.limit</code>
   */
  public static final String SCHEMA_SEARCH_MAX_LIMIT_CONFIG = "schema.search.max.limit";
  public static final int SCHEMA_SEARCH_MAX_LIMIT_DEFAULT = 1000;

  /**
   * <code>subject.version.search.default.limit</code>
   */
  public static final String SUBJECT_VERSION_SEARCH_DEFAULT_LIMIT_CONFIG =
          "subject.version.search.default.limit";
  public static final int SUBJECT_VERSION_SEARCH_DEFAULT_LIMIT_DEFAULT = Integer.MAX_VALUE;

  /**
   * <code>provenance.interior.max.versions</code>
   */
  public static final String PROVENANCE_INTERIOR_MAX_VERSIONS_CONFIG =
          "provenance.interior.max.versions";
  public static final int PROVENANCE_INTERIOR_MAX_VERSIONS_DEFAULT = 100;

  /**
   * <code>subject.version.search.max.limit</code>
   */
  public static final String SUBJECT_VERSION_SEARCH_MAX_LIMIT_CONFIG =
          "subject.version.search.max.limit";
  public static final int SUBJECT_VERSION_SEARCH_MAX_LIMIT_DEFAULT = Integer.MAX_VALUE;

  /**
   * <code>context.search.default.limit</code>
   */
  public static final String CONTEXT_SEARCH_DEFAULT_LIMIT_CONFIG = "context.search.default.limit";
  public static final int CONTEXT_SEARCH_DEFAULT_LIMIT_DEFAULT = Integer.MAX_VALUE;

  /**
   * <code>context.search.max.limit</code>
   */
  public static final String CONTEXT_SEARCH_MAX_LIMIT_CONFIG = "context.search.max.limit";
  public static final int CONTEXT_SEARCH_MAX_LIMIT_DEFAULT = Integer.MAX_VALUE;

  /**
   * <code>subject.search.default.limit</code>
   */
  public static final String SUBJECT_SEARCH_DEFAULT_LIMIT_CONFIG = "subject.search.default.limit";
  public static final int SUBJECT_SEARCH_DEFAULT_LIMIT_DEFAULT = Integer.MAX_VALUE;
  /**
   * <code>subject.search.max.limit</code>
   */
  public static final String SUBJECT_SEARCH_MAX_LIMIT_CONFIG = "subject.search.max.limit";
  public static final int SUBJECT_SEARCH_MAX_LIMIT_DEFAULT = Integer.MAX_VALUE;

  public static final String METADATA_ENCODER_SECRET_CONFIG = "metadata.encoder.secret";
  public static final String METADATA_ENCODER_OLD_SECRET_CONFIG = "metadata.encoder.old.secret";

  public static final String METADATA_ENCODER_TOPIC_CONFIG = "metadata.encoder.topic";
  public static final String METADATA_ENCODER_TOPIC_DEFAULT = "_schema_encoders";

  public static final String METADATA_ENCODER_SECRET_STRICT_VALIDATION_CONFIG =
      "metadata.encoder.secret.strict.validation";
  public static final boolean METADATA_ENCODER_SECRET_STRICT_VALIDATION_DEFAULT = false;

  public static final String ENABLE_STORE_HEALTH_CHECK = "enable.store.health.check";
  public static final boolean DEFAULT_ENABLE_STORE_HEALTH_CHECK = false;

  public static final String KAFKASTORE_SECURITY_PROTOCOL_CONFIG =
      "kafkastore.security.protocol";
  public static final String KAFKASTORE_SSL_TRUSTSTORE_LOCATION_CONFIG =
      "kafkastore.ssl.truststore.location";
  public static final String KAFKASTORE_SSL_TRUSTSTORE_PASSWORD_CONFIG =
      "kafkastore.ssl.truststore.password";
  public static final String KAFKASTORE_SSL_KEYSTORE_LOCATION_CONFIG =
      "kafkastore.ssl.keystore.location";
  public static final String KAFKASTORE_SSL_TRUSTSTORE_TYPE_CONFIG =
      "kafkastore.ssl.truststore.type";
  public static final String KAFKASTORE_SSL_TRUSTMANAGER_ALGORITHM_CONFIG =
      "kafkastore.ssl.trustmanager.algorithm";
  public static final String KAFKASTORE_SSL_KEYSTORE_PASSWORD_CONFIG =
      "kafkastore.ssl.keystore.password";
  public static final String KAFKASTORE_SSL_KEYSTORE_TYPE_CONFIG =
      "kafkastore.ssl.keystore.type";
  public static final String KAFKASTORE_SSL_KEYMANAGER_ALGORITHM_CONFIG =
      "kafkastore.ssl.keymanager.algorithm";
  public static final String KAFKASTORE_SSL_KEY_PASSWORD_CONFIG =
      "kafkastore.ssl.key.password";
  public static final String KAFKASTORE_SSL_ENABLED_PROTOCOLS_CONFIG =
      "kafkastore.ssl.enabled.protocols";
  public static final String KAFKASTORE_SSL_PROTOCOL_CONFIG =
      "kafkastore.ssl.protocol";
  public static final String KAFKASTORE_SSL_PROVIDER_CONFIG =
      "kafkastore.ssl.provider";
  public static final String KAFKASTORE_SSL_CIPHER_SUITES_CONFIG =
      "kafkastore.ssl.cipher.suites";
  public static final String KAFKASTORE_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG =
      "kafkastore.ssl.endpoint.identification.algorithm";
  public static final String KAFKASTORE_SASL_KERBEROS_SERVICE_NAME_CONFIG =
      "kafkastore.sasl.kerberos.service.name";
  public static final String KAFKASTORE_SASL_MECHANISM_CONFIG =
      "kafkastore.sasl.mechanism";
  public static final String KAFKASTORE_SASL_KERBEROS_KINIT_CMD_CONFIG =
      "kafkastore.sasl.kerberos.kinit.cmd";
  public static final String KAFKASTORE_SASL_KERBEROS_MIN_TIME_BEFORE_RELOGIN_CONFIG =
      "kafkastore.sasl.kerberos.min.time.before.relogin";
  public static final String KAFKASTORE_SASL_KERBEROS_TICKET_RENEW_JITTER_CONFIG =
      "kafkastore.sasl.kerberos.ticket.renew.jitter";
  public static final String KAFKASTORE_SASL_KERBEROS_TICKET_RENEW_WINDOW_FACTOR_CONFIG =
      "kafkastore.sasl.kerberos.ticket.renew.window.factor";
  @Deprecated
  public static final String SCHEMAREGISTRY_RESOURCE_EXTENSION_CONFIG =
      "schema.registry.resource.extension.class";
  public static final String INIT_RESOURCE_EXTENSION_CONFIG =
      "init.resource.extension.class";
  public static final String RESOURCE_EXTENSION_CONFIG =
      "resource.extension.class";
  public static final String ENABLE_FIPS_CONFIG =
      "enable.fips";
  public static final String ENABLE_FIPS_MODE_CONFIG =
      "enable.fips.mode";
  public static final String ENABLE_FIPS_MODE_CONFIG_DEFAULT =
      "fips-140-3";
  public static final String RESOURCE_STATIC_LOCATIONS_CONFIG =
      "resource.static.locations";
  @Deprecated
  public static final String SCHEMAREGISTRY_INTER_INSTANCE_PROTOCOL_CONFIG =
      "schema.registry.inter.instance.protocol";
  public static final String INTER_INSTANCE_PROTOCOL_CONFIG =
      "inter.instance.protocol";
  public static final String INTER_INSTANCE_HEADERS_WHITELIST_CONFIG =
      "inter.instance.headers.whitelist";
  public static final String INTER_INSTANCE_LISTENER_NAME_CONFIG =
      "inter.instance.listener.name";

  protected static final String SCHEMAREGISTRY_GROUP_ID_DOC =
      "Use this setting to override the group.id for the Kafka group used when Kafka is used for "
      + "leader election.\n"
      + "Without this configuration, group.id will be \"schema-registry\". If you want to run "
      + "more than one schema registry cluster against a single Kafka cluster you should make "
      + "this setting unique for each cluster.";

  protected static final String KAFKASTORE_CONNECTION_URL_DOC =
      "ZooKeeper URL for the Kafka cluster";
  protected static final String KAFKASTORE_BOOTSTRAP_SERVERS_DOC =
      "A list of Kafka brokers to connect to. For example, "
      + "`PLAINTEXT://hostname:9092,SSL://hostname2:9092`\n"
      + "\n"
      + "The Kafka cluster containing these "
      + "bootstrap servers will be used both to coordinate schema registry instances (leader "
      + "election) and store schema data.";
  protected static final String KAFKASTORE_GROUP_ID_DOC =
      "Use this setting to override the group.id for the KafkaStore consumer.\n"
      + "This setting can become important when security is enabled, to ensure stability over "
      + "the schema registry consumer's group.id\n"
      + "Without this configuration, group.id will be \"schema-registry-<host>-<port>\"";
  protected static final String KAFKASTORE_TOPIC_DOC =
      "The durable single partition topic that acts"
      + "as the durable log for the data";
  protected static final String KAFKASTORE_TOPIC_SKIP_VALIDATION_DOC =
      "Whether schema registry should skip validation & creation of topics on boot.";
  protected static final String KAFKASTORE_TOPIC_REPLICATION_FACTOR_DOC =
      "The desired replication factor of the schema topic. The actual replication factor "
      + "will be the smaller of this value and the number of live Kafka brokers.";
  protected static final String KAFKASTORE_WRITE_RETRIES_DOC =
      "Retry a failed register schema request to the underlying Kafka store up to this many times, "
      + " for example in case of a conflicting schema ID.";
  protected static final String KAFKASTORE_INIT_TIMEOUT_DOC =
      "The timeout for initialization of the Kafka store, including creation of the Kafka topic "
      + "that stores schema data.";
  protected static final String KAFKASTORE_INIT_WAIT_FOR_READER_DOC =
      "If true, Kafka store initialization and leader election will wait for the Kafka reader to "
      + "reach the last offset.";
  protected static final String KAFKASTORE_CHECKPOINT_DIR_DOC =
      "For persistent stores, the directory in which to store offset checkpoints.";
  protected static final String KAFKASTORE_CHECKPOINT_VERSION_DOC =
      "For persistent stores, the version of the checkpoint offset file.";
  protected static final String KAFKASTORE_TIMEOUT_DOC =
      "The timeout for an operation on the Kafka store";
  protected static final String KAFKASTORE_UPDATE_HANDLERS_DOC =
      "  A list of classes to use as StoreUpdateHandler. Implementing the interface "
          + "<code>StoreUpdateHandler</code> allows you to handle Kafka store update events.";
  protected static final String KAFKAGROUP_REBALANCE_TIMEOUT_DOC =
      "The maximum allowed time for each worker to join the group once a rebalance has begun.";
  protected static final String KAFKAGROUP_SESSION_TIMEOUT_DOC =
      "The timeout used to detect client failures when using Kafka's group management facility.";
  protected static final String KAFKAGROUP_HEARTBEAT_INTERVAL_DOC =
      "The expected time between heartbeats to the consumer coordinator when using "
          + "Kafka's group management facilities.";
  protected static final String HOST_DOC =
      "The host name. Make sure to set this if running SchemaRegistry "
      + "with multiple nodes. This name is also used in the endpoint for inter instance "
      + "communication";
  protected static final String HOST_PORT_DOC =
      "The host port. This port is used in the endpoint for inter instance communication";
  protected static final String SCHEMA_PROVIDERS_DOC =
      "  A list of classes to use as SchemaProvider. Implementing the interface "
          + "<code>SchemaProvider</code> allows you to add custom schema types to Schema Registry.";
  protected static final String COMPATIBILITY_DOC =
      "The compatibility type. Valid values are: "
      + "none (new schema can be any valid schema), "
      + "backward (new schema can read data produced by latest registered schema), "
      + "forward (latest registered schema can read data produced by the new schema), "
      + "full (new schema is backward and forward compatible with latest registered schema), "
      + "backward_transitive (new schema is backward compatible with all previous versions), "
      + "forward_transitive (new schema is forward compatible with all previous versions), "
      + "full_transitive (new schema is backward and forward compatible with all previous "
      + "versions)";
  protected static final String VALIDATE_FIELDS_DOC = "Determines whether field validation is "
      + "enabled or not. If enabled, it checks whether any top level fields conflict with the "
      + "reserved fields in metadata. It also checks for the presence of any field names "
      + "beginning with $$";
  protected static final String LOGICAL_CHECKS_DOC = "Which compatibility checks "
      + "compatibilityPolicy=LOGICAL or LOGICAL_V3 runs, as a comma-separated list of +CHECK to "
      + "enable a check and -CHECK to disable it, e.g. -FIELD_DELETED. A check not listed keeps "
      + "its default: every check is enabled.";
  protected static final String PROVENANCE_FIELD_PAIRING_DOC = "How the provenance check of "
      + "compatibilityPolicy=LOGICAL or LOGICAL_V3 pairs the fields of a version with those of the "
      + "versions it is checked against: NAME pairs them by name, as without provenance, and "
      + "CHECK_ID by provenance check id.";
  protected static final String VALIDATE_NEW_SCHEMAS_DOC = "Determines whether validation for new "
      + "schemas is enabled or not. If enabled, it validates both namespaces and defaults in Avro.";
  protected static final String REJECT_EMPTY_SUBJECT_DOC =
      "If true, reject schema registration requests whose subject name is the empty string. "
      + "Defaults to false to preserve backward compatibility with existing deployments that "
      + "may have schemas registered under an empty subject.";
  protected static final String REFERENCE_VERSIONS_STRICT_DOC =
      "If true, reject schema registration when the reference graph contains the same "
      + "reference name at different versions. This prevents conflicting type definitions "
      + "from coexisting in the resolved schema graph. Defaults to false.";
  protected static final String SCHEMA_CACHE_SIZE_DOC =
      "The maximum size of the schema cache.";
  protected static final String SCHEMA_CACHE_EXPIRY_SECS_DOC =
      "The expiration in seconds for entries accessed in the cache.";
  protected static final String SCHEMA_MISSING_CACHE_SIZE_DOC =
      "The maximum number of schema lookups under a subject that found no match to remember, so "
      + "that repeating one returns 404 without searching the subject's versions again. "
      + "A remembered miss is dropped once any change to its tenant is read from the schemas "
      + "topic. Only applies to a Kafka-backed schema registry; 0 disables the cache.";
  protected static final String SCHEMA_MISSING_CACHE_EXPIRY_SECS_DOC =
      "The time in seconds after it is stored that a remembered schema lookup miss expires, "
      + "even if no change to its tenant has been read.";
  protected static final String SIZE_LIMIT_HANDLER_ENABLED_DOC =
      "Enable the size limit handler to enforce request body size limits. "
      + "When enabled, requests exceeding the configured size will be rejected.";
  protected static final String MAX_REQ_BODY_SIZE_DOC =
      "Maximum size in bytes for HTTP request and response bodies. "
      + "Requests exceeding this limit will be rejected with HTTP 413.";
  protected static final String SCHEMA_CANONICALIZE_ON_CONSUME_DOC =
      "A list of schema types to canonicalize on consume, to be used if canonicalization changes.";
  protected static final String SCHEMA_SEARCH_DEFAULT_LIMIT_DOC =
      "The default limit for schema searches.";
  protected static final String SCHEMA_SEARCH_MAX_LIMIT_DOC =
      "The max limit for schema searches.";
  protected static final String CONTEXT_SEARCH_DEFAULT_LIMIT_DOC =
      "The default limit for context searches.";
  protected static final String CONTEXT_SEARCH_MAX_LIMIT_DOC =
      "The max limit for context searches.";
  protected static final String SUBJECT_VERSION_SEARCH_DEFAULT_LIMIT_DOC =
      "The default limit for subject version searches.";
  protected static final String SUBJECT_VERSION_SEARCH_MAX_LIMIT_DOC =
      "The max limit for subject version searches.";
  protected static final String PROVENANCE_INTERIOR_MAX_VERSIONS_DOC =
      "The most versions a provenance request with includeInterior may cover. A longer history is "
      + "read in ranges overlapping by one version, whose shared version joins their ids.";
  protected static final String SUBJECT_SEARCH_DEFAULT_LIMIT_DOC =
      "The default limit for subject searches.";
  protected static final String SUBJECT_SEARCH_MAX_LIMIT_DOC =
      "The max limit for subject searches.";
  protected static final String METADATA_ENCODER_SECRET_DOC =
      "The secret used to encrypt and decrypt encoder keysets. "
      + "Use a random string with high entropy.";
  protected static final String METADATA_ENCODER_OLD_SECRET_DOC =
      "The old secret that was used to encrypt and decrypt encoder keysets.  This is only "
      + "required when the secret is updated. If specified, all keysets are decrypted using this "
      + "old secret and re-encrypted using the new secret.";
  protected static final String METADATA_ENCODER_TOPIC_DOC =
      "The durable single partition topic that acts as the durable log for the encoder keysets.";
  protected static final String METADATA_ENCODER_SECRET_STRICT_VALIDATION_DOC =
      "When true, treat an empty encoder secret the same as a missing secret (disable the encoder "
      + "service). This prevents silent data corruption when the secret file is not yet mounted "
      + "at startup.";
  protected static final String LEADER_ELIGIBILITY_DOC =
      "If true, this node can participate in leader election. In a multi-colo setup, turn this off "
      + "for clusters in the follower data center.";
  protected static final String LEADER_CONNECT_TIMEOUT_MS_DOC =
      "The timeout for connections when forwarding requests to the leader.";
  protected static final String LEADER_READ_TIMEOUT_MS_DOC =
      "The timeout for reading responses after forwarding requests to the leader.";
  protected static final String LEADER_CONNECT_RETRIES_DOC =
      "The maximum number of times a request forwarded to the leader is retried on a transient "
      + "connection failure (e.g. connection refused or connect timed out), such as during a "
      + "rolling restart when the leader is briefly unreachable. Defaults to 0 (disabled); set to "
      + "a positive value to enable retries.";
  protected static final String LEADER_RETRIES_WAIT_MS_DOC =
      "The initial wait, in milliseconds, before retrying a request forwarded to the leader. "
      + "Subsequent retries back off exponentially with jitter up to " + LEADER_RETRIES_MAX_WAIT_MS
      + ".";
  protected static final String LEADER_RETRIES_MAX_WAIT_MS_DOC =
      "The maximum wait, in milliseconds, between retries of a request forwarded to the leader.";
  protected static final String LEADER_ELECTION_DELAY_DOC =
      "Whether to delay leader election until after initialization.";
  protected static final String LEADER_ELECTION_STICKY_DOC =
      "If true, leader election will prefer to keep the current leader if possible. This is a "
      + "cluster wide setting i.e all nodes should have either true or false.";
  protected static final String ASSOCIATIONS_ENABLE_DOC =
      "If true, enable support for associations between resources and subjects.";
  protected static final String ASSOCIATION_BATCH_MUTATE_LIMITS_ENABLED_DOC =
      "If true, enforce " + MAX_ASSOCIATION_NUM_CREATE_PER_MUTATE_BATCH_CONFIG + ", "
      + MAX_ASSOCIATION_NUM_UPSERT_PER_MUTATE_BATCH_CONFIG + ", "
      + MAX_ASSOCIATION_NUM_DELETE_PER_MUTATE_BATCH_CONFIG + ", and "
      + MAX_ASSOCIATION_MUTATE_BATCH_PAYLOAD_BYTES_CONFIG + " on the Associations batchMutate API, "
      + "including dry runs, whether or not the request has inline schemas. When false (the "
      + "default), batchMutate requests are never rejected for exceeding these limits.";
  protected static final String MAX_ASSOCIATION_NUM_CREATE_PER_MUTATE_BATCH_DOC =
      "Maximum number of CREATE association operations in an Associations batchMutate request, "
      + "counted across all topics in the request. Each operation type is limited separately. "
      + "Not enforced when " + ASSOCIATION_BATCH_MUTATE_LIMITS_ENABLED_CONFIG + " is false.";
  protected static final String MAX_ASSOCIATION_NUM_UPSERT_PER_MUTATE_BATCH_DOC =
      "Maximum number of UPSERT association operations in an Associations batchMutate request, "
      + "counted across all topics in the request. Each operation type is limited separately. "
      + "Not enforced when " + ASSOCIATION_BATCH_MUTATE_LIMITS_ENABLED_CONFIG + " is false.";
  protected static final String MAX_ASSOCIATION_NUM_DELETE_PER_MUTATE_BATCH_DOC =
      "Maximum number of DELETE association operations in an Associations batchMutate request, "
      + "counted across all topics in the request. Only DELETE operations on associations that "
      + "exist are counted. Each operation type is limited separately. Not enforced when "
      + ASSOCIATION_BATCH_MUTATE_LIMITS_ENABLED_CONFIG + " is false.";
  protected static final String MAX_ASSOCIATION_MUTATE_BATCH_PAYLOAD_BYTES_DOC =
      "Maximum size in bytes of an entire Associations batchMutate request, measured as its "
      + "re-serialized JSON. Not enforced when " + ASSOCIATION_BATCH_MUTATE_LIMITS_ENABLED_CONFIG
      + " is false.";
  protected static final String ASSOCIATION_BATCH_GET_LIMITS_ENABLED_DOC =
      "If true, enforce " + MAX_ASSOCIATION_NUM_PER_GET_BATCH_CONFIG + " and "
      + MAX_ASSOCIATION_GET_BATCH_PAYLOAD_BYTES_CONFIG + " on the Associations batchGet API, "
      + "whatever the value of its includeSchemas parameter. When false (the default), "
      + "batchGet requests are never rejected for exceeding these limits.";
  protected static final String MAX_ASSOCIATION_NUM_PER_GET_BATCH_DOC =
      "Maximum number of associations an Associations batchGet request may retrieve, counted "
      + "across all entries in the request. Only associations that exist are counted, so an "
      + "entry for a topic without associations counts as zero. Not enforced when "
      + ASSOCIATION_BATCH_GET_LIMITS_ENABLED_CONFIG + " is false.";
  protected static final String MAX_ASSOCIATION_GET_BATCH_PAYLOAD_BYTES_DOC =
      "Maximum size in bytes of an entire Associations batchGet request, measured as its "
      + "re-serialized JSON. Not enforced when " + ASSOCIATION_BATCH_GET_LIMITS_ENABLED_CONFIG
      + " is false.";
  protected static final String ASSOCIATION_DELETE_ASYNC_THREADS_DOC =
      "Number of threads the leader uses to run cascaded subject deletes queued by "
      + "DELETE /associations/resources/{resourceId} with async=true, and by delete operations "
      + "in POST /associations:batchMutate requests with async=true. Deletes that share a "
      + "store lock run one at a time, in the order they were queued. In a single-tenant "
      + "deployment all deletes share one store lock and run one at a time, regardless of "
      + "this setting.";
  protected static final String MODE_MUTABILITY_DOC =
      "If true, this node will allow mode changes if it is the leader.";
  protected static final String ENABLE_STORE_HEALTH_CHECK_DOC =
      "If true, health check will call the local storage.";
  protected static final String KAFKASTORE_SECURITY_PROTOCOL_DOC =
      "The security protocol to use when connecting with Kafka, the underlying persistent storage. "
      + "Values can be `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, or `SASL_SSL`.";
  protected static final String KAFKASTORE_SSL_TRUSTSTORE_LOCATION_DOC =
      "The location of the SSL trust store file.";
  protected static final String KAFKASTORE_SSL_TRUSTSTORE_PASSWORD_DOC =
      "The password to access the trust store.";
  protected static final String KAFAKSTORE_SSL_TRUSTSTORE_TYPE_DOC =
      "The file format of the trust store.";
  protected static final String KAFKASTORE_SSL_TRUSTMANAGER_ALGORITHM_DOC =
      "The algorithm used by the trust manager factory for SSL connections.";
  protected static final String KAFKASTORE_SSL_KEYSTORE_LOCATION_DOC =
      "The location of the SSL keystore file.";
  protected static final String KAFKASTORE_SSL_KEYSTORE_PASSWORD_DOC =
      "The password to access the keystore.";
  protected static final String KAFAKSTORE_SSL_KEYSTORE_TYPE_DOC =
      "The file format of the keystore.";
  protected static final String KAFKASTORE_SSL_KEYMANAGER_ALGORITHM_DOC =
      "The algorithm used by key manager factory for SSL connections.";
  protected static final String KAFKASTORE_SSL_KEY_PASSWORD_DOC =
      "The password of the key contained in the keystore.";
  protected static final String KAFAKSTORE_SSL_ENABLED_PROTOCOLS_DOC =
      "Protocols enabled for SSL connections.";
  protected static final String KAFAKSTORE_SSL_PROTOCOL_DOC =
      "The SSL protocol used.";
  protected static final String KAFAKSTORE_SSL_PROVIDER_DOC =
      "The name of the security provider used for SSL.";
  protected static final String KAFKASTORE_SSL_CIPHER_SUITES_DOC =
      "A list of cipher suites used for SSL.";
  protected static final String
      KAFKASTORE_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_DOC =
      "The endpoint identification algorithm to validate the server hostname using the server "
      + "certificate.";
  public static final String
      KAFKASTORE_SASL_KERBEROS_SERVICE_NAME_DOC =
      "The Kerberos principal name that the Kafka client runs as. This can be defined either in "
      + "the JAAS "
      + "config file or here.";
  public static final String KAFKASTORE_SASL_MECHANISM_DOC =
      "The SASL mechanism used for Kafka connections. GSSAPI is the default.";
  public static final String KAFKASTORE_SASL_KERBEROS_KINIT_CMD_DOC =
      "The Kerberos kinit command path.";
  public static final String KAFKASTORE_SASL_KERBEROS_MIN_TIME_BEFORE_RELOGIN_DOC =
      "The login time between refresh attempts.";
  public static final String KAFKASTORE_SASL_KERBEROS_TICKET_RENEW_JITTER_DOC =
      "The percentage of random jitter added to the renewal time.";
  public static final String
      KAFKASTORE_SASL_KERBEROS_TICKET_RENEW_WINDOW_FACTOR_DOC =
      "Login thread will sleep until the specified window factor of time from last refresh to "
      + "ticket's expiry has "
      + "been reached, at which time it will try to renew the ticket.";
  protected static final String ENABLE_FIPS_DOC =
      "Enable FIPS mode on the server. If FIPS mode is enabled, broker listener security protocols,"
      + " TLS versions and cipher suites will be validated based on FIPS compliance requirement.";
  protected static final String ENABLE_FIPS_MODE_DOC =
      "The FIPS mode to enable on the server. Valid values are 'fips-140-2' and 'fips-140-3'."
      + " This config is only applicable when FIPS is enabled.";
  protected static final String SCHEMAREGISTRY_RESOURCE_EXTENSION_DOC =
      "  A list of classes to use as SchemaRegistryResourceExtension. Implementing the interface "
      + " <code>SchemaRegistryResourceExtension</code> allows you to inject user defined resources "
      + " like filters to Schema Registry. Typically used to add custom capability like logging, "
      + " security, etc. The schema.registry.resource.extension.class name is deprecated; "
      + "prefer using resource.extension.class instead.";
  protected static final String INIT_RESOURCE_EXTENSION_DOC =
      "  A list of classes to use as SchemaRegistryResourceExtension. Implementing the interface "
      + " <code>SchemaRegistryResourceExtension</code> allows you to inject user defined resources "
      + " to Schema Registry. These resources will be injected before Schema Registry is "
      + "initialized.";
  protected static final String RESOURCE_STATIC_LOCATIONS_DOC =
      "  A list of classpath resources containing static resources to serve using the default "
          + "servlet.";
  protected static final String SCHEMAREGISTRY_INTER_INSTANCE_PROTOCOL_DOC =
      "The protocol used while making calls between the instances of schema registry. The follower "
      + "to leader node calls for writes and deletes will use the specified protocol. The default "
      + "value would be `http`. When `https` is set, `ssl.keystore.` and "
      + "`ssl.truststore.` configs are used while making the call. If this config and "
      + " inter.instance.listener.name are both set, inter.instance.listener.name takes precedence."
      + "schema.registry.inter.instance.protocol name is deprecated; prefer using "
      + "inter.instance.protocol instead.";
  protected static final String INTER_INSTANCE_HEADERS_WHITELIST_DOC
      = "A list of ``http`` headers to forward from follower to leader, "
      + "in addition to ``Content-Type``, ``Accept``, ``Authorization``, ``X-Request-ID``.";
  protected static final String INTER_INSTANCE_LISTENER_NAME_DOC
      = "Name of listener used for communication between schema registry instances. If this value "
      + "is unset, the listener used is defined by inter.instance.protocol. If both properties "
      + "are set at the same time, inter.instance.listener.name takes precedence.";
  private static final String COMPATIBILITY_DEFAULT = "backward";
  private static final String METRICS_JMX_PREFIX_DEFAULT_OVERRIDE = "kafka.schema.registry";

  // rest-utils request.timeout.ms: blanket wall-clock cap after which a request is aborted with
  // an HTTP 504. Defaulted here (overridable) so a single slow request cannot hold a Jetty
  // worker thread indefinitely (see INC-11350). The key is referenced as a literal so this
  // compiles against rest-utils versions that predate the config; it is honored once rest-utils
  // is upgraded to a version that defines it. The default is injected only into the config
  // passed up to RestConfig (so the Jetty layer sees it); it is deliberately kept out of
  // originalProperties so it never reaches Kafka clients, where "request.timeout.ms" is a
  // distinct client setting.
  private static final String REQUEST_TIMEOUT_MS_CONFIG = "request.timeout.ms";
  private static final String REQUEST_TIMEOUT_MS_DEFAULT = "600000"; // 10 minutes

  // rest-utils request.timeout.interrupt.enable: on timeout, also interrupt the worker thread.
  // Enabled here so a timed-out request (e.g. a slow leader-forward or a runaway JSON schema
  // compatibility check) can be reclaimed, not just abandoned. Same literal-key / inject-only-
  // into-RestConfig handling as request.timeout.ms above.
  private static final String REQUEST_TIMEOUT_INTERRUPT_ENABLE_CONFIG =
      "request.timeout.interrupt.enable";
  private static final String REQUEST_TIMEOUT_INTERRUPT_ENABLE_DEFAULT = "true";

  private static final ConfigDef config;

  public static final String HTTPS = "https";
  public static final String HTTP = "http";

  private final Properties originalProperties;

  static {
    config = baseSchemaRegistryConfigDef();
  }

  public static ConfigDef baseSchemaRegistryConfigDef() {

    return baseConfigDef(
        SCHEMAREGISTRY_PORT_DEFAULT,
        SCHEMAREGISTRY_LISTENERS_DEFAULT,
        String.join("," , PREFERRED_RESPONSE_TYPES),
        SCHEMA_REGISTRY_MOST_SPECIFIC_DEFAULT,
        METRICS_JMX_PREFIX_DEFAULT_OVERRIDE
    )
    .define(KAFKASTORE_CONNECTION_URL_CONFIG, ConfigDef.Type.STRING, "",
        ConfigDef.Importance.HIGH, KAFKASTORE_CONNECTION_URL_DOC
    )
    .define(KAFKASTORE_BOOTSTRAP_SERVERS_CONFIG, ConfigDef.Type.LIST, "",
        ConfigDef.Importance.MEDIUM,
        KAFKASTORE_BOOTSTRAP_SERVERS_DOC
    )
    .define(SCHEMAREGISTRY_GROUP_ID_CONFIG, ConfigDef.Type.STRING, "schema-registry",
        ConfigDef.Importance.MEDIUM, SCHEMAREGISTRY_GROUP_ID_DOC
    )
    .define(INTER_INSTANCE_HEADERS_WHITELIST_CONFIG, ConfigDef.Type.LIST, "",
        ConfigDef.Importance.LOW, INTER_INSTANCE_HEADERS_WHITELIST_DOC
    )
    .define(KAFKASTORE_TOPIC_CONFIG, ConfigDef.Type.STRING, DEFAULT_KAFKASTORE_TOPIC,
        ConfigDef.Importance.HIGH, KAFKASTORE_TOPIC_DOC
    )
    .define(KAFKASTORE_TOPIC_SKIP_VALIDATION_CONFIG, ConfigDef.Type.BOOLEAN,
        DEFAULT_KAFKASTORE_TOPIC_SKIP_VALIDATION,
        ConfigDef.Importance.MEDIUM, KAFKASTORE_TOPIC_SKIP_VALIDATION_DOC
    )
    .define(KAFKASTORE_TOPIC_REPLICATION_FACTOR_CONFIG, ConfigDef.Type.INT,
        DEFAULT_KAFKASTORE_TOPIC_REPLICATION_FACTOR,
        ConfigDef.Importance.HIGH, KAFKASTORE_TOPIC_REPLICATION_FACTOR_DOC
    )
    .define(KAFKASTORE_WRITE_MAX_RETRIES_CONFIG, ConfigDef.Type.INT,
        DEFAULT_KAFKASTORE_WRITE_MAX_RETRIES, atLeast(0),
        ConfigDef.Importance.LOW, KAFKASTORE_WRITE_RETRIES_DOC
    )
    .define(KAFKASTORE_INIT_TIMEOUT_CONFIG, ConfigDef.Type.INT, 60000, atLeast(0),
        ConfigDef.Importance.MEDIUM, KAFKASTORE_INIT_TIMEOUT_DOC
    )
    .define(KAFKASTORE_INIT_WAIT_FOR_READER_CONFIG, ConfigDef.Type.BOOLEAN, true,
        ConfigDef.Importance.LOW, KAFKASTORE_INIT_WAIT_FOR_READER_DOC
    )
    .define(KAFKASTORE_TIMEOUT_CONFIG, ConfigDef.Type.INT, 500, atLeast(0),
        ConfigDef.Importance.MEDIUM, KAFKASTORE_TIMEOUT_DOC
    )
    .define(KAFKASTORE_CHECKPOINT_DIR_CONFIG, ConfigDef.Type.STRING, "/tmp",
        ConfigDef.Importance.MEDIUM, KAFKASTORE_CHECKPOINT_DIR_DOC
    )
    .define(KAFKASTORE_CHECKPOINT_VERSION_CONFIG, ConfigDef.Type.INT, 0,
        ConfigDef.Importance.MEDIUM, KAFKASTORE_CHECKPOINT_VERSION_DOC
    )
    .define(KAFKASTORE_UPDATE_HANDLERS_CONFIG, ConfigDef.Type.LIST, "",
        ConfigDef.Importance.LOW, KAFKASTORE_UPDATE_HANDLERS_DOC
    )
    .define(KAFKAGROUP_REBALANCE_TIMEOUT_MS_CONFIG, ConfigDef.Type.INT, 300000, atLeast(0),
        ConfigDef.Importance.MEDIUM, KAFKAGROUP_REBALANCE_TIMEOUT_DOC
    )
    .define(KAFKAGROUP_SESSION_TIMEOUT_MS_CONFIG, ConfigDef.Type.INT, 10000, atLeast(0),
        ConfigDef.Importance.MEDIUM, KAFKAGROUP_SESSION_TIMEOUT_DOC
    )
    .define(KAFKAGROUP_HEARTBEAT_INTERVAL_MS_CONFIG, ConfigDef.Type.INT, 3000, atLeast(0),
        ConfigDef.Importance.MEDIUM, KAFKAGROUP_HEARTBEAT_INTERVAL_DOC
    )
    .define(HOST_NAME_CONFIG, ConfigDef.Type.STRING, getDefaultHost(),
        ConfigDef.Importance.HIGH, HOST_DOC
    )
    .define(HOST_PORT_CONFIG, ConfigDef.Type.INT, SCHEMAREGISTRY_PORT_DEFAULT,
        ConfigDef.Importance.MEDIUM, HOST_PORT_DOC
    )
    .define(SCHEMA_PROVIDERS_CONFIG, ConfigDef.Type.LIST, "",
        ConfigDef.Importance.LOW, SCHEMA_PROVIDERS_DOC
    )
    .define(COMPATIBILITY_CONFIG, ConfigDef.Type.STRING, "",
        ConfigDef.Importance.HIGH, COMPATIBILITY_DOC
    )
    .define(SCHEMA_COMPATIBILITY_CONFIG, ConfigDef.Type.STRING, COMPATIBILITY_DEFAULT,
        ConfigDef.Importance.HIGH, COMPATIBILITY_DOC
    )
    .define(SCHEMA_VALIDATE_FIELDS_CONFIG, ConfigDef.Type.BOOLEAN, SCHEMA_VALIDATE_FIELDS_DEFAULT,
        ConfigDef.Importance.LOW, VALIDATE_FIELDS_DOC
    )
    .define(SCHEMA_VALIDATE_NEW_SCHEMAS_CONFIG, ConfigDef.Type.BOOLEAN,
        SCHEMA_VALIDATE_NEW_SCHEMAS_DEFAULT,
        ConfigDef.Importance.LOW, VALIDATE_NEW_SCHEMAS_DOC
    )
    .define(SCHEMA_LOGICAL_CHECKS_CONFIG, ConfigDef.Type.LIST, "",
        new LogicalChecksValidator(),
        ConfigDef.Importance.LOW, LOGICAL_CHECKS_DOC
    )
    .define(PROVENANCE_FIELD_PAIRING_CONFIG, ConfigDef.Type.STRING,
        PROVENANCE_FIELD_PAIRING_DEFAULT, EnumRecommender.in(PairBy.values()),
        ConfigDef.Importance.LOW, PROVENANCE_FIELD_PAIRING_DOC
    )
    .define(SCHEMA_REJECT_EMPTY_SUBJECT_CONFIG, ConfigDef.Type.BOOLEAN,
        SCHEMA_REJECT_EMPTY_SUBJECT_DEFAULT,
        ConfigDef.Importance.LOW, REJECT_EMPTY_SUBJECT_DOC
    )
    .define(REFERENCE_VERSIONS_STRICT_CONFIG, ConfigDef.Type.BOOLEAN,
        REFERENCE_VERSIONS_STRICT_DEFAULT,
        ConfigDef.Importance.LOW, REFERENCE_VERSIONS_STRICT_DOC
    )
    .define(SCHEMA_PROVIDERS_JSON_FETCH_REMOTE_REFS_CONFIG, ConfigDef.Type.BOOLEAN,
        SCHEMA_PROVIDERS_JSON_FETCH_REMOTE_REFS_DEFAULT,
        ConfigDef.Importance.LOW, SCHEMA_PROVIDERS_JSON_FETCH_REMOTE_REFS_DOC
    )
    .define(SCHEMA_CACHE_SIZE_CONFIG, ConfigDef.Type.INT, SCHEMA_CACHE_SIZE_DEFAULT,
        ConfigDef.Importance.LOW, SCHEMA_CACHE_SIZE_DOC
    )
    .define(SCHEMA_CACHE_EXPIRY_SECS_CONFIG, ConfigDef.Type.INT, SCHEMA_CACHE_EXPIRY_SECS_DEFAULT,
        ConfigDef.Importance.LOW, SCHEMA_CACHE_EXPIRY_SECS_DOC
    )
    .define(SCHEMA_MISSING_CACHE_SIZE_CONFIG, ConfigDef.Type.INT,
        SCHEMA_MISSING_CACHE_SIZE_DEFAULT, ConfigDef.Range.atLeast(0),
        ConfigDef.Importance.LOW, SCHEMA_MISSING_CACHE_SIZE_DOC
    )
    .define(SCHEMA_MISSING_CACHE_EXPIRY_SECS_CONFIG, ConfigDef.Type.INT,
        SCHEMA_MISSING_CACHE_EXPIRY_SECS_DEFAULT, ConfigDef.Range.atLeast(1),
        ConfigDef.Importance.LOW, SCHEMA_MISSING_CACHE_EXPIRY_SECS_DOC
    )
    .define(SIZE_LIMIT_FILTER_ENABLED_CONFIG, ConfigDef.Type.BOOLEAN,
        SIZE_LIMIT_FILTER_ENABLED_DEFAULT,
        ConfigDef.Importance.MEDIUM, SIZE_LIMIT_HANDLER_ENABLED_DOC
    )
    .define(MAX_REQ_BODY_SIZE_CONFIG, ConfigDef.Type.INT, MAX_REQ_BODY_SIZE_DEFAULT,
        ConfigDef.Importance.MEDIUM, MAX_REQ_BODY_SIZE_DOC
    )
    .define(SCHEMA_CANONICALIZE_ON_CONSUME_CONFIG, ConfigDef.Type.LIST, "",
        ConfigDef.Importance.LOW, SCHEMA_CANONICALIZE_ON_CONSUME_DOC
    )
    .define(CONTEXT_SEARCH_DEFAULT_LIMIT_CONFIG, ConfigDef.Type.INT,
            CONTEXT_SEARCH_DEFAULT_LIMIT_DEFAULT,
            ConfigDef.Importance.LOW, CONTEXT_SEARCH_DEFAULT_LIMIT_DOC
    )
    .define(CONTEXT_SEARCH_MAX_LIMIT_CONFIG, ConfigDef.Type.INT,
            CONTEXT_SEARCH_MAX_LIMIT_DEFAULT,
            ConfigDef.Importance.LOW, CONTEXT_SEARCH_MAX_LIMIT_DOC
    )
    .define(SCHEMA_SEARCH_DEFAULT_LIMIT_CONFIG, ConfigDef.Type.INT,
        SCHEMA_SEARCH_DEFAULT_LIMIT_DEFAULT,
        ConfigDef.Importance.LOW, SCHEMA_SEARCH_DEFAULT_LIMIT_DOC
    )
    .define(SCHEMA_SEARCH_MAX_LIMIT_CONFIG, ConfigDef.Type.INT,
        SCHEMA_SEARCH_MAX_LIMIT_DEFAULT,
        ConfigDef.Importance.LOW, SCHEMA_SEARCH_MAX_LIMIT_DOC
    )
    .define(SUBJECT_VERSION_SEARCH_DEFAULT_LIMIT_CONFIG, ConfigDef.Type.INT,
            SUBJECT_VERSION_SEARCH_DEFAULT_LIMIT_DEFAULT,
            ConfigDef.Importance.LOW, SUBJECT_VERSION_SEARCH_DEFAULT_LIMIT_DOC
    )
    .define(SUBJECT_VERSION_SEARCH_MAX_LIMIT_CONFIG, ConfigDef.Type.INT,
            SUBJECT_VERSION_SEARCH_MAX_LIMIT_DEFAULT,
            ConfigDef.Importance.LOW, SUBJECT_VERSION_SEARCH_MAX_LIMIT_DOC
    )
    .define(PROVENANCE_INTERIOR_MAX_VERSIONS_CONFIG, ConfigDef.Type.INT,
            PROVENANCE_INTERIOR_MAX_VERSIONS_DEFAULT, atLeast(2),
            ConfigDef.Importance.LOW, PROVENANCE_INTERIOR_MAX_VERSIONS_DOC
    )
    .define(SUBJECT_SEARCH_DEFAULT_LIMIT_CONFIG, ConfigDef.Type.INT,
            SUBJECT_SEARCH_DEFAULT_LIMIT_DEFAULT,
            ConfigDef.Importance.LOW, SUBJECT_SEARCH_DEFAULT_LIMIT_DOC
    )
    .define(SUBJECT_SEARCH_MAX_LIMIT_CONFIG, ConfigDef.Type.INT,
            SUBJECT_SEARCH_MAX_LIMIT_DEFAULT,
            ConfigDef.Importance.LOW, SUBJECT_SEARCH_MAX_LIMIT_DOC
    )
    .define(METADATA_ENCODER_SECRET_CONFIG, ConfigDef.Type.PASSWORD, null,
        ConfigDef.Importance.HIGH, METADATA_ENCODER_SECRET_DOC
    )
    .define(METADATA_ENCODER_OLD_SECRET_CONFIG, ConfigDef.Type.PASSWORD, null,
        ConfigDef.Importance.HIGH, METADATA_ENCODER_OLD_SECRET_DOC
    )
    .define(METADATA_ENCODER_TOPIC_CONFIG, ConfigDef.Type.STRING, METADATA_ENCODER_TOPIC_DEFAULT,
        ConfigDef.Importance.HIGH, METADATA_ENCODER_TOPIC_DOC
    )
    .define(METADATA_ENCODER_SECRET_STRICT_VALIDATION_CONFIG, ConfigDef.Type.BOOLEAN,
        METADATA_ENCODER_SECRET_STRICT_VALIDATION_DEFAULT,
        ConfigDef.Importance.LOW, METADATA_ENCODER_SECRET_STRICT_VALIDATION_DOC
    )
    .define(MASTER_ELIGIBILITY, ConfigDef.Type.BOOLEAN, null,
        ConfigDef.Importance.MEDIUM, LEADER_ELIGIBILITY_DOC
    )
    .define(LEADER_ELIGIBILITY, ConfigDef.Type.BOOLEAN, DEFAULT_LEADER_ELIGIBILITY,
        ConfigDef.Importance.MEDIUM, LEADER_ELIGIBILITY_DOC
    )
    .define(LEADER_CONNECT_TIMEOUT_MS, ConfigDef.Type.INT, DEFAULT_LEADER_CONNECT_TIMEOUT_MS,
        ConfigDef.Importance.LOW, LEADER_CONNECT_TIMEOUT_MS_DOC
    )
    .define(LEADER_READ_TIMEOUT_MS, ConfigDef.Type.INT, DEFAULT_LEADER_READ_TIMEOUT_MS,
        ConfigDef.Importance.LOW, LEADER_READ_TIMEOUT_MS_DOC
    )
    .define(LEADER_CONNECT_RETRIES, ConfigDef.Type.INT, DEFAULT_LEADER_CONNECT_RETRIES,
        ConfigDef.Importance.LOW, LEADER_CONNECT_RETRIES_DOC
    )
    .define(LEADER_RETRIES_WAIT_MS, ConfigDef.Type.INT, DEFAULT_LEADER_RETRIES_WAIT_MS,
        ConfigDef.Importance.LOW, LEADER_RETRIES_WAIT_MS_DOC
    )
    .define(LEADER_RETRIES_MAX_WAIT_MS, ConfigDef.Type.INT, DEFAULT_LEADER_RETRIES_MAX_WAIT_MS,
        ConfigDef.Importance.LOW, LEADER_RETRIES_MAX_WAIT_MS_DOC
    )
    .define(LEADER_ELECTION_DELAY, ConfigDef.Type.BOOLEAN, DEFAULT_LEADER_ELECTION_DELAY,
        ConfigDef.Importance.LOW, LEADER_ELECTION_DELAY_DOC
    )
    .define(LEADER_ELECTION_STICKY, ConfigDef.Type.BOOLEAN, DEFAULT_LEADER_ELECTION_STICKY,
            ConfigDef.Importance.LOW, LEADER_ELECTION_STICKY_DOC
    )
    .define(ASSOCIATIONS_ENABLE, ConfigDef.Type.BOOLEAN, DEFAULT_ASSOCIATIONS_ENABLE,
        ConfigDef.Importance.LOW, ASSOCIATIONS_ENABLE_DOC
    )
    .define(ASSOCIATION_BATCH_MUTATE_LIMITS_ENABLED_CONFIG, ConfigDef.Type.BOOLEAN,
        ASSOCIATION_BATCH_MUTATE_LIMITS_ENABLED_DEFAULT,
        ConfigDef.Importance.LOW, ASSOCIATION_BATCH_MUTATE_LIMITS_ENABLED_DOC
    )
    .define(MAX_ASSOCIATION_NUM_CREATE_PER_MUTATE_BATCH_CONFIG, ConfigDef.Type.INT,
        MAX_ASSOCIATION_NUM_CREATE_PER_MUTATE_BATCH_DEFAULT, ConfigDef.Range.atLeast(0),
        ConfigDef.Importance.LOW, MAX_ASSOCIATION_NUM_CREATE_PER_MUTATE_BATCH_DOC
    )
    .define(MAX_ASSOCIATION_NUM_UPSERT_PER_MUTATE_BATCH_CONFIG, ConfigDef.Type.INT,
        MAX_ASSOCIATION_NUM_UPSERT_PER_MUTATE_BATCH_DEFAULT, ConfigDef.Range.atLeast(0),
        ConfigDef.Importance.LOW, MAX_ASSOCIATION_NUM_UPSERT_PER_MUTATE_BATCH_DOC
    )
    .define(MAX_ASSOCIATION_NUM_DELETE_PER_MUTATE_BATCH_CONFIG, ConfigDef.Type.INT,
        MAX_ASSOCIATION_NUM_DELETE_PER_MUTATE_BATCH_DEFAULT, ConfigDef.Range.atLeast(0),
        ConfigDef.Importance.LOW, MAX_ASSOCIATION_NUM_DELETE_PER_MUTATE_BATCH_DOC
    )
    .define(MAX_ASSOCIATION_MUTATE_BATCH_PAYLOAD_BYTES_CONFIG, ConfigDef.Type.INT,
        MAX_ASSOCIATION_MUTATE_BATCH_PAYLOAD_BYTES_DEFAULT, ConfigDef.Range.atLeast(0),
        ConfigDef.Importance.LOW, MAX_ASSOCIATION_MUTATE_BATCH_PAYLOAD_BYTES_DOC
    )
    .define(ASSOCIATION_BATCH_GET_LIMITS_ENABLED_CONFIG, ConfigDef.Type.BOOLEAN,
        ASSOCIATION_BATCH_GET_LIMITS_ENABLED_DEFAULT,
        ConfigDef.Importance.LOW, ASSOCIATION_BATCH_GET_LIMITS_ENABLED_DOC
    )
    .define(MAX_ASSOCIATION_NUM_PER_GET_BATCH_CONFIG, ConfigDef.Type.INT,
        MAX_ASSOCIATION_NUM_PER_GET_BATCH_DEFAULT, ConfigDef.Range.atLeast(0),
        ConfigDef.Importance.LOW, MAX_ASSOCIATION_NUM_PER_GET_BATCH_DOC
    )
    .define(MAX_ASSOCIATION_GET_BATCH_PAYLOAD_BYTES_CONFIG, ConfigDef.Type.INT,
        MAX_ASSOCIATION_GET_BATCH_PAYLOAD_BYTES_DEFAULT, ConfigDef.Range.atLeast(0),
        ConfigDef.Importance.LOW, MAX_ASSOCIATION_GET_BATCH_PAYLOAD_BYTES_DOC
    )
    .define(ASSOCIATION_DELETE_ASYNC_THREADS_CONFIG, ConfigDef.Type.INT,
        ASSOCIATION_DELETE_ASYNC_THREADS_DEFAULT, ConfigDef.Range.atLeast(1),
        ConfigDef.Importance.LOW, ASSOCIATION_DELETE_ASYNC_THREADS_DOC
    )
    .define(MODE_MUTABILITY, ConfigDef.Type.BOOLEAN, DEFAULT_MODE_MUTABILITY,
        ConfigDef.Importance.LOW, MODE_MUTABILITY_DOC
    )
    .define(ENABLE_STORE_HEALTH_CHECK, ConfigDef.Type.BOOLEAN, DEFAULT_ENABLE_STORE_HEALTH_CHECK,
        ConfigDef.Importance.LOW, ENABLE_STORE_HEALTH_CHECK_DOC
    )
    .define(KAFKASTORE_SECURITY_PROTOCOL_CONFIG, ConfigDef.Type.STRING,
        SecurityProtocol.PLAINTEXT.toString(), ConfigDef.Importance.MEDIUM,
        KAFKASTORE_SECURITY_PROTOCOL_DOC
    )
    .define(KAFKASTORE_SSL_TRUSTSTORE_LOCATION_CONFIG, ConfigDef.Type.STRING,
        "", ConfigDef.Importance.HIGH,
        KAFKASTORE_SSL_TRUSTSTORE_LOCATION_DOC
    )
    .define(KAFKASTORE_SSL_TRUSTSTORE_PASSWORD_CONFIG, ConfigDef.Type.PASSWORD,
        "", ConfigDef.Importance.HIGH,
        KAFKASTORE_SSL_TRUSTSTORE_PASSWORD_DOC
    )
    .define(KAFKASTORE_SSL_TRUSTSTORE_TYPE_CONFIG, ConfigDef.Type.STRING,
        "JKS", ConfigDef.Importance.MEDIUM,
        KAFAKSTORE_SSL_TRUSTSTORE_TYPE_DOC
    )
    .define(KAFKASTORE_SSL_TRUSTMANAGER_ALGORITHM_CONFIG, ConfigDef.Type.STRING,
        "PKIX", ConfigDef.Importance.LOW,
        KAFKASTORE_SSL_TRUSTMANAGER_ALGORITHM_DOC
    )
    .define(KAFKASTORE_SSL_KEYSTORE_LOCATION_CONFIG, ConfigDef.Type.STRING,
        "", ConfigDef.Importance.HIGH,
        KAFKASTORE_SSL_KEYSTORE_LOCATION_DOC
    )
    .define(KAFKASTORE_SSL_KEYSTORE_PASSWORD_CONFIG, ConfigDef.Type.PASSWORD,
        "", ConfigDef.Importance.HIGH,
        KAFKASTORE_SSL_KEYSTORE_PASSWORD_DOC
    )
    .define(KAFKASTORE_SSL_KEYSTORE_TYPE_CONFIG, ConfigDef.Type.STRING,
        "JKS", ConfigDef.Importance.MEDIUM,
        KAFAKSTORE_SSL_KEYSTORE_TYPE_DOC
    )
    .define(KAFKASTORE_SSL_KEYMANAGER_ALGORITHM_CONFIG, ConfigDef.Type.STRING,
        "SunX509", ConfigDef.Importance.LOW,
        KAFKASTORE_SSL_KEYMANAGER_ALGORITHM_DOC
    )
    .define(KAFKASTORE_SSL_KEY_PASSWORD_CONFIG, ConfigDef.Type.PASSWORD,
        "", ConfigDef.Importance.HIGH,
        KAFKASTORE_SSL_KEY_PASSWORD_DOC
    )
    .define(KAFKASTORE_SSL_ENABLED_PROTOCOLS_CONFIG, ConfigDef.Type.STRING,
        "TLSv1.2,TLSv1.1,TLSv1", ConfigDef.Importance.MEDIUM,
        KAFAKSTORE_SSL_ENABLED_PROTOCOLS_DOC
    )
    .define(KAFKASTORE_SSL_PROTOCOL_CONFIG, ConfigDef.Type.STRING,
        "TLS", ConfigDef.Importance.MEDIUM,
        KAFAKSTORE_SSL_PROTOCOL_DOC
    )
    .define(KAFKASTORE_SSL_PROVIDER_CONFIG, ConfigDef.Type.STRING,
        "", ConfigDef.Importance.MEDIUM,
        KAFAKSTORE_SSL_PROVIDER_DOC
    )
    .define(KAFKASTORE_SSL_CIPHER_SUITES_CONFIG, ConfigDef.Type.STRING,
        "", ConfigDef.Importance.LOW,
        KAFKASTORE_SSL_CIPHER_SUITES_DOC
    )
    .define(KAFKASTORE_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG, ConfigDef.Type.STRING,
        "", ConfigDef.Importance.LOW,
        KAFKASTORE_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_DOC
    )
    .define(KAFKASTORE_SASL_KERBEROS_SERVICE_NAME_CONFIG, ConfigDef.Type.STRING,
        "", ConfigDef.Importance.MEDIUM,
        KAFKASTORE_SASL_KERBEROS_SERVICE_NAME_DOC
    )
    .define(KAFKASTORE_SASL_MECHANISM_CONFIG, ConfigDef.Type.STRING,
        "GSSAPI", ConfigDef.Importance.MEDIUM,
        KAFKASTORE_SASL_MECHANISM_DOC
    )
    .define(KAFKASTORE_SASL_KERBEROS_KINIT_CMD_CONFIG, ConfigDef.Type.STRING,
        "/usr/bin/kinit", ConfigDef.Importance.LOW,
        KAFKASTORE_SASL_KERBEROS_KINIT_CMD_DOC
    )
    .define(KAFKASTORE_SASL_KERBEROS_MIN_TIME_BEFORE_RELOGIN_CONFIG, ConfigDef.Type.LONG,
        60000, ConfigDef.Importance.LOW,
        KAFKASTORE_SASL_KERBEROS_MIN_TIME_BEFORE_RELOGIN_DOC
    )
    .define(KAFKASTORE_SASL_KERBEROS_TICKET_RENEW_JITTER_CONFIG, ConfigDef.Type.DOUBLE,
        0.05, ConfigDef.Importance.LOW,
        KAFKASTORE_SASL_KERBEROS_TICKET_RENEW_JITTER_DOC
    )
    .define(KAFKASTORE_SASL_KERBEROS_TICKET_RENEW_WINDOW_FACTOR_CONFIG, ConfigDef.Type.DOUBLE,
        0.8, ConfigDef.Importance.LOW,
        KAFKASTORE_SASL_KERBEROS_TICKET_RENEW_WINDOW_FACTOR_DOC
    )
    .define(KAFKASTORE_GROUP_ID_CONFIG, ConfigDef.Type.STRING, "",
        ConfigDef.Importance.LOW, KAFKASTORE_GROUP_ID_DOC
    )
    .define(SCHEMAREGISTRY_RESOURCE_EXTENSION_CONFIG, ConfigDef.Type.LIST, "",
            ConfigDef.Importance.LOW, SCHEMAREGISTRY_RESOURCE_EXTENSION_DOC
    )
    .define(ENABLE_FIPS_CONFIG, ConfigDef.Type.BOOLEAN, false,
        ConfigDef.Importance.LOW, ENABLE_FIPS_DOC
    )
    .define(ENABLE_FIPS_MODE_CONFIG, ConfigDef.Type.STRING, ENABLE_FIPS_MODE_CONFIG_DEFAULT,
        ConfigDef.Importance.LOW, ENABLE_FIPS_MODE_DOC
    )
    .define(RESOURCE_EXTENSION_CONFIG, ConfigDef.Type.LIST, "",
            ConfigDef.Importance.LOW, SCHEMAREGISTRY_RESOURCE_EXTENSION_DOC
    )
    .define(INIT_RESOURCE_EXTENSION_CONFIG, ConfigDef.Type.LIST, "",
            ConfigDef.Importance.LOW, INIT_RESOURCE_EXTENSION_DOC
    )
    .define(RESOURCE_STATIC_LOCATIONS_CONFIG, ConfigDef.Type.LIST, "",
        ConfigDef.Importance.LOW, RESOURCE_STATIC_LOCATIONS_DOC
    )
    .define(SCHEMAREGISTRY_INTER_INSTANCE_PROTOCOL_CONFIG, ConfigDef.Type.STRING, "",
            ConfigDef.Importance.LOW, SCHEMAREGISTRY_INTER_INSTANCE_PROTOCOL_DOC)
    .define(INTER_INSTANCE_PROTOCOL_CONFIG, ConfigDef.Type.STRING, HTTP,
            ConfigDef.Importance.LOW, SCHEMAREGISTRY_INTER_INSTANCE_PROTOCOL_DOC)
    .define(INTER_INSTANCE_LISTENER_NAME_CONFIG, ConfigDef.Type.STRING, "",
      ConfigDef.Importance.LOW, INTER_INSTANCE_LISTENER_NAME_DOC);

  }

  private final CompatibilityLevel compatibilityType;

  private static Properties getPropsFromFile(String propsFile) throws RestConfigException {
    Properties props = new Properties();
    if (propsFile == null) {
      return props;
    }

    try (FileInputStream propStream = new FileInputStream(propsFile)) {
      props.load(propStream);
    } catch (IOException e) {
      throw new RestConfigException("Couldn't load properties from " + propsFile, e);
    }

    return props;
  }

  public SchemaRegistryConfig(String propsFile) throws RestConfigException {
    this(getPropsFromFile(propsFile));
  }

  public SchemaRegistryConfig(Properties props) throws RestConfigException {
    this(config, props);
  }

  public SchemaRegistryConfig(ConfigDef configDef, Properties props) throws RestConfigException {
    super(configDef, applyRequestTimeoutDefaults(props));
    this.originalProperties = props;
    String compatibilityTypeString = getString(COMPATIBILITY_CONFIG);
    if (compatibilityTypeString == null || compatibilityTypeString.isEmpty()) {
      compatibilityTypeString = getString(SCHEMA_COMPATIBILITY_CONFIG);
    }
    compatibilityType = CompatibilityLevel.forName(compatibilityTypeString);
    if (compatibilityType == null) {
      throw new RestConfigException("Unknown compatibility level: " + compatibilityTypeString);
    }
    buildMetricsContextLabels();
  }

  // Returns a copy of the supplied properties with the blanket request-timeout defaults applied
  // (each only if the operator has not set it explicitly). A copy is used so the defaults are
  // visible to the rest-utils/Jetty layer via RestConfig without polluting originalProperties,
  // which is forwarded to Kafka clients.
  private static Properties applyRequestTimeoutDefaults(Properties props) {
    if (props.containsKey(REQUEST_TIMEOUT_MS_CONFIG)
        && props.containsKey(REQUEST_TIMEOUT_INTERRUPT_ENABLE_CONFIG)) {
      return props;
    }
    Properties merged = new Properties();
    merged.putAll(props);
    merged.putIfAbsent(REQUEST_TIMEOUT_MS_CONFIG, REQUEST_TIMEOUT_MS_DEFAULT);
    merged.putIfAbsent(REQUEST_TIMEOUT_INTERRUPT_ENABLE_CONFIG,
        REQUEST_TIMEOUT_INTERRUPT_ENABLE_DEFAULT);
    return merged;
  }

  private static String getDefaultHost() {
    try {
      return InetAddress.getLocalHost().getCanonicalHostName();
    } catch (UnknownHostException e) {
      throw new ConfigException("Unknown local hostname", e);
    }
  }

  public Properties originalProperties() {
    return originalProperties;
  }

  public CompatibilityLevel compatibilityType() {
    return compatibilityType;
  }

  public void checkBootstrapServers() {
    boolean haveBootstrapServers = !getList(KAFKASTORE_BOOTSTRAP_SERVERS_CONFIG).isEmpty();
    if (!haveBootstrapServers) {
      throw new ConfigException(
          "Must specify bootstrap servers using " + KAFKASTORE_BOOTSTRAP_SERVERS_CONFIG
      );
    }
  }

  public String bootstrapBrokers() {
    List<String> endpoints = getList(KAFKASTORE_BOOTSTRAP_SERVERS_CONFIG);
    return endpointsToBootstrapServers(
        endpoints,
        this.getString(KAFKASTORE_SECURITY_PROTOCOL_CONFIG)
    );
  }

  static String endpointsToBootstrapServers(List<String> endpoints, String securityProtocol) {
    final Set<String> supportedSecurityProtocols = new HashSet<>(SecurityProtocol.names());
    if (!supportedSecurityProtocols.contains(securityProtocol.toUpperCase(Locale.ROOT))) {
      throw new ConfigException(
          "Only PLAINTEXT, SSL, SASL_PLAINTEXT, and SASL_SSL Kafka endpoints are supported.");
    }

    final String securityProtocolUrlPrefix = securityProtocol + "://";
    final StringBuilder sb = new StringBuilder();
    for (String endpoint : endpoints) {
      if (!endpoint.startsWith(securityProtocolUrlPrefix)) {
        if (endpoint.contains("://")) {
          log.warn(
              "Ignoring Kafka broker endpoint " + endpoint + " that does not match the setting for "
                  + KAFKASTORE_SECURITY_PROTOCOL_CONFIG + "=" + securityProtocol);
          continue;
        } else {
          // See https://github.com/confluentinc/schema-registry/issues/790
          endpoint = securityProtocolUrlPrefix + endpoint;
        }
      }

      if (sb.length() > 0) {
        sb.append(",");
      }
      sb.append(endpoint);
    }

    if (sb.length() == 0) {
      throw new ConfigException("No supported Kafka endpoints are configured. "
                                + KAFKASTORE_BOOTSTRAP_SERVERS_CONFIG
                                + " must have at least one endpoint matching "
                                + KAFKASTORE_SECURITY_PROTOCOL_CONFIG + ".");
    }

    return sb.toString();
  }

  /**
   * Gets the name of the config that contains resource extension classes, handling deprecated
   * config names. If schema.registry.resource.extension.class has a non-empty value, it will
   * return that; otherwise it returns resource.extension.class.
   */
  public String definedResourceExtensionConfigName() {
    if (!getList(SCHEMAREGISTRY_RESOURCE_EXTENSION_CONFIG).isEmpty()) {
      return SCHEMAREGISTRY_RESOURCE_EXTENSION_CONFIG;
    }
    return RESOURCE_EXTENSION_CONFIG;
  }

  public List<String> getStaticLocations() {
    return getList(RESOURCE_STATIC_LOCATIONS_CONFIG);
  }

  /**
   * Gets the inter.instance.protocol setting, handling the deprecated
   * schema.registry.inter.instance.protocol setting.
   */
  public String interInstanceProtocol() {
    String deprecatedValue = getString(SCHEMAREGISTRY_INTER_INSTANCE_PROTOCOL_CONFIG);
    if (deprecatedValue != null && !deprecatedValue.isEmpty()) {
      return deprecatedValue;
    }
    return getString(INTER_INSTANCE_PROTOCOL_CONFIG);
  }

  /**
   * Gets the inter.instance.listener.name setting.
   */
  public String interInstanceListenerName() {
    return getString(INTER_INSTANCE_LISTENER_NAME_CONFIG);
  }

  public List<String> whitelistHeaders() {
    return getList(INTER_INSTANCE_HEADERS_WHITELIST_CONFIG);
  }

  public Map<String, Object> getOverriddenSslConfigs(NamedURI listener) {
    String prefix =
        LISTENER_NAME_PREFIX + Optional.ofNullable(listener.getName()).orElse("https") + ".";

    Map<String, Object> overridden = originals();
    for (Map.Entry<String, ?> entry:originals().entrySet()) {
      String key = entry.getKey();
      if (key.toLowerCase().startsWith(prefix) && key.length() > prefix.length()) {
        key = key.substring(prefix.length());
        if (config.names().contains(key)) {
          overridden.put(key, entry.getValue());
        }
      }
    }
    return overridden;
  }

  public boolean enableAssociations() {
    return getBoolean(ASSOCIATIONS_ENABLE);
  }

  public boolean associationBatchMutateLimitsEnabled() {
    return getBoolean(ASSOCIATION_BATCH_MUTATE_LIMITS_ENABLED_CONFIG);
  }

  public int maxAssociationNumCreatePerMutateBatch() {
    return getInt(MAX_ASSOCIATION_NUM_CREATE_PER_MUTATE_BATCH_CONFIG);
  }

  public int maxAssociationNumUpsertPerMutateBatch() {
    return getInt(MAX_ASSOCIATION_NUM_UPSERT_PER_MUTATE_BATCH_CONFIG);
  }

  public int maxAssociationNumDeletePerMutateBatch() {
    return getInt(MAX_ASSOCIATION_NUM_DELETE_PER_MUTATE_BATCH_CONFIG);
  }

  public int maxAssociationMutateBatchPayloadBytes() {
    return getInt(MAX_ASSOCIATION_MUTATE_BATCH_PAYLOAD_BYTES_CONFIG);
  }

  public boolean associationBatchGetLimitsEnabled() {
    return getBoolean(ASSOCIATION_BATCH_GET_LIMITS_ENABLED_CONFIG);
  }

  public int maxAssociationNumPerGetBatch() {
    return getInt(MAX_ASSOCIATION_NUM_PER_GET_BATCH_CONFIG);
  }

  public int maxAssociationGetBatchPayloadBytes() {
    return getInt(MAX_ASSOCIATION_GET_BATCH_PAYLOAD_BYTES_CONFIG);
  }

  public int associationDeleteAsyncThreads() {
    return getInt(ASSOCIATION_DELETE_ASYNC_THREADS_CONFIG);
  }

  public static void main(String[] args) {
    System.out.println(config.toRst());
  }

  private void buildMetricsContextLabels() {
    RestMetricsContext context = getMetricsContext();
    String srGroupId = getString(SCHEMAREGISTRY_GROUP_ID_CONFIG);

    context.setLabel(RESOURCE_LABEL_CLUSTER_ID, srGroupId);
    context.setLabel(RESOURCE_LABEL_GROUP_ID, srGroupId);
    context.setLabel(RESOURCE_LABEL_TYPE,  "schema_registry");
    context.setLabel(RESOURCE_LABEL_VERSION, AppInfoParser.getVersion());
    context.setLabel(RESOURCE_LABEL_COMMIT_ID, AppInfoParser.getCommitId());
  }

  private static class LogicalChecksValidator implements ConfigDef.Validator {
    @Override
    @SuppressWarnings("unchecked")
    public void ensureValid(String name, Object value) {
      try {
        LogicalPolicyChecker.parseChecks((List<String>) value);
      } catch (IllegalArgumentException e) {
        throw new ConfigException(name, value, e.getMessage());
      }
    }

    @Override
    public String toString() {
      return "+CHECK or -CHECK, comma-separated";
    }
  }
}
