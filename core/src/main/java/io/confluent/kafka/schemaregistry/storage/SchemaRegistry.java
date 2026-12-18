/*
 * Copyright 2018 Confluent Inc.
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

import io.confluent.kafka.schemaregistry.CompatibilityPolicy;
import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.ProvenanceAlgorithm;
import io.confluent.kafka.schemaregistry.SchemaProvider;
import io.confluent.kafka.schemaregistry.client.rest.RestService;

import io.confluent.kafka.schemaregistry.client.rest.entities.Association;
import io.confluent.kafka.schemaregistry.client.rest.entities.LifecyclePolicy;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationBatchGetRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationBatchRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationBatchResponse;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationCreateOrUpdateRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationResponse;
import java.io.IOException;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import io.confluent.kafka.schemaregistry.client.SchemaVersionFetcher;
import io.confluent.kafka.schemaregistry.client.rest.entities.Config;
import io.confluent.kafka.schemaregistry.client.rest.entities.ContextId;
import io.confluent.kafka.schemaregistry.client.rest.entities.ExtendedSchema;
import io.confluent.kafka.schemaregistry.client.rest.entities.Schema;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaString;
import io.confluent.kafka.schemaregistry.client.rest.entities.SubjectVersion;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.ConfigUpdateRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.ModeUpdateRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.RegisterSchemaRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.TagSchemaRequest;
import io.confluent.kafka.schemaregistry.client.security.SslFactory;
import io.confluent.kafka.schemaregistry.exceptions.IdGenerationException;
import io.confluent.kafka.schemaregistry.exceptions.InvalidSchemaException;
import io.confluent.kafka.schemaregistry.exceptions.OperationNotPermittedException;
import io.confluent.kafka.schemaregistry.exceptions.SchemaRegistryException;
import io.confluent.kafka.schemaregistry.exceptions.SchemaRegistryRequestForwardingException;
import io.confluent.kafka.schemaregistry.exceptions.SchemaRegistryStoreException;
import io.confluent.kafka.schemaregistry.exceptions.SchemaRegistryTimeoutException;
import io.confluent.kafka.schemaregistry.exceptions.UnknownLeaderException;
import io.confluent.kafka.schemaregistry.metrics.MetricsContainer;
import io.confluent.kafka.schemaregistry.rest.SchemaRegistryConfig;
import io.confluent.kafka.schemaregistry.rest.VersionId;
import io.confluent.kafka.schemaregistry.rest.extensions.SchemaRegistryResourceExtension;
import io.confluent.kafka.schemaregistry.rest.handlers.UpdateRequestHandler;
import io.confluent.kafka.schemaregistry.storage.encoder.MetadataEncoderService;
import io.confluent.kafka.schemaregistry.utils.QualifiedSubject;
import org.apache.avro.reflect.Nullable;
import org.eclipse.jetty.server.Handler;

import javax.net.ssl.HostnameVerifier;
import java.util.function.Consumer;
import java.util.function.Predicate;

public interface SchemaRegistry extends SchemaVersionFetcher {

  /**
   * Schema versions under a particular subject are indexed from MIN_VERSION.
   */
  int MIN_VERSION = 1;
  int MAX_VERSION = Integer.MAX_VALUE;
  String DEFAULT_TENANT = QualifiedSubject.DEFAULT_TENANT;
  String RESOURCE_WILDCARD = "-";
  String RESERVED_FIELD_REMOVED = "The new schema has reserved field %s "
          + "removed from its metadata which is present in the old schema's metadata.";
  String FIELD_CONFLICTS_WITH_RESERVED_FIELD = "The new schema has field that"
          + " conflicts with the reserved field %s.";

  void init() throws SchemaRegistryException;

  Set<String> schemaTypes();

  default Schema register(String subject, Schema schema)
      throws SchemaRegistryException {
    return register(subject, schema, false);
  }

  default Schema register(String subject, Schema schema, boolean normalize)
      throws SchemaRegistryException {
    return register(subject, schema, normalize, false);
  }

  default Schema register(String subject, Schema schema, boolean normalize,
      boolean propagateSchemaTags) throws SchemaRegistryException {
    return register(subject, schema, normalize, false, propagateSchemaTags);
  }

  Schema register(String subject, Schema schema, boolean normalize, boolean force,
      boolean propagateSchemaTags) throws SchemaRegistryException;

  /**
   * Registers what a request asks for, rather than a schema already extracted from it.
   *
   * <p>A request carries operations that a {@link Schema} cannot: the tags to add and remove are
   * applied to the schema being registered, so a caller holding a request should register it
   * whole instead of converting it and losing them.
   */
  default Schema register(String subject, RegisterSchemaRequest request, boolean normalize)
      throws SchemaRegistryException {
    throw new UnsupportedOperationException();
  }

  default Schema getByVersion(String subject, int version, boolean returnDeletedSchema) {
    try {
      return get(subject, version, returnDeletedSchema);
    } catch (SchemaRegistryException e) {
      throw new RuntimeException(e);
    }
  }

  Schema get(String subject, int version, boolean returnDeletedSchema)
      throws SchemaRegistryException;

  SchemaString get(int id, String subject) throws SchemaRegistryException;

  SchemaString get(int id, String subject, String format, boolean fetchMaxId) throws
          SchemaRegistryException;

  default Set<String> listSubjects() throws SchemaRegistryException {
    return listSubjects(LookupFilter.DEFAULT);
  }

  Set<String> listSubjects(LookupFilter filter)
          throws SchemaRegistryException;

  Set<String> listSubjectsForId(int id, String subject) throws SchemaRegistryException;

  Set<String> listSubjectsForId(int id, String subject, boolean returnDeleted)
      throws SchemaRegistryException;

  Iterator<SchemaKey> getAllVersions(String subject, LookupFilter filter)
      throws SchemaRegistryException;

  Iterator<ExtendedSchema> getVersionsWithSubjectPrefix(
      String prefix, boolean includeAliases, LookupFilter filter,
      boolean latestOnly, Predicate<Schema> postFilter)
      throws SchemaRegistryException;

  default Schema getLatestVersion(String subject) throws SchemaRegistryException {
    return getLatestVersion(subject, false);
  }

  /**
   * The latest version of {@code subject}: the highest version number, counting soft-deleted
   * versions if {@code returnDeletedSchema}; null if there is none.
   */
  Schema getLatestVersion(String subject, boolean returnDeletedSchema)
      throws SchemaRegistryException;

  List<Integer> deleteSubject(String subject, boolean permanentDelete)
      throws SchemaRegistryException;

  /**
   * Rejects a user-requested permanent delete when the subject's effective compatibilityPolicy
   * is LOGICAL or LOGICAL_V3. Cascading deletes of a STRONG association do not call this.
   */
  default void checkPermanentDeleteAllowed(String subject, boolean permanentDelete)
      throws SchemaRegistryException {
    if (!permanentDelete) {
      return;
    }
    CompatibilityPolicy policy =
        CompatibilityPolicy.forName(getConfigInScope(subject).getCompatibilityPolicy());
    if (CompatibilityPolicy.isLogical(policy)) {
      throw new OperationNotPermittedException("Permanent delete is not allowed for subject "
          + subject + " because compatibilityPolicy=" + policy);
    }
  }

  /**
   * Rejects a config update that would set provenanceAlgorithm wrongly. ENABLED is for a subject
   * only. Where a subject has versions, soft-deleted ones included, it cannot be turned off:
   * DISABLED is refused where the effective value is ENABLED, and so is clearing an own ENABLED.
   * A scope inheriting from this one keeps its effective value as this scope does.
   */
  default void checkProvenanceAlgorithmUpdate(String subject, ConfigUpdateRequest request)
      throws SchemaRegistryStoreException, OperationNotPermittedException {
    Optional<String> requested = request.getOptionalProvenanceAlgorithm();
    if (requested == null) {
      return;
    }
    ProvenanceAlgorithm algorithm = ProvenanceAlgorithm.forName(requested.orElse(null));
    if (requested.isPresent() && algorithm == null) {
      throw new OperationNotPermittedException("Invalid provenanceAlgorithm '"
          + requested.get() + "'; valid values are DISABLED and ENABLED");
    }
    boolean isSubject = isSubjectScope(subject);
    if (ProvenanceAlgorithm.isEnabled(algorithm)) {
      if (!isSubject) {
        throw new OperationNotPermittedException("provenanceAlgorithm may be ENABLED only on a "
            + "subject, not on " + describeScope(subject));
      }
      return;
    }
    Config scoped = algorithm != null ? getConfigInScope(subject) : getConfig(subject);
    if (!isProvenanceAlgorithmEnabled(scoped)
        || (isSubject && !hasAnyVersionForProvenanceLock(subject))) {
      return;
    }
    throw provenanceAlgorithmLocked(subject, isSubject);
  }

  /**
   * Rejects deleting a config whose own provenanceAlgorithm is ENABLED, for a subject with
   * versions. Hard-deleting a subject's last version still removes its config, with the subject.
   */
  default void checkProvenanceAlgorithmDelete(String subject)
      throws SchemaRegistryStoreException, OperationNotPermittedException {
    boolean isSubject = isSubjectScope(subject);
    if (!isProvenanceAlgorithmEnabled(getConfig(subject))
        || (isSubject && !hasAnyVersionForProvenanceLock(subject))) {
      return;
    }
    throw provenanceAlgorithmLocked(subject, isSubject);
  }

  // A subject's own config, as opposed to a context's, the global context's, a tenant's
  // wildcard or the top level's.
  private boolean isSubjectScope(String subject) {
    return subject != null && !QualifiedSubject.isContext(tenant(), subject);
  }

  /**
   * Whether {@code subject} has any version, soft-deleted ones included, as the provenanceAlgorithm
   * lock reads it. A registry whose version listing can lag its own writes overrides this with a
   * consistent read, so a version just registered is seen. The checks call it only for a config
   * whose provenanceAlgorithm is ENABLED.
   */
  default boolean hasAnyVersionForProvenanceLock(String subject)
      throws SchemaRegistryStoreException {
    try {
      return getAllVersions(subject, LookupFilter.INCLUDE_DELETED).hasNext();
    } catch (SchemaRegistryStoreException e) {
      throw e;
    } catch (SchemaRegistryException e) {
      throw new SchemaRegistryStoreException("Failed to read the versions of " + subject, e);
    }
  }

  private static String describeScope(String subject) {
    return subject != null ? subject : "the top-level config";
  }

  private static OperationNotPermittedException provenanceAlgorithmLocked(String subject,
      boolean isSubject) {
    return new OperationNotPermittedException("provenanceAlgorithm is ENABLED for "
        + (isSubject ? "subject " + subject + ", which has versions," : describeScope(subject))
        + " and cannot be disabled or removed");
  }

  private static boolean isProvenanceAlgorithmEnabled(Config config) {
    return config != null && ProvenanceAlgorithm.isEnabled(
        ProvenanceAlgorithm.forName(config.getProvenanceAlgorithm()));
  }

  /**
   * Whether {@code version} of {@code subject} is a valid backward step from
   * {@code previousVersion}, the version just before it, soft-deleted or not, or 0 if none, under
   * compatibilityPolicy=LOGICAL with members paired by provenance check id, whatever the subject's
   * config but its provenanceAlgorithm, which picks the checks: the errors found, empty if none.
   */
  default List<String> isLogicallyCompatibleByProvenance(String subject, int version,
      int previousVersion) throws SchemaRegistryException {
    throw new UnsupportedOperationException();
  }

  /**
   * As {@link #isLogicallyCompatibleByProvenance(String, int, int)}, under {@code policy}, one of
   * the logical policies.
   */
  default List<String> isLogicallyCompatibleByProvenance(String subject, int version,
      int previousVersion, CompatibilityPolicy policy) throws SchemaRegistryException {
    if (policy == CompatibilityPolicy.LOGICAL) {
      return isLogicallyCompatibleByProvenance(subject, version, previousVersion);
    }
    throw new UnsupportedOperationException();
  }

  /**
   * Whether compatibility for {@code subject} is checked against its soft-deleted versions too,
   * as under an effective LOGICAL or LOGICAL_V3 compatibilityPolicy: a soft-deleted version's
   * records are still read, and the tables those policies protect have applied it.
   */
  default boolean checksSoftDeletedVersions(String subject) throws SchemaRegistryException {
    return CompatibilityPolicy.isLogical(
        CompatibilityPolicy.forName(getConfigInScope(subject).getCompatibilityPolicy()));
  }

  /**
   * The latest version of {@code subject} compatibility is checked against: soft-deleted or not
   * where {@link #checksSoftDeletedVersions} says so, else the latest live one; null if none.
   */
  default Schema latestVersionToCheck(String subject) throws SchemaRegistryException {
    if (!checksSoftDeletedVersions(subject)) {
      return getLatestVersion(subject);
    }
    Iterator<SchemaKey> versions = getAllVersions(subject, LookupFilter.INCLUDE_DELETED);
    SchemaKey latest = null;
    while (versions.hasNext()) {
      SchemaKey key = versions.next();
      if (latest == null || key.getVersion() > latest.getVersion()) {
        latest = key;
      }
    }
    return latest == null ? null : get(subject, latest.getVersion(), true);
  }

  void deleteContext(String delimitedContext) throws SchemaRegistryException;

  default Schema lookUpSchemaUnderSubject(
      String subject, Schema schema, boolean lookupDeletedSchema)
      throws SchemaRegistryException {
    return lookUpSchemaUnderSubject(subject, schema, false, lookupDeletedSchema);
  }

  Schema lookUpSchemaUnderSubject(
      String subject, Schema schema, boolean normalize, boolean lookupDeletedSchema)
      throws SchemaRegistryException;

  Schema getLatestWithMetadata(
      String subject, Map<String, String> metadata, boolean lookupDeletedSchema)
      throws SchemaRegistryException;

  List<String> isCompatible(String subject,
                            Schema newSchema,
                            List<SchemaKey> previousSchemas,
                            boolean normalize) throws SchemaRegistryException;

  void close() throws IOException;

  int deleteSchemaVersion(String subject, int version,
                           boolean permanentDelete) throws SchemaRegistryException;

  default int deleteSchemaVersionOrForward(Map<String, String> requestProperties,
                                           String subject, int version,
                                           boolean permanentDelete) throws
          SchemaRegistryException {
    return version;
  }

  default String tenant() {
    return DEFAULT_TENANT;
  }

  /**
   * Can be used by subclasses to implement multi-tenancy
   *
   * @param tenant the tenant
   */
  default void setTenant(String tenant) {
  }

  /**
   * Whether the current registration context allows an empty-string or pure-wildcard
   * ({@code *}) subject name
   */
  default boolean allowEmptySubject() {
    return true;
  }

  SchemaRegistryConfig config();

  // Can be used to pass values between extensions
  Map<String, Object> properties();

  /**
   * Returns the metadata encoder, or {@code null} if SR-level encoding is disabled.
   */
  MetadataEncoderService getMetadataEncoder();

  void addUpdateRequestHandler(UpdateRequestHandler updateRequestHandler);

  Mode getModeInScope(String subject) throws SchemaRegistryStoreException;

  List<Handler.Singleton> getCustomHandler();

  void postInit() throws SchemaRegistryException;

  UpdateRequestHandler getCompositeUpdateRequestHandler();

  int normalizeContextLimit(int suppliedLimit);

  Config getConfigInScope(String subject) throws SchemaRegistryStoreException;

  Config getConfig(String subject) throws SchemaRegistryStoreException;

  List<String> listContexts() throws SchemaRegistryException;

  Schema lookUpSchemaUnderSubjectUsingContexts(String subject, Schema schema, boolean normalize,
                                               boolean lookupDeletedSchema) throws
          SchemaRegistryException;

  boolean hasSubjects(String subject, boolean lookupDeletedSubjects) throws
          SchemaRegistryStoreException;

  ParsedSchema parseSchema(Schema schema) throws InvalidSchemaException;

  ParsedSchema parseSchema(Schema schema, boolean validateAsNew, boolean normalize) throws
          InvalidSchemaException;

  Set<String> listSubjectsWithPrefix(String prefix, LookupFilter filter) throws
          SchemaRegistryException;

  int normalizeSubjectLimit(int suppliedLimit);

  int normalizeSchemaLimit(int suppliedLimit);

  void extractSchemaTags(Schema schema, List<String> tags) throws SchemaRegistryException;

  List<SubjectVersion> listVersionsForId(int id, String subject, boolean lookupDeleted) throws
          SchemaRegistryException;

  /**
   * The latest version of {@code subject} carrying schema id {@code id} itself, soft-deleted or
   * not, or null if none does.
   */
  default Integer latestVersionWithId(int id, String subject) throws SchemaRegistryException {
    List<SubjectVersion> versions = listVersionsForId(id, subject, true);
    return versions == null ? null : versions.stream()
        .filter(v -> v.getSubject().equals(subject))
        .map(SubjectVersion::getVersion)
        .max(Integer::compare)
        .orElse(null);
  }

  /**
   * The earliest version of {@code subject} carrying schema id {@code id} itself, soft-deleted or
   * not, or null if none does.
   */
  default Integer earliestVersionWithId(int id, String subject) throws SchemaRegistryException {
    List<SubjectVersion> versions = listVersionsForId(id, subject, true);
    return versions == null ? null : versions.stream()
        .filter(v -> v.getSubject().equals(subject))
        .map(SubjectVersion::getVersion)
        .min(Integer::compare)
        .orElse(null);
  }

  int normalizeSubjectVersionLimit(int suppliedLimit);

  SchemaString getByGuid(String guid, String format) throws SchemaRegistryException;

  List<ContextId> listIdsForGuid(String guid) throws SchemaRegistryException;

  Schema getUsingContexts(String subject, int version, boolean returnDeletedSchema) throws
          SchemaRegistryException;

  List<ContextId> getReferencedBy(String subject, VersionId versionId, boolean lookupDeletedSchema)
          throws SchemaRegistryException;

  boolean schemaVersionExists(String subject, VersionId versionId, boolean returnDeletedSchema)
          throws SchemaRegistryException;

  Mode getMode(String subject) throws SchemaRegistryStoreException;

  MetricsContainer getMetricsContainer();

  List<SchemaRegistryResourceExtension> getResourceExtensions();

  Config updateConfig(String subject, ConfigUpdateRequest config) throws
          SchemaRegistryStoreException, OperationNotPermittedException, UnknownLeaderException;

  void deleteSubjectConfig(String subject) throws SchemaRegistryStoreException,
          OperationNotPermittedException;

  void setMode(String subject, ModeUpdateRequest request, boolean force) throws
          SchemaRegistryException;

  void setMode(String subject, ModeUpdateRequest mode) throws SchemaRegistryException;

  SchemaProvider schemaProvider(String schemaType);

  Schema toSchemaEntity(SchemaValue schemaValue) throws SchemaRegistryStoreException;

  SchemaValue getSchemaValue(SchemaKey key) throws SchemaRegistryException;

  Set<String> subjects(String subject, boolean lookupDeletedSubjects) throws
          SchemaRegistryStoreException;

  void addCustomHandler(Handler.Singleton handler);

  void deleteSubjectMode(String subject) throws SchemaRegistryStoreException,
          OperationNotPermittedException;

  default void deleteSubjectMode(String subject, boolean recursive)
      throws SchemaRegistryStoreException, OperationNotPermittedException {}

  RuleSetHandler getRuleSetHandler();

  void setRuleSetHandler(RuleSetHandler ruleSetHandler);

  HostnameVerifier getHostnameVerifier() throws SchemaRegistryStoreException;

  SchemaRegistryIdentity myIdentity();

  boolean initialized();

  boolean healthy();

  SslFactory getSslFactory();

  LookupCache<SchemaRegistryKey, SchemaRegistryValue> getLookupCache();

  default KafkaStore<SchemaRegistryKey, SchemaRegistryValue> getKafkaStore() {
    return null;
  }

  default void clearOldSchemaCache() {}

  default void clearNewSchemaCache() {}

  default void invalidateFromNewSchemaCache(Schema schemaKey) {}

  default String getGroupId() {
    return null;
  }

  default String getKafkaClusterId() {
    return null;
  }

  default void deleteSubjectModeOrForward(String subject, boolean recursive,
                                          Map<String, String> headerProperties)
          throws SchemaRegistryStoreException, SchemaRegistryRequestForwardingException,
          OperationNotPermittedException, UnknownLeaderException {}

  default void setModeOrForward(String subject, ModeUpdateRequest mode, boolean force,
                                Map<String, String> headerProperties) throws
          SchemaRegistryException {}

  default Schema modifySchemaTagsOrForward(String subject, Schema schema, TagSchemaRequest request,
                                           Map<String, String> headerProperties) throws
          SchemaRegistryException {
    return null;
  }

  default Schema registerOrForward(String subject, RegisterSchemaRequest request,
                                   boolean normalize, Map<String, String> headerProperties) throws
          SchemaRegistryException {
    return registerOrForward(subject, request, normalize, false, headerProperties);
  }

  default Schema registerOrForward(String subject, RegisterSchemaRequest request,
                                   boolean normalize, boolean force,
                                   Map<String, String> headerProperties) throws
          SchemaRegistryException {
    return null;
  }

  default List<Integer> deleteSubjectOrForward(Map<String, String> requestProperties,
                                               String subject, boolean permanentDelete) throws
          SchemaRegistryException {
    return null;
  }

  default Config updateConfigOrForward(String subject, ConfigUpdateRequest newConfig,
                                       Map<String, String> headerProperties) throws
          SchemaRegistryStoreException, SchemaRegistryRequestForwardingException,
          UnknownLeaderException, OperationNotPermittedException {
    return null;
  }

  default void deleteConfigOrForward(String subject, Map<String, String> headerProperties) throws
          SchemaRegistryStoreException, SchemaRegistryRequestForwardingException,
          OperationNotPermittedException, UnknownLeaderException {}

  default void deleteContextOrForward(Map<String, String> requestProperties,
                                      String delimitedContext) throws SchemaRegistryException {}

  default AssociationResponse createAssociation(
      String context, boolean dryRun, AssociationCreateOrUpdateRequest request)
      throws SchemaRegistryException {
    return null;
  }

  default AssociationResponse createAssociationOrForward(String context, boolean dryRun,
      AssociationCreateOrUpdateRequest request,
      Map<String, String> headerProperties)
      throws SchemaRegistryException {
    return null;
  }

  default AssociationBatchResponse batchGetAssociations(
      boolean includeSchemas, AssociationBatchGetRequest request)
      throws SchemaRegistryException {
    return null;
  }

  default AssociationBatchResponse mutateAssociations(
      String context, boolean dryRun, AssociationBatchRequest request)
      throws SchemaRegistryException {
    return null;
  }

  default AssociationBatchResponse mutateAssociationsOrForward(
      String context, boolean dryRun,
      AssociationBatchRequest request,
      Map<String, String> headerProperties)
      throws SchemaRegistryException {
    return null;
  }

  default AssociationResponse createOrUpdateAssociation(
      String context, boolean dryRun, AssociationCreateOrUpdateRequest request)
      throws SchemaRegistryException {
    return null;
  }

  default AssociationResponse createOrUpdateAssociationOrForward(String context, boolean dryRun,
      AssociationCreateOrUpdateRequest request,
      Map<String, String> headerProperties)
      throws SchemaRegistryException {
    return null;
  }

  default Association getAssociationByGuid(String guid)
      throws SchemaRegistryException {
    return null;
  }

  default List<Association> getAssociationsBySubject(
      String subject, String resourceType, List<String> associationTypes,
      LifecyclePolicy lifecycle) throws SchemaRegistryException {
    return null;
  }

  default List<Association> getAssociationsByResourceId(
      String resourceId, String resourceType, List<String> associationTypes,
      LifecyclePolicy lifecycle) throws SchemaRegistryException {
    return null;
  }

  default List<Association> getAssociationsByResourceName(
      String resourceName, String resourceNamespace,
      String resourceType, List<String> associationTypes, LifecyclePolicy lifecycle)
      throws SchemaRegistryException {
    return null;
  }

  default List<Association> getAssociationsByResourceNamespace(
          String resourceNamespace,
          String resourceType, List<String> associationTypes, LifecyclePolicy lifecycle)
          throws SchemaRegistryException {
    return null;
  }

  default void deleteAssociations(
      String resourceId, String resourceType, List<String> associationTypes,
      boolean cascadeLifecycle)
      throws SchemaRegistryException {
  }

  default void deleteAssociationsOrForward(
      String subject,  // subject is only used for locking per tenant
      String resourceId, String resourceType, List<String> associationTypes,
      boolean cascadeLifecycle, boolean dryRun, Map<String, String> headerProperties)
      throws SchemaRegistryException {
  }

  /**
   * Deletes the associations for a resource. When {@code async} is true, implementations that
   * support it delete the association entries before returning and complete any cascaded
   * subject deletes in the background. A queued subject is deleted even if new versions are
   * registered under it before the background delete runs. Until then the subject still
   * exists, so recreating the resource with a different schema can fail. By default this runs
   * synchronously.
   */
  default void deleteAssociationsOrForward(
      String subject,  // subject is only used for locking per tenant
      String resourceId, String resourceType, List<String> associationTypes,
      boolean cascadeLifecycle, boolean dryRun, boolean async,
      Map<String, String> headerProperties)
      throws SchemaRegistryException {
    deleteAssociationsOrForward(subject, resourceId, resourceType, associationTypes,
        cascadeLifecycle, dryRun, headerProperties);
  }

  default void addLeaderChangeListener(Consumer<Boolean> listener) {}

  default boolean isLeader() {
    return false;
  }

  default SchemaRegistryIdentity leaderIdentity() {
    return null;
  }

  default RestService leaderRestService() {
    return null;
  }

  default void setLeader(@Nullable SchemaRegistryIdentity newLeader) throws
          SchemaRegistryTimeoutException, SchemaRegistryStoreException, IdGenerationException {}
}
