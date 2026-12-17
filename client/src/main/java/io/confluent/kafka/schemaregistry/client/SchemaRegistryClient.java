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

import static io.confluent.kafka.schemaregistry.utils.QualifiedSubject.DEFAULT_TENANT;

import com.google.common.base.Ticker;
import io.confluent.kafka.schemaregistry.client.rest.entities.Association;
import io.confluent.kafka.schemaregistry.client.rest.entities.Config;
import io.confluent.kafka.schemaregistry.client.rest.entities.Metadata;
import io.confluent.kafka.schemaregistry.client.rest.entities.RuleSet;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaProvenance;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaRegistryDeployment;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaRegistryServerVersion;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationBatchGetRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationBatchRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationBatchResponse;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationCreateOrUpdateRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationResponse;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.RegisterSchemaRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.RegisterSchemaResponse;
import java.io.Closeable;
import java.io.IOException;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.rest.entities.Schema;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaReference;
import io.confluent.kafka.schemaregistry.client.rest.entities.SubjectVersion;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;

public interface SchemaRegistryClient extends Closeable, SchemaVersionFetcher {

  default String tenant() {
    return DEFAULT_TENANT;
  }

  default Ticker ticker() {
    return Ticker.systemTicker();
  }

  Optional<ParsedSchema> parseSchema(
      String schemaType,
      String schemaString,
      List<SchemaReference> references);

  default Optional<ParsedSchema> parseSchema(
      String schemaType,
      String schemaString,
      List<SchemaReference> references,
      Metadata metadata,
      RuleSet ruleSet) {
    return parseSchema(schemaType, schemaString, references).map(s -> s.copy(metadata, ruleSet));
  }

  default Optional<ParsedSchema> parseSchema(Schema schema) {
    return parseSchema(
        schema.getSchemaType(),
        schema.getSchema(),
        schema.getReferences(),
        schema.getMetadata(),
        schema.getRuleSet()
    );
  }

  default ParsedSchema parseSchemaOrElseThrow(Schema schema) throws IOException {
    return parseSchema(schema)
        .orElseThrow(() -> new IOException("Invalid schema " + schema.getSchema()
        + " with refs " + schema.getReferences()
        + " of type " + schema.getSchemaType()));
  }

  /**
   * @deprecated use {@link #register(String, ParsedSchema)} instead;
   *     for example, you can convert a {@link Schema} into a {@link ParsedSchema}
   *     via {@code new AvroSchema(schema)}
   */
  @Deprecated
  default int register(String subject, org.apache.avro.Schema schema) throws IOException,
      RestClientException {
    return register(subject, new AvroSchema(schema));
  }

  public int register(String subject, ParsedSchema schema) throws IOException, RestClientException;


  default int register(String subject, ParsedSchema schema, boolean normalize)
      throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  /**
   * @deprecated use {@link #register(String, ParsedSchema, int, int)} instead;
   *     for example, you can convert a {@link Schema} into a {@link ParsedSchema}
   *     via {@code new AvroSchema(schema)}
   */
  @Deprecated
  default int register(String subject, org.apache.avro.Schema schema, int version, int id)
      throws IOException,
      RestClientException {
    return register(subject, new AvroSchema(schema), version, id);
  }

  public int register(String subject, ParsedSchema schema, int version, int id) throws IOException,
      RestClientException;

  default RegisterSchemaResponse registerWithResponse(
      String subject, ParsedSchema schema, boolean normalize)
      throws IOException, RestClientException {
    return registerWithResponse(subject, schema, normalize, false);
  }

  default RegisterSchemaResponse registerWithResponse(
      String subject, ParsedSchema schema, boolean normalize, boolean propagateSchemaTags)
      throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  default RegisterSchemaResponse registerWithRequestResponse(
      String subject, RegisterSchemaRequest request, boolean normalize)
      throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  /**
   * @deprecated use {@link #getSchemaById(int)} instead
   */
  @Deprecated
  default org.apache.avro.Schema getByID(int id) throws IOException, RestClientException {
    return getById(id);
  }

  /**
   * @deprecated use {@link #getSchemaById(int)} instead
   */
  @Deprecated
  default org.apache.avro.Schema getById(int id) throws IOException, RestClientException {
    ParsedSchema schema = getSchemaById(id);
    return schema instanceof AvroSchema ? ((AvroSchema) schema).rawSchema() : null;
  }

  public ParsedSchema getSchemaById(int id) throws IOException, RestClientException;

  /**
   * @deprecated use {@link #getSchemaBySubjectAndId(String, int)} instead
   */
  @Deprecated
  default org.apache.avro.Schema getBySubjectAndID(String subject, int id)
      throws IOException, RestClientException {
    return getBySubjectAndId(subject, id);
  }

  /**
   * @deprecated use {@link #getSchemaBySubjectAndId(String, int)} instead
   */
  @Deprecated
  default org.apache.avro.Schema getBySubjectAndId(String subject, int id)
      throws IOException, RestClientException {
    ParsedSchema schema = getSchemaBySubjectAndId(subject, id);
    return schema instanceof AvroSchema ? ((AvroSchema) schema).rawSchema() : null;
  }

  public ParsedSchema getSchemaBySubjectAndId(String subject, int id)
      throws IOException, RestClientException;

  default Schema getSchemaEntityBySubjectAndId(String subject, int id)
      throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  default ParsedSchema getSchemaByGuid(String guid, String format)
      throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  /**
   * The schema with the given GUID, its references read in the given subject's context, where the
   * GUID is taken to have been written: a reference subject without a context is resolved in its
   * referrer's, which a GUID alone does not tell.
   */
  default ParsedSchema getSchemaBySubjectAndGuid(String subject, String guid, String format)
      throws IOException, RestClientException {
    return getSchemaByGuid(guid, format);
  }

  public default List<ParsedSchema> getSchemas(
      String subjectPrefix,
      boolean lookupDeletedSchema,
      boolean latestOnly)
      throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  /**
   * Returns the schemas of the subjects starting with {@code subjectPrefix}, as
   * {@link #getSchemas} does, but unparsed, with the subject and version of each.
   */
  default List<Schema> getSchemaEntities(
      String subjectPrefix,
      boolean lookupDeletedSchema,
      boolean latestOnly)
      throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  public Collection<String> getAllSubjectsById(int id) throws IOException, RestClientException;

  default Collection<SubjectVersion> getAllVersionsById(int id) throws IOException,
      RestClientException {
    throw new UnsupportedOperationException();
  }

  @Override
  default Schema getByVersion(String subject, int version, boolean lookupDeletedSchema) {
    throw new UnsupportedOperationException();
  }

  public SchemaMetadata getLatestSchemaMetadata(String subject)
      throws IOException, RestClientException;

  /**
   * Returns the latest schema rendered in {@code format}, which the registry interprets -- the
   * formats a schema can be rendered in depend on its type.
   */
  default SchemaMetadata getLatestSchemaMetadata(String subject, String format)
      throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  /**
   * As {@link #getLatestSchemaMetadata(String)}, with the latest being the highest version, a
   * soft-deleted one included, if {@code lookupDeletedSchema}.
   */
  default SchemaMetadata getLatestSchemaMetadata(String subject, boolean lookupDeletedSchema)
      throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  /**
   * As {@link #getLatestSchemaMetadata(String, String)}, with the latest being the highest
   * version, a soft-deleted one included, if {@code lookupDeletedSchema}.
   */
  default SchemaMetadata getLatestSchemaMetadata(String subject, String format,
      boolean lookupDeletedSchema) throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  public SchemaMetadata getSchemaMetadata(String subject, int version)
      throws IOException, RestClientException;

  /**
   * Returns a version of a schema rendered in {@code format}, which the registry interprets --
   * the formats a schema can be rendered in depend on its type.
   */
  default SchemaMetadata getSchemaMetadata(String subject, int version, String format)
      throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  default SchemaMetadata getSchemaMetadata(String subject, int version,
      boolean lookupDeletedSchema) throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  /**
   * As {@link #getSchemaMetadata(String, int, String)}, finding a soft-deleted version too if
   * {@code lookupDeletedSchema}.
   */
  default SchemaMetadata getSchemaMetadata(String subject, int version, String format,
      boolean lookupDeletedSchema) throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  default SchemaMetadata getLatestWithMetadata(String subject, Map<String, String> metadata,
      boolean lookupDeletedSchema) throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  @Deprecated
  default int getVersion(String subject, org.apache.avro.Schema schema)
      throws IOException, RestClientException {
    return getVersion(subject, new AvroSchema(schema));
  }

  public int getVersion(String subject, ParsedSchema schema)
      throws IOException, RestClientException;

  default int getVersion(String subject, ParsedSchema schema, boolean normalize)
      throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  /**
   * The provenance of {@code subject}'s columns between the versions carrying two schema ids —
   * every column's inlined path and an id, equal within the response wherever a column
   * continues, renames included — in either order. The form a
   * deserializer uses, since a record carries a schema id and never a version.
   * {@code includeInterior} reports every version between the two as well, rather than the ends
   * only; every version is computed either way, so the ends' ids are the same. Each Protobuf
   * version is read as its schema names: one message, or all its top-level messages, a path then
   * leading with the message, when it names no root and declares several.
   */
  default SchemaProvenance getProvenanceById(String subject, int fromId, int toId,
      boolean includeInterior) throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  /**
   * As {@link #getProvenanceById}; with {@code compatibilityPolicy} {@code "LOGICAL"}, each version
   * also says whether it is a valid backward step from the version just before it under that
   * policy, columns paired by provenance, whatever the subject's config, with the errors found.
   * A version with an earlier version's schema id never is. A {@code null} policy is the
   * four-argument form.
   */
  default SchemaProvenance getProvenanceById(String subject, int fromId, int toId,
      boolean includeInterior, String compatibilityPolicy)
      throws IOException, RestClientException {
    if (compatibilityPolicy == null) {
      return getProvenanceById(subject, fromId, toId, includeInterior);
    }
    throw new UnsupportedOperationException();
  }

  /**
   * As {@link #getProvenanceById}, between two versions, each a version number or {@code
   * "latest"}.
   */
  default SchemaProvenance getProvenanceByVersion(String subject, String fromVersion,
      String toVersion, boolean includeInterior) throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  /**
   * As {@link #getProvenanceByVersion}, with {@code compatibilityPolicy} as for
   * {@link #getProvenanceById(String, int, int, boolean, String)}.
   */
  default SchemaProvenance getProvenanceByVersion(String subject, String fromVersion,
      String toVersion, boolean includeInterior, String compatibilityPolicy)
      throws IOException, RestClientException {
    if (compatibilityPolicy == null) {
      return getProvenanceByVersion(subject, fromVersion, toVersion, includeInterior);
    }
    throw new UnsupportedOperationException();
  }

  /**
   * As {@link #getProvenanceByVersion(String, String, String, boolean, String)}. The response
   * states the subject's provenanceAlgorithm; with {@code ifEnabled}, a subject whose
   * provenanceAlgorithm is not ENABLED gets only its name and provenanceAlgorithm, and no versions.
   * A client that cannot pass {@code ifEnabled}, such as one wrapping another that implements only
   * the forms without it, asks without it: the full answer states the setting too.
   */
  default SchemaProvenance getProvenanceByVersion(String subject, String fromVersion,
      String toVersion, boolean includeInterior, String compatibilityPolicy, boolean ifEnabled)
      throws IOException, RestClientException {
    return getProvenanceByVersion(subject, fromVersion, toVersion, includeInterior,
        compatibilityPolicy);
  }

  /**
   * As {@link #getProvenanceById}, from the version carrying schema id {@code fromId} to version
   * {@code toVersion}: the form a deserializer uses when its reader is pinned to a version, as one
   * schema id may sit under several versions.
   */
  default SchemaProvenance getProvenanceToVersion(String subject, int fromId, int toVersion,
      boolean includeInterior) throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  /**
   * As {@link #getProvenanceToVersion}, with {@code compatibilityPolicy} as for
   * {@link #getProvenanceById(String, int, int, boolean, String)}.
   */
  default SchemaProvenance getProvenanceToVersion(String subject, int fromId, int toVersion,
      boolean includeInterior, String compatibilityPolicy)
      throws IOException, RestClientException {
    if (compatibilityPolicy == null) {
      return getProvenanceToVersion(subject, fromId, toVersion, includeInterior);
    }
    throw new UnsupportedOperationException();
  }

  public List<Integer> getAllVersions(String subject) throws IOException, RestClientException;

  default List<Integer> getAllVersions(String subject, boolean lookupDeletedSchema)
      throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  @Deprecated
  default boolean testCompatibility(String subject, org.apache.avro.Schema schema)
      throws IOException, RestClientException {
    return testCompatibility(subject, new AvroSchema(schema));
  }

  public boolean testCompatibility(String subject, ParsedSchema schema)
      throws IOException, RestClientException;

  default List<String> testCompatibilityVerbose(String subject, ParsedSchema schema)
          throws IOException, RestClientException {
    return testCompatibilityVerbose(subject, schema, false);
  }

  default List<String> testCompatibilityVerbose(
      String subject, ParsedSchema schema, boolean normalize)
      throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  default List<String> testCompatibilityVerboseWithRequest(
      String subject, RegisterSchemaRequest request, boolean normalize)
      throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  default String updateCompatibility(String subject, String compatibility)
      throws IOException, RestClientException {
    return updateConfig(subject, new Config(compatibility)).getCompatibilityLevel();
  }

  default String getCompatibility(String subject) throws IOException, RestClientException {
    return getConfig(subject).getCompatibilityLevel();
  }

  default String getCompatibility(
      String subject, boolean defaultToGlobal)
      throws IOException, RestClientException {
    return getConfig(subject, defaultToGlobal).getCompatibilityLevel();
  }

  default void deleteCompatibility(String subject) throws IOException, RestClientException {
    deleteConfig(subject);
  }

  default Config updateConfig(String subject, Config config)
      throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  default Config getConfig(String subject) throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  default Config getConfig(
      String subject, boolean defaultToGlobal)
      throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  default void deleteConfig(String subject) throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  public String setMode(String mode)
      throws IOException, RestClientException;

  public String setMode(String mode, String subject)
      throws IOException, RestClientException;

  default String setMode(String mode, String subject, boolean force)
      throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  public String getMode() throws IOException, RestClientException;

  public String getMode(String subject) throws IOException, RestClientException;

  default void deleteMode(String subject) throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  default Collection<String> getAllContexts() throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  default SchemaRegistryDeployment getSchemaRegistryDeployment() 
      throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  default SchemaRegistryServerVersion getSchemaRegistryServerVersion()
      throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  public Collection<String> getAllSubjects() throws IOException, RestClientException;

  default Collection<String> getAllSubjects(boolean lookupDeletedSubject) throws IOException,
      RestClientException {
    throw new UnsupportedOperationException();
  }

  default Collection<String> getAllSubjectsByPrefix(String subjectPrefix) throws IOException,
      RestClientException {
    throw new UnsupportedOperationException();
  }

  @Deprecated
  default int getId(String subject, org.apache.avro.Schema schema)
      throws IOException, RestClientException {
    return getId(subject, new AvroSchema(schema));
  }

  int getId(String subject, ParsedSchema schema) throws IOException, RestClientException;

  default int getId(String subject, ParsedSchema schema, boolean normalize)
      throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  default String getGuid(String subject, ParsedSchema schema)
      throws IOException, RestClientException {
    return getGuid(subject, schema, false);
  }

  default String getGuid(
      String subject, ParsedSchema schema, boolean normalize)
      throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  default RegisterSchemaResponse getIdWithResponse(
      String subject, ParsedSchema schema, boolean normalize)
      throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  default RegisterSchemaResponse getIdWithRequestResponse(
      String subject, RegisterSchemaRequest request, boolean normalize)
      throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  public default List<Integer> deleteSubject(String subject) throws IOException,
          RestClientException {
    return deleteSubject(subject, false);
  }

  public default List<Integer> deleteSubject(String subject, boolean isPermanent)
          throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  public default List<Integer> deleteSubject(Map<String, String> requestProperties, String subject)
      throws IOException, RestClientException {
    return deleteSubject(requestProperties, subject, false);
  }

  public default List<Integer> deleteSubject(Map<String,
          String> requestProperties, String subject, boolean isPermanent)
          throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  public default Integer deleteSchemaVersion(String subject, String version)
      throws IOException, RestClientException {
    return deleteSchemaVersion(subject, version, false);
  }

  public default Integer deleteSchemaVersion(
          String subject,
          String version,
          boolean isPermanent)
          throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  public default Integer deleteSchemaVersion(
      Map<String, String> requestProperties,
      String subject,
      String version)
      throws IOException, RestClientException {
    return deleteSchemaVersion(requestProperties, subject, version, false);
  }

  public default Integer deleteSchemaVersion(
      Map<String, String> requestProperties,
      String subject,
      String version,
      boolean isPermanent)
      throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  public void reset();

  @Override
  default void close() throws IOException {}

  public default AssociationResponse createAssociation(
      AssociationCreateOrUpdateRequest request)
      throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  public default AssociationResponse createOrUpdateAssociation(
          AssociationCreateOrUpdateRequest request)
          throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  public default List<Association> getAssociationsBySubject(String subject,
                                                            String resourceType,
                                                            List<String> associationTypes,
                                                            String lifecycle,
                                                            int offset, int limit)
          throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  public default List<Association> getAssociationsByResourceId(String resourceId,
                                                               String resourceType,
                                                               List<String> associationTypes,
                                                               String lifecycle,
                                                               int offset, int limit)
          throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  public default List<Association> getAssociationsByResourceName(String resourceName,
      String resourceNamespace,
      String resourceType,
      List<String> associationTypes,
      String lifecycle,
      int offset, int limit)
      throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  public default void deleteAssociations(String resourceId, String resourceType,
                                         List<String> associationTypes, boolean cascadeLifecycle)
          throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  public default AssociationBatchResponse batchGetAssociations(
      boolean includeSchemas, AssociationBatchGetRequest request)
      throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  public default AssociationBatchResponse mutateAssociations(
      String context, Boolean dryRun, AssociationBatchRequest request)
      throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }
}
