/*
 * Copyright 2023 Confluent Inc.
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

package io.confluent.kafka.schemaregistry.rest.client;

import static io.confluent.kafka.schemaregistry.storage.SchemaRegistry.DEFAULT_TENANT;
import static io.confluent.kafka.schemaregistry.utils.QualifiedSubject.TENANT_DELIMITER;

import io.confluent.kafka.schemaregistry.CompatibilityLevel;
import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.ProvenanceAlgorithm;
import io.confluent.kafka.schemaregistry.SchemaProvider;
import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.type.logical.LogicalAvroSchemaProvider;
import io.confluent.kafka.schemaregistry.client.SchemaMetadata;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.entities.Config;
import io.confluent.kafka.schemaregistry.client.rest.entities.Schema;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaReference;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaRegistryDeployment;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaRegistryServerVersion;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaString;
import io.confluent.kafka.schemaregistry.client.rest.entities.ExtendedSchema;
import io.confluent.kafka.schemaregistry.client.rest.entities.SubjectVersion;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.ConfigUpdateRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.ModeUpdateRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.RegisterSchemaRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.RegisterSchemaResponse;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.schemaregistry.exceptions.IdDoesNotMatchException;
import io.confluent.kafka.schemaregistry.exceptions.IncompatibleSchemaException;
import io.confluent.kafka.schemaregistry.exceptions.InvalidSchemaException;
import io.confluent.kafka.schemaregistry.exceptions.InvalidVersionException;
import io.confluent.kafka.schemaregistry.exceptions.OperationNotPermittedException;
import io.confluent.kafka.schemaregistry.exceptions.ReferenceExistsException;
import io.confluent.kafka.schemaregistry.exceptions.SchemaRegistryException;
import io.confluent.kafka.schemaregistry.exceptions.SchemaRegistryRequestForwardingException;
import io.confluent.kafka.schemaregistry.exceptions.SchemaRegistryStoreException;
import io.confluent.kafka.schemaregistry.exceptions.SchemaRegistryTimeoutException;
import io.confluent.kafka.schemaregistry.exceptions.SchemaVersionNotSoftDeletedException;
import io.confluent.kafka.schemaregistry.exceptions.SubjectNotSoftDeletedException;
import io.confluent.kafka.schemaregistry.exceptions.UnknownLeaderException;
import io.confluent.kafka.schemaregistry.rest.VersionId;
import io.confluent.kafka.schemaregistry.rest.exceptions.Errors;
import io.confluent.kafka.schemaregistry.rest.exceptions.RestInvalidCompatibilityException;
import io.confluent.kafka.schemaregistry.rest.exceptions.RestInvalidSchemaException;
import io.confluent.kafka.schemaregistry.storage.LookupFilter;
import io.confluent.kafka.schemaregistry.storage.Mode;
import io.confluent.kafka.schemaregistry.storage.SchemaKey;
import io.confluent.kafka.schemaregistry.storage.SchemaRegistry;
import io.confluent.kafka.schemaregistry.utils.AppInfoParser;
import io.confluent.kafka.schemaregistry.utils.Props;
import io.confluent.kafka.schemaregistry.rest.exceptions.RestInvalidModeException;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Local implementation of SchemaRegistryClient that can be used without going through HTTP.
 */
public class LocalSchemaRegistryClient implements SchemaRegistryClient {

  private static final Logger log = LoggerFactory.getLogger(LocalSchemaRegistryClient.class);

  private final SchemaRegistry schemaRegistry;
  private final Map<String, SchemaProvider> providers;

  public LocalSchemaRegistryClient(SchemaRegistry schemaRegistry) {
    this(schemaRegistry, null);
  }

  public LocalSchemaRegistryClient(
      SchemaRegistry schemaRegistry, List<SchemaProvider> providers) {
    this.schemaRegistry = schemaRegistry;
    // The default reads logical types DDL as well as Avro. Callers that supply their own providers
    // get exactly those, so DDL support follows from what they configure.
    this.providers = providers != null && !providers.isEmpty()
                     ? providers.stream().collect(Collectors.toMap(p -> p.schemaType(), p -> p))
                     : Collections.singletonMap(AvroSchema.TYPE, new LogicalAvroSchemaProvider());
    Map<String, Object> schemaProviderConfigs = new HashMap<>();
    schemaProviderConfigs.put(SchemaProvider.SCHEMA_VERSION_FETCHER_CONFIG, this);
    for (SchemaProvider provider : this.providers.values()) {
      provider.configure(schemaProviderConfigs);
    }
  }

  @Override
  public Optional<ParsedSchema> parseSchema(
      String schemaType,
      String schemaString,
      List<SchemaReference> references) {
    if (schemaType == null) {
      schemaType = AvroSchema.TYPE;
    }
    SchemaProvider schemaProvider = providers.get(schemaType);
    if (schemaProvider == null) {
      log.error("No provider found for schema type {}", schemaType);
      return Optional.empty();
    }
    return schemaProvider.parseSchema(schemaString, references);
  }

  @Override
  public Optional<ParsedSchema> parseSchema(Schema schema) {
    String schemaType = schema.getSchemaType();
    if (schemaType == null) {
      schemaType = AvroSchema.TYPE;
    }
    SchemaProvider schemaProvider = providers.get(schemaType);
    if (schemaProvider == null) {
      log.error("No provider found for schema type {}", schemaType);
      return Optional.empty();
    }
    return schemaProvider.parseSchema(schema, false);
  }

  @Override
  public synchronized List<Integer> getAllVersions(String subject)
      throws IOException, RestClientException {
    if (!DEFAULT_TENANT.equals(schemaRegistry.tenant())) {
      subject = schemaRegistry.tenant() + TENANT_DELIMITER + subject;
    }
    Iterator<SchemaKey> resultSchemas = null;
    List<Integer> allVersions = new ArrayList<>();
    String errorMessage = "Error while validating that subject "
        + subject
        + " exists in the registry";
    try {
      if (!schemaRegistry.hasSubjects(subject, false)) {
        throw Errors.subjectNotFoundException(subject);
      }
    } catch (SchemaRegistryStoreException e) {
      throw Errors.storeException(errorMessage, e);
    } catch (SchemaRegistryException e) {
      throw Errors.schemaRegistryException(errorMessage, e);
    }
    errorMessage = "Error while listing all versions for subject "
        + subject;
    try {
      resultSchemas = schemaRegistry.getAllVersions(subject, LookupFilter.DEFAULT);
    } catch (SchemaRegistryStoreException e) {
      throw Errors.storeException(errorMessage, e);
    } catch (SchemaRegistryException e) {
      throw Errors.schemaRegistryException(errorMessage, e);
    }
    while (resultSchemas.hasNext()) {
      SchemaKey schema = resultSchemas.next();
      allVersions.add(schema.getVersion());
    }
    return allVersions;
  }

  @Override
  public synchronized int register(String subject, ParsedSchema schema)
      throws IOException, RestClientException {
    return register(subject, schema, false);
  }

  @Override
  public synchronized int register(String subject, ParsedSchema schema, boolean normalize)
      throws IOException, RestClientException {
    return registerWithResponse(subject, schema, 0, -1, normalize, false).getId();
  }

  @Override
  public synchronized int register(String subject, ParsedSchema schema, int version, int id)
      throws IOException, RestClientException {
    return registerWithResponse(subject, schema, version, id, false, false).getId();
  }

  @Override
  public synchronized RegisterSchemaResponse registerWithResponse(
      String subject, ParsedSchema schema, boolean normalize, boolean propagateSchemaTags)
      throws IOException, RestClientException {
    return registerWithResponse(subject, schema, 0, -1, normalize, propagateSchemaTags);
  }

  private synchronized RegisterSchemaResponse registerWithResponse(
      String subject, ParsedSchema schema, int version, int id,
      boolean normalize, boolean propagateSchemaTags)
      throws IOException, RestClientException {
    if (!DEFAULT_TENANT.equals(schemaRegistry.tenant())) {
      subject = schemaRegistry.tenant() + TENANT_DELIMITER + subject;
    }
    final String qualified = subject;
    final Schema s = new Schema(subject, version, id, schema);
    return doRegister(qualified,
        () -> schemaRegistry.register(qualified, s, normalize, propagateSchemaTags));
  }

  /**
   * Registers the request whole, so that the operations only a request can carry -- the tags to
   * add and remove -- are applied as they would be over REST. Only the body is rewritten, to the
   * native schema the configured providers read it as, since the registry parses with its own
   * providers and those need not understand logical types DDL.
   */
  @Override
  public synchronized RegisterSchemaResponse registerWithRequestResponse(
      String subject, RegisterSchemaRequest request, boolean normalize)
      throws IOException, RestClientException {
    if (!DEFAULT_TENANT.equals(schemaRegistry.tenant())) {
      subject = schemaRegistry.tenant() + TENANT_DELIMITER + subject;
    }
    final String qualified = subject;
    final RegisterSchemaRequest nativeRequest = toNativeRequest(qualified, request);
    return doRegister(qualified,
        () -> schemaRegistry.register(qualified, nativeRequest, normalize));
  }

  /**
   * Copies a request with its body replaced by the native schema the configured providers read it
   * as, leaving every other field -- including the tag operations -- untouched. This is the same
   * rewrite the resource layer performs for a logical types DDL body arriving over REST.
   */
  private RegisterSchemaRequest toNativeRequest(String subject, RegisterSchemaRequest request) {
    RegisterSchemaRequest converted = request.copy();
    Optional<ParsedSchema> parsed = parseSchema(new Schema(subject, converted));
    if (!parsed.isPresent()) {
      throw Errors.invalidSchemaException(
          new InvalidSchemaException("Invalid schema of type " + request.getSchemaType()));
    }
    converted.setSchemaType(parsed.get().schemaType());
    converted.setSchema(parsed.get().canonicalString());
    converted.setMetadata(parsed.get().metadata());
    return converted;
  }

  /**
   * Runs a registration, translating what the registry throws into the equivalent REST error.
   */
  private synchronized RegisterSchemaResponse doRegister(
      String subject, Registration registration)
      throws IOException, RestClientException {
    try {
      return new RegisterSchemaResponse(registration.run());
    } catch (IdDoesNotMatchException e) {
      throw Errors.idDoesNotMatchException(e);
    } catch (InvalidSchemaException e) {
      throw Errors.invalidSchemaException(e);
    } catch (OperationNotPermittedException e) {
      throw Errors.operationNotPermittedException(e.getMessage());
    } catch (SchemaRegistryTimeoutException e) {
      throw Errors.operationTimeoutException("Register operation timed out", e);
    } catch (SchemaRegistryStoreException e) {
      throw Errors.storeException("Register schema operation failed while writing"
          + " to the backend store", e);
    } catch (SchemaRegistryRequestForwardingException e) {
      throw Errors.requestForwardingFailedException("Error while forwarding register schema request"
          + " to the leader", e);
    } catch (IncompatibleSchemaException e) {
      throw Errors.incompatibleSchemaException("Schema being registered is incompatible with an"
          + " earlier schema for subject "
          + "\"" + subject + "\"", e);
    } catch (UnknownLeaderException e) {
      throw Errors.unknownLeaderException("Leader not known.", e);
    } catch (SchemaRegistryException e) {
      throw Errors.schemaRegistryException("Error while registering schema", e);
    }
  }

  /** A registration to run, so that callers differing only in what they register share the
   * translation of what it throws. */
  @FunctionalInterface
  private interface Registration {
    Schema run() throws SchemaRegistryException;
  }

  @Override
  public synchronized ParsedSchema getSchemaById(int id) throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  @Override
  public synchronized ParsedSchema getSchemaBySubjectAndId(String subject, int id)
      throws IOException, RestClientException {
    Schema schema = getSchemaEntityBySubjectAndId(subject, id);
    return parseSchema(schema).get();
  }

  @Override
  public synchronized Schema getSchemaEntityBySubjectAndId(String subject, int id)
      throws IOException, RestClientException {
    if (!DEFAULT_TENANT.equals(schemaRegistry.tenant())) {
      subject = schemaRegistry.tenant() + TENANT_DELIMITER + subject;
    }
    SchemaString s = null;
    String errorMessage = "Error while retrieving schema with id " + id + " from the schema "
        + "registry";
    try {
      s = schemaRegistry.get(id, subject);
    } catch (SchemaRegistryStoreException e) {
      log.debug(errorMessage, e);
      throw Errors.storeException(errorMessage, e);
    } catch (SchemaRegistryException e) {
      throw Errors.schemaRegistryException(errorMessage, e);
    }
    if (s == null) {
      throw Errors.schemaNotFoundException(id);
    }
    return new Schema(s.getSubject(), s.getVersion(), id, s);
  }

  @Override
  public synchronized ParsedSchema getSchemaByGuid(String guid, String format)
      throws IOException, RestClientException {
    return getSchemaBySubjectAndGuid(null, guid, format);
  }

  @Override
  public synchronized ParsedSchema getSchemaBySubjectAndGuid(
      String subject, String guid, String format) throws IOException, RestClientException {
    SchemaString s = null;
    String errorMessage = "Error while retrieving schema with guid " + guid + " from the schema "
        + "registry";
    try {
      s = schemaRegistry.getByGuid(guid, format);
    } catch (SchemaRegistryStoreException e) {
      log.debug(errorMessage, e);
      throw Errors.storeException(errorMessage, e);
    } catch (SchemaRegistryException e) {
      throw Errors.schemaRegistryException(errorMessage, e);
    }
    if (s == null) {
      throw Errors.schemaNotFoundException(guid);
    }
    // Read as of the subject, in whose context its references resolve.
    return parseSchema(new Schema(subject, null, null, s)).get();
  }

  @Override
  public synchronized List<ParsedSchema> getSchemas(
      String subjectPrefix,
      boolean lookupDeletedSchema,
      boolean latestOnly)
      throws IOException, RestClientException {
    if (!DEFAULT_TENANT.equals(schemaRegistry.tenant())) {
      subjectPrefix = schemaRegistry.tenant() + TENANT_DELIMITER + subjectPrefix;
    }
    Iterator<ExtendedSchema> schemas = null;
    List<ParsedSchema> result = new ArrayList<>();
    String errorMessage = "Error while getting schemas for prefix " + subjectPrefix;
    try {
      schemas = schemaRegistry.getVersionsWithSubjectPrefix(
          subjectPrefix,
          false,
          lookupDeletedSchema ? LookupFilter.INCLUDE_DELETED : LookupFilter.DEFAULT,
          latestOnly,
          null);
    } catch (SchemaRegistryStoreException e) {
      throw Errors.storeException(errorMessage, e);
    } catch (SchemaRegistryException e) {
      throw Errors.schemaRegistryException(errorMessage, e);
    }
    while (schemas.hasNext()) {
      Schema s = schemas.next();
      result.add(parseSchema(s).get());
    }
    return result;
  }

  @Override
  public Collection<String> getAllSubjectsById(int id) throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  @Override
  public Collection<SubjectVersion> getAllVersionsById(int id) throws IOException,
      RestClientException {
    throw new UnsupportedOperationException();
  }

  @Override
  public Schema getByVersion(String subject, int version, boolean lookupDeletedSchema) {
    try {
      SchemaMetadata schema = getSchemaMetadata(subject, version, lookupDeletedSchema);
      return new Schema(subject, schema);
    } catch (IOException | RestClientException e) {
      throw new RuntimeException(e);
    }
  }

  @Override
  public synchronized SchemaMetadata getSchemaMetadata(String subject, int version)
      throws IOException, RestClientException {
    return getSchemaMetadata(subject, version, false);
  }

  public synchronized SchemaMetadata getSchemaMetadata(
      String subject, int version, boolean lookupDeletedSchema)
      throws IOException, RestClientException {
    if (!DEFAULT_TENANT.equals(schemaRegistry.tenant())) {
      subject = schemaRegistry.tenant() + TENANT_DELIMITER + subject;
    }
    VersionId versionId = null;
    try {
      versionId = new VersionId(version);
    } catch (InvalidVersionException e) {
      throw Errors.invalidVersionException(e.getMessage());
    }
    Schema s = null;
    String errorMessage = "Error while retrieving schema for subject "
        + subject
        + " with version "
        + version
        + " from the schema registry";
    try {
      s = schemaRegistry.get(subject, versionId.getVersionId(), lookupDeletedSchema);
      if (s == null) {
        if (!schemaRegistry.hasSubjects(subject, true)) {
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
    return new SchemaMetadata(s);
  }

  @Override
  public synchronized SchemaMetadata getLatestSchemaMetadata(String subject)
      throws IOException, RestClientException {
    return getSchemaMetadata(subject, -1);
  }

  @Override
  public synchronized SchemaMetadata getLatestSchemaMetadata(
      String subject, boolean lookupDeletedSchema) throws IOException, RestClientException {
    if (!lookupDeletedSchema) {
      return getLatestSchemaMetadata(subject);
    }
    if (!DEFAULT_TENANT.equals(schemaRegistry.tenant())) {
      subject = schemaRegistry.tenant() + TENANT_DELIMITER + subject;
    }
    String errorMessage = "Error while retrieving schema for subject "
        + subject
        + " with version latest from the schema registry";
    try {
      Schema s = schemaRegistry.getLatestVersion(subject, true);
      if (s == null) {
        throw Errors.subjectNotFoundException(subject);
      }
      return new SchemaMetadata(s);
    } catch (SchemaRegistryStoreException e) {
      log.debug(errorMessage, e);
      throw Errors.storeException(errorMessage, e);
    } catch (SchemaRegistryException e) {
      throw Errors.schemaRegistryException(errorMessage, e);
    }
  }

  @Override
  public synchronized int getVersion(String subject, ParsedSchema schema)
      throws IOException, RestClientException {
    return getVersion(subject, schema, false);
  }

  @Override
  public synchronized int getVersion(String subject, ParsedSchema schema, boolean normalize)
      throws IOException, RestClientException {
    return getIdWithResponse(subject, schema, normalize).getVersion();
  }

  @Override
  public boolean testCompatibility(String subject, ParsedSchema newSchema) throws IOException,
                                                                            RestClientException {
    throw new UnsupportedOperationException();
  }

  @Override
  public List<String> testCompatibilityVerbose(String subject, ParsedSchema newSchema)
          throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  /**
   * Checks a request against the subject's latest version. An invalid schema is reported in the
   * returned list rather than thrown, which is what the verbose form means: the caller asked for
   * the reasons a schema cannot be registered, and being unreadable is one of them.
   */
  @Override
  public List<String> testCompatibilityVerboseWithRequest(
      String subject, RegisterSchemaRequest request, boolean normalize)
      throws IOException, RestClientException {
    if (!DEFAULT_TENANT.equals(schemaRegistry.tenant())) {
      subject = schemaRegistry.tenant() + TENANT_DELIMITER + subject;
    }
    try {
      Schema schema = new Schema(subject, toNativeRequest(subject, request));
      // As registration checks it: under a logical policy, the latest version, soft-deleted or not.
      Schema latest = schemaRegistry.latestVersionToCheck(subject);
      List<SchemaKey> previousSchemas = latest != null
          ? Collections.singletonList(new SchemaKey(subject, latest.getVersion()))
          : Collections.emptyList();
      return schemaRegistry.isCompatible(subject, schema, previousSchemas, normalize);
    } catch (RestInvalidSchemaException | InvalidSchemaException e) {
      return Collections.singletonList(e.getMessage());
    } catch (SchemaRegistryException e) {
      throw Errors.schemaRegistryException(
          "Error while testing compatibility for subject " + subject, e);
    }
  }

  @Override
  public Config updateConfig(String subject, Config config)
      throws IOException,
             RestClientException {
    if (!DEFAULT_TENANT.equals(schemaRegistry.tenant())) {
      subject = schemaRegistry.tenant() + TENANT_DELIMITER + subject;
    }
    CompatibilityLevel compatibilityLevel =
        CompatibilityLevel.forName(config.getCompatibilityLevel());
    if (config.getCompatibilityLevel() != null && compatibilityLevel == null) {
      throw new RestInvalidCompatibilityException();
    }
    String provenanceAlgorithm = config.getProvenanceAlgorithm();
    if (provenanceAlgorithm != null && ProvenanceAlgorithm.forName(provenanceAlgorithm) == null) {
      throw new RestInvalidCompatibilityException("Invalid provenanceAlgorithm '"
          + provenanceAlgorithm + "'. Valid values are DISABLED and ENABLED");
    }
    try {
      ConfigUpdateRequest request = new ConfigUpdateRequest(config);
      schemaRegistry.checkProvenanceAlgorithmUpdate(subject, request);
      return schemaRegistry.updateConfig(subject, request);
    } catch (OperationNotPermittedException e) {
      throw Errors.operationNotPermittedException(e.getMessage());
    } catch (SchemaRegistryStoreException e) {
      throw Errors.storeException("Failed to update compatibility level", e);
    } catch (UnknownLeaderException e) {
      throw Errors.unknownLeaderException("Failed to update compatibility level", e);
    }
  }

  @Override
  public Config getConfig(String subject) throws IOException, RestClientException {
    if (!DEFAULT_TENANT.equals(schemaRegistry.tenant())) {
      subject = schemaRegistry.tenant() + TENANT_DELIMITER + subject;
    }
    try {
      Config config = schemaRegistry.getConfig(subject);
      if (config == null) {
        throw Errors.subjectLevelCompatibilityNotConfiguredException(subject);
      }
      return config;
    } catch (SchemaRegistryStoreException e) {
      throw Errors.storeException("Failed to get the configs for subject "
          + subject, e);
    }
  }

  @Override
  public void deleteConfig(String subject) throws IOException, RestClientException {
    if (!DEFAULT_TENANT.equals(schemaRegistry.tenant())) {
      subject = schemaRegistry.tenant() + TENANT_DELIMITER + subject;
    }
    try {
      schemaRegistry.checkProvenanceAlgorithmDelete(subject);
      schemaRegistry.deleteSubjectConfig(subject);
    } catch (OperationNotPermittedException e) {
      throw Errors.operationNotPermittedException(e.getMessage());
    } catch (SchemaRegistryStoreException e) {
      throw Errors.storeException("Failed to get the configs for subject "
          + subject, e);
    }
  }

  @Override
  public String setMode(String mode)
      throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  @Override
  public String setMode(String mode, String subject)
      throws IOException, RestClientException {
    return setMode(mode, subject, false);
  }

  @Override
  public String setMode(String mode, String subject, boolean force)
      throws IOException, RestClientException {
    if (!DEFAULT_TENANT.equals(schemaRegistry.tenant())) {
      subject = schemaRegistry.tenant() + TENANT_DELIMITER + subject;
    }
    try {
      if (mode != null) {
        Enum.valueOf(Mode.class,
            mode.toUpperCase(Locale.ROOT));
      }
    } catch (IllegalArgumentException e) {
      throw new RestInvalidModeException();
    }
    try {
      ModeUpdateRequest request = new ModeUpdateRequest(Optional.ofNullable(mode));
      schemaRegistry.setMode(subject, request, force);
    } catch (ReferenceExistsException e) {
      throw Errors.referenceExistsException(e.getMessage());
    } catch (OperationNotPermittedException e) {
      throw Errors.operationNotPermittedException(e.getMessage());
    } catch (SchemaRegistryStoreException e) {
      throw Errors.storeException("Failed to update mode", e);
    } catch (SchemaRegistryTimeoutException e) {
      throw Errors.operationTimeoutException("Update mode operation timed out", e);
    } catch (SchemaRegistryException e) {
      throw Errors.schemaRegistryException("Error while updating the mode", e);
    }
    return mode;
  }

  @Override
  public String getMode() throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  @Override
  public String getMode(String subject) throws IOException, RestClientException {
    if (!DEFAULT_TENANT.equals(schemaRegistry.tenant())) {
      subject = schemaRegistry.tenant() + TENANT_DELIMITER + subject;
    }
    try {
      Mode mode = schemaRegistry.getMode(subject);
      if (mode == null) {
        throw Errors.subjectLevelModeNotConfiguredException(subject);
      }
      return mode.name();
    } catch (SchemaRegistryException e) {
      throw Errors.storeException("Failed to get mode", e);
    }
  }

  @Override
  public Collection<String> getAllSubjects() throws IOException, RestClientException {
    throw new UnsupportedOperationException();
  }

  @Override
  public int getId(String subject, ParsedSchema schema)
      throws IOException, RestClientException {
    return getId(subject, schema, false);
  }

  @Override
  public int getId(String subject, ParsedSchema schema, boolean normalize)
      throws IOException, RestClientException {
    return getIdWithResponse(subject, schema, normalize).getId();
  }

  public String getGuid(String subject, ParsedSchema schema)
      throws IOException, RestClientException {
    return getGuid(subject, schema, false);
  }

  public String getGuid(
      String subject, ParsedSchema schema, boolean normalize)
      throws IOException, RestClientException {
    return getIdWithResponse(subject, schema, normalize).getGuid();
  }

  @Override
  public RegisterSchemaResponse getIdWithResponse(
      String subject, ParsedSchema schema, boolean normalize)
      throws IOException, RestClientException {
    if (!DEFAULT_TENANT.equals(schemaRegistry.tenant())) {
      subject = schemaRegistry.tenant() + TENANT_DELIMITER + subject;
    }
    return doLookUp(subject, new Schema(subject, 0, -1, schema), normalize);
  }

  @Override
  public RegisterSchemaResponse getIdWithRequestResponse(
      String subject, RegisterSchemaRequest request, boolean normalize)
      throws IOException, RestClientException {
    if (!DEFAULT_TENANT.equals(schemaRegistry.tenant())) {
      subject = schemaRegistry.tenant() + TENANT_DELIMITER + subject;
    }
    return doLookUp(subject, new Schema(subject, toNativeRequest(subject, request)), normalize);
  }

  private RegisterSchemaResponse doLookUp(String subject, Schema s, boolean normalize)
      throws IOException, RestClientException {
    Schema matchingSchema = null;
    try {
      if (!schemaRegistry.hasSubjects(subject, false)) {
        throw Errors.subjectNotFoundException(subject);
      }
      matchingSchema =
          schemaRegistry.lookUpSchemaUnderSubject(subject, s, normalize, false);
    } catch (SchemaRegistryException e) {
      throw Errors.schemaRegistryException("Error while looking up schema under subject " + subject,
          e);
    }
    if (matchingSchema == null) {
      throw Errors.schemaNotFoundException();
    }
    return new RegisterSchemaResponse(matchingSchema);
  }

  @Override
  public List<Integer> deleteSubject(String subject, boolean isPermanent)
          throws IOException, RestClientException {
    return deleteSubject(null, subject, isPermanent);
  }

  @Override
  public List<Integer> deleteSubject(
      Map<String, String> requestProperties,
      String subject,
      boolean isPermanent)
      throws IOException, RestClientException {
    if (!DEFAULT_TENANT.equals(schemaRegistry.tenant())) {
      subject = schemaRegistry.tenant() + TENANT_DELIMITER + subject;
    }
    try {
      if (!schemaRegistry.hasSubjects(subject, true)) {
        throw Errors.subjectNotFoundException(subject);
      }
      if (!isPermanent && !schemaRegistry.hasSubjects(subject, false)) {
        throw Errors.subjectSoftDeletedException(subject);
      }
      schemaRegistry.checkPermanentDeleteAllowed(subject, isPermanent);
      return schemaRegistry.deleteSubject(subject, isPermanent);
    } catch (ReferenceExistsException e) {
      throw Errors.referenceExistsException(e.getMessage());
    } catch (SubjectNotSoftDeletedException e) {
      throw Errors.subjectNotSoftDeletedException(subject);
    } catch (OperationNotPermittedException e) {
      throw Errors.operationNotPermittedException(e.getMessage());
    } catch (SchemaRegistryException e) {
      throw Errors.schemaRegistryException("Error while deleting the subject " + subject,
          e);
    }
  }

  @Override
  public Integer deleteSchemaVersion(String subject, String version, boolean isPermanent)
      throws IOException, RestClientException {
    return deleteSchemaVersion(null, subject, version, isPermanent);
  }

  @Override
  public Integer deleteSchemaVersion(
      Map<String, String> requestProperties,
      String subject,
      String version,
      boolean isPermanent)
      throws IOException, RestClientException {
    if (!DEFAULT_TENANT.equals(schemaRegistry.tenant())) {
      subject = schemaRegistry.tenant() + TENANT_DELIMITER + subject;
    }
    VersionId versionId = null;
    try {
      versionId = new VersionId(version);
    } catch (InvalidVersionException e) {
      throw Errors.invalidVersionException(e.getMessage());
    }
    Schema schema = null;
    String errorMessage =
        "Error while retrieving schema for subject "
            + subject
            + " with version "
            + version
            + " from the schema registry";
    try {
      if (schemaRegistry.schemaVersionExists(subject, versionId, true)) {
        if (!isPermanent
            && !schemaRegistry.schemaVersionExists(subject,
            versionId, false)) {
          throw Errors.schemaVersionSoftDeletedException(subject, version);
        }
      }
      schema = schemaRegistry.get(subject, versionId.getVersionId(), true);
      if (schema == null) {
        if (!schemaRegistry.hasSubjects(subject, true)) {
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

    try {
      schemaRegistry.checkPermanentDeleteAllowed(subject, isPermanent);
      schemaRegistry.deleteSchemaVersion(subject, schema.getVersion(), isPermanent);
    } catch (SchemaVersionNotSoftDeletedException e) {
      throw Errors.schemaVersionNotSoftDeletedException(e.getSubject(),
          e.getVersion());
    } catch (SchemaRegistryTimeoutException e) {
      throw Errors.operationTimeoutException("Delete Schema Version operation timed out", e);
    } catch (SchemaRegistryStoreException e) {
      throw Errors.storeException("Delete Schema Version operation failed while writing"
          + " to the backend store", e);
    } catch (SchemaRegistryRequestForwardingException e) {
      throw Errors
          .requestForwardingFailedException("Error while forwarding delete schema version request"
              + " to the leader", e);
    } catch (ReferenceExistsException e) {
      throw Errors.referenceExistsException(e.getMessage());
    } catch (UnknownLeaderException e) {
      throw Errors.unknownLeaderException("Leader not known.", e);
    } catch (OperationNotPermittedException e) {
      throw Errors.operationNotPermittedException(e.getMessage());
    } catch (SchemaRegistryException e) {
      throw Errors.schemaRegistryException("Error while deleting Schema Version", e);
    }
    return schema.getVersion();
  }

  @Override
  public SchemaRegistryDeployment getSchemaRegistryDeployment() 
      throws IOException, RestClientException {
    return Props.getSchemaRegistryDeployment(schemaRegistry.properties());
  }

  @Override
  public SchemaRegistryServerVersion getSchemaRegistryServerVersion()
      throws IOException, RestClientException {
    return new SchemaRegistryServerVersion(AppInfoParser.getVersion(), AppInfoParser.getCommitId());
  }

  @Override
  public void reset() {
  }
}
