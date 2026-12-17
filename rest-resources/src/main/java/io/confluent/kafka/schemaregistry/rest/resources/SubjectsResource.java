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

package io.confluent.kafka.schemaregistry.rest.resources;

import io.confluent.kafka.schemaregistry.type.logical.provenance.AmbiguousProvenanceException;
import io.confluent.kafka.schemaregistry.type.logical.provenance.ProvenanceHistory;
import com.github.benmanes.caffeine.cache.AsyncCache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.confluent.kafka.schemaregistry.CompatibilityPolicy;
import io.confluent.kafka.schemaregistry.ProvenanceAlgorithm;
import io.confluent.kafka.schemaregistry.client.rest.entities.ProvenanceVersion;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaProvenance;
import io.confluent.kafka.schemaregistry.exceptions.InvalidVersionException;
import io.confluent.kafka.schemaregistry.rest.VersionId;
import io.confluent.kafka.schemaregistry.storage.SchemaKey;
import io.confluent.kafka.schemaregistry.type.logical.TypeTooDeepException;
import io.confluent.kafka.schemaregistry.type.logical.ValidationException;
import io.confluent.kafka.schemaregistry.type.logical.provenance.RecursiveTypeException;
import io.confluent.kafka.schemaregistry.type.logical.provenance.TooManyLocationsException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.ParsedSchemaHolder;
import io.confluent.kafka.schemaregistry.client.rest.Versions;
import io.confluent.kafka.schemaregistry.client.rest.entities.Config;
import io.confluent.kafka.schemaregistry.client.rest.entities.ErrorMessage;
import io.confluent.kafka.schemaregistry.client.SchemaMetadata;
import io.confluent.kafka.schemaregistry.client.rest.entities.Schema;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.RegisterSchemaRequest;
import io.confluent.kafka.schemaregistry.exceptions.AssociationForSubjectExistsException;
import io.confluent.kafka.schemaregistry.exceptions.InvalidSchemaException;
import io.confluent.kafka.schemaregistry.exceptions.OperationNotPermittedException;
import io.confluent.kafka.schemaregistry.exceptions.ReferenceExistsException;
import io.confluent.kafka.schemaregistry.exceptions.SchemaRegistryException;
import io.confluent.kafka.schemaregistry.exceptions.SchemaRegistryStoreException;
import io.confluent.kafka.schemaregistry.exceptions.SchemaRegistryTimeoutException;
import io.confluent.kafka.schemaregistry.exceptions.SubjectNotFoundException;
import io.confluent.kafka.schemaregistry.exceptions.SubjectNotSoftDeletedException;
import io.confluent.kafka.schemaregistry.exceptions.SubjectSoftDeletedException;
import io.confluent.kafka.schemaregistry.rest.SchemaRegistryConfig;
import io.confluent.kafka.schemaregistry.rest.exceptions.Errors;
import io.confluent.kafka.schemaregistry.storage.LogicalPolicyChecker;
import io.confluent.kafka.schemaregistry.storage.LookupFilter;
import io.confluent.kafka.schemaregistry.storage.SchemaRegistry;
import io.confluent.kafka.schemaregistry.utils.QualifiedSubject;
import io.confluent.rest.annotations.PerformanceMetric;
import io.confluent.rest.exceptions.RestConstraintViolationException;
import io.confluent.rest.exceptions.RestException;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.ArraySchema;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import io.swagger.v3.oas.annotations.tags.Tags;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;

import jakarta.inject.Inject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.DefaultValue;
import jakarta.ws.rs.DELETE;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.container.Suspended;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.UriInfo;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

@Path("/subjects")
@Produces({Versions.SCHEMA_REGISTRY_V1_JSON_WEIGHTED,
           Versions.SCHEMA_REGISTRY_DEFAULT_JSON_WEIGHTED,
           Versions.JSON_WEIGHTED})
@Consumes({Versions.SCHEMA_REGISTRY_V1_JSON,
           Versions.SCHEMA_REGISTRY_DEFAULT_JSON,
           Versions.JSON, Versions.GENERIC_REQUEST})
public class SubjectsResource {

  public static final String apiTag = "Subjects (v1)";
  private static final Logger log = LoggerFactory.getLogger(SubjectsResource.class);

  // The most messages a version's compatibility verdict carries; the count of the rest is last.
  private static final int MAX_MESSAGES = 100;

  private final SchemaRegistry schemaRegistry;
  private final RequestHeaderBuilder requestHeaderBuilder = new RequestHeaderBuilder();


  /**
   * Provenance over one requested range, keyed by the subject, the mode, whether the interior is
   * kept, and every (version, schema id) in the range, soft-deleted versions included. It is
   * computed over the range alone — its ends and everything between — so a version outside it,
   * however old or however broken, has no effect. Any registration, or a version's removal, inside
   * the range changes the key, so nothing needs invalidating; a soft delete changes nothing
   * provenance depends on, as soft-deleted versions are included. Many readers asking for the
   * same range collapse into one computation per node. Asynchronous, so that a long computation
   * holds no lock other keys wait on; it still runs on the thread of the request that started it.
   * Weighed by the locations each range holds.
   */
  private final AsyncCache<List<Object>, Computed> provenanceCache = Caffeine.newBuilder()
      .maximumWeight(maxCachedLocations(Runtime.getRuntime().maxMemory()))
      .weigher((List<Object> key, Computed computed) -> cacheWeight(key, computed.locations()))
      .buildAsync();

  // The request, for asSent; null where the server doesn't inject it.
  @Context
  UriInfo uriInfo;

  @Inject
  public SubjectsResource(SchemaRegistry schemaRegistry) {
    this.schemaRegistry = schemaRegistry;
  }

  /**
   * A query parameter's value, empty if it was sent empty. Not every JAX-RS server hands an
   * empty value over: Quarkus REST gives it as absent, and so the default in its place.
   */
  private String asSent(String name, String value) {
    if (uriInfo != null) {
      List<String> sent = uriInfo.getQueryParameters().get(name);
      if (sent != null && !sent.isEmpty() && sent.get(0).isEmpty()) {
        return "";
      }
    }
    return value;
  }

  @POST
  @DocumentedName("lookUpSchemaUnderSubject")
  @Path("/{subject}")
  @Operation(summary = "Lookup schema under subject",
      description = "Check if a schema has already been registered under the specified subject."
      + " If so, this returns the schema string along with its globally unique identifier, its "
      + "version under this subject and the subject name.",
      responses = {
        @ApiResponse(responseCode = "200", description = "The schema.", content = @Content(schema =
          @io.swagger.v3.oas.annotations.media.Schema(implementation = Schema.class))),
        @ApiResponse(responseCode = "404",
          description = "Not Found. "
                  + "Error code 40401 indicates subject not found. "
                  + "Error code 40403 indicates schema not found.",
          content = @Content(schema = @io.swagger.v3.oas.annotations.media.Schema(implementation =
                  ErrorMessage.class))),
        @ApiResponse(responseCode = "500",
          description = "Internal Server Error.",
          content = @Content(schema = @io.swagger.v3.oas.annotations.media.Schema(implementation =
                  ErrorMessage.class)))})
  @Tags(@Tag(name = apiTag))
  @PerformanceMetric("subjects.get-schema")
  public void lookUpSchemaUnderSubject(
      final @Suspended AsyncResponse asyncResponse,
      @Parameter(description = "Subject under which the schema will be registered", required = true)
      @PathParam("subject") String subject,
      @Parameter(description = "Whether to normalize the given schema")
      @QueryParam("normalize") boolean normalize,
      @Parameter(description = "Desired output format, dependent on schema type")
      @DefaultValue("") @QueryParam("format") String format,
      @Parameter(description = "Whether to lookup deleted schemas")
      @QueryParam("deleted") boolean lookupDeletedSchema,
      @Parameter(description = "Schema", required = true)
      @NotNull RegisterSchemaRequest request) {
    log.debug("Schema lookup under subject {}, deleted {}, type {}",
             subject, lookupDeletedSchema, request.getSchemaType());

    subject = QualifiedSubject.normalize(schemaRegistry.tenant(), subject);

    io.confluent.kafka.schemaregistry.client.rest.entities.Schema matchingSchema;
    try {
      // returns version if the schema exists. Otherwise returns 404
      Schema schema = new Schema(subject, request);
      if (!normalize) {
        normalize = Boolean.TRUE.equals(schemaRegistry.getConfigInScope(subject).isNormalize());
      }
      matchingSchema = schemaRegistry.lookUpSchemaUnderSubjectUsingContexts(
          subject, schema, normalize, lookupDeletedSchema);
      if (matchingSchema == null) {
        if (!schemaRegistry.hasSubjects(subject, lookupDeletedSchema)) {
          throw Errors.subjectNotFoundException(subject);
        } else {
          throw Errors.schemaNotFoundException();
        }
      }
      if (format != null && !format.trim().isEmpty()) {
        // Schema.setSchema(...) nulls the guid, and getGuid() then recomputes it as an MD5 of the
        // new schema string -- so capture the real guid up front and restore it after rendering,
        // whether the body is logical DDL or a native-formatter output.
        String originalGuid = matchingSchema.getGuid();
        if (LogicalFormat.isLogical(format)) {
          matchingSchema.setSchema(LogicalFormat.convertToLogical(schemaRegistry, matchingSchema));
        } else {
          ParsedSchema parsedSchema = schemaRegistry.parseSchema(matchingSchema, false, false);
          matchingSchema.setSchema(parsedSchema.formattedString(format));
        }
        matchingSchema.setGuid(originalGuid);
      }
    } catch (InvalidSchemaException e) {
      throw Errors.invalidSchemaException(e);
    } catch (SchemaRegistryException e) {
      throw Errors.schemaRegistryException("Error while looking up schema under subject " + subject,
                                           e);
    }
    asyncResponse.resume(matchingSchema);
  }

  @GET
  @DocumentedName("getLatestWithMetadata")
  @Path("/{subject}/metadata")
  @Operation(summary = "Retrieve the latest version with the given metadata.",
      description = "Retrieve the latest version with the given metadata.",
      responses = {
          @ApiResponse(responseCode = "200", description = "The schema", content = @Content(schema =
          @io.swagger.v3.oas.annotations.media.Schema(implementation = Schema.class))),
          @ApiResponse(responseCode = "404", description = "Error code 40401 -- Subject not found\n"
              + "Error code 40403 -- Schema not found"),
          @ApiResponse(responseCode = "500", description = "Internal server error")
      })
  @PerformanceMetric("subjects.get-latest-with-metadata")
  public void getLatestWithMetadata(
      final @Suspended AsyncResponse asyncResponse,
      @Parameter(description = "Subject under which the schema will be registered", required = true)
      @PathParam("subject") String subject,
      @Parameter(description = "The metadata key")
      @QueryParam("key") List<String> keys,
      @Parameter(description = "The metadata value")
      @QueryParam("value") List<String> values,
      @Parameter(description = "Desired output format, dependent on schema type")
      @DefaultValue("") @QueryParam("format") String format,
      @Parameter(description = "Whether to lookup deleted schemas")
      @QueryParam("deleted") boolean lookupDeletedSchema) {
    log.info("Latest with metadata under subject {}, keys {}, values {}, deleted {}",
        subject, keys, values, lookupDeletedSchema);

    subject = QualifiedSubject.normalize(schemaRegistry.tenant(), subject);

    // returns version if the schema exists. Otherwise returns 404
    io.confluent.kafka.schemaregistry.client.rest.entities.Schema matchingSchema;
    Map<String, String> metadata = new HashMap<>();
    for (int i = 0; i < Math.min(keys.size(), values.size()); i++) {
      metadata.put(keys.get(i), values.get(i));
    }
    try {
      matchingSchema = schemaRegistry.getLatestWithMetadata(
          subject, metadata, lookupDeletedSchema);
      if (matchingSchema == null) {
        if (!schemaRegistry.hasSubjects(subject, lookupDeletedSchema)) {
          throw Errors.subjectNotFoundException(subject);
        } else {
          throw Errors.schemaNotFoundException();
        }
      }
      if (format != null && !format.trim().isEmpty()) {
        // Schema.setSchema(...) nulls the guid, and getGuid() then recomputes it as an MD5 of the
        // new schema string -- so capture the real guid up front and restore it after rendering,
        // whether the body is logical DDL or a native-formatter output.
        String originalGuid = matchingSchema.getGuid();
        if (LogicalFormat.isLogical(format)) {
          matchingSchema.setSchema(LogicalFormat.convertToLogical(schemaRegistry, matchingSchema));
        } else {
          ParsedSchema parsedSchema = schemaRegistry.parseSchema(matchingSchema, false, false);
          matchingSchema.setSchema(parsedSchema.formattedString(format));
        }
        matchingSchema.setGuid(originalGuid);
      }
    } catch (InvalidSchemaException e) {
      throw Errors.invalidSchemaException(e);
    } catch (SchemaRegistryException e) {
      throw Errors.schemaRegistryException("Error while looking up schema under subject " + subject,
          e);
    }
    asyncResponse.resume(matchingSchema);
  }

  @GET
  @DocumentedName("getAllSubjects")
  @Valid
  @Operation(summary = "List subjects",
      description = "Retrieves a list of registered subjects matching specified parameters.",
      responses = {
        @ApiResponse(responseCode = "200",
          description = "List of subjects matching the specified parameters.", content = @Content(
                  array = @ArraySchema(schema = @io.swagger.v3.oas.annotations.media.Schema(
                          example = Schema.SUBJECT_EXAMPLE)))),
        @ApiResponse(responseCode = "500",
          description = "Internal Server Error. "
                  + "Error code 50001 indicates a failure in the backend data store.",
          content = @Content(schema = @io.swagger.v3.oas.annotations.media.Schema(implementation =
                  ErrorMessage.class)))
      })
  @Tags(@Tag(name = apiTag))
  @PerformanceMetric("subjects.list")
  public Set<String> list(
      @DefaultValue(QualifiedSubject.CONTEXT_WILDCARD)
      @Parameter(description = "Subject name prefix")
      @QueryParam("subjectPrefix") String subjectPrefix,
      @Parameter(description = "Pagination offset for results")
      @DefaultValue("0") @QueryParam("offset") int offset,
      @Parameter(description = "Pagination size for results. Ignored if negative")
      @DefaultValue("-1") @QueryParam("limit") int limit,
      @Parameter(description = "Whether to look up deleted subjects")
      @QueryParam("deleted") boolean lookupDeletedSubjects,
      @Parameter(description = "Whether to return deleted subjects only")
      @QueryParam("deletedOnly") boolean lookupDeletedOnlySubjects
  ) {
    // Sent empty, the prefix is the default context's subjects, not the default's every context.
    subjectPrefix = asSent("subjectPrefix", subjectPrefix);
    LookupFilter filter = LookupFilter.DEFAULT;
    // if both deleted && deletedOnly are true, return deleted only
    if (lookupDeletedOnlySubjects) {
      filter = LookupFilter.DELETED_ONLY;
    } else if (lookupDeletedSubjects) {
      filter = LookupFilter.INCLUDE_DELETED;
    }
    try {
      Set<String> subjects = schemaRegistry.listSubjectsWithPrefix(
              subjectPrefix != null ? subjectPrefix : QualifiedSubject.CONTEXT_WILDCARD, filter);
      Stream<String> stream = subjects.stream();

      limit = schemaRegistry.normalizeSubjectLimit(limit);
      return stream
        .skip(offset)
        .limit(limit)
        .collect(Collectors.toCollection(LinkedHashSet::new)); // preserve order
    } catch (SchemaRegistryStoreException e) {
      throw Errors.storeException("Error while listing subjects", e);
    } catch (SchemaRegistryException e) {
      throw Errors.schemaRegistryException("Error while listing subjects", e);
    }
  }

  @GET
  @Path("/{subject}/provenance")
  @DocumentedName("getProvenance")
  @PerformanceMetric("subjects.provenance.get")
  @Operation(summary = "Get column provenance between two versions",
      description = "Retrieves, for the range's two ends (or, with includeInterior, every version "
          + "between them), every column's inlined path and a provenance id, equal across the "
          + "versions wherever a column continues, renames included; ids are numbered per "
          + "response, so compare them only within one. Address each end of the range either by "
          + "version (fromVersion, toVersion) or by schema id (fromId, toId), in any mix, and in "
          + "either order. Soft-deleted versions are always included, and the response names the "
          + "subject as the registry normalizes it. With compatibilityPolicy=LOGICAL or "
          + "LOGICAL_V3, each version also says whether it is a valid backward step from the "
          + "version just before it under that policy, columns paired by provenance, with the "
          + "errors found: whatever the subject's config, but for its provenanceAlgorithm, which "
          + "picks the checks as at registration. A version with an earlier version's schema id "
          + "never is. The version numbers between the ends that no version has are listed as "
          + "missingVersions, whatever is returned: provenance across them differs from what it "
          + "was before they were removed. The response gives the subject's provenanceAlgorithm, "
          + "whatever its compatibilityPolicy; with ifEnabled, a subject that is not ENABLED gets "
          + "only its name and provenanceAlgorithm, and no provenance is computed, as does an "
          + "ENABLED subject whose provenance cannot be computed or whose versions are missing.",
      responses = {
          @ApiResponse(responseCode = "200", description = "The provenance.",
              content = @Content(schema = @io.swagger.v3.oas.annotations.media.Schema(
                  implementation = SchemaProvenance.class))),
          @ApiResponse(responseCode = "404",
              description = "Not Found. Error code 40401 indicates subject not found. "
                  + "Error code 40402 indicates version not found. Error code 40411 indicates "
                  + "a schema id with no version under the subject.",
              content = @Content(schema = @io.swagger.v3.oas.annotations.media.Schema(
                  implementation = ErrorMessage.class))),
          @ApiResponse(responseCode = "422",
              description = "Unprocessable Entity. Error code 42201 indicates a schema with no "
                  + "logical form. Error code 42202 indicates an invalid version. Error code "
                  + "42214 indicates a schema that could not be parsed. Error code 42215 "
                  + "indicates an invalid range, or a compatibilityPolicy other than LOGICAL or "
                  + "LOGICAL_V3. "
                  + "Error code 42217 indicates a history whose names "
                  + "and aliases do not determine one provenance. Error code 42218 indicates a "
                  + "version with too many locations to compute, or nesting its types too deep. "
                  + "Error code 42219 "
                  + "indicates a range with includeInterior covering more versions than one "
                  + "request may. Error code 42220 indicates a recursive schema.",
              content = @Content(schema = @io.swagger.v3.oas.annotations.media.Schema(
                  implementation = ErrorMessage.class))),
          @ApiResponse(responseCode = "500",
              description = "Internal Server Error. "
                  + "Error code 50001 indicates a failure in the backend data store. "
                  + "Error code 500 indicates a failure computing provenance that no other code "
                  + "names.",
              content = @Content(schema = @io.swagger.v3.oas.annotations.media.Schema(
                  implementation = ErrorMessage.class)))})
  @Tags(@Tag(name = apiTag))
  public SchemaProvenance getProvenance(
      @Parameter(description = "Name of the subject", required = true)
      @PathParam("subject") String subject,
      @Parameter(description = "Version at one end of the range, or \"latest\"")
      @QueryParam("fromVersion") String fromVersion,
      @Parameter(description = "Version at the other end of the range, or \"latest\"")
      @QueryParam("toVersion") String toVersion,
      @Parameter(description = "Schema id at one end of the range")
      @QueryParam("fromId") Integer fromId,
      @Parameter(description = "Schema id at the other end of the range")
      @QueryParam("toId") Integer toId,
      @Parameter(description = "Whether to return every version in the range, not only its "
          + "ends; such a range may cover at most provenance.interior.max.versions versions")
      @DefaultValue("false") @QueryParam("includeInterior") boolean includeInterior,
      @Parameter(description = "LOGICAL or LOGICAL_V3 to say, for each version returned, "
          + "whether it is a valid backward step from the version just before it under that "
          + "policy, columns paired by provenance, and the errors found. The subject's "
          + "provenanceAlgorithm picks the checks; the rest of its config does not apply. A "
          + "version with an earlier version's schema id never is.")
      @QueryParam("compatibilityPolicy") String compatibilityPolicy,
      @Parameter(description = "Whether a subject that is not ENABLED gets only its name and "
          + "provenanceAlgorithm, without provenance being computed; an ENABLED subject whose "
          + "provenance cannot be computed gets the same rather than an error")
      @DefaultValue("false") @QueryParam("ifEnabled") boolean ifEnabled) {

    subject = QualifiedSubject.normalize(schemaRegistry.tenant(), subject);
    compatibilityPolicy = asSent("compatibilityPolicy", compatibilityPolicy);
    if ((fromVersion == null) == (fromId == null) || (toVersion == null) == (toId == null)) {
      throw Errors.invalidProvenanceRequestException("Name each end of the range once: by "
          + "version (fromVersion, toVersion) or by schema id (fromId, toId).");
    }
    CompatibilityPolicy policy = CompatibilityPolicy.forName(compatibilityPolicy);
    if (compatibilityPolicy != null && !CompatibilityPolicy.isLogical(policy)) {
      throw Errors.invalidProvenanceRequestException("compatibilityPolicy may only be LOGICAL "
          + "or LOGICAL_V3, not " + compatibilityPolicy + ".");
    }

    String errorMessage = "Error while computing provenance for subject " + subject;
    String algorithm;
    try {
      // Always stated, so a reader can tell this answer from an older registry's.
      Config config = schemaRegistry.getConfigInScope(subject);
      algorithm = config != null && ProvenanceAlgorithm.isEnabled(
          ProvenanceAlgorithm.forName(config.getProvenanceAlgorithm()))
          ? ProvenanceAlgorithm.ENABLED.name : ProvenanceAlgorithm.DISABLED.name;
    } catch (SchemaRegistryStoreException e) {
      log.debug(errorMessage, e);
      throw Errors.storeException(errorMessage, e);
    }
    if (ifEnabled && !ProvenanceAlgorithm.ENABLED.name.equals(algorithm)) {
      // No reads, but a malformed version is still the request's mistake.
      requireVersionSyntax(fromVersion);
      requireVersionSyntax(toVersion);
      return setting(subject, algorithm);
    }
    try {
      SchemaProvenance provenance = provenanceBetween(subject, fromVersion, toVersion, fromId,
          toId, includeInterior, policy, errorMessage);
      provenance.setProvenanceAlgorithm(algorithm);
      return provenance;
    } catch (RestException | RestConstraintViolationException e) {
      // Asked with ifEnabled, an enabled subject whose provenance cannot be computed is still
      // answered: ENABLED is what was asked. A mistake in the request is not, nor is a failure of
      // the registry itself.
      int errorCode = e instanceof RestException ? ((RestException) e).getErrorCode()
          : ((RestConstraintViolationException) e).getErrorCode();
      // Asked about latest, a subject with no live version, or none at all, still has a setting:
      // the effective one, whatever the default.
      boolean latest = isLatest(fromVersion) && isLatest(toVersion);
      boolean noLatest = latest && (errorCode == Errors.VERSION_NOT_FOUND_ERROR_CODE
          || errorCode == Errors.SUBJECT_NOT_FOUND_ERROR_CODE);
      if (ifEnabled && (CANNOT_COMPUTE.contains(errorCode) || noLatest)) {
        log.debug("Answering subject {} as ENABLED, its provenance not computed: {}", subject,
            e.getMessage());
        return setting(subject, algorithm);
      }
      throw e;
    }
  }

  // The codes for provenance that cannot be computed: a schema with no logical form or that cannot
  // be parsed, an ambiguous history, too many locations, a recursive schema.
  private static final Set<Integer> CANNOT_COMPUTE = new HashSet<>(Arrays.asList(
      Errors.INVALID_SCHEMA_ERROR_CODE, Errors.UNRESOLVABLE_REFERENCE_ERROR_CODE,
      Errors.AMBIGUOUS_PROVENANCE_ERROR_CODE, Errors.PROVENANCE_TOO_LARGE_ERROR_CODE,
      Errors.RECURSIVE_SCHEMA_ERROR_CODE));

  // Whether version names the latest, in any form the registry takes: latest, or -1.
  private static boolean isLatest(String version) {
    try {
      return version != null && new VersionId(version).isLatest();
    } catch (InvalidVersionException e) {
      return false;
    }
  }

  private static void requireVersionSyntax(String version) {
    if (version != null) {
      try {
        new VersionId(version);
      } catch (InvalidVersionException e) {
        throw Errors.invalidVersionException(e.getMessage());
      }
    }
  }

  // Only the subject's name and its provenanceAlgorithm.
  private static SchemaProvenance setting(String subject, String algorithm) {
    SchemaProvenance setting = new SchemaProvenance(subject, null);
    setting.setProvenanceAlgorithm(algorithm);
    return setting;
  }

  private SchemaProvenance provenanceBetween(String subject, String fromVersion, String toVersion,
      Integer fromId, Integer toId, boolean includeInterior, CompatibilityPolicy policy,
      String errorMessage) {
    try {
      int from = fromVersion != null ? versionNamed(subject, fromVersion)
          : versionOfId(subject, fromId);
      int to = toVersion != null ? versionNamed(subject, toVersion)
          : versionOfId(subject, toId);
      List<Schema> range =
          rangeOf(subject, Math.min(from, to), Math.max(from, to), includeInterior);
      SchemaProvenance provenance =
          provenanceOf(subject, range, from, to, includeInterior);
      if (policy != null) {
        provenance = withCompatibility(subject, range, provenance, policy);
      }
      // Never a cached response: both of the above return a new one.
      List<Integer> missing = ProvenanceHistory.missingVersions(
          range.stream().map(Schema::getVersion).collect(Collectors.toList()));
      provenance.setMissingVersions(missing.isEmpty() ? null : missing);
      return provenance;
    } catch (InvalidVersionException e) {
      throw Errors.invalidVersionException(e.getMessage());
    } catch (SchemaRegistryStoreException e) {
      log.debug(errorMessage, e);
      throw Errors.storeException(errorMessage, e);
    } catch (SchemaRegistryException e) {
      throw Errors.schemaRegistryException(errorMessage, e);
    }
  }

  @DELETE
  @DocumentedName("deleteSubject")
  @Path("/{subject}")
  @Operation(summary = "Delete subject",
      description = "Deletes the specified subject and its associated compatibility level if "
        + "registered. It is recommended to use this API only when a topic needs to be recycled or "
        + "in development environment.",
      responses = {
        @ApiResponse(responseCode = "200", description = "Operation succeeded. "
          + "Returns list of schema versions deleted", content = @Content(array = @ArraySchema(
            schema = @io.swagger.v3.oas.annotations.media.Schema(type = "integer",
                    format = "int32", example = Schema.VERSION_EXAMPLE)))),
        @ApiResponse(responseCode = "404",
          description = "Not Found. Error code 40401 indicates subject not found.",
          content = @Content(schema = @io.swagger.v3.oas.annotations.media.Schema(implementation =
                  ErrorMessage.class))),
        @ApiResponse(responseCode = "422",
          description = "Unprocessable Entity. "
                  + "Error code 42205 indicates operation not permitted.",
          content = @Content(schema = @io.swagger.v3.oas.annotations.media.Schema(implementation =
                  ErrorMessage.class))),
        @ApiResponse(responseCode = "500",
          description = "Internal Server Error. "
                  + "Error code 50001 indicates a failure in the backend data store.",
          content = @Content(schema = @io.swagger.v3.oas.annotations.media.Schema(implementation =
                  ErrorMessage.class)))})
  @Tags(@Tag(name = apiTag))
  @PerformanceMetric("subjects.delete-subject")
  public void deleteSubject(
      final @Suspended AsyncResponse asyncResponse,
      @Context HttpHeaders headers,
      @Parameter(description = "Name of the subject", required = true)
      @PathParam("subject") String subject,
      @Parameter(description = "Whether to perform a permanent delete")
      @QueryParam("permanent") boolean permanentDelete) {
    log.debug("Deleting subject {}", subject);

    subject = QualifiedSubject.normalize(schemaRegistry.tenant(), subject);

    List<Integer> deletedVersions;
    try {
      Map<String, String> headerProperties = requestHeaderBuilder.buildRequestHeaders(
          headers, schemaRegistry.config().whitelistHeaders());
      // Checked on every node: a stale follower may wrongly reject, but never wrongly allow,
      // since the leader checks the forwarded request again. A missing target falls to the 404.
      if (permanentDelete && schemaRegistry.hasSubjects(subject, true)) {
        schemaRegistry.checkPermanentDeleteAllowed(subject, true);
      }
      deletedVersions = schemaRegistry.deleteSubjectOrForward(headerProperties,
              subject,
              permanentDelete);
    } catch (AssociationForSubjectExistsException e) {
      throw Errors.associationForSubjectExistsException(e.getMessage());
    } catch (ReferenceExistsException e) {
      throw Errors.referenceExistsException(e.getMessage());
    } catch (SubjectNotSoftDeletedException e) {
      throw Errors.subjectNotSoftDeletedException(subject);
    } catch (SubjectNotFoundException e) {
      throw Errors.subjectNotFoundException(subject);
    } catch (SubjectSoftDeletedException e) {
      throw Errors.subjectSoftDeletedException(subject);
    } catch (OperationNotPermittedException e) {
      throw Errors.operationNotPermittedException(e.getMessage());
    } catch (SchemaRegistryTimeoutException e) {
      throw Errors.operationTimeoutException("Delete subject operation timed out", e);
    } catch (SchemaRegistryException e) {
      throw Errors.schemaRegistryException("Error while deleting the subject " + subject,
                                           e);
    }
    asyncResponse.resume(deletedVersions);
  }


  /**
   * {@code provenance}, possibly a cached one and so left unchanged, with each version's verdict
   * under LOGICAL by provenance, and at most {@link #MAX_MESSAGES} of its messages. A version with
   * the schema id of an earlier version of the subject, soft-deleted or not, is incompatible, its
   * one message saying so.
   */
  private SchemaProvenance withCompatibility(String subject, List<Schema> range,
      SchemaProvenance provenance, CompatibilityPolicy policy) throws SchemaRegistryException {
    Map<Integer, Integer> previousVersions = new HashMap<>();
    int previous = versionBefore(subject, range.get(0).getVersion());
    for (Schema schema : range) {
      previousVersions.put(schema.getVersion(), previous);
      previous = schema.getVersion();
    }
    List<ProvenanceVersion> versions = new ArrayList<>(provenance.getVersions().size());
    for (ProvenanceVersion version : provenance.getVersions()) {
      ProvenanceVersion flagged = new ProvenanceVersion(version.getVersion(), version.getId(),
          version.getKind(), version.getFields());
      int first = firstVersionWithId(subject, version.getId(), version.getVersion());
      List<String> messages;
      try {
        messages = first < version.getVersion()
            ? List.of(LogicalPolicyChecker.describeRepeatedId(version.getVersion(),
                version.getId(), first))
            : policy == CompatibilityPolicy.LOGICAL
                ? schemaRegistry.isLogicallyCompatibleByProvenance(subject, version.getVersion(),
                    previousVersions.get(version.getVersion()))
                : schemaRegistry.isLogicallyCompatibleByProvenance(subject, version.getVersion(),
                    previousVersions.get(version.getVersion()), policy);
      } catch (InvalidSchemaException e) {
        // An earlier version that no longer parses, outside the range: 42214, as when in it.
        throw Errors.unresolvableReferenceException(e.getMessage());
      }
      flagged.setCompatible(messages.isEmpty());
      flagged.setMessages(atMostMaxMessages(messages));
      versions.add(flagged);
    }
    return new SchemaProvenance(provenance.getSubject(), versions);
  }

  // The first version of the subject carrying schema id id, soft-deleted or not; version itself
  // if no earlier one does.
  private int firstVersionWithId(String subject, int id, int version)
      throws SchemaRegistryException {
    Integer earliest = schemaRegistry.earliestVersionWithId(id, subject);
    return earliest == null ? version : earliest;
  }

  // The first MAX_MESSAGES - 1 messages and a count of the rest, when there are more.
  private static List<String> atMostMaxMessages(List<String> messages) {
    if (messages.size() <= MAX_MESSAGES) {
      return messages;
    }
    List<String> kept = new ArrayList<>(messages.subList(0, MAX_MESSAGES - 1));
    kept.add((messages.size() - kept.size()) + " more messages not listed");
    return kept;
  }

  private SchemaProvenance provenanceOf(String subject, List<Schema> range, int from, int to,
      boolean includeInterior) {
    List<Object> key = provenanceKey(subject, range, includeInterior);
    CompletableFuture<Computed> mine = new CompletableFuture<>();
    CompletableFuture<Computed> pending = provenanceCache.asMap().putIfAbsent(key, mine);
    if (pending == null) {
      // A failure completes the entry too, as the cache logs one that fails, then leaves it;
      // each request already waiting on it fails alike.
      Computed computed;
      try {
        computed = new Computed(computeProvenance(subject, range, includeInterior), null);
      } catch (RuntimeException e) {
        computed = new Computed(null, e);
      } catch (Error e) {
        mine.completeExceptionally(e);
        throw e;
      }
      mine.complete(computed);
      if (computed.failure != null && !cachesFailure(computed.failure)) {
        provenanceCache.asMap().remove(key, mine);
      }
      pending = mine;
    }
    Computed computed;
    try {
      computed = pending.join();
    } catch (CompletionException e) {
      if (e.getCause() instanceof Error) {
        throw (Error) e.getCause();
      }
      throw e;
    }
    if (computed.failure != null) {
      throw computed.failure;
    }
    return ProvenanceHistory.slice(computed.provenance, from, to, includeInterior);
  }

  /**
   * The versions of {@code subject} from {@code low} to {@code high}, soft-deleted ones included,
   * in version order, and none outside them. Over a span no longer than an interior range may
   * cover, each number is read; over a longer one, only those the subject lists, so that the
   * numbers no version has are not read one by one. Either end missing is not found.
   */
  private List<Schema> rangeOf(String subject, int low, int high, boolean includeInterior)
      throws SchemaRegistryException {
    // The ends first, so that a missing one is not found, rather than the range too long, and
    // before the interior is read.
    final Schema first = end(subject, low);
    final Schema last = low == high ? first : end(subject, high);
    int maxInterior = schemaRegistry.config().getInt(
        SchemaRegistryConfig.PROVENANCE_INTERIOR_MAX_VERSIONS_CONFIG);
    List<Integer> numbers;
    if (high - low < maxInterior) {
      numbers = IntStream.rangeClosed(low, high).boxed().collect(Collectors.toList());
    } else {
      numbers = new ArrayList<>();
      Iterator<SchemaKey> keys =
          schemaRegistry.getAllVersions(subject, LookupFilter.INCLUDE_DELETED);
      while (keys.hasNext()) {
        int version = keys.next().getVersion();
        if (version >= low && version <= high) {
          numbers.add(version);
        }
      }
      if (includeInterior && numbers.size() > maxInterior) {
        // Every version of the range is reported, so its size scales with the range's length.
        throw Errors.provenanceRangeTooLongException("The range from version " + low + " to "
            + high + " of subject " + subject + " covers " + numbers.size() + " versions, more "
            + "than " + maxInterior + " with includeInterior: read it in ranges of at most "
            + maxInterior + " versions, each starting at the version the previous one ends at");
      }
    }
    List<Schema> range = new ArrayList<>();
    range.add(first);
    for (int version : numbers) {
      if (version > low && version < high) {
        Schema schema = schemaRegistry.get(subject, version, true);
        if (schema != null) {
          range.add(schema);
        }
      }
    }
    if (last != first) {
      range.add(last);
    }
    return range;
  }

  private Schema end(String subject, int version) throws SchemaRegistryException {
    Schema schema = schemaRegistry.get(subject, version, true);
    if (schema == null) {
      requireSubject(subject);
      throw Errors.versionNotFoundException(version);
    }
    return schema;
  }

  /**
   * The version just before {@code version}, soft-deleted or not, or 0 if none: almost always the
   * number before it, else the highest the subject lists below it.
   */
  private int versionBefore(String subject, int version) throws SchemaRegistryException {
    if (version <= 1) {
      return 0;
    }
    if (schemaRegistry.getSchemaValue(new SchemaKey(subject, version - 1)) != null) {
      return version - 1;
    }
    int previous = 0;
    Iterator<SchemaKey> keys = schemaRegistry.getAllVersions(subject, LookupFilter.INCLUDE_DELETED);
    while (keys.hasNext()) {
      int earlier = keys.next().getVersion();
      if (earlier < version) {
        previous = Math.max(previous, earlier);
      }
    }
    return previous;
  }

  /**
   * A version number, read with the range, or {@code "latest"}, which means the latest version not
   * soft-deleted.
   */
  private int versionNamed(String subject, String version) throws SchemaRegistryException {
    VersionId id;
    try {
      id = new VersionId(version);
    } catch (InvalidVersionException e) {
      requireSubject(subject);
      throw e;
    }
    if (!id.isLatest()) {
      return id.getVersionId();
    }
    Schema latest = schemaRegistry.getLatestVersion(subject);
    if (latest == null) {
      requireSubject(subject);
      throw Errors.versionNotFoundException(id.getVersionId());
    }
    return latest.getVersion();
  }

  /**
   * The version carrying schema id {@code id}. A schema re-registered after a soft delete can sit
   * under more than one version; the latest is taken.
   */
  private int versionOfId(String subject, int id) throws SchemaRegistryException {
    Integer version = schemaRegistry.latestVersionWithId(id, subject);
    if (version == null) {
      requireSubject(subject);
      throw Errors.schemaIdNotInSubjectException(id, subject);
    }
    return version;
  }

  // An end not found: the subject's own 404 first, when it has no version at all.
  private void requireSubject(String subject) throws SchemaRegistryException {
    if (!schemaRegistry.getAllVersions(subject, LookupFilter.INCLUDE_DELETED).hasNext()) {
      throw Errors.subjectNotFoundException(subject);
    }
  }

  private static List<SchemaMetadata> provenanceEntries(List<Schema> history) {
    return history.stream()
        .map(SchemaMetadata::new)
        .collect(Collectors.toList());
  }

  private static List<Object> provenanceKey(String subject, List<Schema> history,
      boolean includeInterior) {
    // Whether the interior is kept is part of the key, as a request for the ends computes no more
    // than it returns.
    List<Object> key = new ArrayList<>(2 + 2 * history.size());
    key.add(subject);
    key.add(includeInterior);
    for (Schema schema : history) {
      key.add(schema.getVersion());
      key.add(schema.getId());
    }
    return key;
  }

  private SchemaProvenance computeProvenance(String subject, List<Schema> history,
      boolean includeInterior) {
    // Parsed and converted as the computation reaches each version, so a range holds no more
    // than its report; a failure is then the first in version order.
    List<ParsedSchemaHolder> schemas = new ArrayList<>(history.size());
    for (Schema schema : history) {
      schemas.add(parsedWhenReached(subject, schema));
    }
    try {
      return ProvenanceHistory.compute(subject, provenanceEntries(history), schemas,
          includeInterior);
    } catch (Unparsable e) {
      throw Errors.unresolvableReferenceException(e.getMessage());
    } catch (RecursiveTypeException e) {
      throw Errors.recursiveSchemaException(e.getMessage());
    } catch (AmbiguousProvenanceException e) {
      throw Errors.ambiguousProvenanceException(e.getMessage());
    } catch (TooManyLocationsException | TypeTooDeepException e) {
      throw Errors.provenanceTooLargeException(e.getMessage());
    } catch (ValidationException e) {
      throw Errors.invalidSchemaException(e);
    } catch (RuntimeException e) {
      // A failure the converters do not name is the server's own: a plain 500, retried like any
      // other.
      String message = "Could not compute provenance for subject " + subject;
      log.error(message, e);
      throw Errors.schemaRegistryException(message, e);
    }
  }

  // Locations the provenance cache holds across its ranges, weighed rather than counted, as one
  // range may hold far more than another. About 320 bytes each, so at most an eighth of the heap:
  // the rest must hold the computations filling it, each up to the report bound (review 35).
  static long maxCachedLocations(long maxHeapBytes) {
    return Math.max(10_000L, Math.min(1_000_000L, maxHeapBytes / 8 / 320));
  }

  // An entry's weight in the provenance cache. The key pins every version of the range, so an
  // entry weighs at least the key's length: an ends-only answer or a failure would otherwise weigh
  // next to nothing, and keys alone could fill the heap.
  static int cacheWeight(List<?> key, int locations) {
    return key.size() + locations;
  }

  // Whether a failed computation stays cached. The key pins every version of the range, so a 422
  // is its own answer; a 500 may pass, and so may an unparsable version, whose references are
  // read from the store.
  static boolean cachesFailure(RuntimeException failure) {
    return failure instanceof RestConstraintViolationException
        && ((RestConstraintViolationException) failure).getErrorCode()
            != Errors.UNRESOLVABLE_REFERENCE_ERROR_CODE;
  }

  // A version's schema, parsed when the computation reaches it; the registry caches the parse.
  private ParsedSchemaHolder parsedWhenReached(String subject, Schema schema) {
    return new ParsedSchemaHolder() {
      @Override
      public ParsedSchema schema() {
        try {
          return schemaRegistry.parseSchema(schema, false, false);
        } catch (InvalidSchemaException e) {
          throw new Unparsable("Version " + schema.getVersion() + " of subject " + subject
              + " could not be parsed: " + e.getMessage());
        }
      }

      @Override
      public void clear() {
      }
    };
  }

  // A version that could not be parsed, met during the computation.
  private static final class Unparsable extends RuntimeException {
    private static final long serialVersionUID = 1L;

    private Unparsable(String message) {
      super(message);
    }
  }

  // A range's provenance, or why it has none.
  private static final class Computed {
    private final SchemaProvenance provenance;
    private final RuntimeException failure;

    private Computed(SchemaProvenance provenance, RuntimeException failure) {
      this.provenance = provenance;
      this.failure = failure;
    }

    // Its weight in the cache: the locations of every version, at least one.
    private int locations() {
      int locations = 1;
      if (provenance != null) {
        for (ProvenanceVersion version : provenance.getVersions()) {
          locations += version.getFields().size();
        }
      }
      return locations;
    }
  }
}
