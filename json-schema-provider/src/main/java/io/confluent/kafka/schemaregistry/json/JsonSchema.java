/*
 * Copyright 2020 Confluent Inc.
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

package io.confluent.kafka.schemaregistry.json;

import static io.confluent.kafka.schemaregistry.client.rest.entities.SchemaEntity.EntityType.SR_FIELD;
import static io.confluent.kafka.schemaregistry.client.rest.entities.SchemaEntity.EntityType.SR_RECORD;
import static io.confluent.kafka.schemaregistry.json.JsonSchemaUtils.findMatchingEntity;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.JsonSerializer;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.deser.BeanDeserializer;
import com.fasterxml.jackson.databind.deser.DefaultDeserializationContext.Impl;
import com.fasterxml.jackson.databind.deser.SettableBeanProperty;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.BinaryNode;
import com.fasterxml.jackson.databind.node.BooleanNode;
import com.fasterxml.jackson.databind.node.NullNode;
import com.fasterxml.jackson.databind.node.NumericNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.node.TextNode;
import com.fasterxml.jackson.databind.ser.BeanPropertyWriter;
import com.fasterxml.jackson.databind.ser.PropertyWriter;
import com.github.erosb.jsonsKema.ClassPathAwareSchemaClient;
import com.github.erosb.jsonsKema.JsonArray;
import com.github.erosb.jsonsKema.JsonBoolean;
import com.github.erosb.jsonsKema.JsonNull;
import com.github.erosb.jsonsKema.JsonNumber;
import com.github.erosb.jsonsKema.JsonObject;
import com.github.erosb.jsonsKema.JsonString;
import com.github.erosb.jsonsKema.JsonValue;
import com.github.erosb.jsonsKema.MemoizingSchemaClient;
import com.github.erosb.jsonsKema.PrepopulatedSchemaClient;
import com.github.erosb.jsonsKema.SchemaLoaderConfig;
import com.github.erosb.jsonsKema.URLQueryingSchemaClient;
import com.github.erosb.jsonsKema.UnknownSource;
import com.github.erosb.jsonsKema.ValidationFailure;
import com.github.erosb.jsonsKema.Validator;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import io.confluent.kafka.schemaregistry.CompatibilityPolicy;
import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.client.rest.entities.Metadata;
import io.confluent.kafka.schemaregistry.client.rest.entities.RuleKind;
import io.confluent.kafka.schemaregistry.client.rest.entities.RuleSet;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaEntity;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaReference;
import io.confluent.kafka.schemaregistry.json.diff.Difference;
import io.confluent.kafka.schemaregistry.json.diff.InvalidReferenceException;
import io.confluent.kafka.schemaregistry.json.diff.SchemaDiff;
import io.confluent.kafka.schemaregistry.json.jackson.Jackson;
import io.confluent.kafka.schemaregistry.json.schema.SchemaTranslator;
import io.confluent.kafka.schemaregistry.rules.FieldTransform;
import io.confluent.kafka.schemaregistry.rules.ValidationRule;
import io.confluent.kafka.schemaregistry.rules.ValidationRuleError;
import io.confluent.kafka.schemaregistry.rules.ValidationRuleExecutor;
import io.confluent.kafka.schemaregistry.rules.RuleConditionException;
import io.confluent.kafka.schemaregistry.rules.RuleContext;
import io.confluent.kafka.schemaregistry.rules.RuleContext.FieldContext;
import io.confluent.kafka.schemaregistry.rules.RuleContext.Type;
import io.confluent.kafka.schemaregistry.rules.RuleException;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.kafka.common.errors.SerializationException;
import org.everit.json.schema.ArraySchema;
import org.everit.json.schema.BooleanSchema;
import org.everit.json.schema.CombinedSchema;
import org.everit.json.schema.CombinedSchema.ValidationCriterion;
import org.everit.json.schema.ConditionalSchema;
import org.everit.json.schema.ConstSchema;
import org.everit.json.schema.EmptySchema;
import org.everit.json.schema.EnumSchema;
import org.everit.json.schema.FalseSchema;
import org.everit.json.schema.NotSchema;
import org.everit.json.schema.NullSchema;
import org.everit.json.schema.NumberSchema;
import org.everit.json.schema.ObjectSchema;
import org.everit.json.schema.ReferenceSchema;
import org.everit.json.schema.Schema;
import org.everit.json.schema.StringSchema;
import org.everit.json.schema.TrueSchema;
import org.everit.json.schema.ValidationException;
import org.everit.json.schema.loader.SchemaLoader;
import org.everit.json.schema.loader.internal.ReferenceResolver;
import org.json.JSONArray;
import org.json.JSONObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class JsonSchema implements ParsedSchema {

  private static final Logger log = LoggerFactory.getLogger(JsonSchema.class);

  public static final String DEFAULT_BASE_URI = "mem://input";

  public static final String TYPE = "JSON";

  public static final String TAGS = "confluent:tags";

  private static final String SCHEMA_KEYWORD = "$schema";

  private static final String PROPERTIES_KEYWORD = "properties";

  private static final Object NONE_MARKER = new Object();

  private final JsonNode jsonNode;

  private transient volatile Schema schemaObj;

  private transient volatile com.github.erosb.jsonsKema.Schema skemaObj;

  private final Integer version;

  private final List<SchemaReference> references;

  private final Map<String, String> resolvedReferences;

  private final Metadata metadata;

  private final RuleSet ruleSet;

  private final boolean ignoreModernDialects;

  // When true, remote HTTP/HTTPS schema-reference fetching is blocked while loading this schema.
  // Set only for a new schema registration when remote fetching is disabled; carried across
  // copy()/normalize() so it is not lost before the schema is loaded/validated.
  private final boolean blockRemoteRefs;

  private transient volatile String canonicalString;

  private transient volatile int hashCode = NO_HASHCODE;

  private static final int NO_HASHCODE = Integer.MIN_VALUE;
  private static final int DEFAULT_CACHE_CAPACITY = 1000;

  protected static final ObjectMapper objectMapper = Jackson.newObjectMapper();
  protected static final ObjectMapper objectMapperWithOrderedProps = Jackson.newObjectMapper(true);

  private static final Cache<String, Map<String, BeanPropertyWriter>> beanGetters =
      CacheBuilder.newBuilder()
          .maximumSize(DEFAULT_CACHE_CAPACITY)
          .build();
  private static final Cache<String, Map<String, SettableBeanProperty>> beanSetters =
      CacheBuilder.newBuilder()
          .maximumSize(DEFAULT_CACHE_CAPACITY)
          .build();

  // prepopulate the draft 2019-09 metaschemas, as the json-sKema library
  // only prepopulates the draft 2020-12 metaschemas
  private static final Map<URI, String> prepopulatedMetaSchemas = 
      new ImmutableMap.Builder<URI, String>()
          .put(URI.create("https://json-schema.org/draft/2019-09/schema"),
              readFromClassPath("/metaschemas/draft/2019-09/schema"))
          .put(URI.create("https://json-schema.org/draft/2019-09/meta/core"),
              readFromClassPath("/metaschemas/draft/2019-09/meta/core"))
          .put(URI.create("https://json-schema.org/draft/2019-09/meta/validation"),
              readFromClassPath("/metaschemas/draft/2019-09/meta/validation"))
          .put(URI.create("https://json-schema.org/draft/2019-09/meta/applicator"),
              readFromClassPath("/metaschemas/draft/2019-09/meta/applicator"))
          .put(URI.create("https://json-schema.org/draft/2019-09/meta/meta-data"),
              readFromClassPath("/metaschemas/draft/2019-09/meta/meta-data"))
          .put(URI.create("https://json-schema.org/draft/2019-09/meta/format"),
              readFromClassPath("/metaschemas/draft/2019-09/meta/format"))
          .put(URI.create("https://json-schema.org/draft/2019-09/meta/content"),
              readFromClassPath("/metaschemas/draft/2019-09/meta/content"))
          // The following are to account for URIs with trailing #
          .put(URI.create("https://json-schema.org/draft/2019-09/schema#"),
              readFromClassPath("/metaschemas/draft/2019-09/schema"))
          .put(URI.create("https://json-schema.org/draft/2020-12/schema#"),
              readFromClassPath("/metaschemas/draft/2020-12/schema"))
          // The following are to account for raw http
          .put(URI.create("http://json-schema.org/draft/2019-09/schema"),
              readFromClassPath("/metaschemas/draft/2019-09/schema"))
          .put(URI.create("http://json-schema.org/draft/2019-09/schema#"),
              readFromClassPath("/metaschemas/draft/2019-09/schema"))
          .put(URI.create("http://json-schema.org/draft/2020-12/schema"),
              readFromClassPath("/metaschemas/draft/2020-12/schema"))
          .put(URI.create("http://json-schema.org/draft/2020-12/schema#"),
              readFromClassPath("/metaschemas/draft/2020-12/schema"))
          .build();

  private static final String DRAFT_4_META_SCHEMA =
      readFromClassPath("/metaschemas/draft-04/schema");
  private static final String DRAFT_6_META_SCHEMA =
      readFromClassPath("/metaschemas/draft-06/schema");
  private static final String DRAFT_7_META_SCHEMA =
      readFromClassPath("/metaschemas/draft-07/schema");

  // Meta-schemas for drafts 4/6/7, registered with the Everit loader (loadPreviousDraft) so that a
  // $ref to one of these meta-schemas resolves locally instead of triggering an external HTTP
  // fetch. (A bare $schema declaration does not fetch; only an explicit $ref to the meta-schema
  // does.) The json-sKema path is covered by prepopulatedMetaSchemas above. Both the http and
  // https forms, with and without a trailing #, are included to match however the $ref is written.
  private static final Map<URI, String> previousDraftMetaSchemas =
      new ImmutableMap.Builder<URI, String>()
          .put(URI.create("http://json-schema.org/draft-04/schema"), DRAFT_4_META_SCHEMA)
          .put(URI.create("http://json-schema.org/draft-04/schema#"), DRAFT_4_META_SCHEMA)
          .put(URI.create("https://json-schema.org/draft-04/schema"), DRAFT_4_META_SCHEMA)
          .put(URI.create("https://json-schema.org/draft-04/schema#"), DRAFT_4_META_SCHEMA)
          .put(URI.create("http://json-schema.org/draft-06/schema"), DRAFT_6_META_SCHEMA)
          .put(URI.create("http://json-schema.org/draft-06/schema#"), DRAFT_6_META_SCHEMA)
          .put(URI.create("https://json-schema.org/draft-06/schema"), DRAFT_6_META_SCHEMA)
          .put(URI.create("https://json-schema.org/draft-06/schema#"), DRAFT_6_META_SCHEMA)
          .put(URI.create("http://json-schema.org/draft-07/schema"), DRAFT_7_META_SCHEMA)
          .put(URI.create("http://json-schema.org/draft-07/schema#"), DRAFT_7_META_SCHEMA)
          .put(URI.create("https://json-schema.org/draft-07/schema"), DRAFT_7_META_SCHEMA)
          .put(URI.create("https://json-schema.org/draft-07/schema#"), DRAFT_7_META_SCHEMA)
          .build();

  public JsonSchema(JsonNode jsonNode) {
    this(jsonNode, Collections.emptyList(), Collections.emptyMap(), null);
  }

  public JsonSchema(String schemaString) {
    this(schemaString, Collections.emptyList(), Collections.emptyMap(), null);
  }

  public JsonSchema(
      JsonNode jsonNode,
      List<SchemaReference> references,
      Map<String, String> resolvedReferences,
      Integer version
  ) {
    this.jsonNode = jsonNode;
    this.version = version;
    this.references = Collections.unmodifiableList(references);
    this.resolvedReferences = Collections.unmodifiableMap(resolvedReferences);
    this.metadata = null;
    this.ruleSet = null;
    this.ignoreModernDialects = false;
    this.blockRemoteRefs = false;
  }

  public JsonSchema(
      String schemaString,
      List<SchemaReference> references,
      Map<String, String> resolvedReferences,
      Integer version
  ) {
    this(schemaString, references, resolvedReferences, null, null, version);
  }

  public JsonSchema(
      JsonNode jsonNode,
      List<SchemaReference> references,
      Map<String, String> resolvedReferences,
      Metadata metadata,
      RuleSet ruleSet,
      Integer version
  ) {
    this.jsonNode = jsonNode;
    this.references = Collections.unmodifiableList(references);
    this.resolvedReferences = Collections.unmodifiableMap(resolvedReferences);
    this.metadata = metadata;
    this.ruleSet = ruleSet;
    this.version = version;
    this.ignoreModernDialects = false;
    this.blockRemoteRefs = false;
  }

  public JsonSchema(
      String schemaString,
      List<SchemaReference> references,
      Map<String, String> resolvedReferences,
      Metadata metadata,
      RuleSet ruleSet,
      Integer version
  ) {
    try {
      this.jsonNode = schemaString != null ? objectMapper.readTree(schemaString) : null;
      this.version = version;
      this.references = Collections.unmodifiableList(references);
      this.resolvedReferences = Collections.unmodifiableMap(resolvedReferences);
      this.metadata = metadata;
      this.ruleSet = ruleSet;
      this.ignoreModernDialects = false;
      this.blockRemoteRefs = false;
    } catch (IOException e) {
      throw new IllegalArgumentException("Invalid JSON schema", e);
    }
  }

  public JsonSchema(
      String schemaString,
      List<SchemaReference> references,
      Map<String, String> resolvedReferences,
      Metadata metadata,
      RuleSet ruleSet,
      Integer version,
      boolean blockRemoteRefs
  ) {
    try {
      this.jsonNode = schemaString != null ? objectMapper.readTree(schemaString) : null;
      this.version = version;
      this.references = Collections.unmodifiableList(references);
      this.resolvedReferences = Collections.unmodifiableMap(resolvedReferences);
      this.metadata = metadata;
      this.ruleSet = ruleSet;
      this.ignoreModernDialects = false;
      this.blockRemoteRefs = blockRemoteRefs;
    } catch (IOException e) {
      throw new IllegalArgumentException("Invalid JSON schema", e);
    }
  }

  public JsonSchema(Schema schemaObj) {
    this(schemaObj, null);
  }

  public JsonSchema(Schema schemaObj, Integer version) {
    try {
      this.jsonNode = schemaObj != null ? objectMapper.readTree(schemaObj.toString()) : null;
      this.schemaObj = schemaObj;
      this.version = version;
      this.references = Collections.emptyList();
      this.resolvedReferences = Collections.emptyMap();
      this.metadata = null;
      this.ruleSet = null;
      this.ignoreModernDialects = false;
      this.blockRemoteRefs = false;
    } catch (IOException e) {
      throw new IllegalArgumentException("Invalid JSON schema", e);
    }
  }

  private JsonSchema(
      JsonNode jsonNode,
      com.github.erosb.jsonsKema.Schema skemaObj,
      Schema schemaObj,
      Integer version,
      List<SchemaReference> references,
      Map<String, String> resolvedReferences,
      Metadata metadata,
      RuleSet ruleSet,
      boolean ignoreModernDialects,
      String canonicalString,
      boolean blockRemoteRefs
  ) {
    this.jsonNode = jsonNode;
    this.skemaObj = skemaObj;
    this.schemaObj = schemaObj;
    this.version = version;
    this.references = references;
    this.resolvedReferences = resolvedReferences;
    this.metadata = metadata;
    this.ruleSet = ruleSet;
    this.ignoreModernDialects = ignoreModernDialects;
    this.canonicalString = canonicalString;
    this.blockRemoteRefs = blockRemoteRefs;
  }

  @Override
  public JsonSchema copy() {
    return new JsonSchema(
        this.jsonNode,
        this.skemaObj,
        this.schemaObj,
        this.version,
        this.references,
        this.resolvedReferences,
        this.metadata,
        this.ruleSet,
        this.ignoreModernDialects,
        this.canonicalString,
        this.blockRemoteRefs
    );
  }

  @Override
  public JsonSchema copy(Integer version) {
    return new JsonSchema(
        this.jsonNode,
        this.skemaObj,
        this.schemaObj,
        version,
        this.references,
        this.resolvedReferences,
        this.metadata,
        this.ruleSet,
        this.ignoreModernDialects,
        this.canonicalString,
        this.blockRemoteRefs
    );
  }

  @Override
  public JsonSchema copy(Metadata metadata, RuleSet ruleSet) {
    return new JsonSchema(
        this.jsonNode,
        this.skemaObj,
        this.schemaObj,
        this.version,
        this.references,
        this.resolvedReferences,
        metadata,
        ruleSet,
        this.ignoreModernDialects,
        this.canonicalString,
        this.blockRemoteRefs
    );
  }

  @Override
  public ParsedSchema copy(Map<SchemaEntity, Set<String>> tagsToAdd,
                           Map<SchemaEntity, Set<String>> tagsToRemove) {
    return copy(tagsToAdd, tagsToRemove, true);
  }

  @Override
  public ParsedSchema copy(Map<SchemaEntity, Set<String>> tagsToAdd,
                           Map<SchemaEntity, Set<String>> tagsToRemove,
                           boolean addBeforeRemove) {
    JsonSchema schemaCopy = this.copy();
    JsonNode original = schemaCopy.toJsonNode().deepCopy();
    modifySchemaTags(original, tagsToAdd, tagsToRemove, addBeforeRemove);
    return new JsonSchema(
      original,
      null,
      null,
      schemaCopy.version(),
      schemaCopy.references(),
      schemaCopy.resolvedReferences(),
      schemaCopy.metadata(),
      schemaCopy.ruleSet(),
      this.ignoreModernDialects,
      null,
      this.blockRemoteRefs);
  }

  public JsonSchema copyIgnoringModernDialects() {
    return new JsonSchema(
        this.jsonNode,
        null,
        null,
        this.version,
        this.references,
        this.resolvedReferences,
        this.metadata,
        this.ruleSet,
        true,
        this.canonicalString,
        this.blockRemoteRefs
    );
  }

  public JsonNode toJsonNode() {
    return jsonNode;
  }

  @Override
  public Schema rawSchema() {
    if (jsonNode == null) {
      return null;
    }
    if (schemaObj == null) {
      // Use double-checked locking to avoid unnecessary synchronization
      synchronized (this) {
        if (schemaObj == null) {
          // Bail before kicking off a parse if the request has already been interrupted (e.g. by
          // the request timeout). The parse itself runs inside the third-party loaders, which are
          // not cooperative — see JsonSchemaCancellation — so this guards the lead-in, while the
          // request timeout remains the backstop for a parse already in flight.
          JsonSchemaCancellation.throwIfInterrupted();
          if (!jsonNode.isObject() && !jsonNode.isBoolean()) {
            // A JSON Schema document must be an object or a boolean.
            throw new IllegalArgumentException(
                "Invalid JSON schema: expected an object or boolean at the root, found "
                    + jsonNode.getNodeType());
          }
          try {
            if (jsonNode.isBoolean()) {
              schemaObj = jsonNode.booleanValue()
                  ? TrueSchema.builder().build()
                  : FalseSchema.builder().build();
            } else {
              SpecificationVersion spec = specVersion();
              switch (spec) {
                case DRAFT_2020_12:
                case DRAFT_2019_09:
                  if (ignoreModernDialects) {
                    schemaObj = loadPreviousDraft(spec);
                  } else {
                    schemaObj = loadLatestDraft();
                  }
                  break;
                default:
                  schemaObj = loadPreviousDraft(spec);
                  break;
              }
            }
          } catch (Throwable e) {
            throw new IllegalArgumentException("Invalid JSON", e);
          }
        }
      }
    }
    return schemaObj;
  }

  @VisibleForTesting
  protected Map<URI, String> getPrepopulatedMappings() {
    return prepopulatedMetaSchemas;
  }

  protected void setSkemaObj(com.github.erosb.jsonsKema.Schema skemaObj) {
    this.skemaObj = skemaObj;
  }

  protected Schema loadLatestDraft() throws URISyntaxException, IOException {
    Map<URI, String> mappings = new HashMap<>(getPrepopulatedMappings());
    // Also make the older draft 4/6/7 meta-schemas resolvable locally, so a (modern) schema that
    // $refs an older meta-schema does not trigger an external HTTP fetch.
    mappings.putAll(previousDraftMetaSchemas);
    URI base = URI.create(DEFAULT_BASE_URI);
    for (Map.Entry<String, String> dep : resolvedReferences.entrySet()) {
      // Bridge top-level `definitions` entries into `$defs` so json-sKema (which
      // only walks `$defs`) can resolve a `$ref: "#/$defs/X"` regardless of which
      // bucket the body lives in. The original content is left untouched in
      // resolvedReferences; only the in-memory copy passed to the loader is augmented.
      String content = mergeDefBuckets(dep.getValue(), "definitions", "$defs");
      URI uri = new URI(dep.getKey());
      mappings.put(uri, content);
      // Also register under the base-resolved absolute URI. json-sKema resolves a
      // cross-document ref like `$ref: "external.json#/$defs/X"` against the document
      // base (`mem://input`) before looking it up, producing
      // `mem://input/external.json`. Without this entry, the relative form above
      // wouldn't be matched and the ref would fail to resolve.
      mappings.put(base.resolve(dep.getKey()), content);
      if (!uri.isAbsolute() && !dep.getKey().startsWith(".")) {
        // For backward compatibility
        mappings.put(new URI("./" + dep.getKey()), content);
      }
    }
    SchemaLoaderConfig config;
    if (blockRemoteRefs) {
      // Reproduce json-sKema's default client chain, but swap the innermost
      // URLQueryingSchemaClient (which performs the network call) for one that refuses HTTP(S).
      // The prepopulated meta-schemas, the registered mappings, and the classpath are tried first,
      // so anything reaching the blocking client is a genuine remote fetch.
      com.github.erosb.jsonsKema.SchemaClient schemaClient = new MemoizingSchemaClient(
          new PrepopulatedSchemaClient(
              new ClassPathAwareSchemaClient(new NoHttpSkemaClient()), mappings));
      config = new SchemaLoaderConfig(schemaClient, base, mappings);
    } else {
      config = SchemaLoaderConfig.createDefaultConfig(mappings);
    }
    // Apply the same bridge to the root document so refs like `#/$defs/X` resolve
    // when the body lives in `definitions`.
    String rootJson = mergeDefBuckets(
        objectMapper.writeValueAsString(jsonNode), "definitions", "$defs");
    JsonValue schemaJson = new com.github.erosb.jsonsKema.JsonParser(rootJson, base).parse();
    com.github.erosb.jsonsKema.Schema skemaObj =
        new com.github.erosb.jsonsKema.SchemaLoader(schemaJson, config).load();
    String rootId = null;
    JsonNode idNode = jsonNode.get("$id");
    if (idNode != null && idNode.isTextual()) {
      rootId = idNode.asText();
    }
    SchemaTranslator.SchemaContext ctx = skemaObj.accept(new SchemaTranslator(base, rootId));
    assert ctx != null;
    ctx.close();
    setSkemaObj(skemaObj);
    return ctx.schema();
  }

  /**
   * Copies any top-level entries under {@code fromKey} into {@code toKey}.
   *
   * <p>Used by both load paths to bridge {@code definitions} entries into {@code $defs} so
   * that {@code $ref: "#/$defs/X"} resolves regardless of which bucket the body lives in.
   * The keys are parameterized to keep the helper algorithmically symmetric and easy to test
   * in isolation; in production both call sites pass {@code ("definitions", "$defs")}.
   *
   * <p>Existing {@code toKey} entries take precedence on key collision (the target keyword
   * wins). Returns the original string when:
   * <ul>
   *   <li>{@code json} is null or empty,</li>
   *   <li>{@code json} parses to a non-object (e.g. a boolean schema),</li>
   *   <li>{@code fromKey} is absent, its value is not an object, or its value is empty,</li>
   *   <li>{@code toKey} is present but not an object (preserved rather than overwritten),</li>
   *   <li>parsing fails (best-effort fallback).</li>
   * </ul>
   *
   * <p>Top-level only — nested {@code definitions}/{@code $defs} inside subschemas are not
   * bridged.
   */
  static String mergeDefBuckets(String json, String fromKey, String toKey) {
    if (json == null || json.isEmpty()) {
      return json;
    }
    try {
      JsonNode root = objectMapper.readTree(json);
      if (!root.isObject()) {
        return json;
      }
      JsonNode source = root.get(fromKey);
      if (source == null || !source.isObject() || source.size() == 0) {
        // Nothing to copy — return as-is to avoid creating a stray empty target.
        return json;
      }
      // Preserve a non-object target unchanged rather than overwriting it.
      JsonNode existingTarget = root.get(toKey);
      if (existingTarget != null && !existingTarget.isObject()) {
        return json;
      }
      ObjectNode mut = (ObjectNode) root;
      ObjectNode target = existingTarget != null
          ? (ObjectNode) existingTarget
          : mut.putObject(toKey);
      java.util.Iterator<Map.Entry<String, JsonNode>> it = source.fields();
      while (it.hasNext()) {
        Map.Entry<String, JsonNode> entry = it.next();
        if (!target.has(entry.getKey())) {
          target.set(entry.getKey(), entry.getValue());
        }
      }
      return objectMapper.writeValueAsString(mut);
    } catch (IOException e) {
      return json;
    }
  }

  protected Schema loadPreviousDraft(SpecificationVersion spec)
      throws JsonProcessingException {
    SchemaLoader.SchemaLoaderBuilder builder = SchemaLoader.builder()
        .useDefaults(true).draftV7Support();
    configureEveritLoader(builder, spec);
    String rootJson = mergeDefBuckets(
        objectMapper.writeValueAsString(jsonNode), "definitions", "$defs");
    JSONObject jsonObject = new JSONObject(rootJson);
    builder.schemaJson(jsonObject);
    SchemaLoader loader = builder.build();
    return loader.load().build();
  }

  private SpecificationVersion specVersion() {
    // Extract the $schema to use for determining the id keyword
    SpecificationVersion spec = SpecificationVersion.DRAFT_7;
    if (jsonNode.has(SCHEMA_KEYWORD)) {
      String schema = jsonNode.get(SCHEMA_KEYWORD).asText();
      SpecificationVersion s = SpecificationVersion.getFromUrl(schema);
      if (s != null) {
        spec = s;
      }
    }
    return spec;
  }

  // Applies this schema's remote-ref policy and registered references to an Everit loader
  private void configureEveritLoader(SchemaLoader.SchemaLoaderBuilder builder,
                                     SpecificationVersion spec) {
    configureEveritLoader(builder, spec, JSONObject::new);
  }

  private void configureEveritLoader(SchemaLoader.SchemaLoaderBuilder builder,
                                     SpecificationVersion spec,
                                     Function<String, JSONObject> parser) {
    org.everit.json.schema.loader.SpecificationVersion loaderSpec =
        org.everit.json.schema.loader.SpecificationVersion.DRAFT_7;
    switch (spec) {
      case DRAFT_7:
        loaderSpec = org.everit.json.schema.loader.SpecificationVersion.DRAFT_7;
        break;
      case DRAFT_6:
        loaderSpec = org.everit.json.schema.loader.SpecificationVersion.DRAFT_6;
        break;
      case DRAFT_4:
        loaderSpec = org.everit.json.schema.loader.SpecificationVersion.DRAFT_4;
        break;
      default:
        break;
    }

    // Extract the $id to use for resolving relative $ref URIs
    URI idUri = null;
    if (jsonNode.has(loaderSpec.idKeyword())) {
      String id = jsonNode.get(loaderSpec.idKeyword()).asText();
      if (id != null) {
        idUri = ReferenceResolver.resolve((URI) null, id);
      }
    }
    // Register the draft 4/6/7 meta-schemas so a $ref to one of them resolves from the bundled
    // copy instead of triggering an external HTTP fetch (Everit otherwise queries the network).
    // The modern 2019-09/2020-12 meta-schemas are intentionally not registered here: they are
    // modular (vocabulary sub-documents) and use keywords Everit does not support, so a draft<=7
    // schema referencing a modern meta-schema is not resolved locally.
    for (Map.Entry<URI, String> meta : previousDraftMetaSchemas.entrySet()) {
      builder.registerSchemaByURI(meta.getKey(), new JSONObject(meta.getValue()));
    }
    org.everit.json.schema.loader.SchemaClient schemaClient = everitSchemaClient();
    if (schemaClient != null) {
      // Block remote ref fetching; classpath and registered refs still resolve.
      builder.schemaClient(schemaClient);
    }
    for (Map.Entry<String, String> dep : resolvedReferences.entrySet()) {
      // Bridge top-level `definitions` into `$defs` so a `$ref: "#/$defs/X"`
      // resolves via Everit's literal JSON Pointer fallback even when the
      // schema author placed the body under draft-7's native `definitions`
      // bucket. The asymmetric direction (definitions → $defs, not the
      // reverse) makes `$defs` the canonical "forgiving" ref form across both
      // drafts: a `$ref: "#/$defs/X"` always finds its target, regardless of
      // which bucket the body actually lives in. The original content in
      // resolvedReferences is left untouched; only the in-memory copy passed
      // to the loader is augmented.
      String content = mergeDefBuckets(dep.getValue(), "definitions", "$defs");
      URI child = ReferenceResolver.resolve(idUri, dep.getKey());
      builder.registerSchemaByURI(child, parser.apply(content));
    }
  }

  // RFC 3986 scheme prefix
  private static final java.util.regex.Pattern SCHEME_PREFIX =
      java.util.regex.Pattern.compile("^[a-zA-Z][a-zA-Z0-9+.-]*:");

  private static final int MAX_JAR_UNWRAP_DEPTH = 16;

  /**
   * Whether a remote ref must not be fetched: anything but classpath: and local file: is blocked;
   * jar: is checked by its inner URL. Schemeless refs are left to the delegate.
   */
  static boolean isBlockedRef(String url) {
    if (url == null) {
      return false;
    }
    String current = url.trim();
    for (int depth = 0; depth <= MAX_JAR_UNWRAP_DEPTH; depth++) {
      final URI uri;
      try {
        uri = URI.create(current);
      } catch (IllegalArgumentException e) {
        return isBlockedUnparseableRef(current);
      }
      String scheme = uri.getScheme();
      if (scheme == null) {
        return false;
      }
      if (!"jar".equalsIgnoreCase(scheme)) {
        return !isLocalScheme(uri);
      }
      current = unwrapJar(uri);
    }
    return true;
  }

  // file://host is a network fetch
  private static boolean isLocalScheme(URI uri) {
    String scheme = uri.getScheme();
    if ("classpath".equalsIgnoreCase(scheme)) {
      return true;
    }
    if ("file".equalsIgnoreCase(scheme)) {
      String authority = uri.getRawAuthority();
      return authority == null || authority.isEmpty();
    }
    return false;
  }

  // Inner URL of a jar: URI (before "!/")
  private static String unwrapJar(URI uri) {
    String inner = uri.getRawSchemeSpecificPart();
    int bang = inner.indexOf("!/");
    return bang < 0 ? inner : inner.substring(0, bang);
  }

  private static boolean isBlockedUnparseableRef(String url) {
    String remaining = url.toLowerCase(Locale.ROOT).replaceAll("[\\x00-\\x20]", "");
    for (int depth = 0; remaining.startsWith("jar:"); depth++) {
      if (depth >= MAX_JAR_UNWRAP_DEPTH) {
        return true;
      }
      remaining = remaining.substring("jar:".length());
    }
    if (remaining.startsWith("classpath:")) {
      return false;
    }
    if (remaining.startsWith("file:")) {
      return hasNetworkAuthority(remaining, "file:".length());
    }
    return SCHEME_PREFIX.matcher(remaining).find();
  }

  private static boolean hasNetworkAuthority(String schemeAndRest, int afterColon) {
    if (!schemeAndRest.startsWith("//", afterColon)) {
      return false;
    }
    int hostStart = afterColon + 2;
    return hostStart < schemeAndRest.length() && schemeAndRest.charAt(hostStart) != '/';
  }

  // Host only: refs can carry secrets in userinfo or query
  private static String hostForLog(String url) {
    if (url == null) {
      return "<null>";
    }
    String current = url.trim();
    for (int depth = 0; depth <= MAX_JAR_UNWRAP_DEPTH; depth++) {
      try {
        URI uri = URI.create(current);
        if (!"jar".equalsIgnoreCase(uri.getScheme())) {
          String host = uri.getHost();
          return host != null ? host.toLowerCase(Locale.ROOT) : "<unparseable-host>";
        }
        current = unwrapJar(uri);
      } catch (IllegalArgumentException ignored) {
        break;
      }
    }
    return "<unparseable-host>";
  }

  /**
   * An Everit {@link org.everit.json.schema.loader.SchemaClient} that refuses non-local URLs,
   * while delegating local (e.g. {@code classpath}) lookups to the default classpath-aware client.
   */
  private static final class NoHttpSchemaClient
      implements org.everit.json.schema.loader.SchemaClient {

    private final org.everit.json.schema.loader.SchemaClient delegate =
        org.everit.json.schema.loader.SchemaClient.classPathAwareClient();

    @Override
    public InputStream get(String url) {
      String trimmed = url == null ? null : url.trim();
      if (isBlockedRef(trimmed)) {
        throw new UncheckedIOException(new IOException(
            REMOTE_REF_DISABLED_MESSAGE + ": " + hostForLog(trimmed)));
      }
      return delegate.get(trimmed);
    }
  }

  private static final NoHttpSchemaClient NO_HTTP_SCHEMA_CLIENT = new NoHttpSchemaClient();

  // Client used to load this schema; null means the loader default
  protected org.everit.json.schema.loader.SchemaClient everitSchemaClient() {
    return blockRemoteRefs ? NO_HTTP_SCHEMA_CLIENT : null;
  }

  /**
   * A json-sKema {@link com.github.erosb.jsonsKema.SchemaClient} that refuses non-local URIs,
   * while delegating other lookups to the standard URL-querying client.
   */
  private static final class NoHttpSkemaClient implements com.github.erosb.jsonsKema.SchemaClient {

    private final com.github.erosb.jsonsKema.SchemaClient delegate = new URLQueryingSchemaClient();

    @Override
    public InputStream get(URI uri) {
      checkNotBlocked(uri);
      return delegate.get(uri);
    }

    private static void checkNotBlocked(URI uri) {
      String url = uri.toString();
      // relative refs resolve against the in-memory base; leave those to the delegate as before
      if (!url.startsWith(DEFAULT_BASE_URI) && isBlockedRef(url)) {
        throw new UncheckedIOException(new IOException(
            REMOTE_REF_DISABLED_MESSAGE + ": " + hostForLog(url)));
      }
    }
  }

  public static final String REMOTE_REF_DISABLED_MESSAGE =
      "Remote schema reference fetching over HTTP(S) is disabled";

  static boolean isRemoteRefBlocked(Throwable t) {
    for (Throwable c = t; c != null; c = c.getCause()) {
      if (c.getMessage() != null && c.getMessage().contains(REMOTE_REF_DISABLED_MESSAGE)) {
        return true;
      }
    }
    return false;
  }

  @Override
  public boolean hasTopLevelField(String field) {
    if (jsonNode != null) {
      JsonNode properties = jsonNode.get(PROPERTIES_KEYWORD);
      return properties instanceof ObjectNode && properties.has(field);
    }
    return false;
  }

  @Override
  public String schemaType() {
    return TYPE;
  }

  @Override
  public String name() {
    return getString("title");
  }

  public boolean has(String key) {
    return jsonNode.has(key);
  }

  public String getString(String key) {
    return jsonNode.has(key) ? jsonNode.get(key).asText() : null;
  }

  @Override
  public String canonicalString() {
    if (jsonNode == null) {
      return null;
    }
    if (canonicalString == null) {
      // Use double-checked locking to avoid unnecessary synchronization
      synchronized (this) {
        if (canonicalString == null) {
          try {
            canonicalString = objectMapper.writeValueAsString(jsonNode);
          } catch (IOException e) {
            throw new IllegalArgumentException("Invalid JSON", e);
          }
        }
      }
    }
    return canonicalString;
  }

  @Override
  public String formattedString(String format) {
    if (format == null || format.trim().isEmpty()) {
      return canonicalString();
    }
    // Don't throw an exception for forward compatibility of formats
    log.warn("Unsupported format {}", format);
    return canonicalString();
  }

  @Override
  public Integer version() {
    return version;
  }

  @Override
  public List<SchemaReference> references() {
    return references;
  }

  public Map<String, String> resolvedReferences() {
    return resolvedReferences;
  }

  @Override
  public Metadata metadata() {
    return metadata;
  }

  @Override
  public RuleSet ruleSet() {
    return ruleSet;
  }

  public boolean isIgnoreModernDialects() {
    return ignoreModernDialects;
  }

  @Override
  public JsonSchema normalize() {
    String canonical = canonicalString();
    if (canonical == null) {
      return this;
    }
    try {
      JsonNode jsonNode = objectMapperWithOrderedProps.readTree(canonical);
      return new JsonSchema(
          jsonNode,
          null,
          null,
          this.version,
          Collections.unmodifiableList(
              this.references.stream().sorted().distinct().collect(Collectors.toList())),
          this.resolvedReferences,
          this.metadata,
          this.ruleSet,
          this.ignoreModernDialects,
          null,
          this.blockRemoteRefs
      );
    } catch (IOException e) {
      throw new IllegalArgumentException("Invalid JSON", e);
    }
  }

  @Override
  public void validate(boolean strict) {
    // Access the raw schema since it is computed lazily
    Schema rawSchema = rawSchema();
    if (strict) {
      if (rawSchema instanceof ObjectSchema) {
        ObjectSchema schema = (ObjectSchema) rawSchema;
        Optional<String> restrictedField = schema.getPropertySchemas()
                .keySet()
                .stream()
                .filter(field -> field.startsWith("$$"))
                .findAny();
        if (restrictedField.isPresent()) {
          throw new ValidationException(schema,
                  "Field names cannot start with $$ prefix",
                  "properties",
                  String.format("#/properties/%s", restrictedField.get()));
        }
      }
    }
  }

  public JsonNode validate(JsonNode value) throws JsonProcessingException, ValidationException {
    // Obtain the raw schema to ensure skemaObj is populated
    Schema rawSchema = rawSchema();
    if (skemaObj != null) {
      return validate(skemaObj, value);
    } else {
      return validate(rawSchema, value);
    }
  }

  public static JsonNode validate(com.github.erosb.jsonsKema.Schema schema, JsonNode value)
      throws JsonProcessingException, ValidationException {
    Validator validator = Validator.forSchema(schema);
    JsonValue primitiveValue = null;
    if (value instanceof BinaryNode) {
      primitiveValue = new JsonString(value.asText(), UnknownSource.INSTANCE);
    } else if (value instanceof BooleanNode) {
      primitiveValue = new JsonBoolean(value.asBoolean(), UnknownSource.INSTANCE);
    } else if (value instanceof NullNode) {
      primitiveValue = new JsonNull(UnknownSource.INSTANCE);
    } else if (value instanceof NumericNode) {
      primitiveValue = new JsonNumber(value.numberValue(), UnknownSource.INSTANCE);
    } else if (value instanceof TextNode) {
      primitiveValue = new JsonString(value.asText(), UnknownSource.INSTANCE);
    }
    ValidationFailure failure;
    if (primitiveValue != null) {
      failure = validator.validate(primitiveValue);
    } else {
      JsonValue jsonObject;
      if (value instanceof ArrayNode) {
        jsonObject = objectMapper.convertValue(value, JsonArray.class);
      } else {
        jsonObject = objectMapper.convertValue(value, JsonObject.class);
      }
      failure = validator.validate(jsonObject);
    }
    if (failure != null) {
      throw new ValidationException(failure.toString());
    }
    return value;
  }

  public static JsonNode validate(Schema schema, Object value)
      throws JsonProcessingException, ValidationException {
    Object primitiveValue = NONE_MARKER;
    if (isPrimitive(value)) {
      primitiveValue = value;
    } else if (value instanceof BinaryNode) {
      primitiveValue = ((BinaryNode) value).asText();
    } else if (value instanceof BooleanNode) {
      primitiveValue = ((BooleanNode) value).asBoolean();
    } else if (value instanceof NullNode) {
      primitiveValue = null;
    } else if (value instanceof NumericNode) {
      primitiveValue = ((NumericNode) value).numberValue();
    } else if (value instanceof TextNode) {
      primitiveValue = ((TextNode) value).asText();
    }
    if (primitiveValue != NONE_MARKER) {
      schema.validate(primitiveValue);
      return value instanceof JsonNode
          ? (JsonNode) value
          : objectMapper.convertValue(primitiveValue, JsonNode.class);
    } else {
      Object jsonObject;
      if (value instanceof ArrayNode) {
        jsonObject = objectMapper.treeToValue(((ArrayNode) value), JSONArray.class);
      } else if (value instanceof JsonNode) {
        jsonObject = objectMapper.treeToValue(((JsonNode) value), JSONObject.class);
      } else if (value.getClass().isArray()) {
        jsonObject = objectMapper.convertValue(value, JSONArray.class);
      } else {
        jsonObject = objectMapper.convertValue(value, JSONObject.class);
      }
      schema.validate(jsonObject);
      return objectMapper.convertValue(jsonObject, JsonNode.class);
    }
  }

  private static boolean isPrimitive(Object value) {
    return value == null
        || value instanceof Boolean
        || value instanceof Number
        || value instanceof String;
  }

  @Override
  public List<String> isBackwardCompatible(
      CompatibilityPolicy policy, ParsedSchema previousSchema) {
    if (!schemaType().equals(previousSchema.schemaType())) {
      return Lists.newArrayList("{errorType:\"DIFFERENT_SCHEMA_TYPE\", description:\""
              + "Incompatible because of different schema type\", additionalInfo:\"\"}");
    }
    Set<Difference.Type> compatibleChanges = policy == CompatibilityPolicy.LENIENT
        ? SchemaDiff.COMPATIBLE_CHANGES_LENIENT
        : SchemaDiff.COMPATIBLE_CHANGES_STRICT;
    final List<Difference> differences;
    try {
      differences = SchemaDiff.compare(
          compatibleChanges,
          ((JsonSchema) previousSchema).rawSchema(),
          rawSchema());
    } catch (InvalidReferenceException e) {
      // mutable: the FULL compatibility check appends to the returned list
      List<String> errors = new ArrayList<>();
      errors.add("{errorType:\"INVALID_REFERENCE\", description:\""
              + e.getMessage().replace("\\", "\\\\").replace("\"", "\\\"").replace("%", "%%")
              + "\", additionalInfo:\"\"}");
      return errors;
    } catch (RuntimeException e) {
      if (isRemoteRefBlocked(e)) {
        // mutable: the FULL compatibility check appends to the returned list
        List<String> errors = new ArrayList<>();
        errors.add("{errorType:\"UNSUPPORTED_EXTERNAL_REFERENCE\", description:\""
                + "A previous schema version contains an unsupported external reference\", "
                + "additionalInfo:\"\"}");
        return errors;
      }
      throw e;
    }
    final List<Difference> incompatibleDiffs = differences.stream()
        .filter(diff -> !compatibleChanges.contains(diff.getType()))
        .collect(Collectors.toList());
    boolean isCompatible = incompatibleDiffs.isEmpty();
    if (!isCompatible) {
      List<String> errorMessages = new ArrayList<>();
      for (Difference incompatibleDiff : incompatibleDiffs) {
        errorMessages.add(incompatibleDiff.toString());
      }
      return errorMessages;
    } else {
      return new ArrayList<>();
    }
  }

  @Override
  public List<String> isBackwardCompatible(ParsedSchema previousSchema) {
    return isBackwardCompatible(CompatibilityPolicy.STRICT, previousSchema);
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    JsonSchema that = (JsonSchema) o;
    return Objects.equals(version, that.version)
        && Objects.equals(references, that.references)
        && Objects.equals(canonicalString(), that.canonicalString())
        && Objects.equals(metadata, that.metadata)
        && Objects.equals(ruleSet, that.ruleSet)
        && ignoreModernDialects == that.ignoreModernDialects;
  }

  @Override
  public int hashCode() {
    if (hashCode == NO_HASHCODE) {
      // Use double-checked locking to avoid unnecessary synchronization
      synchronized (this) {
        if (hashCode == NO_HASHCODE) {
          hashCode = Objects.hash(
              jsonNode, references, version, metadata, ruleSet, ignoreModernDialects);
        }
      }
    }
    return hashCode;
  }

  @Override
  public String toString() {
    return canonicalString();
  }

  @Override
  public Object fromJson(JsonNode json) {
    return json;
  }

  @Override
  public JsonNode toJson(Object message) throws IOException {
    if (message instanceof JsonNode) {
      return (JsonNode) message;
    }
    return objectMapper.readTree(JsonSchemaUtils.toJson(message));
  }

  @Override
  public Object copyMessage(Object message) throws IOException {
    if (message instanceof JsonNode) {
      return ((JsonNode) message).deepCopy();
    }
    return toJson(message);
  }

  @Override
  public Object transformMessage(RuleContext ctx, FieldTransform transform, Object message)
      throws RuleException {
    try {
      return toTransformedMessage(ctx, rawSchema(), "$", message, transform);
    } catch (RuntimeException e) {
      if (e.getCause() instanceof RuleException) {
        throw (RuleException) e.getCause();
      } else {
        throw e;
      }
    }
  }

  private Object toTransformedMessage(
      RuleContext ctx, Schema schema, String path, Object message, FieldTransform transform) {
    JsonSchemaCancellation.throwIfInterrupted();
    FieldContext fieldCtx = ctx.currentField();
    if (schema == null) {
      return message;
    }
    message = getValue(message);
    if (fieldCtx != null) {
      fieldCtx.setType(getType(schema));
    }
    if (schema instanceof CombinedSchema) {
      CombinedSchema combinedSchema = (CombinedSchema) schema;
      CombinedSchema.ValidationCriterion criterion = combinedSchema.getCriterion();
      Collection<Schema> subschemas = combinedSchema.getSubschemas();
      if (criterion.equals(CombinedSchema.ALL_CRITERION)) {
        // A conjunct that declares nothing to walk adds no constraint the walk can use, so it
        // is skipped when another conjunct is concrete; otherwise it is walked.
        boolean typed = subschemas.stream().anyMatch(JsonSchema::isConcrete);
        for (Schema subschema : subschemas) {
          if (typed && (isEmptySchema(subschema) || hasNothingToWalk(subschema))) {
            continue;
          }
          message = toTransformedMessage(ctx, subschema, path, message, transform);
        }
        return message;
      }
      JsonNode jsonNode = objectMapper.convertValue(message, JsonNode.class);
      List<Schema> valid = new ArrayList<>();
      for (Schema subschema : subschemas) {
        try {
          validate(subschema, jsonNode);
          valid.add(subschema);
        } catch (Exception e) {
          // noop
        }
      }
      // A valid branch with nothing to walk is skipped when another valid branch is concrete
      boolean typed = valid.stream().anyMatch(JsonSchema::isConcrete);
      for (Schema subschema : valid) {
        if (typed && hasNothingToWalk(subschema)) {
          continue;
        }
        message = toTransformedMessage(ctx, subschema, path, message, transform);
        if (criterion.equals(CombinedSchema.ONE_CRITERION)) {
          return message;
        }
      }
      return message;
    } else if (schema instanceof ArraySchema) {
      Schema subschema = ((ArraySchema) schema).getAllItemSchema();
      if (subschema == null) {
        // No schema is declared for every item, so a rule gets a non-empty array whole
        return isNonEmptyArray(message)
            ? transformLeaf(ctx, fieldCtx, message, transform)
            : message;
      }
      if (isJavaArray(message)) {
        return toTransformedJavaArray(ctx, subschema, path, message, transform);
      }
      if (!isArray(message)) {
        log.warn("Object does not match an array schema");
        return message;
      }
      List<Object> result = new ArrayList<>();
      int i = 0;
      for (Object o : (Iterable<?>) message) {
        result.add(toTransformedMessage(ctx, subschema, path + "[" + i + "]", o, transform));
        i++;
      }
      return result;
    } else if (schema instanceof ObjectSchema) {
      if (message == null) {
        return null;
      }
      if (isMap((ObjectSchema) schema)) {
        // No property is declared to walk, so a rule gets a non-empty object whole
        return isObject(message) && !isEmptyObject(message)
            ? transformLeaf(ctx, fieldCtx, message, transform)
            : message;
      }
      Map<String, Schema> propertySchemas = ((ObjectSchema) schema).getPropertySchemas();
      for (Map.Entry<String, Schema> entry : propertySchemas.entrySet()) {
        String propertyName = entry.getKey();
        Schema propertySchema = entry.getValue();
        String fullName = path + "." + propertyName;
        try (FieldContext fc = ctx.enterField(message, fullName, propertyName,
            getType(propertySchema), getInlineTags(propertySchema))) {
          PropertyAccessor propertyAccessor =
              getPropertyAccessor(ctx, message, propertyName);
          if (propertyAccessor == null) {
            continue;
          }
          Object value = propertyAccessor.getPropertyValue();
          Object newValue = toTransformedMessage(ctx, propertySchema, fullName, value, transform);
          if (ctx.rule().getKind() == RuleKind.CONDITION) {
            if (Boolean.FALSE.equals(newValue)) {
              throw new RuntimeException(new RuleConditionException(ctx.rule()));
            }
          } else {
            propertyAccessor.setPropertyValue(newValue);
          }
        }
      }
      return message;
    } else if (schema instanceof ReferenceSchema) {
      if (message == null) {
        return null;
      }
      return toTransformedMessage(ctx, ((ReferenceSchema)schema).getReferredSchema(),
          path, message, transform);
    } else if (schema instanceof ConditionalSchema
        || schema instanceof FalseSchema
        || schema instanceof NotSchema) {
      return message;
    } else {
      // An empty schema lands here too, as Type.ANY, so an executor can reject it.
      return transformLeaf(ctx, fieldCtx, message, transform);
    }
  }

  // A bean's array is walked like a list, then written back as an array of its own type.
  // A condition leaves nothing to write back, so its results stay in a list.
  private Object toTransformedJavaArray(
      RuleContext ctx, Schema schema, String path, Object array, FieldTransform transform) {
    int length = Array.getLength(array);
    List<Object> items = new ArrayList<>(length);
    for (int i = 0; i < length; i++) {
      items.add(toTransformedMessage(
          ctx, schema, path + "[" + i + "]", Array.get(array, i), transform));
    }
    if (ctx.rule().getKind() == RuleKind.CONDITION) {
      return items;
    }
    Object result = Array.newInstance(array.getClass().getComponentType(), length);
    for (int i = 0; i < length; i++) {
      Array.set(result, i, items.get(i));
    }
    return result;
  }

  private static Object transformLeaf(
      RuleContext ctx, FieldContext fieldCtx, Object message, FieldTransform transform) {
    if (fieldCtx != null) {
      try {
        Set<String> ruleTags = ctx.rule().getTags();
        if (ruleTags.isEmpty()) {
          return transform.transform(ctx, fieldCtx, message);
        } else {
          if (!RuleContext.disjoint(fieldCtx.getTags(), ruleTags)) {
            return transform.transform(ctx, fieldCtx, message);
          }
        }
      } catch (RuleException e) {
        throw new RuntimeException(e);
      }
    }
    return message;
  }

  private static boolean isEmptyObject(Object value) {
    if (value instanceof ObjectNode) {
      return ((ObjectNode) value).isEmpty();
    }
    return value instanceof Map && ((Map<?, ?>) value).isEmpty();
  }

  // An object node, a map or a bean, as opposed to a scalar or an array
  private static boolean isObject(Object value) {
    if (value instanceof JsonNode) {
      return value instanceof ObjectNode;
    }
    if (value instanceof CharSequence || value instanceof Number || value instanceof Boolean) {
      return false;
    }
    return !(value instanceof Iterable || value.getClass().isArray() || value instanceof Enum);
  }

  // Every tree node is iterable, so a tree value is an array only if it is an array node
  private static boolean isArray(Object value) {
    return value instanceof JsonNode
        ? ((JsonNode) value).isArray()
        : value instanceof Iterable;
  }

  // A bean's array. Jackson writes a byte or char array as a string, so those are not arrays.
  private static boolean isJavaArray(Object value) {
    return value != null
        && value.getClass().isArray()
        && !(value instanceof byte[] || value instanceof char[]);
  }

  // A tree array, a collection or a bean's array, with an element in it
  private static boolean isNonEmptyArray(Object value) {
    if (isJavaArray(value)) {
      return Array.getLength(value) > 0;
    }
    return isArray(value) && ((Iterable<?>) value).iterator().hasNext();
  }

  private Object getValue(Object message) {
    if (message instanceof TextNode) {
      return ((TextNode) message).asText();
    } else if (message instanceof NumericNode) {
      return ((NumericNode)message).numberValue();
    } else if (message instanceof BooleanNode) {
      return ((BooleanNode) message).asBoolean();
    } else if (message instanceof NullNode) {
      return null;
    } else {
      return message;
    }
  }

  /**
   * Walk {@code message} against this schema and evaluate every inline
   * {@code confluent:rules} CHECK constraint encountered, collecting all
   * failures into the returned list. Read-only — does not modify the
   * message.
   *
   * <p>Two kinds of rules are evaluated:
   * <ul>
   *   <li><b>Object-level</b> ({@code confluent:rules} on an
   *       {@link ObjectSchema}) — {@code this} = the object value.</li>
   *   <li><b>Property-level</b> ({@code confluent:rules} on a property's
   *       schema) — {@code this} = the property value. Honors the
   *       column-level skip-on-null contract: when the property value is
   *       {@code null} (or the property is absent), property-level rules
   *       are skipped.</li>
   * </ul>
   *
   * <p>Failures are appended to the returned list with their dotted-path
   * location (e.g. {@code $.addr.zip}, {@code $.tags[3]}). The walk
   * continues after each failure so callers see the full set rather than
   * only the first.
   */
  @Override
  public List<ValidationRuleError> validateMessage(
      ValidationRuleExecutor executor, Object message) {
    return validateMessage(executor, message, false);
  }

  @Override
  public List<ValidationRuleError> validateMessage(
      ValidationRuleExecutor executor, Object message, boolean failFast) {
    List<ValidationRuleError> violations = new ArrayList<>();
    if (executor == null || message == null) {
      return violations;
    }
    toValidatedMessage(rawSchema(), "$", message, executor, failFast, violations);
    return violations;
  }

  /**
   * Mirrors {@link #toTransformedMessage}'s instanceof dispatch on the
   * org.everit {@link Schema} subtypes:
   * <ul>
   *   <li>{@link CombinedSchema} — for {@code allOf}, walk each
   *       subschema; for {@code oneOf}/{@code anyOf}, validate against
   *       each subschema and walk into matching ones.</li>
   *   <li>{@link ArraySchema} — recurse on each element with {@code [i]}
   *       path.</li>
   *   <li>{@link ObjectSchema} — iterate properties and recurse on each
   *       property value.</li>
   *   <li>{@link ReferenceSchema} — resolve to the referred schema and
   *       recurse.</li>
   *   <li>{@link ConditionalSchema}, {@link EmptySchema},
   *       {@link FalseSchema}, {@link NotSchema} — no-op (return).</li>
   *   <li>otherwise (primitive) — no-op.</li>
   * </ul>
   *
   * <p>Rules are evaluated once per location the walk reaches, before the
   * dispatch below, so that a schema declaring rules is charged exactly
   * once whether it is reached as the root, as a property value, or as an
   * array element.
   */
  private void toValidatedMessage(
      Schema schema, String path, Object message,
      ValidationRuleExecutor executor, boolean failFast, List<ValidationRuleError> out) {
    JsonSchemaCancellation.throwIfInterrupted();
    if (schema == null) {
      return;
    }
    message = getValue(message);
    // Skip-on-null: an absent or null value does not invoke the executor,
    // and there is nothing below it to walk.
    if (message == null) {
      return;
    }
    // Rules declared at this level: this = the value at this location, hint
    // = its class. This is the only place rules are read: a property's
    // schema and the schema the walk recurses into for that property are
    // the same Schema, so evaluating them in the property loop as well
    // would charge every rule on an object-valued property twice.
    for (ValidationRule rule : readRulesProp(schema)) {
      evaluateOne(rule, message.getClass(), message, path, executor, out);
      if (failFast && !out.isEmpty()) {
        return;
      }
    }
    if (schema instanceof CombinedSchema) {
      CombinedSchema combinedSchema = (CombinedSchema) schema;
      CombinedSchema.ValidationCriterion criterion = combinedSchema.getCriterion();
      Collection<Schema> subschemas = combinedSchema.getSubschemas();
      if (criterion.equals(CombinedSchema.ALL_CRITERION)) {
        for (Schema subschema : subschemas) {
          toValidatedMessage(subschema, path, message, executor, failFast, out);
          if (failFast && !out.isEmpty()) {
            return;
          }
        }
        return;
      }
      JsonNode jsonNode;
      try {
        jsonNode = objectMapper.convertValue(message, JsonNode.class);
      } catch (IllegalArgumentException e) {
        // Can't introspect this message — skip oneOf/anyOf branch selection at this
        // node. Structural JSON validation (if enabled) will have already surfaced
        // the underlying serialization issue with a clearer error.
        return;
      }
      for (Schema subschema : subschemas) {
        boolean valid = false;
        try {
          validate(subschema, jsonNode);
          valid = true;
        } catch (Exception e) {
          // noop
        }
        if (valid) {
          toValidatedMessage(subschema, path, message, executor, failFast, out);
          if (criterion.equals(CombinedSchema.ONE_CRITERION)) {
            return;
          }
          if (failFast && !out.isEmpty()) {
            return;
          }
        }
      }
      return;
    } else if (schema instanceof ArraySchema) {
      if (!(message instanceof Iterable)) {
        return;
      }
      Schema subschema = ((ArraySchema) schema).getAllItemSchema();
      int i = 0;
      for (Object element : (Iterable<?>) message) {
        toValidatedMessage(subschema, path + "[" + i + "]", element, executor, failFast, out);
        if (failFast && !out.isEmpty()) {
          return;
        }
        i++;
      }
      return;
    } else if (schema instanceof ObjectSchema) {
      Map<String, Schema> propertySchemas = ((ObjectSchema) schema).getPropertySchemas();
      for (Map.Entry<String, Schema> entry : propertySchemas.entrySet()) {
        String propertyName = entry.getKey();
        Schema propertySchema = entry.getValue();
        String fullName = path + "." + propertyName;
        // ctx is unused by getBeanGetter/Setter — pass null safely.
        PropertyAccessor propertyAccessor =
            getPropertyAccessor(null, message, propertyName);
        if (propertyAccessor == null) {
          continue;
        }
        // The recursive call normalizes the value and skips a null one, so a
        // property that is absent or null invokes no rules.
        Object propertyValue = propertyAccessor.getPropertyValue();
        toValidatedMessage(propertySchema, fullName, propertyValue, executor, failFast, out);
        if (failFast && !out.isEmpty()) {
          return;
        }
      }
      return;
    } else if (schema instanceof ReferenceSchema) {
      toValidatedMessage(((ReferenceSchema) schema).getReferredSchema(),
          path, message, executor, failFast, out);
      return;
    } else if (schema instanceof ConditionalSchema
        || schema instanceof EmptySchema
        || schema instanceof FalseSchema
        || schema instanceof NotSchema) {
      return;
    }
    // Primitive leaf — nothing below it to walk; its own rules were
    // evaluated above.
  }

  /**
   * Read the {@code confluent:rules} property off a schema's unprocessed
   * properties map. Empty / missing / malformed entries return an empty
   * list. The loader attaches the keyword to exactly one {@link Schema} per
   * JSON node — for a {@code "type"} array, to the enclosing
   * {@link CombinedSchema} rather than to the synthesized members — so a
   * single read per location covers every declaration site.
   */
  private static List<ValidationRule> readRulesProp(Schema schema) {
    Map<String, Object> unprocessed = schema.getUnprocessedProperties();
    if (unprocessed == null) {
      return Collections.emptyList();
    }
    Object propValue = unprocessed.get("confluent:rules");
    if (!(propValue instanceof List<?>)) {
      return Collections.emptyList();
    }
    List<ValidationRule> rules = new ArrayList<>();
    for (Object entry : (List<?>) propValue) {
      if (entry instanceof Map) {
        Map<?, ?> m = (Map<?, ?>) entry;
        rules.add(new ValidationRule(
            (String) m.get("name"),
            (String) m.get("doc"),
            (String) m.get("expr"),
            (String) m.get("sql")));
      }
    }
    return rules;
  }

  private static void evaluateOne(
      ValidationRule rule, Object schemaHint, Object value,
      String path, ValidationRuleExecutor executor,
      List<ValidationRuleError> out) {
    try {
      Object result = executor.execute(rule, schemaHint, value);
      if (result instanceof Boolean) {
        if (Boolean.FALSE.equals(result)) {
          out.add(new ValidationRuleError(rule, path, null, null));
        }
      } else if (result instanceof String) {
        String msg = (String) result;
        if (!msg.isEmpty()) {
          out.add(new ValidationRuleError(rule, path, msg, null));
        }
      } else {
        throw new SerializationException(
            "Validation rule '" + rule.getName() + "' resolved to an unexpected type: "
                + (result == null ? "null" : result.getClass().getName()));
      }
    } catch (RuleException e) {
      out.add(new ValidationRuleError(rule, path, null, e));
    }
  }

  private RuleContext.Type getType(Schema schema) {
    if (schema instanceof ObjectSchema) {
      return isMap((ObjectSchema) schema) ? Type.MAP : Type.RECORD;
    } else if (schema instanceof ConstSchema || schema instanceof EnumSchema) {
      return Type.ENUM;
    } else if (schema instanceof ArraySchema) {
      return Type.ARRAY;
    } else if (schema instanceof CombinedSchema) {
      // Check if the schema is a nullable type
      ValidationCriterion criterion = ((CombinedSchema) schema).getCriterion();
      Collection<Schema> subschemas = ((CombinedSchema) schema).getSubschemas();
      if (!criterion.equals(CombinedSchema.ALL_CRITERION)
          && subschemas.size() == 2
          && subschemas.stream().anyMatch(s -> s instanceof NullSchema)) {
        return Type.NULLABLE;
      }
      return Type.COMBINED;
    } else if (schema instanceof StringSchema) {
      return Type.STRING;
    } else if (schema instanceof NumberSchema) {
      NumberSchema numberSchema = (NumberSchema) schema;
      return numberSchema.requiresInteger() ? Type.INT : Type.DOUBLE;
    } else if (schema instanceof BooleanSchema) {
      return Type.BOOLEAN;
    } else if (schema instanceof EmptySchema) {
      return Type.ANY;
    } else {
      return Type.NULL;
    }
  }

  private static Schema resolveReferences(Schema schema) {
    Set<Schema> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    while (schema instanceof ReferenceSchema && seen.add(schema)) {
      Schema referred = ((ReferenceSchema) schema).getReferredSchema();
      if (referred == null) {
        break;
      }
      schema = referred;
    }
    return schema;
  }

  // Whether the transform walk transforms a value against this schema, rather than passing
  // over it as it does a not, conditional, false or empty schema, or having nothing in it
  // to walk, as with an array schema with no items or an object schema with no properties.
  private static boolean isConcrete(Schema schema) {
    return isConcrete(schema, Collections.newSetFromMap(new IdentityHashMap<>()));
  }

  private static boolean isConcrete(Schema schema, Set<Schema> seen) {
    schema = resolveReferences(schema);
    if (schema == null || schema instanceof EmptySchema || schema instanceof ReferenceSchema) {
      return false;
    }
    if (schema instanceof NotSchema
        || schema instanceof ConditionalSchema
        || schema instanceof FalseSchema) {
      return false;
    }
    if (schema instanceof ArraySchema) {
      return ((ArraySchema) schema).getAllItemSchema() != null;
    }
    if (schema instanceof ObjectSchema) {
      return !isMap((ObjectSchema) schema);
    }
    if (schema instanceof CombinedSchema) {
      // Concrete if any part is; a schema that refers back to itself adds nothing
      return seen.add(schema) && ((CombinedSchema) schema).getSubschemas().stream()
          .anyMatch(s -> isConcrete(s, seen));
    }
    return true;
  }

  private static boolean isEmptySchema(Schema schema) {
    return resolveReferences(schema) instanceof EmptySchema;
  }

  // Whether a part of a combined schema can be skipped. One with an empty schema nested in
  // it cannot: that is still walked, so that it is rejected.
  private static boolean hasNothingToWalk(Schema schema) {
    return !isConcrete(schema)
        && !reachesEmptySchema(schema, Collections.newSetFromMap(new IdentityHashMap<>()));
  }

  private static boolean reachesEmptySchema(Schema schema, Set<Schema> seen) {
    schema = resolveReferences(schema);
    if (schema instanceof EmptySchema) {
      return true;
    }
    return schema instanceof CombinedSchema
        && seen.add(schema)
        && ((CombinedSchema) schema).getSubschemas().stream()
            .anyMatch(s -> reachesEmptySchema(s, seen));
  }

  private static boolean isMap(final ObjectSchema objectSchema) {
    return objectSchema.getPropertySchemas() == null
        || objectSchema.getPropertySchemas().isEmpty();
  }

  @Override
  public Set<String> inlineTags() {
    Set<String> tags = new LinkedHashSet<>();
    if (jsonNode == null) {
      return tags;
    }
    getInlineTagsRecursively(tags, jsonNode);
    return tags;
  }

  private void getInlineTagsRecursively(Set<String> tags, JsonNode node) {
    JsonSchemaCancellation.throwIfInterrupted();
    tags.addAll(getInlineTags(node));
    node.forEach(n -> getInlineTagsRecursively(tags, n));
  }

  @Override
  public Map<SchemaEntity, Set<String>> inlineTaggedEntities() {
    Map<SchemaEntity, Set<String>> tags = new LinkedHashMap<>();
    Schema schema = rawSchema();
    if (schema == null) {
      return tags;
    }
    getInlineTaggedEntitiesRecursively(tags, schema, "", false, new HashSet<>());
    return tags;
  }

  private void getInlineTaggedEntitiesRecursively(Map<SchemaEntity, Set<String>> tags,
      Schema schema, String scope, boolean inField, Set<String> visited) {
    JsonSchemaCancellation.throwIfInterrupted();
    if (schema instanceof CombinedSchema) {
      CombinedSchema combinedSchema = (CombinedSchema) schema;
      String scopedName = scope + JsonSchemaComparator.getCriterion(combinedSchema);
      List<Schema> subschemas = new ArrayList<>(combinedSchema.getSubschemas());
      subschemas.sort(new JsonSchemaComparator());
      for (int i = 0; i < subschemas.size(); i++) {
        Schema subschema = subschemas.get(i);
        getInlineTaggedEntitiesRecursively(
            tags, subschema, scopedName + "." + i + ".", false, visited);
      }
    } else if (schema instanceof ArraySchema) {
      Schema subschema = ((ArraySchema) schema).getAllItemSchema();
      getInlineTaggedEntitiesRecursively(tags, subschema, scope + "array.", false, visited);
    } else if (schema instanceof ObjectSchema) {
      ObjectSchema objectSchema = (ObjectSchema) schema;
      String scopedName = scope + "object";
      if (visited.contains(scopedName)) {
        return;
      } else {
        visited.add(scopedName);
      }
      if (!inField) {
        Set<String> recordTags = getInlineTags(schema);
        if (!recordTags.isEmpty()) {
          tags.put(new SchemaEntity(scopedName, SR_RECORD), recordTags);
        }
      }
      for (Map.Entry<String, Schema> entry : objectSchema.getPropertySchemas().entrySet()) {
        String propertyName = entry.getKey();
        Schema propertySchema = entry.getValue();
        String scopedPropertyName = scopedName + "." + propertyName;
        Set<String> fieldTags = getInlineTags(propertySchema);
        if (!fieldTags.isEmpty()) {
          tags.put(new SchemaEntity(scopedPropertyName, SR_FIELD), fieldTags);
        }
        getInlineTaggedEntitiesRecursively(
            tags, propertySchema, scopedPropertyName + ".", true, visited);
      }
      getInlineTaggedEntitiesRecursively(
          tags, schema.getUnprocessedProperties(), scopedName + ".", visited);
    } else if (schema instanceof ConditionalSchema) {
      ConditionalSchema condSchema = (ConditionalSchema) schema;
      String scopedName = scope + "conditional";
      condSchema.getIfSchema().ifPresent(value -> getInlineTaggedEntitiesRecursively(
          tags, value, scopedName + ".if.", false, visited));
      condSchema.getThenSchema().ifPresent(value -> getInlineTaggedEntitiesRecursively(
          tags, value, scopedName + ".then.", false, visited));
      condSchema.getElseSchema().ifPresent(value -> getInlineTaggedEntitiesRecursively(
          tags, value, scopedName + ".else.", false, visited));
    } else if (schema instanceof NotSchema) {
      Schema subschema = ((NotSchema) schema).getMustNotMatch();
      getInlineTaggedEntitiesRecursively(tags, subschema, scope + "not.", false, visited);
    }
  }

  private void getInlineTaggedEntitiesRecursively(Map<SchemaEntity, Set<String>> tags,
      Map<String, Object> unprocessedProperties, String scope, Set<String> visited) {
    JsonSchemaCancellation.throwIfInterrupted();
    Map<String, Object> defns = (Map<String, Object>) unprocessedProperties.get("definitions");
    if (defns != null) {
      for (Map.Entry<String, Object> entry : defns.entrySet()) {
        Object rawSchema = null;
        if (entry.getValue() instanceof Map) {
          rawSchema = replaceRefs((Map<String, Object>) entry.getValue());
        } else if (entry.getValue() instanceof List) {
          rawSchema = replaceRefs((List<Object>) entry.getValue());
        }
        if (rawSchema != null) {
          JsonNode jsonNode = objectMapper.valueToTree(rawSchema);
          JsonSchema jsonSchema = new JsonSchema(jsonNode);
          getInlineTaggedEntitiesRecursively(tags, jsonSchema.rawSchema(),
              scope + "definitions." + entry.getKey() + ".", false, visited);
        }
      }
    }
    Map<String, Object> defs = (Map<String, Object>) unprocessedProperties.get("$defs");
    if (defs != null) {
      for (Map.Entry<String, Object> entry : defs.entrySet()) {
        if (entry.getValue() instanceof Schema) {
          getInlineTaggedEntitiesRecursively(
              tags, (Schema) entry.getValue(),
              scope + "$defs." + entry.getKey() + ".", false, visited);
        }
      }
    }
  }

  private Map<String, Object> replaceRefs(Map<String, Object> defs) {
    Map<String, Object> result = new HashMap<>(defs);
    if (result.containsKey("$ref")) {
      // Use bare fragment as we don't care about the ref value during indexing
      result.put("$ref", "#");
    }
    for (Map.Entry<String, Object> entry : result.entrySet()) {
      if (entry.getValue() instanceof Map) {
        entry.setValue(replaceRefs((Map<String, Object>) entry.getValue()));
      } else if (entry.getValue() instanceof List) {
        entry.setValue(replaceRefs((List<Object>) entry.getValue()));
      } else if (entry.getValue() == JSONObject.NULL) {
        entry.setValue(null);
      }
    }
    return result;
  }

  private List<Object> replaceRefs(List<Object> items) {
    List<Object> result = new ArrayList<>();
    for (Object item : items) {
      if (item instanceof Map) {
        result.add(replaceRefs((Map<String, Object>) item));
      } else if (item instanceof List) {
        result.add(replaceRefs((List<Object>) item));
      } else if (item == JSONObject.NULL) {
        result.add(null);
      } else {
        result.add(item);
      }
    }
    return result;
  }

  private Set<String> getInlineTags(Schema schema) {
    Object prop = schema.getUnprocessedProperties().get(TAGS);
    if (prop instanceof List) {
      List<?> tags = (List<?>) prop;
      Set<String> result = new LinkedHashSet<>(tags.size());
      for (Object tag : tags) {
        result.add(tag.toString());
      }
      return result;
    }
    return Collections.emptySet();
  }

  private Set<String> getInlineTags(JsonNode tagNode) {
    Set<String> tags = new LinkedHashSet<>();
    if (tagNode.has(TAGS)) {
      ArrayNode tagArray = (ArrayNode) tagNode.get(TAGS);
      tagArray.elements().forEachRemaining(tag -> tags.add(tag.asText()));
    }
    return tags;
  }

  interface PropertyAccessor {
    Object getPropertyValue();

    void setPropertyValue(Object value);
  }

  private static PropertyAccessor getPropertyAccessor(
      RuleContext ctx, Object message, String propertyName) {
    if (message instanceof ObjectNode) {
      return new PropertyAccessor() {
        @Override
        public Object getPropertyValue() {
          return ((ObjectNode) message).get(propertyName);
        }

        @Override
        public void setPropertyValue(Object value) {
          ObjectNode objectNode = (ObjectNode) message;
          if (value instanceof List) {
            ArrayNode arrayNode = objectNode.putArray(propertyName);
            ((List<?>) value).forEach(v -> addArrayValue(arrayNode, v));
          } else if (value instanceof JsonNode) {
            objectNode.set(propertyName, (JsonNode) value);
          } else if (value instanceof Boolean) {
            objectNode.put(propertyName, (Boolean) value);
          } else if (value instanceof BigDecimal) {
            objectNode.put(propertyName, (BigDecimal) value);
          } else if (value instanceof BigInteger) {
            objectNode.put(propertyName, (BigInteger) value);
          } else if (value instanceof Long) {
            objectNode.put(propertyName, (Long) value);
          } else if (value instanceof Double) {
            objectNode.put(propertyName, (Double) value);
          } else if (value instanceof Float) {
            objectNode.put(propertyName, (Float) value);
          } else if (value instanceof Integer) {
            objectNode.put(propertyName, (Integer) value);
          } else if (value instanceof Short) {
            objectNode.put(propertyName, (Short) value);
          } else if (value instanceof Byte) {
            objectNode.put(propertyName, (Byte) value);
          } else if (value instanceof byte[]) {
            objectNode.put(propertyName, (byte[]) value);
          } else if (value == null) {
            objectNode.putNull(propertyName);
          } else {
            objectNode.put(propertyName, value.toString());
          }
        }

        private void addArrayValue(ArrayNode arrayNode, Object value) {
          if (value == null) {
            arrayNode.addNull();
          } else if (value instanceof List) {
            // A nested array comes back from the walk as a list
            ArrayNode nested = arrayNode.addArray();
            ((List<?>) value).forEach(v -> addArrayValue(nested, v));
          } else if (value instanceof JsonNode) {
            arrayNode.add((JsonNode) value);
          } else if (value instanceof Boolean) {
            arrayNode.add((Boolean) value);
          } else if (value instanceof BigDecimal) {
            arrayNode.add((BigDecimal) value);
          } else if (value instanceof BigInteger) {
            arrayNode.add((BigInteger) value);
          } else if (value instanceof Long) {
            arrayNode.add((Long) value);
          } else if (value instanceof Double) {
            arrayNode.add((Double) value);
          } else if (value instanceof Float) {
            arrayNode.add((Float) value);
          } else if (value instanceof Integer) {
            arrayNode.add((Integer) value);
          } else if (value instanceof Short) {
            arrayNode.add((Short) value);
          } else if (value instanceof Byte) {
            arrayNode.add((Byte) value);
          } else if (value instanceof byte[]) {
            arrayNode.add((byte[]) value);
          } else {
            arrayNode.add(value.toString());
          }
        }
      };
    } else {
      BeanPropertyWriter getter = getBeanGetter(ctx, message, propertyName);
      SettableBeanProperty setter = getBeanSetter(ctx, message, propertyName);
      if (getter == null || setter == null) {
        return null;
      }
      return new PropertyAccessor() {
        @Override
        public Object getPropertyValue() {
          try {
            return getter.get(message);
          } catch (Exception e) {
            throw new IllegalStateException("Could not get property " + propertyName, e);
          }
        }

        @Override
        public void setPropertyValue(Object value) {
          try {
            if (value instanceof Number) {
              // Ideally this conversion would happen after calling the field transformer,
              // so that conversions would happen for these primitives when in arrays,
              // but JSON Schema can't represent all the Number subclasses.
              Number num = (Number) value;
              Class<?> cls = setter.getType().getRawClass();
              if (cls == byte.class || cls == Byte.class) {
                value = num.byteValue();
              } else if (cls == short.class || cls == Short.class) {
                value = num.shortValue();
              } else if (cls == int.class || cls == Integer.class) {
                value = num.intValue();
              } else if (cls == long.class || cls == Long.class) {
                value = num.longValue();
              } else if (cls == float.class || cls == Float.class) {
                value = num.floatValue();
              } else if (cls == double.class || cls == Double.class) {
                value = num.doubleValue();
              }
            }
            setter.set(message, value);
          } catch (IOException e) {
            throw new IllegalStateException("Could not set property " + propertyName, e);
          }
        }
      };
    }
  }

  private static BeanPropertyWriter getBeanGetter(
      RuleContext ctx, Object message, String propertyName) {
    Map<String, BeanPropertyWriter> props;
    try {
      props = beanGetters.get(message.getClass().getName(), () -> {
        try {
          Map<String, BeanPropertyWriter> m = new HashMap<>();
          JsonSerializer<?> ser = objectMapper.getSerializerProviderInstance()
              .findValueSerializer(message.getClass());
          Iterator<PropertyWriter> propIter = ser.properties();
          while (propIter.hasNext()) {
            PropertyWriter p = propIter.next();
            if (p instanceof BeanPropertyWriter) {
              m.put(p.getName(), (BeanPropertyWriter) p);
            }
          }
          return m;
        } catch (Exception e) {
          throw new IllegalArgumentException(
              "Could not find JSON serializer for " + message.getClass(), e);
        }
      });
    } catch (java.util.concurrent.ExecutionException e) {
      throw new IllegalArgumentException(
          "Could not get getters for " + message.getClass(), e);
    }
    return props.get(propertyName);
  }

  private static SettableBeanProperty getBeanSetter(
      RuleContext ctx, Object message, String propertyName) {
    Map<String, SettableBeanProperty> props;
    try {
      props = beanSetters.get(message.getClass().getName(), () -> {
        try {
          Map<String, SettableBeanProperty> m = new HashMap<>();
          JavaType type = objectMapper.constructType(message.getClass());
          DeserializationContext ctxt = ((Impl) objectMapper.getDeserializationContext())
              .createDummyInstance(objectMapper.getDeserializationConfig());
          // Call findNonContextValueDeserializer instead of findRootValueDeserializer
          // so we don't get a wrapping TypeDeserializer
          JsonDeserializer<Object> deser = ctxt.findNonContextualValueDeserializer(type);
          if (deser instanceof BeanDeserializer) {
            Iterator<SettableBeanProperty> propIter = ((BeanDeserializer) deser).properties();
            while (propIter.hasNext()) {
              SettableBeanProperty p = propIter.next();
              m.put(p.getName(), p);
            }
          }
          return m;
        } catch (Exception e) {
          throw new IllegalArgumentException(
              "Could not find JSON deserializer for " + message.getClass(), e);
        }
      });
    } catch (java.util.concurrent.ExecutionException e) {
      throw new IllegalArgumentException(
          "Could not get setters for " + message.getClass(), e);
    }
    return props.get(propertyName);
  }

  private void modifySchemaTags(JsonNode node,
                                Map<SchemaEntity, Set<String>> tagsToAddMap,
                                Map<SchemaEntity, Set<String>> tagsToRemoveMap,
                                boolean addBeforeRemove) {
    Set<SchemaEntity> entityToModify = new LinkedHashSet<>(tagsToAddMap.keySet());
    entityToModify.addAll(tagsToRemoveMap.keySet());

    // Sort composition branches with the same loader setup as this schema; null keeps the default
    Map<String, JSONObject> parsed = new HashMap<>();
    Consumer<SchemaLoader.SchemaLoaderBuilder> loaderConfig = everitSchemaClient() != null
        ? b -> configureEveritLoader(b, specVersion(),
            ref -> parsed.computeIfAbsent(ref, JSONObject::new)) : null;
    JsonNodeComparator comparator =
        new JsonNodeComparator(loaderConfig, () -> loadedBranches(node));
    for (SchemaEntity entity : entityToModify) {
      JsonNode fieldNodePtr = findMatchingEntity(node, entity, comparator);
      if (!fieldNodePtr.isObject()) {
        throw new IllegalArgumentException(String.format(
            "Path '%s' does not refer to a schema that can be tagged", entity.getEntityPath()));
      }
      Set<String> allTags = getInlineTags(fieldNodePtr);

      Set<String> tagsToAdd = tagsToAddMap.get(entity);
      Set<String> tagsToRemove = tagsToRemoveMap.get(entity);

      if (addBeforeRemove) {
        if (tagsToAdd != null && !tagsToAdd.isEmpty()) {
          allTags.addAll(tagsToAdd);
        }
        if (tagsToRemove != null && !tagsToRemove.isEmpty()) {
          allTags.removeAll(tagsToRemove);
        }
      } else {
        if (tagsToRemove != null && !tagsToRemove.isEmpty()) {
          allTags.removeAll(tagsToRemove);
        }
        if (tagsToAdd != null && !tagsToAdd.isEmpty()) {
          allTags.addAll(tagsToAdd);
        }
      }

      if (allTags.isEmpty()) {
        ((ObjectNode) fieldNodePtr).remove(TAGS);
      } else {
        ((ObjectNode) fieldNodePtr).replace(TAGS, objectMapper.valueToTree(allTags));
      }
    }
  }

  // Sorting the loaded branches keeps tag paths in line with inlineTaggedEntities
  private Map<JsonNode, Schema> loadedBranches(JsonNode node) {
    try {
      return JsonNodeComparator.branchesOf(node, rawSchema());
    } catch (RuntimeException e) {
      log.debug("Sorting tag-path branches without the loaded schema", e);
      return Collections.emptyMap();
    }
  }

  private static String readFromClassPath(String absPath) {
    InputStream is = JsonSchema.class.getResourceAsStream(absPath);
    if (is != null) {
      BufferedReader reader = null;
      try {
        reader = new BufferedReader(new InputStreamReader(is, StandardCharsets.UTF_8));
        return reader.lines().collect(Collectors.joining(System.lineSeparator()));
      } finally {
        if (reader != null) {
          try {
            reader.close();
          } catch (IOException e) {
            // ignore
          }
        }
      }
    }
    throw new IllegalArgumentException("Could not load resource " + absPath);
  }
}
