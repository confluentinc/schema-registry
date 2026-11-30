/*
 * Copyright 2026 Confluent Inc.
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

package io.confluent.kafka.schemaregistry.type.logical.json;

import com.fasterxml.jackson.databind.JsonNode;
import io.confluent.kafka.schemaregistry.json.JsonSchema;
import io.confluent.kafka.schemaregistry.type.logical.Schema;
import io.confluent.kafka.schemaregistry.type.logical.Schema.EnumValue;
import io.confluent.kafka.schemaregistry.type.logical.Schema.Field;
import io.confluent.kafka.schemaregistry.type.logical.Schema.UnionBranch;
import io.confluent.kafka.schemaregistry.type.logical.SchemaType;
import io.confluent.kafka.schemaregistry.type.logical.LogicalType;
import io.confluent.kafka.schemaregistry.type.logical.TypeTooDeepException;
import io.confluent.kafka.schemaregistry.type.logical.ValidationException;
import io.confluent.kafka.schemaregistry.type.logical.common.LogicalTypeVersion;
import io.confluent.kafka.schemaregistry.type.logical.common.ToLogicalContext;
import org.everit.json.schema.ArraySchema;
import org.everit.json.schema.BooleanSchema;
import org.everit.json.schema.CombinedSchema;
import org.everit.json.schema.ConstSchema;
import org.everit.json.schema.EmptySchema;
import org.everit.json.schema.EnumSchema;
import org.everit.json.schema.NullSchema;
import org.everit.json.schema.NumberSchema;
import org.everit.json.schema.ObjectSchema;
import org.everit.json.schema.ReferenceSchema;
import org.everit.json.schema.StringSchema;
import org.json.JSONObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.net.URISyntaxException;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import static io.confluent.kafka.schemaregistry.type.logical.json.CommonConstants.CONNECT_INDEX_PROP;
import static io.confluent.kafka.schemaregistry.type.logical.json.CommonConstants.CONNECT_PARAMETERS;
import static io.confluent.kafka.schemaregistry.type.logical.json.CommonConstants.CONNECT_TYPE_BYTES;
import static io.confluent.kafka.schemaregistry.type.logical.json.CommonConstants.CONNECT_TYPE_DATE;
import static io.confluent.kafka.schemaregistry.type.logical.json.CommonConstants.CONNECT_TYPE_DECIMAL;
import static io.confluent.kafka.schemaregistry.type.logical.json.CommonConstants.CONNECT_TYPE_DECIMAL_PRECISION;
import static io.confluent.kafka.schemaregistry.type.logical.json.CommonConstants.CONNECT_TYPE_DECIMAL_SCALE;
import static io.confluent.kafka.schemaregistry.type.logical.json.CommonConstants.CONNECT_TYPE_FLOAT32;
import static io.confluent.kafka.schemaregistry.type.logical.json.CommonConstants.CONNECT_TYPE_FLOAT64;
import static io.confluent.kafka.schemaregistry.type.logical.json.CommonConstants.CONNECT_TYPE_INT16;
import static io.confluent.kafka.schemaregistry.type.logical.json.CommonConstants.CONNECT_TYPE_INT32;
import static io.confluent.kafka.schemaregistry.type.logical.json.CommonConstants.CONNECT_TYPE_INT64;
import static io.confluent.kafka.schemaregistry.type.logical.json.CommonConstants.CONNECT_TYPE_INT8;
import static io.confluent.kafka.schemaregistry.type.logical.json.CommonConstants.CONNECT_TYPE_MAP;
import static io.confluent.kafka.schemaregistry.type.logical.json.CommonConstants.CONNECT_TYPE_PROP;
import static io.confluent.kafka.schemaregistry.type.logical.json.CommonConstants.CONNECT_TYPE_TIME;
import static io.confluent.kafka.schemaregistry.type.logical.json.CommonConstants.CONNECT_TYPE_TIMESTAMP;
import static io.confluent.kafka.schemaregistry.type.logical.json.CommonConstants.FLINK_MAX_LENGTH;
import static io.confluent.kafka.schemaregistry.type.logical.json.CommonConstants.FLINK_MIN_LENGTH;
import static io.confluent.kafka.schemaregistry.type.logical.json.CommonConstants.FLINK_PRECISION;
import static io.confluent.kafka.schemaregistry.type.logical.json.CommonConstants.FLINK_TYPE_MULTISET;
import static io.confluent.kafka.schemaregistry.type.logical.json.CommonConstants.FLINK_TYPE_PROP;
import static io.confluent.kafka.schemaregistry.type.logical.json.CommonConstants.FLINK_TYPE_TIMESTAMP;
import static io.confluent.kafka.schemaregistry.type.logical.json.CommonConstants.GENERALIZED_TYPE_UNION_PREFIX;
import static io.confluent.kafka.schemaregistry.type.logical.json.CommonConstants.KEY_FIELD;
import static io.confluent.kafka.schemaregistry.type.logical.json.CommonConstants.VALUE_FIELD;


/**
 * Converts JSON Schema to logical type {@link Schema}.
 *
 * <p><b>Default-value path emission.</b> ARRAY appends {@code [0]} for the element type
 * (matching the Avro convention); MAP appends {@code [0]} for key and {@code [1]} for value;
 * UNION appends the branch index; STRUCT appends the field position. See
 * {@link io.confluent.kafka.schemaregistry.type.logical.LogicalType#getDefaultValues()}.
 */
public class JsonToLogicalTypeConverter {

  private static final Logger LOG =
      LoggerFactory.getLogger(JsonToLogicalTypeConverter.class);

  /**
   * JSON Schema {@code default} keyword.
   */
  private static final String DEFAULT_KEYWORD = "default";
  // The namespace of the titles marking a Connect logical type (Date, Time, Timestamp, Decimal).
  private static final String CONNECT_DATA_PREFIX = "org.apache.kafka.connect.data.";

  private static final int MAX_LENGTH = Integer.MAX_VALUE;
  private static final int DEFAULT_DECIMAL_PRECISION = 38;
  private static final int DEFAULT_DECIMAL_SCALE = 18;

  public static Schema toRootSchema(final JsonSchema schema) {
    return toLogicalType(schema).getRootSchema();
  }

  public static LogicalType toLogicalType(final JsonSchema schema) {
    return toLogicalType(schema, LogicalTypeVersion.V2);
  }

  public static LogicalType toLogicalType(
      final JsonSchema schema, final LogicalTypeVersion version) {
    try {
      return toLogicalTypeInternal(schema, version).withSourceFormat(SchemaType.JSON);
    } catch (StackOverflowError e) {
      throw new TypeTooDeepException("JSON schema nests types too deeply to convert");
    }
  }

  /**
   * Where each name is first read from, and where the {@code $ref}s of the schema itself are
   * to, as the loader resolved them, by the names the type is read by. A {@code $ref} in a
   * document referred to is that document's, and not among them.
   */
  public static Map<String, Set<String>> placesReferredTo(final JsonSchema schema) {
    final ToLogicalContext<String> ctx =
        new ToLogicalContext<>(schema, Map.of(), LogicalTypeVersion.V2);
    try {
      toLogicalTypeInternal(schema, ctx);
    } catch (StackOverflowError e) {
      throw new TypeTooDeepException("JSON schema nests types too deeply to convert");
    }
    return ctx.getPlacesReferredTo();
  }

  private static LogicalType toLogicalTypeInternal(
      final JsonSchema schema, final LogicalTypeVersion version) {
    return toLogicalTypeInternal(schema, new ToLogicalContext<>(schema, Map.of(), version));
  }

  private static LogicalType toLogicalTypeInternal(
      final JsonSchema schema, final ToLogicalContext<String> ctx) {
    nameDocuments(schema, ctx);
    keysDefinedTwice(schema, ctx);
    // Recover named types from $defs (entries are keyed by qualified name).
    recoverNamedTypesFromDefs(schema, ctx);
    final Schema logicalType =
        convertWithCycleDetection(schema.rawSchema(), false, ctx,
            Collections.emptyList());
    Object ns = schema.rawSchema().getUnprocessedProperties()
        .get("confluent:namespace");
    // An inline root object/enum has no namedTypes key to carry its name, so carry the JSON
    // `title` as the root name; a $ref root (NAMED_TYPE_REF) is already named by its key.
    final String rootName = (logicalType.getType() == Schema.Type.STRUCT
        || logicalType.getType() == Schema.Type.ENUM)
        ? schema.rawSchema().getTitle() : null;
    return new LogicalType(
        rootName,
        ns instanceof String ? (String) ns : null,
        logicalType,
        ctx.getNamedTypes(),
        ctx.getExternalTypes(),
        ctx.getExternalImports(),
        schema.references(),
        schema.resolvedReferences(),
        ctx.getDefaultValues());
  }

  private static <V> List<V> appendToList(final List<V> list, final V value) {
    final List<V> newList = new ArrayList<>(list);
    newList.add(value);
    return newList;
  }

  /**
   * Capture the JSON Schema {@code default} keyword on an object property and
   * record it in {@code ctx}'s path-keyed defaults map. Returns the converted
   * default value for use as the LT {@code Field.defaultValue} (or null when
   * no default applies).
   *
   * <p>Read order: {@code unprocessedProperties.get("default")} first (where
   * SchemaLoader-loaded schemas put it — the loader consumes the keyword for
   * its own ref-resolution pipeline), then the typed everit API (populated
   * when the schema was constructed via the builder, e.g. by our V1 writer).
   * Resolves {@link ReferenceSchema} chains first so a {@code default}
   * declared on a {@code $ref}'d schema is reachable.
   *
   * <p>Skips null defaults to avoid the "no default vs default null"
   * ambiguity (per Avro convention). everit represents JSON {@code null} as
   * {@link JSONObject#NULL}, a non-null Java sentinel — treat it the same as
   * Java null for the null-skip.
   *
   * <p>Converter failures (e.g. a non-ISO timestamp string for a TIMESTAMP
   * field) are logged and the default is dropped — failing the whole schema
   * walk would be a regression for in-the-wild schemas that previously had
   * malformed {@code default} keywords silently ignored. The log line is
   * deliberately structural (indexPath + type root + exception class) — no
   * field name, no value, no message text, since any of those may carry
   * customer data.
   *
   * <p>The path-keyed map drives downstream consumers (Flink shim,
   * schema-evolution checker) that want unambiguous typed defaults. Multi-
   * non-null UNION defaults are skipped from the path-keyed map — the value
   * can't be tagged with a branch, so propagating it would mislead consumers.
   * The returned {@link Field#getDefaultValue()} still carries it for DDL
   * round-trip / V1 writer purposes.
   */
  private static Object captureDefaultValue(
      final ToLogicalContext<String> ctx,
      final org.everit.json.schema.Schema fieldSchema,
      final Schema fieldType,
      final List<Integer> fieldIndex) {
    // A reference's own default (2019-09 and later honour one beside $ref) comes first.
    final Object ownDefault =
        fieldSchema instanceof ReferenceSchema && fieldSchema.hasDefaultValue()
            ? fieldSchema.getDefaultValue() : null;
    final Object rawDefault = ownDefault != null
        ? ownDefault : extractDefault(resolveReference(fieldSchema));
    if (rawDefault == null || rawDefault == JSONObject.NULL) {
      return null;
    }
    try {
      final Object defaultValue =
          JsonDefaultValueConverter.toJavaData(fieldType, rawDefault, type -> named(ctx, type));
      if (defaultValue == null) {
        return null;
      }
      if (!isMultiNonNullUnion(fieldType)) {
        ctx.putDefaultValue(fieldIndex, defaultValue);
      }
      // In the path-keyed map only, as Flink's converter had them: the JSON writer encodes no
      // composite default, nor a Connect date or time as the number it was.
      return isMapOnly(named(ctx, fieldType), ctx, rawDefault) ? null : defaultValue;
    } catch (RuntimeException e) {
      LOG.warn(
          "Skipping unconvertible JSON Schema default at field index path {} "
              + "(target type root: {}, exception: {})",
          fieldIndex, fieldType.getType(), e.getClass().getSimpleName());
      return null;
    }
  }

  private static boolean isMapOnly(
      final Schema type, final ToLogicalContext<String> ctx, final Object rawDefault) {
    switch (type.getType()) {
      case UNION:
        // Decoded by its first branch, so map-only as that branch would be, a reference as the
        // type it names; one naming a type not here, such as another document's, keeps none.
        if (type.getBranches().isEmpty()) {
          return false;
        }
        Schema first = named(ctx, type.getBranches().get(0).getSchema());
        return first.getType() == Schema.Type.NAMED_TYPE_REF || isMapOnly(first, ctx, rawDefault);
      case ARRAY:
      case MAP:
      case MULTISET:
      case STRUCT:
        return true;
      case DATE:
      case TIME:
        return rawDefault instanceof Number;
      default:
        return false;
    }
  }

  /**
   * {@code type}, a reference to a named type resolved to the type it names, as far as it has been
   * converted, so a default can be read as a value of it.
   */
  private static Schema named(final ToLogicalContext<String> ctx, final Schema type) {
    Schema current = type;
    Set<String> seen = new HashSet<>();
    while (current != null && current.getType() == Schema.Type.NAMED_TYPE_REF
        && seen.add(current.getQualifiedName())
        && ctx.getNamedTypes().get(current.getQualifiedName()) != null) {
      current = ctx.getNamedTypes().get(current.getQualifiedName());
    }
    return current;
  }

  private static Object extractDefault(final org.everit.json.schema.Schema schema) {
    final Map<String, Object> unprocessed = schema.getUnprocessedProperties();
    if (unprocessed != null && unprocessed.containsKey(DEFAULT_KEYWORD)) {
      return unprocessed.get(DEFAULT_KEYWORD);
    }
    if (schema.hasDefaultValue()) {
      return schema.getDefaultValue();
    }
    return null;
  }

  /**
   * Unwrap chained {@link ReferenceSchema}s to reach the referred body. Used
   * before reading the {@code default} keyword so that defaults declared on a
   * {@code $ref}'d schema (rather than on the ref-using property itself) are
   * not missed.
   */
  // Where a $ref is to, as the loader resolved it, through any $ref that is all there is
  // there; as it is said, where the loader has no place for it. A document is told by the
  // name the schema has for it, and a definition of it as under $defs: the loader reads
  // definitions as that.
  private static String placeOf(org.everit.json.schema.Schema ref, String said,
      ToLogicalContext<String> ctx) {
    org.everit.json.schema.Schema to = resolveReference(ref);
    String place = to instanceof ReferenceSchema ? null : to.getSchemaLocation();
    if (place == null) {
      return said;
    }
    int hash = place.indexOf('#');
    String document = ctx.documentName(hash < 0 ? place : place.substring(0, hash));
    String part = hash < 0 ? "" : withoutJsonEscapes(place.substring(hash));
    if (!document.isEmpty() && part.startsWith("#/definitions/")) {
      String key = part.substring("#/definitions/".length());
      int end = key.indexOf('/');
      // But for a key the document has under $defs as well, which is another definition.
      if (!ctx.isDefinedTwice(document, (end < 0 ? key : key.substring(0, end))
          .replace("~1", "/").replace("~0", "~"))) {
        part = "#/$defs/" + key;
      }
    }
    return document + part;
  }

  // A place without the escapes of a JSON string, which the loader writes the backslashes
  // and quotes of a name with: the place is then a JSON pointer, and its names the keys.
  private static String withoutJsonEscapes(String part) {
    if (part.indexOf('\\') < 0) {
      return part;
    }
    StringBuilder plain = new StringBuilder();
    for (int i = 0; i < part.length(); i++) {
      char c = part.charAt(i);
      if (c == '\\' && i + 1 < part.length() && "\\\"".indexOf(part.charAt(i + 1)) >= 0) {
        c = part.charAt(++i);
      }
      plain.append(c);
    }
    return plain.toString();
  }

  // The keys each document referred to has under both $defs and definitions: two
  // definitions, where the loader's place for a key under definitions is told as $defs.
  private static void keysDefinedTwice(JsonSchema schema, ToLogicalContext<String> ctx) {
    if (schema.resolvedReferences() == null) {
      return;
    }
    schema.resolvedReferences().forEach((name, text) -> {
      if (text == null || !text.contains("\"definitions\"") || !text.contains("\"$defs\"")) {
        return;
      }
      try {
        JsonNode document = new JsonSchema(text).toJsonNode();
        document.path("definitions").fieldNames().forEachRemaining(key -> {
          if (document.path("$defs").has(key)) {
            ctx.addDefinedTwice(name, key);
          }
        });
      } catch (RuntimeException e) {
        // A document that is no JSON has no definitions.
      }
    });
  }

  // The names the schema has for the documents it refers to, by what the loader calls
  // them: each name resolved against the schema's own, which is its id in draft-04 and
  // its $id since. A document's name before the schema's own, where the two are one.
  private static void nameDocuments(JsonSchema schema, ToLogicalContext<String> ctx) {
    JsonNode root = schema.toJsonNode();
    if (root == null || schema.resolvedReferences() == null) {
      return;
    }
    String word = root.path("$schema").asText("").contains("draft-04") ? "id" : "$id";
    if (!root.path(word).isTextual()) {
      return;
    }
    try {
      URI id = URI.create(root.path(word).asText());
      for (String name : schema.resolvedReferences().keySet()) {
        ctx.putDocumentName(id.resolve(name).toString(), name);
      }
      ctx.putDocumentName(new URI(id.getScheme(), id.getSchemeSpecificPart(), null)
          .toString(), "");
    } catch (IllegalArgumentException | URISyntaxException e) {
      // An id that is no URI names nothing.
    }
  }

  // A place as a $ref says it: what a URI cannot hold percent-encoded. The loader's place
  // has its names escaped as a JSON pointer's, and no more.
  public static String asRef(String place) {
    int hash = place.indexOf('#');
    String part = hash < 0 ? "" : place.substring(hash + 1);
    StringBuilder said = new StringBuilder(hash < 0 ? place : place.substring(0, hash + 1));
    for (int i = 0; i < part.length(); i++) {
      char c = part.charAt(i);
      if ("% +\"\\^{}|<>`#".indexOf(c) >= 0) {
        said.append('%').append(String.format("%02X", (int) c));
      } else {
        said.append(c);
      }
    }
    return said.toString();
  }

  // Whether a definition is only a $ref to a place in another document, and its name none
  // the schema has for a document: a name for what the $ref is to. One that is to a
  // definition of the same document stands for that definition, as a type of its own.
  private static boolean namesAnother(org.everit.json.schema.Schema definition, String name,
      ToLogicalContext<String> ctx) {
    if (!(definition instanceof ReferenceSchema) || ctx.isExternalType(name)) {
      return false;
    }
    org.everit.json.schema.Schema to = resolveReference(definition);
    return !(to instanceof ReferenceSchema) && !(to instanceof NullSchema)
        && !placeOf(definition, "#", ctx).startsWith("#");
  }

  // Whether a place is a definition of its document's root, under either word.
  private static boolean isRootDefinition(String place) {
    int hash = place.indexOf('#');
    String part = hash < 0 ? "" : place.substring(hash);
    for (String word : new String[] {"#/$defs/", "#/definitions/"}) {
      if (part.startsWith(word) && part.indexOf('/', word.length()) < 0) {
        return true;
      }
    }
    return false;
  }

  // A key another document has under both $defs and definitions is told by its place,
  // though it is the only one of the two read: by the key alone it would be either's.
  private static void tellByPlaceWhereDefinedTwice(String name, String place,
      ToLogicalContext<String> ctx) {
    int hash = place.indexOf('#');
    if (hash <= 0 || !isRootDefinition(place) || ctx.getExternalImports().containsKey(name)) {
      return;
    }
    String part = place.substring(hash);
    if (ctx.isDefinedTwice(place.substring(0, hash),
        part.substring(part.indexOf('/', 2) + 1).replace("~1", "/").replace("~0", "~"))) {
      ctx.registerSyntheticExternal(name, asRef(place));
    }
  }

  // The key of a definition a place is, or null for a place that is none.
  private static String keyAt(String place) {
    int at = place.indexOf("#/$defs/");
    String key = at < 0 ? null : place.substring(at + "#/$defs/".length());
    return key == null || key.isEmpty() || key.indexOf('/') >= 0 ? null
        : key.replace("~1", "/").replace("~0", "~");
  }

  private static org.everit.json.schema.Schema resolveReference(
      org.everit.json.schema.Schema schema) {
    // A definition that only refers to itself, however indirectly, resolves to no schema.
    Set<org.everit.json.schema.Schema> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    org.everit.json.schema.Schema current = schema;
    while (current instanceof ReferenceSchema && seen.add(current)) {
      org.everit.json.schema.Schema referred =
          ((ReferenceSchema) current).getReferredSchema();
      if (referred == null) {
        return current;
      }
      current = referred;
    }
    return current;
  }

  /**
   * True iff {@code type} is a UNION with more than one (necessarily non-null)
   * branch. The singleton-collapse path in {@code convertCombinedSchema}
   * collapses single-branch oneOfs to the branch type, so any UNION that
   * survives that path carries ≥ 2 non-null branches — and is ambiguous for
   * a property-level default value.
   */
  private static boolean isMultiNonNullUnion(Schema type) {
    return type != null
        && type.getType() == Schema.Type.UNION
        && type.getBranches().size() > 1;
  }

  /**
   * Type-name extraction policy:
   * <ul>
   *   <li>Canonical refs whose URI ends in {@code /$defs/<key>} or
   *       {@code /definitions/<key>} (local or cross-doc): extract
   *       {@code <key>}. Collision-safe under the LT-canonical convention
   *       that $defs keys are unique across all referenced docs.</li>
   *   <li>Everything else (whole-doc refs, arbitrary JSON-Pointer refs,
   *       non-$defs sub-schema refs): synthesize a {@code Ref<N>} typeName
   *       and record {@code (Ref<N> → original URI)} in the LT's
   *       {@code externalImports} map. The writer emits these as a local
   *       {@code #/$defs/Ref<N>} passthrough whose body re-emits the
   *       original URI verbatim.</li>
   * </ul>
   * Returns {@code null} if the URI is non-canonical — caller invokes
   * {@link ToLogicalContext#synthesizeRefName} to get the synthesized name.
   */
  public static String extractCanonicalDefsKey(String refValue) {
    String[] markers = {"/$defs/", "/definitions/"};
    for (String marker : markers) {
      int idx = refValue.indexOf(marker);
      if (idx < 0) {
        continue;
      }
      String tail = refValue.substring(idx + marker.length());
      // If the URI continues with another JSON-pointer segment after the
      // $defs key, it's pointing INTO a $defs entry's body, not at the
      // entry itself — non-canonical, must synthesize.
      if (tail.indexOf('/') >= 0) {
        return null;
      }
      return unescaped(tail);
    }
    return null;
  }

  // A definition's key as a $ref says it: percent-encoded as in a URI, and escaped as in a
  // JSON pointer. The name read is the key itself.
  private static String unescaped(String key) {
    String decoded = key;
    try {
      decoded = URLDecoder.decode(key.replace("+", "%2B"), StandardCharsets.UTF_8);
    } catch (IllegalArgumentException e) {
      // No percent-encoding: as it is.
    }
    return decoded.replace("~1", "/").replace("~0", "~");
  }

  @SuppressWarnings("unchecked")
  private static void recoverNamedTypesFromDefs(
      JsonSchema schema, ToLogicalContext<String> ctx) {
    Object defsObj = schema.rawSchema().getUnprocessedProperties().get("$defs");
    if (!(defsObj instanceof Map)) {
      return;
    }
    // Walk the raw JsonNode in parallel so we can detect synthetic-wrapper
    // entries via the `logical.ref` marker (a sibling of `$ref` that everit's
    // parser drops when constructing a ReferenceSchema).
    JsonNode rawDefs = null;
    JsonNode rawRoot = schema.toJsonNode();
    if (rawRoot != null && rawRoot.has("$defs")) {
      rawDefs = rawRoot.get("$defs");
    }
    // The $defs entry's KEY is the named-type identifier — refs use JSON
    // Pointer form `#/$defs/<key>`, so the key is what callers reference.
    Map<String, Object> defs = (Map<String, Object>) defsObj;
    // Where each is read from, and the names for what the schema refers to, before any is
    // read: what one names is then told from another's, in whatever order they are come to.
    for (Map.Entry<String, Object> entry : defs.entrySet()) {
      if (!(entry.getValue() instanceof org.everit.json.schema.Schema)) {
        continue;
      }
      ctx.addPlaceReferredTo(entry.getKey(), placeOf(
          (org.everit.json.schema.Schema) entry.getValue(), "#/$defs/" + entry.getKey(), ctx));
      JsonNode rawEntry = rawDefs == null ? null : rawDefs.get(entry.getKey());
      if (rawEntry != null && rawEntry.isObject() && rawEntry.path("logical.ref").asBoolean()
          && rawEntry.has("$ref")) {
        ctx.registerSyntheticExternal(entry.getKey(), rawEntry.get("$ref").asText());
      } else if (namesAnother((org.everit.json.schema.Schema) entry.getValue(),
          entry.getKey(), ctx)) {
        ctx.registerSyntheticExternal(entry.getKey(), asRef(placeOf(
            (org.everit.json.schema.Schema) entry.getValue(), "", ctx)));
      }
    }
    for (Map.Entry<String, Object> entry : defs.entrySet()) {
      if (!(entry.getValue() instanceof org.everit.json.schema.Schema)) {
        continue;
      }
      org.everit.json.schema.Schema defSchema =
          (org.everit.json.schema.Schema) entry.getValue();
      // A name for what the schema refers to, as the writer writes one with logical.ref or
      // a schema written by hand has a definition that is only a $ref: it is what is at
      // the place, another document's unless the place is a part of this one.
      String named = defSchema instanceof ReferenceSchema
          ? ctx.getExternalImports().get(entry.getKey()) : null;
      if (named != null) {
        org.everit.json.schema.Schema referredSchema = resolveReference(defSchema);
        if (!(referredSchema instanceof ReferenceSchema)) {
          // What the logical type cannot express fails only where it is used, as any
          // other definition: nothing of the attempt is kept.
          Runnable undo = ctx.checkpoint();
          ctx.putNamedType(entry.getKey(), Schema.createStruct(new ArrayList<>()));
          boolean outer = ctx.setForeign(!named.startsWith("#"));
          try {
            // A named type's body, its defaults kept relative to it: each $ref to it
            // places them under its own path.
            Schema body = ctx.convertNamedType(entry.getKey(), Collections.emptyList(),
                () -> convertWithCycleDetection(
                    referredSchema, false, ctx, Collections.emptyList()));
            ctx.putNamedType(entry.getKey(), body);
          } catch (ValidationException e) {
            undo.run();
          } finally {
            ctx.setForeign(outer);
          }
        }
        continue;
      }
      if (resolveReference(defSchema) instanceof NullSchema) {
        // A null definition has no type of its own: a union reads it as its null member.
        continue;
      }
      Runnable undo = ctx.checkpoint();
      Schema converted;
      try {
        converted = ctx.convertNamedType(entry.getKey(), Collections.emptyList(),
            () -> convertWithCycleDetection(defSchema, false, ctx, Collections.emptyList()));
      } catch (ValidationException e) {
        // A definition the logical type cannot express fails only where it is used, as under
        // draft-07, which converts definitions on demand; nothing of the attempt is kept.
        undo.run();
        continue;
      }
      ctx.putNamedType(entry.getKey(), converted);
    }
  }

  private static Schema convertWithCycleDetection(
      final org.everit.json.schema.Schema schema, boolean isNullable,
      ToLogicalContext<String> ctx, final List<Integer> indexPath) {
    if (indexPath.size() > ToLogicalContext.MAX_TYPE_DEPTH) {
      throw new TypeTooDeepException(
          "Schema type nesting depth exceeds the maximum of "
              + ToLogicalContext.MAX_TYPE_DEPTH);
    }
    if (schema instanceof ReferenceSchema) {
      ReferenceSchema refSchema = (ReferenceSchema) schema;
      // Prefer NAMED_TYPE_REF emission via convert() — every $ref from our
      // writer has a refValue of the form `[<doc>]#/$defs/<name>` and convert()
      // extracts the name as the addressable identifier without recursing
      // into the referred body.
      if (refSchema.getReferenceValue() != null) {
        return convert(schema, isNullable, ctx, indexPath);
      }
      // Defensive fallback for unusual inputs (e.g. an in-memory ReferenceSchema
      // with no refValue set): follow the referred body with cycle detection.
      org.everit.json.schema.Schema referredSchema = refSchema.getReferredSchema();
      if (referredSchema == null) {
        return convert(schema, isNullable, ctx, indexPath);
      }
      if (!ctx.addSeenSchema(referredSchema.toString())) {
        throw new ValidationException(ctx.getCyclicSchemaErrorMessage());
      }
      final Schema result = convert(referredSchema, isNullable, ctx, indexPath);
      ctx.removeSeenSchema(referredSchema.toString());
      return result;
    }
    return convert(schema, isNullable, ctx, indexPath);
  }

  private static Schema convert(
      final org.everit.json.schema.Schema schema, boolean isNullable,
      ToLogicalContext<String> ctx, final List<Integer> indexPath) {
    final String title = schema.getTitle();

    if (schema instanceof BooleanSchema) {
      return Schema.create(Schema.Type.BOOLEAN).setNullable(isNullable);
    } else if (schema instanceof NumberSchema) {
      return convertNumberSchema((NumberSchema) schema, isNullable, title);
    } else if (schema instanceof StringSchema) {
      return convertStringSchema((StringSchema) schema, isNullable);
    } else if (schema instanceof EnumSchema) {
      return convertPermittedValues(
          schema, ((EnumSchema) schema).getPossibleValuesAsList(), isNullable);
    } else if (schema instanceof ConstSchema) {
      return convertPermittedValues(
          schema, Collections.singletonList(((ConstSchema) schema).getPermittedValue()),
          isNullable);
    } else if (schema instanceof CombinedSchema) {
      return convertCombinedSchema(
          (CombinedSchema) schema, isNullable, ctx, indexPath);
    } else if (schema instanceof ArraySchema) {
      return convertArraySchema(
          (ArraySchema) schema, isNullable, ctx, indexPath);
    } else if (schema instanceof ObjectSchema) {
      return convertObjectSchema(
          (ObjectSchema) schema, isNullable, ctx, indexPath);
    } else if (schema instanceof EmptySchema) {
      return Schema.create(Schema.Type.VARIANT).setNullable(isNullable);
    } else if (schema instanceof ReferenceSchema) {
      ReferenceSchema refSchema = (ReferenceSchema) schema;
      String refValue = refSchema.getReferenceValue();
      if (refValue != null) {
        // Canonical refs (URI ends in /$defs/<key> or /definitions/<key>)
        // extract <key> directly. Non-canonical refs (whole-doc, arbitrary
        // pointer, local non-$defs) synthesize a Ref<N> typeName with the
        // original URI stashed in externalImports — the writer materializes
        // those as a local #/$defs/Ref<N> passthrough at emit time.
        String typeName = extractCanonicalDefsKey(refValue);
        // Where the name is first read from, and where each $ref of the schema itself
        // that is read by it is to.
        String place = placeOf(refSchema, refValue, ctx);
        // A definition within a part of another document is no definition of that
        // document's: it has no name there, and is told by its place as any part is.
        if (typeName != null && !place.startsWith("#") && !isRootDefinition(place)
            && !(refSchema.getReferredSchema() instanceof ReferenceSchema)) {
          typeName = null;
        }
        boolean synthetic = (typeName == null);
        if (synthetic) {
          // In a document referred to a $ref is said from that document: by its place
          // it is the same from the schema, and no other document's of the same words.
          typeName = ctx.synthesizeRefName(ctx.isForeign() ? asRef(place) : refValue);
        } else if (keyAt(place) != null
            && !(refSchema.getReferredSchema() instanceof ReferenceSchema)) {
          // The key the loader came to, which reads a $ref's escapes as it does: where the
          // $ref is to the definition itself, and not to a name for it.
          typeName = keyAt(place);
        }
        // A definition that is only a $ref to another document's is a name for that, as
        // one the writer writes with logical.ref is: a type of its own it would be none.
        boolean names = !synthetic && !ctx.hasNamedType(typeName)
            && namesAnother(refSchema.getReferredSchema(), typeName, ctx);
        if (names) {
          ctx.registerSyntheticExternal(typeName, asRef(place));
          synthetic = true;
        }
        // Populate the named-types map on demand: schemas loaded via
        // SchemaLoader (rather than constructed by our V1 writer) typically
        // don't carry $defs in unprocessedProperties, so recoverNamedTypesFromDefs
        // wouldn't have seen this body. Walk the referred body now, with a
        // placeholder first to short-circuit recursion if the body refers back
        // to its own name.
        // A definition of a document referred to, of a name already read from another
        // place, is another type: it is read by a name of its own, for the place it is at.
        String first = ctx.firstPlaceOf(typeName);
        boolean apart = !synthetic && first != null && !first.equals(place)
            && !place.startsWith("#");
        if (apart) {
          // The first, where it is a document's too, is told by its place as well: by
          // the name alone the writer could not say which of the two documents it is of.
          if (!first.startsWith("#") && !ctx.getExternalImports().containsKey(typeName)) {
            ctx.registerSyntheticExternal(typeName, asRef(first));
          }
          typeName = ctx.synthesizeRefName(asRef(place));
          synthetic = true;
        }
        if (!synthetic) {
          tellByPlaceWhereDefinedTwice(typeName, place, ctx);
        }
        boolean wasKnown = ctx.hasNamedType(typeName);
        if (!wasKnown || !ctx.isForeign()) {
          ctx.addPlaceReferredTo(typeName, place);
        }
        // A definition's name that the schema has for a document it refers to is read as
        // that document, unless the definition is the document's own.
        if (!ctx.isForeign() && !synthetic && ctx.isReferenceName(typeName)
            && !place.startsWith(typeName + "#")) {
          ctx.addPlaceReferredTo(typeName, typeName);
        }
        // What a $ref to another document is to is that document's, and so is what a $ref
        // in it is to, a part of that document itself ("#/...") as much as another's.
        // Told by its place, which is the schema's own under a root id too; a definition
        // that is only a $ref to another place is told as it is said.
        boolean foreign = ctx.isForeign() || apart
            || !(!names && refSchema.getReferredSchema() instanceof ReferenceSchema
            ? refValue : place).startsWith("#");
        // What a name of a place is of is what is at the place, through any $ref there.
        final org.everit.json.schema.Schema of = apart || names ? resolveReference(refSchema)
            : refSchema.getReferredSchema();
        if (!wasKnown && of != null) {
          ctx.putNamedType(typeName, Schema.createStruct(new ArrayList<>()));
          boolean outer = ctx.setForeign(foreign);
          try {
            // A named type's body, its defaults kept relative to it: each $ref to it places
            // them under its own path, below.
            Schema body = ctx.convertNamedType(typeName, Collections.emptyList(),
                () -> convertWithCycleDetection(of, false, ctx, Collections.emptyList()));
            ctx.putNamedType(typeName, body);
          } finally {
            ctx.setForeign(outer);
          }
        }
        ctx.putTypeDefaults(typeName, indexPath);
        // Mark as external only on first-time-seen canonical cross-doc refs.
        // Names already in namedTypes from the $defs walk are either real
        // local types (preserve) or synthetic externals (already marked).
        // Synthetic refs were marked by synthesizeRefName.
        // The everit parser may rewrite local "#/..." refs to "<base>#/..."
        // (often "UNKNOWN" when the active schema has no $id), so a prefix
        // check on refValue isn't reliable — rely on first-time-seen instead.
        // Nor is it one of the schema's own where the $ref is in a document referred to:
        // written as the schema's, it would be a copy that the document's later versions
        // leave behind.
        if (!synthetic && !wasKnown && foreign) {
          ctx.addExternalType(typeName);
        }
        return Schema.createNamedTypeRef(typeName).setNullable(isNullable);
      }
      if (refSchema.getReferredSchema() == null) {
        throw new ValidationException(
            "Unresolved $ref with no reference value");
      }
      return convertWithCycleDetection(
          refSchema.getReferredSchema(), isNullable, ctx, indexPath);
    } else {
      throw new ValidationException(
          "Unsupported JSON schema type " + schema.getClass().getName());
    }
  }

  /**
   * Converts an {@code enum}, or a {@code const} as a one-value enum. Every non-null value becomes
   * a string symbol whatever its JSON type, matching old Flink, which read enums as strings; a
   * null value makes the type nullable instead.
   */
  private static Schema convertPermittedValues(
      org.everit.json.schema.Schema schema, List<?> possibleValues, boolean isNullable) {
    List<Map<String, Object>> enumMeta = hints(schema, "confluent:enum");
    List<EnumValue> values = new ArrayList<>();
    Set<String> seenSymbols = new HashSet<>();
    for (int i = 0; i < possibleValues.size(); i++) {
      Object value = possibleValues.get(i);
      if (JSONObject.NULL.equals(value)) {
        isNullable = true;
        continue;
      }
      String symbol = String.valueOf(value);
      // JSON Schema only "SHOULD" require unique enum values; tolerate
      // duplicates by keeping the first occurrence's metadata.
      if (!seenSymbols.add(symbol)) {
        continue;
      }
      String doc = null;
      Map<String, Object> evParams = null;
      if (enumMeta != null && i < enumMeta.size()) {
        Map<String, Object> entry = enumMeta.get(i);
        doc = (String) entry.get("doc");
        @SuppressWarnings("unchecked")
        Map<String, Object> rawParams = (Map<String, Object>) entry.get("params");
        // JSON Schema owns no enum-value-level format-native slot, so drop any key smuggled in
        // through confluent:enum (e.g. a foreign protobuf.enum.number) rather than letting it
        // steer Protobuf emission later — same rule the field and branch readers apply.
        if (rawParams != null) {
          evParams = Schema.stripFormatNativeParams(rawParams);
        }
      }
      values.add(new EnumValue(symbol, doc, evParams));
    }
    if (values.isEmpty()) {
      throw new ValidationException(CombinedSchemaUtils.NULL_ONLY_VALUES_MESSAGE);
    }
    Schema result = Schema.createEnum(values).setNullable(isNullable);
    result.setDoc(schema.getDescription());
    readSchemaTags(schema, result);
    readSchemaParams(schema, result);
    return result;
  }

  private static Schema convertNumberSchema(
      NumberSchema numberSchema, boolean isNullable, String title) {
    String type = stringProp(numberSchema, CONNECT_TYPE_PROP);
    if (type == null) {
      return numberSchema.requiresInteger()
          ? Schema.create(Schema.Type.BIGINT).setNullable(isNullable)
          : Schema.create(Schema.Type.DOUBLE).setNullable(isNullable);
    }
    switch (type) {
      case CONNECT_TYPE_INT8:
        return Schema.create(Schema.Type.TINYINT).setNullable(isNullable);
      case CONNECT_TYPE_INT16:
        return Schema.create(Schema.Type.SMALLINT).setNullable(isNullable);
      case CONNECT_TYPE_INT32:
        return fromInt32Type(isNullable, numberSchema);
      case CONNECT_TYPE_INT64:
        return fromInt64Type(isNullable, numberSchema);
      case CONNECT_TYPE_FLOAT32:
        return Schema.create(Schema.Type.FLOAT).setNullable(isNullable);
      case CONNECT_TYPE_FLOAT64:
        return Schema.create(Schema.Type.DOUBLE).setNullable(isNullable);
      case CONNECT_TYPE_BYTES:
        if (!CONNECT_TYPE_DECIMAL.equals(title)) {
          throw new ValidationException("Expected decimal type");
        }
        final Object parameters = numberSchema.getUnprocessedProperties()
            .getOrDefault(CONNECT_PARAMETERS, Collections.emptyMap());
        if (!(parameters instanceof Map)) {
          throw new ValidationException(CONNECT_PARAMETERS + " must be an object: " + parameters);
        }
        final int scale = decimalParameter((Map<?, ?>) parameters, CONNECT_TYPE_DECIMAL_SCALE,
            DEFAULT_DECIMAL_SCALE);
        final int precision = decimalParameter((Map<?, ?>) parameters,
            CONNECT_TYPE_DECIMAL_PRECISION, DEFAULT_DECIMAL_PRECISION);
        return Schema.createDecimal(precision, scale).setNullable(isNullable);
      default:
        throw new ValidationException("Unsupported type " + type);
    }
  }

  private static Schema fromInt32Type(boolean isNullable, org.everit.json.schema.Schema schema) {
    final String title = schema.getTitle();
    if (Objects.equals(title, CONNECT_TYPE_TIME)) {
      final int precision = getTimestampPrecision(schema);
      return Schema.createTime(precision).setNullable(isNullable);
    } else if (Objects.equals(title, CONNECT_TYPE_DATE)) {
      return Schema.create(Schema.Type.DATE).setNullable(isNullable);
    } else {
      return Schema.create(Schema.Type.INT).setNullable(isNullable);
    }
  }

  private static Schema fromInt64Type(boolean isNullable, org.everit.json.schema.Schema schema) {
    if (Objects.equals(schema.getTitle(), CONNECT_TYPE_TIMESTAMP)) {
      final int precision = getTimestampPrecision(schema);
      return Schema.createTimestampLtz(precision).setNullable(isNullable);
    } else if (FLINK_TYPE_TIMESTAMP.equals(
        schema.getUnprocessedProperties().getOrDefault(FLINK_TYPE_PROP, null))) {
      final int precision = getTimestampPrecision(schema);
      return Schema.createTimestamp(precision).setNullable(isNullable);
    }
    return Schema.create(Schema.Type.BIGINT).setNullable(isNullable);
  }

  @SuppressWarnings("unchecked")
  private static int getTimestampPrecision(org.everit.json.schema.Schema schema) {
    Integer precision = intProp(schema, FLINK_PRECISION);
    return precision != null ? precision : 3;
  }

  private static Schema convertStringSchema(StringSchema schema, boolean isNullable) {
    String type = stringProp(schema, CONNECT_TYPE_PROP);
    if (CONNECT_TYPE_BYTES.equals(type)) {
      final Integer minLength = intProp(schema, FLINK_MIN_LENGTH);
      final Integer maxLength = intProp(schema, FLINK_MAX_LENGTH);
      if (minLength != null && Objects.equals(minLength, maxLength)) {
        return Schema.createBinary(maxLength).setNullable(isNullable);
      } else if (maxLength != null) {
        return Schema.createVarbinary(maxLength).setNullable(isNullable);
      } else {
        return Schema.createBytes().setNullable(isNullable);
      }
    } else {
      final Integer minLength = schema.getMinLength();
      final Integer maxLength = schema.getMaxLength();
      if (minLength != null && Objects.equals(minLength, maxLength)) {
        return Schema.createChar(maxLength).setNullable(isNullable);
      } else if (maxLength != null) {
        return Schema.createVarchar(maxLength).setNullable(isNullable);
      } else {
        return Schema.createString().setNullable(isNullable);
      }
    }
  }

  /**
   * Each non-null branch's name, in order: its hint's; in V2, its tag's, where the union is tagged
   * and the names so come out distinct, else its title; else its position. V1 is the
   * Flink-byte-compat edition, which always synthesizes {@code connect_union_field_<index>} (old
   * Flink converter ignored titles); a title or tag under V1 would rename union RowType fields.
   */
  private static List<String> branchNames(List<org.everit.json.schema.Schema> branches,
      List<Map<String, Object>> unionMeta, ToLogicalContext<String> ctx) {
    List<String> tags = ctx.isV1() ? null : tags(branches);
    if (tags != null) {
      List<String> tagged = branchNames(branches, unionMeta, ctx, tags);
      if (new HashSet<>(tagged).size() == tagged.size()) {
        return tagged;
      }
    }
    return branchNames(branches, unionMeta, ctx, null);
  }

  private static List<String> branchNames(List<org.everit.json.schema.Schema> branches,
      List<Map<String, Object>> unionMeta, ToLogicalContext<String> ctx, List<String> tags) {
    List<String> names = new ArrayList<>(branches.size());
    for (int index = 0; index < branches.size(); index++) {
      Map<String, Object> hint = unionMeta != null && index < unionMeta.size()
          ? unionMeta.get(index) : null;
      if (hint != null && hint.get("name") != null) {
        names.add((String) hint.get("name"));
      } else if (tags != null) {
        names.add(tags.get(index));
      } else if (!ctx.isV1() && branches.get(index).getTitle() != null) {
        names.add(branches.get(index).getTitle());
      } else {
        names.add(GENERALIZED_TYPE_UNION_PREFIX + index);
      }
    }
    return names;
  }

  /**
   * A tagged union's tags, in branch order: every branch has exactly one top-level property
   * permitting one non-null value, a one-value enum or a const, all under one key, each value a
   * distinct string. Null for any other union.
   */
  private static List<String> tags(List<org.everit.json.schema.Schema> branches) {
    String key = null;
    List<String> tags = new ArrayList<>(branches.size());
    for (org.everit.json.schema.Schema branch : branches) {
      Entry<String, Object> tag = tagOf(branch);
      if (tag == null || !(tag.getValue() instanceof String) || tags.contains(tag.getValue())) {
        return null;
      }
      if (key != null && !key.equals(tag.getKey())) {
        return null;
      }
      key = tag.getKey();
      tags.add((String) tag.getValue());
    }
    return tags;
  }

  // A branch's one top-level property permitting a single non-null value; null if none or several.
  private static Entry<String, Object> tagOf(org.everit.json.schema.Schema branch) {
    org.everit.json.schema.Schema object = unwrap(branch);
    if (!(object instanceof ObjectSchema)) {
      return null;
    }
    Entry<String, Object> tag = null;
    for (Entry<String, org.everit.json.schema.Schema> property
        : ((ObjectSchema) object).getPropertySchemas().entrySet()) {
      Object value = singleValue(unwrap(property.getValue()));
      if (value != null) {
        if (tag != null) {
          return null;
        }
        tag = new AbstractMap.SimpleImmutableEntry<>(property.getKey(), value);
      }
    }
    return tag;
  }

  // The schema a reference or an allOf stands for, as the conversion reads it; null if it has none.
  private static org.everit.json.schema.Schema unwrap(org.everit.json.schema.Schema schema) {
    Set<org.everit.json.schema.Schema> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    org.everit.json.schema.Schema current = schema;
    while (current != null && seen.add(current)) {
      if (current instanceof ReferenceSchema) {
        current = ((ReferenceSchema) current).getReferredSchema();
      } else if (current instanceof CombinedSchema
          && ((CombinedSchema) current).getCriterion() == CombinedSchema.ALL_CRITERION) {
        try {
          current = CombinedSchemaUtils.simplifyAllOfSchema((CombinedSchema) current);
        } catch (ValidationException e) {
          return null;
        }
      } else {
        return current;
      }
    }
    return null;
  }

  /**
   * A union branch's title, or, where it has none, that of the definition it refers to; none for
   * a title marking a Connect type, which names no branch.
   */
  private static String branchTitle(org.everit.json.schema.Schema branch) {
    Set<org.everit.json.schema.Schema> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    org.everit.json.schema.Schema current = branch;
    while (current != null && seen.add(current)) {
      String title = current.getTitle();
      if (title != null) {
        return title.startsWith(CONNECT_DATA_PREFIX) ? null : title;
      }
      current = current instanceof ReferenceSchema
          ? ((ReferenceSchema) current).getReferredSchema() : null;
    }
    return null;
  }

  // The one non-null value an enum or const permits, or a nullable one, as a oneOf or anyOf of it
  // and null, converts to a one-value enum; null for anything else.
  private static Object singleValue(org.everit.json.schema.Schema schema) {
    if (schema instanceof CombinedSchema
        && ((CombinedSchema) schema).getCriterion() != CombinedSchema.ALL_CRITERION) {
      List<org.everit.json.schema.Schema> nonNull = ((CombinedSchema) schema).getSubschemas()
          .stream().filter(subschema -> !(resolveReference(subschema) instanceof NullSchema))
          .collect(Collectors.toList());
      return nonNull.size() == 1 ? singleValue(unwrap(nonNull.get(0))) : null;
    }
    List<?> values = schema instanceof EnumSchema
        ? ((EnumSchema) schema).getPossibleValuesAsList()
        : schema instanceof ConstSchema
            ? Collections.singletonList(((ConstSchema) schema).getPermittedValue())
            : null;
    if (values == null) {
      return null;
    }
    List<Object> nonNull = values.stream()
        .filter(value -> !JSONObject.NULL.equals(value))
        .collect(Collectors.toList());
    return nonNull.size() == 1 ? nonNull.get(0) : null;
  }

  private static Schema convertCombinedSchema(
      CombinedSchema combinedSchema, boolean isNullable, ToLogicalContext<String> ctx,
      final List<Integer> indexPath) {
    CombinedSchema.ValidationCriterion criterion = combinedSchema.getCriterion();
    if (criterion == CombinedSchema.ALL_CRITERION) {
      return convertWithCycleDetection(
          CombinedSchemaUtils.simplifyAllOfSchema(combinedSchema), isNullable,
          ctx, indexPath);
    } else if (criterion != CombinedSchema.ONE_CRITERION
        && criterion != CombinedSchema.ANY_CRITERION) {
      throw new ValidationException("Unsupported criterion " + criterion);
    }

    // Singleton-collapse: a oneOf/anyOf with one non-null member (this branch is
    // reached for both ONE_CRITERION and ANY_CRITERION; allOf is handled above).
    //  - [null, T] is always collapsed to nullable T — the null member conveys
    //    nullability, not a branch.
    //  - A bare [T] (no null member) is collapsed only in V2 (canonical,
    //    semantically equivalent to T). In V1 it is kept as a 1-branch union so
    //    the Flink projection reproduces old Flink's union-wrapper RowType (old
    //    Flink's JSON converter wrapped a bare singleton oneOf/anyOf rather than
    //    collapsing it).
    List<org.everit.json.schema.Schema> nonNullSubschemas = new ArrayList<>();
    boolean hasNullMember = false;
    for (org.everit.json.schema.Schema subSchema : combinedSchema.getSubschemas()) {
      // A null member behind a $ref is a null member all the same.
      if (resolveReference(subSchema) instanceof NullSchema) {
        hasNullMember = true;
      } else {
        nonNullSubschemas.add(subSchema);
      }
    }
    if (nonNullSubschemas.size() == 1 && (hasNullMember || !ctx.isV1())) {
      return convertWithCycleDetection(
          nonNullSubschemas.get(0), isNullable || hasNullMember, ctx, indexPath);
    }

    // Proper union: oneOf/anyOf with multiple non-null types
    List<Map<String, Object>> unionMeta = hints(combinedSchema, "confluent:union");
    List<String> branchNames = branchNames(nonNullSubschemas, unionMeta, ctx);
    int index = 0;
    boolean isNullableUnion = isNullable;
    final List<UnionBranch> branches = new ArrayList<>();

    for (org.everit.json.schema.Schema subSchema : combinedSchema.getSubschemas()) {
      if (resolveReference(subSchema) instanceof NullSchema) {
        isNullableUnion = true;
      } else {
        Map<String, Object> hint = unionMeta != null && index < unionMeta.size()
            ? unionMeta.get(index) : null;
        String branchName = branchNames.get(index);
        String branchDoc = hint != null ? (String) hint.get("doc") : null;
        @SuppressWarnings("unchecked")
        Map<String, Object> branchParams = hint != null
            ? (Map<String, Object>) hint.get("params") : null;
        // Drop any stray format-native key so a foreign protobuf.field.number cannot leak in
        // through confluent:union; JSON owns no format-native concept.
        if (branchParams != null) {
          branchParams = Schema.stripFormatNativeParams(branchParams);
        }
        Schema branchType = convertWithCycleDetection(
            subSchema, true, ctx, appendToList(indexPath, index));
        // A document has no step for a union branch.
        branches.add(new UnionBranch(branchName, branchType, branchDoc, branchParams)
            .setNativeNames(Collections.emptyList())
            .setNativeTitle(branchTitle(subSchema)));
        index++;
      }
    }
    return Schema.createUnion(branches).setNullable(isNullableUnion);
  }

  private static Schema convertArraySchema(
      ArraySchema arraySchema, boolean isNullable, ToLogicalContext<String> ctx,
      final List<Integer> indexPath) {
    org.everit.json.schema.Schema allItemSchema = arraySchema.getAllItemSchema();
    if (allItemSchema == null) {
      if (arraySchema.getItemSchemas() != null) {
        throw new ValidationException(
            "JSON tuples (i.e. arrays that contain items of different types) are not supported");
      }
      throw new ValidationException("Array schema did not specify the items type");
    }
    String type = stringProp(arraySchema, CONNECT_TYPE_PROP);
    if (CONNECT_TYPE_MAP.equals(type) && allItemSchema instanceof ObjectSchema) {
      ObjectSchema objectSchema = (ObjectSchema) allItemSchema;
      if (!objectSchema.getPropertySchemas().containsKey(KEY_FIELD)
          || !objectSchema.getPropertySchemas().containsKey(VALUE_FIELD)) {
        throw new ValidationException(
            "A map (connect.type: map) array's items must declare key and value");
      }
      final boolean isMultiset = Objects.equals(
          FLINK_TYPE_MULTISET,
          arraySchema.getUnprocessedProperties().get(FLINK_TYPE_PROP));
      // MAP: key at appendToList(indexPath, 0), value at appendToList(indexPath, 1).
      final Schema keyType = convertWithCycleDetection(
          objectSchema.getPropertySchemas().get(KEY_FIELD), false,
          ctx, appendToList(indexPath, 0));
      final Schema valueType = convertWithCycleDetection(
          objectSchema.getPropertySchemas().get(VALUE_FIELD), false,
          ctx, appendToList(indexPath, 1));
      // Natively an array of entries: an element, then its key or value property.
      return withMapSteps(createMapLikeType(isNullable, keyType, valueType, isMultiset),
          Arrays.asList(null, KEY_FIELD), Arrays.asList(null, VALUE_FIELD));
    } else {
      // ARRAY appends [0] for the element type, matching upstream Flink's
      // JSON convention (Avro-style). Proto's ARRAY adds no index, which is
      // why a single LT doc can carry both — the writers each pick the path
      // shape their own consumers expect.
      return Schema.createArray(
          convertWithCycleDetection(
              allItemSchema, false, ctx, appendToList(indexPath, 0)))
          .setNullable(isNullable)
          .setElementNativeNames(Collections.singletonList(null));
    }
  }

  private static Schema convertObjectSchema(
      ObjectSchema objectSchema, boolean isNullable, ToLogicalContext<String> ctx,
      final List<Integer> indexPath) {
    String type = stringProp(objectSchema, CONNECT_TYPE_PROP);
    if (CONNECT_TYPE_MAP.equals(type)) {
      final boolean isMultiset = Objects.equals(
          FLINK_TYPE_MULTISET,
          objectSchema.getUnprocessedProperties().get(FLINK_TYPE_PROP));
      if (objectSchema.getSchemaOfAdditionalProperties() == null) {
        throw new ValidationException(
            "A map (connect.type: map) must declare its values with additionalProperties");
      }
      // MAP value at appendToList(indexPath, 1); key type read from
      // unprocessedProperties (no schema body to walk for default capture).
      final Schema valueType = convertWithCycleDetection(
          objectSchema.getSchemaOfAdditionalProperties(), false,
          ctx, appendToList(indexPath, 1));
      final Schema keyType = readMapKeyType(objectSchema);
      // An object keyed by string: its keys hold nothing, its values are one unnamed step.
      return withMapSteps(createMapLikeType(isNullable, keyType, valueType, isMultiset),
          Collections.emptyList(), Collections.singletonList(null));
    } else {
      return convertRowType(isNullable, ctx, objectSchema, indexPath);
    }
  }

  /** Records the native steps to a map's key and value, or to a multiset's element (its key). */
  private static Schema withMapSteps(
      Schema mapLike, List<String> keySteps, List<String> valueSteps) {
    return mapLike.getType() == Schema.Type.MULTISET
        ? mapLike.setElementNativeNames(keySteps)
        : mapLike.setKeyNativeNames(keySteps).setValueNativeNames(valueSteps);
  }

  private static Schema createMapLikeType(
      boolean isNullable, Schema keyType, Schema valueType, boolean isMultisetType) {
    if (isMultisetType) {
      if (valueType.getType() != Schema.Type.INT) {
        throw new ValidationException(
            "Unexpected value type for a MULTISET type: " + valueType);
      }
      return Schema.createMultiset(keyType).setNullable(isNullable);
    } else {
      return Schema.createMap(keyType, valueType).setNullable(isNullable);
    }
  }

  private static Schema convertRowType(
      boolean isNullable, ToLogicalContext<String> ctx, ObjectSchema objectSchema,
      final List<Integer> indexPath) {
    Map<String, org.everit.json.schema.Schema> properties = objectSchema.getPropertySchemas();
    final Comparator<Entry<String, org.everit.json.schema.Schema>> indexComparator =
        Comparator.comparing(
            e -> {
              return intProp(e.getValue(), CONNECT_INDEX_PROP);
            },
            Comparator.nullsLast(Comparator.comparing(Function.identity())));
    final List<Entry<String, org.everit.json.schema.Schema>> sortedFields =
        properties.entrySet().stream()
            .sorted(indexComparator.thenComparing(Entry::getKey))
            .collect(Collectors.toList());
    final List<Field> fields = new ArrayList<>(sortedFields.size());
    int fieldPos = 0;
    for (Entry<String, org.everit.json.schema.Schema> property : sortedFields) {
      final String subFieldName = property.getKey();
      final org.everit.json.schema.Schema subSchema = property.getValue();
      final boolean isFieldNullable =
          !objectSchema.getRequiredProperties().contains(subFieldName);
      final int pos = fieldPos++;
      final List<Integer> fieldIndex = appendToList(indexPath, pos);
      ctx.pushFieldPath(subFieldName);
      final Schema fieldType;
      try {
        fieldType = convertWithCycleDetection(subSchema, isFieldNullable, ctx, fieldIndex);
      } finally {
        ctx.popFieldPath();
      }
      final Object defaultValue = captureDefaultValue(ctx, subSchema, fieldType, fieldIndex);
      final boolean hasDefault = defaultValue != null;
      final List<String> fieldTags = readFieldTags(subSchema);
      final Map<String, Object> fieldParams = readFieldParams(subSchema);
      final List<io.confluent.kafka.schemaregistry.type.logical.Rule> fieldRules =
          readRules(subSchema);
      fields.add(new Field(subFieldName, fieldType, pos,
          defaultValue, hasDefault, subSchema.getDescription(),
          fieldTags, fieldParams, fieldRules)
          .setNativeNames(Collections.singletonList(subFieldName)));
    }
    Schema structSchema = Schema.createStruct(fields).setNullable(isNullable);
    structSchema.setDoc(objectSchema.getDescription());
    readSchemaTags(objectSchema, structSchema);
    readSchemaParams(objectSchema, structSchema);
    readSchemaRules(objectSchema, structSchema);
    return structSchema;
  }

  /** A metadata property as a string, or null; any other value is rejected by name. */
  private static String stringProp(org.everit.json.schema.Schema schema, String name) {
    Object value = schema.getUnprocessedProperties().get(name);
    if (value == null || value instanceof String) {
      return (String) value;
    }
    throw new ValidationException(name + " must be a string: " + value);
  }

  /** A metadata property as an integer, or null; any other value is rejected by name. */
  private static Integer intProp(org.everit.json.schema.Schema schema, String name) {
    Object value = schema.getUnprocessedProperties().get(name);
    if (value == null || value instanceof Integer) {
      return (Integer) value;
    }
    throw new ValidationException(name + " must be an integer: " + value);
  }

  private static int decimalParameter(Map<?, ?> parameters, String name, int otherwise) {
    Object value = parameters.get(name);
    if (value == null) {
      return otherwise;
    }
    if (value instanceof String) {
      try {
        return Integer.parseInt((String) value);
      } catch (NumberFormatException e) {
        // Rejected below, with any other shape.
      }
    }
    throw new ValidationException(CONNECT_PARAMETERS + "." + name
        + " must be an integer as a string: " + value);
  }

  /**
   * A {@code confluent:union} or {@code confluent:enum} hint, one object per member with a string
   * name and doc and an object of params; any other shape is rejected by name.
   */
  @SuppressWarnings("unchecked")
  private static List<Map<String, Object>> hints(org.everit.json.schema.Schema schema,
      String name) {
    Object value = schema.getUnprocessedProperties().get(name);
    if (value == null) {
      return null;
    }
    boolean valid = value instanceof List;
    for (Object member : valid ? (List<?>) value : Collections.emptyList()) {
      valid &= member instanceof Map && isHint((Map<?, ?>) member);
    }
    if (!valid) {
      throw new ValidationException(name + " must be a list of member objects: " + value);
    }
    return (List<Map<String, Object>>) value;
  }

  private static boolean isHint(Map<?, ?> member) {
    Object params = member.get("params");
    return isStringOrAbsent(member.get("name")) && isStringOrAbsent(member.get("doc"))
        && (params == null || params instanceof Map);
  }

  private static boolean isStringOrAbsent(Object value) {
    return value == null || value instanceof String;
  }

  private static Schema readMapKeyType(ObjectSchema objectSchema) {
    Map<String, Object> unprocessed = objectSchema.getUnprocessedProperties();
    Object keyLength = unprocessed.get(CommonConstants.LOGICAL_KEY_LENGTH_PROP);
    if (keyLength instanceof Integer) {
      String keyTypeName = stringProp(objectSchema, CommonConstants.LOGICAL_KEY_TYPE_PROP);
      if ("CHAR".equals(keyTypeName)) {
        return Schema.createChar((int) keyLength).setNullable(false);
      }
      return Schema.createVarchar((int) keyLength).setNullable(false);
    }
    return Schema.createString().setNullable(false);
  }

  @SuppressWarnings("unchecked")
  private static List<String> readFieldTags(org.everit.json.schema.Schema jsonSchema) {
    Object tags = jsonSchema.getUnprocessedProperties().get("confluent:tags");
    if (tags instanceof List) {
      List<String> tagList = new ArrayList<>();
      for (Object tag : (List<?>) tags) {
        tagList.add(tag.toString());
      }
      return tagList;
    }
    return null;
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> readFieldParams(org.everit.json.schema.Schema jsonSchema) {
    Object params = jsonSchema.getUnprocessedProperties().get("confluent:params");
    if (params instanceof Map) {
      Map<String, Object> userParams = (Map<String, Object>) params;
      if (userParams.isEmpty()) {
        return null;
      }
      // JSON owns no format-native concept and has no native slot for one, so any avro./protobuf.
      // key here is a stray in a generic container and is dropped (see Schema#isFormatNativeParam).
      Map<String, Object> stripped =
          Schema.stripFormatNativeParams(new LinkedHashMap<>(userParams));
      return stripped.isEmpty() ? null : stripped;
    }
    return null;
  }

  @SuppressWarnings("unchecked")
  private static void readSchemaTags(org.everit.json.schema.Schema jsonSchema, Schema schema) {
    Object tags = jsonSchema.getUnprocessedProperties().get("confluent:tags");
    if (tags instanceof List) {
      List<String> tagList = new ArrayList<>();
      for (Object tag : (List<?>) tags) {
        tagList.add(tag.toString());
      }
      schema.setTags(tagList);
    }
  }

  @SuppressWarnings("unchecked")
  private static void readSchemaParams(org.everit.json.schema.Schema jsonSchema, Schema schema) {
    Object params = jsonSchema.getUnprocessedProperties().get("confluent:params");
    if (params instanceof Map) {
      // JSON owns no named-type native slot, so a format-native key here was smuggled in.
      Map<String, Object> userParams =
          Schema.stripFormatNativeParams((Map<String, Object>) params);
      if (!userParams.isEmpty()) {
        schema.setParams(new LinkedHashMap<>(userParams));
      }
    }
  }

  /**
   * Read CHECK rules from a {@code confluent:rules} array property in the
   * JSON Schema's unprocessedProperties. Returns null when absent so the
   * Field constructor's default-empty applies.
   */
  @SuppressWarnings("unchecked")
  private static List<io.confluent.kafka.schemaregistry.type.logical.Rule> readRules(
      org.everit.json.schema.Schema jsonSchema) {
    Object value = jsonSchema.getUnprocessedProperties().get("confluent:rules");
    if (!(value instanceof List)) {
      return null;
    }
    List<io.confluent.kafka.schemaregistry.type.logical.Rule> out = new ArrayList<>();
    for (Object item : (List<?>) value) {
      if (!(item instanceof Map)) {
        continue;
      }
      Map<String, Object> obj = (Map<String, Object>) item;
      Object expr = obj.get("expr");
      Object sql = obj.get("sql");
      // Skip rules with null OR empty expr/sql. Empty strings round-trip
      // into nonsensical `CHECK ()` DDL. Matches the proto/Avro readers'
      // policy.
      if (expr == null || sql == null) {
        continue;
      }
      String exprStr = expr.toString();
      String sqlStr = sql.toString();
      if (exprStr.isEmpty() || sqlStr.isEmpty()) {
        continue;
      }
      out.add(new io.confluent.kafka.schemaregistry.type.logical.Rule(
          nullIfEmpty(obj.get("name")),
          nullIfEmpty(obj.get("doc")),
          exprStr,
          sqlStr));
    }
    return out.isEmpty() ? null : out;
  }

  private static String nullIfEmpty(Object o) {
    if (!(o instanceof String)) {
      return null;
    }
    String s = (String) o;
    return s.isEmpty() ? null : s;
  }

  private static void readSchemaRules(
      org.everit.json.schema.Schema jsonSchema, Schema schema) {
    List<io.confluent.kafka.schemaregistry.type.logical.Rule> rules = readRules(jsonSchema);
    if (rules != null) {
      schema.setRules(rules);
    }
  }
}
