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

package io.confluent.kafka.schemaregistry.type.logical;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

public abstract class Schema {

  public static final int NO_PARAM = -1;

  public static final int MAX_LENGTH = Integer.MAX_VALUE;
  public static final int DEFAULT_LENGTH = 1;
  public static final int DEFAULT_DECIMAL_PRECISION = 10;
  public static final int DEFAULT_DECIMAL_SCALE = 0;
  public static final int DEFAULT_TIME_PRECISION = 0;
  public static final int DEFAULT_TIMESTAMP_PRECISION = 6;

  /**
   * Reserved {@code params} key carrying a field's Protobuf field number, populated by the
   * Protobuf reader from {@code FieldDescriptor.getNumber()}. Read via
   * {@link Field#getFieldNumber()}. Part of the {@code protobuf.} format-native reserved namespace:
   * it mirrors a Protobuf-native slot (the field number) that the LT type system has no home for,
   * so it is emitted through that native slot and stripped from any generic param container. See
   * {@link #isFormatNativeParam(String)}.
   */
  public static final String PROTOBUF_FIELD_NUMBER = "protobuf.field.number";

  /**
   * Reserved {@code params} key carrying an enum value's Protobuf number, populated by the
   * Protobuf reader from {@code EnumValueDescriptor.getNumber()}. Read via
   * {@link EnumValue#getEnumNumber()}. Format-native on the same terms as
   * {@link #PROTOBUF_FIELD_NUMBER}. Unlike a field number it may be negative and may repeat
   * (Protobuf's {@code allow_alias}).
   */
  public static final String PROTOBUF_ENUM_NUMBER = "protobuf.enum.number";

  /**
   * Reserved {@code params} key carrying a field's Avro aliases (its previous names) as a
   * comma-delimited string, populated by the Avro reader from {@code Schema.Field.aliases()}.
   * Read via {@link Field#getAliases()}. Avro field names cannot contain commas, so the delimiter
   * is unambiguous. Part of the {@code avro.} format-native reserved namespace: it mirrors an
   * Avro-native slot (aliases) that the LT type system has no home for, so it is emitted through
   * that native slot and stripped from any generic param container. See
   * {@link #isFormatNativeParam(String)}.
   */
  public static final String AVRO_ALIASES = "avro.aliases";

  /**
   * Reserved {@code params} key on a field or union branch: the base the Avro writer names the
   * record, enum, fixed and map entry types under it from ({@code <base>}, {@code <base>_<field>},
   * {@code <base>_Entry}, {@code <base>_<branch>}), when that is not {@code <record>_<field>}.
   * Pinned before a rename, it keeps those names. Format-native on the same terms as
   * {@link #AVRO_ALIASES}.
   */
  public static final String AVRO_NAME = "avro.name";

  /**
   * Reserved {@code params} key on a field: its map entry record's Avro name, when that is not
   * {@code <base>_Entry} (see {@link #AVRO_NAME}), as a Connect map's entry. Format-native.
   */
  public static final String AVRO_ENTRY_NAME = "avro.entry.name";

  /**
   * Reserved {@code params} key on a field: its map key type's Avro name, when that is not
   * {@code <base>_key} (see {@link #AVRO_NAME}). Format-native.
   */
  public static final String AVRO_KEY_NAME = "avro.key.name";

  /**
   * Reserved {@code params} key on a field: its map value type's Avro name, when that is not
   * {@code <base>_value} (see {@link #AVRO_NAME}). Format-native.
   */
  public static final String AVRO_VALUE_NAME = "avro.value.name";

  /**
   * Reserved {@code params} key on a field or union branch: the exact name of the message or enum
   * the Protobuf writer generates for it in its message, when that is not derived from the field's
   * name ({@code <Field>Row}, {@code <Field>Entry}, ...). Format-native on the same terms as
   * {@link #PROTOBUF_FIELD_NUMBER}.
   */
  public static final String PROTOBUF_NAME = "protobuf.name";

  /**
   * Reserved {@code params} key on a union branch: the exact name of the field the Protobuf
   * writer gives the branch's member in its message, when it is to be kept whatever the other
   * fields are named. Without it a member is named for its branch, or after its union too when
   * a field before it has that name. Format-native on the same terms as
   * {@link #PROTOBUF_FIELD_NUMBER}.
   */
  public static final String PROTOBUF_FIELD_NAME = "protobuf.field.name";

  /**
   * True if {@code key} names what a writer generates: a type, as {@link #AVRO_NAME} and its
   * exceptions and {@link #PROTOBUF_NAME}, or a union member's field,
   * {@link #PROTOBUF_FIELD_NAME}.
   */
  public static boolean isTypeNameParam(String key) {
    return TYPE_NAME_PARAMS.contains(key);
  }

  private static final java.util.Set<String> TYPE_NAME_PARAMS = Collections
      .unmodifiableSet(new java.util.HashSet<>(Arrays.asList(
          AVRO_NAME, AVRO_ENTRY_NAME, AVRO_KEY_NAME, AVRO_VALUE_NAME, PROTOBUF_NAME,
          PROTOBUF_FIELD_NAME)));

  /**
   * True if {@code key} belongs to a format-native reserved param namespace ({@code avro.} or
   * {@code protobuf.}). Such params are authoritative only through their owning format's native
   * slot (Avro aliases, Protobuf field number); in every generic param container
   * ({@code confluent:params}, Protobuf {@code field_meta.params}) they are stripped on write and
   * ignored on read. They enter and leave the LT param map only via the owning format's native
   * slot or via a DDL {@code WITH} clause. This is distinct from the {@code logical.} /
   * {@code connect.} / {@code flink.} namespaces, whose values are absorbed into the LT
   * type/structure and never persist as LT params.
   */
  public static boolean isFormatNativeParam(String key) {
    return key.startsWith("avro.") || key.startsWith("protobuf.");
  }

  /**
   * Return {@code params} with every {@linkplain #isFormatNativeParam format-native} key removed,
   * or the same map unchanged when it contains none. Used by the format writers/readers to keep
   * their generic param containers ({@code confluent:params}, Protobuf {@code field_meta.params})
   * free of keys that are authoritative only through a native slot.
   */
  public static Map<String, Object> stripFormatNativeParams(Map<String, Object> params) {
    boolean any = false;
    for (String key : params.keySet()) {
      if (isFormatNativeParam(key)) {
        any = true;
        break;
      }
    }
    if (!any) {
      return params;
    }
    Map<String, Object> copy = new LinkedHashMap<>(params);
    copy.keySet().removeIf(Schema::isFormatNativeParam);
    return copy;
  }

  /**
   * Parse the {@link #PROTOBUF_FIELD_NUMBER} param from {@code params}, or {@code null} if absent.
   * Throws a {@link ValidationException} (not a raw {@code NumberFormatException}) on a non-numeric
   * value, since this param is user-settable through a DDL {@code WITH} clause. {@code ownerName}
   * names the field or branch for the error message.
   */
  static Integer parseFieldNumber(Map<String, Object> params, String ownerName) {
    Object v = params.get(PROTOBUF_FIELD_NUMBER);
    if (v == null) {
      return null;
    }
    try {
      return Integer.valueOf(v.toString());
    } catch (NumberFormatException e) {
      throw new ValidationException("'" + ownerName + "' has a non-numeric "
          + PROTOBUF_FIELD_NUMBER + " param: '" + v + "'");
    }
  }

  /**
   * Parse the comma-delimited {@link #AVRO_ALIASES} param, or an empty list if absent. Shared by
   * {@link Field#getAliases()} and {@link Schema#getAliases()}.
   */
  static List<String> parseAliases(Map<String, Object> params) {
    Object v = params.get(AVRO_ALIASES);
    if (v == null) {
      return Collections.emptyList();
    }
    String s = v.toString();
    if (s.isEmpty()) {
      return Collections.emptyList();
    }
    // Each name as written around the commas: no space is part of an Avro name.
    return Collections.unmodifiableList(Arrays.stream(s.split(",")).map(String::trim)
        .filter(a -> !a.isEmpty()).collect(Collectors.toList()));
  }

  /**
   * Parse the {@link #PROTOBUF_ENUM_NUMBER} param from {@code params}, or {@code null} if absent.
   * Throws a {@link ValidationException} (not a raw {@code NumberFormatException}) on a non-numeric
   * value, since this param is user-settable through a DDL {@code WITH} clause. {@code ownerName}
   * names the enum symbol for the error message.
   */
  static Integer parseEnumNumber(Map<String, Object> params, String ownerName) {
    Object v = params.get(PROTOBUF_ENUM_NUMBER);
    if (v == null) {
      return null;
    }
    try {
      return Integer.valueOf(v.toString());
    } catch (NumberFormatException e) {
      throw new ValidationException("'" + ownerName + "' has a non-numeric "
          + PROTOBUF_ENUM_NUMBER + " param: '" + v + "'");
    }
  }

  public enum Type {
    STRUCT, ENUM, UNION, MAP, ARRAY, MULTISET,
    BOOLEAN,
    TINYINT, SMALLINT, INT, BIGINT,
    FLOAT, DOUBLE,
    DECIMAL,
    VARCHAR, CHAR,
    BINARY, VARBINARY,
    DATE, TIME, TIMESTAMP, TIMESTAMP_LTZ,
    VARIANT,
    NAMED_TYPE_REF
  }

  private final Type type;
  private boolean nullable = true;
  private String doc;
  private List<String> tags = Collections.emptyList();
  private Map<String, Object> params = Collections.emptyMap();
  private List<Rule> rules = Collections.emptyList();
  // Native steps recorded by the converter that built this node; never part of equality.
  private List<String> nativeEntryNames = Collections.emptyList();
  private List<String> elementNativeNames;
  private List<String> keyNativeNames;
  private List<String> valueNativeNames;

  Schema(Type type) {
    this.type = type;
  }

  public Type getType() {
    return type;
  }

  public boolean isNullable() {
    return nullable;
  }

  public Schema setNullable(boolean nullable) {
    this.nullable = nullable;
    return this;
  }

  public String getDoc() {
    return doc;
  }

  public Schema setDoc(String doc) {
    this.doc = doc;
    return this;
  }

  public List<String> getTags() {
    return tags;
  }

  public Schema setTags(List<String> tags) {
    this.tags = tags != null
        ? Collections.unmodifiableList(new ArrayList<>(tags))
        : Collections.emptyList();
    return this;
  }

  public Map<String, Object> getParams() {
    return params;
  }

  /**
   * This named type's Avro aliases (its previous names), or an empty list when
   * {@link #AVRO_ALIASES} is unset. Values stored by the Avro reader are always fullnames, since
   * Avro resolves relative aliases at parse time; the param is also settable through a DDL
   * {@code WITH} clause or {@link #setParams}, and those values are returned as written. Avro
   * {@code fixed} is out of scope: it converts to an unnamed type with no home for them.
   */
  public List<String> getAliases() {
    return parseAliases(params);
  }

  public Schema setParams(Map<String, Object> params) {
    this.params = params != null
        ? Collections.unmodifiableMap(new LinkedHashMap<>(params))
        : Collections.emptyMap();
    return this;
  }

  /**
   * Validation rules attached to this schema. For struct types this carries
   * table-level CHECK constraints (constraints that may reference any field).
   * Empty for non-struct schemas in the typical case.
   */
  public List<Rule> getRules() {
    return rules;
  }

  public Schema setRules(List<Rule> rules) {
    if (rules != null && !rules.isEmpty() && type != Type.STRUCT) {
      throw new ValidationException(
          "Rules are only supported on STRUCT (table-level CHECK); "
              + "for column-level CHECK attach the rule to Schema.Field. "
              + "Got non-empty rules on " + type);
    }
    this.rules = rules != null
        ? Collections.unmodifiableList(new ArrayList<>(rules))
        : Collections.emptyList();
    return this;
  }

  /**
   * The native steps from the edge holding this node into its content, recorded by the converter
   * where the logical type hides a native level: an Avro collapsed nullable union's branch, a
   * Protobuf wrapper's {@code value}. Empty for most nodes. A {@code null} step is an unnamed one.
   */
  public List<String> getNativeEntryNames() {
    return nativeEntryNames;
  }

  public Schema setNativeEntryNames(List<String> names) {
    this.nativeEntryNames = Collections.unmodifiableList(new ArrayList<>(names));
    return this;
  }

  /**
   * The native steps from this ARRAY or MULTISET to its element, or {@code null} if the converter
   * recorded none.
   */
  public List<String> getElementNativeNames() {
    return elementNativeNames;
  }

  public Schema setElementNativeNames(List<String> names) {
    this.elementNativeNames = Collections.unmodifiableList(new ArrayList<>(names));
    return this;
  }

  /**
   * The native steps from this MAP to its key, or {@code null} if none were recorded.
   */
  public List<String> getKeyNativeNames() {
    return keyNativeNames;
  }

  public Schema setKeyNativeNames(List<String> names) {
    this.keyNativeNames = Collections.unmodifiableList(new ArrayList<>(names));
    return this;
  }

  /**
   * The native steps from this MAP to its value, or {@code null} if none were recorded.
   */
  public List<String> getValueNativeNames() {
    return valueNativeNames;
  }

  public Schema setValueNativeNames(List<String> names) {
    this.valueNativeNames = Collections.unmodifiableList(new ArrayList<>(names));
    return this;
  }

  // --- complex type accessors ---

  public List<Field> getFields() {
    throw new UnsupportedOperationException("Not a struct: " + this);
  }

  public Field getField(String name) {
    throw new UnsupportedOperationException("Not a struct: " + this);
  }

  public List<EnumValue> getEnumValues() {
    throw new UnsupportedOperationException("Not an enum: " + this);
  }

  public List<UnionBranch> getBranches() {
    throw new UnsupportedOperationException("Not a union: " + this);
  }

  public Schema getElementType() {
    throw new UnsupportedOperationException("Not an array or multiset: " + this);
  }

  public Schema getKeyType() {
    throw new UnsupportedOperationException("Not a map: " + this);
  }

  public Schema getValueType() {
    throw new UnsupportedOperationException("Not a map: " + this);
  }

  // --- parameterized type accessors ---

  public int getPrecision() {
    throw new UnsupportedOperationException("Not a parameterized type: " + this);
  }

  public int getScale() {
    throw new UnsupportedOperationException("Not a decimal type: " + this);
  }

  public int getLength() {
    throw new UnsupportedOperationException("Not a length-parameterized type: " + this);
  }

  // --- named type ref ---

  public String getQualifiedName() {
    throw new UnsupportedOperationException("Not a named type reference: " + this);
  }

  // --- toDdl ---

  public abstract String toDdl();

  protected String withNullableSuffix(String ddl) {
    return nullable ? ddl : ddl + " NOT NULL";
  }

  // --- static factory methods ---

  public static Schema create(Type type) {
    switch (type) {
      case BOOLEAN:
        return new BooleanSchema();
      case TINYINT:
        return new TinyintSchema();
      case SMALLINT:
        return new SmallintSchema();
      case INT:
        return new IntSchema();
      case BIGINT:
        return new BigintSchema();
      case FLOAT:
        return new FloatSchema();
      case DOUBLE:
        return new DoubleSchema();
      case DATE:
        return new DateSchema();
      case VARIANT:
        return new VariantSchema();
      default:
        throw new ValidationException(
            "Cannot create type without parameters: " + type);
    }
  }

  public static Schema createDecimal(int precision, int scale) {
    // An omitted precision or scale takes SQL's default, so `DECIMAL(p)` is
    // `DECIMAL(p, 0)` everywhere and no writer emits a scale of -1.
    return new DecimalSchema(
        precision == NO_PARAM ? DEFAULT_DECIMAL_PRECISION : precision,
        scale == NO_PARAM ? DEFAULT_DECIMAL_SCALE : scale);
  }

  /** Creates an unbounded string type (alias for VARCHAR(MAX_LENGTH)). */
  public static Schema createString() {
    return new VarcharSchema(MAX_LENGTH);
  }

  public static Schema createVarchar(int length) {
    return new VarcharSchema(length == NO_PARAM ? DEFAULT_LENGTH : length);
  }

  public static Schema createChar(int length) {
    return new CharSchema(length == NO_PARAM ? DEFAULT_LENGTH : length);
  }

  /** Creates an unbounded bytes type (alias for VARBINARY(MAX_LENGTH)). */
  public static Schema createBytes() {
    return new VarbinarySchema(MAX_LENGTH);
  }

  public static Schema createBinary(int length) {
    return new BinarySchema(length == NO_PARAM ? DEFAULT_LENGTH : length);
  }

  public static Schema createVarbinary(int length) {
    return new VarbinarySchema(length == NO_PARAM ? DEFAULT_LENGTH : length);
  }

  public static Schema createTime(int precision) {
    int p = precision == NO_PARAM ? DEFAULT_TIME_PRECISION : precision;
    validatePrecision("TIME", p);
    return new TimeSchema(p);
  }

  public static Schema createTimestamp(int precision) {
    int p = precision == NO_PARAM ? DEFAULT_TIMESTAMP_PRECISION : precision;
    validatePrecision("TIMESTAMP", p);
    return new TimestampSchema(p);
  }

  public static Schema createTimestampLtz(int precision) {
    int p = precision == NO_PARAM ? DEFAULT_TIMESTAMP_PRECISION : precision;
    validatePrecision("TIMESTAMP_LTZ", p);
    return new TimestampLtzSchema(p);
  }

  private static void validatePrecision(String typeName, int precision) {
    if (precision < 0 || precision > 9) {
      throw new ValidationException(typeName
          + " precision must be in [0, 9], got " + precision);
    }
  }

  public static Schema createStruct(List<Field> fields) {
    return new StructSchema(new ArrayList<>(fields));
  }

  public static Schema createEnum(List<EnumValue> values) {
    return new EnumSchema(new ArrayList<>(values));
  }

  public static Schema createUnion(List<UnionBranch> branches) {
    return new UnionSchema(new ArrayList<>(branches));
  }

  public static Schema createArray(Schema elementType) {
    return new ArraySchema(elementType);
  }

  public static Schema createMultiset(Schema elementType) {
    return new MultisetSchema(elementType);
  }

  public static Schema createMap(Schema keyType, Schema valueType) {
    return new MapSchema(keyType, valueType);
  }

  public static Schema createNamedTypeRef(String qualifiedName) {
    return new NamedTypeRefSchema(qualifiedName);
  }

  // --- equals / hashCode / toString ---

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof Schema)) {
      return false;
    }
    Schema that = (Schema) o;
    return type == that.type
        && nullable == that.nullable
        && Objects.equals(doc, that.doc)
        && tags.equals(that.tags)
        && params.equals(that.params)
        && rules.equals(that.rules);
  }

  @Override
  public int hashCode() {
    return Objects.hash(type, nullable, doc, tags, params, rules);
  }

  @Override
  public String toString() {
    return toDdl();
  }

  // =========================================================================
  // User-name validation
  // =========================================================================

  /**
   * CEL reserved words. A user-supplied name (field, union branch, enum
   * symbol) that matches one would emit unparseable CEL when referenced
   * via dot syntax (e.g. {@code this.null}). The DDL-path visitor rejects
   * these at parse time; wire-format readers tolerate them so existing
   * Avro/JSON/Proto schemas remain readable. The CHECK translator queries
   * {@link #isCelReservedName(String)} and emits index syntax
   * ({@code this["null"]}) instead of dot syntax for such fields.
   */
  private static final java.util.Set<String> CEL_RESERVED = Collections
      .unmodifiableSet(new java.util.HashSet<>(java.util.Arrays.asList(
          "true", "false", "null", "in", "as")));

  /**
   * True if {@code name} matches a CEL reserved word (case-insensitive).
   * The translator uses this to switch between dot-syntax and index-syntax
   * column-ref emit so reserved-name fields still produce valid CEL.
   */
  public static boolean isCelReservedName(String name) {
    return name != null
        && CEL_RESERVED.contains(name.toLowerCase(java.util.Locale.ROOT));
  }

  /**
   * The keywords of {@code LogicalTypes.g4} that need backticks as a name in DDL: every one
   * but those of its {@code nonReservedKeyword} rule, which the grammar takes unquoted.
   */
  private static final java.util.Set<String> SQL_KEYWORDS_NEEDING_QUOTING =
      Collections.unmodifiableSet(new java.util.HashSet<>(java.util.Arrays.asList(
          "AND", "ARRAY", "AS", "BETWEEN", "BIGINT", "BINARY", "BOOLEAN", "BOTH",
          "BYTES", "CASE", "CAST", "CHARACTER", "CHAR", "CHECK", "COMMENT",
          "CONSTRAINT", "CURRENT_TIMESTAMP", "DATE", "DEC", "DECIMAL",
          "DEFAULT", "DOUBLE", "ELSE", "END", "ESCAPE", "EXTRACT",
          "FALSE", "FLOAT", "FOR", "FROM", "IN", "INT", "INTEGER", "IS",
          "LEADING", "LIKE", "LOCAL", "MULTISET", "NOT", "NULL",
          "NUMERIC", "OR", "POSITION", "PRECISION", "REAL", "ROW", "SMALLINT",
          "STRING", "SUBSTRING", "SYMMETRIC", "THEN", "TIME",
          "TIMESTAMP", "TIMESTAMP_LTZ", "TINYINT", "TRAILING", "TRIM", "TRUE", "TRY_VARIANT_GET",
          "UNION", "USING", "VARBINARY", "VARCHAR", "VARIANT_GET", "VARYING", "WHEN", "WITH",
          "WITHOUT")));

  /**
   * Quote {@code name} as a DDL identifier if it would otherwise fail to
   * tokenize as one — i.e. it's empty, contains non-identifier characters,
   * matches a SQL keyword that the grammar doesn't accept as an identifier,
   * or matches a CEL reserved word (so CHECK references emit cleanly).
   * Quoted form: backtick-wrap and double internal backticks.
   *
   * <p>Used by both {@link Schema#toDdl()} and the LT-to-DDL converter so
   * identifier emission is consistent across paths.
   */
  public static String quoteIdentifierIfNeeded(String name) {
    if (name == null) {
      throw new IllegalArgumentException("identifier must not be null");
    }
    if (name.isEmpty()) {
      throw new IllegalArgumentException("identifier must not be empty");
    }
    if (needsQuoting(name)) {
      return "`" + name.replace("`", "``") + "`";
    }
    return name;
  }

  private static boolean needsQuoting(String name) {
    if (name.isEmpty()) {
      return true;
    }
    String upper = name.toUpperCase(java.util.Locale.ROOT);
    if (SQL_KEYWORDS_NEEDING_QUOTING.contains(upper)) {
      return true;
    }
    if (CEL_RESERVED.contains(name.toLowerCase(java.util.Locale.ROOT))) {
      return true;
    }
    char first = name.charAt(0);
    if (!isIdStart(first)) {
      return true;
    }
    for (int i = 1; i < name.length(); i++) {
      if (!isIdPart(name.charAt(i))) {
        return true;
      }
    }
    return false;
  }

  private static boolean isIdStart(char c) {
    boolean isAscii = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
    return isAscii || c == '_';
  }

  private static boolean isIdPart(char c) {
    return isIdStart(c) || (c >= '0' && c <= '9');
  }

  /**
   * Validate a user-supplied identifier (field name, union branch name,
   * enum symbol). Reject empty and whitespace/control chars — both would
   * make any wire-format or DDL emit unparseable. CEL-reserved-word
   * rejection is deferred to the DDL visitor (and the translator escapes
   * such names via index-syntax) so wire-format readers can still ingest
   * existing schemas with names like {@code in} or {@code null}.
   *
   * @param name the candidate name
   * @param role short label for the error message (e.g. "Field", "Union branch")
   * @throws ValidationException if the name is invalid
   */
  static void validateUserName(String name, String role) {
    Objects.requireNonNull(name, "name");
    if (name.isEmpty()) {
      throw new ValidationException(role + " name must not be empty");
    }
    for (int i = 0; i < name.length(); i++) {
      char c = name.charAt(i);
      if (Character.isWhitespace(c) || Character.isISOControl(c)) {
        throw new ValidationException(role + " name must not contain "
            + "whitespace or control characters; got: '" + name + "'");
      }
    }
  }

  // =========================================================================
  // Field
  // =========================================================================

  public static class Field {

    private final String name;
    private final Schema schema;
    private final int position;
    private final Object defaultValue;
    private final boolean hasDefault;

    /**
     * Whether {@link #defaultValue} was <em>derived</em> by a converter from format semantics
     * rather than declared by the schema's author.
     *
     * <p>Protobuf is the only source. A {@code repeated} field cannot encode "absent" distinctly
     * from "empty" and cannot carry a declared default, so an absent one reads as an empty list —
     * and a map as an empty map. That is a fact about the wire format, not a user declaration, but
     * a consumer still needs it: without it, adding a {@code repeated} field looks like adding a
     * NOT NULL column with no value for pre-existing rows.
     *
     * <p><b>Writers must not emit a derived default.</b> Doing so would put a {@code DEFAULT}
     * clause into DDL, or a {@code default} into an Avro or JSON schema, that nobody wrote — and a
     * round trip would then read it back as declared, losing the distinction for good.
     *
     * <p>Consumers deciding whether an added field is readable should <em>not</em> branch on this.
     * A derived default and a declared one make a field equally readable; only emission differs.
     */
    private final boolean derivedDefault;

    private final String doc;
    private final List<String> tags;
    private final Map<String, Object> params;
    private List<Rule> rules;
    // Recorded by the converter; never part of equality.
    private List<String> nativeNames;

    public Field(String name, Schema schema, int position,
                 Object defaultValue, boolean hasDefault, String doc,
                 List<String> tags, Map<String, Object> params,
                 List<Rule> rules) {
      this(name, schema, position, defaultValue, hasDefault, false, doc, tags, params, rules);
    }

    public Field(String name, Schema schema, int position,
                 Object defaultValue, boolean hasDefault, boolean derivedDefault, String doc,
                 List<String> tags, Map<String, Object> params,
                 List<Rule> rules) {
      validateUserName(name, "Field");
      this.name = name;
      this.schema = Objects.requireNonNull(schema, "schema");
      this.position = position;
      this.defaultValue = defaultValue;
      this.hasDefault = hasDefault;
      this.derivedDefault = derivedDefault;
      this.doc = doc;
      this.tags = tags != null
          ? Collections.unmodifiableList(new ArrayList<>(tags))
          : Collections.emptyList();
      this.params = params != null
          ? Collections.unmodifiableMap(new LinkedHashMap<>(params))
          : Collections.emptyMap();
      this.rules = rules != null
          ? Collections.unmodifiableList(new ArrayList<>(rules))
          : Collections.emptyList();
    }

    public Field(String name, Schema schema, int position,
                 Object defaultValue, boolean hasDefault, String doc,
                 List<String> tags, Map<String, Object> params) {
      this(name, schema, position, defaultValue, hasDefault, doc, tags, params, null);
    }

    public Field(String name, Schema schema, int position) {
      this(name, schema, position, null, false, null, null, null, null);
    }

    /**
     * The native steps from the enclosing node to this field — its name, or none for a Protobuf
     * oneof — or {@code null} if the converter recorded none. A {@code null} step is unnamed.
     */
    public List<String> getNativeNames() {
      return nativeNames;
    }

    public Field setNativeNames(List<String> names) {
      this.nativeNames = Collections.unmodifiableList(new ArrayList<>(names));
      return this;
    }

    public String getName() {
      return name;
    }

    public Schema getSchema() {
      return schema;
    }

    public int getPosition() {
      return position;
    }

    public Object getDefaultValue() {
      return defaultValue;
    }

    public boolean hasDefaultValue() {
      return hasDefault;
    }

    /**
     * See {@link #derivedDefault}. Always {@code false} unless a converter set it.
     */
    public boolean hasDerivedDefault() {
      return derivedDefault;
    }

    public String getDoc() {
      return doc;
    }

    public List<String> getTags() {
      return tags;
    }

    public Map<String, Object> getParams() {
      return params;
    }

    /**
     * The field's explicit Protobuf field number, or {@code null} when it is not recorded. The
     * Protobuf reader records {@link Schema#PROTOBUF_FIELD_NUMBER} all-or-nothing per message: it
     * records every field's number when the message's numbering is non-trivial, and records none
     * when the numbers are exactly the sequence the writer reproduces positionally. So {@code null}
     * means "the message was trivially sequential", not "unknown": the number is this field's
     * ordinal (starting at 1) in the writer's regulars-then-oneofs emission order, which the writer
     * re-derives on its own. Do <b>not</b> reconstruct it from {@link #getPosition()} — that is
     * unreliable for a message containing a {@code oneof} (positions are duplicated/out of order),
     * and oneof branches have no position at all. A stable, format-agnostic read point for the
     * rename/identity signal; the value's origin is Protobuf-specific but any {@code Field} can be
     * asked.
     */
    public Integer getFieldNumber() {
      return parseFieldNumber(params, name);
    }

    /**
     * The field's Avro aliases (its previous names), or an empty list when
     * {@link Schema#AVRO_ALIASES} is unset. Populated by the Avro reader, but also settable
     * through a DDL {@code WITH} clause or {@link Schema#setParams}, in which case the values are
     * returned as written. Stored comma-delimited; see {@link Schema#AVRO_ALIASES}.
     */
    public List<String> getAliases() {
      return parseAliases(params);
    }

    /**
     * Validation rules attached to this field — CHECK constraints written at
     * the column level. Each rule's {@code expr} (CEL) must evaluate to true
     * for the field's value to be considered valid.
     */
    public List<Rule> getRules() {
      return rules;
    }

    // A column's CHECKs, which the visitor translates once the root and every named type are
    // built.
    void setRules(List<Rule> rules) {
      this.rules = Collections.unmodifiableList(new ArrayList<>(rules));
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof Field)) {
        return false;
      }
      Field that = (Field) o;
      return position == that.position
          && hasDefault == that.hasDefault
          && derivedDefault == that.derivedDefault
          && Objects.equals(name, that.name)
          && Objects.equals(schema, that.schema)
          && Objects.equals(defaultValue, that.defaultValue)
          && Objects.equals(doc, that.doc)
          && tags.equals(that.tags)
          && params.equals(that.params)
          && rules.equals(that.rules);
    }

    @Override
    public int hashCode() {
      return Objects.hash(name, schema, position, defaultValue, hasDefault,
          derivedDefault, doc, tags, params, rules);
    }

    @Override
    public String toString() {
      return quoteIdentifierIfNeeded(name) + " " + schema.toDdl();
    }
  }

  // =========================================================================
  // EnumValue
  // =========================================================================

  public static class EnumValue {

    private final String symbol;
    private final String doc;
    private final Map<String, Object> params;

    public EnumValue(String symbol, String doc, Map<String, Object> params) {
      validateUserName(symbol, "Enum symbol");
      this.symbol = symbol;
      this.doc = doc;
      this.params = params != null
          ? Collections.unmodifiableMap(new LinkedHashMap<>(params))
          : Collections.emptyMap();
    }

    public EnumValue(String symbol) {
      this(symbol, null, null);
    }

    public String getSymbol() {
      return symbol;
    }

    public String getDoc() {
      return doc;
    }

    public Map<String, Object> getParams() {
      return params;
    }

    /**
     * The symbol's explicit Protobuf number, or {@code null} when unnumbered. The reader records
     * all-or-nothing per enum, so a {@code null} from it means "trivially sequential from 0"
     * rather than "unknown". A hand-authored schema may instead number only some values; the
     * writer then gives each unnumbered one the next number no other value claims.
     */
    public Integer getEnumNumber() {
      return parseEnumNumber(params, symbol);
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof EnumValue)) {
        return false;
      }
      EnumValue that = (EnumValue) o;
      return Objects.equals(symbol, that.symbol)
          && Objects.equals(doc, that.doc)
          && Objects.equals(params, that.params);
    }

    @Override
    public int hashCode() {
      return Objects.hash(symbol, doc, params);
    }

    @Override
    public String toString() {
      return "'" + symbol + "'";
    }
  }

  // =========================================================================
  // UnionBranch
  // =========================================================================

  public static class UnionBranch {

    private final String name;
    private final Schema schema;
    private final String doc;
    private final Map<String, Object> params;
    // Recorded by the converter; never part of equality.
    private List<String> nativeNames;
    private List<String> nativeAliases;
    private String nativeTitle;

    public UnionBranch(String name, Schema schema, String doc,
                       Map<String, Object> params) {
      validateUserName(name, "Union branch");
      this.name = name;
      this.schema = Objects.requireNonNull(schema, "schema");
      this.doc = doc;
      this.params = params != null
          ? Collections.unmodifiableMap(new LinkedHashMap<>(params))
          : Collections.emptyMap();
    }

    public UnionBranch(String name, Schema schema) {
      this(name, schema, null, null);
    }

    /**
     * The native steps from the union to this branch — an Avro branch's type name, a Protobuf
     * oneof member's field name, none for a JSON branch — or {@code null} if none were recorded.
     */
    public List<String> getNativeNames() {
      return nativeNames;
    }

    public UnionBranch setNativeNames(List<String> names) {
      this.nativeNames = Collections.unmodifiableList(new ArrayList<>(names));
      return this;
    }

    /**
     * The native aliases of this branch's type, as full names — an Avro fixed's, which the logical
     * type does not carry — or {@code null} if none were recorded.
     */
    public List<String> getNativeAliases() {
      return nativeAliases;
    }

    public UnionBranch setNativeAliases(List<String> aliases) {
      this.nativeAliases = Collections.unmodifiableList(new ArrayList<>(aliases));
      return this;
    }

    /**
     * The title of this branch's JSON subschema, or of the definition it refers to, which V1 does
     * not name it by; {@code null} if none was recorded.
     */
    public String getNativeTitle() {
      return nativeTitle;
    }

    public UnionBranch setNativeTitle(String title) {
      this.nativeTitle = title;
      return this;
    }

    public String getName() {
      return name;
    }

    public Schema getSchema() {
      return schema;
    }

    public String getDoc() {
      return doc;
    }

    public Map<String, Object> getParams() {
      return params;
    }

    /**
     * The branch's explicit Protobuf field number (a oneof member is a Protobuf field), or
     * {@code null} when not recorded. Populated by the Protobuf reader; see
     * {@link Field#getFieldNumber()} for the recording contract.
     */
    public Integer getFieldNumber() {
      return parseFieldNumber(params, name);
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof UnionBranch)) {
        return false;
      }
      UnionBranch that = (UnionBranch) o;
      return Objects.equals(name, that.name)
          && Objects.equals(schema, that.schema)
          && Objects.equals(doc, that.doc)
          && Objects.equals(params, that.params);
    }

    @Override
    public int hashCode() {
      return Objects.hash(name, schema, doc, params);
    }

    @Override
    public String toString() {
      return quoteIdentifierIfNeeded(name) + " " + schema.toDdl();
    }
  }

  // =========================================================================
  // Complex type schemas
  // =========================================================================

  private static class StructSchema extends Schema {

    private final List<Field> fields;
    private final Map<String, Field> fieldMap;

    StructSchema(List<Field> fields) {
      super(Type.STRUCT);
      // Empty STRUCT is intentionally allowed: real-world proto schemas use
      // `message Empty {}` and the converter must round-trip those. Note
      // that `Schema.toDdl()` would emit `STRUCT()` which the visitor rejects;
      // callers programmatically working with empty structs shouldn't
      // expect a DDL round-trip.
      this.fields = Collections.unmodifiableList(fields);
      this.fieldMap = new LinkedHashMap<>(fields.size() * 2);
      for (Field f : fields) {
        if (fieldMap.put(f.getName(), f) != null) {
          throw new ValidationException("Duplicate field: " + f.getName());
        }
      }
    }

    @Override
    public List<Field> getFields() {
      return fields;
    }

    @Override
    public Field getField(String name) {
      return fieldMap.get(name);
    }

    @Override
    public String toDdl() {
      StringBuilder sb = new StringBuilder("STRUCT(");
      for (int i = 0; i < fields.size(); i++) {
        if (i > 0) {
          sb.append(", ");
        }
        sb.append(fields.get(i));
      }
      sb.append(")");
      return withNullableSuffix(sb.toString());
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof StructSchema)) {
        return false;
      }
      return super.equals(o) && fields.equals(((StructSchema) o).fields);
    }

    @Override
    public int hashCode() {
      return super.hashCode() * 31 + fields.hashCode();
    }
  }

  private static class EnumSchema extends Schema {

    private final List<EnumValue> values;

    EnumSchema(List<EnumValue> values) {
      super(Type.ENUM);
      // Empty ENUM is allowed for symmetry with empty STRUCT (some wire
      // formats may surface degenerate enums); `Schema.toDdl()` would
      // emit `ENUM()` which the visitor rejects, so callers working with
      // empty enums shouldn't expect a DDL round-trip.
      this.values = Collections.unmodifiableList(values);
      java.util.Set<String> seen = new java.util.HashSet<>(values.size() * 2);
      for (EnumValue v : values) {
        if (!seen.add(v.getSymbol())) {
          throw new ValidationException(
              "Duplicate enum symbol: " + v.getSymbol());
        }
      }
    }

    @Override
    public List<EnumValue> getEnumValues() {
      return values;
    }

    @Override
    public String toDdl() {
      StringBuilder sb = new StringBuilder("ENUM(");
      for (int i = 0; i < values.size(); i++) {
        if (i > 0) {
          sb.append(", ");
        }
        sb.append(values.get(i));
      }
      sb.append(")");
      return withNullableSuffix(sb.toString());
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof EnumSchema)) {
        return false;
      }
      return super.equals(o) && values.equals(((EnumSchema) o).values);
    }

    @Override
    public int hashCode() {
      return super.hashCode() * 31 + values.hashCode();
    }
  }

  private static class UnionSchema extends Schema {

    private final List<UnionBranch> branches;

    UnionSchema(List<UnionBranch> branches) {
      super(Type.UNION);
      this.branches = Collections.unmodifiableList(branches);
      java.util.Set<String> seen = new java.util.HashSet<>(branches.size() * 2);
      for (UnionBranch b : branches) {
        if (!seen.add(b.getName())) {
          throw new ValidationException(
              "Duplicate union branch: " + b.getName());
        }
      }
    }

    @Override
    public List<UnionBranch> getBranches() {
      return branches;
    }

    @Override
    public String toDdl() {
      StringBuilder sb = new StringBuilder("UNION(");
      for (int i = 0; i < branches.size(); i++) {
        if (i > 0) {
          sb.append(", ");
        }
        sb.append(branches.get(i));
      }
      sb.append(")");
      return withNullableSuffix(sb.toString());
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof UnionSchema)) {
        return false;
      }
      return super.equals(o) && branches.equals(((UnionSchema) o).branches);
    }

    @Override
    public int hashCode() {
      return super.hashCode() * 31 + branches.hashCode();
    }
  }

  private static class ArraySchema extends Schema {

    private final Schema elementType;

    ArraySchema(Schema elementType) {
      super(Type.ARRAY);
      this.elementType = Objects.requireNonNull(elementType);
    }

    @Override
    public Schema getElementType() {
      return elementType;
    }

    @Override
    public String toDdl() {
      return withNullableSuffix("ARRAY<" + elementType.toDdl() + ">");
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof ArraySchema)) {
        return false;
      }
      return super.equals(o) && elementType.equals(((ArraySchema) o).elementType);
    }

    @Override
    public int hashCode() {
      return super.hashCode() * 31 + elementType.hashCode();
    }
  }

  private static class MultisetSchema extends Schema {

    private final Schema elementType;

    MultisetSchema(Schema elementType) {
      super(Type.MULTISET);
      this.elementType = Objects.requireNonNull(elementType);
    }

    @Override
    public Schema getElementType() {
      return elementType;
    }

    @Override
    public String toDdl() {
      return withNullableSuffix("MULTISET<" + elementType.toDdl() + ">");
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof MultisetSchema)) {
        return false;
      }
      return super.equals(o) && elementType.equals(((MultisetSchema) o).elementType);
    }

    @Override
    public int hashCode() {
      return super.hashCode() * 31 + elementType.hashCode();
    }
  }

  private static class MapSchema extends Schema {

    private final Schema keyType;
    private final Schema valueType;

    MapSchema(Schema keyType, Schema valueType) {
      super(Type.MAP);
      this.keyType = Objects.requireNonNull(keyType);
      this.valueType = Objects.requireNonNull(valueType);
    }

    @Override
    public Schema getKeyType() {
      return keyType;
    }

    @Override
    public Schema getValueType() {
      return valueType;
    }

    @Override
    public String toDdl() {
      return withNullableSuffix("MAP<" + keyType.toDdl() + ", " + valueType.toDdl() + ">");
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof MapSchema)) {
        return false;
      }
      MapSchema that = (MapSchema) o;
      return super.equals(o)
          && keyType.equals(that.keyType) && valueType.equals(that.valueType);
    }

    @Override
    public int hashCode() {
      return Objects.hash(super.hashCode(), keyType, valueType);
    }
  }

  private static class NamedTypeRefSchema extends Schema {

    private final String qualifiedName;

    NamedTypeRefSchema(String qualifiedName) {
      super(Type.NAMED_TYPE_REF);
      this.qualifiedName = Objects.requireNonNull(qualifiedName);
    }

    @Override
    public String getQualifiedName() {
      return qualifiedName;
    }

    @Override
    public String toDdl() {
      return withNullableSuffix(qualifiedName);
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof NamedTypeRefSchema)) {
        return false;
      }
      return super.equals(o)
          && qualifiedName.equals(((NamedTypeRefSchema) o).qualifiedName);
    }

    @Override
    public int hashCode() {
      return super.hashCode() * 31 + qualifiedName.hashCode();
    }
  }

  // =========================================================================
  // Primitive type schemas
  // =========================================================================

  private static class BooleanSchema extends Schema {

    BooleanSchema() {
      super(Type.BOOLEAN);
    }

    @Override
    public String toDdl() {
      return withNullableSuffix("BOOLEAN");
    }
  }

  private static class TinyintSchema extends Schema {

    TinyintSchema() {
      super(Type.TINYINT);
    }

    @Override
    public String toDdl() {
      return withNullableSuffix("TINYINT");
    }
  }

  private static class SmallintSchema extends Schema {

    SmallintSchema() {
      super(Type.SMALLINT);
    }

    @Override
    public String toDdl() {
      return withNullableSuffix("SMALLINT");
    }
  }

  private static class IntSchema extends Schema {

    IntSchema() {
      super(Type.INT);
    }

    @Override
    public String toDdl() {
      return withNullableSuffix("INT");
    }
  }

  private static class BigintSchema extends Schema {

    BigintSchema() {
      super(Type.BIGINT);
    }

    @Override
    public String toDdl() {
      return withNullableSuffix("BIGINT");
    }
  }

  private static class FloatSchema extends Schema {

    FloatSchema() {
      super(Type.FLOAT);
    }

    @Override
    public String toDdl() {
      return withNullableSuffix("FLOAT");
    }
  }

  private static class DoubleSchema extends Schema {

    DoubleSchema() {
      super(Type.DOUBLE);
    }

    @Override
    public String toDdl() {
      return withNullableSuffix("DOUBLE");
    }
  }

  private static class DecimalSchema extends Schema {

    private final int precision;
    private final int scale;

    DecimalSchema(int precision, int scale) {
      super(Type.DECIMAL);
      this.precision = precision;
      this.scale = scale;
    }

    @Override
    public int getPrecision() {
      return precision;
    }

    @Override
    public int getScale() {
      return scale;
    }

    @Override
    public String toDdl() {
      String base;
      if (precision == NO_PARAM) {
        base = "DECIMAL";
      } else if (scale == NO_PARAM) {
        base = "DECIMAL(" + precision + ")";
      } else {
        base = "DECIMAL(" + precision + ", " + scale + ")";
      }
      return withNullableSuffix(base);
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof DecimalSchema)) {
        return false;
      }
      DecimalSchema that = (DecimalSchema) o;
      return super.equals(o)
          && precision == that.precision && scale == that.scale;
    }

    @Override
    public int hashCode() {
      return super.hashCode() * 31 + precision * 31 + scale;
    }
  }

  private static class VarcharSchema extends Schema {

    private final int length;

    VarcharSchema(int length) {
      super(Type.VARCHAR);
      this.length = length;
    }

    @Override
    public int getLength() {
      return length;
    }

    @Override
    public String toDdl() {
      String base;
      if (length == MAX_LENGTH) {
        base = "STRING";
      } else if (length == NO_PARAM) {
        base = "VARCHAR";
      } else {
        base = "VARCHAR(" + length + ")";
      }
      return withNullableSuffix(base);
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof VarcharSchema)) {
        return false;
      }
      return super.equals(o) && length == ((VarcharSchema) o).length;
    }

    @Override
    public int hashCode() {
      return super.hashCode() * 31 + length;
    }
  }

  private static class CharSchema extends Schema {

    private final int length;

    CharSchema(int length) {
      super(Type.CHAR);
      this.length = length;
    }

    @Override
    public int getLength() {
      return length;
    }

    @Override
    public String toDdl() {
      String base = length == NO_PARAM ? "CHAR" : "CHAR(" + length + ")";
      return withNullableSuffix(base);
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof CharSchema)) {
        return false;
      }
      return super.equals(o) && length == ((CharSchema) o).length;
    }

    @Override
    public int hashCode() {
      return super.hashCode() * 31 + length;
    }
  }

  private static class BinarySchema extends Schema {

    private final int length;

    BinarySchema(int length) {
      super(Type.BINARY);
      this.length = length;
    }

    @Override
    public int getLength() {
      return length;
    }

    @Override
    public String toDdl() {
      String base = length == NO_PARAM ? "BINARY" : "BINARY(" + length + ")";
      return withNullableSuffix(base);
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof BinarySchema)) {
        return false;
      }
      return super.equals(o) && length == ((BinarySchema) o).length;
    }

    @Override
    public int hashCode() {
      return super.hashCode() * 31 + length;
    }
  }

  private static class VarbinarySchema extends Schema {

    private final int length;

    VarbinarySchema(int length) {
      super(Type.VARBINARY);
      this.length = length;
    }

    @Override
    public int getLength() {
      return length;
    }

    @Override
    public String toDdl() {
      String base;
      if (length == MAX_LENGTH) {
        base = "BYTES";
      } else if (length == NO_PARAM) {
        base = "VARBINARY";
      } else {
        base = "VARBINARY(" + length + ")";
      }
      return withNullableSuffix(base);
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof VarbinarySchema)) {
        return false;
      }
      return super.equals(o) && length == ((VarbinarySchema) o).length;
    }

    @Override
    public int hashCode() {
      return super.hashCode() * 31 + length;
    }
  }

  private static class DateSchema extends Schema {

    DateSchema() {
      super(Type.DATE);
    }

    @Override
    public String toDdl() {
      return withNullableSuffix("DATE");
    }
  }

  private static class TimeSchema extends Schema {

    private final int precision;

    TimeSchema(int precision) {
      super(Type.TIME);
      this.precision = precision;
    }

    @Override
    public int getPrecision() {
      return precision;
    }

    @Override
    public String toDdl() {
      String base = precision == NO_PARAM ? "TIME" : "TIME(" + precision + ")";
      return withNullableSuffix(base);
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof TimeSchema)) {
        return false;
      }
      return super.equals(o) && precision == ((TimeSchema) o).precision;
    }

    @Override
    public int hashCode() {
      return super.hashCode() * 31 + precision;
    }
  }

  private static class TimestampSchema extends Schema {

    private final int precision;

    TimestampSchema(int precision) {
      super(Type.TIMESTAMP);
      this.precision = precision;
    }

    @Override
    public int getPrecision() {
      return precision;
    }

    @Override
    public String toDdl() {
      String base = precision == NO_PARAM ? "TIMESTAMP" : "TIMESTAMP(" + precision + ")";
      return withNullableSuffix(base);
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof TimestampSchema)) {
        return false;
      }
      return super.equals(o) && precision == ((TimestampSchema) o).precision;
    }

    @Override
    public int hashCode() {
      return super.hashCode() * 31 + precision;
    }
  }

  private static class TimestampLtzSchema extends Schema {

    private final int precision;

    TimestampLtzSchema(int precision) {
      super(Type.TIMESTAMP_LTZ);
      this.precision = precision;
    }

    @Override
    public int getPrecision() {
      return precision;
    }

    @Override
    public String toDdl() {
      String base = precision == NO_PARAM ? "TIMESTAMP_LTZ" : "TIMESTAMP_LTZ(" + precision + ")";
      return withNullableSuffix(base);
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof TimestampLtzSchema)) {
        return false;
      }
      return super.equals(o) && precision == ((TimestampLtzSchema) o).precision;
    }

    @Override
    public int hashCode() {
      return super.hashCode() * 31 + precision;
    }
  }

  private static class VariantSchema extends Schema {

    VariantSchema() {
      super(Type.VARIANT);
    }

    @Override
    public String toDdl() {
      return withNullableSuffix("VARIANT");
    }
  }
}
