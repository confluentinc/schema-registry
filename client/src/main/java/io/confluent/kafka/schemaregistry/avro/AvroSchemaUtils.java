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

package io.confluent.kafka.schemaregistry.avro;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.util.TokenBuffer;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import io.confluent.avro.type.LogicalMapConversion;
import io.confluent.avro.type.VariantConversion;
import io.confluent.avro.type.VariantLogicalType;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaEntity;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Consumer;
import org.apache.avro.AvroRuntimeException;
import org.apache.avro.Conversion;
import org.apache.avro.Conversions;
import org.apache.avro.JsonProperties;
import org.apache.avro.LogicalType;
import org.apache.avro.LogicalTypes;
import org.apache.avro.NameValidator;
import org.apache.avro.NameValidator.Result;
import org.apache.avro.Schema;
import org.apache.avro.SchemaParseException;
import org.apache.avro.data.TimeConversions;
import org.apache.avro.generic.GenericContainer;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericFixed;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.IndexedRecord;
import org.apache.avro.io.DatumReader;
import org.apache.avro.io.DatumWriter;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.io.JsonEncoder;
import org.apache.avro.reflect.ReflectData;
import org.apache.avro.reflect.ReflectData.AllowNull;
import org.apache.avro.reflect.ReflectDatumWriter;
import org.apache.avro.specific.SpecificData;
import org.apache.avro.specific.SpecificDatumWriter;
import org.apache.avro.specific.SpecificRecord;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.common.errors.SerializationException;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.lang.ref.WeakReference;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.Map;

import io.confluent.kafka.schemaregistry.utils.JacksonMapper;

import static io.confluent.kafka.schemaregistry.avro.AvroSchema.FIELDS_FIELD;
import static io.confluent.kafka.schemaregistry.avro.AvroSchema.NAME_FIELD;

public class AvroSchemaUtils {

  private static final VariantConversion VARIANT_CONVERSION = new VariantConversion();
  private static final GenericData GENERIC_DATA_INSTANCE =
      new NameAwareGenericData(GenericData.get());
  private static final GenericData GENERIC_DATA_INSTANCE_WITH_LOGICAL = new NameAwareGenericData();
  // Every logical type conversion but the variant one, so a variant decodes as its raw record
  private static final GenericData GENERIC_DATA_INSTANCE_WITH_RAW_VARIANTS =
      new NameAwareGenericData();
  private static final ReflectData REFLECT_DATA_INSTANCE_WITH_LOGICAL = new ReflectData();
  private static final ReflectData REFLECT_DATA_ALLOW_NULL_INSTANCE_WITH_LOGICAL = new AllowNull();
  private static final SpecificData SPECIFIC_DATA_INSTANCE_WITH_LOGICAL = new SpecificData();

  static {
    AvroLogicalTypes.ensureRegistered();
    addLogicalTypeConversion(GENERIC_DATA_INSTANCE_WITH_LOGICAL);
    addLogicalTypeConversion(GENERIC_DATA_INSTANCE_WITH_RAW_VARIANTS, false);
    addLogicalTypeConversion(REFLECT_DATA_INSTANCE_WITH_LOGICAL);
    addLogicalTypeConversion(REFLECT_DATA_ALLOW_NULL_INSTANCE_WITH_LOGICAL);
    addLogicalTypeConversion(SPECIFIC_DATA_INSTANCE_WITH_LOGICAL);
  }

  private static final Cache<Schema, Boolean> variantSchemas =
      CacheBuilder.newBuilder().weakKeys().build();

  private static final ThreadLocal<GenericData> genericData = new ThreadLocal<>();
  private static final ThreadLocal<ReflectData> reflectData = new ThreadLocal<>();
  private static final ThreadLocal<SpecificData> specificData = new ThreadLocal<>();

  public static void setThreadLocalData(Schema schema, boolean useLogicaltypes, boolean allowNull) {
    genericData.set(getGenericData(useLogicaltypes));
    reflectData.set(getReflectData(useLogicaltypes, allowNull));
    specificData.set(getSpecificDataForSchema(schema, useLogicaltypes));
  }

  public static GenericData getThreadLocalGenericData() {
    return genericData.get();
  }

  public static ReflectData getThreadLocalReflectData() {
    return reflectData.get();
  }

  public static SpecificData getThreadLocalSpecificData() {
    return specificData.get();
  }

  public static void clearThreadLocalData() {
    genericData.remove();
    reflectData.remove();
    specificData.remove();
  }

  // Walks a parsed Schema and validates simple names of named types, field names,
  // and enum symbols against Avro's STRICT_VALIDATOR rules. Namespaces and aliases
  // are intentionally not validated. Used in the NO_VALIDATION parser path so
  // that callers can keep strict name checks while leaving namespaces unchecked.
  public static void validateNames(Schema schema) {
    if (schema == null) {
      return;
    }
    validateNames(schema, Collections.newSetFromMap(new IdentityHashMap<>()));
  }

  private static void validateNames(Schema schema, Set<Schema> seen) {
    if (schema == null || !seen.add(schema)) {
      return;
    }
    switch (schema.getType()) {
      case RECORD:
        validateName(schema.getName());
        for (Schema.Field field : schema.getFields()) {
          validateName(field.name());
          validateNames(field.schema(), seen);
        }
        break;
      case ENUM:
        validateName(schema.getName());
        for (String symbol : schema.getEnumSymbols()) {
          validateName(symbol);
        }
        break;
      case FIXED:
        validateName(schema.getName());
        break;
      case ARRAY:
        validateNames(schema.getElementType(), seen);
        break;
      case MAP:
        validateNames(schema.getValueType(), seen);
        break;
      case UNION:
        for (Schema branch : schema.getTypes()) {
          validateNames(branch, seen);
        }
        break;
      default:
        break;
    }
  }

  private static void validateName(String name) {
    Result result = NameValidator.UTF_VALIDATOR.validate(name);
    if (!result.isOK()) {
      throw new SchemaParseException(result.getErrors());
    }
  }

  public static GenericData getGenericData(boolean useLogicalTypes) {
    return useLogicalTypes ? getGenericData() : GENERIC_DATA_INSTANCE;
  }

  public static GenericData getGenericData() {
    return GENERIC_DATA_INSTANCE_WITH_LOGICAL;
  }

  /**
   * A GenericData with every logical type conversion but the variant one. A reader that uses
   * it decodes a variant as its raw record, to be converted with {@link #toVariants} later.
   */
  public static GenericData getGenericDataWithRawVariants() {
    return GENERIC_DATA_INSTANCE_WITH_RAW_VARIANTS;
  }

  private static boolean isVariant(Schema schema) {
    return schema.getType() == Schema.Type.RECORD
        && schema.getLogicalType() != null
        && VariantLogicalType.NAME.equals(schema.getLogicalType().getName());
  }

  /**
   * Whether the schema is, or contains, a variant.
   */
  public static boolean hasVariant(Schema schema) {
    Boolean cached = variantSchemas.getIfPresent(schema);
    if (cached == null) {
      cached = hasVariant(schema, new HashSet<>());
      variantSchemas.put(schema, cached);
    }
    return cached;
  }

  private static boolean hasVariant(Schema schema, Set<String> seen) {
    switch (schema.getType()) {
      case RECORD:
        if (isVariant(schema)) {
          return true;
        }
        if (!seen.add(schema.getFullName())) {
          return false;
        }
        return schema.getFields().stream().anyMatch(f -> hasVariant(f.schema(), seen));
      case ARRAY:
        return hasVariant(schema.getElementType(), seen);
      case MAP:
        return hasVariant(schema.getValueType(), seen);
      case UNION:
        return schema.getTypes().stream().anyMatch(t -> hasVariant(t, seen));
      default:
        return false;
    }
  }

  /**
   * Converts each raw variant record in a value decoded with
   * {@link #getGenericDataWithRawVariants} into a Variant, in place where it can. The Variant
   * is validated as the variant conversion validates it.
   */
  @SuppressWarnings("unchecked")
  public static Object toVariants(Schema schema, Object value) {
    if (value == null || !hasVariant(schema)) {
      return value;
    }
    switch (schema.getType()) {
      case RECORD:
        if (!(value instanceof IndexedRecord)) {
          return value;
        }
        IndexedRecord record = (IndexedRecord) value;
        if (isVariant(schema)) {
          // Only a variant's own record is converted, so walking a union branch that the
          // value does not belong to leaves it as it is
          return isVariant(record.getSchema())
              ? VARIANT_CONVERSION.fromRecord(record, record.getSchema(), null)
              : record;
        }
        for (Schema.Field f : record.getSchema().getFields()) {
          Object old = record.get(f.pos());
          Object converted = toVariants(f.schema(), old);
          if (converted != old) {
            record.put(f.pos(), converted);
          }
        }
        return record;
      case ARRAY:
        if (value instanceof List) {
          List<Object> list = (List<Object>) value;
          for (int i = 0; i < list.size(); i++) {
            Object old = list.get(i);
            Object converted = toVariants(schema.getElementType(), old);
            if (converted != old) {
              list.set(i, converted);
            }
          }
        } else if (value instanceof Map && isKeyValue(schema.getElementType())) {
          // A logical-type map, decoded to a java Map of its entries' keys and values
          return logicalMapToVariants(schema.getElementType(), (Map<Object, Object>) value);
        }
        return value;
      case MAP:
        if (value instanceof Map) {
          for (Map.Entry<Object, Object> entry : ((Map<Object, Object>) value).entrySet()) {
            Object old = entry.getValue();
            Object converted = toVariants(schema.getValueType(), old);
            if (converted != old) {
              entry.setValue(converted);
            }
          }
        }
        return value;
      case UNION:
        for (Schema branch : unionBranches(schema, value)) {
          value = toVariants(branch, value);
        }
        return value;
      default:
        return value;
    }
  }

  private static boolean isKeyValue(Schema schema) {
    return schema.getType() == Schema.Type.RECORD && schema.getFields().size() == 2;
  }

  private static Map<Object, Object> logicalMapToVariants(
      Schema entrySchema, Map<Object, Object> map) {
    Schema keySchema = entrySchema.getFields().get(0).schema();
    Schema valueSchema = entrySchema.getFields().get(1).schema();
    if (!hasVariant(keySchema)) {
      for (Map.Entry<Object, Object> entry : map.entrySet()) {
        Object old = entry.getValue();
        Object converted = toVariants(valueSchema, old);
        if (converted != old) {
          entry.setValue(converted);
        }
      }
      return map;
    }
    // A converted key hashes differently, so the map is rebuilt
    Map<Object, Object> converted = new LinkedHashMap<>(map.size());
    for (Map.Entry<Object, Object> entry : map.entrySet()) {
      converted.put(
          toVariants(keySchema, entry.getKey()), toVariants(valueSchema, entry.getValue()));
    }
    return converted;
  }

  // The union branches a decoded value may belong to, by its shape. A Map may be an Avro map or
  // a logical-type map, so both kinds are walked. A value that is not a raw record, list or
  // map, such as a Variant that a rule produced, has no branch to walk.
  private static List<Schema> unionBranches(Schema union, Object value) {
    if (value instanceof IndexedRecord) {
      Integer index = union.getIndexNamed(((IndexedRecord) value).getSchema().getFullName());
      return index != null
          ? Collections.singletonList(union.getTypes().get(index))
          : Collections.emptyList();
    }
    List<Schema.Type> types;
    if (value instanceof List) {
      types = Collections.singletonList(Schema.Type.ARRAY);
    } else if (value instanceof Map) {
      types = Arrays.asList(Schema.Type.MAP, Schema.Type.ARRAY);
    } else {
      return Collections.emptyList();
    }
    List<Schema> branches = new ArrayList<>();
    for (Schema branch : union.getTypes()) {
      if (types.contains(branch.getType())) {
        branches.add(branch);
      }
    }
    return branches;
  }

  public static ReflectData getReflectData(boolean useLogicalTypes, boolean allowNull) {
    return allowNull
        ? (useLogicalTypes ? getReflectDataAllowNull() : ReflectData.AllowNull.get())
        : (useLogicalTypes ? getReflectData() : ReflectData.get());
  }

  public static ReflectData getReflectData() {
    return REFLECT_DATA_INSTANCE_WITH_LOGICAL;
  }

  public static ReflectData getReflectDataAllowNull() {
    return REFLECT_DATA_ALLOW_NULL_INSTANCE_WITH_LOGICAL;
  }

  // SpecificData.getForSchema's choice. The class the schema names is checked without
  // initializing it, and only a SpecificRecordBase is then loaded with Avro's own lookup.
  public static SpecificData getSpecificDataForSchema(Schema reader, boolean useLogicalTypes) {
    SpecificData defaultData = useLogicalTypes ? getSpecificData() : SpecificData.get();
    if (reader != null && (reader.getType() == Schema.Type.RECORD
            || reader.getType() == Schema.Type.UNION)) {
      Class<?> clazz = findSpecificClass(reader);
      if (clazz != null && SpecificRecordBase.class.isAssignableFrom(clazz)) {
        clazz = defaultData.getClass(reader);
        if (clazz != null && SpecificRecordBase.class.isAssignableFrom(clazz)) {
          return SpecificData.getForClass(clazz);
        }
      }
    }
    return defaultData;
  }

  public static SpecificData getSpecificDataForSchema(Schema reader) {
    return getSpecificDataForSchema(reader, true);
  }

  public static <T> SpecificData getSpecificDataForClass(Class<T> c) {
    return SpecificRecordBase.class.isAssignableFrom(c)
            ? SpecificData.getForClass(c) : getSpecificData();
  }

  public static SpecificData getSpecificData() {
    return SPECIFIC_DATA_INSTANCE_WITH_LOGICAL;
  }

  /**
   * Returns what SpecificData.get().getClass(schema) returns, but without initializing a class
   * that the schema names, so that its static initializer does not run before its type is checked.
   */
  public static Class<?> findSpecificClass(Schema schema) {
    switch (schema.getType()) {
      case RECORD:
      case ENUM:
      case FIXED:
        // Avro also tries the context class loader, so a lookup holds only for the one it used
        ClassLoader contextLoader = Thread.currentThread().getContextClassLoader();
        SpecificClassLookup lookup = specificClasses.getIfPresent(schema.getFullName());
        if (lookup != null && lookup.isFor(contextLoader)) {
          if (!lookup.found()) {
            return null;
          }
          Class<?> clazz = lookup.clazz();
          if (clazz != null) {
            return clazz;
          }
        }
        Class<?> clazz = loadSpecificClass(schema, contextLoader);
        specificClasses.put(schema.getFullName(), new SpecificClassLookup(contextLoader, clazz));
        return clazz;
      case UNION:
        // Avro resolves a union with null to its other type
        List<Schema> types = schema.getTypes();
        if (types.size() == 2 && types.contains(NULL_SCHEMA)) {
          Schema type = types.get(types.get(0).equals(NULL_SCHEMA) ? 1 : 0);
          if (isNamedType(type)) {
            return findSpecificClass(type);
          }
        }
        return SpecificData.get().getClass(schema);
      default:
        return SpecificData.get().getClass(schema);
    }
  }

  /**
   * Throws if a record, enum or fixed type in the schema names a class that is not an Avro record,
   * enum or fixed, since a SpecificDatumReader would initialize and instantiate it.
   */
  public static void checkSpecificClasses(Schema schema) {
    // Checked again under another context class loader, which may resolve the classes differently
    ClassLoader contextLoader = Thread.currentThread().getContextClassLoader();
    ContextLoaderRef checked = checkedSpecificSchemas.getIfPresent(schema);
    if (checked != null && checked.isFor(contextLoader)) {
      return;
    }
    forEachSchema(schema, type -> {
      switch (type.getType()) {
        case RECORD:
          checkSpecificClass(type, IndexedRecord.class);
          break;
        case ENUM:
          checkSpecificClass(type, Enum.class);
          break;
        case FIXED:
          checkSpecificClass(type, GenericFixed.class);
          break;
        default:
          break;
      }
    });
    checkedSpecificSchemas.put(schema, new ContextLoaderRef(contextLoader));
  }

  /**
   * Visits the schema and every schema it contains (fields, items, values and branches) once,
   * each before the schemas it contains.
   */
  public static void forEachSchema(Schema schema, Consumer<Schema> visitor) {
    forEachSchema(schema, visitor, Collections.newSetFromMap(new IdentityHashMap<>()));
  }

  private static void forEachSchema(Schema schema, Consumer<Schema> visitor, Set<Schema> seen) {
    if (!seen.add(schema)) {
      return;
    }
    visitor.accept(schema);
    switch (schema.getType()) {
      case RECORD:
        for (Schema.Field field : schema.getFields()) {
          forEachSchema(field.schema(), visitor, seen);
        }
        break;
      case ARRAY:
        forEachSchema(schema.getElementType(), visitor, seen);
        break;
      case MAP:
        forEachSchema(schema.getValueType(), visitor, seen);
        break;
      case UNION:
        for (Schema type : schema.getTypes()) {
          forEachSchema(type, visitor, seen);
        }
        break;
      default:
        break;
    }
  }

  private static void checkSpecificClass(Schema schema, Class<?> expected) {
    Class<?> clazz = findSpecificClass(schema);
    if (clazz != null && !expected.isAssignableFrom(clazz)) {
      throw new SerializationException(clazz.getName() + " named by the schema is not an Avro "
          + schema.getType().getName() + " class");
    }
  }

  private static boolean isNamedType(Schema schema) {
    return schema.getType() == Schema.Type.RECORD || schema.getType() == Schema.Type.ENUM
        || schema.getType() == Schema.Type.FIXED;
  }

  // SpecificData.getClass's lookup: the class name, then nested classes, replacing dots
  // with '$' from the right
  private static Class<?> loadSpecificClass(Schema schema, ClassLoader contextLoader) {
    Class<?> clazz = loadClass(SpecificData.getClassName(schema), contextLoader);
    String fullName = schema.getFullName();
    StringBuilder nestedName = new StringBuilder(fullName);
    for (int dot = fullName.lastIndexOf('.'); clazz == null && dot != -1;
        dot = fullName.lastIndexOf('.', dot - 1)) {
      nestedName.setCharAt(dot, '$');
      clazz = loadClass(nestedName.toString(), contextLoader);
    }
    return clazz;
  }

  // Avro's loaders: its own, then the context class loader
  private static Class<?> loadClass(String name, ClassLoader contextLoader) {
    for (ClassLoader loader :
        new ClassLoader[] {SpecificData.get().getClassLoader(), contextLoader}) {
      if (loader != null) {
        try {
          return Class.forName(name, false, loader);
        } catch (ClassNotFoundException e) {
          // try the next loader
        }
      }
    }
    return null;
  }

  // A context class loader, held weakly so that a cache does not keep it alive
  private static final class ContextLoaderRef {
    private final boolean hadContextLoader;
    private final WeakReference<ClassLoader> contextLoader;

    ContextLoaderRef(ClassLoader contextLoader) {
      this.hadContextLoader = contextLoader != null;
      this.contextLoader = new WeakReference<>(contextLoader);
    }

    boolean isFor(ClassLoader currentLoader) {
      return hadContextLoader
          ? currentLoader != null && contextLoader.get() == currentLoader
          : currentLoader == null;
    }
  }

  // A cached lookup, which holds only for the context class loader it was made with. The class
  // is held weakly too.
  private static final class SpecificClassLookup {
    private final ContextLoaderRef contextLoader;
    // Null when no class was found
    private final WeakReference<Class<?>> clazz;

    SpecificClassLookup(ClassLoader contextLoader, Class<?> clazz) {
      this.contextLoader = new ContextLoaderRef(contextLoader);
      this.clazz = clazz != null ? new WeakReference<>(clazz) : null;
    }

    boolean isFor(ClassLoader currentLoader) {
      return contextLoader.isFor(currentLoader);
    }

    boolean found() {
      return clazz != null;
    }

    // Null if the class found has since been unloaded
    Class<?> clazz() {
      return clazz != null ? clazz.get() : null;
    }
  }

  public static void addLogicalTypeConversion(GenericData avroData) {
    addLogicalTypeConversion(avroData, true);
  }

  private static void addLogicalTypeConversion(GenericData avroData, boolean variant) {
    avroData.addLogicalTypeConversion(new LogicalMapConversion());
    if (variant) {
      avroData.addLogicalTypeConversion(VARIANT_CONVERSION);
    }
    avroData.addLogicalTypeConversion(new Conversions.BigDecimalConversion());
    avroData.addLogicalTypeConversion(new Conversions.DecimalConversion());
    avroData.addLogicalTypeConversion(new Conversions.DurationConversion());
    avroData.addLogicalTypeConversion(new Conversions.UUIDConversion());

    avroData.addLogicalTypeConversion(new TimeConversions.DateConversion());

    avroData.addLogicalTypeConversion(new TimeConversions.TimeMillisConversion());
    avroData.addLogicalTypeConversion(new TimeConversions.TimeMicrosConversion());

    avroData.addLogicalTypeConversion(new TimeConversions.TimestampMillisConversion());
    avroData.addLogicalTypeConversion(new TimeConversions.TimestampMicrosConversion());
    avroData.addLogicalTypeConversion(new TimeConversions.TimestampNanosConversion());

    avroData.addLogicalTypeConversion(new TimeConversions.LocalTimestampMillisConversion());
    avroData.addLogicalTypeConversion(new TimeConversions.LocalTimestampMicrosConversion());
    avroData.addLogicalTypeConversion(new TimeConversions.LocalTimestampNanosConversion());
  }

  private static final EncoderFactory encoderFactory = EncoderFactory.get();
  private static final DecoderFactory decoderFactory = DecoderFactory.get();
  private static final ObjectMapper jsonMapper = JacksonMapper.INSTANCE;
  private static final ObjectMapper jsonMapperWithOrderedProps =
      JsonMapper.builder()
          .nodeFactory(new SortingNodeFactory(false))
          .build();

  static class SortingNodeFactory extends JsonNodeFactory {
    public SortingNodeFactory(boolean bigDecimalExact) {
      super(bigDecimalExact);
    }

    @Override
    public ObjectNode objectNode() {
      return new ObjectNode(this, new TreeMap<>());
    }
  }

  private static int DEFAULT_CACHE_CAPACITY = 1000;
  private static final Map<String, Schema> primitiveSchemas;
  private static final Cache<Schema, Schema> transformedSchemas =
      CacheBuilder.newBuilder()
          .maximumSize(DEFAULT_CACHE_CAPACITY)
          .build();
  // Like Avro's class cache, keyed by full name, and remembering a missing class
  private static final Cache<String, SpecificClassLookup> specificClasses =
      CacheBuilder.newBuilder()
          .maximumSize(DEFAULT_CACHE_CAPACITY)
          .build();
  // Schemas that passed checkSpecificClasses, by identity, with the context class loader they
  // were checked under
  private static final Cache<Schema, ContextLoaderRef> checkedSpecificSchemas =
      CacheBuilder.newBuilder()
          .weakKeys()
          .maximumSize(DEFAULT_CACHE_CAPACITY)
          .build();
  private static final Schema NULL_SCHEMA = Schema.create(Schema.Type.NULL);

  static {
    primitiveSchemas = new HashMap<>();
    primitiveSchemas.put("Null", createPrimitiveSchema("null"));
    primitiveSchemas.put("Boolean", createPrimitiveSchema("boolean"));
    primitiveSchemas.put("Integer", createPrimitiveSchema("int"));
    primitiveSchemas.put("Long", createPrimitiveSchema("long"));
    primitiveSchemas.put("Float", createPrimitiveSchema("float"));
    primitiveSchemas.put("Double", createPrimitiveSchema("double"));
    primitiveSchemas.put("String", createPrimitiveSchema("string"));
    primitiveSchemas.put("Bytes", createPrimitiveSchema("bytes"));
  }

  private static Schema createPrimitiveSchema(String type) {
    String schemaString = String.format("{\"type\" : \"%s\"}", type);
    return new AvroSchema(schemaString).rawSchema();
  }

  public static AvroSchema copyOf(AvroSchema schema) {
    return schema.copy();
  }

  public static Map<String, Schema> getPrimitiveSchemas() {
    return Collections.unmodifiableMap(primitiveSchemas);
  }

  public static Schema getSchema(Object object) {
    return getSchema(object, false, false, false, true);
  }

  public static Schema getSchema(Object object, boolean useReflection,
                                 boolean reflectionAllowNull, boolean removeJavaProperties) {
    return getSchema(object, useReflection, reflectionAllowNull, removeJavaProperties, true);
  }

  public static Schema getSchema(Object object, boolean useReflection,
                                 boolean reflectionAllowNull, boolean removeJavaProperties,
                                 boolean throwError) {
    return getSchema(object, useReflection, reflectionAllowNull, false,
        removeJavaProperties, throwError);
  }

  public static Schema getSchema(Object object, boolean useReflection,
                                 boolean reflectionAllowNull, boolean useLogicalTypeConverters,
                                 boolean removeJavaProperties, boolean throwError) {
    if (object == null) {
      return primitiveSchemas.get("Null");
    } else if (object instanceof Boolean) {
      return primitiveSchemas.get("Boolean");
    } else if (object instanceof Integer) {
      return primitiveSchemas.get("Integer");
    } else if (object instanceof Long) {
      return primitiveSchemas.get("Long");
    } else if (object instanceof Float) {
      return primitiveSchemas.get("Float");
    } else if (object instanceof Double) {
      return primitiveSchemas.get("Double");
    } else if (object instanceof CharSequence) {
      return primitiveSchemas.get("String");
    } else if (object instanceof byte[] || object instanceof ByteBuffer) {
      return primitiveSchemas.get("Bytes");
    } else if (useReflection) {
      ReflectData reflectData = getReflectData(useLogicalTypeConverters, reflectionAllowNull);
      Schema schema = reflectData.getSchema(object.getClass());
      if (schema == null) {
        throw new SerializationException("Schema is null for object of class " + object.getClass()
            .getCanonicalName());
      } else {
        return schema;
      }
    } else if (object instanceof GenericContainer) {
      Schema schema = ((GenericContainer) object).getSchema();
      if (removeJavaProperties) {
        final Schema s = schema;
        try {
          schema = transformedSchemas.get(s, () -> removeJavaProperties(s));
        } catch (java.util.concurrent.ExecutionException e) {
          schema = removeJavaProperties(s);
        }
      }
      return schema;
    } else if (object instanceof Map) {
      // This case is unusual -- the schema isn't available directly anywhere, instead we have to
      // take get the value schema out of one of the entries and then construct the full schema.
      Map mapValue = ((Map) object);
      if (mapValue.isEmpty()) {
        // In this case the value schema doesn't matter since there is no content anyway. This
        // only works because we know in this case that we are only using this for conversion and
        // no data will be added to the map.
        return Schema.createMap(primitiveSchemas.get("Null"));
      }
      Schema valueSchema = getSchema(mapValue.values().iterator().next(),
          useReflection, reflectionAllowNull, removeJavaProperties, throwError);
      return Schema.createMap(valueSchema);
    } else if (throwError) {
      throw new IllegalArgumentException(
          "Unsupported Avro type '" + object.getClass().getSimpleName()
              + "'. Supported types are null, Boolean, Integer, Long, "
              + "Float, Double, String, byte[] and IndexedRecord");

    } else {
      // Try reflection as last resort
      ReflectData reflectData = getReflectData(useLogicalTypeConverters, reflectionAllowNull);
      Schema schema = reflectData.getSchema(object.getClass());
      if (schema == null) {
        throw new SerializationException("Schema is null for object of class " + object.getClass()
            .getCanonicalName());
      } else {
        return schema;
      }
    }
  }

  private static Schema removeJavaProperties(Schema schema) {
    try {
      JsonNode node = jsonMapper.readTree(schema.toString());
      removeProperty(node, "avro.java.string");
      AvroSchema avroSchema = new AvroSchema(node.toString());
      return avroSchema.rawSchema();
    } catch (IOException e) {
      throw new SerializationException("Could not parse schema: " + schema.toString());
    }
  }

  private static void removeProperty(JsonNode node, String propertyName) {
    if (node.isObject()) {
      ObjectNode objectNode = (ObjectNode) node;
      objectNode.remove(propertyName);
      Iterator<JsonNode> elements = objectNode.elements();
      while (elements.hasNext()) {
        removeProperty(elements.next(), propertyName);
      }
    } else if (node.isArray()) {
      ArrayNode arrayNode = (ArrayNode) node;
      Iterator<JsonNode> elements = arrayNode.elements();
      while (elements.hasNext()) {
        removeProperty(elements.next(), propertyName);
      }
    }
  }

  public static Object toObject(JsonNode value, AvroSchema schema) throws IOException {
    GenericData data = getData(schema.rawSchema(), null, false, false);
    return toObject(value, schema, new GenericDatumReader<>(
        schema.rawSchema(), schema.rawSchema(), data));
  }

  public static Object toObject(
      JsonNode value, AvroSchema schema, DatumReader<Object> reader) throws IOException {
    try (ByteArrayOutputStream out = new ByteArrayOutputStream()) {
      Schema rawSchema = schema.rawSchema();
      jsonMapper.writeValue(out, value);
      Object object = reader.read(null,
          decoderFactory.jsonDecoder(rawSchema, new ByteArrayInputStream(out.toByteArray()))
      );
      return object;
    }
  }

  public static Object toObject(String value, AvroSchema schema) throws IOException {
    GenericData data = getData(schema.rawSchema(), null, false, false);
    return toObject(value, schema, new GenericDatumReader<>(
        schema.rawSchema(), schema.rawSchema(), data));
  }

  public static Object toObject(
      String value, AvroSchema schema, DatumReader<Object> reader) throws IOException {
    Schema rawSchema = schema.rawSchema();
    Object object = reader.read(null,
        decoderFactory.jsonDecoder(rawSchema, value));
    return object;
  }

  public static byte[] toJson(Object value) throws IOException {
    if (value == null) {
      return null;
    }
    try (ByteArrayOutputStream out = new ByteArrayOutputStream()) {
      toJson(value, out);
      return out.toByteArray();
    }
  }

  @SuppressWarnings("unchecked")
  public static void toJson(Object value, OutputStream out) throws IOException {
    Schema schema = getSchema(value, false, false, false, false);
    JsonEncoder encoder = encoderFactory.jsonEncoder(schema, out);
    DatumWriter<Object> writer = (DatumWriter<Object>) getDatumWriter(value, schema, false, false);
    // Some types require wrapping/conversion
    Object wrappedValue = value;
    if (value instanceof byte[]) {
      wrappedValue = ByteBuffer.wrap((byte[]) value);
    }
    writer.write(wrappedValue, encoder);
    encoder.flush();
  }

  public static GenericData getData(Schema schema, Object message,
      boolean useLogicalTypes, boolean allowNull) {
    if (message instanceof SpecificRecord) {
      SpecificData data = AvroSchemaUtils.getThreadLocalSpecificData();
      return data != null ? data : getSpecificDataForSchema(schema, useLogicalTypes);
    } else if (message instanceof GenericContainer) {
      GenericData data = AvroSchemaUtils.getThreadLocalGenericData();
      return data != null ? data : getGenericData(useLogicalTypes);
    } else if (message != null) {
      ReflectData data = AvroSchemaUtils.getThreadLocalReflectData();
      return data != null ? data : getReflectData(useLogicalTypes, allowNull);
    } else {
      // a null message indicates to use the generic data
      GenericData data = AvroSchemaUtils.getThreadLocalGenericData();
      return data != null ? data : getGenericData(useLogicalTypes);
    }
  }

  public static DatumWriter<?> getDatumWriter(
      Object value, Schema schema, boolean avroUseLogicalTypeConverters) {
    return getDatumWriter(value, schema, avroUseLogicalTypeConverters, false);
  }

  public static DatumWriter<?> getDatumWriter(
      Object value, Schema schema, boolean useLogicalTypes, boolean allowNull) {
    GenericData data = getData(schema, value, useLogicalTypes, allowNull);
    if (value instanceof SpecificRecord) {
      return new SpecificDatumWriter<>(schema, (SpecificData) data);
    } else if (value instanceof GenericContainer) {
      return new GenericDatumWriter<>(schema, data);
    } else {
      return new ReflectDatumWriter<>(schema, (ReflectData) data);
    }
  }

  public static JsonNode findMatchingEntity(JsonNode node, SchemaEntity entity) {
    String[] identifiers = entity.getEntityPath().split("\\.");
    SchemaEntity.EntityType type = entity.getEntityType();
    String nameSpace;
    String recordName;
    String fieldName = null;

    if (SchemaEntity.EntityType.SR_RECORD == type) {
      nameSpace = String.join(".", Arrays.copyOfRange(identifiers, 0, identifiers.length - 1));
      recordName = identifiers[identifiers.length - 1];
    } else {
      nameSpace = String.join(".", Arrays.copyOfRange(identifiers, 0, identifiers.length - 2));
      recordName = identifiers[identifiers.length - 2];
      fieldName = identifiers[identifiers.length - 1];
    }

    LinkedList<JsonNodeWithNS> toVisit = new LinkedList<>();
    JsonNode currNameSpace = node.get("namespace");
    toVisit.add(new JsonNodeWithNS(node, currNameSpace == null ? null : currNameSpace.asText()));

    // BFS to search
    while (toVisit.size() > 0) {
      JsonNodeWithNS curr = toVisit.removeFirst();
      JsonNode currNode = curr.jsonNode();
      if (!currNode.has("type")) {
        // union
        currNode.elements().forEachRemaining(
            e -> toVisit.add(new JsonNodeWithNS(e, curr.namespace())));
      } else {
        String schemaType = currNode.get("type").asText();
        switch (schemaType) {
          case "record":
            if ((nameSpace.isEmpty() || nameSpace.equals(curr.namespace()))
                && recordName.equals(currNode.get(NAME_FIELD).asText())) {
              if (SchemaEntity.EntityType.SR_RECORD == type) {
                return currNode;
              } else {
                Iterator<JsonNode> fieldsIter = currNode.get(FIELDS_FIELD).elements();
                while (fieldsIter.hasNext()) {
                  JsonNode currField = fieldsIter.next();
                  if (fieldName.equals(currField.get(NAME_FIELD).asText())) {
                    return currField;
                  }
                }
              }
            } else {
              currNode.get(FIELDS_FIELD).elements()
                .forEachRemaining(e -> toVisit.add(new JsonNodeWithNS(e, curr.namespace())));
            }
            break;
          case "array":
            toVisit.add(new JsonNodeWithNS(currNode.get("items"), curr.namespace()));
            break;
          case "map":
            toVisit.add(new JsonNodeWithNS(currNode.get("values"), curr.namespace()));
            break;
          default:
            // nested type
            toVisit.add(new JsonNodeWithNS(currNode.get("type"), curr.namespace()));
        }
      }
    }
    throw new IllegalArgumentException(String.format(
      "No matching path '%s' found in the schema", entity.getEntityPath()));
  }

  protected static String toNormalizedString(AvroSchema schema) {
    try {
      Map<String, String> env = new HashMap<>();
      Schema.Parser parser = schema.getParser();
      for (String resolvedRef : schema.resolvedReferences().values()) {
        Schema schemaRef = parser.parse(resolvedRef);
        String fullName = schemaRef.getFullName();
        env.put(fullName, "\"" + fullName + "\"");
      }
      return build(env, schema.rawSchema(), new StringBuilder()).toString();
    } catch (IOException e) {
      // Shouldn't happen, b/c StringBuilder can't throw IOException
      throw new RuntimeException(e);
    }
  }

  // Adapted from SchemaNormalization.java in Avro
  private static Appendable build(Map<String, String> env, Schema s, Appendable o)
      throws IOException {
    boolean firstTime = true;
    Schema.Type st = s.getType();
    LogicalType lt = s.getLogicalType();
    switch (st) {
      case UNION:
        o.append('[');
        for (Schema b : s.getTypes()) {
          if (!firstTime) {
            o.append(',');
          } else {
            firstTime = false;
          }
          build(env, b, o);
        }
        return o.append(']');

      case ARRAY:
      case MAP:
        o.append("{\"type\":\"").append(st.getName()).append("\"");
        if (st == Schema.Type.ARRAY) {
          build(env, s.getElementType(), o.append(",\"items\":"));
        } else {
          build(env, s.getValueType(), o.append(",\"values\":"));
        }
        if (lt != null) {
          setLogicalProps(o, lt);
        }
        setSimpleProps(o, s.getObjectProps());
        return o.append("}");

      case ENUM:
      case FIXED:
      case RECORD:
        String name = s.getFullName();
        if (env.get(name) != null) {
          return o.append(env.get(name));
        }
        String qname = "\"" + name + "\"";
        env.put(name, qname);
        o.append("{\"name\":").append(qname);
        o.append(",\"type\":\"").append(st.getName()).append("\"");
        if (st == Schema.Type.ENUM) {
          o.append(",\"symbols\":[");
          for (String enumSymbol : s.getEnumSymbols()) {
            if (!firstTime) {
              o.append(',');
            } else {
              firstTime = false;
            }
            o.append('"').append(enumSymbol).append('"');
          }
          o.append("]");
        } else if (st == Schema.Type.FIXED) {
          o.append(",\"size\":").append(Integer.toString(s.getFixedSize()));
        } else { // st == Schema.Type.RECORD
          o.append(",\"fields\":[");
          for (Schema.Field f : s.getFields()) {
            if (!firstTime) {
              o.append(',');
            } else {
              firstTime = false;
            }
            o.append("{\"name\":\"").append(f.name()).append("\"");
            build(env, f.schema(), o.append(",\"type\":"));
            setFieldProps(o, f);
            o.append("}");
          }
          o.append("]");
        }
        if (lt != null) {
          setLogicalProps(o, lt);
        }
        setComplexProps(o, s);
        setSimpleProps(o, s.getObjectProps());
        return o.append("}");

      default: // boolean, bytes, double, float, int, long, null, string
        if (lt != null) {
          return writeLogicalType(s, lt, o);
        } else {
          if (s.hasProps()) {
            o.append("{\"type\":\"").append(st.getName()).append('"');
            setSimpleProps(o, s.getObjectProps());
            o.append("}");
          } else {
            o.append('"').append(st.getName()).append('"');
          }
          return o;
        }
    }
  }

  private static Appendable writeLogicalType(Schema s, LogicalType lt, Appendable o)
      throws IOException {
    o.append("{\"type\":\"").append(s.getType().getName()).append("\"");
    // adding the logical property
    setLogicalProps(o, lt);
    // adding the reserved property
    setSimpleProps(o, s.getObjectProps());
    return o.append("}");
  }

  private static void setLogicalProps(Appendable o, LogicalType lt) throws IOException {
    o.append(",\"").append(LogicalType.LOGICAL_TYPE_PROP)
        .append("\":\"").append(lt.getName()).append("\"");
    if (lt.getName().equals("decimal")) {
      LogicalTypes.Decimal dlt = (LogicalTypes.Decimal) lt;
      o.append(",\"precision\":").append(Integer.toString(dlt.getPrecision()));
      if (dlt.getScale() != 0) {
        o.append(",\"scale\":").append(Integer.toString(dlt.getScale()));
      }
    }
  }

  private static void setSimpleProps(Appendable o, Map<String, Object> schemaProps)
      throws IOException {
    Map<String, Object> sortedProps = new TreeMap<>(schemaProps);
    for (Map.Entry<String, Object> entry : sortedProps.entrySet()) {
      String propKey = entry.getKey();
      String propValue = toJsonNode(entry.getValue()).toString();
      o.append(",\"").append(propKey).append("\":").append(propValue);
    }
  }

  private static void setComplexProps(Appendable o, Schema s) throws IOException {
    if (s.getDoc() != null && !s.getDoc().isEmpty()) {
      o.append(",\"doc\":").append(toJsonNode(s.getDoc()).toString());
    }
    Set<String> aliases = s.getAliases();
    if (!aliases.isEmpty()) {
      o.append(",\"aliases\":").append(toJsonNode(new TreeSet<>(aliases)).toString());
    }
    if (s.getType() == Schema.Type.ENUM && s.getEnumDefault() != null) {
      o.append(",\"default\":").append(toJsonNode(s.getEnumDefault()).toString());
    }
  }

  private static void setFieldProps(Appendable o, Schema.Field f) throws IOException {
    if (f.order() != null) {
      o.append(",\"order\":\"").append(f.order().toString()).append("\"");
    }
    if (f.doc() != null) {
      o.append(",\"doc\":").append(toJsonNode(f.doc()).toString());
    }
    Set<String> aliases = f.aliases();
    if (!aliases.isEmpty()) {
      o.append(",\"aliases\":").append(toJsonNode(new TreeSet<>(aliases)).toString());
    }
    if (f.defaultVal() != null) {
      o.append(",\"default\":").append(toJsonNode(f.defaultVal()).toString());
    }
    setSimpleProps(o, f.getObjectProps());
  }

  static JsonNode toJsonNode(Object datum) {
    if (datum == null) {
      return null;
    }
    try {
      TokenBuffer generator = new TokenBuffer(jsonMapperWithOrderedProps, false);
      genJson(datum, generator);
      return jsonMapperWithOrderedProps.readTree(generator.asParser());
    } catch (IOException e) {
      throw new AvroRuntimeException(e);
    }
  }

  @SuppressWarnings(value = "unchecked")
  static void genJson(Object datum, JsonGenerator generator) throws IOException {
    if (datum == JsonProperties.NULL_VALUE) { // null
      generator.writeNull();
    } else if (datum instanceof Map) { // record, map
      generator.writeStartObject();
      for (Map.Entry<Object, Object> entry : ((Map<Object, Object>) datum).entrySet()) {
        generator.writeFieldName(entry.getKey().toString());
        genJson(entry.getValue(), generator);
      }
      generator.writeEndObject();
    } else if (datum instanceof Collection) { // array
      generator.writeStartArray();
      for (Object element : (Collection<?>) datum) {
        genJson(element, generator);
      }
      generator.writeEndArray();
    } else if (datum instanceof byte[]) { // bytes, fixed
      generator.writeString(new String((byte[]) datum, StandardCharsets.ISO_8859_1));
    } else if (datum instanceof CharSequence || datum instanceof Enum<?>) { // string, enum
      generator.writeString(datum.toString());
    } else if (datum instanceof Double) { // double
      generator.writeNumber((Double) datum);
    } else if (datum instanceof Float) { // float
      generator.writeNumber((Float) datum);
    } else if (datum instanceof Long) { // long
      generator.writeNumber((Long) datum);
    } else if (datum instanceof Integer) { // int
      generator.writeNumber((Integer) datum);
    } else if (datum instanceof Boolean) { // boolean
      generator.writeBoolean((Boolean) datum);
    } else if (datum instanceof BigInteger) {
      generator.writeNumber((BigInteger) datum);
    } else if (datum instanceof BigDecimal) {
      generator.writeNumber((BigDecimal) datum);
    } else {
      throw new AvroRuntimeException("Unknown datum class: " + datum.getClass());
    }
  }

  static class NameAwareGenericData extends GenericData {
    // Records whose fields already line up with the writer schema. Positional
    // access, and the identical-schema path never touches fieldIndexes.
    private static final Object SAME_INDEX = new Object();

    private final GenericData delegate;

    // Identity-keyed so a schema pair is not interned by Schema.equals.
    // 1000 matches transformedSchemas. These instances are constructed before
    // DEFAULT_CACHE_CAPACITY is assigned, so the bound is inlined.
    private final Cache<SchemaPair, int[]> fieldIndexes =
        CacheBuilder.newBuilder()
            .maximumSize(1000)
            .build();

    public NameAwareGenericData() {
      this(null);
    }

    public NameAwareGenericData(GenericData delegate) {
      this.delegate = delegate;
    }

    // The following methods override methods that use position instead of name.
    // Name resolution is cached once per schema pair; aligned records skip it.

    @Override
    protected Object getRecordState(Object record, Schema schema) {
      if (!(record instanceof GenericRecord)) {
        return null;
      }
      Schema recordSchema = ((GenericRecord) record).getSchema();
      if (recordSchema == schema) {
        return SAME_INDEX;
      }
      if (schema.getType() != Schema.Type.RECORD
          || recordSchema.getType() != Schema.Type.RECORD) {
        return null;
      }
      List<Schema.Field> writerFields = schema.getFields();
      List<Schema.Field> recordFields = recordSchema.getFields();
      if (fieldsMatchByIndex(writerFields, recordFields)) {
        return SAME_INDEX;
      }
      return fieldIndex(schema, recordSchema);
    }

    private static boolean fieldsMatchByIndex(
        List<Schema.Field> writerFields, List<Schema.Field> recordFields) {
      int writerCount = writerFields.size();
      if (writerCount > recordFields.size()) {
        return false;
      }
      for (int i = 0; i < writerCount; i++) {
        if (!writerFields.get(i).name().equals(recordFields.get(i).name())) {
          return false;
        }
      }
      return true;
    }

    // Matches Avro resolution: aliases on the target (writer schema) field are
    // looked up as names on the record, after the canonical name.
    private static int indexOf(Schema recordSchema, Schema.Field writerField) {
      Schema.Field recordField = recordSchema.getField(writerField.name());
      if (recordField != null) {
        return recordField.pos();
      }
      for (String alias : writerField.aliases()) {
        recordField = recordSchema.getField(alias);
        if (recordField != null) {
          return recordField.pos();
        }
      }
      return -1;
    }

    private int[] fieldIndex(Schema writerSchema, Schema recordSchema) {
      try {
        return fieldIndexes.get(new SchemaPair(writerSchema, recordSchema), () -> {
          List<Schema.Field> writerFields = writerSchema.getFields();
          int[] index = new int[writerFields.size()];
          for (int i = 0; i < index.length; i++) {
            index[i] = indexOf(recordSchema, writerFields.get(i));
          }
          return index;
        });
      } catch (java.util.concurrent.ExecutionException e) {
        throw new AvroRuntimeException(e);
      }
    }

    // SAME_INDEX keeps the writer position. A cached slot of -1, a null state,
    // and a non-record all fall through to the 3-arg method.
    private static int mappedPosition(int position, Object state) {
      if (state == SAME_INDEX) {
        return position;
      }
      if (state instanceof int[]) {
        return ((int[]) state)[position];
      }
      return -1;
    }

    @Override
    protected void setField(
        Object record, String name, int position, Object value, Object state) {
      int mapped = mappedPosition(position, state);
      if (mapped >= 0) {
        ((IndexedRecord) record).put(mapped, value);
      } else {
        setField(record, name, position, value);
      }
    }

    @Override
    public void setField(Object record, String name, int position, Object value) {
      if (record instanceof GenericRecord) {
        GenericRecord genericRecord = (GenericRecord) record;
        List<Schema.Field> fields = genericRecord.getSchema().getFields();
        if (position >= 0 && position < fields.size()
            && name.equals(fields.get(position).name())) {
          ((IndexedRecord) record).put(position, value);
          return;
        }
        if (genericRecord.hasField(name)) {
          genericRecord.put(name, value);
          return;
        }
      }
      ((IndexedRecord) record).put(position, value);
    }

    @Override
    protected Object getField(Object record, String name, int position, Object state) {
      int mapped = mappedPosition(position, state);
      if (mapped >= 0) {
        return ((IndexedRecord) record).get(mapped);
      }
      return getField(record, name, position);
    }

    @Override
    public Object getField(Object record, String name, int position) {
      if (record instanceof GenericRecord) {
        GenericRecord genericRecord = (GenericRecord) record;
        List<Schema.Field> fields = genericRecord.getSchema().getFields();
        if (position >= 0 && position < fields.size()
            && name.equals(fields.get(position).name())) {
          return ((IndexedRecord) record).get(position);
        }
        if (genericRecord.hasField(name)) {
          return genericRecord.get(name);
        }
      }
      return ((IndexedRecord) record).get(position);
    }

    // The following methods override all methods that rely on logical conversions

    @Override
    public Collection<Conversion<?>> getConversions() {
      if (this.delegate != null) {
        return this.delegate.getConversions();
      } else {
        return super.getConversions();
      }
    }

    @Override
    public void addLogicalTypeConversion(Conversion<?> conversion) {
      if (this.delegate != null) {
        this.delegate.addLogicalTypeConversion(conversion);
      } else {
        super.addLogicalTypeConversion(conversion);
      }
    }

    @Override
    public <T> Conversion<T> getConversionByClass(Class<T> datumClass) {
      if (this.delegate != null) {
        return this.delegate.getConversionByClass(datumClass);
      } else {
        return super.getConversionByClass(datumClass);
      }
    }

    @Override
    public <T> Conversion<T> getConversionByClass(Class<T> datumClass, LogicalType logicalType) {
      if (this.delegate != null) {
        return this.delegate.getConversionByClass(datumClass, logicalType);
      } else {
        return super.getConversionByClass(datumClass, logicalType);
      }
    }

    @Override
    public <T> Conversion<T> getConversionFor(LogicalType logicalType) {
      if (this.delegate != null) {
        return this.delegate.getConversionFor(logicalType);
      } else {
        return super.getConversionFor(logicalType);
      }
    }

    @Override
    public int resolveUnion(Schema union, Object datum) {
      if (this.delegate != null) {
        return this.delegate.resolveUnion(union, datum);
      } else {
        return super.resolveUnion(union, datum);
      }
    }

    private static final class SchemaPair {
      private final Schema writer;
      private final Schema record;

      private SchemaPair(Schema writer, Schema record) {
        this.writer = writer;
        this.record = record;
      }

      @Override
      public boolean equals(Object o) {
        if (this == o) {
          return true;
        }
        if (o == null || getClass() != o.getClass()) {
          return false;
        }
        SchemaPair other = (SchemaPair) o;
        return writer == other.writer && record == other.record;
      }

      @Override
      public int hashCode() {
        return System.identityHashCode(writer) + System.identityHashCode(record);
      }
    }
  }

  static class JsonNodeWithNS {
    private final JsonNode node;
    private final String namespace;

    public JsonNodeWithNS(JsonNode node, String parentNamespace) {
      this.node = node;

      JsonNode namespaceNode = node.get("namespace");
      this.namespace = namespaceNode == null ? parentNamespace : namespaceNode.asText();
    }

    public JsonNode jsonNode() {
      return node;
    }

    public String namespace() {
      return namespace;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      JsonNodeWithNS other = (JsonNodeWithNS) o;
      return Objects.equals(namespace, other.namespace()) && Objects.equals(node, other.jsonNode());
    }

    @Override
    public int hashCode() {
      int result = Objects.hashCode(node);
      result = 31 * result + Objects.hashCode(namespace);
      return result;
    }
  }
}
