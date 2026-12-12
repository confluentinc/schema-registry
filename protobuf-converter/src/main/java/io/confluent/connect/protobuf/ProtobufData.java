/*
 * Copyright 2020 Confluent Inc.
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

package io.confluent.connect.protobuf;

import com.google.protobuf.BoolValue;
import com.google.protobuf.ByteString;
import com.google.protobuf.BytesValue;
import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.DescriptorProtos.Edition;
import com.google.protobuf.Descriptors;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.EnumDescriptor;
import com.google.protobuf.Descriptors.EnumValueDescriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Descriptors.OneofDescriptor;
import com.google.protobuf.DoubleValue;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.FloatValue;
import com.google.protobuf.Int32Value;
import com.google.protobuf.Int64Value;
import com.google.protobuf.Message;
import com.google.protobuf.StringValue;
import com.google.protobuf.util.Timestamps;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import io.confluent.connect.schema.ConnectEnum;
import io.confluent.connect.schema.ConnectUnion;
import io.confluent.connect.schema.ConnectVariant;
import io.confluent.kafka.schemaregistry.protobuf.ProtobufSchema.ProtobufMeta;
import io.confluent.kafka.schemaregistry.protobuf.diff.Context;
import io.confluent.kafka.schemaregistry.protobuf.dynamic.FieldDefinition;
import io.confluent.protobuf.MetaProto;
import io.confluent.protobuf.MetaProto.Meta;
import io.confluent.protobuf.type.utils.DecimalUtils;
import java.io.UnsupportedEncodingException;
import java.net.URLEncoder;
import java.math.BigDecimal;
import java.time.LocalTime;
import java.util.Arrays;
import java.util.Calendar;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.Set;
import java.util.TimeZone;
import org.apache.kafka.connect.data.Date;
import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Schema.Type;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.data.Time;
import org.apache.kafka.connect.data.Timestamp;
import org.apache.kafka.connect.errors.DataException;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import io.confluent.kafka.schemaregistry.protobuf.ProtobufSchema;
import io.confluent.kafka.schemaregistry.protobuf.dynamic.DynamicSchema;
import io.confluent.kafka.schemaregistry.protobuf.dynamic.EnumDefinition;
import io.confluent.kafka.schemaregistry.protobuf.dynamic.MessageDefinition;
import io.confluent.kafka.serializers.protobuf.ProtobufSchemaAndValue;

import static io.confluent.connect.protobuf.ProtobufDataConfig.SCHEMAS_CACHE_SIZE_CONFIG;
import static io.confluent.connect.protobuf.ProtobufDataConfig.SCHEMAS_CACHE_SIZE_DEFAULT;


public class ProtobufData {

  public static final String NAMESPACE = "io.confluent.connect.protobuf";

  public static final String DEFAULT_SCHEMA_NAME = "ConnectDefault";
  public static final String MAP_ENTRY_SUFFIX = ProtobufSchema.MAP_ENTRY_SUFFIX;  // Suffix used
  // by protoc
  public static final String KEY_FIELD = ProtobufSchema.KEY_FIELD;
  public static final String VALUE_FIELD = ProtobufSchema.VALUE_FIELD;

  public static final String PROTOBUF_TYPE_ENUM = NAMESPACE + ".Enum";
  public static final String PROTOBUF_TYPE_ENUM_PREFIX = PROTOBUF_TYPE_ENUM + ".";
  public static final String PROTOBUF_TYPE_UNION = NAMESPACE + ".Union";
  public static final String PROTOBUF_TYPE_UNION_PREFIX = PROTOBUF_TYPE_UNION + ".";
  public static final String PROTOBUF_TYPE_TAG = NAMESPACE + ".Tag";
  public static final String PROTOBUF_TYPE_PROP = NAMESPACE + ".Type";
  // Marks an optional scalar that originated from a protobuf wrapper type
  // (e.g. google.protobuf.StringValue). Used to distinguish a genuine wrapper-typed oneof
  // member from a plain scalar oneof member: oneof members are always optional, so optionality
  // alone cannot signal wrapper-ness for them the way it does for ordinary fields.
  public static final String PROTOBUF_TYPE_WRAPPER = NAMESPACE + ".Wrapper";

  public static final String PROTOBUF_PRECISION_PROP = "precision";
  public static final String PROTOBUF_SCALE_PROP = "scale";
  public static final String PROTOBUF_DECIMAL_LOCATION = "confluent/type/decimal.proto";
  public static final String PROTOBUF_DECIMAL_TYPE = "confluent.type.Decimal";
  public static final String PROTOBUF_VARIANT_LOCATION = "confluent/type/variant.proto";
  public static final String PROTOBUF_VARIANT_TYPE = "confluent.type.Variant";
  public static final String PROTOBUF_DATE_LOCATION = "google/type/date.proto";
  public static final String PROTOBUF_DATE_TYPE = "google.type.Date";
  public static final String PROTOBUF_TIME_LOCATION = "google/type/timeofday.proto";
  public static final String PROTOBUF_TIME_TYPE = "google.type.TimeOfDay";
  public static final String PROTOBUF_TIMESTAMP_LOCATION = "google/protobuf/timestamp.proto";
  public static final String PROTOBUF_TIMESTAMP_TYPE = "google.protobuf.Timestamp";

  public static final String PROTOBUF_WRAPPER_LOCATION = "google/protobuf/wrappers.proto";
  public static final String PROTOBUF_DOUBLE_WRAPPER_TYPE = "google.protobuf.DoubleValue";
  public static final String PROTOBUF_FLOAT_WRAPPER_TYPE = "google.protobuf.FloatValue";
  public static final String PROTOBUF_INT64_WRAPPER_TYPE = "google.protobuf.Int64Value";
  public static final String PROTOBUF_UINT64_WRAPPER_TYPE = "google.protobuf.UInt64Value";
  public static final String PROTOBUF_INT32_WRAPPER_TYPE = "google.protobuf.Int32Value";
  public static final String PROTOBUF_UINT32_WRAPPER_TYPE = "google.protobuf.UInt32Value";
  public static final String PROTOBUF_BOOL_WRAPPER_TYPE = "google.protobuf.BoolValue";
  public static final String PROTOBUF_STRING_WRAPPER_TYPE = "google.protobuf.StringValue";
  public static final String PROTOBUF_BYTES_WRAPPER_TYPE = "google.protobuf.BytesValue";

  public static final String CONNECT_PRECISION_PROP = "connect.decimal.precision";
  public static final String CONNECT_SCALE_PROP = Decimal.SCALE_FIELD;
  public static final String CONNECT_TYPE_PROP = "connect.type";
  public static final String CONNECT_TYPE_INT8 = "int8";
  public static final String CONNECT_TYPE_INT16 = "int16";

  public static final String GENERALIZED_TYPE_UNION = ConnectUnion.LOGICAL_PARAMETER;
  public static final String GENERALIZED_TYPE_ENUM = ConnectEnum.LOGICAL_PARAMETER;

  private static final long MILLIS_PER_DAY = 24 * 60 * 60 * 1000;
  private static final int MILLIS_PER_NANO = 1_000_000;
  private static final TimeZone UTC = TimeZone.getTimeZone("UTC");

  // Convert values in Kafka Connect form into their logical types. These logical converters are
  // discovered by logical type
  // names specified in the field
  private static final HashMap<String, LogicalTypeConverter>
      TO_CONNECT_LOGICAL_CONVERTERS = new HashMap<>();

  static {
    TO_CONNECT_LOGICAL_CONVERTERS.put(Decimal.LOGICAL_NAME, (schema, value) -> {
      if (!(value instanceof Message)) {
        throw new DataException("Invalid type for Date, "
            + "expected Message but was "
            + value.getClass());
      }
      return DecimalUtils.toBigDecimal((Message) value);
    });

    TO_CONNECT_LOGICAL_CONVERTERS.put(Date.LOGICAL_NAME, (schema, value) -> {
      if (!(value instanceof Message)) {
        throw new DataException("Invalid type for Date, "
            + "expected Message but was "
            + value.getClass());
      }
      Message message = (Message) value;
      int year = 0;
      int month = 0;
      int day = 0;
      for (Map.Entry<FieldDescriptor, Object> entry : message.getAllFields().entrySet()) {
        if (entry.getKey().getName().equals("year")) {
          year = ((Number) entry.getValue()).intValue();
        } else if (entry.getKey().getName().equals("month")) {
          month = ((Number) entry.getValue()).intValue();
        } else if (entry.getKey().getName().equals("day")) {
          day = ((Number) entry.getValue()).intValue();
        }
      }
      Calendar cal = Calendar.getInstance(UTC);
      cal.setLenient(false);
      cal.set(Calendar.YEAR, year);
      cal.set(Calendar.MONTH, month - 1);
      cal.set(Calendar.DAY_OF_MONTH, day);
      cal.set(Calendar.HOUR_OF_DAY, 0);
      cal.set(Calendar.MINUTE, 0);
      cal.set(Calendar.SECOND, 0);
      cal.set(Calendar.MILLISECOND, 0);
      return cal.getTime();
    });

    TO_CONNECT_LOGICAL_CONVERTERS.put(Time.LOGICAL_NAME, (schema, value) -> {
      if (!(value instanceof Message)) {
        throw new DataException("Invalid type for Time, "
            + "expected Message but was "
            + value.getClass());
      }
      Message message = (Message) value;
      int hours = 0;
      int minutes = 0;
      int seconds = 0;
      int nanos = 0;
      for (Map.Entry<FieldDescriptor, Object> entry : message.getAllFields().entrySet()) {
        if (entry.getKey().getName().equals("hours")) {
          hours = ((Number) entry.getValue()).intValue();
        } else if (entry.getKey().getName().equals("minutes")) {
          minutes = ((Number) entry.getValue()).intValue();
        } else if (entry.getKey().getName().equals("seconds")) {
          seconds = ((Number) entry.getValue()).intValue();
        } else if (entry.getKey().getName().equals("nanos")) {
          nanos = ((Number) entry.getValue()).intValue();
        }
      }
      LocalTime localTime = LocalTime.of(hours, minutes, seconds, nanos);
      return new java.util.Date(localTime.toNanoOfDay() / MILLIS_PER_NANO);
    });

    TO_CONNECT_LOGICAL_CONVERTERS.put(Timestamp.LOGICAL_NAME, (schema, value) -> {
      if (!(value instanceof Message)) {
        throw new DataException("Invalid type for Timestamp, "
            + "expected Message but was "
            + value.getClass());
      }
      Message message = (Message) value;
      long seconds = 0L;
      int nanos = 0;
      for (Map.Entry<FieldDescriptor, Object> entry : message.getAllFields().entrySet()) {
        if (entry.getKey().getName().equals("seconds")) {
          seconds = ((Number) entry.getValue()).longValue();
        } else if (entry.getKey().getName().equals("nanos")) {
          nanos = ((Number) entry.getValue()).intValue();
        }
      }
      com.google.protobuf.Timestamp timestamp = com.google.protobuf.Timestamp.newBuilder()
          .setSeconds(seconds)
          .setNanos(nanos)
          .build();
      return Timestamp.toLogical(schema, Timestamps.toMillis(timestamp));
    });
  }

  private static final HashMap<String, LogicalTypeConverter>
      TO_PROTOBUF_LOGICAL_CONVERTERS = new HashMap<>();

  static {
    TO_PROTOBUF_LOGICAL_CONVERTERS.put(Decimal.LOGICAL_NAME, (schema, value) -> {
      if (!(value instanceof BigDecimal)) {
        throw new DataException("Invalid type for Decimal, "
            + "expected BigDecimal but was " + value.getClass());
      }
      return DecimalUtils.fromBigDecimal((BigDecimal) value);
    });

    TO_PROTOBUF_LOGICAL_CONVERTERS.put(Date.LOGICAL_NAME, (schema, value) -> {
      if (!(value instanceof java.util.Date)) {
        throw new DataException("Invalid type for Date, expected Date but was " + value.getClass());
      }
      java.util.Date date = (java.util.Date) value;
      Calendar calendar = Calendar.getInstance(UTC);
      calendar.setTime(date);
      if (calendar.get(Calendar.HOUR_OF_DAY) != 0 || calendar.get(Calendar.MINUTE) != 0
          || calendar.get(Calendar.SECOND) != 0 || calendar.get(Calendar.MILLISECOND) != 0) {
        throw new DataException(
            "Kafka Connect Date type should not have any time fields set to non-zero values.");
      }
      return com.google.type.Date.newBuilder()
          .setYear(calendar.get(Calendar.YEAR))
          .setMonth(calendar.get(Calendar.MONTH) + 1)
          .setDay(calendar.get(Calendar.DAY_OF_MONTH))
          .build();
    });

    TO_PROTOBUF_LOGICAL_CONVERTERS.put(Time.LOGICAL_NAME, (schema, value) -> {
      if (!(value instanceof java.util.Date)) {
        throw new DataException("Invalid type for Time, expected Date but was " + value.getClass());
      }
      java.util.Date date = (java.util.Date) value;
      Calendar calendar = Calendar.getInstance(UTC);
      calendar.setTime(date);
      long unixMillis = calendar.getTimeInMillis();
      if (unixMillis < 0 || unixMillis > MILLIS_PER_DAY) {
        throw new DataException(
            "Time values must use number of millis greater than 0 and less than 86400000");
      }
      return com.google.type.TimeOfDay.newBuilder()
          .setHours(calendar.get(Calendar.HOUR_OF_DAY))
          .setMinutes(calendar.get(Calendar.MINUTE))
          .setSeconds(calendar.get(Calendar.SECOND))
          .setNanos(calendar.get(Calendar.MILLISECOND) * MILLIS_PER_NANO)
          .build();
    });

    TO_PROTOBUF_LOGICAL_CONVERTERS.put(Timestamp.LOGICAL_NAME, (schema, value) -> {
      if (!(value instanceof java.util.Date)) {
        throw new DataException("Invalid type for Timestamp, "
            + "expected Date but was " + value.getClass());
      }
      java.util.Date date = (java.util.Date) value;
      return Timestamps.fromMillis(Timestamp.fromLogical(schema, date));
    });
  }

  private final Cache<Schema, ProtobufSchema> fromConnectSchemaCache;
  private final Cache<Pair<String, ProtobufSchema>, Schema> toConnectSchemaCache;
  private boolean generalizedSumTypeSupport;
  private boolean ignoreDefaultForNullables;
  private boolean enhancedSchemaSupport;
  private boolean scrubInvalidNames;
  private boolean useIntForEnums;
  private boolean useOptionalForNullables;
  private boolean supportOptionalForProto2;
  private boolean useWrapperForNullables;
  private boolean useWrapperForRawPrimitives;
  private boolean generateStructForNulls;
  private boolean generateIndexForUnions;
  private boolean flattenUnions;

  public ProtobufData() {
    this(new ProtobufDataConfig.Builder().with(
        SCHEMAS_CACHE_SIZE_CONFIG,
        SCHEMAS_CACHE_SIZE_DEFAULT
    ).build());
  }

  public ProtobufData(int cacheSize) {
    this(new ProtobufDataConfig.Builder().with(SCHEMAS_CACHE_SIZE_CONFIG, cacheSize).build());
  }

  public ProtobufData(ProtobufDataConfig protobufDataConfig) {
    fromConnectSchemaCache = CacheBuilder.newBuilder()
        .maximumSize(protobufDataConfig.schemaCacheSize())
        .build();
    toConnectSchemaCache = CacheBuilder.newBuilder()
        .maximumSize(protobufDataConfig.schemaCacheSize())
        .build();
    this.generalizedSumTypeSupport = protobufDataConfig.isGeneralizedSumTypeSupport();
    this.ignoreDefaultForNullables = protobufDataConfig.ignoreDefaultForNullables();
    this.enhancedSchemaSupport = protobufDataConfig.isEnhancedProtobufSchemaSupport();
    this.scrubInvalidNames = protobufDataConfig.isScrubInvalidNames();
    this.useIntForEnums = protobufDataConfig.useIntForEnums();
    this.useOptionalForNullables = protobufDataConfig.useOptionalForNullables();
    this.supportOptionalForProto2 = protobufDataConfig.supportOptionalForProto2();
    this.useWrapperForNullables = protobufDataConfig.useWrapperForNullables();
    this.useWrapperForRawPrimitives = protobufDataConfig.useWrapperForRawPrimitives();
    this.generateStructForNulls = protobufDataConfig.generateStructForNulls();
    this.generateIndexForUnions = protobufDataConfig.generateIndexForUnions();
    this.flattenUnions = protobufDataConfig.flattenUnions();
  }

  /**
   * Convert this object, in Connect data format, into an Protobuf object.
   */
  public ProtobufSchemaAndValue fromConnectData(Schema schema, Object value) {
    ProtobufSchema protobufSchema = fromConnectSchema(schema);
    Object ctx = null;
    if (schema != null) {
      String fullName = schema.name();
      if (fullName == null) {
        fullName = DEFAULT_SCHEMA_NAME + "1";
      }
      String[] split = splitName(fullName);
      String namespace = split[0];
      String name = split[1];
      ctx = protobufSchema.toDescriptor(namespace != null ? namespace + "." + name : name);
    }
    return new ProtobufSchemaAndValue(
        protobufSchema,
        fromConnectData(ctx, schema, "", value, protobufSchema)
    );
  }

  // Visible for testing
  protected ProtobufSchemaAndValue fromConnectData(SchemaAndValue schemaAndValue) {
    return fromConnectData(schemaAndValue.schema(), schemaAndValue.value());
  }

  private Object fromConnectData(
      Object ctx,
      Schema schema,
      String scope,
      Object value,
      ProtobufSchema protobufSchema
  ) {
    return fromConnectData(ctx, schema, scope, value, protobufSchema, false);
  }

  private Object fromConnectData(
      Object ctx,
      Schema schema,
      String scope,
      Object value,
      ProtobufSchema protobufSchema,
      boolean oneofMember
  ) {
    if (value == null) {
      // Ignore missing values
      return null;
    }

    if (schema.name() != null) {
      LogicalTypeConverter logicalConverter = TO_PROTOBUF_LOGICAL_CONVERTERS.get(schema.name());
      if (logicalConverter != null) {
        return logicalConverter.convert(schema, value);
      }
    }

    // A plain scalar oneof member expresses nullability via the oneof itself, so it must not be
    // wrapped even when useWrapperForNullables is set. A genuine wrapper-typed oneof member
    // (carrying the wrapper marker) must still be wrapped so it round-trips faithfully.
    boolean isWrapper = isWrapper(protobufSchema)
        || (useWrapperForNullables && schema.isOptional()
            && (!oneofMember || hasWrapperMarker(schema)));
    final Schema.Type schemaType = schema.type();
    try {
      switch (schemaType) {
        case INT8:
        case INT16:
        case INT32: {
          final int intValue = ((Number) value).intValue(); // Check for correct type
          if (schema.parameters() != null && schema.parameters().containsKey(PROTOBUF_TYPE_ENUM)) {
            String enumType = schema.parameters().get(PROTOBUF_TYPE_ENUM);
            return protobufSchema.getEnumValue(scope + enumType, intValue);
          }
          return isWrapper ? Int32Value.newBuilder().setValue(intValue).build() : intValue;
        }

        case INT64: {
          String protobufType = schema.parameters() != null
              ? schema.parameters().get(PROTOBUF_TYPE_PROP) : null;
          if (Objects.equals(protobufType, "uint32") || Objects.equals(protobufType, "fixed32")) {
            final int intValue = (int) ((Number) value).longValue(); // Check for correct type
            return isWrapper ? Int32Value.newBuilder().setValue(intValue).build() : intValue;
          } else {
            final long longValue = ((Number) value).longValue(); // Check for correct type
            return isWrapper ? Int64Value.newBuilder().setValue(longValue).build() : longValue;
          }
        }

        case FLOAT32: {
          final float floatValue = ((Number) value).floatValue(); // Check for correct type
          return isWrapper ? FloatValue.newBuilder().setValue(floatValue).build() : floatValue;
        }

        case FLOAT64: {
          final double doubleValue = ((Number) value).doubleValue(); // Check for correct type
          return isWrapper ? DoubleValue.newBuilder().setValue(doubleValue).build() : doubleValue;
        }

        case BOOLEAN: {
          final Boolean boolValue = (Boolean) value; // Check for correct type
          return isWrapper ? BoolValue.newBuilder().setValue(boolValue).build() : boolValue;
        }

        case STRING: {
          final String stringValue = (String) value; // Check for correct type
          if (schema.parameters() != null
              && (schema.parameters().containsKey(GENERALIZED_TYPE_ENUM)
                  || schema.parameters().containsKey(PROTOBUF_TYPE_ENUM))) {
            String paramName = generalizedSumTypeSupport
                ? GENERALIZED_TYPE_ENUM : PROTOBUF_TYPE_ENUM;
            String enumType = schema.parameters().get(paramName);
            String tag = schema.parameters().get(paramName + "." + stringValue);
            if (tag != null) {
              return protobufSchema.getEnumValue(scope + enumType, Integer.parseInt(tag));
            }
          }
          return isWrapper ? StringValue.newBuilder().setValue(stringValue).build() : stringValue;
        }

        case BYTES: {
          final ByteBuffer bytesValue = value instanceof byte[]
              ? ByteBuffer.wrap((byte[]) value)
              : (ByteBuffer) value;
          ByteString byteString = ByteString.copyFrom(bytesValue);
          return isWrapper ? BytesValue.newBuilder().setValue(byteString).build() : byteString;
        }
        case ARRAY:
          final Collection<?> listValue = (Collection<?>) value;
          if (listValue.isEmpty()) {
            return null;
          }
          List<Object> newListValue = new ArrayList<>(listValue.size());
          for (Object o : listValue) {
            newListValue.add(fromConnectData(ctx, schema.valueSchema(), scope, o, protobufSchema));
          }
          return newListValue;
        case MAP:
          final Map<?, ?> mapValue = (Map<?, ?>) value;
          String scopedMapName = ((Descriptor) ctx).getFullName();
          List<Message> newMapValue = new ArrayList<>(mapValue.size());
          for (Map.Entry<?, ?> mapEntry : mapValue.entrySet()) {
            DynamicMessage.Builder mapBuilder = protobufSchema.newMessageBuilder(scopedMapName);
            if (mapBuilder == null) {
              throw new IllegalArgumentException("Invalid message name: " + scopedMapName);
            }
            Descriptor mapDescriptor = mapBuilder.getDescriptorForType();
            final FieldDescriptor keyDescriptor = mapDescriptor.findFieldByName(KEY_FIELD);
            final FieldDescriptor valueDescriptor = mapDescriptor.findFieldByName(VALUE_FIELD);
            Object entryKey = fromConnectData(
                getFieldType(keyDescriptor),
                schema.keySchema(),
                scopedMapName + ".",
                mapEntry.getKey(),
                protobufSchema
            );
            if (entryKey != null) {
              mapBuilder.setField(keyDescriptor, entryKey);
            }
            Object entryValue = fromConnectData(
                getFieldType(valueDescriptor),
                schema.valueSchema(),
                scopedMapName + ".",
                mapEntry.getValue(),
                protobufSchema
            );
            if (entryValue != null) {
              mapBuilder.setField(valueDescriptor, entryValue);
            }
            newMapValue.add(mapBuilder.build());
          }
          return newMapValue;
        case STRUCT:
          final Struct struct = (Struct) value;
          if (!struct.schema().equals(schema)) {
            throw new DataException("Mismatching struct schema");
          }
          //This handles the inverting of a union which is held as a struct, where each field is
          // one of the union types.
          if (isUnionSchema(schema)) {
            List<Field> fields = schema.fields();
            int numFields = fields.size();
            for (int i = 0; i < numFields; i++) {
              Field field = fields.get(i);
              Object object = ignoreDefaultForNullables
                  ? struct.getWithoutDefault(field.name()) : struct.get(field);
              if (object != null) {
                String fieldName = scrubName(field.name());
                Object fieldCtx = getFieldType(ctx, fieldName);
                return new Pair<>(fieldName,
                    fromConnectData(fieldCtx, field.schema(), scope, object, protobufSchema, true)
                );
              }
            }
            throw new DataException("Cannot find non-null field");
          } else {
            String scopedStructName = ((Descriptor) ctx).getFullName();
            DynamicMessage.Builder messageBuilder =
                protobufSchema.newMessageBuilder(scopedStructName);
            if (messageBuilder == null) {
              throw new DataException("Invalid message name: " + scopedStructName);
            }
            List<Field> fields = schema.fields();
            int numFields = fields.size();
            for (int i = 0; i < numFields; i++) {
              Field field = fields.get(i);
              String fieldName = scrubName(field.name());
              Object fieldCtx = getFieldType(ctx, fieldName);
              Object connectFieldVal = ignoreDefaultForNullables
                  ? struct.getWithoutDefault(field.name()) : struct.get(field);
              Object fieldValue = fromConnectData(
                  fieldCtx,
                  field.schema(),
                  scopedStructName + ".",
                  connectFieldVal,
                  protobufSchema
              );
              if (fieldValue != null) {
                FieldDescriptor fieldDescriptor;
                if (fieldValue instanceof Pair) {
                  Pair<String, Object> union = (Pair<String, Object>) fieldValue;
                  fieldDescriptor = messageBuilder.getDescriptorForType()
                      .findFieldByName(union.getKey());
                  fieldValue = union.getValue();
                } else {
                  fieldDescriptor = messageBuilder.getDescriptorForType()
                      .findFieldByName(fieldName);
                }
                if (fieldDescriptor == null) {
                  throw new DataException("Cannot find field with name " + fieldName);
                }
                if (fieldValue != null) {
                  messageBuilder.setField(fieldDescriptor, fieldValue);
                }
              }
            }
            return messageBuilder.build();
          }

        default:
          throw new DataException("Unknown schema type: " + schema.type());
      }
    } catch (ClassCastException e) {
      throw new DataException("Invalid type for " + schema.type() + ": " + value.getClass());
    }
  }

  private boolean isWrapper(ProtobufSchema protobufSchema) {
    String name = protobufSchema.name();
    switch (name) {
      case PROTOBUF_DOUBLE_WRAPPER_TYPE:
      case PROTOBUF_FLOAT_WRAPPER_TYPE:
      case PROTOBUF_INT64_WRAPPER_TYPE:
      case PROTOBUF_UINT64_WRAPPER_TYPE:
      case PROTOBUF_INT32_WRAPPER_TYPE:
      case PROTOBUF_UINT32_WRAPPER_TYPE:
      case PROTOBUF_BOOL_WRAPPER_TYPE:
      case PROTOBUF_STRING_WRAPPER_TYPE:
      case PROTOBUF_BYTES_WRAPPER_TYPE:
        return true;
      default:
        return false;
    }
  }

  // True if the schema is an (optional scalar) oneof member that originated from a protobuf
  // wrapper type and must therefore be re-wrapped on the write side.
  private boolean hasWrapperMarker(Schema schema) {
    return schema.parameters() != null
        && Boolean.parseBoolean(schema.parameters().get(PROTOBUF_TYPE_WRAPPER));
  }

  private Object getFieldType(Object ctx, String name) {
    FieldDescriptor field = ((Descriptor) ctx).findFieldByName(name);
    if (field == null) {
      // Could not find a field with this name, which is the case with oneOfs.
      // In this case we just return the current Descriptor context,
      // since finding oneOf field names can be achieved with the enclosing Descriptor.
      return ctx;
    }
    return getFieldType(field);
  }

  private Object getFieldType(FieldDescriptor field) {
    switch (field.getJavaType()) {
      case MESSAGE:
        return field.getMessageType();
      case ENUM:
        return field.getEnumType();
      default:
        return field.getJavaType();
    }
  }

  static class Pair<K, V> {

    private K key;
    private V value;

    public Pair(K key, V value) {
      this.key = key;
      this.value = value;
    }

    public K getKey() {
      return key;
    }

    public V getValue() {
      return value;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      Pair<?, ?> pair = (Pair<?, ?>) o;
      return Objects.equals(key, pair.key)
          && Objects.equals(value, pair.value);
    }

    @Override
    public int hashCode() {
      return Objects.hash(key, value);
    }

    @Override
    public String toString() {
      return "Pair{"
          + "key=" + key
          + ", value=" + value
          + '}';
    }
  }

  public ProtobufSchema fromConnectSchema(Schema schema) {
    if (schema == null) {
      return null;
    }
    ProtobufSchema cachedSchema = fromConnectSchemaCache.getIfPresent(schema);
    if (cachedSchema != null) {
      return cachedSchema;
    }
    FromConnectContext ctx = new FromConnectContext();
    String fullName = getNameOrDefault(ctx, schema.name());
    String[] split = splitName(fullName);
    String namespace = split[0];
    String name = split[1];
    Descriptor descriptor = descriptorFromConnectSchema(ctx, namespace, name, schema);
    ProtobufSchema resultSchema = new ProtobufSchema(descriptor);
    fromConnectSchemaCache.put(schema, resultSchema);
    return resultSchema;
  }

  private Descriptor descriptorFromConnectSchema(
      FromConnectContext ctx, String namespace, String name, Schema rootElem) {
    Type type = rootElem.type();
    switch (type) {
      case INT8:
        return typeToDescriptor(PROTOBUF_INT32_WRAPPER_TYPE);
      case INT16:
        return typeToDescriptor(PROTOBUF_INT32_WRAPPER_TYPE);
      case INT32:
        return typeToDescriptor(PROTOBUF_INT32_WRAPPER_TYPE);
      case INT64:
        return typeToDescriptor(PROTOBUF_INT64_WRAPPER_TYPE);
      case FLOAT32:
        return typeToDescriptor(PROTOBUF_FLOAT_WRAPPER_TYPE);
      case FLOAT64:
        return typeToDescriptor(PROTOBUF_DOUBLE_WRAPPER_TYPE);
      case BOOLEAN:
        return typeToDescriptor(PROTOBUF_BOOL_WRAPPER_TYPE);
      case STRING:
        return typeToDescriptor(PROTOBUF_STRING_WRAPPER_TYPE);
      case BYTES:
        return typeToDescriptor(PROTOBUF_BYTES_WRAPPER_TYPE);
      case STRUCT:
        DynamicSchema dynamicSchema = rawSchemaFromConnectSchema(ctx, namespace, name, rootElem);
        return dynamicSchema.getMessageDescriptor(name);
      case ARRAY:
      case MAP:
      default:
        throw new IllegalArgumentException("Unsupported root schema of type " + type);
    }
  }

  /*
   * DynamicSchema is used as a temporary helper class and should not be exposed in the API.
   */
  private DynamicSchema rawSchemaFromConnectSchema(
      FromConnectContext ctx, String namespace, String name, Schema rootElem) {
    if (rootElem.type() != Schema.Type.STRUCT) {
      throw new IllegalArgumentException("Unsupported root schema of type " + rootElem.type());
    }
    try {
      DynamicSchema.Builder schema = DynamicSchema.newBuilder();
      schema.setSyntax(ProtobufSchema.PROTO3);
      if (namespace != null) {
        schema.setPackage(namespace);
      }
      schema.addMessageDefinition(messageDefinitionFromConnectSchema(ctx, schema, name, rootElem));
      return schema.build();
    } catch (Descriptors.DescriptorValidationException e) {
      throw new IllegalArgumentException(
          "Invalid protobuf schema definition: " + e.getMessage(), e);
    }
  }

  private MessageDefinition messageDefinitionFromConnectSchema(
      FromConnectContext ctx, DynamicSchema.Builder schema, String name, Schema messageElem
  ) {
    MessageDefinition.Builder message = MessageDefinition.newBuilder(name);
    int index = 1;
    for (Field field : messageElem.fields()) {
      Schema fieldSchema = field.schema();
      String fieldTag = fieldSchema.parameters() != null ? fieldSchema.parameters()
          .get(PROTOBUF_TYPE_TAG) : null;
      int tag = fieldTag != null ? Integer.parseInt(fieldTag) : index++;
      FieldDefinition.Builder fieldDef = fieldDefinitionFromConnectSchema(
          ctx,
          schema,
          message,
          fieldSchema,
          scrubName(field.name()),
          tag,
          false
      );
      if (fieldDef != null) {
        boolean isProto3Optional = "optional".equals(getLabel(fieldSchema));
        if (isProto3Optional) {
          // Add a synthentic oneof
          MessageDefinition.OneofBuilder oneofBuilder = message.addOneof("_" + fieldDef.getName());
          fieldDef.setProto3Optional(true);
          fieldDef.setOneofIndex(oneofBuilder.getIdx());
          oneofBuilder.addField(fieldDef.build());
        } else {
          message.addField(fieldDef.build());
        }
      }
    }
    return message.build();
  }

  private void oneofDefinitionFromConnectSchema(
      FromConnectContext ctx,
      DynamicSchema.Builder schema,
      MessageDefinition.Builder message,
      Schema unionElem,
      String unionName
  ) {
    MessageDefinition.OneofBuilder oneof = message.addOneof(unionName);
    for (Field field : unionElem.fields()) {
      Schema fieldSchema = field.schema();
      String fieldTag = fieldSchema.parameters() != null ? fieldSchema.parameters()
          .get(PROTOBUF_TYPE_TAG) : null;
      int tag = fieldTag != null ? Integer.parseInt(fieldTag) : 0;
      FieldDefinition.Builder fieldDef = fieldDefinitionFromConnectSchema(
          ctx,
          schema,
          message,
          field.schema(),
          scrubName(field.name()),
          tag,
          true
      );
      if (fieldDef != null) {
        fieldDef.setOneofIndex(oneof.getIdx());
        oneof.addField(fieldDef.build());
      }
    }
  }

  private FieldDefinition.Builder fieldDefinitionFromConnectSchema(
      FromConnectContext ctx,
      DynamicSchema.Builder schema,
      MessageDefinition.Builder message,
      Schema fieldSchema,
      String name,
      int tag,
      boolean oneofMember
  ) {
    String label = getLabel(fieldSchema);
    if (fieldSchema.type() == Schema.Type.ARRAY) {
      fieldSchema = fieldSchema.valueSchema();
    }
    Map<String, String> params = new HashMap<>();
    String type = dataTypeFromConnectSchema(ctx, fieldSchema, name, params, oneofMember);
    Object defaultVal = null;
    if (fieldSchema.type() == Schema.Type.STRUCT) {
      String fieldSchemaName = fieldSchema.name();
      if (isUnionSchema(fieldSchema)) {
        String unionName = generalizedSumTypeSupport
            ? fieldSchema.parameters().get(GENERALIZED_TYPE_UNION)
            : getUnqualifiedName(
                ctx, fieldSchemaName.substring(PROTOBUF_TYPE_UNION_PREFIX.length()));
        oneofDefinitionFromConnectSchema(ctx, schema, message, fieldSchema, unionName);
        return null;
      } else {
        if (!ctx.contains(message, type)) {
          ctx.add(message, type);
          message.addMessageDefinition(messageDefinitionFromConnectSchema(
              ctx,
              schema,
              type,
              fieldSchema
          ));
        }
      }
    } else if (fieldSchema.type() == Schema.Type.MAP) {
      message.addMessageDefinition(
          mapDefinitionFromConnectSchema(ctx, schema, type, fieldSchema));
    } else if (fieldSchema.parameters() != null
        && (fieldSchema.parameters().containsKey(GENERALIZED_TYPE_ENUM)
            || fieldSchema.parameters().containsKey(PROTOBUF_TYPE_ENUM))) {
      String enumName = getUnqualifiedName(ctx, fieldSchema.name());
      if (!message.containsEnum(enumName)) {
        message.addEnumDefinition(enumDefinitionFromConnectSchema(ctx, schema, fieldSchema));
      }
    } else {
      DynamicSchema dynamicSchema = typeToDynamicSchema(type);
      if (dynamicSchema != null) {
        schema.addSchema(dynamicSchema);
        schema.addDependency(dynamicSchema.getFileDescriptorProto().getName());
      } else {
        defaultVal = fieldSchema.defaultValue();
      }
    }
    FieldDefinition.Builder builder = FieldDefinition.newBuilder(new Context(), name, tag, type);
    if (label != null) {
      builder.setLabel(label);
    }
    if (defaultVal != null) {
      builder.setDefaultValue(defaultVal.toString());
    }
    builder.setMeta(new ProtobufMeta(null, params, null));
    return builder;
  }

  private String getLabel(Schema fieldSchema) {
    String label = null;
    if (fieldSchema.type() == Schema.Type.ARRAY) {
      label = "repeated";
    } else if (fieldSchema.type() == Schema.Type.MAP) {
      label = "repeated";
    } else if (useOptionalForNullables && fieldSchema.isOptional()) {
      label = "optional";
    }
    return label;
  }

  private Descriptor typeToDescriptor(String type) {
    DynamicSchema dynamicSchema = typeToDynamicSchema(type);
    if (dynamicSchema == null) {
      return null;
    }
    return dynamicSchema.getMessageDescriptor(type);
  }

  private DynamicSchema typeToDynamicSchema(String type) {
    ProtobufSchema dep;
    switch (type) {
      case PROTOBUF_DECIMAL_TYPE:
        dep = new ProtobufSchema(
            io.confluent.protobuf.type.Decimal.getDescriptor());
        return dep.toDynamicSchema(PROTOBUF_DECIMAL_LOCATION);
      case PROTOBUF_VARIANT_TYPE:
        dep = new ProtobufSchema(
            io.confluent.protobuf.type.Variant.getDescriptor());
        return dep.toDynamicSchema(PROTOBUF_VARIANT_LOCATION);
      case PROTOBUF_DATE_TYPE:
        dep = new ProtobufSchema(com.google.type.Date.getDescriptor());
        return dep.toDynamicSchema(PROTOBUF_DATE_LOCATION);
      case PROTOBUF_TIME_TYPE:
        dep = new ProtobufSchema(com.google.type.TimeOfDay.getDescriptor());
        return dep.toDynamicSchema(PROTOBUF_TIME_LOCATION);
      case PROTOBUF_TIMESTAMP_TYPE:
        dep = new ProtobufSchema(com.google.protobuf.Timestamp.getDescriptor());
        return dep.toDynamicSchema(PROTOBUF_TIMESTAMP_LOCATION);
      case PROTOBUF_DOUBLE_WRAPPER_TYPE:
        dep = new ProtobufSchema(com.google.protobuf.DoubleValue.getDescriptor());
        return dep.toDynamicSchema(PROTOBUF_WRAPPER_LOCATION);
      case PROTOBUF_FLOAT_WRAPPER_TYPE:
        dep = new ProtobufSchema(com.google.protobuf.FloatValue.getDescriptor());
        return dep.toDynamicSchema(PROTOBUF_WRAPPER_LOCATION);
      case PROTOBUF_INT64_WRAPPER_TYPE:
        dep = new ProtobufSchema(com.google.protobuf.Int64Value.getDescriptor());
        return dep.toDynamicSchema(PROTOBUF_WRAPPER_LOCATION);
      case PROTOBUF_UINT64_WRAPPER_TYPE:
        dep = new ProtobufSchema(com.google.protobuf.UInt64Value.getDescriptor());
        return dep.toDynamicSchema(PROTOBUF_WRAPPER_LOCATION);
      case PROTOBUF_INT32_WRAPPER_TYPE:
        dep = new ProtobufSchema(com.google.protobuf.Int32Value.getDescriptor());
        return dep.toDynamicSchema(PROTOBUF_WRAPPER_LOCATION);
      case PROTOBUF_UINT32_WRAPPER_TYPE:
        dep = new ProtobufSchema(com.google.protobuf.UInt32Value.getDescriptor());
        return dep.toDynamicSchema(PROTOBUF_WRAPPER_LOCATION);
      case PROTOBUF_BOOL_WRAPPER_TYPE:
        dep = new ProtobufSchema(com.google.protobuf.BoolValue.getDescriptor());
        return dep.toDynamicSchema(PROTOBUF_WRAPPER_LOCATION);
      case PROTOBUF_STRING_WRAPPER_TYPE:
        dep = new ProtobufSchema(com.google.protobuf.StringValue.getDescriptor());
        return dep.toDynamicSchema(PROTOBUF_WRAPPER_LOCATION);
      case PROTOBUF_BYTES_WRAPPER_TYPE:
        dep = new ProtobufSchema(com.google.protobuf.BytesValue.getDescriptor());
        return dep.toDynamicSchema(PROTOBUF_WRAPPER_LOCATION);
      default:
        return null;
    }
  }

  private MessageDefinition mapDefinitionFromConnectSchema(
      FromConnectContext ctx, DynamicSchema.Builder schema, String name, Schema mapElem
  ) {
    MessageDefinition.Builder map = MessageDefinition.newBuilder(name);
    FieldDefinition.Builder key = fieldDefinitionFromConnectSchema(
        ctx,
        schema,
        map,
        mapElem.keySchema(),
        KEY_FIELD,
        1,
        false
    );
    map.addField(key.build());
    FieldDefinition.Builder val = fieldDefinitionFromConnectSchema(
        ctx,
        schema,
        map,
        mapElem.valueSchema(),
        VALUE_FIELD,
        2,
        false
    );
    map.addField(val.build());
    return map.build();
  }

  private EnumDefinition enumDefinitionFromConnectSchema(
      FromConnectContext ctx,
      DynamicSchema.Builder schema,
      Schema enumElem
  ) {
    String enumName = getUnqualifiedName(ctx, enumElem.name());
    EnumDefinition.Builder enumBuilder = EnumDefinition.newBuilder(enumName);
    String paramName = generalizedSumTypeSupport ? GENERALIZED_TYPE_ENUM : PROTOBUF_TYPE_ENUM;
    for (Map.Entry<String, String> entry : enumElem.parameters().entrySet()) {
      if (entry.getKey().startsWith(paramName + ".")) {
        String name = entry.getKey().substring(paramName.length() + 1);
        int tag = Integer.parseInt(entry.getValue());
        enumBuilder.addValue(name, tag);
      }
    }
    return enumBuilder.build();
  }

  private String dataTypeFromConnectSchema(
      FromConnectContext ctx, Schema schema, String fieldName, Map<String, String> params,
      boolean oneofMember) {
    if (isDecimalSchema(schema)) {
      if (schema.parameters() != null) {
        String precision = schema.parameters().get(CONNECT_PRECISION_PROP);
        if (precision != null) {
          params.put(PROTOBUF_PRECISION_PROP, precision);
        }
        String scale = schema.parameters().get(CONNECT_SCALE_PROP);
        if (scale != null) {
          params.put(PROTOBUF_SCALE_PROP, scale);
        }
      }
      return PROTOBUF_DECIMAL_TYPE;
    } else if (isDateSchema(schema)) {
      return PROTOBUF_DATE_TYPE;
    } else if (isTimeSchema(schema)) {
      return PROTOBUF_TIME_TYPE;
    } else if (isTimestampSchema(schema)) {
      return PROTOBUF_TIMESTAMP_TYPE;
    } else if (ConnectVariant.isVariant(schema)) {
      return PROTOBUF_VARIANT_TYPE;
    }
    String defaultType;
    switch (schema.type()) {
      case INT8:
        params.put(CONNECT_TYPE_PROP, CONNECT_TYPE_INT8);
        return useWrapperForNullables && schema.isOptional()
            && (!oneofMember || hasWrapperMarker(schema))
            ? PROTOBUF_INT32_WRAPPER_TYPE : FieldDescriptor.Type.INT32.toString().toLowerCase();
      case INT16:
        params.put(CONNECT_TYPE_PROP, CONNECT_TYPE_INT16);
        return useWrapperForNullables && schema.isOptional()
            && (!oneofMember || hasWrapperMarker(schema))
            ? PROTOBUF_INT32_WRAPPER_TYPE : FieldDescriptor.Type.INT32.toString().toLowerCase();
      case INT32:
        if (schema.parameters() != null && schema.parameters().containsKey(PROTOBUF_TYPE_ENUM)) {
          return schema.parameters().get(PROTOBUF_TYPE_ENUM);
        }
        defaultType = FieldDescriptor.Type.INT32.toString().toLowerCase();
        if (schema.parameters() != null && schema.parameters().containsKey(PROTOBUF_TYPE_PROP)) {
          defaultType = schema.parameters().get(PROTOBUF_TYPE_PROP);
        }
        return useWrapperForNullables && schema.isOptional()
            && (!oneofMember || hasWrapperMarker(schema))
            ? PROTOBUF_INT32_WRAPPER_TYPE : defaultType;
      case INT64:
        defaultType = FieldDescriptor.Type.INT64.toString().toLowerCase();
        if (schema.parameters() != null && schema.parameters().containsKey(PROTOBUF_TYPE_PROP)) {
          defaultType = schema.parameters().get(PROTOBUF_TYPE_PROP);
        }
        String wrapperType;
        switch (defaultType) {
          case "uint32":
          case "fixed32":
            wrapperType = PROTOBUF_UINT32_WRAPPER_TYPE;
            break;
          case "uint64":
          case "fixed64":
            wrapperType = PROTOBUF_UINT64_WRAPPER_TYPE;
            break;
          default:
            wrapperType = PROTOBUF_INT64_WRAPPER_TYPE;
        }
        return useWrapperForNullables && schema.isOptional()
            && (!oneofMember || hasWrapperMarker(schema))
            ? wrapperType : defaultType;
      case FLOAT32:
        return useWrapperForNullables && schema.isOptional()
            && (!oneofMember || hasWrapperMarker(schema))
            ? PROTOBUF_FLOAT_WRAPPER_TYPE : FieldDescriptor.Type.FLOAT.toString().toLowerCase();
      case FLOAT64:
        return useWrapperForNullables && schema.isOptional()
            && (!oneofMember || hasWrapperMarker(schema))
            ? PROTOBUF_DOUBLE_WRAPPER_TYPE : FieldDescriptor.Type.DOUBLE.toString().toLowerCase();
      case BOOLEAN:
        return useWrapperForNullables && schema.isOptional()
            && (!oneofMember || hasWrapperMarker(schema))
            ? PROTOBUF_BOOL_WRAPPER_TYPE : FieldDescriptor.Type.BOOL.toString().toLowerCase();
      case STRING:
        if (schema.parameters() != null) {
          if (schema.parameters().containsKey(GENERALIZED_TYPE_ENUM)) {
            return schema.parameters().get(GENERALIZED_TYPE_ENUM);
          } else if (schema.parameters().containsKey(PROTOBUF_TYPE_ENUM)) {
            return schema.parameters().get(PROTOBUF_TYPE_ENUM);
          }
        }
        return useWrapperForNullables && schema.isOptional()
            && (!oneofMember || hasWrapperMarker(schema))
            ? PROTOBUF_STRING_WRAPPER_TYPE : FieldDescriptor.Type.STRING.toString().toLowerCase();
      case BYTES:
        return useWrapperForNullables && schema.isOptional()
            && (!oneofMember || hasWrapperMarker(schema))
            ? PROTOBUF_BYTES_WRAPPER_TYPE : FieldDescriptor.Type.BYTES.toString().toLowerCase();
      case ARRAY:
        // Array should not occur here
        throw new IllegalArgumentException("Array cannot be nested");
      case MAP:
        return ProtobufSchema.toMapEntry(getUnqualifiedName(ctx, schema.name()));
      case STRUCT:
        String name = getUnqualifiedName(ctx, schema.name());
        if (name.equals(fieldName)) {
          // Can't have message types and fields with same name, add suffix to message type
          name += "Message";
        }
        return name;
      default:
        throw new DataException("Unknown schema type: " + schema.type());
    }
  }

  private boolean isDecimalSchema(Schema schema) {
    return Decimal.LOGICAL_NAME.equals(schema.name());
  }

  private boolean isDateSchema(Schema schema) {
    return Date.LOGICAL_NAME.equals(schema.name());
  }

  private boolean isTimeSchema(Schema schema) {
    return Time.LOGICAL_NAME.equals(schema.name());
  }

  private boolean isTimestampSchema(Schema schema) {
    return Timestamp.LOGICAL_NAME.equals(schema.name());
  }

  private static boolean isUnionSchema(Schema schema) {
    return (schema.name() != null && schema.name().startsWith(PROTOBUF_TYPE_UNION))
        || ConnectUnion.isUnion(schema);
  }

  public SchemaAndValue toConnectData(ProtobufSchema protobufSchema, Message message) {
    if (message == null) {
      return SchemaAndValue.NULL;
    }

    Schema schema = toConnectSchema(protobufSchema);
    return new SchemaAndValue(schema, toConnectData(schema, message));
  }

  // Visible for testing
  @SuppressWarnings("unchecked")
  protected Object toConnectData(Schema schema, Object value) {
    try {
      if (value == null) {
        return null;
      }

      if (schema.name() != null) {
        LogicalTypeConverter logicalConverter = TO_CONNECT_LOGICAL_CONVERTERS.get(schema.name());
        if (logicalConverter != null) {
          return logicalConverter.convert(schema, value);
        }
      }

      Object converted = null;
      switch (schema.type()) {
        case INT8:
          if (value instanceof Message) {
            value = getWrappedValue((Message) value);
          }
          converted = ((Number) value).byteValue();
          break;
        case INT16:
          if (value instanceof Message) {
            value = getWrappedValue((Message) value);
          }
          converted = ((Number) value).shortValue();
          break;
        case INT32:
          if (value instanceof Message) {
            value = getWrappedValue((Message) value);
          }
          if (value instanceof Number) {
            converted = ((Number) value).intValue();
          } else if (value instanceof Enum) {
            converted = ((Enum) value).ordinal();
          } else if (value instanceof EnumValueDescriptor) {
            converted = ((EnumValueDescriptor) value).getNumber();
          }
          break;
        case INT64:
          if (value instanceof Message) {
            value = getWrappedValue((Message) value);
          }
          long longValue;
          if (value instanceof Long) {
            longValue = (Long) value;
          } else {
            longValue = Integer.toUnsignedLong(((Number) value).intValue());
          }
          converted = longValue;
          break;
        case FLOAT32:
          if (value instanceof Message) {
            value = getWrappedValue((Message) value);
          }
          converted = ((Number) value).floatValue();
          break;
        case FLOAT64:
          if (value instanceof Message) {
            value = getWrappedValue((Message) value);
          }
          converted = ((Number) value).doubleValue();
          break;
        case BOOLEAN:
          if (value instanceof Message) {
            value = getWrappedValue((Message) value);
          }
          converted = value;
          break;
        case STRING:
          if (value instanceof Message) {
            value = getWrappedValue((Message) value);
          }
          if (value instanceof String) {
            converted = value;
          } else if (value instanceof CharSequence
              || value instanceof Enum
              || value instanceof EnumValueDescriptor) {
            converted = value.toString();
          } else {
            throw new DataException("Invalid class for string type, expecting String or "
                + "CharSequence but found "
                + value.getClass());
          }
          break;
        case BYTES:
          if (value instanceof Message) {
            value = getWrappedValue((Message) value);
          }
          if (value instanceof byte[]) {
            converted = ByteBuffer.wrap((byte[]) value);
          } else if (value instanceof ByteBuffer) {
            converted = value;
          } else if (value instanceof ByteString) {
            converted = ByteBuffer.wrap(((ByteString) value).toByteArray());
          } else {
            throw new DataException("Invalid class for bytes type, expecting byte[], ByteBuffer, "
                + "or ByteString but found "
                + value.getClass());
          }
          break;
        case ARRAY:
          final Schema elemSchema = schema.valueSchema();
          final Collection<Object> array = (Collection<Object>) value;
          final List<Object> newArray = new ArrayList<>(array.size());
          for (Object elem : array) {
            newArray.add(toConnectData(elemSchema, elem));
          }
          converted = newArray;
          break;
        case MAP:
          final Schema keySchema = schema.keySchema();
          final Schema valueSchema = schema.valueSchema();
          final Collection<? extends Message> map = (Collection<? extends Message>) value;
          final Map<Object, Object> newMap = new HashMap<>();
          for (Message message : map) {
            Descriptor descriptor = message.getDescriptorForType();
            Object elemKey = message.getField(descriptor.findFieldByName(KEY_FIELD));
            Object elemValue = message.getField(descriptor.findFieldByName(VALUE_FIELD));
            newMap.put(toConnectData(keySchema, elemKey), toConnectData(valueSchema, elemValue));
          }
          converted = newMap;
          break;
        case STRUCT:
          final Message message = (Message) value;
          final Struct struct = new Struct(schema.schema());
          final Descriptor descriptor = message.getDescriptorForType();

          List<OneofDescriptor> oneOfDescriptors = descriptor.getRealOneofs();
          int numRealOneOfs = oneOfDescriptors.size();
          for (int i = 0; i < numRealOneOfs; i++) {
            OneofDescriptor oneOfDescriptor = oneOfDescriptors.get(i);
            if (message.hasOneof(oneOfDescriptor)) {
              FieldDescriptor fieldDescriptor = message.getOneofFieldDescriptor(oneOfDescriptor);
              Object obj = message.getField(fieldDescriptor);
              if (obj != null) {
                if (flattenUnions) {
                  setStructField(schema, message, struct, fieldDescriptor);
                } else {
                  setUnionField(schema, message, struct, oneOfDescriptor, fieldDescriptor);
                }
              }
            }
          }

          List<FieldDescriptor> fields = descriptor.getFields();
          int numFields = fields.size();
          for (int i = 0; i < numFields; i++) {
            FieldDescriptor fieldDescriptor = fields.get(i);
            OneofDescriptor oneOfDescriptor = fieldDescriptor.getRealContainingOneof();
            if (oneOfDescriptor != null) {
              // Already added field as oneof
              continue;
            }
            setStructField(schema, message, struct, fieldDescriptor);
          }

          converted = struct;
          break;
        default:
          throw new DataException("Unknown Connect schema type: " + schema.type());
      }

      return converted;
    } catch (ClassCastException e) {
      throw new DataException("Invalid type for " + schema.type() + ": " + value.getClass());
    }
  }

  private Object getWrappedValue(Message message) {
    Descriptor descriptor = message.getDescriptorForType();
    FieldDescriptor fieldDescriptor = descriptor.findFieldByName("value");
    return message.getField(fieldDescriptor);
  }

  private void setUnionField(
      Schema schema,
      Message message,
      Struct result,
      OneofDescriptor oneOfDescriptor,
      FieldDescriptor fieldDescriptor
  ) {
    String unionFieldName = unionFieldName(oneOfDescriptor);
    Field unionField = schema.field(unionFieldName);
    Schema unionSchema = unionField.schema();
    Struct union = new Struct(unionSchema);

    final String fieldName = fieldDescriptor.getName();
    final Field field = unionSchema.field(fieldName);
    Object obj = message.getField(fieldDescriptor);
    union.put(fieldName, toConnectData(field.schema(), obj));

    result.put(unionField, union);
  }

  private String unionFieldName(OneofDescriptor oneofDescriptor) {
    String name = oneofDescriptor.getName();
    if (generateIndexForUnions) {
      name += "_" + oneofDescriptor.getIndex();
    }
    return name;
  }

  private void setStructField(
      Schema schema,
      Message message,
      Struct result,
      FieldDescriptor fieldDescriptor
  ) {
    final String fieldName = fieldDescriptor.getName();
    final Field field = schema.field(fieldName);
    if ((isPrimitiveOrRepeated(fieldDescriptor) && !isOptional(fieldDescriptor))
        || (generateStructForNulls || message.hasField(fieldDescriptor))) {
      Object obj = message.getField(fieldDescriptor);
      result.put(fieldName, toConnectData(field.schema(), obj));
    }
  }

  private boolean isPrimitiveOrRepeated(FieldDescriptor fieldDescriptor) {
    return fieldDescriptor.getType() != FieldDescriptor.Type.MESSAGE
        || fieldDescriptor.isRepeated();
  }

  private boolean isOptional(FieldDescriptor fieldDescriptor) {
    return fieldDescriptor.toProto().getProto3Optional()
        || (supportOptionalForProto2 && hasOptionalKeyword(fieldDescriptor));
  }

  // copied from Descriptors.java since it is not public
  private boolean hasOptionalKeyword(FieldDescriptor fieldDescriptor) {
    return fieldDescriptor.toProto().getProto3Optional()
        || (getEdition(fieldDescriptor.getFile()) == Edition.EDITION_PROTO2
        && fieldDescriptor.isOptional()
        && fieldDescriptor.getContainingOneof() == null);
  }

  // copied from Descriptors.java since it is not public
  private DescriptorProtos.Edition getEdition(FileDescriptor file) {
    switch (file.toProto().getSyntax()) {
      case "editions":
        return file.toProto().getEdition();
      case "proto3":
        return Edition.EDITION_PROTO3;
      default:
        return Edition.EDITION_PROTO2;
    }
  }

  private boolean isProto3Optional(FieldDescriptor fieldDescriptor) {
    return fieldDescriptor.toProto().getProto3Optional();
  }

  public Schema toConnectSchema(ProtobufSchema schema) {
    if (schema == null) {
      return null;
    }
    Pair<String, ProtobufSchema> cacheKey = new Pair<>(schema.name(), schema);
    Schema cachedSchema = toConnectSchemaCache.getIfPresent(cacheKey);
    if (cachedSchema != null) {
      return cachedSchema;
    }
    Descriptor descriptor = schema.toDescriptor();
    ToConnectContext ctx = new ToConnectContext();
    Schema resultSchema = toConnectSchema(ctx, descriptor, schema.version()).build();
    toConnectSchemaCache.put(cacheKey, resultSchema);
    return resultSchema;
  }

  private SchemaBuilder toConnectSchema(
      ToConnectContext ctx, Descriptor descriptor, Integer version) {
    SchemaBuilder builder = null;
    if (useWrapperForRawPrimitives) {
      builder = toUnwrappedSchema(descriptor);
    }
    if (builder == null) {
      builder = SchemaBuilder.struct();
      ctx.put(descriptor.getFullName(), builder);
      String name = enhancedSchemaSupport ? descriptor.getFullName() : descriptor.getName();
      builder.name(name);
      List<OneofDescriptor> oneOfDescriptors = descriptor.getRealOneofs();
      for (OneofDescriptor oneOfDescriptor : oneOfDescriptors) {
        if (flattenUnions) {
          List<FieldDescriptor> fieldDescriptors = oneOfDescriptor.getFields();
          for (FieldDescriptor fieldDescriptor : fieldDescriptors) {
            builder.field(fieldDescriptor.getName(), toConnectSchema(ctx, fieldDescriptor, true));
          }
        } else {
          String unionFieldName = unionFieldName(oneOfDescriptor);
          builder.field(unionFieldName, toConnectSchema(ctx, oneOfDescriptor));
        }
      }
      List<FieldDescriptor> fieldDescriptors = descriptor.getFields();
      for (FieldDescriptor fieldDescriptor : fieldDescriptors) {
        OneofDescriptor oneOfDescriptor = fieldDescriptor.getRealContainingOneof();
        if (oneOfDescriptor != null) {
          // Already added field as oneof
          continue;
        }
        builder.field(fieldDescriptor.getName(), toConnectSchema(ctx, fieldDescriptor));
      }
    }

    if (version != null) {
      builder.version(version);
    }

    return builder;
  }

  private Schema toConnectSchema(ToConnectContext ctx, OneofDescriptor descriptor) {
    SchemaBuilder builder = SchemaBuilder.struct();
    if (generalizedSumTypeSupport) {
      String name = descriptor.getName();
      builder.name(name);
      builder.parameter(GENERALIZED_TYPE_UNION, name);
    } else {
      String name = enhancedSchemaSupport ? descriptor.getFullName() : descriptor.getName();
      builder.name(PROTOBUF_TYPE_UNION_PREFIX + name);
    }
    List<FieldDescriptor> fieldDescriptors = descriptor.getFields();
    for (FieldDescriptor fieldDescriptor : fieldDescriptors) {
      builder.field(fieldDescriptor.getName(), toConnectSchema(ctx, fieldDescriptor, true));
    }
    builder.optional();
    return builder.build();
  }

  private Schema toConnectSchema(ToConnectContext ctx, FieldDescriptor descriptor) {
    return toConnectSchema(ctx, descriptor, false);
  }

  private Schema toConnectSchema(
      ToConnectContext ctx, FieldDescriptor descriptor, boolean oneofMember) {
    SchemaBuilder builder;

    switch (descriptor.getType()) {
      case INT32:
      case SINT32:
      case SFIXED32: {
        if (descriptor.getOptions().hasExtension(MetaProto.fieldMeta)) {
          Meta fieldMeta = descriptor.getOptions().getExtension(MetaProto.fieldMeta);
          Map<String, String> params = fieldMeta.getParamsMap();
          if (params != null) {
            String connectType = params.get(CONNECT_TYPE_PROP);
            if (CONNECT_TYPE_INT8.equals(connectType)) {
              builder = SchemaBuilder.int8();
              break;
            } else if (CONNECT_TYPE_INT16.equals(connectType)) {
              builder = SchemaBuilder.int16();
              break;
            }
          }
        }
        builder = SchemaBuilder.int32();
        if (descriptor.getType() != FieldDescriptor.Type.INT32) {
          builder.parameter(PROTOBUF_TYPE_PROP, descriptor.getType().toString().toLowerCase());
        }
        break;
      }

      case UINT32:
      case FIXED32:
      case INT64:
      case UINT64:
      case SINT64:
      case FIXED64:
      case SFIXED64: {
        builder = SchemaBuilder.int64();
        if (descriptor.getType() != FieldDescriptor.Type.INT64) {
          builder.parameter(PROTOBUF_TYPE_PROP, descriptor.getType().toString().toLowerCase());
        }
        break;
      }

      case FLOAT: {
        builder = SchemaBuilder.float32();
        break;
      }

      case DOUBLE: {
        builder = SchemaBuilder.float64();
        break;
      }

      case BOOL: {
        builder = SchemaBuilder.bool();
        break;
      }

      case STRING:
        builder = SchemaBuilder.string();
        break;

      case BYTES:
        builder = SchemaBuilder.bytes();
        break;

      case ENUM:
        builder = useIntForEnums ? SchemaBuilder.int32() : SchemaBuilder.string();
        EnumDescriptor enumDescriptor = descriptor.getEnumType();
        String name = enhancedSchemaSupport
            ? enumDescriptor.getFullName() : enumDescriptor.getName();
        builder.name(name);
        String paramName = generalizedSumTypeSupport ? GENERALIZED_TYPE_ENUM : PROTOBUF_TYPE_ENUM;
        builder.parameter(paramName, enumDescriptor.getName());
        for (EnumValueDescriptor enumValueDesc : enumDescriptor.getValues()) {
          String enumSymbol = enumValueDesc.getName();
          String enumTag = String.valueOf(enumValueDesc.getNumber());
          builder.parameter(paramName + "." + enumSymbol, enumTag);
        }
        builder.optional();
        break;

      case MESSAGE: {
        String fullName = descriptor.getMessageType().getFullName();
        switch (fullName) {
          case PROTOBUF_DECIMAL_TYPE:
            Integer precision = null;
            int scale = 0;
            if (descriptor.getOptions().hasExtension(MetaProto.fieldMeta)) {
              Meta fieldMeta = descriptor.getOptions().getExtension(MetaProto.fieldMeta);
              Map<String, String> params = fieldMeta.getParamsMap();
              String precisionStr = params.get(PROTOBUF_PRECISION_PROP);
              if (precisionStr != null) {
                try {
                  precision = Integer.parseInt(precisionStr);
                } catch (NumberFormatException e) {
                  // ignore
                }
              }
              String scaleStr = params.get(PROTOBUF_SCALE_PROP);
              if (scaleStr != null) {
                try {
                  scale = Integer.parseInt(scaleStr);
                } catch (NumberFormatException e) {
                  // ignore
                }
              }
            }
            builder = Decimal.builder(scale);
            if (precision != null) {
              builder.parameter(CONNECT_PRECISION_PROP, precision.toString());
            }
            break;
          case PROTOBUF_DATE_TYPE:
            builder = Date.builder();
            break;
          case PROTOBUF_TIME_TYPE:
            builder = Time.builder();
            break;
          case PROTOBUF_TIMESTAMP_TYPE:
            builder = Timestamp.builder();
            break;
          case PROTOBUF_VARIANT_TYPE:
            builder = ConnectVariant.builder();
            break;
          default:
            builder = toUnwrappedOrStructSchema(ctx, descriptor);
            break;
        }
        builder.optional();
        break;
      }

      default:
        throw new DataException("Unknown Connect schema type: " + descriptor.getType());
    }

    if (descriptor.isRepeated() && builder.type() != Schema.Type.MAP) {
      Schema schema = builder.optional().build();
      builder = SchemaBuilder.array(schema);
      builder.optional();
    }

    if (oneofMember) {
      // Union (oneof) members are inherently nullable, since at most one is ever set,
      // so they must be optional regardless of the nullable handling configs.
      builder.optional();
      if (useWrapperForNullables
          && descriptor.getType() == FieldDescriptor.Type.MESSAGE
          && isWrapperType(descriptor.getMessageType())) {
        // The member was a genuine wrapper type that got unwrapped to an optional scalar.
        // Since oneof members are always optional, record this so the write side can re-wrap
        // it (a plain scalar member, which must stay unwrapped, looks identical otherwise).
        builder.parameter(PROTOBUF_TYPE_WRAPPER, Boolean.TRUE.toString());
      }
    } else if (useOptionalForNullables) {
      if (hasOptionalKeyword(descriptor)) {
        builder.optional();
      }
    } else if (!useWrapperForNullables) {
      builder.optional();
    }
    builder.parameter(PROTOBUF_TYPE_TAG, String.valueOf(descriptor.getNumber()));
    return builder.build();
  }

  private boolean isWrapperType(Descriptor descriptor) {
    return toUnwrappedSchema(descriptor) != null;
  }

  private SchemaBuilder toUnwrappedOrStructSchema(
          ToConnectContext ctx, FieldDescriptor descriptor) {
    if (!useWrapperForNullables) {
      return toStructSchema(ctx, descriptor);
    }
    SchemaBuilder builder = toUnwrappedSchema(descriptor.getMessageType());
    return builder != null ? builder : toStructSchema(ctx, descriptor);
  }

  private SchemaBuilder toUnwrappedSchema(Descriptor descriptor) {
    String fullName = descriptor.getFullName();
    switch (fullName) {
      case PROTOBUF_DOUBLE_WRAPPER_TYPE:
        return SchemaBuilder.float64();
      case PROTOBUF_FLOAT_WRAPPER_TYPE:
        return SchemaBuilder.float32();
      case PROTOBUF_INT64_WRAPPER_TYPE:
        return SchemaBuilder.int64();
      case PROTOBUF_UINT64_WRAPPER_TYPE:
        return SchemaBuilder.int64();
      case PROTOBUF_INT32_WRAPPER_TYPE:
        return SchemaBuilder.int32();
      case PROTOBUF_UINT32_WRAPPER_TYPE:
        return SchemaBuilder.int64();
      case PROTOBUF_BOOL_WRAPPER_TYPE:
        return SchemaBuilder.bool();
      case PROTOBUF_STRING_WRAPPER_TYPE:
        return SchemaBuilder.string();
      case PROTOBUF_BYTES_WRAPPER_TYPE:
        return SchemaBuilder.bytes();
      default:
        return null;
    }
  }

  private SchemaBuilder toStructSchema(ToConnectContext ctx, FieldDescriptor descriptor) {
    if (isMapDescriptor(descriptor)) {
      return toMapSchema(ctx, descriptor.getMessageType());
    }
    String fullName = descriptor.getMessageType().getFullName();
    SchemaBuilder builder = ctx.get(fullName);
    if (builder != null) {
      builder = new SchemaWrapper(builder);
    } else {
      builder = toConnectSchema(ctx, descriptor.getMessageType(), null);
    }
    return builder;
  }

  private static boolean isMapDescriptor(
      FieldDescriptor fieldDescriptor
  ) {
    if (!fieldDescriptor.isRepeated()) {
      return false;
    }
    Descriptor descriptor = fieldDescriptor.getMessageType();
    List<FieldDescriptor> fieldDescriptors = descriptor.getFields();
    return descriptor.getName().endsWith(MAP_ENTRY_SUFFIX)
        && fieldDescriptors.size() == 2
        && fieldDescriptors.get(0).getName().equals(KEY_FIELD)
        && fieldDescriptors.get(1).getName().equals(VALUE_FIELD)
        && !fieldDescriptors.get(0).isRepeated()
        && !fieldDescriptors.get(1).isRepeated();
  }

  private SchemaBuilder toMapSchema(ToConnectContext ctx, Descriptor descriptor) {
    List<FieldDescriptor> fieldDescriptors = descriptor.getFields();
    String name = ProtobufSchema.toMapField(
        enhancedSchemaSupport ? descriptor.getFullName() : descriptor.getName());
    return SchemaBuilder.map(toConnectSchema(ctx, fieldDescriptors.get(0)),
        toConnectSchema(ctx, fieldDescriptors.get(1))
    ).name(name);
  }

  /**
   * Split a full dotted-syntax name into a namespace and a single-component name.
   */
  private String[] splitName(String fullName) {
    String[] result = new String[2];
    if (fullName == null || fullName.isEmpty()) {
      result[0] = null;
      result[1] = fullName;
      return result;
    }
    String[] parts = fullName.split("\\.");
    for (int i = 0; i < parts.length; i++) {
      parts[i] = scrubName(parts[i]);
    }
    if (parts.length <= 1) {
      result[0] = null;
      result[1] = parts[0];
    } else {
      result[0] = String.join(".", Arrays.copyOfRange(parts, 0, parts.length - 1));
      result[1] = parts[parts.length - 1];
    }
    return result;
  }

  /**
   * Strip the namespace from a name.
   */
  private String getUnqualifiedName(FromConnectContext ctx, String name) {
    String fullName = getNameOrDefault(ctx, name);
    int indexLastDot = fullName.lastIndexOf('.');
    String result;
    if (indexLastDot >= 0) {
      result = fullName.substring(indexLastDot + 1);
    } else {
      result = fullName;
    }
    return scrubName(result);
  }

  private String scrubName(String name) {
    return scrubInvalidNames ? doScrubName(name) : name;
  }

  // Visible for testing
  protected static String doScrubName(String name) {
    try {
      if (name == null || name.isEmpty()) {
        return name;
      }

      // This function was originally written more simply using regular expressions, but this was
      // observed to significantly cut performance by half when locally sourcing data:
      // https://github.com/confluentinc/schema-registry/issues/2929

      // Fast code path for returning: avoids making a single memory allocation if the name does
      // not need to be modified.
      boolean nameOK = true;
      for (int i = 0, n = name.length(); i < n; i++) {
        char ch = name.charAt(i);
        if ((ch >= 'A' && ch <= 'Z') || (ch >= 'a' && ch <= 'z')
                || (ch >= '0' && ch <= '9') || ch == '_') {
          continue;
        }
        nameOK = false;
      }
      nameOK = nameOK && (name.charAt(0) < '0' || name.charAt(0) > '9') && name.charAt(0) != '_';
      if (nameOK) {
        return name;
      }

      // String needs to be scrubbed
      String encoded = URLEncoder.encode(name, "UTF-8");
      if ((encoded.charAt(0) >= '0' && encoded.charAt(0) <= '9') || encoded.charAt(0) == '_') {
        encoded = "x" + encoded;  // use an arbitrary valid prefix
      }
      StringBuilder sb = new StringBuilder(encoded);
      for (int i = 0, n = sb.length(); i < n; i++) {
        char ch = sb.charAt(i);
        if ((ch >= 'A' && ch <= 'Z') || (ch >= 'a' && ch <= 'z')
                || (ch >= '0' && ch <= '9') || ch == '_') {
          continue;
        }
        sb.setCharAt(i, '_');
      }
      return sb.toString();
    } catch (UnsupportedEncodingException e) {
      return name;
    }
  }

  private String getNameOrDefault(FromConnectContext ctx, String name) {
    return name != null && !name.isEmpty()
           ? name
           : DEFAULT_SCHEMA_NAME + ctx.incrementAndGetNameIndex();
  }

  /**
   * Wraps a SchemaBuilder.
   * The internal builder should never be returned, so that the schema is not built prematurely.
   */
  static class SchemaWrapper extends SchemaBuilder {

    private final SchemaBuilder builder;
    // Parameters that override the ones in builder
    private final Map<String, String> parameters;

    public SchemaWrapper(SchemaBuilder builder) {
      super(Type.STRUCT);
      this.builder = builder;
      this.parameters = new LinkedHashMap<>();
    }

    @Override
    public boolean isOptional() {
      return builder.isOptional();
    }

    @Override
    public SchemaBuilder optional() {
      builder.optional();
      return this;
    }

    @Override
    public SchemaBuilder required() {
      builder.required();
      return this;
    }

    @Override
    public Object defaultValue() {
      return builder.defaultValue();
    }

    @Override
    public SchemaBuilder defaultValue(Object value) {
      builder.defaultValue(value);
      return this;
    }

    @Override
    public String name() {
      return builder.name();
    }

    @Override
    public SchemaBuilder name(String name) {
      builder.name(name);
      return this;
    }

    @Override
    public Integer version() {
      return builder.version();
    }

    @Override
    public SchemaBuilder version(Integer version) {
      builder.version(version);
      return this;
    }

    @Override
    public String doc() {
      return builder.doc();
    }

    @Override
    public SchemaBuilder doc(String doc) {
      builder.doc(doc);
      return this;
    }

    @Override
    public Map<String, String> parameters() {
      Map<String, String> allParameters = new HashMap<>();
      if (builder.parameters() != null) {
        allParameters.putAll(builder.parameters());
      }
      allParameters.putAll(parameters);
      return allParameters;
    }

    @Override
    public SchemaBuilder parameters(Map<String, String> props) {
      parameters.putAll(props);
      return this;
    }

    @Override
    public SchemaBuilder parameter(String propertyName, String propertyValue) {
      parameters.put(propertyName, propertyValue);
      return this;
    }

    @Override
    public Type type() {
      return builder.type();
    }

    @Override
    public List<Field> fields() {
      return builder.fields();
    }

    @Override
    public Field field(String fieldName) {
      return builder.field(fieldName);
    }

    @Override
    public SchemaBuilder field(String fieldName, Schema fieldSchema) {
      builder.field(fieldName, fieldSchema);
      return this;
    }

    @Override
    public Schema keySchema() {
      return builder.keySchema();
    }

    @Override
    public Schema valueSchema() {
      return builder.valueSchema();
    }

    @Override
    public Schema build() {
      // Don't create a ConnectSchema
      return this;
    }

    @Override
    public Schema schema() {
      // Don't create a ConnectSchema
      return this;
    }
  }

  private interface LogicalTypeConverter {
    Object convert(Schema schema, Object value);
  }

  /**
   * Class that holds the context for performing {@code toConnectSchema}
   */
  private static class ToConnectContext {
    private final Map<String, SchemaBuilder> messageToStructMap;

    public ToConnectContext() {
      this.messageToStructMap = new HashMap<>();
    }

    public SchemaBuilder get(String messageName) {
      return messageToStructMap.get(messageName);
    }

    public void put(String messageName, SchemaBuilder builder) {
      messageToStructMap.put(messageName, builder);
    }
  }

  /**
   * Class that holds the context for performing {@code fromConnectSchema}
   */
  private static class FromConnectContext {
    private final Map<MessageDefinition.Builder, Set<String>> messageNames;
    private int defaultSchemaNameIndex = 0;

    public FromConnectContext() {
      this.messageNames = new IdentityHashMap<>();
    }

    public boolean contains(MessageDefinition.Builder parent, String child) {
      // A reference to a type with the same name as the parent is a reference to the parent
      if (parent.getName().equals(child)) {
        return true;
      }
      Set<String> children = messageNames.get(parent);
      if (child == null || children == null) {
        return false;
      }
      return children.contains(child);
    }

    public void add(MessageDefinition.Builder parent, String child) {
      if (child != null) {
        Set<String> children = messageNames.computeIfAbsent(parent, k -> new HashSet<>());
        children.add(child);
      }
    }

    public int incrementAndGetNameIndex() {
      return ++defaultSchemaNameIndex;
    }
  }
}
