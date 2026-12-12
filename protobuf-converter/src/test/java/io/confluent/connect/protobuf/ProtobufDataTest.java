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
import com.google.protobuf.Descriptors;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.EnumValueDescriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.DoubleValue;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.FloatValue;
import com.google.protobuf.Int32Value;
import com.google.protobuf.Int64Value;
import com.google.protobuf.Message;
import com.google.protobuf.StringValue;
import com.google.protobuf.Timestamp;
import com.google.protobuf.UInt32Value;
import com.google.protobuf.util.Timestamps;
import com.squareup.wire.schema.internal.parser.FieldElement;
import com.squareup.wire.schema.internal.parser.MessageElement;
import io.confluent.connect.protobuf.ProtobufData.SchemaWrapper;
import io.confluent.connect.schema.ConnectVariant;
import io.confluent.connect.protobuf.test.KeyValue;
import io.confluent.connect.protobuf.test.KeyValueOptional;
import io.confluent.connect.protobuf.test.KeyValueProto2;
import io.confluent.connect.protobuf.test.KeyValueWrapper;
import io.confluent.connect.protobuf.test.MapReferences.AttributeFieldEntry;
import io.confluent.connect.protobuf.test.MapReferences.MapReferencesMessage;
import io.confluent.connect.protobuf.test.NestedKeyValue;
import io.confluent.connect.protobuf.test.RecursiveKeyValue;
import io.confluent.kafka.schemaregistry.protobuf.ProtobufSchemaUtils;
import io.confluent.kafka.serializers.protobuf.test.DateValueOuterClass;
import io.confluent.kafka.serializers.protobuf.test.DateValueOuterClass.DateValue;
import io.confluent.kafka.serializers.protobuf.test.DecimalValueOuterClass;
import io.confluent.kafka.serializers.protobuf.test.DecimalValueOuterClass.DecimalValue;
import io.confluent.kafka.serializers.protobuf.test.EnumUnionOuter.EnumUnion;
import io.confluent.kafka.serializers.protobuf.test.Int16ValueOuterClass.Int16Value;
import io.confluent.kafka.serializers.protobuf.test.Int8ValueOuterClass.Int8Value;
import io.confluent.kafka.serializers.protobuf.test.TestMessageProtos;
import io.confluent.kafka.serializers.protobuf.test.TimeOfDayValueOuterClass;
import io.confluent.kafka.serializers.protobuf.test.TimeOfDayValueOuterClass.TimeOfDayValue;
import io.confluent.protobuf.type.Decimal;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.LocalTime;
import java.util.TimeZone;
import org.apache.kafka.connect.data.ConnectSchema;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import io.confluent.kafka.schemaregistry.protobuf.ProtobufSchema;
import io.confluent.kafka.serializers.protobuf.ProtobufSchemaAndValue;
import io.confluent.kafka.serializers.protobuf.test.NestedTestProto;
import io.confluent.kafka.serializers.protobuf.test.NestedTestProto.NestedMessage;
import io.confluent.kafka.serializers.protobuf.test.SInt32ValueOuterClass;
import io.confluent.kafka.serializers.protobuf.test.SInt64ValueOuterClass;
import io.confluent.kafka.serializers.protobuf.test.TimestampValueOuterClass;
import io.confluent.kafka.serializers.protobuf.test.TimestampValueOuterClass.TimestampValue;
import io.confluent.kafka.serializers.protobuf.test.UInt32ValueOuterClass;

import static io.confluent.connect.protobuf.ProtobufData.GENERALIZED_TYPE_UNION;
import static io.confluent.connect.protobuf.ProtobufData.PROTOBUF_TYPE_ENUM;
import static io.confluent.connect.protobuf.ProtobufData.PROTOBUF_TYPE_PROP;
import static io.confluent.connect.protobuf.ProtobufData.PROTOBUF_TYPE_TAG;
import static io.confluent.connect.protobuf.ProtobufData.PROTOBUF_TYPE_UNION_PREFIX;
import static io.confluent.connect.protobuf.ProtobufData.PROTOBUF_TYPE_WRAPPER;
import static io.confluent.kafka.serializers.protobuf.test.TimestampValueOuterClass.TimestampValue.newBuilder;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class ProtobufDataTest {

  private static final Logger log = LoggerFactory.getLogger(ProtobufDataTest.class);

  private static Schema OPTIONAL_INT8_SCHEMA = SchemaBuilder.int8()
      .optional()
      .parameter(PROTOBUF_TYPE_TAG, String.valueOf(1))
      .build();
  private static Schema OPTIONAL_INT16_SCHEMA = SchemaBuilder.int16()
      .optional()
      .parameter(PROTOBUF_TYPE_TAG, String.valueOf(1))
      .build();
  private static Schema OPTIONAL_INT32_SCHEMA = SchemaBuilder.int32()
      .optional()
      .parameter(PROTOBUF_TYPE_TAG, String.valueOf(1))
      .build();
  private static Schema OPTIONAL_INT64_SCHEMA = SchemaBuilder.int64()
      .optional()
      .parameter(PROTOBUF_TYPE_TAG, String.valueOf(1))
      .build();
  private static Schema OPTIONAL_FLOAT32_SCHEMA = SchemaBuilder.float32()
      .optional()
      .parameter(PROTOBUF_TYPE_TAG, String.valueOf(1))
      .build();
  private static Schema OPTIONAL_FLOAT64_SCHEMA = SchemaBuilder.float64()
      .optional()
      .parameter(PROTOBUF_TYPE_TAG, String.valueOf(1))
      .build();
  private static Schema OPTIONAL_BOOLEAN_SCHEMA = SchemaBuilder.bool()
      .optional()
      .parameter(PROTOBUF_TYPE_TAG, String.valueOf(1))
      .build();
  private static Schema OPTIONAL_STRING_SCHEMA = SchemaBuilder.string()
      .optional()
      .parameter(PROTOBUF_TYPE_TAG, String.valueOf(1))
      .build();
  private static Schema OPTIONAL_BYTES_SCHEMA = SchemaBuilder.bytes()
      .optional()
      .parameter(PROTOBUF_TYPE_TAG, String.valueOf(1))
      .build();

  private static final String VALUE_FIELD_NAME = "value";

  private SchemaAndValue getExpectedSchemaAndValue(
      Schema fieldSchema,
      Message message,
      Object value
  ) {
    final SchemaBuilder schemaBuilder = SchemaBuilder.struct();
    schemaBuilder.name(message.getDescriptorForType().getName());
    schemaBuilder.field(VALUE_FIELD_NAME, fieldSchema);
    final Schema schema = schemaBuilder.build();
    Struct expectedResult = new Struct(schema);
    expectedResult.put(VALUE_FIELD_NAME, value);
    return new SchemaAndValue(schema, expectedResult);
  }

  private StringValue createStringValueMessage(String messageText) {
    StringValue.Builder builder = StringValue.newBuilder();
    builder.setValue(messageText);
    return builder.build();
  }

  private EnumUnion createEnumUnionWithString() throws ParseException {
    EnumUnion.Builder message = EnumUnion.newBuilder();
    message.setOneId("ID");
    message.setStatus(NestedTestProto.Status.INACTIVE);
    return message.build();
  }

  private EnumUnion createEnumUnionWithSomeStatus() throws ParseException {
    EnumUnion.Builder message = EnumUnion.newBuilder();
    message.setSomeStatus(NestedTestProto.Status.INACTIVE);
    message.setStatus(NestedTestProto.Status.INACTIVE);
    return message.build();
  }

  private NestedMessage createNestedTestProtoStringUserId() throws ParseException {
    return createNestedTestProto(NestedTestProto.UserId.newBuilder()
        .setKafkaUserId("my_user")
        .build());
  }

  private NestedMessage createNestedTestProtoIntUserId() throws ParseException {
    return createNestedTestProto(NestedTestProto.UserId.newBuilder().setOtherUserId(5).build());
  }

  private NestedMessage createNestedTestProto(NestedTestProto.UserId id) throws ParseException {
    NestedMessage.Builder message = NestedMessage.newBuilder();
    message.setUserId(id);
    message.setIsActive(true);
    message.addExperimentsActive("first experiment");
    message.addExperimentsActive("second experiment");
    message.setStatus(NestedTestProto.Status.INACTIVE);
    NestedMessage.InnerMessage.Builder inner = NestedMessage.InnerMessage.newBuilder();
    inner.setId("");
    message.setInner(inner.build());
    SimpleDateFormat sdf = new SimpleDateFormat("yyyy/MM/dd");
    java.util.Date date = sdf.parse("2017/09/18");
    Timestamp timestamp = Timestamps.fromMillis(date.getTime());
    message.setUpdatedAt(timestamp);
    message.putMapType("Hello", "World");
    return message.build();
  }

  private NestedMessage createEmptyNestedTestProto() throws ParseException {
    NestedMessage.Builder message = NestedMessage.newBuilder();
    return message.build();
  }

  private Schema getExpectedNestedTestProtoSchemaStringUserId(boolean useIntForEnums) {
    return getExpectedNestedTestProtoSchema(useIntForEnums);
  }

  private Schema getExpectedNestedTestProtoSchemaIntUserId(boolean useIntForEnums) {
    return getExpectedNestedTestProtoSchema(useIntForEnums);
  }

  private SchemaBuilder getEnumUnionSchemaBuilder() {
    final SchemaBuilder enumUnionBuilder = SchemaBuilder.struct();
    enumUnionBuilder.name("EnumUnion");
    final SchemaBuilder someValBuilder = SchemaBuilder.struct();
    someValBuilder.name("io.confluent.connect.protobuf.Union.some_val");
    someValBuilder.field(
        "one_id",
        SchemaBuilder.string().optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(1)).build()
    );
    someValBuilder.field(
        "other_id",
        SchemaBuilder.int32().optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(2)).build()
    );
    someValBuilder.field(
        "some_status",
        SchemaBuilder.string()
            .name("Status")
            .optional()
            .parameter(PROTOBUF_TYPE_TAG, String.valueOf(3))
            .parameter(PROTOBUF_TYPE_ENUM, "Status")
            .parameter(PROTOBUF_TYPE_ENUM + ".ACTIVE", "0")
            .parameter(PROTOBUF_TYPE_ENUM + ".INACTIVE", "1")
            .build()
    );
    enumUnionBuilder.field("some_val_0", someValBuilder.optional().build());
    enumUnionBuilder.field(
        "status",
        SchemaBuilder.string()
            .name("Status")
            .optional()
            .parameter(PROTOBUF_TYPE_TAG, String.valueOf(4))
            .parameter(PROTOBUF_TYPE_ENUM, "Status")
            .parameter(PROTOBUF_TYPE_ENUM + ".ACTIVE", "0")
            .parameter(PROTOBUF_TYPE_ENUM + ".INACTIVE", "1")
            .build()
    );
    return enumUnionBuilder;
  }

  private SchemaBuilder getEnumUnionSchemaBuilderWithoutIndex() {
    final SchemaBuilder enumUnionBuilder = SchemaBuilder.struct();
    enumUnionBuilder.name("EnumUnion");
    final SchemaBuilder someValBuilder = SchemaBuilder.struct();
    someValBuilder.name("io.confluent.connect.protobuf.Union.some_val");
    someValBuilder.field(
        "one_id",
        SchemaBuilder.string().optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(1)).build()
    );
    someValBuilder.field(
        "other_id",
        SchemaBuilder.int32().optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(2)).build()
    );
    someValBuilder.field(
        "some_status",
        SchemaBuilder.string()
            .name("Status")
            .optional()
            .parameter(PROTOBUF_TYPE_TAG, String.valueOf(3))
            .parameter(PROTOBUF_TYPE_ENUM, "Status")
            .parameter(PROTOBUF_TYPE_ENUM + ".ACTIVE", "0")
            .parameter(PROTOBUF_TYPE_ENUM + ".INACTIVE", "1")
            .build()
    );
    enumUnionBuilder.field("some_val", someValBuilder.optional().build());
    enumUnionBuilder.field(
        "status",
        SchemaBuilder.string()
            .name("Status")
            .optional()
            .parameter(PROTOBUF_TYPE_TAG, String.valueOf(4))
            .parameter(PROTOBUF_TYPE_ENUM, "Status")
            .parameter(PROTOBUF_TYPE_ENUM + ".ACTIVE", "0")
            .parameter(PROTOBUF_TYPE_ENUM + ".INACTIVE", "1")
            .build()
    );
    return enumUnionBuilder;
  }

  private SchemaBuilder getEnumUnionSchemaBuilderFlattened() {
    final SchemaBuilder enumUnionBuilder = SchemaBuilder.struct();
    enumUnionBuilder.name("EnumUnion");
    enumUnionBuilder.field(
        "one_id",
        SchemaBuilder.string().optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(1)).build()
    );
    enumUnionBuilder.field(
        "other_id",
        SchemaBuilder.int32().optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(2)).build()
    );
    enumUnionBuilder.field(
        "some_status",
        SchemaBuilder.string()
            .name("Status")
            .optional()
            .parameter(PROTOBUF_TYPE_TAG, String.valueOf(3))
            .parameter(PROTOBUF_TYPE_ENUM, "Status")
            .parameter(PROTOBUF_TYPE_ENUM + ".ACTIVE", "0")
            .parameter(PROTOBUF_TYPE_ENUM + ".INACTIVE", "1")
            .build()
    );
    enumUnionBuilder.field(
        "status",
        SchemaBuilder.string()
            .name("Status")
            .optional()
            .parameter(PROTOBUF_TYPE_TAG, String.valueOf(4))
            .parameter(PROTOBUF_TYPE_ENUM, "Status")
            .parameter(PROTOBUF_TYPE_ENUM + ".ACTIVE", "0")
            .parameter(PROTOBUF_TYPE_ENUM + ".INACTIVE", "1")
            .build()
    );
    return enumUnionBuilder;
  }

  private SchemaBuilder getEnumUnionSchemaBuilderWithGeneralizedSumTypeSupport() {
    final SchemaBuilder enumUnionBuilder = SchemaBuilder.struct();
    enumUnionBuilder.name("EnumUnion");
    final SchemaBuilder someValBuilder = SchemaBuilder.struct();
    someValBuilder.name("some_val");
    someValBuilder.parameter(GENERALIZED_TYPE_UNION, "some_val");
    someValBuilder.field(
        "one_id",
        SchemaBuilder.string().optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(1)).build()
    );
    someValBuilder.field(
        "other_id",
        SchemaBuilder.int32().optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(2)).build()
    );
    someValBuilder.field(
        "some_status",
        SchemaBuilder.string()
            .name("Status")
            .optional()
            .parameter(PROTOBUF_TYPE_TAG, String.valueOf(3))
            .parameter(ProtobufData.GENERALIZED_TYPE_ENUM, "Status")
            .parameter(ProtobufData.GENERALIZED_TYPE_ENUM + ".ACTIVE", "0")
            .parameter(ProtobufData.GENERALIZED_TYPE_ENUM + ".INACTIVE", "1")
            .build()
    );
    enumUnionBuilder.field("some_val_0", someValBuilder.optional().build());
    enumUnionBuilder.field(
        "status",
        SchemaBuilder.string()
            .name("Status")
            .optional()
            .parameter(PROTOBUF_TYPE_TAG, String.valueOf(4))
            .parameter(ProtobufData.GENERALIZED_TYPE_ENUM, "Status")
            .parameter(ProtobufData.GENERALIZED_TYPE_ENUM + ".ACTIVE", "0")
            .parameter(ProtobufData.GENERALIZED_TYPE_ENUM + ".INACTIVE", "1")
            .build()
    );
    return enumUnionBuilder;
  }

  private Struct getEnumUnionWithString() throws ParseException {
    Schema schema = getEnumUnionSchemaBuilder().build();
    Struct result = new Struct(schema.schema());
    Struct union = new Struct(schema.field("some_val_0").schema());
    union.put("one_id", "ID");
    result.put("some_val_0", union);
    result.put("status", "INACTIVE");
    return result;
  }

  private Struct getEnumUnionWithStringWithoutIndex() throws ParseException {
    Schema schema = getEnumUnionSchemaBuilderWithoutIndex().build();
    Struct result = new Struct(schema.schema());
    Struct union = new Struct(schema.field("some_val").schema());
    union.put("one_id", "ID");
    result.put("some_val", union);
    result.put("status", "INACTIVE");
    return result;
  }

  private Struct getEnumUnionWithStringFlattened() throws ParseException {
    Schema schema = getEnumUnionSchemaBuilderFlattened().build();
    Struct result = new Struct(schema.schema());
    result.put("one_id", "ID");
    result.put("status", "INACTIVE");
    return result;
  }

  private Struct getEnumUnionWithStringWithGeneralizedSumTypeSupport() throws ParseException {
    Schema schema = getEnumUnionSchemaBuilderWithGeneralizedSumTypeSupport().build();
    Struct result = new Struct(schema.schema());
    Struct union = new Struct(schema.field("some_val_0").schema());
    union.put("one_id", "ID");
    result.put("some_val_0", union);
    result.put("status", "INACTIVE");
    return result;
  }

  private Struct getEnumUnionWithSomeStatus() throws ParseException {
    Schema schema = getEnumUnionSchemaBuilder().build();
    Struct result = new Struct(schema.schema());
    Struct union = new Struct(schema.field("some_val_0").schema());
    union.put("some_status", "INACTIVE");
    result.put("some_val_0", union);
    result.put("status", "INACTIVE");
    return result;
  }

  private Struct getEnumUnionWithSomeStatusWithGeneralizedSumTypeSupport() throws ParseException {
    Schema schema = getEnumUnionSchemaBuilderWithGeneralizedSumTypeSupport().build();
    Struct result = new Struct(schema.schema());
    Struct union = new Struct(schema.field("some_val_0").schema());
    union.put("some_status", "INACTIVE");
    result.put("some_val_0", union);
    result.put("status", "INACTIVE");
    return result;
  }

  private SchemaBuilder getComplexTypeSchemaBuilder() {
    final SchemaBuilder complexTypeBuilder = SchemaBuilder.struct();
    complexTypeBuilder.name("ComplexType");
    final SchemaBuilder someValBuilder = SchemaBuilder.struct();
    someValBuilder.name(PROTOBUF_TYPE_UNION_PREFIX + "some_val");
    someValBuilder.field(
        "one_id",
        SchemaBuilder.string().optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(1)).build()
    );
    someValBuilder.field(
        "other_id",
        SchemaBuilder.int32().optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(2)).build()
    );
    complexTypeBuilder.field("some_val_0", someValBuilder.optional().build());
    complexTypeBuilder.field(
        "is_active",
        SchemaBuilder.bool().optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(3)).build()
    );
    return complexTypeBuilder;
  }

  private SchemaBuilder getInnerMessageSchemaBuilder() {
    final SchemaBuilder innerMessageBuilder = SchemaBuilder.struct();
    innerMessageBuilder.name("InnerMessage");
    innerMessageBuilder.field(
        "id",
      SchemaBuilder.string().optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(1)).build()
    );
    innerMessageBuilder.field(
        "ids",
        SchemaBuilder.array(SchemaBuilder.int32().optional().build())
            .optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(2)).build()
    );
    return innerMessageBuilder;
  }

  private Schema getExpectedNestedTestProtoSchema() {
    return getExpectedNestedTestProtoSchema(false);
  }

  private Schema getExpectedNestedTestProtoSchema(boolean useIntForEnums) {
    final SchemaBuilder builder = SchemaBuilder.struct();
    builder.name("NestedMessage");
    final SchemaBuilder userIdBuilder = SchemaBuilder.struct();
    userIdBuilder.name("UserId");
    final SchemaBuilder idBuilder = SchemaBuilder.struct();
    idBuilder.name(PROTOBUF_TYPE_UNION_PREFIX + "user_id");
    idBuilder.field(
        "kafka_user_id",
        SchemaBuilder.string().optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(1)).build()
    );
    idBuilder.field(
        "other_user_id",
        SchemaBuilder.int32().optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(2)).build()
    );
    final SchemaBuilder messageIdBuilder = SchemaBuilder.struct();
    messageIdBuilder.name("MessageId");
    messageIdBuilder.field(
        "id",
        SchemaBuilder.string().optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(1)).build()
    );
    idBuilder.field(
        "another_id",
        messageIdBuilder.optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(3)).build()
    );
    userIdBuilder.field("user_id_0", idBuilder.optional().build());
    builder.field(
        "user_id",
        userIdBuilder.optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(1)).build()
    );
    builder.field(
        "is_active",
        SchemaBuilder.bool().optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(2)).build()
    );
    builder.field(
        "experiments_active",
        SchemaBuilder.array(SchemaBuilder.string().optional().build())
            .optional()
            .parameter(PROTOBUF_TYPE_TAG, String.valueOf(3))
            .build()
    );
    builder.field(
        "updated_at",
        org.apache.kafka.connect.data.Timestamp.builder()
            .optional()
            .parameter(PROTOBUF_TYPE_TAG, String.valueOf(4))
            .build()
    );
    SchemaBuilder enumBuilder = useIntForEnums ? SchemaBuilder.int32() : SchemaBuilder.string();
    builder.field("status",
        enumBuilder
            .name("Status")
            .optional()
            .parameter(PROTOBUF_TYPE_TAG, String.valueOf(5))
            .parameter(ProtobufData.PROTOBUF_TYPE_ENUM, "Status")
            .parameter(ProtobufData.PROTOBUF_TYPE_ENUM_PREFIX + "ACTIVE", "0")
            .parameter(ProtobufData.PROTOBUF_TYPE_ENUM_PREFIX + "INACTIVE", "1")
            .build()
    );
    builder.field(
        "complex_type",
        getComplexTypeSchemaBuilder().optional()
            .parameter(PROTOBUF_TYPE_TAG, String.valueOf(6))
            .build()
    );
    builder.field("map_type",
        SchemaBuilder.map(
            OPTIONAL_STRING_SCHEMA,
            SchemaBuilder.string()
                .optional()
                .parameter(PROTOBUF_TYPE_TAG, String.valueOf(2))
                .build()
        ).name("map_type").optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(7)).build()
    );
    builder.field(
        "inner",
        getInnerMessageSchemaBuilder().optional()
            .parameter(PROTOBUF_TYPE_TAG, String.valueOf(8))
            .build()
    );
    return builder.build();
  }

  private Map<String, String> getTestKeyValueMap() {
    Map<String, String> result = new HashMap<>();
    result.put("Hello", "World");
    return result;
  }

  private Struct getExpectedNestedProtoResultStringUserId(boolean useIntForEnums) throws ParseException {
    Schema schema = getExpectedNestedTestProtoSchemaStringUserId(useIntForEnums);
    Struct result = new Struct(schema.schema());
    Struct userId = new Struct(schema.field("user_id").schema());
    Struct union = new Struct(schema.field("user_id").schema().field("user_id_0").schema());
    union.put("kafka_user_id", "my_user");
    userId.put("user_id_0", union);
    result.put("user_id", userId);
    result.put("is_active", true);

    SimpleDateFormat sdf = new SimpleDateFormat("yyyy/MM/dd");
    java.util.Date date = sdf.parse("2017/09/18");
    result.put("updated_at", date);

    List<String> experiments = new ArrayList<>();
    experiments.add("first experiment");
    experiments.add("second experiment");
    result.put("experiments_active", experiments);

    result.put("status", useIntForEnums ? 1 : "INACTIVE");
    result.put("map_type", getTestKeyValueMap());

    Struct inner = new Struct(schema.field("inner").schema());
    inner.put("id", "");
    inner.put("ids", new ArrayList<>());
    result.put("inner", inner);
    return result;
  }

  private Struct getExpectedNestedTestProtoResultIntUserId(boolean useIntForEnums) throws ParseException {
    Schema schema = getExpectedNestedTestProtoSchemaIntUserId(useIntForEnums);
    Struct result = new Struct(schema.schema());
    Struct userId = new Struct(schema.field("user_id").schema());
    Struct union = new Struct(schema.field("user_id").schema().field("user_id_0").schema());
    union.put("other_user_id", 5);
    userId.put("user_id_0", union);
    result.put("user_id", userId);
    result.put("is_active", true);

    SimpleDateFormat sdf = new SimpleDateFormat("yyyy/MM/dd");
    java.util.Date date = sdf.parse("2017/09/18");
    result.put("updated_at", date);

    List<String> experiments = new ArrayList<>();
    experiments.add("first experiment");
    experiments.add("second experiment");
    result.put("experiments_active", experiments);

    result.put("status", useIntForEnums ? 1 : "INACTIVE");
    result.put("map_type", getTestKeyValueMap());

    Struct inner = new Struct(schema.field("inner").schema());
    inner.put("id", "");
    inner.put("ids", new ArrayList<>());
    result.put("inner", inner);
    return result;
  }

  private Struct getExpectedEmptyNestedTestProtoResult() throws ParseException {
    Schema schema = getExpectedNestedTestProtoSchema();
    Struct result = new Struct(schema.schema());
    result.put("is_active", false);

    List<String> experiments = new ArrayList<>();
    result.put("experiments_active", experiments);

    result.put("status", "ACTIVE");
    result.put("map_type", new HashMap<>());

    return result;
  }

  private NestedTestProto.ComplexType createProtoDefaultOneOf() throws ParseException {
    NestedTestProto.ComplexType.Builder complexTypeBuilder =
        NestedTestProto.ComplexType.newBuilder();
    complexTypeBuilder.setOtherId(0);
    return complexTypeBuilder.build();
  }

  private NestedTestProto.ComplexType createProtoMultipleSetOneOf() throws ParseException {
    NestedTestProto.ComplexType.Builder complexTypeBuilder =
        NestedTestProto.ComplexType.newBuilder();
    complexTypeBuilder.setOneId("asdf");
    complexTypeBuilder.setOtherId(0);
    return complexTypeBuilder.build();
  }

  private Struct getExpectedComplexTypeProtoWithDefaultOneOf() {
    Schema schema = getComplexTypeSchemaBuilder().build();
    Struct result = new Struct(schema.schema());
    Struct union = new Struct(schema.field("some_val_0").schema());
    union.put("other_id", 0);
    result.put("some_val_0", union);
    result.put("is_active", false);
    return result;
  }

  private void assertSchemasEqual(Schema expectedSchema, Schema actualSchema) {
    assertEquals(expectedSchema.isOptional(), actualSchema.isOptional());
    assertEquals(expectedSchema.version(), actualSchema.version());
    assertEquals(expectedSchema.name(), actualSchema.name());
    assertEquals(expectedSchema.doc(), actualSchema.doc());
    assertEquals(expectedSchema.type(), actualSchema.type());
    assertEquals(expectedSchema.defaultValue(), actualSchema.defaultValue());
    assertEquals(expectedSchema.parameters(), actualSchema.parameters());

    if (expectedSchema.type() == Schema.Type.STRUCT) {
      assertEquals(expectedSchema.fields().size(), actualSchema.fields().size());
      for (int i = 0; i < expectedSchema.fields().size(); ++i) {
        Field expectedField = expectedSchema.fields().get(i);
        Field actualField = actualSchema.field(expectedField.name());
        assertSchemasEqual(expectedField.schema(), actualField.schema());
      }
    } else if (expectedSchema.type() == Schema.Type.ARRAY) {
      assertSchemasEqual(expectedSchema.valueSchema(), actualSchema.valueSchema());
    } else if (expectedSchema.type() == Schema.Type.MAP) {
      assertSchemasEqual(expectedSchema.keySchema(), actualSchema.keySchema());
      assertSchemasEqual(expectedSchema.valueSchema(), actualSchema.valueSchema());
    }
  }

  private SchemaAndValue getSchemaAndValue(Message message) throws Exception {
    return getSchemaAndValue(message, false);
  }

  private SchemaAndValue getSchemaAndValue(Message message, boolean wrapperForRawPrimitives) throws Exception {
    ProtobufDataConfig protobufDataConfig = new ProtobufDataConfig.Builder()
        .with(ProtobufDataConfig.WRAPPER_FOR_RAW_PRIMITIVES_CONFIG, wrapperForRawPrimitives)
        .build();
    ProtobufData protobufData = new ProtobufData(protobufDataConfig);
    return getSchemaAndValue(protobufData, message);
  }

  private SchemaAndValue getSchemaAndValue(ProtobufData protobufData, Message message) throws Exception {
    ProtobufSchema protobufSchema = new ProtobufSchema(message.getDescriptorForType());
    DynamicMessage dynamicMessage = DynamicMessage.parseFrom(
            protobufSchema.toDescriptor(),
            message.toByteArray()
    );
    SchemaAndValue schemaAndValue = protobufData.toConnectData(protobufSchema, dynamicMessage);
    if (schemaAndValue.schema() != null) {
      ConnectSchema.validateValue(schemaAndValue.schema(), schemaAndValue.value());
    }
    return schemaAndValue;
  }

  @Test
  public void testToConnectDataWithNestedProtobufMessageAndStringUserId() throws Exception {
    NestedMessage message = createNestedTestProtoStringUserId();
    SchemaAndValue result = getSchemaAndValue(message);
    Schema expectedSchema = getExpectedNestedTestProtoSchemaStringUserId(false);
    assertSchemasEqual(expectedSchema, result.schema());
    Struct expected = getExpectedNestedProtoResultStringUserId(false);
    assertEquals(expected, result.value());
  }

  @Test
  public void testToConnectDataWithNestedProtobufMessageAndStringUserIdWithIntEnums() throws Exception {
    NestedMessage message = createNestedTestProtoStringUserId();
    ProtobufDataConfig protobufDataConfig = new ProtobufDataConfig.Builder()
        .with(ProtobufDataConfig.INT_FOR_ENUMS_CONFIG, true)
        .build();
    ProtobufData protobufData = new ProtobufData(protobufDataConfig);
    SchemaAndValue result = getSchemaAndValue(protobufData, message);
    Schema expectedSchema = getExpectedNestedTestProtoSchemaStringUserId(true);
    assertSchemasEqual(expectedSchema, result.schema());
    Struct expected = getExpectedNestedProtoResultStringUserId(true);
    assertEquals(expected, result.value());
  }

  @Test
  public void testToConnectDataWithNestedProtobufMessageAndIntUserId() throws Exception {
    NestedMessage message = createNestedTestProtoIntUserId();
    SchemaAndValue result = getSchemaAndValue(message);
    Schema expectedSchema = getExpectedNestedTestProtoSchemaIntUserId(false);
    assertSchemasEqual(expectedSchema, result.schema());
    Struct expected = getExpectedNestedTestProtoResultIntUserId(false);
    assertSchemasEqual(expected.schema(), ((Struct) result.value()).schema());
    assertEquals(expected.schema(), ((Struct) result.value()).schema());
    assertEquals(expected, result.value());
  }

  @Test
  public void testToConnectDataWithNestedProtobufMessageAndIntUserIdWithIntEnums() throws Exception {
    NestedMessage message = createNestedTestProtoIntUserId();
    ProtobufDataConfig protobufDataConfig = new ProtobufDataConfig.Builder()
        .with(ProtobufDataConfig.INT_FOR_ENUMS_CONFIG, true)
        .build();
    ProtobufData protobufData = new ProtobufData(protobufDataConfig);
    SchemaAndValue result = getSchemaAndValue(protobufData, message);
    Schema expectedSchema = getExpectedNestedTestProtoSchemaIntUserId(true);
    assertSchemasEqual(expectedSchema, result.schema());
    Struct expected = getExpectedNestedTestProtoResultIntUserId(true);
    assertSchemasEqual(expected.schema(), ((Struct) result.value()).schema());
    assertEquals(expected.schema(), ((Struct) result.value()).schema());
    assertEquals(expected, result.value());
  }

  @Test
  public void testToConnectDataWithEmptyNestedProtobufMessage() throws Exception {
    NestedMessage message = createEmptyNestedTestProto();
    SchemaAndValue result = getSchemaAndValue(message);
    Schema expectedSchema = getExpectedNestedTestProtoSchema();
    assertSchemasEqual(expectedSchema, result.schema());
    Struct expected = getExpectedEmptyNestedTestProtoResult();
    assertSchemasEqual(expected.schema(), ((Struct) result.value()).schema());
    assertEquals(expected.schema(), ((Struct) result.value()).schema());
    assertEquals(expected, result.value());
  }

  @Test
  public void testToConnectDataDefaultOneOf() throws Exception {
    Schema schema = getComplexTypeSchemaBuilder().build();
    NestedTestProto.ComplexType message = createProtoDefaultOneOf();
    SchemaAndValue result = getSchemaAndValue(message);
    assertSchemasEqual(schema, result.schema());
    assertEquals(new SchemaAndValue(schema, getExpectedComplexTypeProtoWithDefaultOneOf()), result);
  }

  @Test
  public void testToConnectDataDefaultOneOfCannotHaveTwoOneOfsSet() throws Exception {
    Schema schema = getComplexTypeSchemaBuilder().build();
    NestedTestProto.ComplexType message = createProtoMultipleSetOneOf();
    SchemaAndValue result = getSchemaAndValue(message);
    assertSchemasEqual(schema, result.schema());
    assertEquals(new SchemaAndValue(schema, getExpectedComplexTypeProtoWithDefaultOneOf()), result);
  }

  @Test
  public void testToConnectEnumUnionWithString() throws Exception {
    EnumUnion message = createEnumUnionWithString();
    SchemaAndValue result = getSchemaAndValue(message);
    Schema expectedSchema = getEnumUnionSchemaBuilder().build();
    assertSchemasEqual(expectedSchema, result.schema());
    Struct expected = getEnumUnionWithString();
    assertEquals(expected, result.value());
  }

  @Test
  public void testToConnectEnumUnionWithStringWithoutIndex() throws Exception {
    EnumUnion message = createEnumUnionWithString();
    ProtobufDataConfig protobufDataConfig = new ProtobufDataConfig.Builder()
        .with(ProtobufDataConfig.GENERATE_INDEX_FOR_UNIONS_CONFIG, "false")
        .build();
    ProtobufData protobufData = new ProtobufData(protobufDataConfig);
    SchemaAndValue result = getSchemaAndValue(protobufData, message);
    Schema expectedSchema = getEnumUnionSchemaBuilderWithoutIndex().build();
    assertSchemasEqual(expectedSchema, result.schema());
    Struct expected = getEnumUnionWithStringWithoutIndex();
    assertEquals(expected, result.value());
  }

  @Test
  public void testToConnectEnumUnionWithStringFlattened() throws Exception {
    EnumUnion message = createEnumUnionWithString();
    ProtobufDataConfig protobufDataConfig = new ProtobufDataConfig.Builder()
        .with(ProtobufDataConfig.FLATTEN_UNIONS_CONFIG, "true")
        .build();
    ProtobufData protobufData = new ProtobufData(protobufDataConfig);
    SchemaAndValue result = getSchemaAndValue(protobufData, message);
    Schema expectedSchema = getEnumUnionSchemaBuilderFlattened().build();
    assertSchemasEqual(expectedSchema, result.schema());
    Struct expected = getEnumUnionWithStringFlattened();
    assertEquals(expected, result.value());
  }

  @Test
  public void testToConnectEnumUnionWithStringWithGeneralizedSumTypeSupport() throws Exception {
    EnumUnion message = createEnumUnionWithString();
    ProtobufDataConfig protobufDataConfig = new ProtobufDataConfig.Builder()
        .with(ProtobufDataConfig.GENERALIZED_SUM_TYPE_SUPPORT_CONFIG, "true")
        .build();
    ProtobufData protobufData = new ProtobufData(protobufDataConfig);
    SchemaAndValue result = getSchemaAndValue(protobufData, message);
    Schema expectedSchema = getEnumUnionSchemaBuilderWithGeneralizedSumTypeSupport().build();
    assertSchemasEqual(expectedSchema, result.schema());
    Struct expected = getEnumUnionWithStringWithGeneralizedSumTypeSupport();
    assertEquals(expected, result.value());
  }

  @Test
  public void testToConnectEnumUnionWithSomeStatus() throws Exception {
    EnumUnion message = createEnumUnionWithSomeStatus();
    SchemaAndValue result = getSchemaAndValue(message);
      Schema expectedSchema = getEnumUnionSchemaBuilder().build();
      assertSchemasEqual(expectedSchema, result.schema());
      Struct expected = getEnumUnionWithSomeStatus();
      assertEquals(expected, result.value());
    }

  @Test
  public void testToConnectEnumUnionWithSomeStatusWithGeneralizedSumTypeSupport() throws Exception {
    EnumUnion message = createEnumUnionWithSomeStatus();
    ProtobufDataConfig protobufDataConfig = new ProtobufDataConfig.Builder()
        .with(ProtobufDataConfig.GENERALIZED_SUM_TYPE_SUPPORT_CONFIG, "true")
        .build();
    ProtobufData protobufData = new ProtobufData(protobufDataConfig);
    SchemaAndValue result = getSchemaAndValue(protobufData, message);
    Schema expectedSchema = getEnumUnionSchemaBuilderWithGeneralizedSumTypeSupport().build();
    assertSchemasEqual(expectedSchema, result.schema());
    Struct expected = getEnumUnionWithSomeStatusWithGeneralizedSumTypeSupport();
    assertEquals(expected, result.value());
  }

  // Data Conversion tests

  @Test
  public void testToConnectNestedNull() throws Exception {
    NestedKeyValue.NestedKeyValueMessage.Builder builder = NestedKeyValue.NestedKeyValueMessage.newBuilder();
    NestedKeyValue.NestedKeyValueMessage message = builder.build();

    ProtobufDataConfig protobufDataConfig = new ProtobufDataConfig.Builder()
            .with(ProtobufDataConfig.WRAPPER_FOR_RAW_PRIMITIVES_CONFIG, true)
            .with(ProtobufDataConfig.GENERATE_STRUCT_FOR_NULLS_CONFIG, true)
            .build();
    ProtobufData protobufData = new ProtobufData(protobufDataConfig);
    SchemaAndValue result = getSchemaAndValue(protobufData, message);

    Schema schema = result.schema();
    Struct value = (Struct) result.value();

    assertNotNull(value.get(schema.field("wrapper_field").schema().field("nested_field")));
  }

  @Test
  public void testToConnectNestedNullNegative() throws Exception {
    NestedKeyValue.NestedKeyValueMessage.Builder builder = NestedKeyValue.NestedKeyValueMessage.newBuilder();
    NestedKeyValue.NestedKeyValueMessage message = builder.build();

    ProtobufDataConfig protobufDataConfig = new ProtobufDataConfig.Builder()
            .with(ProtobufDataConfig.WRAPPER_FOR_RAW_PRIMITIVES_CONFIG, true)
            .with(ProtobufDataConfig.GENERATE_STRUCT_FOR_NULLS_CONFIG, false)
            .build();
    ProtobufData protobufData = new ProtobufData(protobufDataConfig);
    SchemaAndValue result = getSchemaAndValue(protobufData, message);

    Schema schema = result.schema();
    Struct value = (Struct) result.value();

    assertNull(value.get(schema.field("wrapper_field").schema().field("nested_field")));
  }

  @Test
  public void testToConnectNull() {
    ProtobufData protobufData = new ProtobufData();
    Schema schema = OPTIONAL_BOOLEAN_SCHEMA.schema();
    assertNull(protobufData.toConnectData(schema, null));

    assertNull(protobufData.toConnectData((Schema) null, null));
  }

  @Test
  public void testToConnectBoolean() throws Exception {
    Boolean expectedValue = true;
    BoolValue.Builder builder = BoolValue.newBuilder();
    builder.setValue(expectedValue);
    BoolValue message = builder.build();
    SchemaAndValue result = getSchemaAndValue(message, true);
    assertEquals(
        new SchemaAndValue(Schema.BOOLEAN_SCHEMA, expectedValue),
        result
    );
  }

  @Test
  public void testToConnectBooleanStruct() throws Exception {
    Boolean expectedValue = true;
    BoolValue.Builder builder = BoolValue.newBuilder();
    builder.setValue(expectedValue);
    BoolValue message = builder.build();
    SchemaAndValue result = getSchemaAndValue(message);
    assertEquals(
        getExpectedSchemaAndValue(OPTIONAL_BOOLEAN_SCHEMA, message, expectedValue),
        result
    );
  }

  @Test
  public void testToConnectInt8Struct() throws Exception {
    Byte expectedValue = 12;
    Int8Value.Builder builder = Int8Value.newBuilder();
    builder.setValue(expectedValue);
    Int8Value message = builder.build();
    SchemaAndValue result = getSchemaAndValue(message);
    assertEquals(getExpectedSchemaAndValue(OPTIONAL_INT8_SCHEMA, message, expectedValue), result);
  }

  @Test
  public void testToConnectInt16Struct() throws Exception {
    Short expectedValue = 12;
    Int16Value.Builder builder = Int16Value.newBuilder();
    builder.setValue(expectedValue);
    Int16Value message = builder.build();
    SchemaAndValue result = getSchemaAndValue(message);
    assertEquals(getExpectedSchemaAndValue(OPTIONAL_INT16_SCHEMA, message, expectedValue), result);
  }

  @Test
  public void testToConnectInt32() throws Exception {
    Integer expectedValue = 12;
    Int32Value.Builder builder = Int32Value.newBuilder();
    builder.setValue(expectedValue);
    Int32Value message = builder.build();
    SchemaAndValue result = getSchemaAndValue(message, true);
    assertEquals(new SchemaAndValue(Schema.INT32_SCHEMA, expectedValue), result);
  }

  @Test
  public void testToConnectInt32Struct() throws Exception {
    Integer expectedValue = 12;
    Int32Value.Builder builder = Int32Value.newBuilder();
    builder.setValue(expectedValue);
    Int32Value message = builder.build();
    SchemaAndValue result = getSchemaAndValue(message);
    assertEquals(getExpectedSchemaAndValue(OPTIONAL_INT32_SCHEMA, message, expectedValue), result);
  }

  @Test
  public void testToConnectInt32With0() throws Exception {
    Integer expectedValue = 0;
    Int32Value.Builder builder = Int32Value.newBuilder();
    builder.setValue(expectedValue);
    Int32Value message = builder.build();
    SchemaAndValue result = getSchemaAndValue(message, true);
    assertEquals(new SchemaAndValue(Schema.INT32_SCHEMA, expectedValue), result);
  }

  @Test
  public void testToConnectInt32StructWith0() throws Exception {
    Integer expectedValue = 0;
    Int32Value.Builder builder = Int32Value.newBuilder();
    builder.setValue(expectedValue);
    Int32Value message = builder.build();
    SchemaAndValue result = getSchemaAndValue(message);
    assertEquals(getExpectedSchemaAndValue(OPTIONAL_INT32_SCHEMA, message, expectedValue), result);
  }

  @Test
  public void testToConnectInt32StructWithSint32() throws Exception {
    int expectedValue = 12;
    SInt32ValueOuterClass.SInt32Value.Builder builder =
        SInt32ValueOuterClass.SInt32Value.newBuilder();
    builder.setValue(expectedValue);
    SInt32ValueOuterClass.SInt32Value message = builder.build();
    SchemaAndValue result = getSchemaAndValue(message);
    Schema sint32Schema = SchemaBuilder.int32()
        .optional()
        .parameter(PROTOBUF_TYPE_TAG, String.valueOf(1))
        .parameter(PROTOBUF_TYPE_PROP, "sint32")
        .build();
    assertEquals(getExpectedSchemaAndValue(sint32Schema, message, expectedValue), result);
  }

  @Test
  public void testToConnectInt32StructWithUInt32() throws Exception {
    final Long UNSIGNED_RESULT = 4294967295L;
    Integer expectedValue = -1;
    UInt32ValueOuterClass.UInt32Value.Builder builder =
        UInt32ValueOuterClass.UInt32Value.newBuilder();
    builder.setValue(expectedValue);
    UInt32ValueOuterClass.UInt32Value message = builder.build();
    SchemaAndValue result = getSchemaAndValue(message);
    Schema schema = SchemaBuilder.int64()
        .optional()
        .parameter(PROTOBUF_TYPE_TAG, String.valueOf(1))
        .parameter(PROTOBUF_TYPE_PROP, "uint32")
        .build();
    assertEquals(
        getExpectedSchemaAndValue(schema, message, UNSIGNED_RESULT),
        result
    );
  }

  @Test
  public void testToConnectInt64() throws Exception {
    Long expectedValue = 12L;
    Int64Value.Builder builder = Int64Value.newBuilder();
    builder.setValue(expectedValue);
    Int64Value message = builder.build();
    SchemaAndValue result = getSchemaAndValue(message, true);
    assertEquals(new SchemaAndValue(Schema.INT64_SCHEMA, expectedValue), result);
  }

  @Test
  public void testToConnectInt64Struct() throws Exception {
    Long expectedValue = 12L;
    Int64Value.Builder builder = Int64Value.newBuilder();
    builder.setValue(expectedValue);
    Int64Value message = builder.build();
    SchemaAndValue result = getSchemaAndValue(message);
    assertEquals(getExpectedSchemaAndValue(OPTIONAL_INT64_SCHEMA, message, expectedValue), result);
  }

  @Test
  public void testToConnectSInt64Struct() throws Exception {
    Long expectedValue = 12L;
    SInt64ValueOuterClass.SInt64Value.Builder builder =
        SInt64ValueOuterClass.SInt64Value.newBuilder();
    builder.setValue(expectedValue);
    SInt64ValueOuterClass.SInt64Value message = builder.build();
    SchemaAndValue result = getSchemaAndValue(message);
    Schema sint64Schema = SchemaBuilder.int64()
        .optional()
        .parameter(PROTOBUF_TYPE_TAG, String.valueOf(1))
        .parameter(PROTOBUF_TYPE_PROP, "sint64")
        .build();
    assertEquals(getExpectedSchemaAndValue(sint64Schema, message, expectedValue), result);
  }

  @Test
  public void testToConnectFloat32() throws Exception {
    Float expectedValue = 12.f;
    FloatValue.Builder builder = FloatValue.newBuilder();
    builder.setValue(expectedValue);
    FloatValue message = builder.build();
    SchemaAndValue result = getSchemaAndValue(message, true);
    assertEquals(
        new SchemaAndValue(Schema.FLOAT32_SCHEMA, expectedValue),
        result
    );
  }

  @Test
  public void testToConnectFloat32Struct() throws Exception {
    Float expectedValue = 12.f;
    FloatValue.Builder builder = FloatValue.newBuilder();
    builder.setValue(expectedValue);
    FloatValue message = builder.build();
    SchemaAndValue result = getSchemaAndValue(message);
    assertEquals(
        getExpectedSchemaAndValue(OPTIONAL_FLOAT32_SCHEMA, message, expectedValue),
        result
    );
  }

  @Test
  public void testToConnectFloat64() throws Exception {
    Double expectedValue = 12.0;
    DoubleValue.Builder builder = DoubleValue.newBuilder();
    builder.setValue(expectedValue);
    DoubleValue message = builder.build();
    SchemaAndValue result = getSchemaAndValue(message, true);
    assertEquals(
        new SchemaAndValue(Schema.FLOAT64_SCHEMA, expectedValue),
        result
    );
  }

  @Test
  public void testToConnectFloat64Struct() throws Exception {
    Double expectedValue = 12.0;
    DoubleValue.Builder builder = DoubleValue.newBuilder();
    builder.setValue(expectedValue);
    DoubleValue message = builder.build();
    SchemaAndValue result = getSchemaAndValue(message);
    assertEquals(
        getExpectedSchemaAndValue(OPTIONAL_FLOAT64_SCHEMA, message, expectedValue),
        result
    );
  }

  @Test
  public void testToConnectString() throws Exception {
    String expectedValue = "Hello";
    StringValue message = createStringValueMessage(expectedValue);
    SchemaAndValue result = getSchemaAndValue(message, true);
    assertEquals(new SchemaAndValue(Schema.STRING_SCHEMA, expectedValue), result);
  }

  @Test
  public void testToConnectStringStruct() throws Exception {
    String expectedValue = "Hello";
    StringValue message = createStringValueMessage(expectedValue);
    SchemaAndValue result = getSchemaAndValue(message);
    assertEquals(getExpectedSchemaAndValue(OPTIONAL_STRING_SCHEMA, message, expectedValue), result);
  }

  @Test
  public void testToConnectEmptyString() throws Exception {
    String expectedValue = "";
    StringValue message = createStringValueMessage(expectedValue);
    SchemaAndValue result = getSchemaAndValue(message, true);
    assertEquals(new SchemaAndValue(Schema.STRING_SCHEMA, expectedValue), result);
  }

  @Test
  public void testToConnectEmptyStringStruct() throws Exception {
    String expectedValue = "";
    StringValue message = createStringValueMessage(expectedValue);
    SchemaAndValue result = getSchemaAndValue(message);
    assertEquals(getExpectedSchemaAndValue(OPTIONAL_STRING_SCHEMA, message, expectedValue), result);
  }

  @Test
  public void testToConnectDecimal() throws Exception {
    BigDecimal expectedValue = new BigDecimal(BigInteger.valueOf(12345678L), 3);

    Decimal.Builder decimalBuilder =
            Decimal.newBuilder();
    decimalBuilder.setValue(ByteString.copyFrom(expectedValue.unscaledValue().toByteArray()));
    decimalBuilder.setPrecision(8);
    decimalBuilder.setScale(expectedValue.scale());

    DecimalValueOuterClass.DecimalValue.Builder builder =
            DecimalValueOuterClass.DecimalValue.newBuilder();
    builder.setValue(decimalBuilder.build());
    DecimalValueOuterClass.DecimalValue message = builder.build();

    SchemaAndValue result = getSchemaAndValue(message);

    Schema decimalSchema = org.apache.kafka.connect.data.Decimal.builder(3)
            .optional()
            .parameter(ProtobufData.CONNECT_PRECISION_PROP, String.valueOf(8))
            .parameter(PROTOBUF_TYPE_TAG, String.valueOf(1))
            .build();
    assertEquals(getExpectedSchemaAndValue(decimalSchema, message, expectedValue), result);
  }

  @Test
  public void testToConnectVariant() throws Exception {
    // The PROTOBUF_VARIANT_TYPE case is hit when Variant is a field in a parent message.
    // Verify that the schema conversion maps confluent.type.Variant to ConnectVariant.
    ProtobufData protobufData = new ProtobufData();
    Schema connectSchema = protobufData.toConnectSchema(
        new ProtobufSchema(io.confluent.protobuf.type.Variant.getDescriptor()));
    // When Variant is the top-level message, it becomes a struct named "Variant".
    // The ConnectVariant logical name is applied when it's a field type (MESSAGE case).
    // Verify the struct has metadata and value fields.
    assertNotNull(connectSchema);
    assertNotNull(connectSchema.field("metadata"));
    assertNotNull(connectSchema.field("value"));
  }

  @Test
  public void testFromConnectVariant() throws Exception {
    // Test round-trip: build a Connect Variant schema and value, convert to protobuf and back.
    Schema connectSchema = ConnectVariant.builder().build();
    io.confluent.kafka.schemaregistry.type.VariantBuilder vb =
        new io.confluent.kafka.schemaregistry.type.VariantBuilder();
    vb.appendString("hello");
    io.confluent.kafka.schemaregistry.type.Variant variant = vb.build();

    Struct connectValue = new Struct(connectSchema);
    connectValue.put("metadata", toBytes(variant.getMetadataBuffer()));
    connectValue.put("value", toBytes(variant.getValueBuffer()));

    SchemaAndValue schemaAndValue = new SchemaAndValue(connectSchema, connectValue);
    byte[] messageBytes = getMessageBytes(schemaAndValue);
    Message message = io.confluent.protobuf.type.Variant.parseFrom(messageBytes);

    assertEquals(2, message.getAllFields().size());
    assertNotNull(message.getField(
        message.getDescriptorForType().findFieldByName("metadata")));
    assertNotNull(message.getField(
        message.getDescriptorForType().findFieldByName("value")));
  }

  private static byte[] toBytes(java.nio.ByteBuffer buffer) {
    byte[] bytes = new byte[buffer.remaining()];
    buffer.duplicate().get(bytes);
    return bytes;
  }

  @Test
  public void testToConnectDate() throws Exception {
    SimpleDateFormat sdf = new SimpleDateFormat("yyyy/MM/dd");
    sdf.setTimeZone(TimeZone.getTimeZone("UTC"));
    java.util.Date expectedValue = sdf.parse("2017/12/31");

    com.google.type.Date.Builder dateBuilder = com.google.type.Date.newBuilder();
    dateBuilder.setYear(2017);
    dateBuilder.setMonth(12);
    dateBuilder.setDay(31);

    DateValueOuterClass.DateValue.Builder builder = DateValueOuterClass.DateValue.newBuilder();
    builder.setValue(dateBuilder.build());
    DateValueOuterClass.DateValue message = builder.build();

    SchemaAndValue result = getSchemaAndValue(message);

    Schema dateSchema = org.apache.kafka.connect.data.Date.builder()
        .optional()
        .parameter(PROTOBUF_TYPE_TAG, String.valueOf(1))
        .build();
    assertEquals(getExpectedSchemaAndValue(dateSchema, message, expectedValue), result);
  }

  @Test
  public void testToConnectTime() throws Exception {
    LocalTime localTime = LocalTime.of(11, 12, 13, 14_000_000);
    java.util.Date expectedValue = new java.util.Date(localTime.toNanoOfDay() / 1_000_000);

    com.google.type.TimeOfDay.Builder timeBuilder = com.google.type.TimeOfDay.newBuilder();
    timeBuilder.setHours(11);
    timeBuilder.setMinutes(12);
    timeBuilder.setSeconds(13);
    timeBuilder.setNanos(14_000_000);

    TimeOfDayValueOuterClass.TimeOfDayValue.Builder builder =
            TimeOfDayValueOuterClass.TimeOfDayValue.newBuilder();
    builder.setValue(timeBuilder.build());
    TimeOfDayValueOuterClass.TimeOfDayValue message = builder.build();

    SchemaAndValue result = getSchemaAndValue(message);

    Schema dateSchema = org.apache.kafka.connect.data.Time.builder()
            .optional()
            .parameter(PROTOBUF_TYPE_TAG, String.valueOf(1))
            .build();
    assertEquals(getExpectedSchemaAndValue(dateSchema, message, expectedValue), result);
  }

  @Test
  public void testToConnectTimestamp() throws Exception {
    SimpleDateFormat sdf = new SimpleDateFormat("yyyy/MM/dd");
    sdf.setTimeZone(TimeZone.getTimeZone("UTC"));
    java.util.Date expectedValue = sdf.parse("2017/12/31");

    Timestamp timestamp = Timestamps.fromMillis(expectedValue.getTime());
    TimestampValueOuterClass.TimestampValue.Builder builder = newBuilder();
    builder.setValue(timestamp);
    TimestampValueOuterClass.TimestampValue message = builder.build();

    SchemaAndValue result = getSchemaAndValue(message);

    Schema timestampSchema = org.apache.kafka.connect.data.Timestamp.builder()
        .optional()
        .parameter(PROTOBUF_TYPE_TAG, String.valueOf(1))
        .build();
    assertEquals(getExpectedSchemaAndValue(timestampSchema, message, expectedValue), result);
  }

  @Test(expected = DataException.class)
  public void testToConnectSchemaMismatchArray() {
    ProtobufData protobufData = new ProtobufData();
    Schema schema = SchemaBuilder.array(OPTIONAL_STRING_SCHEMA).build();
    protobufData.toConnectData(schema, Arrays.asList(1, 2, 3));
  }

  private byte[] getMessageBytes(Schema schema, Object value) throws Exception {
    Schema structSchema = SchemaBuilder.struct().field(VALUE_FIELD_NAME, schema).build();
    Struct struct = new Struct(structSchema.schema());
    struct.put(VALUE_FIELD_NAME, value);
    SchemaAndValue schemaAndValue = new SchemaAndValue(structSchema, struct);
    return getMessageBytes(schemaAndValue);
  }

  private byte[] getMessageBytes(SchemaAndValue schemaAndValue) throws Exception {
    return getMessageBytes(new ProtobufData(), schemaAndValue);
  }

  private byte[] getMessageBytes(ProtobufData protobufData, SchemaAndValue schemaAndValue) throws Exception {
    ProtobufSchemaAndValue protobufSchemaAndValue = protobufData.fromConnectData(schemaAndValue);
    Message message = (Message) protobufSchemaAndValue.getValue();
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    message.writeTo(baos);
    return baos.toByteArray();
  }

  @Test
  public void testRoundTripConnectPreserveSignedAndFixed() throws Exception {
    TestMessageProtos.TestMessage originalMessage = TestMessageProtos.TestMessage.newBuilder()
        .setTestSint32(12)
        .setTestSint64(12L)
        .setTestFixed32(12)
        .setTestFixed64(12L)
        .setTestSfixed32(12)
        .setTestSfixed64(12L)
        .setTestUint32(12)
        .setTestUint64(12L)
        .build();

    SchemaAndValue toConnectResult = getSchemaAndValue(originalMessage);
    ProtobufData protobufData = new ProtobufData();
    ProtobufSchemaAndValue fromConnectResult = protobufData.fromConnectData(toConnectResult.schema(), toConnectResult.value());
    Message message = (Message) fromConnectResult.getValue();

    MessageElement messageElem = (MessageElement) fromConnectResult.getSchema().rawSchema().getTypes().get(0);
    FieldElement fieldElem = messageElem.getFields().get(5);
    assertEquals("test_fixed32", fieldElem.getName());
    assertEquals("fixed32", fieldElem.getType());
    fieldElem = messageElem.getFields().get(6);
    assertEquals("test_fixed64", fieldElem.getName());
    assertEquals("fixed64", fieldElem.getType());
    fieldElem = messageElem.getFields().get(9);
    assertEquals("test_sfixed32", fieldElem.getName());
    assertEquals("sfixed32", fieldElem.getType());
    fieldElem = messageElem.getFields().get(10);
    assertEquals("test_sfixed64", fieldElem.getName());
    assertEquals("sfixed64", fieldElem.getType());
    fieldElem = messageElem.getFields().get(11);
    assertEquals("test_sint32", fieldElem.getName());
    assertEquals("sint32", fieldElem.getType());
    fieldElem = messageElem.getFields().get(12);
    assertEquals("test_sint64", fieldElem.getName());
    assertEquals("sint64", fieldElem.getType());
    fieldElem = messageElem.getFields().get(13);
    assertEquals("test_uint32", fieldElem.getName());
    assertEquals("uint32", fieldElem.getType());
    fieldElem = messageElem.getFields().get(14);
    assertEquals("test_uint64", fieldElem.getName());
    assertEquals("uint64", fieldElem.getType());

    Descriptors.FieldDescriptor fieldDescriptor = message.getDescriptorForType()
        .findFieldByName("test_fixed32");
    assertEquals(12, message.getField(fieldDescriptor));
    fieldDescriptor = message.getDescriptorForType()
        .findFieldByName("test_fixed64");
    assertEquals(12L, message.getField(fieldDescriptor));
    fieldDescriptor = message.getDescriptorForType()
        .findFieldByName("test_sfixed32");
    assertEquals(12, message.getField(fieldDescriptor));
    fieldDescriptor = message.getDescriptorForType()
        .findFieldByName("test_sfixed64");
    assertEquals(12L, message.getField(fieldDescriptor));
    fieldDescriptor = message.getDescriptorForType()
        .findFieldByName("test_sint32");
    assertEquals(12, message.getField(fieldDescriptor));
    fieldDescriptor = message.getDescriptorForType()
        .findFieldByName("test_sint64");
    assertEquals(12L, message.getField(fieldDescriptor));
    fieldDescriptor = message.getDescriptorForType()
        .findFieldByName("test_uint32");
    assertEquals(12, message.getField(fieldDescriptor));
    fieldDescriptor = message.getDescriptorForType()
        .findFieldByName("test_uint64");
    assertEquals(12L, message.getField(fieldDescriptor));

    TestMessageProtos.TestMessage convertedMessage = TestMessageProtos.TestMessage.parseFrom(message.toByteArray());
    assertEquals(originalMessage, convertedMessage);
  }

  @Test
  public void testRoundTripConnectUInt32Fixed32() throws Exception {
    final Long UNSIGNED_RESULT = 4294967295L;
    Integer expectedValue = -1;

    TestMessageProtos.TestMessage message = TestMessageProtos.TestMessage
        .newBuilder()
        .setTestFixed32(expectedValue)
        .setTestUint32(expectedValue)
        .build();
    SchemaAndValue result = getSchemaAndValue(message);

    ProtobufData protobufData = new ProtobufData();
    ProtobufSchemaAndValue converted = protobufData.fromConnectData(result.schema(), result.value());
    Message convertedValue = (Message) converted.getValue();

    TestMessageProtos.TestMessage parsedMessage = TestMessageProtos.TestMessage.parseFrom(convertedValue.toByteArray());

    assertEquals(message, parsedMessage);
    assertTrue(parsedMessage.toString().contains("test_fixed32: " + UNSIGNED_RESULT));
    assertTrue(parsedMessage.toString().contains("test_uint32: " + UNSIGNED_RESULT));
  }

  @Test
  public void testFromConnectEnumUnionWithString() throws Exception {
    EnumUnion message = createEnumUnionWithString();
    SchemaAndValue schemaAndValue = getSchemaAndValue(message);
    byte[] messageBytes = getMessageBytes(schemaAndValue);

    assertArrayEquals(messageBytes, message.toByteArray());
  }

  @Test
  public void testFromConnectEnumUnionWithSomeStatus() throws Exception {
    EnumUnion message = createEnumUnionWithSomeStatus();
    SchemaAndValue schemaAndValue = getSchemaAndValue(message);
    byte[] messageBytes = getMessageBytes(schemaAndValue);

    assertArrayEquals(messageBytes, message.toByteArray());
  }

  @Test
  public void testFromConnectEnumUnionWithStringWithGeneralizedSumTypeSupport() throws Exception {
    EnumUnion message = createEnumUnionWithString();
    ProtobufDataConfig protobufDataConfig = new ProtobufDataConfig.Builder()
        .with(ProtobufDataConfig.GENERALIZED_SUM_TYPE_SUPPORT_CONFIG, "true")
        .build();
    ProtobufData protobufData = new ProtobufData(protobufDataConfig);
    SchemaAndValue schemaAndValue = getSchemaAndValue(protobufData, message);
    byte[] messageBytes = getMessageBytes(protobufData, schemaAndValue);

    assertArrayEquals(messageBytes, message.toByteArray());
  }

  @Test
  public void testFromConnectEnumUnionWithSomeStatusWithGeneralizedSumTypeSupport() throws Exception {
    EnumUnion message = createEnumUnionWithSomeStatus();
    ProtobufDataConfig protobufDataConfig = new ProtobufDataConfig.Builder()
        .with(ProtobufDataConfig.GENERALIZED_SUM_TYPE_SUPPORT_CONFIG, "true")
        .build();
    ProtobufData protobufData = new ProtobufData(protobufDataConfig);
    SchemaAndValue schemaAndValue = getSchemaAndValue(protobufData, message);
    byte[] messageBytes = getMessageBytes(protobufData, schemaAndValue);

    assertArrayEquals(messageBytes, message.toByteArray());
  }

  @Test
  public void testFromConnectDataWithNestedProtobufMessageAndStringUserId() throws Exception {
    NestedMessage nestedMessage = createNestedTestProtoStringUserId();
    SchemaAndValue schemaAndValue = getSchemaAndValue(nestedMessage);
    byte[] messageBytes = getMessageBytes(schemaAndValue);

    assertArrayEquals(messageBytes, nestedMessage.toByteArray());
  }

  @Test
  public void testFromConnectDataWithNestedProtobufMessageAndStringUserIdWithIntEnums() throws Exception {
    NestedMessage nestedMessage = createNestedTestProtoStringUserId();
    ProtobufDataConfig protobufDataConfig = new ProtobufDataConfig.Builder()
        .with(ProtobufDataConfig.INT_FOR_ENUMS_CONFIG, true)
        .build();
    ProtobufData protobufData = new ProtobufData(protobufDataConfig);
    SchemaAndValue schemaAndValue = getSchemaAndValue(protobufData, nestedMessage);
    byte[] messageBytes = getMessageBytes(schemaAndValue);

    assertArrayEquals(messageBytes, nestedMessage.toByteArray());
  }

  @Test
  public void testFromConnectDataWithNestedProtobufMessageAndIntUserId() throws Exception {
    NestedMessage nestedMessage = createNestedTestProtoIntUserId();
    SchemaAndValue schemaAndValue = getSchemaAndValue(nestedMessage);
    byte[] messageBytes = getMessageBytes(schemaAndValue);

    assertArrayEquals(messageBytes, nestedMessage.toByteArray());
  }

  @Test
  public void testFromConnectDataWithNestedProtobufMessageAndIntUserIdWithIntEnums() throws Exception {
    NestedMessage nestedMessage = createNestedTestProtoIntUserId();
    ProtobufDataConfig protobufDataConfig = new ProtobufDataConfig.Builder()
        .with(ProtobufDataConfig.INT_FOR_ENUMS_CONFIG, true)
        .build();
    ProtobufData protobufData = new ProtobufData(protobufDataConfig);
    SchemaAndValue schemaAndValue = getSchemaAndValue(protobufData, nestedMessage);
    byte[] messageBytes = getMessageBytes(schemaAndValue);

    assertArrayEquals(messageBytes, nestedMessage.toByteArray());
  }

  @Test
  public void testFromConnectDataWithEmptyNestedProtobufMessage() throws Exception {
    NestedMessage nestedMessage = createEmptyNestedTestProto();
    SchemaAndValue schemaAndValue = getSchemaAndValue(nestedMessage);
    byte[] messageBytes = getMessageBytes(schemaAndValue);

    assertArrayEquals(messageBytes, nestedMessage.toByteArray());
  }

  @Test
  public void testFromConnectComplex() {
    Schema schema = SchemaBuilder.struct()
        .field("int8", SchemaBuilder.int8().defaultValue((byte) 2).doc("int8 field").build())
        .field("int16", Schema.INT16_SCHEMA)
        .field("int32", Schema.INT32_SCHEMA)
        .field("int64", Schema.INT64_SCHEMA)
        .field("float32", Schema.FLOAT32_SCHEMA)
        .field("float64", Schema.FLOAT64_SCHEMA)
        .field("boolean", Schema.BOOLEAN_SCHEMA)
        .field("string", Schema.STRING_SCHEMA)
        .field("bytes", Schema.BYTES_SCHEMA)
        .field("array", SchemaBuilder.array(Schema.STRING_SCHEMA).build())
        .field("map", SchemaBuilder.map(Schema.STRING_SCHEMA, Schema.INT32_SCHEMA).build())
        .field("mapNonStringKeys",
            SchemaBuilder.map(Schema.INT32_SCHEMA, Schema.INT32_SCHEMA).build()
        )
        .field("mapNullValues",
            SchemaBuilder.map(Schema.STRING_SCHEMA, Schema.OPTIONAL_STRING_SCHEMA).build()
        )
        .field("enum", SchemaBuilder.string()
            .name("Status")
            .optional()
            .parameter(ProtobufData.PROTOBUF_TYPE_ENUM, "Status")
            .parameter(ProtobufData.PROTOBUF_TYPE_ENUM_PREFIX + "ACTIVE", "0")
            .parameter(ProtobufData.PROTOBUF_TYPE_ENUM_PREFIX + "INACTIVE", "1")
            .build()
        )
        .build();
    Struct struct = new Struct(schema).put("int8", (byte) 12)
        .put("int16", (short) 12)
        .put("int32", 12)
        .put("int64", 12L)
        .put("float32", 12.2f)
        .put("float64", 12.2)
        .put("boolean", true)
        .put("string", "foo")
        .put("bytes", ByteBuffer.wrap("foo".getBytes()))
        .put("array", Arrays.asList("a", "b", "c"))
        .put("map", Collections.singletonMap("field", 1))
        .put("mapNonStringKeys", Collections.singletonMap(1, 1))
        .put("mapNullValues", Collections.singletonMap("field", null))
        .put("enum", "INACTIVE");

    ProtobufSchemaAndValue convertedRecord = new ProtobufData().fromConnectData(schema, struct);
    ProtobufSchema protobufSchema = convertedRecord.getSchema();
    Message message = (Message) convertedRecord.getValue();

    MessageElement messageElem = (MessageElement) protobufSchema.rawSchema().getTypes().get(0);
    FieldElement fieldElem = messageElem.getFields().get(0);
    assertEquals("int8", fieldElem.getName());
    assertEquals("int32", fieldElem.getType());
    fieldElem = messageElem.getFields().get(1);
    assertEquals("int16", fieldElem.getName());
    assertEquals("int32", fieldElem.getType());
    fieldElem = messageElem.getFields().get(2);
    assertEquals("int32", fieldElem.getName());
    assertEquals("int32", fieldElem.getType());
    fieldElem = messageElem.getFields().get(3);
    assertEquals("int64", fieldElem.getName());
    assertEquals("int64", fieldElem.getType());
    fieldElem = messageElem.getFields().get(4);
    assertEquals("float32", fieldElem.getName());
    assertEquals("float", fieldElem.getType());
    fieldElem = messageElem.getFields().get(5);
    assertEquals("float64", fieldElem.getName());
    assertEquals("double", fieldElem.getType());
    fieldElem = messageElem.getFields().get(6);
    assertEquals("boolean", fieldElem.getName());
    assertEquals("bool", fieldElem.getType());
    fieldElem = messageElem.getFields().get(7);
    assertEquals("string", fieldElem.getName());
    assertEquals("string", fieldElem.getType());
    fieldElem = messageElem.getFields().get(8);
    assertEquals("bytes", fieldElem.getName());
    assertEquals("bytes", fieldElem.getType());
    fieldElem = messageElem.getFields().get(9);
    assertEquals("array", fieldElem.getName());
    assertEquals("string", fieldElem.getType());
    fieldElem = messageElem.getFields().get(10);
    assertEquals("map", fieldElem.getName());
    assertEquals("ConnectDefault2Entry", fieldElem.getType());
    fieldElem = messageElem.getFields().get(11);
    assertEquals("mapNonStringKeys", fieldElem.getName());
    assertEquals("ConnectDefault3Entry", fieldElem.getType());
    fieldElem = messageElem.getFields().get(12);
    assertEquals("mapNullValues", fieldElem.getName());
    assertEquals("ConnectDefault4Entry", fieldElem.getType());
    fieldElem = messageElem.getFields().get(13);
    assertEquals("enum", fieldElem.getName());
    assertEquals("Status", fieldElem.getType());

    Descriptors.FieldDescriptor fieldDescriptor = message.getDescriptorForType()
        .findFieldByName("int8");
    assertEquals(12, message.getField(fieldDescriptor));
    fieldDescriptor = message.getDescriptorForType().findFieldByName("int16");
    assertEquals(12, message.getField(fieldDescriptor));
    fieldDescriptor = message.getDescriptorForType().findFieldByName("int32");
    assertEquals(12, message.getField(fieldDescriptor));
    fieldDescriptor = message.getDescriptorForType().findFieldByName("int64");
    assertEquals(12L, message.getField(fieldDescriptor));
    fieldDescriptor = message.getDescriptorForType().findFieldByName("float32");
    assertEquals(12.2f, message.getField(fieldDescriptor));
    fieldDescriptor = message.getDescriptorForType().findFieldByName("float64");
    assertEquals(12.2, message.getField(fieldDescriptor));
    fieldDescriptor = message.getDescriptorForType().findFieldByName("boolean");
    assertEquals(true, message.getField(fieldDescriptor));
    fieldDescriptor = message.getDescriptorForType().findFieldByName("string");
    assertEquals("foo", message.getField(fieldDescriptor));
    fieldDescriptor = message.getDescriptorForType().findFieldByName("bytes");
    assertEquals(ByteString.copyFrom("foo".getBytes()), message.getField(fieldDescriptor));
    fieldDescriptor = message.getDescriptorForType().findFieldByName("array");
    assertEquals(Arrays.asList("a", "b", "c"), message.getField(fieldDescriptor));

    fieldDescriptor = message.getDescriptorForType().findFieldByName("map");
    Object value = message.getField(fieldDescriptor);
    DynamicMessage dynamicMessage = ((List<DynamicMessage>) value).get(0);
    fieldDescriptor = dynamicMessage.getDescriptorForType().findFieldByName("key");
    assertEquals("field", dynamicMessage.getField(fieldDescriptor));
    fieldDescriptor = dynamicMessage.getDescriptorForType().findFieldByName("value");
    assertEquals(1, dynamicMessage.getField(fieldDescriptor));

    fieldDescriptor = message.getDescriptorForType().findFieldByName("mapNonStringKeys");
    value = message.getField(fieldDescriptor);
    dynamicMessage = ((List<DynamicMessage>) value).get(0);
    fieldDescriptor = dynamicMessage.getDescriptorForType().findFieldByName("key");
    assertEquals(1, dynamicMessage.getField(fieldDescriptor));
    fieldDescriptor = dynamicMessage.getDescriptorForType().findFieldByName("value");
    assertEquals(1, dynamicMessage.getField(fieldDescriptor));

    fieldDescriptor = message.getDescriptorForType().findFieldByName("mapNullValues");
    value = message.getField(fieldDescriptor);
    dynamicMessage = ((List<DynamicMessage>) value).get(0);
    fieldDescriptor = dynamicMessage.getDescriptorForType().findFieldByName("key");
    assertEquals("field", dynamicMessage.getField(fieldDescriptor));
    fieldDescriptor = dynamicMessage.getDescriptorForType().findFieldByName("value");
    assertEquals("", dynamicMessage.getField(fieldDescriptor));

    fieldDescriptor = message.getDescriptorForType().findFieldByName("enum");
    EnumValueDescriptor enumValueDescriptor =
        (EnumValueDescriptor) message.getField(fieldDescriptor);
    assertEquals("INACTIVE", enumValueDescriptor.getName());
  }

  @Test
  public void testFromConnectComplexDuplicateImports() {
    Schema schema = SchemaBuilder.struct()
        .field("createdAt", org.apache.kafka.connect.data.Timestamp.SCHEMA)
        .field("updatedAt", org.apache.kafka.connect.data.Timestamp.SCHEMA)
        .build();

    ProtobufSchema protobufSchema = new ProtobufData().fromConnectSchema(schema);
    assertEquals(1, protobufSchema.rawSchema().getImports().size());
  }

  @Test
  public void testFromConnectNull() throws Exception {
    ProtobufData protobufData = new ProtobufData();
    Schema schema = SchemaBuilder.struct().field(VALUE_FIELD_NAME, OPTIONAL_BOOLEAN_SCHEMA).build();
    ProtobufSchemaAndValue converted = protobufData.fromConnectData(schema, null);
    assertNull(converted.getValue());

    converted = protobufData.fromConnectData(null, null);
    assertNull(converted.getSchema());
    assertNull(converted.getValue());
  }

  @Test
  public void testFromConnectNameCollision() {
    Schema nested = SchemaBuilder.struct()
        .name("nested")
        .field("string", Schema.STRING_SCHEMA)
        .build();
    Schema schema = SchemaBuilder.struct()
        .field("nested", nested)
        .build();

    ProtobufSchema protobufSchema = new ProtobufData().fromConnectSchema(schema);
    Descriptors.FieldDescriptor fieldDescriptor = protobufSchema.toDescriptor()
        .findFieldByName("nested");
    Descriptor nestedDescriptor = fieldDescriptor.getMessageType();
    assertEquals("nestedMessage", nestedDescriptor.getName());
  }

  @Test
  public void testFromConnectInt8Struct() throws Exception {
    Byte value = 15;
    byte[] messageBytes = getMessageBytes(OPTIONAL_INT8_SCHEMA, value);
    Message message = Int8Value.parseFrom(messageBytes);

    assertEquals(1, message.getAllFields().size());

    Descriptors.FieldDescriptor fieldDescriptor = message.getDescriptorForType()
        .findFieldByName(VALUE_FIELD_NAME);
    // Value converted to int
    assertEquals(value.intValue(), message.getField(fieldDescriptor));
  }

  @Test
  public void testFromConnectInt16Struct() throws Exception {
    Short value = 15;
    byte[] messageBytes = getMessageBytes(OPTIONAL_INT16_SCHEMA, value);
    Message message = Int16Value.parseFrom(messageBytes);

    assertEquals(1, message.getAllFields().size());

    Descriptors.FieldDescriptor fieldDescriptor = message.getDescriptorForType()
        .findFieldByName(VALUE_FIELD_NAME);
    // Value converted to int
    assertEquals(value.intValue(), message.getField(fieldDescriptor));
  }

  @Test
  public void testFromConnectInt32() throws Exception {
    Integer value = 15;
    byte[] messageBytes = getMessageBytes(new SchemaAndValue(Schema.INT32_SCHEMA, value));
    Message message = Int32Value.parseFrom(messageBytes);

    assertEquals(1, message.getAllFields().size());

    Descriptors.FieldDescriptor fieldDescriptor = message.getDescriptorForType()
        .findFieldByName(VALUE_FIELD_NAME);
    assertEquals(value, message.getField(fieldDescriptor));
  }

  @Test
  public void testFromConnectInt32Struct() throws Exception {
    Integer value = 15;
    byte[] messageBytes = getMessageBytes(OPTIONAL_INT32_SCHEMA, value);
    Message message = Int32Value.parseFrom(messageBytes);

    assertEquals(1, message.getAllFields().size());

    Descriptors.FieldDescriptor fieldDescriptor = message.getDescriptorForType()
        .findFieldByName(VALUE_FIELD_NAME);
    assertEquals(value, message.getField(fieldDescriptor));
  }

  @Test
  public void testFromConnectInt64() throws Exception {
    Long value = 15L;
    byte[] messageBytes = getMessageBytes(new SchemaAndValue(Schema.INT64_SCHEMA, value));
    Message message = Int64Value.parseFrom(messageBytes);

    assertEquals(1, message.getAllFields().size());

    Descriptors.FieldDescriptor fieldDescriptor = message.getDescriptorForType()
        .findFieldByName(VALUE_FIELD_NAME);
    assertEquals(value, message.getField(fieldDescriptor));
  }

  @Test
  public void testFromConnectInt64Struct() throws Exception {
    Long value = 15L;
    byte[] messageBytes = getMessageBytes(OPTIONAL_INT64_SCHEMA, value);
    Message message = Int64Value.parseFrom(messageBytes);

    assertEquals(1, message.getAllFields().size());

    Descriptors.FieldDescriptor fieldDescriptor = message.getDescriptorForType()
        .findFieldByName(VALUE_FIELD_NAME);
    assertEquals(value, message.getField(fieldDescriptor));
  }

  @Test
  public void testFromConnectDecimal() throws Exception {
    BigDecimal bigDecimal = new BigDecimal(BigInteger.valueOf(12345678L), 3);
    DecimalValue.Builder builder = DecimalValue.newBuilder();
    Decimal decimal =
            Decimal.newBuilder()
            .setValue(ByteString.copyFrom(bigDecimal.unscaledValue().toByteArray()))
            .setPrecision(8)
            .setScale(3)
            .build();
    builder.setValue(decimal);
    DecimalValue decimalMessage = builder.build();

    SchemaAndValue schemaAndValue = getSchemaAndValue(decimalMessage);
    byte[] messageBytes = getMessageBytes(schemaAndValue);
    Message message = DecimalValue.parseFrom(messageBytes);

    assertEquals(1, message.getAllFields().size());

    Descriptors.FieldDescriptor fieldDescriptor = message.getDescriptorForType()
            .findFieldByName(VALUE_FIELD_NAME);
    assertEquals(decimal, message.getField(fieldDescriptor));
  }

  @Test
  public void testFromConnectDate() throws Exception {
    DateValue.Builder builder = DateValue.newBuilder();
    com.google.type.Date date = com.google.type.Date.newBuilder()
            .setYear(2017)
            .setMonth(9)
            .setDay(18)
            .build();
    builder.setValue(date);
    DateValue dateMessage = builder.build();

    SchemaAndValue schemaAndValue = getSchemaAndValue(dateMessage);
    byte[] messageBytes = getMessageBytes(schemaAndValue);
    Message message = DateValue.parseFrom(messageBytes);

    assertEquals(1, message.getAllFields().size());

    Descriptors.FieldDescriptor fieldDescriptor = message.getDescriptorForType()
            .findFieldByName(VALUE_FIELD_NAME);
    assertEquals(date, message.getField(fieldDescriptor));
  }

  @Test
  public void testFromConnectTime() throws Exception {
    TimeOfDayValue.Builder builder = TimeOfDayValue.newBuilder();
    com.google.type.TimeOfDay time = com.google.type.TimeOfDay.newBuilder()
            .setHours(11)
            .setMinutes(12)
            .setSeconds(13)
            .setNanos(14_000_0000)
            .build();
    builder.setValue(time);
    TimeOfDayValue timeMessage = builder.build();

    SchemaAndValue schemaAndValue = getSchemaAndValue(timeMessage);
    byte[] messageBytes = getMessageBytes(schemaAndValue);
    Message message = TimeOfDayValue.parseFrom(messageBytes);

    assertEquals(1, message.getAllFields().size());

    Descriptors.FieldDescriptor fieldDescriptor = message.getDescriptorForType()
            .findFieldByName(VALUE_FIELD_NAME);
    assertEquals(time, message.getField(fieldDescriptor));
  }

  @Test
  public void testFromConnectTimestamp() throws Exception {
    SimpleDateFormat sdf = new SimpleDateFormat("yyyy/MM/dd");
    sdf.setTimeZone(TimeZone.getTimeZone("UTC"));
    java.util.Date date = sdf.parse("2017/09/18");
    Timestamp timestamp = Timestamps.fromMillis(date.getTime());
    TimestampValue.Builder builder = TimestampValue.newBuilder();
    builder.setValue(timestamp);
    TimestampValue timestampMessage = builder.build();

    SchemaAndValue schemaAndValue = getSchemaAndValue(timestampMessage);
    byte[] messageBytes = getMessageBytes(schemaAndValue);
    Message message = TimestampValue.parseFrom(messageBytes);

    assertEquals(1, message.getAllFields().size());

    Descriptors.FieldDescriptor fieldDescriptor = message.getDescriptorForType()
        .findFieldByName(VALUE_FIELD_NAME);
    assertEquals(timestamp, message.getField(fieldDescriptor));
  }

  @Test
  public void testFromConnectTimestampWithDefault() throws Exception {
    SimpleDateFormat sdf = new SimpleDateFormat("yyyy/MM/dd");
    java.util.Date date = sdf.parse("2017/09/18");

    Schema fieldSchema = SchemaBuilder.int64()
        .name(org.apache.kafka.connect.data.Timestamp.LOGICAL_NAME)
        // add default which will be ignored
        // since in Protobuf, messages can't have default values
        .defaultValue(new java.util.Date(0))
        .version(1)
        .build();
    Schema schema = SchemaBuilder.struct()
        .name("TimestampValue")
        .field("value", fieldSchema)
        .build();
    Struct value = new Struct(schema).put("value", date);
    byte[] messageBytes = getMessageBytes(new SchemaAndValue(schema, value));
    Message message = TimestampValue.parseFrom(messageBytes);

    assertEquals(1, message.getAllFields().size());

    Descriptors.FieldDescriptor fieldDescriptor = message.getDescriptorForType()
        .findFieldByName(VALUE_FIELD_NAME);
    assertEquals(Timestamps.fromMillis(date.getTime()), message.getField(fieldDescriptor));
  }

  @Test
  public void testFromConnectFloat32() throws Exception {
    Float value = 12.3f;
    byte[] messageBytes = getMessageBytes(new SchemaAndValue(Schema.FLOAT32_SCHEMA, value));
    Message message = FloatValue.parseFrom(messageBytes);

    assertEquals(1, message.getAllFields().size());

    Descriptors.FieldDescriptor fieldDescriptor = message.getDescriptorForType()
        .findFieldByName(VALUE_FIELD_NAME);
    assertEquals(value, message.getField(fieldDescriptor));
  }

  @Test
  public void testFromConnectFloat32Struct() throws Exception {
    Float value = 12.3f;
    byte[] messageBytes = getMessageBytes(OPTIONAL_FLOAT32_SCHEMA, value);
    Message message = FloatValue.parseFrom(messageBytes);

    assertEquals(1, message.getAllFields().size());

    Descriptors.FieldDescriptor fieldDescriptor = message.getDescriptorForType()
        .findFieldByName(VALUE_FIELD_NAME);
    assertEquals(value, message.getField(fieldDescriptor));
  }

  @Test
  public void testFromConnectFloat64() throws Exception {
    Double value = 12.3;
    byte[] messageBytes = getMessageBytes(new SchemaAndValue(Schema.FLOAT64_SCHEMA, value));
    Message message = DoubleValue.parseFrom(messageBytes);

    assertEquals(1, message.getAllFields().size());

    Descriptors.FieldDescriptor fieldDescriptor = message.getDescriptorForType()
        .findFieldByName(VALUE_FIELD_NAME);
    assertEquals(value, message.getField(fieldDescriptor));
  }

  @Test
  public void testFromConnectFloat64Struct() throws Exception {
    Double value = 12.3;
    byte[] messageBytes = getMessageBytes(OPTIONAL_FLOAT64_SCHEMA, value);
    Message message = DoubleValue.parseFrom(messageBytes);

    assertEquals(1, message.getAllFields().size());

    Descriptors.FieldDescriptor fieldDescriptor = message.getDescriptorForType()
        .findFieldByName(VALUE_FIELD_NAME);
    assertEquals(value, message.getField(fieldDescriptor));
  }

  @Test
  public void testFromConnectBoolean() throws Exception {
    Boolean value = true;
    byte[] messageBytes = getMessageBytes(new SchemaAndValue(Schema.BOOLEAN_SCHEMA, value));
    Message message = BoolValue.parseFrom(messageBytes);

    assertEquals(1, message.getAllFields().size());

    Descriptors.FieldDescriptor fieldDescriptor = message.getDescriptorForType()
        .findFieldByName(VALUE_FIELD_NAME);
    assertEquals(value, message.getField(fieldDescriptor));
  }

  @Test
  public void testFromConnectBooleanStruct() throws Exception {
    Boolean value = true;
    byte[] messageBytes = getMessageBytes(OPTIONAL_BOOLEAN_SCHEMA, value);
    Message message = BoolValue.parseFrom(messageBytes);

    assertEquals(1, message.getAllFields().size());

    Descriptors.FieldDescriptor fieldDescriptor = message.getDescriptorForType()
        .findFieldByName(VALUE_FIELD_NAME);
    assertEquals(value, message.getField(fieldDescriptor));
  }

  @Test
  public void testFromConnectBooleanWithFalse() throws Exception {
    Boolean value = false;
    byte[] messageBytes = getMessageBytes(new SchemaAndValue(Schema.BOOLEAN_SCHEMA, value));
    Message message = BoolValue.parseFrom(messageBytes);

    Descriptors.FieldDescriptor fieldDescriptor = message.getDescriptorForType()
        .findFieldByName(VALUE_FIELD_NAME);
    assertEquals(value, message.getField(fieldDescriptor));
  }

  @Test
  public void testFromConnectBooleanStructWithFalse() throws Exception {
    Boolean value = false;
    byte[] messageBytes = getMessageBytes(OPTIONAL_BOOLEAN_SCHEMA, value);
    Message message = BoolValue.parseFrom(messageBytes);

    Descriptors.FieldDescriptor fieldDescriptor = message.getDescriptorForType()
        .findFieldByName(VALUE_FIELD_NAME);
    assertEquals(value, message.getField(fieldDescriptor));
  }

  @Test
  public void testFromConnectString() throws Exception {
    String value = "Hello";
    byte[] messageBytes = getMessageBytes(new SchemaAndValue(Schema.STRING_SCHEMA, value));
    Message message = StringValue.parseFrom(messageBytes);

    assertEquals(1, message.getAllFields().size());

    Descriptors.FieldDescriptor fieldDescriptor = message.getDescriptorForType()
        .findFieldByName(VALUE_FIELD_NAME);
    assertEquals(value, message.getField(fieldDescriptor));
  }

  @Test
  public void testFromConnectStringStruct() throws Exception {
    String value = "Hello";
    byte[] messageBytes = getMessageBytes(OPTIONAL_STRING_SCHEMA, value);
    Message message = StringValue.parseFrom(messageBytes);

    assertEquals(1, message.getAllFields().size());

    Descriptors.FieldDescriptor fieldDescriptor = message.getDescriptorForType()
        .findFieldByName(VALUE_FIELD_NAME);
    assertEquals(value, message.getField(fieldDescriptor));
  }

  @Test
  public void testFromConnectEmptyString() throws Exception {
    String value = "";
    byte[] messageBytes = getMessageBytes(new SchemaAndValue(Schema.STRING_SCHEMA, value));
    Message message = StringValue.parseFrom(messageBytes);

    // TODO verify that empty string is omitted in protobuf v3 spec
    assertEquals(0, message.getAllFields().size());

    Descriptors.FieldDescriptor fieldDescriptor = message.getDescriptorForType()
        .findFieldByName(VALUE_FIELD_NAME);
    assertEquals(value, message.getField(fieldDescriptor));
  }

  @Test
  public void testFromConnectEmptyStringStruct() throws Exception {
    String value = "";
    byte[] messageBytes = getMessageBytes(OPTIONAL_STRING_SCHEMA, value);
    Message message = StringValue.parseFrom(messageBytes);

    // TODO verify that empty string is omitted in protobuf v3 spec
    assertEquals(0, message.getAllFields().size());

    Descriptors.FieldDescriptor fieldDescriptor = message.getDescriptorForType()
        .findFieldByName(VALUE_FIELD_NAME);
    assertEquals(value, message.getField(fieldDescriptor));
  }

  @Test
  public void testFromConnectBytes() throws Exception {
    byte[] value = ByteBuffer.wrap("foo".getBytes()).array();
    byte[] messageBytes = getMessageBytes(new SchemaAndValue(Schema.BYTES_SCHEMA, value));
    Message message = BytesValue.parseFrom(messageBytes);

    assertEquals(1, message.getAllFields().size());

    Descriptors.FieldDescriptor fieldDescriptor = message.getDescriptorForType()
        .findFieldByName(VALUE_FIELD_NAME);
    assertEquals(ByteString.copyFrom(value), message.getField(fieldDescriptor));
  }

  @Test
  public void testFromConnectBytesStruct() throws Exception {
    byte[] value = ByteBuffer.wrap("foo".getBytes()).array();
    byte[] messageBytes = getMessageBytes(OPTIONAL_BYTES_SCHEMA, value);
    Message message = BytesValue.parseFrom(messageBytes);

    assertEquals(1, message.getAllFields().size());

    Descriptors.FieldDescriptor fieldDescriptor = message.getDescriptorForType()
        .findFieldByName(VALUE_FIELD_NAME);
    assertEquals(ByteString.copyFrom(value), message.getField(fieldDescriptor));
  }

  @Test
  public void testFromConnectWithInvalidName() {
    ProtobufDataConfig protobufDataConfig = new ProtobufDataConfig.Builder()
        .with(ProtobufDataConfig.SCRUB_INVALID_NAMES_CONFIG, true)
        .build();
    ProtobufData protobufData = new ProtobufData(protobufDataConfig);
    Schema schema = SchemaBuilder.struct()
        .name("org.acme-corp.invalid record-name")
        .field("invalid field-name", Schema.STRING_SCHEMA)
        .build();
    Struct struct = new Struct(schema);
    struct.put("invalid field-name", "foo");
    SchemaAndValue schemaAndValue = new SchemaAndValue(schema, struct);
    ProtobufSchemaAndValue protobufSchemaAndValue = protobufData.fromConnectData(schemaAndValue);
    ProtobufSchema protobufSchema = protobufSchemaAndValue.getSchema();
    Descriptor descriptor = protobufSchema.toDescriptor();
    Message message = (Message) protobufSchemaAndValue.getValue();
    Descriptor messageDescriptor = message.getDescriptorForType();
    assertEquals("org.acme_corp.invalid_record_name", descriptor.getFullName());
    assertEquals("invalid_record_name", descriptor.getName());
    assertEquals("invalid_field_name", descriptor.getFields().get(0).getName());
    assertEquals("invalid_record_name", messageDescriptor.getName());
    assertEquals("invalid_field_name", messageDescriptor.getFields().get(0).getName());
    assertEquals("foo", message.getField(messageDescriptor.getFields().get(0)));
  }

  @Test
  public void testFromConnectIgnoreDefaultForNullables() throws Exception {
    ProtobufDataConfig protobufDataConfig = new ProtobufDataConfig.Builder()
        .with(ProtobufDataConfig.IGNORE_DEFAULT_FOR_NULLABLES_CONFIG, true)
        .build();
    ProtobufData protobufData = new ProtobufData(protobufDataConfig);
    KeyValue.KeyValueMessage message =
        KeyValue.KeyValueMessage.newBuilder()
            .setKey(123)
            .build();
    Schema connectSchema = getIgnoreDefaultForNullablesSchema();
    Struct data = getIgnoreDefaultForNullablesData();

    byte[] messageBytes = getMessageBytes(protobufData, new SchemaAndValue(connectSchema, data));
    assertArrayEquals(messageBytes, message.toByteArray());
  }

  private Schema getIgnoreDefaultForNullablesSchema() {
    final SchemaBuilder schemaBuilder = SchemaBuilder.struct();
    schemaBuilder.name("KeyValueMessage");
    schemaBuilder.field("key",
        SchemaBuilder.int32().optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(1)).build()
    );
    schemaBuilder.field("value",
        SchemaBuilder.string().optional().defaultValue("string-value")
            .parameter(PROTOBUF_TYPE_TAG, String.valueOf(2)).build()
    );
    return schemaBuilder.build();
  }

  private Struct getIgnoreDefaultForNullablesData() {
    Schema schema = getIgnoreDefaultForNullablesSchema();
    Struct result = new Struct(schema.schema());
    result.put("key", 123);
    result.put("value", null);
    return result;
  }

  @Test
  public void testNameScrubbing() {
    assertEquals(null, ProtobufData.doScrubName(null));
    assertEquals("", ProtobufData.doScrubName(""));
    assertEquals("abc_DEF_123", ProtobufData.doScrubName("abc_DEF_123")); // nothing to scrub

    assertEquals("abc_2B____", ProtobufData.doScrubName("abc+-.*_"));
    assertEquals("abc_def", ProtobufData.doScrubName("abc-def"));
    assertEquals("abc_2Bdef", ProtobufData.doScrubName("abc+def"));
    assertEquals("abc__def", ProtobufData.doScrubName("abc  def"));
    assertEquals("abc_def", ProtobufData.doScrubName("abc.def"));
    assertEquals("x0abc_def", ProtobufData.doScrubName("0abc.def")); // invalid start char
    assertEquals("x_abc_def", ProtobufData.doScrubName("_abc.def")); // invalid start char
    assertEquals("x0abc", ProtobufData.doScrubName("0abc")); // (only) invalid start char
    assertEquals("x_abc", ProtobufData.doScrubName("_abc")); // (only) invalid start char
  }

  @Test
  public void testRoundTripConnectNoWrapperForNullables() throws Exception {
    KeyValueWrapper.KeyValueWrapperMessage message =
            KeyValueWrapper.KeyValueWrapperMessage.newBuilder()
                    .setKey(123)
                    .setWrappedValue(StringValue.newBuilder().setValue("hi").build())
                    .setWrappedValue2(UInt32Value.newBuilder().setValue(456).build())
                    .build();
    SchemaAndValue schemaAndValue = getSchemaAndValue(message);
    Schema expectedSchema = getExpectedNoWrapperForNullablesSchema();
    assertSchemasEqual(expectedSchema, schemaAndValue.schema());
    Struct expected = getExpectedNoWrapperForNullablesData();
    assertEquals(expected, schemaAndValue.value());

    byte[] messageBytes = getMessageBytes(schemaAndValue);
    assertArrayEquals(messageBytes, message.toByteArray());
  }

  private Schema getExpectedNoWrapperForNullablesSchema() {
    final SchemaBuilder schemaBuilder = SchemaBuilder.struct();
    schemaBuilder.name("KeyValueWrapperMessage");
    schemaBuilder.field("key",
            SchemaBuilder.int32().optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(1)).build()
    );
    schemaBuilder.field("wrappedValue",
            SchemaBuilder.struct().name("StringValue").optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(2))
                    .field("value", SchemaBuilder.string().optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(1)).build())
                    .build()
    );
    schemaBuilder.field("wrappedValue2",
            SchemaBuilder.struct().name("UInt32Value").optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(3))
                    .field("value", SchemaBuilder.int64().optional()
                        .parameter(PROTOBUF_TYPE_TAG, String.valueOf(1))
                        .parameter(PROTOBUF_TYPE_PROP, "uint32")
                        .build())
                    .build()
    );
    return schemaBuilder.build();
  }

  private Struct getExpectedNoWrapperForNullablesData() {
    Schema schema = getExpectedNoWrapperForNullablesSchema();
    Struct result = new Struct(schema.schema());
    Struct value = new Struct(schema.field("wrappedValue").schema());
    value.put("value", "hi");
    Struct value2 = new Struct(schema.field("wrappedValue2").schema());
    value2.put("value", 456L);
    result.put("key", 123);
    result.put("wrappedValue", value);
    result.put("wrappedValue2", value2);
    return result;
  }

  @Test
  public void testRoundTripConnectWrapperForNullables() throws Exception {
    ProtobufDataConfig protobufDataConfig = new ProtobufDataConfig.Builder()
            .with(ProtobufDataConfig.WRAPPER_FOR_NULLABLES_CONFIG, true)
            .build();
    ProtobufData protobufData = new ProtobufData(protobufDataConfig);
    KeyValueWrapper.KeyValueWrapperMessage message =
            KeyValueWrapper.KeyValueWrapperMessage.newBuilder()
                    .setKey(123)
                    .setWrappedValue(StringValue.newBuilder().setValue("hi").build())
                    .setWrappedValue2(UInt32Value.newBuilder().setValue(456).build())
                    .build();
    SchemaAndValue schemaAndValue = getSchemaAndValue(protobufData, message);
    Schema expectedSchema = getExpectedWrapperForNullablesSchema();
    assertSchemasEqual(expectedSchema, schemaAndValue.schema());
    Struct expected = getExpectedWrapperForNullablesData();
    assertEquals(expected, schemaAndValue.value());

    byte[] messageBytes = getMessageBytes(protobufData, schemaAndValue);
    assertArrayEquals(messageBytes, message.toByteArray());
  }

  private Schema getExpectedWrapperForNullablesSchema() {
    final SchemaBuilder schemaBuilder = SchemaBuilder.struct();
    schemaBuilder.name("KeyValueWrapperMessage");
    schemaBuilder.field("key",
            SchemaBuilder.int32().parameter(PROTOBUF_TYPE_TAG, String.valueOf(1)).build()
    );
    schemaBuilder.field("wrappedValue",
            SchemaBuilder.string().optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(2)).build()
    );
    schemaBuilder.field("wrappedValue2",
            SchemaBuilder.int64().optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(3)).build()
    );
    return schemaBuilder.build();
  }

  private Struct getExpectedWrapperForNullablesData() {
    Schema schema = getExpectedWrapperForNullablesSchema();
    Struct result = new Struct(schema.schema());
    result.put("key", 123);
    result.put("wrappedValue", "hi");
    result.put("wrappedValue2", 456L);
    return result;
  }

  @Test
  public void testRoundTripConnectNoOptionalForNullables() throws Exception {
    KeyValueOptional.KeyValueOptionalMessage message =
        KeyValueOptional.KeyValueOptionalMessage.newBuilder()
            .setKey(123)
            .setValue("hi")
            .build();
    SchemaAndValue schemaAndValue = getSchemaAndValue(message);
    Schema expectedSchema = getExpectedNoOptionalForNullablesSchema();
    assertSchemasEqual(expectedSchema, schemaAndValue.schema());
    Struct expected = getExpectedNoOptionalForNullablesData();
    assertEquals(expected, schemaAndValue.value());

    byte[] messageBytes = getMessageBytes(schemaAndValue);
    assertArrayEquals(messageBytes, message.toByteArray());
  }

  private Schema getExpectedNoOptionalForNullablesSchema() {
    final SchemaBuilder schemaBuilder = SchemaBuilder.struct();
    schemaBuilder.name("KeyValueOptionalMessage");
    schemaBuilder.field("key",
        SchemaBuilder.int32().optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(1)).build()
    );
    schemaBuilder.field("value",
        SchemaBuilder.string().optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(2)).build()
    );
    return schemaBuilder.build();
  }

  private Struct getExpectedNoOptionalForNullablesData() {
    Schema schema = getExpectedNoOptionalForNullablesSchema();
    Struct result = new Struct(schema.schema());
    result.put("key", 123);
    result.put("value", "hi");
    return result;
  }

  @Test
  public void testRoundTripConnectOptionalForNullables() throws Exception {
    ProtobufDataConfig protobufDataConfig = new ProtobufDataConfig.Builder()
        .with(ProtobufDataConfig.OPTIONAL_FOR_NULLABLES_CONFIG, true)
        .build();
    ProtobufData protobufData = new ProtobufData(protobufDataConfig);
    KeyValueOptional.KeyValueOptionalMessage message =
        KeyValueOptional.KeyValueOptionalMessage.newBuilder()
            .setKey(123)
            .setValue("hi")
            .build();
    SchemaAndValue schemaAndValue = getSchemaAndValue(protobufData, message);
    Schema expectedSchema = getExpectedOptionalForNullablesSchema();
    assertSchemasEqual(expectedSchema, schemaAndValue.schema());
    Struct expected = getExpectedOptionalForNullablesData();
    assertEquals(expected, schemaAndValue.value());

    byte[] messageBytes = getMessageBytes(protobufData, schemaAndValue);
    assertArrayEquals(messageBytes, message.toByteArray());
  }

  private Schema getExpectedOptionalForNullablesSchema() {
    final SchemaBuilder schemaBuilder = SchemaBuilder.struct();
    schemaBuilder.name("KeyValueOptionalMessage");
    schemaBuilder.field("key",
        SchemaBuilder.int32().parameter(PROTOBUF_TYPE_TAG, String.valueOf(1)).build()
    );
    schemaBuilder.field("value",
        SchemaBuilder.string().optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(2)).build()
    );
    return schemaBuilder.build();
  }

  private Struct getExpectedOptionalForNullablesData() {
    Schema schema = getExpectedOptionalForNullablesSchema();
    Struct result = new Struct(schema.schema());
    result.put("key", 123);
    result.put("value", "hi");
    return result;
  }

  private static final String ONEOF_WRAPPER_SCHEMA = "syntax = \"proto3\";\n"
      + "package io.confluent.test;\n"
      + "import \"google/protobuf/wrappers.proto\";\n"
      + "message OneofWrapFixed {\n"
      + "  int32 id = 1;\n"
      + "  string name = 2;\n"
      + "  google.protobuf.StringValue nickname = 3;\n"
      + "  google.protobuf.Int32Value priority = 4;\n"
      + "  google.protobuf.BoolValue verified = 5;\n"
      + "  oneof payload {\n"
      + "    string text_payload = 6;\n"
      + "    int64 number_payload = 7;\n"
      + "  }\n"
      + "}\n";

  @Test
  public void testOneofWithWrapperForNullables() throws Exception {
    ProtobufDataConfig config = new ProtobufDataConfig.Builder()
        .with(ProtobufDataConfig.WRAPPER_FOR_NULLABLES_CONFIG, true)
        .with(ProtobufDataConfig.GENERATE_INDEX_FOR_UNIONS_CONFIG, false)
        .build();
    assertOneofMembersOptionalAndRoundTrip(config, false);
  }

  @Test
  public void testOneofWithOptionalForNullables() throws Exception {
    ProtobufDataConfig config = new ProtobufDataConfig.Builder()
        .with(ProtobufDataConfig.OPTIONAL_FOR_NULLABLES_CONFIG, true)
        .with(ProtobufDataConfig.GENERATE_INDEX_FOR_UNIONS_CONFIG, false)
        .build();
    assertOneofMembersOptionalAndRoundTrip(config, false);
  }

  @Test
  public void testFlattenedOneofWithWrapperForNullables() throws Exception {
    ProtobufDataConfig config = new ProtobufDataConfig.Builder()
        .with(ProtobufDataConfig.WRAPPER_FOR_NULLABLES_CONFIG, true)
        .with(ProtobufDataConfig.FLATTEN_UNIONS_CONFIG, true)
        .build();
    assertOneofMembersOptionalAndRoundTrip(config, true);
  }

  @Test
  public void testFlattenedOneofWithOptionalForNullables() throws Exception {
    ProtobufDataConfig config = new ProtobufDataConfig.Builder()
        .with(ProtobufDataConfig.OPTIONAL_FOR_NULLABLES_CONFIG, true)
        .with(ProtobufDataConfig.FLATTEN_UNIONS_CONFIG, true)
        .build();
    assertOneofMembersOptionalAndRoundTrip(config, true);
  }

  private void assertOneofMembersOptionalAndRoundTrip(ProtobufDataConfig config, boolean flatten)
      throws Exception {
    ProtobufData protobufData = new ProtobufData(config);
    ProtobufSchema protobufSchema = new ProtobufSchema(ONEOF_WRAPPER_SCHEMA);
    Descriptor descriptor = protobufSchema.toDescriptor();

    // Union (oneof) members must be optional, since at most one is ever set. Without this,
    // the nullable configs leave them required and validation rejects the unset member.
    // When unions are flattened the members are top-level fields; otherwise they live in a
    // nested "payload" struct.
    Schema connectSchema = protobufData.toConnectSchema(protobufSchema);
    Schema membersSchema = flatten ? connectSchema : connectSchema.field("payload").schema();
    assertTrue(membersSchema.field("text_payload").schema().isOptional());
    assertTrue(membersSchema.field("number_payload").schema().isOptional());

    // Setting either oneof member must deserialize and validate without crashing,
    // even though the other member is absent (null). For the (non-flattened) union
    // representation, writing the data back must also faithfully reproduce the original
    // protobuf: oneof members must stay plain scalars rather than being rewritten as
    // google.protobuf wrapper messages. Flattening unions is inherently lossy for the oneof
    // structure, so byte-faithful restore is only asserted for the union representation.
    assertOneofBranchRoundTrips(protobufData, protobufSchema, descriptor, flatten,
        "text_payload", "hello");
    assertOneofBranchRoundTrips(protobufData, protobufSchema, descriptor, flatten,
        "number_payload", 7L);
  }

  private void assertOneofBranchRoundTrips(
      ProtobufData protobufData,
      ProtobufSchema protobufSchema,
      Descriptor descriptor,
      boolean flatten,
      String payloadField,
      Object payloadValue) {
    // Only the oneof member is set, isolating its round-trip from the (separate) handling of
    // wrapper-typed fields such as "nickname".
    DynamicMessage message = DynamicMessage.newBuilder(descriptor)
        .setField(descriptor.findFieldByName("id"), 42)
        .setField(descriptor.findFieldByName("name"), "alice")
        .setField(descriptor.findFieldByName(payloadField), payloadValue)
        .build();
    byte[] originalBytes = message.toByteArray();

    SchemaAndValue schemaAndValue = protobufData.toConnectData(protobufSchema, message);
    // Mirrors the converter validation path that previously threw for the unset oneof member.
    ConnectSchema.validateValue(schemaAndValue.schema(), schemaAndValue.value());

    Struct value = (Struct) schemaAndValue.value();
    Struct members = flatten ? value : (Struct) value.get("payload");
    assertEquals(payloadValue, members.get(payloadField));

    // Write-side fidelity is only asserted for the (non-flattened) union representation. With
    // flattenUnions the oneof grouping is lost on read (members become plain top-level fields),
    // so the converter cannot reconstruct the oneof on write and a byte-faithful round-trip is
    // not achievable by design; these flattened cases therefore verify the read side only.
    if (!flatten) {
      // Write the Connect data back to protobuf. The regenerated schema must keep the oneof
      // member as its original scalar type (not a google.protobuf wrapper message), and the
      // serialized bytes must match the original exactly so that restore is faithful.
      ProtobufSchemaAndValue back =
          protobufData.fromConnectData(schemaAndValue.schema(), schemaAndValue.value());
      FieldDescriptor regeneratedField =
          back.getSchema().toDescriptor().findFieldByName(payloadField);
      assertEquals(descriptor.findFieldByName(payloadField).getType(), regeneratedField.getType());
      assertArrayEquals(originalBytes, ((Message) back.getValue()).toByteArray());
    }
  }

  private static final String WRAPPER_ONEOF_SCHEMA = "syntax = \"proto3\";\n"
      + "package io.confluent.test;\n"
      + "import \"google/protobuf/wrappers.proto\";\n"
      + "message WrapperOneofMessage {\n"
      + "  google.protobuf.StringValue display_name = 2;\n"   // wrapper, NOT in oneof
      + "  google.protobuf.BoolValue verified = 3;\n"         // wrapper, NOT in oneof
      + "  oneof payment_method {\n"
      + "    google.protobuf.StringValue credit_card = 7;\n"  // wrapper IN oneof
      + "    google.protobuf.StringValue bank_account = 8;\n" // wrapper IN oneof
      + "  }\n"
      + "  oneof contact_info {\n"
      + "    string email = 5;\n"                             // plain string IN oneof
      + "    string phone = 6;\n"                             // plain string IN oneof
      + "  }\n"
      + "  oneof mixed_choice {\n"
      + "    google.protobuf.Int32Value count = 9;\n"         // wrapper IN oneof
      + "    string note = 10;\n"                             // plain string IN oneof
      + "  }\n"
      + "}\n";

  @Test
  public void testWrapperTypedOneofMembersRoundTrip() throws Exception {
    ProtobufDataConfig config = new ProtobufDataConfig.Builder()
        .with(ProtobufDataConfig.WRAPPER_FOR_NULLABLES_CONFIG, true)
        .with(ProtobufDataConfig.GENERATE_INDEX_FOR_UNIONS_CONFIG, false)
        .build();
    ProtobufData protobufData = new ProtobufData(config);
    ProtobufSchema protobufSchema = new ProtobufSchema(WRAPPER_ONEOF_SCHEMA);
    Descriptor descriptor = protobufSchema.toDescriptor();

    // Read side: wrapper types are unwrapped to optional scalars whether or not they are in a
    // oneof. A wrapper-typed oneof member additionally carries the wrapper marker, which is how
    // the write side tells it apart from a plain scalar member (both are optional scalars).
    Schema connectSchema = protobufData.toConnectSchema(protobufSchema);
    Schema displayName = connectSchema.field("display_name").schema();
    assertEquals(Schema.Type.STRING, displayName.type());
    assertTrue(displayName.isOptional());
    assertNull(displayName.parameters().get(PROTOBUF_TYPE_WRAPPER));   // not a oneof member

    Schema creditCard = connectSchema.field("payment_method").schema().field("credit_card").schema();
    assertEquals(Schema.Type.STRING, creditCard.type());
    assertEquals("true", creditCard.parameters().get(PROTOBUF_TYPE_WRAPPER));   // wrapper in oneof

    Schema email = connectSchema.field("contact_info").schema().field("email").schema();
    assertEquals(Schema.Type.STRING, email.type());
    assertNull(email.parameters().get(PROTOBUF_TYPE_WRAPPER));   // plain scalar in oneof

    // A single oneof mixing a wrapper-typed member and a plain member: the marker is per-member,
    // so only the wrapper member carries it.
    Schema mixed = connectSchema.field("mixed_choice").schema();
    assertEquals(Schema.Type.INT32, mixed.field("count").schema().type());
    assertEquals("true", mixed.field("count").schema().parameters().get(PROTOBUF_TYPE_WRAPPER));
    assertEquals(Schema.Type.STRING, mixed.field("note").schema().type());
    assertNull(mixed.field("note").schema().parameters().get(PROTOBUF_TYPE_WRAPPER));

    // Each oneof branch must round-trip byte-for-byte: a wrapper member stays a wrapper message
    // and a plain member stays a plain scalar.
    assertWrapperOneofRoundTrips(protobufData, protobufSchema, descriptor, "credit_card", "email");
    assertWrapperOneofRoundTrips(protobufData, protobufSchema, descriptor, "bank_account", "phone");

    // Same, but for the two members of the single mixed oneof.
    FieldDescriptor countField = descriptor.findFieldByName("count");
    Descriptor int32ValueDesc = countField.getMessageType();
    DynamicMessage countValue = DynamicMessage.newBuilder(int32ValueDesc)
        .setField(int32ValueDesc.findFieldByName("value"), 5)
        .build();
    assertOneofMemberRoundTrips(protobufData, protobufSchema, descriptor,
        "count", countValue, FieldDescriptor.Type.MESSAGE);
    assertOneofMemberRoundTrips(protobufData, protobufSchema, descriptor,
        "note", "hello", FieldDescriptor.Type.STRING);
  }

  private void assertOneofMemberRoundTrips(
      ProtobufData protobufData,
      ProtobufSchema protobufSchema,
      Descriptor descriptor,
      String field,
      Object value,
      FieldDescriptor.Type expectedType) {
    DynamicMessage message = DynamicMessage.newBuilder(descriptor)
        .setField(descriptor.findFieldByName(field), value)
        .build();
    byte[] originalBytes = message.toByteArray();

    SchemaAndValue schemaAndValue = protobufData.toConnectData(protobufSchema, message);
    ConnectSchema.validateValue(schemaAndValue.schema(), schemaAndValue.value());

    ProtobufSchemaAndValue back =
        protobufData.fromConnectData(schemaAndValue.schema(), schemaAndValue.value());
    Descriptor regenerated = back.getSchema().toDescriptor();
    assertEquals(expectedType, regenerated.findFieldByName(field).getType());
    assertArrayEquals(originalBytes, ((Message) back.getValue()).toByteArray());
  }

  private void assertWrapperOneofRoundTrips(
      ProtobufData protobufData,
      ProtobufSchema protobufSchema,
      Descriptor descriptor,
      String paymentField,
      String contactField) {
    FieldDescriptor displayNameField = descriptor.findFieldByName("display_name");
    Descriptor stringValueDesc = displayNameField.getMessageType();
    DynamicMessage stringValue = DynamicMessage.newBuilder(stringValueDesc)
        .setField(stringValueDesc.findFieldByName("value"), "shopper")
        .build();
    DynamicMessage paymentValue = DynamicMessage.newBuilder(stringValueDesc)
        .setField(stringValueDesc.findFieldByName("value"), "secret")
        .build();
    DynamicMessage message = DynamicMessage.newBuilder(descriptor)
        .setField(displayNameField, stringValue)                      // non-oneof wrapper
        .setField(descriptor.findFieldByName(paymentField), paymentValue)  // wrapper in oneof
        .setField(descriptor.findFieldByName(contactField), "a@b.com")     // plain string in oneof
        .build();
    byte[] originalBytes = message.toByteArray();

    SchemaAndValue schemaAndValue = protobufData.toConnectData(protobufSchema, message);
    ConnectSchema.validateValue(schemaAndValue.schema(), schemaAndValue.value());

    ProtobufSchemaAndValue back =
        protobufData.fromConnectData(schemaAndValue.schema(), schemaAndValue.value());
    Descriptor regenerated = back.getSchema().toDescriptor();
    // Wrapper members stay wrapper messages; plain members stay plain scalars.
    assertEquals(FieldDescriptor.Type.MESSAGE, regenerated.findFieldByName(paymentField).getType());
    assertEquals(FieldDescriptor.Type.STRING, regenerated.findFieldByName(contactField).getType());
    assertArrayEquals(originalBytes, ((Message) back.getValue()).toByteArray());
  }

  @Test
  public void testToConnectRecursiveSchema() {
    ProtobufSchema protobufSchema = new ProtobufSchema(
        RecursiveKeyValue.RecursiveKeyValueMessage.getDescriptor());
    ProtobufData protobufData = new ProtobufData();
    Schema expected = getRecursiveSchema();
    Schema actual = protobufData.toConnectSchema(protobufSchema);
    assertEquals(expected.field("key"), actual.field("key"));
    assertEquals(expected.field("value"), actual.field("value"));
    Schema expectedNested = expected.field("key_value").schema();
    Schema actualNested = actual.field("key_value").schema();
    assertEquals(expectedNested.name(), actualNested.name());
    assertEquals(expectedNested.type(), actualNested.type());
    assertEquals(expectedNested.parameters(), actualNested.parameters());
  }

  @Test
  public void testMultipleOneofs() throws Exception {
    String schema = "syntax = \"proto3\";\n"
        + "\n"
        + "package foo;\n"
        + "\n"
        + "message Customer {\n"
        + "    int64 count = 1;\n"
        + "    string first_name = 2;\n"
        + "    string last_name = 3;\n"
        + "    string address = 4;\n"
        + "    oneof survey_id {\n"
        + "        string survey_response_id = 5;\n"
        + "        string outgoing_action_id = 6;\n"
        + "    }\n"
        + "    oneof comment {\n"
        + "        string email = 7;\n"
        + "        string platform = 8;\n"
        + "    }\n"
        + "}";
    ProtobufSchema protobufSchema = new ProtobufSchema(schema);
    Map<String, Object> configs = new HashMap<>();
    ProtobufData protobufData = new ProtobufData(new ProtobufDataConfig(configs));
    String json = "{\"count\":\"0\",\"firstName\":\"Bob\",\"lastName\":\"Jones\",\"address\":\"123 Main St\",\"outgoingActionId\":\"my outgoing_action_id\",\"platform\":\"my platform\"}";
    Message message = (Message) ProtobufSchemaUtils.toObject(json, protobufSchema);
    SchemaAndValue result = protobufData.toConnectData(protobufSchema, message);
    Struct value = (Struct) result.value();
    assertEquals("my outgoing_action_id", ((Struct) value.get("survey_id_0")).get("outgoing_action_id"));
    assertEquals("my platform", ((Struct) value.get("comment_1")).get("platform"));
  }

  @Test
  public void testDiamond() throws Exception {
    String schema = "syntax = \"proto3\";\n"
        + "package com.mycorp.mynamespace;\n"
        + "\n"
        + "message SampleRecord {\n"
        + "  int32 my_field1 = 1;\n"
        + "  int32 totalAmount = 2;\n"
        + "  Org payee = 3;\n"
        + "}\n"
        + "message Org {\n"
        + "  string id = 1;\n"
        + "  string name = 2;\n"
        + "  PAdd contactAddress = 3;\n"
        + "  repeated Location locations = 4;\n"
        + "}\n"
        + "message PAdd {\n"
        + "  string postalAddress = 1;\n"
        + "  PAddType type = 2;\n"
        + "}\n"
        + "message Location {\n"
        + "  string id = 1;\n"
        + "  string name = 2;\n"
        + "  PAdd physicalAddress = 3;\n"
        + "}\n"
        + "enum PAddType {\n"
        + "  POSTAL_ADDRESS_TYPE_UNSPECIFIED = 0;\n"
        + "  POSTAL = 1;\n"
        + "  PHYSICAL = 2;\n"
        + "}";
    ProtobufSchema protobufSchema = new ProtobufSchema(schema);
    Map<String, Object> configs = new HashMap<>();
    ProtobufData protobufData = new ProtobufData(new ProtobufDataConfig(configs));
    Schema connectSchema = protobufData.toConnectSchema(protobufSchema);
    ProtobufSchema protobufSchema2 = protobufData.fromConnectSchema(connectSchema);
    assertNotNull(protobufSchema2);
  }

  @Test
  public void testToConnectFullyQualifiedSchema() {
    String schema = "syntax = \"proto3\";\n"
        + "\n"
        + "package foo;\n"
        + "\n"
        + "message Event {\n"
        + "  Action action = 1;\n"
        + "  Target target = 2;\n"
        + "\n"
        + "  message Target {\n"
        + "    oneof payload {\n"
        + "      string payload_id = 1;\n"
        + "      Action action = 2;\n"
        + "    }\n"
        + "    enum Action {\n"
        + "      ON  = 0;\n"
        + "      OFF = 1;\n"
        + "    }\n"
        + "  }\n"
        + "\n"
        + "  oneof payload {\n"
        + "    string payload_id = 3;\n"
        + "  }\n"
        + "\n"
        + "  enum Action {\n"
        + "    ON  = 0;\n"
        + "    OFF = 1;\n"
        + "  }\n"
        + "}";
    ProtobufSchema protobufSchema = new ProtobufSchema(schema);
    Map<String, Object> configs = new HashMap<>();
    configs.put(ProtobufDataConfig.ENHANCED_PROTOBUF_SCHEMA_SUPPORT_CONFIG, true);
    ProtobufData protobufData = new ProtobufData(new ProtobufDataConfig(configs));
    Schema actual = protobufData.toConnectSchema(protobufSchema);
    assertEquals("io.confluent.connect.protobuf.Union.foo.Event.payload",
        actual.field("payload_0").schema().name());
    assertEquals("foo.Event.Action", actual.field("action").schema().name());
  }

  @Test
  public void testToConnectFullyQualifiedMapSchema() {
    String schema = "syntax = \"proto3\";\n"
        + "\n"
        + "option java_package = \"io.confluent.connect.protobuf.test\";\n"
        + "\n"
        + "message Customer {\n"
        + "  map<string,string> tags = 1;\n"
        + "  Meta meta = 2;\n"
        + "}\n"
        + "\n"
        + "message Meta {\n"
        + "  map<string,Value> tags = 2;\n"
        + "}\n"
        + "\n"
        + "message Value{\n"
        + "  float a=1;\n"
        + "  float b=2;\n"
        + "}\n";

    ProtobufSchema protobufSchema = new ProtobufSchema(schema);
    Map<String, Object> configs = new HashMap<>();
    configs.put(ProtobufDataConfig.ENHANCED_PROTOBUF_SCHEMA_SUPPORT_CONFIG, true);
    ProtobufData protobufData = new ProtobufData(new ProtobufDataConfig(configs));
    Schema actual = protobufData.toConnectSchema(protobufSchema);
    assertEquals("Customer.tags",
        actual.field("tags").schema().name());
    assertEquals("Meta.tags", actual.field("meta").schema().field("tags").schema().name());
  }


  @Test
  public void testToConnectOptionalProto2() {
    KeyValueProto2.KeyValueMessage2 message = KeyValueProto2.KeyValueMessage2.newBuilder()
        .setKey(123)
        .build();

    ProtobufSchema protobufSchema = new ProtobufSchema(message.getDescriptorForType());
    ProtobufData protobufData = new ProtobufData();
    SchemaAndValue result = protobufData.toConnectData(protobufSchema, message);
    Struct value = (Struct) result.value();
    assertNull(value.get("value"));
  }


  @Test
  public void testToConnectOptionalProto2Disabled() {
    KeyValueProto2.KeyValueMessage2 message = KeyValueProto2.KeyValueMessage2.newBuilder()
        .setKey(123)
        .build();

    ProtobufSchema protobufSchema = new ProtobufSchema(message.getDescriptorForType());
    Map<String, Object> configs = new HashMap<>();
    configs.put(ProtobufDataConfig.OPTIONAL_FOR_PROTO2_CONFIG, false);  // for backward compat
    ProtobufData protobufData = new ProtobufData(new ProtobufDataConfig(configs));
    SchemaAndValue result = protobufData.toConnectData(protobufSchema, message);
    Struct value = (Struct) result.value();
    assertNotNull(value.get("value"));
  }


  @Test
  public void testToConnectMultipleMapReferences() throws Exception {
    AttributeFieldEntry entry1 = AttributeFieldEntry.newBuilder()
        .setKey("key1").setValue("value1").build();
    AttributeFieldEntry entry2 = AttributeFieldEntry.newBuilder()
        .setKey("key2").setValue("value2").build();
    AttributeFieldEntry entry3 = AttributeFieldEntry.newBuilder()
        .setKey("key3").setValue("value3").build();
    AttributeFieldEntry entry4 = AttributeFieldEntry.newBuilder()
        .setKey("key4").setValue("value4").build();
    MapReferencesMessage message = MapReferencesMessage.newBuilder()
        .addMap1(entry1)
        .addMap2(entry2)
        .setNotAMap1(entry3)
        .setNotAMap2(entry4)
        .build();

    ProtobufData protobufData = new ProtobufData();
    ProtobufSchema protobufSchema = new ProtobufSchema(message.getDescriptorForType());
    SchemaAndValue result = protobufData.toConnectData(protobufSchema, message);

    final SchemaBuilder structBuilder = SchemaBuilder.struct();
    structBuilder.name("AttributeFieldEntry");
    structBuilder.field("key", SchemaBuilder.string()
        .optional()
        .parameter(PROTOBUF_TYPE_TAG, String.valueOf(1))
        .build());
    structBuilder.field("value", SchemaBuilder.string()
        .optional()
        .parameter(PROTOBUF_TYPE_TAG, String.valueOf(2))
        .build());
    final SchemaBuilder builder = SchemaBuilder.struct();
    builder.name("MapReferencesMessage");
    builder.field("map1", SchemaBuilder.map(
        OPTIONAL_STRING_SCHEMA,
        SchemaBuilder.string()
            .optional()
            .parameter(PROTOBUF_TYPE_TAG, String.valueOf(2))
            .build()
        ).name("attribute_field").optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(1)).build()
    );
    builder.field("map2", SchemaBuilder.map(
        OPTIONAL_STRING_SCHEMA,
        SchemaBuilder.string()
            .optional()
            .parameter(PROTOBUF_TYPE_TAG, String.valueOf(2))
            .build()
        ).name("attribute_field").optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(2)).build()
    );
    builder.field("notAMap1", structBuilder
        .optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(3)).build()
    );
    builder.field("notAMap2", new SchemaWrapper(structBuilder)
        .optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(4)).build()
    );
    Schema expectedSchema = builder.build();
    assertSchemasEqual(expectedSchema, result.schema());

    Struct expected = new Struct(expectedSchema);
    expected.put("map1", Collections.singletonMap("key1", "value1"));
    expected.put("map2", Collections.singletonMap("key2", "value2"));
    expected.put("notAMap1", new Struct(expectedSchema.field("notAMap1").schema())
        .put("key", "key3")
        .put("value", "value3"));
    expected.put("notAMap2", new Struct(expectedSchema.field("notAMap2").schema())
        .put("key", "key4")
        .put("value", "value4"));
    assertEquals(expected.get("map1"), ((Struct)result.value()).get("map1"));
    assertEquals(expected.get("map2"), ((Struct)result.value()).get("map2"));
    assertEquals(expected.get("notAMap1"), ((Struct)result.value()).get("notAMap1"));
    // Extract structs as can't compare SchemaWrapper instances
    Struct expectedNotAMap2 = (Struct) expected.get("notAMap2");
    Struct actualNotAMap2 = (Struct) ((Struct)result.value()).get("notAMap2");
    assertEquals(expectedNotAMap2.get("key"), actualNotAMap2.get("key"));
    assertEquals(expectedNotAMap2.get("value"), actualNotAMap2.get("value"));
  }

  @Test
  public void testFromConnectRecursiveSchema() {
    Descriptor expected = RecursiveKeyValue.RecursiveKeyValueMessage.getDescriptor();
    ProtobufData protobufData = new ProtobufData();
    ProtobufSchema protobufSchema = protobufData.fromConnectSchema(getRecursiveSchema());
    Descriptor actual = protobufSchema.toDescriptor();
    FieldDescriptor expectedKey = expected.findFieldByName("key");
    FieldDescriptor expectedValue = expected.findFieldByName("value");
    FieldDescriptor expectedKeyValue = expected.findFieldByName("key_value");
    FieldDescriptor actualKey = actual.findFieldByName("key");
    FieldDescriptor actualValue = actual.findFieldByName("value");
    FieldDescriptor actualKeyValue = actual.findFieldByName("key_value");
    assertEquals(expectedKey.getType(), actualKey.getType());
    assertEquals(expectedKey.getNumber(), actualKey.getNumber());
    assertEquals(expectedValue.getType(), actualValue.getType());
    assertEquals(expectedValue.getNumber(), actualValue.getNumber());
    assertEquals(expectedKeyValue.getNumber(), actualKeyValue.getNumber());
  }

  private Schema getRecursiveSchema() {
    final SchemaBuilder schemaBuilder = SchemaBuilder.struct();
    schemaBuilder.name("RecursiveKeyValueMessage");
    schemaBuilder.field("key",
        SchemaBuilder.int32().optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(1)).build()
    );
    schemaBuilder.field("value",
        SchemaBuilder.string().optional().parameter(PROTOBUF_TYPE_TAG, String.valueOf(2)).build()
    );
    schemaBuilder.field("key_value",
        new SchemaWrapper(schemaBuilder)
            .optional()
            .parameter(PROTOBUF_TYPE_TAG, String.valueOf(10))
            .build()
    );
    return schemaBuilder.build();
  }
}
