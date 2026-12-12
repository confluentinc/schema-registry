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

package io.confluent.kafka.schemaregistry.protobuf;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.module.SimpleModule;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.google.common.collect.ImmutableSet;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldOptions;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.MessageOptions;
import com.google.protobuf.DescriptorProtos.OneofDescriptorProto;
import com.google.protobuf.DescriptorProtos.OneofOptions;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.EnumDescriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Int32Value;
import com.google.protobuf.Int64Value;
import com.google.protobuf.Message;
import com.squareup.wire.schema.internal.parser.ProtoFileElement;
import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaEntity;
import io.confluent.kafka.schemaregistry.SchemaProvider;
import io.confluent.kafka.schemaregistry.SimpleParsedSchemaHolder;
import io.confluent.kafka.schemaregistry.client.MockSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.entities.Metadata;
import io.confluent.kafka.schemaregistry.client.rest.entities.Rule;
import io.confluent.kafka.schemaregistry.client.rest.entities.RuleKind;
import io.confluent.kafka.schemaregistry.client.rest.entities.RuleMode;
import io.confluent.kafka.schemaregistry.client.rest.entities.Schema;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaReference;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.RegisterSchemaResponse;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.schemaregistry.protobuf.MessageIndexes;
import io.confluent.kafka.schemaregistry.protobuf.ProtobufSchema.Format;
import io.confluent.kafka.schemaregistry.protobuf.ProtobufSchemaUtils.FormatContext;
import io.confluent.kafka.schemaregistry.protobuf.diff.Context;
import io.confluent.kafka.schemaregistry.protobuf.dynamic.DynamicSchema;
import io.confluent.kafka.schemaregistry.protobuf.dynamic.FieldDefinition;
import io.confluent.kafka.schemaregistry.protobuf.dynamic.MessageDefinition;
import io.confluent.kafka.schemaregistry.rules.FieldTransform;
import io.confluent.kafka.schemaregistry.rules.RuleContext;
import io.confluent.kafka.schemaregistry.rules.RuleContext.FieldContext;
import io.confluent.kafka.schemaregistry.rules.ValidationRuleError;
import io.confluent.kafka.schemaregistry.rules.ValidationRuleExecutor;
import io.confluent.protobuf.MetaProto;
import io.confluent.protobuf.MetaProto.Meta;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.utils.ByteUtils;

import io.confluent.kafka.schemaregistry.CompatibilityLevel;
import io.confluent.kafka.schemaregistry.protobuf.diff.ResourceLoader;

import static io.confluent.kafka.schemaregistry.protobuf.ProtobufSchema.PROTO3;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class ProtobufSchemaTest {

  private static final ObjectMapper objectMapper = new ObjectMapper();

  private static final String recordSchemaString = "syntax = \"proto3\";\n"
      + "\n"
      + "option java_package = \"io.confluent.kafka.serializers.protobuf.test\";\n"
      + "option java_outer_classname = \"TestMessageProtos\";\n"
      + "\n"
      + "import \"google/protobuf/descriptor.proto\";\n"
      + "\n"
      + "message TestMessage {\n"
      + "    string test_string = 1 [json_name = \"test_str\"];\n"
      + "    bool test_bool = 2;\n"
      + "    bytes test_bytes = 3;\n"
      + "    double test_double = 4;\n"
      + "    float test_float = 5;\n"
      + "    fixed32 test_fixed32 = 6;\n"
      + "    fixed64 test_fixed64 = 7;\n"
      + "    int32 test_int32 = 8;\n"
      + "    int64 test_int64 = 9;\n"
      + "    sfixed32 test_sfixed32 = 10;\n"
      + "    sfixed64 test_sfixed64 = 11;\n"
      + "    sint32 test_sint32 = 12;\n"
      + "    sint64 test_sint64 = 13;\n"
      + "    uint32 test_uint32 = 14;\n"
      + "    uint64 test_uint64 = 15;\n"
      + "}\n";

  private static final ProtobufSchema recordSchema = new ProtobufSchema(recordSchemaString);

  private static final String arraySchemaString = "syntax = \"proto3\";\n"
      + "\n"
      + "option java_package = \"io.confluent.kafka.serializers.protobuf.test\";\n"
      + "option java_outer_classname = \"TestArrayProtos\";\n"
      + "\n"
      + "import \"google/protobuf/descriptor.proto\";\n"
      + "\n"
      + "message TestArray {\n"
      + "    repeated string test_array = 1;\n"
      + "}\n";

  private static final ProtobufSchema arraySchema = new ProtobufSchema(arraySchemaString);

  private static final String mapSchemaString = "syntax = \"proto3\";\n"
      + "\n"
      + "option java_package = \"io.confluent.kafka.serializers.protobuf.test\";\n"
      + "option java_outer_classname = \"TestMapProtos\";\n"
      + "\n"
      + "import \"google/protobuf/descriptor.proto\";\n"
      + "\n"
      + "message TestMap {\n"
      + "    map<string, string> test_map = 1;\n"
      + "}\n";

  private static final ProtobufSchema mapSchema = new ProtobufSchema(mapSchemaString);

  private static final String mapEntrySchemaString = "syntax = \"proto3\";\n"
      + "\n"
      + "import \"google/protobuf/descriptor.proto\";\n"
      + "\n"
      + "option java_package = \"io.confluent.kafka.serializers.protobuf.test\";\n"
      + "option java_outer_classname = \"TestMapProtos\";\n"
      + "\n"
      + "message TestMap {\n"
      + "  repeated TestMapEntry test_map = 1;\n"
      + "\n"
      + "  message TestMapEntry {\n"
      + "    option map_entry = true;\n"
      + "  \n"
      + "    string key = 1;\n"
      + "    string value = 2;\n"
      + "  }\n"
      + "}\n";

  private static final ProtobufSchema mapEntrySchema = new ProtobufSchema(mapEntrySchemaString);

  private static final String unionSchemaString = "syntax = \"proto3\";\n"
      + "\n"
      + "option java_package = \"io.confluent.kafka.serializers.protobuf.test\";\n"
      + "option java_outer_classname = \"TestUnionProtos\";\n"
      + "\n"
      + "import \"google/protobuf/descriptor.proto\";\n"
      + "\n"
      + "message TestUnion {\n"
      + "    oneof test_oneof {\n"
      + "        string name = 1;\n"
      + "        int32 age = 2;\n"
      + "    }\n"
      + "}\n";

  private static final ProtobufSchema unionSchema = new ProtobufSchema(unionSchemaString);

  private static final String enumSchemaString = "syntax = \"proto3\";\n"
      + "\n"
      + "option java_package = \"io.confluent.kafka.serializers.protobuf.test\";\n"
      + "option java_outer_classname = \"TestEnumProtos\";\n"
      + "\n"
      + "import \"google/protobuf/descriptor.proto\";\n"
      + "\n"
      + "message TestEnum {\n"
      + "    enum Suit {\n"
      + "        SPADES = 0;\n"
      + "        HEARTS = 1;\n"
      + "        DIAMONDS = 2;\n"
      + "        CLUBS = 3;\n"
      + "    }\n"
      + "    Suit suit = 1;\n"
      + "}\n";

  private static final ProtobufSchema enumSchema = new ProtobufSchema(enumSchemaString);

  private static final String enumBeforeMessageSchemaString = "syntax = \"proto3\";\n"
      + "\n"
      + "option java_package = \"io.confluent.kafka.serializers.protobuf.test\";\n"
      + "option java_outer_classname = \"TestEnumProtos\";\n"
      + "\n"
      + "enum Suit {\n"
      + "  SPADES = 0;\n"
      + "  HEARTS = 1;\n"
      + "  DIAMONDS = 2;\n"
      + "  CLUBS = 3;\n"
      + "}\n"
      + "message TestEnum {\n"
      + "  int32 suit = 1;\n"
      + "}\n";

  private static final String enumAfterMessageSchemaString = "syntax = \"proto3\";\n"
      + "\n"
      + "option java_package = \"io.confluent.kafka.serializers.protobuf.test\";\n"
      + "option java_outer_classname = \"TestEnumProtos\";\n"
      + "\n"
      + "message TestEnum {\n"
      + "  int32 suit = 1;\n"
      + "}\n"
      + "enum Suit {\n"
      + "  SPADES = 0;\n"
      + "  HEARTS = 1;\n"
      + "  DIAMONDS = 2;\n"
      + "  CLUBS = 3;\n"
      + "}\n";

  private static final ProtobufSchema enumBeforeMessageSchema =
      new ProtobufSchema(enumBeforeMessageSchemaString);

  private static final String invalidSchemaString = "syntax = \"proto3\";\n"
      + "\n"
      + "option java_package = \"io.confluent.kafka.serializers.protobuf.test\";\n"
      + "option java_outer_classname = \"TestMessageProtos\";\n"
      + "\n"
      + "import \"google/protobuf/descriptor.proto\";\n"
      + "\n"
      + "message TestMessage {\n"
      + "    string test_string = 1 [json_name = \"test_str\"];\n"
      + "    int32 test_int32 = 8.01;\n"
      + "}\n";

  @Test
  public void testHasTopLevelField() {
    ParsedSchema parsedSchema = new ProtobufSchema(recordSchemaString);
    assertTrue(parsedSchema.hasTopLevelField("test_string"));
    assertFalse(parsedSchema.hasTopLevelField("doesNotExist"));
  }

  @Test
  public void testGetReservedFields() {
    Metadata reservedFieldMetadata = new Metadata(Collections.emptyMap(),
        Collections.singletonMap(ParsedSchema.RESERVED, "name, city"),
        Collections.emptySet());
    ParsedSchema parsedSchema = new ProtobufSchema(recordSchemaString,
        Collections.emptyList(),
        Collections.emptyMap(),
        reservedFieldMetadata,
        null,
        null,
        null);
    assertEquals(ImmutableSet.of("name", "city"), parsedSchema.getReservedFields());
  }

  @Test
  public void testRecordToProtobuf() throws Exception {
    String json = "{\n"
        + "    \"test_string\": \"string\",\n"
        + "    \"test_bool\": true,\n"
        + "    \"test_bytes\": \"aGVsbG8=\",\n"
        // base-64 encoded "hello"
        + "    \"test_double\": 800.25,\n"
        + "    \"test_float\": 23.4,\n"
        + "    \"test_fixed32\": 32,\n"
        + "    \"test_fixed64\": 64,\n"
        + "    \"test_int32\": 32,\n"
        + "    \"test_int64\": 64,\n"
        + "    \"test_sfixed32\": 32,\n"
        + "    \"test_sfixed64\": 64,\n"
        + "    \"test_sint32\": 32,\n"
        + "    \"test_sint64\": 64,\n"
        + "    \"test_uint32\": 32,\n"
        + "    \"test_uint64\": 64\n"
        + "}";

    Object result = ProtobufSchemaUtils.toObject(jsonTree(json), recordSchema);
    assertTrue(result instanceof DynamicMessage);
    DynamicMessage resultRecord = (DynamicMessage) result;
    Descriptor desc = resultRecord.getDescriptorForType();
    FieldDescriptor fd = desc.findFieldByName("test_string");
    assertEquals("string", resultRecord.getField(fd));
    fd = desc.findFieldByName("test_bool");
    assertEquals(true, resultRecord.getField(fd));
    fd = desc.findFieldByName("test_bytes");
    assertEquals("hello", ((ByteString) resultRecord.getField(fd)).toStringUtf8());
    fd = desc.findFieldByName("test_double");
    assertEquals(800.25, resultRecord.getField(fd));
    fd = desc.findFieldByName("test_float");
    assertEquals(23.4f, resultRecord.getField(fd));
    fd = desc.findFieldByName("test_fixed32");
    assertEquals(32, resultRecord.getField(fd));
    fd = desc.findFieldByName("test_fixed64");
    assertEquals(64L, resultRecord.getField(fd));
    fd = desc.findFieldByName("test_int32");
    assertEquals(32, resultRecord.getField(fd));
    fd = desc.findFieldByName("test_int64");
    assertEquals(64L, resultRecord.getField(fd));
    fd = desc.findFieldByName("test_sfixed32");
    assertEquals(32, resultRecord.getField(fd));
    fd = desc.findFieldByName("test_sfixed64");
    assertEquals(64L, resultRecord.getField(fd));
    fd = desc.findFieldByName("test_sint32");
    assertEquals(32, resultRecord.getField(fd));
    fd = desc.findFieldByName("test_sint64");
    assertEquals(64L, resultRecord.getField(fd));
    fd = desc.findFieldByName("test_uint32");
    assertEquals(32, resultRecord.getField(fd));
    fd = desc.findFieldByName("test_uint64");
    assertEquals(64L, resultRecord.getField(fd));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testArrayToProtobuf() throws Exception {
    String json = "{ \"test_array\": [\"one\", \"two\", \"three\"] }";

    Object result = ProtobufSchemaUtils.toObject(jsonTree(json), arraySchema);
    assertTrue(result instanceof DynamicMessage);
    DynamicMessage resultRecord = (DynamicMessage) result;
    Descriptor desc = resultRecord.getDescriptorForType();
    FieldDescriptor fd = desc.findFieldByName("test_array");
    assertArrayEquals(new String[]{"one", "two", "three"},
        ((List<String>) resultRecord.getField(fd)).toArray()
    );
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testMapToProtobuf() throws Exception {
    String json = "{ \"test_map\": {\"first\": \"one\", \"second\": \"two\"} }";

    Object result = ProtobufSchemaUtils.toObject(jsonTree(json), mapSchema);
    assertTrue(result instanceof DynamicMessage);
    DynamicMessage resultRecord = (DynamicMessage) result;
    Descriptor desc = resultRecord.getDescriptorForType();
    FieldDescriptor fd = desc.findFieldByName("test_map");
    assertEquals(2, ((List<DynamicMessage>) resultRecord.getField(fd)).size());

    ProtobufSchema mapDescriptor = new ProtobufSchema(mapSchema.toDescriptor());
    assertEquals(mapEntrySchema.toString(), mapDescriptor.toString());
  }

  @Test
  public void testUnionToProtobuf() throws Exception {
    Object result = ProtobufSchemaUtils.toObject(
        jsonTree("{\"name\":\"test string\"}"),
        unionSchema
    );
    assertTrue(result instanceof DynamicMessage);
    DynamicMessage resultRecord = (DynamicMessage) result;
    Descriptor desc = resultRecord.getDescriptorForType();
    FieldDescriptor fd = desc.findFieldByName("name");
    assertEquals("test string", resultRecord.getField(fd));

    result = ProtobufSchemaUtils.toObject(jsonTree("{\"age\":12}"), unionSchema);
    assertTrue(result instanceof DynamicMessage);
    resultRecord = (DynamicMessage) result;
    desc = resultRecord.getDescriptorForType();
    fd = desc.findFieldByName("age");
    assertEquals(12, resultRecord.getField(fd));
  }

  @Test
  public void testEnumToProtobuf() throws Exception {
    Object result = ProtobufSchemaUtils.toObject(jsonTree("{\"suit\":\"SPADES\"}"), enumSchema);
    DynamicMessage resultRecord = (DynamicMessage) result;
    Descriptor desc = resultRecord.getDescriptorForType();
    FieldDescriptor fd = desc.findFieldByName("suit");
    assertEquals("SPADES", resultRecord.getField(fd).toString());
  }

  @Test
  public void testOptionEscape() {
    String optionSchemaString = "syntax = \"proto3\";\n"
        + "\n"
        + "option java_package = \"io.confluent.kafka.serializers.protobuf.test\";\n"
        + "option java_outer_classname = \"TestOptionEscape\";\n"
        + "option testBackslash = \"backslash\\\\backslash\";\n"
        + "option testDoubleQuote = \"\\\"something\\\"\";\n"
        + "option testSingleQuote = \"\\'something\\'\";\n"
        + "option testNewline = \"newline\\n\";\n"
        + "option testBell = \"bell\\a\";\n"
        + "option testBackspace = \"backspace\\b\";\n"
        + "option testFormFeed = \"formFeed\\f\";\n"
        + "option testCarriageReturn = \"carriageReturn\\r\";\n"
        + "option testTab = \"tab\\t\";\n"
        + "option testVerticalTab = \"verticalTab\\v\";\n"
        + "\n"
        + "import \"google/protobuf/descriptor.proto\";\n"
        + "\n"
        + "message TestOptionEscape {\n"
        + "    option (source_ref) = \"https://someUrl.com\";\n"
        + "\n"
        + "    bool test_bool = 1;\n"
        + "}\n";

    ProtobufSchema schema = new ProtobufSchema(optionSchemaString);
    String parsed = schema.canonicalString();

    assertTrue(parsed.contains("backslash\\\\backslash"));
    assertTrue(parsed.contains("\\\"something\\\""));
    assertTrue(parsed.contains("\\'something\\'"));
    assertTrue(parsed.contains("newline\\n"));
    assertTrue(parsed.contains("bell\\a"));
    assertTrue(parsed.contains("backspace\\b"));
    assertTrue(parsed.contains("formFeed\\f"));
    assertTrue(parsed.contains("carriageReturn\\r"));
    assertTrue(parsed.contains("tab\\t"));
    assertTrue(parsed.contains("verticalTab\\v"));
    assertTrue(parsed.contains("https://someUrl.com"));
  }

  @Test
  public void testEnumOption() {
    String optionSchemaString = "import \"google/protobuf/descriptor.proto\";\n"
        + "enum FooParameterType {\n"
        + "   NUMBER = 1;\n"
        + "   STRING = 2;\n"
        + "}\n"
        + " \n"
        + "message FooOptions {\n"
        + "  optional string name = 1;\n"
        + "  optional FooParameterType type = 2; \n"
        + "} \n"
        + "extend google.protobuf.MessageOptions {\n"
        + "  repeated FooOptions foo = 12345;\n"
        + "}\n"
        + "\n"
        + "message Message {\n"
        + "  option (foo) = {\n"
        + "    name: \"test\"\n"
        + "    type: STRING\n"
        + "  };\n"
        + "  \n"
        + "  option (foo) = {\n"
        + "    name: \"test2\"\n"
        + "    type: NUMBER\n"
        + "  };\n"
        + "  \n"
        + "  optional int32 b = 2;\n"
        + "}";

    ProtobufSchema schema = new ProtobufSchema(optionSchemaString);
    String parsed = schema.canonicalString();

    assertTrue(parsed.contains("type: STRING"));
    assertTrue(parsed.contains("type: NUMBER"));
  }

  @Test
  public void testEnumReserved() {
    String schemaString = "\nimport \"google/protobuf/descriptor.proto\";\n"
        + "\n"
        + "message FooOptions {\n"
        + "  optional string name = 1;\n"
        + "  optional FooParameterType type = 2;\n"
        + "}\n"
        + "enum FooParameterType {\n"
        + "  reserved 20, 100 to max;\n"
        + "  reserved 10;\n"
        + "  reserved 1 to 3;\n"
        + "  reserved \"BAD\", \"OLD\";\n"
        + "  NUMBER = 1;\n"
        + "  STRING = 2;\n"
        + "}\n";

    String normalizedSchemaString = "\nimport \"google/protobuf/descriptor.proto\";\n"
        + "\n"
        + "message FooOptions {\n"
        + "  optional string name = 1;\n"
        + "  optional .FooParameterType type = 2;\n"
        + "}\n"
        + "enum FooParameterType {\n"
        + "  reserved 1 to 3;\n"
        + "  reserved 10;\n"
        + "  reserved 20;\n"
        + "  reserved 100 to max;\n"
        + "  reserved \"BAD\";\n"
        + "  reserved \"OLD\";\n"
        + "  NUMBER = 1;\n"
        + "  STRING = 2;\n"
        + "}\n";

    ProtobufSchema schema = new ProtobufSchema(schemaString);
    String parsed = schema.canonicalString();
    assertEquals(schemaString, parsed);

    String normalized = schema.normalize().canonicalString();
    assertEquals(normalizedSchemaString, normalized);
  }

  @Test
  public void testComplexCustomOptions() {
    String schemaString = "syntax = \"proto3\";\n"
        + "\n"
        + "import \"common/extensions.proto\";\n"
        + "import \"confluent/meta.proto\";\n"
        + "\n"
        + "package com.custom.example.v0;\n"
        + "\n"
        + "option go_package = \"example/v0;example\";\n"
        + "option java_multiple_files = true;\n"
        + "option (com.custom.map).subject = 'user-value';\n"
        + "option (com.custom.map).compatibility_mode = FULL;\n"
        + "option (.confluent.file_meta).doc = \"file meta\";\n"
        + "option (confluent.file_meta).params = [\n"
        + "      {\n"
        + "        value: \"my_value\",\n"
        + "        key: \"my_key\"\n"
        + "      }\n"
        + "    ];\n"
        + "option (confluent.file_meta).tags = [\"PII\", \"PRIVATE\"];\n"
        + "message User {\n"
        + "  string first_name = 1;\n"
        + "  string last_name = 2;\n"
        + "}";
    String canonicalString = "syntax = \"proto3\";\n"
        + "package com.custom.example.v0;\n"
        + "\n"
        + "import \"common/extensions.proto\";\n"
        + "import \"confluent/meta.proto\";\n"
        + "\n"
        + "option go_package = \"example/v0;example\";\n"
        + "option java_multiple_files = true;\n"
        + "option (com.custom.map).subject = \"user-value\";\n"
        + "option (com.custom.map).compatibility_mode = FULL;\n"
        + "option (.confluent.file_meta).doc = \"file meta\";\n"
        + "option (confluent.file_meta).params = [{\n"
        + "  value: \"my_value\",\n"
        + "  key: \"my_key\"\n"
        + "}];\n"
        + "option (confluent.file_meta).tags = [\n"
        + "  \"PII\",\n"
        + "  \"PRIVATE\"\n"
        + "];\n"
        + "\n"
        + "message User {\n"
        + "  string first_name = 1;\n"
        + "  string last_name = 2;\n"
        + "}\n";
    String expectedSchemaString = "syntax = \"proto3\";\n"
        + "package com.custom.example.v0;\n"
        + "\n"
        + "import \"confluent/meta.proto\";\n"
        + "\n"
        + "option java_multiple_files = true;\n"
        + "option go_package = \"example/v0;example\";\n"
        + "option (confluent.file_meta) = {\n"
        + "  doc: \"file meta\",\n"
        + "  params: [\n"
        + "    {\n"
        + "      key: \"my_key\",\n"
        + "      value: \"my_value\"\n"
        + "    }\n"
        + "  ],\n"
        + "  tags: [\n"
        + "    \"PII\",\n"
        + "    \"PRIVATE\"\n"
        + "  ]\n"
        + "};\n"
        + "\n"
        + "message User {\n"
        + "  string first_name = 1;\n"
        + "  string last_name = 2;\n"
        + "}\n";
    ProtobufSchema schema = new ProtobufSchema(schemaString);
    assertEquals(canonicalString, schema.canonicalString());
    ProtobufSchema schema2 = new ProtobufSchema(schema.toDescriptor());
    assertEquals(expectedSchemaString, schema2.canonicalString());
  }

  @Test
  public void testComplexCustomOptions2() {
    String schemaString = "syntax = \"proto3\";\n"
        + "package com.example.mynamespace;\n"
        + "import \"confluent/meta.proto\";\n"
        + "import \"confluent/type/decimal.proto\";\n"
        + "option java_package = \"io.confluent.kafka.serializers.protobuf.test\";\n"
        + "option java_outer_classname = \"ComplexProto\";\n"
        + "message SampleRecord {\n"
        + "  int32 my_field1 = 1 [\n"
        + "    (confluent.field_meta).tags = \"foo\"\n"
        + "  ];\n"
        + "  double my_field2 = 2 [(confluent.field_meta) = {\n"
        + "    tags: [\n"
        + "      \"bar\"\n"
        + "    ]\n"
        + "  }];\n"
        + "  int32 my_field3 = 3 [\n"
        + "    (confluent.field_meta).tags = \"foo\",\n"
        + "    (confluent.field_meta).tags = \"bar\"\n"
        + "  ];\n"
        + "  double my_field4 = 4 [(confluent.field_meta) = {\n"
        + "    tags: [\n"
        + "      \"foo\",\n"
        + "      \"bar\"\n"
        + "    ]\n"
        + "  }];\n"
        + "  string my_field5 = 5 [\n"
        + "    (confluent.field_meta) = {\n"
        + "      tags: [\"foo\"]\n"
        + "    },\n"
        + "    (confluent.field_meta).tags = \"bar\"\n"
        + "  ];\n"
        + "  string my_field6 = 6 [\n"
        + "    (confluent.field_meta).tags = \"foo\",\n"
        + "    (confluent.field_meta).tags = [\"bar\"]\n"
        + "  ];\n"
        + "}";
    String canonicalString = "syntax = \"proto3\";\n"
        + "package com.example.mynamespace;\n"
        + "\n"
        + "import \"confluent/meta.proto\";\n"
        + "import \"confluent/type/decimal.proto\";\n"
        + "\n"
        + "option java_package = \"io.confluent.kafka.serializers.protobuf.test\";\n"
        + "option java_outer_classname = \"ComplexProto\";\n"
        + "\n"
        + "message SampleRecord {\n"
        + "  int32 my_field1 = 1 [(confluent.field_meta).tags = \"foo\"];\n"
        + "  double my_field2 = 2 [(confluent.field_meta) = {\n"
        + "    tags: [\n"
        + "      \"bar\"\n"
        + "    ]\n"
        + "  }];\n"
        + "  int32 my_field3 = 3 [\n"
        + "    (confluent.field_meta).tags = \"foo\",\n"
        + "    (confluent.field_meta).tags = \"bar\"\n"
        + "  ];\n"
        + "  double my_field4 = 4 [(confluent.field_meta) = {\n"
        + "    tags: [\n"
        + "      \"foo\",\n"
        + "      \"bar\"\n"
        + "    ]\n"
        + "  }];\n"
        + "  string my_field5 = 5 [\n"
        + "    (confluent.field_meta) = {\n"
        + "      tags: [\n"
        + "        \"foo\"\n"
        + "      ]\n"
        + "    },\n"
        + "    (confluent.field_meta).tags = \"bar\"\n"
        + "  ];\n"
        + "  string my_field6 = 6 [\n"
        + "    (confluent.field_meta).tags = \"foo\",\n"
        + "    (confluent.field_meta).tags = [\"bar\"]\n"
        + "  ];\n"
        + "}\n";
    String expectedSchemaString = "syntax = \"proto3\";\n"
        + "package com.example.mynamespace;\n"
        + "\n"
        + "import \"confluent/meta.proto\";\n"
        + "import \"confluent/type/decimal.proto\";\n"
        + "\n"
        + "option java_package = \"io.confluent.kafka.serializers.protobuf.test\";\n"
        + "option java_outer_classname = \"ComplexProto\";\n"
        + "\n"
        + "message SampleRecord {\n"
        + "  int32 my_field1 = 1 [(confluent.field_meta) = {\n"
        + "    tags: [\n"
        + "      \"foo\"\n"
        + "    ]\n"
        + "  }];\n"
        + "  double my_field2 = 2 [(confluent.field_meta) = {\n"
        + "    tags: [\n"
        + "      \"bar\"\n"
        + "    ]\n"
        + "  }];\n"
        + "  int32 my_field3 = 3 [(confluent.field_meta) = {\n"
        + "    tags: [\n"
        + "      \"foo\",\n"
        + "      \"bar\"\n"
        + "    ]\n"
        + "  }];\n"
        + "  double my_field4 = 4 [(confluent.field_meta) = {\n"
        + "    tags: [\n"
        + "      \"foo\",\n"
        + "      \"bar\"\n"
        + "    ]\n"
        + "  }];\n"
        + "  string my_field5 = 5 [(confluent.field_meta) = {\n"
        + "    tags: [\n"
        + "      \"foo\",\n"
        + "      \"bar\"\n"
        + "    ]\n"
        + "  }];\n"
        + "  string my_field6 = 6 [(confluent.field_meta) = {\n"
        + "    tags: [\n"
        + "      \"foo\",\n"
        + "      \"bar\"\n"
        + "    ]\n"
        + "  }];\n"
        + "}\n";
    String normalized = "syntax = \"proto3\";\n"
        + "package com.example.mynamespace;\n"
        + "\n"
        + "import \"confluent/meta.proto\";\n"
        + "import \"confluent/type/decimal.proto\";\n"
        + "\n"
        + "option java_outer_classname = \"ComplexProto\";\n"
        + "option java_package = \"io.confluent.kafka.serializers.protobuf.test\";\n"
        + "\n"
        + "message SampleRecord {\n"
        + "  int32 my_field1 = 1 [(confluent.field_meta) = {\n"
        + "    tags: \"foo\"\n"
        + "  }];\n"
        + "  double my_field2 = 2 [(confluent.field_meta) = {\n"
        + "    tags: \"bar\"\n"
        + "  }];\n"
        + "  int32 my_field3 = 3 [(confluent.field_meta) = {\n"
        + "    tags: [\n"
        + "      \"foo\",\n"
        + "      \"bar\"\n"
        + "    ]\n"
        + "  }];\n"
        + "  double my_field4 = 4 [(confluent.field_meta) = {\n"
        + "    tags: [\n"
        + "      \"foo\",\n"
        + "      \"bar\"\n"
        + "    ]\n"
        + "  }];\n"
        + "  string my_field5 = 5 [(confluent.field_meta) = {\n"
        + "    tags: [\n"
        + "      \"foo\",\n"
        + "      \"bar\"\n"
        + "    ]\n"
        + "  }];\n"
        + "  string my_field6 = 6 [(confluent.field_meta) = {\n"
        + "    tags: [\n"
        + "      \"foo\",\n"
        + "      \"bar\"\n"
        + "    ]\n"
        + "  }];\n"
        + "}\n";
    ProtobufSchema schema = new ProtobufSchema(schemaString);
    assertEquals(canonicalString, schema.canonicalString());
    ProtobufSchema schema2 = new ProtobufSchema(schema.toDescriptor());
    assertEquals(expectedSchemaString, schema2.canonicalString());
    ProtobufSchema normalizedSchema = schema.normalize();
    assertEquals(normalized, normalizedSchema.canonicalString());
    normalizedSchema = schema2.normalize();
    assertEquals(normalized, normalizedSchema.canonicalString());
  }

  @Test
  public void testComplexCustomOptions3() {
    String schemaString = "syntax = \"proto3\";\n"
        + "package com.example.mynamespace;\n"
        + "import \"confluent/meta.proto\";\n"
        + "import \"confluent/type/decimal.proto\";\n"
        + "option java_package = \"io.confluent.kafka.serializers.protobuf.test\";\n"
        + "option java_outer_classname = \"ComplexProto\";\n"
        + "message SampleRecord {\n"
        + "  int32 my_field1 = 2 [(confluent.field_meta) = {\n"
        + "    value1: -2.0,\n"
        // The square wire parser does not yet handle the following cases
        /*
        + "    value2: - 2.0,\n"
        + "    value3: - "
        + "      # comment"
        + "      2.0,\n"
        */
        + "    value4: 10 value5: 20,\n"
        + "    value6: 10,value7: 20,\n"
        + "    value8: 10[com.foo.value9]: 20,\n"
        + "    value10: 10f,\n"
        + "    value11: 1.0f,\n"
        + "    value12: 1.23,\n"
        + "    value13: 1.23f,\n"
        + "    value14: \n"
        + "      \"When we got into office, the thing that surprised me most was to find \"\n"
        + "      \"that things were just as bad as we'd been saying they were.\\n\\n\"\n"
        + "      \"  -- John F. Kennedy\",\n"
        + "    value15: \"first part\" 'second part'\n"
        + "      \"third part\",\n"
        + "    value16: \"first\"\"second\"'third''fourth',\n"
        + "    value17: { foo: \"bar\" },\n"
        + "    [com.foo.value18]: 10,\n"
        + "    [com.foo.value19]: { foo: \"bar\" },\n"
        // The square wire parser does not yet handle the following cases
        /*
        + "    value20 {"
        + "      [type.googleapis.com/com.foo.any] { foo: \"bar\" }\n"
        + "    },\n"
        */
        + "    value21 { foo: \"bar\" },\n"
        + "    value22: [{ foo: \"bar\" }],\n"
        // The square wire parser does not yet handle the following cases
        /*
        + "    value23 [{ foo: \"bar\" }],\n"
        + "    value24 < foo: \"bar\" >,\n"
        */
        + "    value25: 1,\n"
        + "    value25: 2,\n"
        + "    value25: [3, 4, 5],\n"
        + "    value25: 6,\n"
        + "    value25: [7, 8, 9],\n"
        + "    value26: { key: \"entry1\", value: 1 },\n"
        + "    value26: { key: \"entry2\", value: 2 },\n"
        + "    value26: ["
        + "      { key: \"entry3\", value: 3 },\n"
        + "      { key: \"entry4\", value: 4 }\n"
        + "    ]"
        + "  }];\n"
        + "}";
    String canonicalString = "syntax = \"proto3\";\n"
        + "package com.example.mynamespace;\n"
        + "\n"
        + "import \"confluent/meta.proto\";\n"
        + "import \"confluent/type/decimal.proto\";\n"
        + "\n"
        + "option java_package = \"io.confluent.kafka.serializers.protobuf.test\";\n"
        + "option java_outer_classname = \"ComplexProto\";\n"
        + "\n"
        + "message SampleRecord {\n"
        + "  int32 my_field1 = 2 [(confluent.field_meta) = {\n"
        + "    value1: -2.0,\n"
        + "    value4: 10,\n"
        + "    value5: 20,\n"
        + "    value6: 10,\n"
        + "    value7: 20,\n"
        + "    value8: 10,\n"
        + "    [com.foo.value9]: 20,\n"
        + "    value10: 10f,\n"
        + "    value11: 1.0f,\n"
        + "    value12: 1.23,\n"
        + "    value13: 1.23f,\n"
        + "    value14: \"When we got into office, the thing that surprised me most was to find that things were just as bad as we\\'d been saying they were.\\n\\n  -- John F. Kennedy\",\n"
        + "    value15: \"first partsecond partthird part\",\n"
        + "    value16: \"firstsecondthirdfourth\",\n"
        + "    value17: {\n"
        + "      foo: \"bar\"\n"
        + "    },\n"
        + "    [com.foo.value18]: 10,\n"
        + "    [com.foo.value19]: {\n"
        + "      foo: \"bar\"\n"
        + "    },\n"
        + "    value21: {\n"
        + "      foo: \"bar\"\n"
        + "    },\n"
        + "    value22: [\n"
        + "      {\n"
        + "        foo: \"bar\"\n"
        + "      }\n"
        + "    ],\n"
        + "    value25: [\n"
        + "      1,\n"
        + "      2,\n"
        + "      3,\n"
        + "      4,\n"
        + "      5,\n"
        + "      6,\n"
        + "      7,\n"
        + "      8,\n"
        + "      9\n"
        + "    ],\n"
        + "    value26: [\n"
        + "      {\n"
        + "        key: \"entry1\",\n"
        + "        value: 1\n"
        + "      },\n"
        + "      {\n"
        + "        key: \"entry2\",\n"
        + "        value: 2\n"
        + "      },\n"
        + "      {\n"
        + "        key: \"entry3\",\n"
        + "        value: 3\n"
        + "      },\n"
        + "      {\n"
        + "        key: \"entry4\",\n"
        + "        value: 4\n"
        + "      }\n"
        + "    ]\n"
        + "  }];\n"
        + "}\n";
    String normalized = "syntax = \"proto3\";\n"
        + "package com.example.mynamespace;\n"
        + "\n"
        + "import \"confluent/meta.proto\";\n"
        + "import \"confluent/type/decimal.proto\";\n"
        + "\n"
        + "option java_outer_classname = \"ComplexProto\";\n"
        + "option java_package = \"io.confluent.kafka.serializers.protobuf.test\";\n"
        + "\n"
        + "message SampleRecord {\n"
        + "  int32 my_field1 = 2 [(confluent.field_meta) = {\n"
        + "    [com.foo.value18]: 10,\n"
        + "    [com.foo.value19]: {\n"
        + "      foo: \"bar\"\n"
        + "    },\n"
        + "    [com.foo.value9]: 20,\n"
        + "    value1: -2,\n"
        + "    value10: 10,\n"
        + "    value11: 1,\n"
        + "    value12: 1.23,\n"
        + "    value13: 1.23,\n"
        + "    value14: \"When we got into office, the thing that surprised me most was to find that things were just as bad as we\\'d been saying they were.\\n\\n  -- John F. Kennedy\",\n"
        + "    value15: \"first partsecond partthird part\",\n"
        + "    value16: \"firstsecondthirdfourth\",\n"
        + "    value17: {\n"
        + "      foo: \"bar\"\n"
        + "    },\n"
        + "    value21: {\n"
        + "      foo: \"bar\"\n"
        + "    },\n"
        + "    value22: {\n"
        + "      foo: \"bar\"\n"
        + "    },\n"
        + "    value25: [\n"
        + "      1,\n"
        + "      2,\n"
        + "      3,\n"
        + "      4,\n"
        + "      5,\n"
        + "      6,\n"
        + "      7,\n"
        + "      8,\n"
        + "      9\n"
        + "    ],\n"
        + "    value26: [\n"
        + "      {\n"
        + "        key: \"entry1\",\n"
        + "        value: 1\n"
        + "      },\n"
        + "      {\n"
        + "        key: \"entry2\",\n"
        + "        value: 2\n"
        + "      },\n"
        + "      {\n"
        + "        key: \"entry3\",\n"
        + "        value: 3\n"
        + "      },\n"
        + "      {\n"
        + "        key: \"entry4\",\n"
        + "        value: 4\n"
        + "      }\n"
        + "    ],\n"
        + "    value4: 10,\n"
        + "    value5: 20,\n"
        + "    value6: 10,\n"
        + "    value7: 20,\n"
        + "    value8: 10\n"
        + "  }];\n"
        + "}\n";
    ProtobufSchema schema = new ProtobufSchema(schemaString);
    assertEquals(canonicalString, schema.canonicalString());
    ProtobufSchema normalizedSchema = schema.normalize();
    assertEquals(normalized, normalizedSchema.canonicalString());
  }

  @Test
  public void testOneofCustomOptionFromDescriptor() throws Exception {
    FileDescriptor options = FileDescriptor.buildFrom(FileDescriptorProto.newBuilder()
        .setName("options.proto")
        .setPackage("acme.options")
        .addDependency("google/protobuf/descriptor.proto")
        .addExtension(FieldDescriptorProto.newBuilder()
            .setName("required")
            .setNumber(50001)
            .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
            .setType(FieldDescriptorProto.Type.TYPE_BOOL)
            .setExtendee(".google.protobuf.OneofOptions"))
        .build(), new FileDescriptor[]{DescriptorProtos.getDescriptor()});
    OneofOptions oneofOptions = OneofOptions.newBuilder()
        .setField(options.findExtensionByName("required"), true)
        .build();
    FileDescriptor event = FileDescriptor.buildFrom(FileDescriptorProto.newBuilder()
        .setName("event.proto")
        .setSyntax("proto3")
        .addDependency("options.proto")
        .addMessageType(DescriptorProto.newBuilder()
            .setName("Reply")
            .addOneofDecl(OneofDescriptorProto.newBuilder()
                .setName("outcome")
                .setOptions(oneofOptions))
            .addField(FieldDescriptorProto.newBuilder()
                .setName("ok")
                .setNumber(1)
                .setType(FieldDescriptorProto.Type.TYPE_STRING)
                .setOneofIndex(0))
            .addField(FieldDescriptorProto.newBuilder()
                .setName("error")
                .setNumber(2)
                .setType(FieldDescriptorProto.Type.TYPE_STRING)
                .setOneofIndex(0)))
        .build(), new FileDescriptor[]{options});

    String expected = "syntax = \"proto3\";\n"
        + "\n"
        + "import \"options.proto\";\n"
        + "\n"
        + "message Reply {\n"
        + "  oneof outcome {\n"
        + "    option (acme.options.required) = true;\n"
        + "  \n"
        + "    string ok = 1;\n"
        + "    string error = 2;\n"
        + "  }\n"
        + "}\n";
    ProtobufSchema schema = new ProtobufSchema(event.findMessageTypeByName("Reply"));
    assertEquals(expected, schema.canonicalString());
  }

  @Test
  public void testNestedCustomOptions() {
    String schemaString = "syntax = \"proto3\";\n"
        + "package acme.events;\n"
        + "import \"google/protobuf/wrappers.proto\";\n"
        + "import \"google/protobuf/timestamp.proto\";\n"
        + "import \"google/protobuf/descriptor.proto\";\n"
        + "\n"
        + "message ValidationSettings {\n"
        + "  bool is_optional = 1;\n"
        + "}\n"
        + "message EventMetadata {\n"
        + "  google.protobuf.StringValue owner = 1;\n"
        + "  google.protobuf.StringValue description = 2;\n"
        + "  RetentionPolicies retention_policy = 4;\n"
        + "}\n"
        + "\n"
        + "extend google.protobuf.FieldOptions {\n"
        + "  ValidationSettings validation_settings = 10000;\n"
        + "  EventMetadata event_metadata = 10001;\n"
        + "}\n"
        + "\n"
        + "enum RetentionPolicies {\n"
        + "  DEFAULT = 0; // Default value, allows enforcement to implement default strategy\n"
        + "  SEVEN_DAYS = 1;\n"
        + "  THIRTY_DAYS = 2;\n"
        + "  NINETY_DAYS = 3;\n"
        + "  ONE_YEAR = 4;\n"
        + "  TWO_YEARS = 5;\n"
        + "  SEVEN_YEARS = 6;\n"
        + "  ALL_TIME = 7;\n"
        + "}\n"
        + "\n"
        + "message EventHeader {\n"
        + "  google.protobuf.StringValue event_source = 1;\n"
        + "  google.protobuf.StringValue event_id = 2;\n"
        + "  google.protobuf.Timestamp event_timestamp = 3;\n"
        + "  google.protobuf.StringValue event_name = 4;\n"
        + "}\n"
        + "\n"
        + "message Event {\n"
        + "  EventHeader header = 1;\n"
        + "  oneof only_one_event_limiter {\n"
        + "    SearchEvent requested_search = 2 [\n"
        + "      (event_metadata).description.value = \"Fires when a user submits a search request.\",\n"
        + "      (event_metadata).owner.value = \"DISCO\"\n"
        + "    ];\n"
        + "  }\n"
        + "}\n"
        + "message SearchEvent {\n"
        + "  google.protobuf.Int32Value user_id = 1 [(validation_settings).is_optional = true];\n"
        + "}\n";
    String canonicalString = "syntax = \"proto3\";\n"
        + "package acme.events;\n"
        + "\n"
        + "import \"google/protobuf/wrappers.proto\";\n"
        + "import \"google/protobuf/timestamp.proto\";\n"
        + "import \"google/protobuf/descriptor.proto\";\n"
        + "\n"
        + "message ValidationSettings {\n"
        + "  bool is_optional = 1;\n"
        + "}\n"
        + "message EventMetadata {\n"
        + "  google.protobuf.StringValue owner = 1;\n"
        + "  google.protobuf.StringValue description = 2;\n"
        + "  RetentionPolicies retention_policy = 4;\n"
        + "}\n"
        + "message EventHeader {\n"
        + "  google.protobuf.StringValue event_source = 1;\n"
        + "  google.protobuf.StringValue event_id = 2;\n"
        + "  google.protobuf.Timestamp event_timestamp = 3;\n"
        + "  google.protobuf.StringValue event_name = 4;\n"
        + "}\n"
        + "message Event {\n"
        + "  EventHeader header = 1;\n"
        + "\n"
        + "  oneof only_one_event_limiter {\n"
        + "    SearchEvent requested_search = 2 [\n"
        + "      (event_metadata).description.value = \"Fires when a user submits a search request.\",\n"
        + "      (event_metadata).owner.value = \"DISCO\"\n"
        + "    ];\n"
        + "  }\n"
        + "}\n"
        + "message SearchEvent {\n"
        + "  google.protobuf.Int32Value user_id = 1 [(validation_settings).is_optional = true];\n"
        + "}\n"
        + "enum RetentionPolicies {\n"
        + "  DEFAULT = 0;\n"
        + "  SEVEN_DAYS = 1;\n"
        + "  THIRTY_DAYS = 2;\n"
        + "  NINETY_DAYS = 3;\n"
        + "  ONE_YEAR = 4;\n"
        + "  TWO_YEARS = 5;\n"
        + "  SEVEN_YEARS = 6;\n"
        + "  ALL_TIME = 7;\n"
        + "}\n"
        + "\n"
        + "extend google.protobuf.FieldOptions {\n"
        + "  ValidationSettings validation_settings = 10000;\n"
        + "  EventMetadata event_metadata = 10001;\n"
        + "}\n";
    String normalized = "syntax = \"proto3\";\n"
        + "package acme.events;\n"
        + "\n"
        + "import \"google/protobuf/descriptor.proto\";\n"
        + "import \"google/protobuf/timestamp.proto\";\n"
        + "import \"google/protobuf/wrappers.proto\";\n"
        + "\n"
        + "message ValidationSettings {\n"
        + "  bool is_optional = 1;\n"
        + "}\n"
        + "message EventMetadata {\n"
        + "  .google.protobuf.StringValue owner = 1;\n"
        + "  .google.protobuf.StringValue description = 2;\n"
        + "  .acme.events.RetentionPolicies retention_policy = 4;\n"
        + "}\n"
        + "message EventHeader {\n"
        + "  .google.protobuf.StringValue event_source = 1;\n"
        + "  .google.protobuf.StringValue event_id = 2;\n"
        + "  .google.protobuf.Timestamp event_timestamp = 3;\n"
        + "  .google.protobuf.StringValue event_name = 4;\n"
        + "}\n"
        + "message Event {\n"
        + "  .acme.events.EventHeader header = 1;\n"
        + "\n"
        + "  oneof only_one_event_limiter {\n"
        + "    .acme.events.SearchEvent requested_search = 2 [(acme.events.event_metadata) = {\n"
        + "      description: {\n"
        + "        value: \"Fires when a user submits a search request.\"\n"
        + "      },\n"
        + "      owner: {\n"
        + "        value: \"DISCO\"\n"
        + "      }\n"
        + "    }];\n"
        + "  }\n"
        + "}\n"
        + "message SearchEvent {\n"
        + "  .google.protobuf.Int32Value user_id = 1 [(acme.events.validation_settings) = {\n"
        + "    is_optional: true\n"
        + "  }];\n"
        + "}\n"
        + "enum RetentionPolicies {\n"
        + "  DEFAULT = 0;\n"
        + "  SEVEN_DAYS = 1;\n"
        + "  THIRTY_DAYS = 2;\n"
        + "  NINETY_DAYS = 3;\n"
        + "  ONE_YEAR = 4;\n"
        + "  TWO_YEARS = 5;\n"
        + "  SEVEN_YEARS = 6;\n"
        + "  ALL_TIME = 7;\n"
        + "}\n"
        + "\n"
        + "extend .google.protobuf.FieldOptions {\n"
        + "  .acme.events.ValidationSettings validation_settings = 10000;\n"
        + "  .acme.events.EventMetadata event_metadata = 10001;\n"
        + "}\n";

    ProtobufSchema schema = new ProtobufSchema(schemaString);
    assertEquals(canonicalString, schema.canonicalString());
    ProtobufSchema normalizedSchema = schema.normalize();
    assertEquals(normalized, normalizedSchema.canonicalString());
  }


  @Test
  public void testRanges() {
    String schemaString = "\nmessage Money {\n"
        + "  reserved 5000 to 6000;\n"
        + "  reserved 10000 to 10001;\n"
        + "  reserved 20000 to 20000;\n"
        + "\n"
        + "  optional int64 cents = 1;\n"
        + "\n"
        + "  extensions 100 to 200;\n"
        + "  extensions 1000 to 1001;\n"
        + "  extensions 2000 to 2000;\n"
        + "\n"
        + "  enum MoneyEnum {\n"
        + "    reserved 100 to 200;\n"
        + "    reserved 1000 to 1001;\n"
        + "    reserved 2000 to 2000;\n"
        + "    NONE = 0;\n"
        + "    CENTS = 1;\n"
        + "    DOLLARS = 2;\n"
        + "  }\n"
        + "}\n";
    String canonicalString = "\nmessage Money {\n"
        + "  reserved 5000 to 6000;\n"
        + "  reserved 10000 to 10001;\n"
        + "  reserved 20000 to 20000;\n"
        + "\n"
        + "  optional int64 cents = 1;\n"
        + "\n"
        + "  extensions 100 to 200;\n"
        + "  extensions 1000 to 1001;\n"
        + "  extensions 2000 to 2000;\n"
        + "\n"
        + "  enum MoneyEnum {\n"
        + "    reserved 100 to 200;\n"
        + "    reserved 1000 to 1001;\n"
        + "    reserved 2000 to 2000;\n"
        + "    NONE = 0;\n"
        + "    CENTS = 1;\n"
        + "    DOLLARS = 2;\n"
        + "  }\n"
        + "}\n";
    String normalized = "\nmessage Money {\n"
        + "  reserved 5000 to 6000;\n"
        + "  reserved 10000 to 10001;\n"
        + "  reserved 20000;\n"
        + "\n"
        + "  optional int64 cents = 1;\n"
        + "\n"
        + "  extensions 100 to 200;\n"
        + "  extensions 1000 to 1001;\n"
        + "  extensions 2000;\n"
        + "\n"
        + "  enum MoneyEnum {\n"
        + "    reserved 100 to 200;\n"
        + "    reserved 1000 to 1001;\n"
        + "    reserved 2000;\n"
        + "    NONE = 0;\n"
        + "    CENTS = 1;\n"
        + "    DOLLARS = 2;\n"
        + "  }\n"
        + "}\n";
    ProtobufSchema schema = new ProtobufSchema(schemaString);
    assertEquals(canonicalString, schema.canonicalString());
    ProtobufSchema normalizedSchema = schema.normalize();
    assertEquals(normalized, normalizedSchema.canonicalString());
  }

  @Test
  public void testComplexEnum() {
    String schemaString = "syntax = \"proto3\";\n"
        + "package acme.api.items;\n"
        + "\n"
        + "option java_package = \"com.acme.api.items\";\n"
        + "\n"
        + "extend google.protobuf.EnumValueOptions {\n"
        + "  optional VisibleTypeEnumValueOption visible_types = 24000;\n"
        + "}\n"
        + "\n"
        + "message VisibleTypeEnumValueOption {\n"
        + "  repeated ObjectType type = 1;\n"
        + "}\n"
        + "\n"
        + "message ObjectType {\n"
        + "}\n"
        + "\n"
        + "message VisibleTypeSet {\n"
        + "}\n"
        + "\n"
        + "enum Type {\n"
        + "  reserved 13,15;\n"
        + "  reserved \"MARKET_ITEM_SETTINGS\",\"PROMO\";\n"
        + "  ITEM = 0;\n"
        + "  PAGE = 1;\n"
        + "  ITEM_IMAGE = 2;\n"
        + "}\n"
        + "\n"
        + "\n"
        + "\n"
        + "enum ItemsVisibleTypeSet {\n"
        + "  // This is for all clients before register 4.1.2.  The items service will set this to clients where it is not set already\n"
        + "  // When native clients need to support more objects, create a new enum value\n"
        + "  LEGACY = 1 [\n"
        + "    (acme.api.items.visible_types) = {\n"
        + "      type: {[type]: ITEM},\n"
        + "      type: {[type]: PAGE},\n"
        + "      type: {[type]: ITEM_IMAGE}\n"
        + "    }\n"
        + "  ];\n"
        + "}\n"
        + "\n"
        + "extend VisibleTypeSet {\n"
        + "  optional ItemsVisibleTypeSet items_visible_type_set = 10;\n"
        + "}\n"
        + "\n"
        + "extend ObjectType {\n"
        + "  optional Type type = 101;\n"
        + "}\n"
        + "\n"
        + "\n";
    String canonicalString = "syntax = \"proto3\";\n"
        + "package acme.api.items;\n"
        + "\n"
        + "option java_package = \"com.acme.api.items\";\n"
        + "\n"
        + "message VisibleTypeEnumValueOption {\n"
        + "  repeated ObjectType type = 1;\n"
        + "}\n"
        + "message ObjectType {}\n"
        + "message VisibleTypeSet {}\n"
        + "enum Type {\n"
        + "  reserved 13, 15;\n"
        + "  reserved \"MARKET_ITEM_SETTINGS\", \"PROMO\";\n"
        + "  ITEM = 0;\n"
        + "  PAGE = 1;\n"
        + "  ITEM_IMAGE = 2;\n"
        + "}\n"
        + "enum ItemsVisibleTypeSet {\n"
        + "  LEGACY = 1 [(acme.api.items.visible_types) = {\n"
        + "    type: [\n"
        + "      {\n"
        + "        [type]: ITEM\n"
        + "      },\n"
        + "      {\n"
        + "        [type]: PAGE\n"
        + "      },\n"
        + "      {\n"
        + "        [type]: ITEM_IMAGE\n"
        + "      }\n"
        + "    ]\n"
        + "  }];\n"
        + "}\n"
        + "\n"
        + "extend google.protobuf.EnumValueOptions {\n"
        + "  optional VisibleTypeEnumValueOption visible_types = 24000;\n"
        + "}\n"
        + "extend VisibleTypeSet {\n"
        + "  optional ItemsVisibleTypeSet items_visible_type_set = 10;\n"
        + "}\n"
        + "extend ObjectType {\n"
        + "  optional Type type = 101;\n"
        + "}\n";
    String normalized = "syntax = \"proto3\";\n"
        + "package acme.api.items;\n"
        + "\n"
        + "option java_package = \"com.acme.api.items\";\n"
        + "\n"
        + "message VisibleTypeEnumValueOption {\n"
        + "  repeated .acme.api.items.ObjectType type = 1;\n"
        + "}\n"
        + "message ObjectType {}\n"
        + "message VisibleTypeSet {}\n"
        + "enum Type {\n"
        + "  reserved 13;\n"
        + "  reserved 15;\n"
        + "  reserved \"MARKET_ITEM_SETTINGS\";\n"
        + "  reserved \"PROMO\";\n"
        + "  ITEM = 0;\n"
        + "  PAGE = 1;\n"
        + "  ITEM_IMAGE = 2;\n"
        + "}\n"
        + "enum ItemsVisibleTypeSet {\n"
        + "  LEGACY = 1 [(acme.api.items.visible_types) = {\n"
        + "    type: [\n"
        + "      {\n"
        + "        [acme.api.items.type]: ITEM\n"
        + "      },\n"
        + "      {\n"
        + "        [acme.api.items.type]: PAGE\n"
        + "      },\n"
        + "      {\n"
        + "        [acme.api.items.type]: ITEM_IMAGE\n"
        + "      }\n"
        + "    ]\n"
        + "  }];\n"
        + "}\n"
        + "\n"
        + "extend .google.protobuf.EnumValueOptions {\n"
        + "  optional .acme.api.items.VisibleTypeEnumValueOption visible_types = 24000;\n"
        + "}\n"
        + "extend .acme.api.items.VisibleTypeSet {\n"
        + "  optional .acme.api.items.ItemsVisibleTypeSet items_visible_type_set = 10;\n"
        + "}\n"
        + "extend .acme.api.items.ObjectType {\n"
        + "  optional .acme.api.items.Type type = 101;\n"
        + "}\n";
    ProtobufSchema schema = new ProtobufSchema(schemaString);
    assertEquals(canonicalString, schema.canonicalString());
    ProtobufSchema normalizedSchema = schema.normalize();
    assertEquals(normalized, normalizedSchema.canonicalString());
    normalizedSchema = normalizedSchema.normalize();
    assertEquals(normalized, normalizedSchema.canonicalString());
  }

  @Test
  public void testRecordToJson() throws Exception {
    DynamicMessage.Builder builder = recordSchema.newMessageBuilder();
    Descriptor desc = builder.getDescriptorForType();
    FieldDescriptor fd = desc.findFieldByName("test_string");
    builder.setField(fd, "string");
    fd = desc.findFieldByName("test_bool");
    builder.setField(fd, true);
    fd = desc.findFieldByName("test_bytes");
    builder.setField(fd, ByteString.copyFromUtf8("hello"));
    fd = desc.findFieldByName("test_double");
    builder.setField(fd, 800.25);
    fd = desc.findFieldByName("test_float");
    builder.setField(fd, 23.4f);
    fd = desc.findFieldByName("test_fixed32");
    builder.setField(fd, 32);
    fd = desc.findFieldByName("test_fixed64");
    builder.setField(fd, 64L);
    fd = desc.findFieldByName("test_int32");
    builder.setField(fd, 32);
    fd = desc.findFieldByName("test_int64");
    builder.setField(fd, 64L);
    fd = desc.findFieldByName("test_sfixed32");
    builder.setField(fd, 32);
    fd = desc.findFieldByName("test_sfixed64");
    builder.setField(fd, 64L);
    fd = desc.findFieldByName("test_sint32");
    builder.setField(fd, 32);
    fd = desc.findFieldByName("test_sint64");
    builder.setField(fd, 64L);
    fd = desc.findFieldByName("test_uint32");
    builder.setField(fd, 32);
    fd = desc.findFieldByName("test_uint64");
    builder.setField(fd, 64L);
    DynamicMessage message = builder.build();

    JsonNode result = objectMapper.readTree(ProtobufSchemaUtils.toJson(message));
    assertTrue(result.isObject());
    assertTrue(result.get("test_str").isTextual());
    assertEquals("string", result.get("test_str").textValue());
    assertTrue(result.get("testBool").isBoolean());
    assertTrue(result.get("testBool").booleanValue());
    assertTrue(result.get("testBytes").isTextual());
    assertEquals("aGVsbG8=", result.get("testBytes").textValue());
    assertTrue(result.get("testDouble").isDouble());
    assertEquals(800.25, result.get("testDouble").doubleValue(), 0.01);
    assertTrue(result.get("testFloat").isDouble());
    assertEquals(23.4f, result.get("testFloat").doubleValue(), 0.1);
    assertTrue(result.get("testFixed32").isInt());
    assertEquals(32, result.get("testFixed32").intValue());
    assertTrue(result.get("testFixed64").isTextual());
    assertEquals("64", result.get("testFixed64").textValue());
    assertTrue(result.get("testInt32").isInt());
    assertEquals(32, result.get("testInt32").intValue());
    assertTrue(result.get("testInt64").isTextual());
    assertEquals("64", result.get("testInt64").textValue());
    assertTrue(result.get("testSfixed32").isInt());
    assertEquals(32, result.get("testSfixed32").intValue());
    assertTrue(result.get("testSfixed64").isTextual());
    assertEquals("64", result.get("testSfixed64").textValue());
    assertTrue(result.get("testSint32").isInt());
    assertEquals(32, result.get("testSint32").intValue());
    assertTrue(result.get("testSint64").isTextual());
    assertEquals("64", result.get("testSint64").textValue());
    assertTrue(result.get("testUint32").isInt());
    assertEquals(32, result.get("testUint32").intValue());
    assertTrue(result.get("testUint64").isTextual());
    assertEquals("64", result.get("testUint64").textValue());
  }

  @Test
  public void testArrayToJson() throws Exception {
    DynamicMessage.Builder builder = arraySchema.newMessageBuilder();
    Descriptor desc = builder.getDescriptorForType();
    FieldDescriptor fd = desc.findFieldByName("test_array");
    builder.setField(fd, Arrays.asList("one", "two", "three"));
    DynamicMessage message = builder.build();
    JsonNode result = objectMapper.readTree(ProtobufSchemaUtils.toJson(message));

    JsonNode fieldNode = result.get("testArray");
    assertTrue(fieldNode.isArray());
    assertEquals(3, fieldNode.size());
    assertEquals(JsonNodeFactory.instance.textNode("one"), fieldNode.get(0));
    assertEquals(JsonNodeFactory.instance.textNode("two"), fieldNode.get(1));
    assertEquals(JsonNodeFactory.instance.textNode("three"), fieldNode.get(2));
  }

  @Test
  public void testMapToJson() throws Exception {
    DynamicMessage.Builder mapBuilder = mapSchema.newMessageBuilder("TestMap.TestMapEntry");
    Descriptor mapDesc = mapBuilder.getDescriptorForType();
    FieldDescriptor keyField = mapDesc.findFieldByName("key");
    mapBuilder.setField(keyField, "first");
    FieldDescriptor valueField = mapDesc.findFieldByName("value");
    mapBuilder.setField(valueField, "one");
    DynamicMessage mapEntry = mapBuilder.build();

    DynamicMessage.Builder mapBuilder2 = mapSchema.newMessageBuilder("TestMap.TestMapEntry");
    Descriptor mapDesc2 = mapBuilder2.getDescriptorForType();
    FieldDescriptor keyField2 = mapDesc2.findFieldByName("key");
    mapBuilder2.setField(keyField2, "second");
    FieldDescriptor valueField2 = mapDesc2.findFieldByName("value");
    mapBuilder2.setField(valueField2, "two");
    DynamicMessage mapEntry2 = mapBuilder2.build();

    DynamicMessage.Builder builder = mapSchema.newMessageBuilder();
    Descriptor desc = builder.getDescriptorForType();
    FieldDescriptor fd = desc.findFieldByName("test_map");
    builder.setField(fd, Arrays.asList(mapEntry, mapEntry2));
    DynamicMessage message = builder.build();
    JsonNode result = objectMapper.readTree(ProtobufSchemaUtils.toJson(message));

    JsonNode fieldNode = result.get("testMap");
    assertEquals(2, fieldNode.size());
    assertNotNull(fieldNode.get("first"));
    assertEquals("one", fieldNode.get("first").asText());
    assertNotNull(fieldNode.get("second"));
    assertEquals("two", fieldNode.get("second").asText());
  }

  @Test
  public void testMeta() throws Exception {
    ResourceLoader resourceLoader = new ResourceLoader("/");

    String metaName = "confluent/meta.proto";
    ProtoFileElement meta = resourceLoader.readObj(metaName);
    SchemaReference metaRef = new SchemaReference(metaName, metaName, 1);

    String decimalName = "confluent/type/decimal.proto";
    ProtoFileElement decimal = resourceLoader.readObj(decimalName);
    SchemaReference decimalRef = new SchemaReference(decimalName, decimalName, 1);

    String descriptorName = "google/protobuf/descriptor.proto";
    ProtoFileElement descriptor = resourceLoader.readObj(descriptorName);
    SchemaReference descriptorRef = new SchemaReference(descriptorName, descriptorName, 1);

    ProtoFileElement original = resourceLoader.readObj(
        "io/confluent/kafka/schemaregistry/protobuf/diff/DecimalValue2.proto");
    List<SchemaReference> refs = new ArrayList<>();
    refs.add(metaRef);
    refs.add(decimalRef);
    refs.add(descriptorRef);
    Map<String, ProtoFileElement> deps = new HashMap<>();
    deps.put(metaName, meta);
    deps.put(decimalName, decimal);
    deps.put(descriptorName, descriptor);
    ProtobufSchema schema = new ProtobufSchema(original, refs, deps);
    Descriptor desc = schema.toDescriptor();
    ProtobufSchema schema2 = new ProtobufSchema(desc);

    assertTrue(schema.isCompatible(
        CompatibilityLevel.BACKWARD,
        Collections.singletonList(new SimpleParsedSchemaHolder(schema2))).isEmpty());
    assertEquals(schema.canonicalString(), schema2.canonicalString());
  }

  @Test
  public void testNativeDependencies() {
    String schemaString = "syntax = \"proto3\";\n"
        + "\n"
        + "import \"confluent/meta.proto\";\n"
        + "import \"confluent/type/decimal.proto\";\n"
        + "\n"
        + "message DecimalValue {\n"
        + "  confluent.type.Decimal value = 1 [(confluent.field_meta) = { params: [\n"
        + "    { value: \"8\", key: \"precision\" },\n"
        + "    { value: \"3\", key: \"scale\" }\n"
        + "  ]}];\n"
        + "}";

    ProtobufSchema schema = new ProtobufSchema(schemaString);
    Descriptor desc = schema.toDescriptor();
    ProtobufSchema schema2 = new ProtobufSchema(desc);

    assertTrue(schema.isCompatible(
            CompatibilityLevel.BACKWARD,
        Collections.singletonList(new SimpleParsedSchemaHolder(schema2))).isEmpty());
    assertEquals(schema.canonicalString(), schema2.canonicalString());
  }

  @Test
  public void testFileDescriptorProto() throws Exception {
    ResourceLoader resourceLoader = new ResourceLoader(
        "/io/confluent/kafka/schemaregistry/protobuf/diff/");

    ProtoFileElement original = resourceLoader.readObj("TestProto.proto");
    ProtobufSchema schema = new ProtobufSchema(original.toSchema());
    String fileProto = schema.formattedString(Format.SERIALIZED.symbol());
    ProtobufSchema schema2 = new ProtobufSchema(fileProto);
    assertTrue(schema.isCompatible(
        CompatibilityLevel.BACKWARD,
        Collections.singletonList(new SimpleParsedSchemaHolder(schema2))).isEmpty());
    fileProto = schema2.formattedString(Format.SERIALIZED.symbol());
    ProtobufSchema schema3 = new ProtobufSchema(fileProto);
    assertTrue(schema2.isCompatible(
        CompatibilityLevel.BACKWARD,
        Collections.singletonList(new SimpleParsedSchemaHolder(schema3))).isEmpty());
    assertEquals(schema2, schema3);

    original = resourceLoader.readObj("NestedTestProto.proto");
    schema = new ProtobufSchema(original.toSchema());
    fileProto = schema.formattedString(Format.SERIALIZED.symbol());
    schema2 = new ProtobufSchema(fileProto);
    assertTrue(schema.isCompatible(
        CompatibilityLevel.BACKWARD,
        Collections.singletonList(new SimpleParsedSchemaHolder(schema2))).isEmpty());
    fileProto = schema2.formattedString(Format.SERIALIZED.symbol());
    schema3 = new ProtobufSchema(fileProto);
    assertTrue(schema2.isCompatible(
        CompatibilityLevel.BACKWARD,
        Collections.singletonList(new SimpleParsedSchemaHolder(schema3))).isEmpty());
    assertEquals(schema2, schema3);
  }

  @Test
  public void testDefaultOmittedInProto3String() throws Exception {
    MessageDefinition.Builder message = MessageDefinition.newBuilder("msg1");
    FieldDefinition.Builder field = FieldDefinition.newBuilder(new Context(), "field1", 1, "string");
    field.setDefaultValue("defaultVal");
    message.addField(field.build());
    DynamicSchema.Builder schema = DynamicSchema.newBuilder();
    schema.setSyntax(PROTO3);
    schema.addMessageDefinition(message.build());
    ProtobufSchema protobufSchema =
        new ProtobufSchema(schema.build().getMessageDescriptor("msg1"));
    assertEquals("syntax = \"proto3\";\n"
        + "\n"
        + "message msg1 {\n"
        + "  string field1 = 1;\n"
        + "}\n", protobufSchema.toString());
  }

  @Test
  public void testRoundTrip() {
    ProtobufSchema schema = new ProtobufSchema(readFile("NestedNoMapTestProto.proto"),
        Collections.emptyList(), Collections.emptyMap(), null, null);
    String canonical = schema.canonicalString();
    assertEquals(canonical, new ProtobufSchema(schema.toDescriptor()).canonicalString());
  }

  @Test
  public void testSameMessageName() {
    List<SchemaReference> refs = new ArrayList<>();
    refs.add(new SchemaReference("TestProto.proto", "test1", 1));
    refs.add(new SchemaReference("TestProto2.proto", "test1", 1));
    Map<String, String> resolved = new HashMap<>();
    resolved.put("TestProto.proto", readFile("TestProto.proto"));
    resolved.put("TestProto2.proto", readFile("TestProto2.proto"));
    ProtobufSchema schema = new ProtobufSchema(
        readFile("SameMessageName.proto"), refs, resolved, null, null);

    // DG-951 Ensure we can get the message in the schema,
    // even though it has the same unqualified name as messages
    // in one or more referenced schemas
    assertNotNull(schema.toDescriptor(
        schema.toMessageName(new MessageIndexes(Collections.singletonList(0)))));
  }

  @Test
  public void testMessageIndexesWithAMessageNamedLikeAPackagePart() {
    // The message named "orders", like the package's last part, must not take the indexes of
    // the others, whose full names start with that part.
    ProtobufSchema schema = new ProtobufSchema("syntax = \"proto3\";\n"
        + "package com.orders;\n"
        + "message orders { int32 a = 1; }\n"
        + "message Order { orders x = 1; message com { int32 z = 1; } }\n");
    assertEquals(Collections.singletonList(0),
        schema.toMessageIndexes("com.orders.orders").indexes());
    assertEquals(Collections.singletonList(1),
        schema.toMessageIndexes("com.orders.Order").indexes());
    assertEquals(Arrays.asList(1, 0), schema.toMessageIndexes("com.orders.Order.com").indexes());
    assertEquals("com.orders.Order",
        schema.toMessageName(schema.toMessageIndexes("com.orders.Order")));
  }

  @Test
  public void testNativeTypeImports() {
    String schemaString = "syntax = \"proto3\";\n"
        + "\n"
        + "import \"confluent/meta.proto\";\n"
        + "import \"confluent/type/decimal.proto\";\n"
        + "import \"google/type/calendar_period.proto\";\n"
        + "import \"google/type/color.proto\";\n"
        + "import \"google/type/date.proto\";\n"
        + "import \"google/type/datetime.proto\";\n"
        + "import \"google/type/dayofweek.proto\";\n"
        + "import \"google/type/decimal.proto\";\n"
        + "import \"google/type/expr.proto\";\n"
        + "import \"google/type/fraction.proto\";\n"
        + "import \"google/type/interval.proto\";\n"
        + "import \"google/type/latlng.proto\";\n"
        + "import \"google/type/money.proto\";\n"
        + "import \"google/type/month.proto\";\n"
        + "import \"google/type/phone_number.proto\";\n"
        + "import \"google/type/postal_address.proto\";\n"
        + "import \"google/type/quaternion.proto\";\n"
        + "import \"google/type/timeofday.proto\";\n"
        + "import \"google/protobuf/any.proto\";\n"
        + "import \"google/protobuf/api.proto\";\n"
        + "import \"google/protobuf/descriptor.proto\";\n"
        + "import \"google/protobuf/duration.proto\";\n"
        + "import \"google/protobuf/empty.proto\";\n"
        + "import \"google/protobuf/field_mask.proto\";\n"
        + "import \"google/protobuf/source_context.proto\";\n"
        + "import \"google/protobuf/struct.proto\";\n"
        + "import \"google/protobuf/timestamp.proto\";\n"
        + "import \"google/protobuf/type.proto\";\n"
        + "import \"google/protobuf/wrappers.proto\";\n"
        + "\n"
        + "message TestNativeTypes {\n"
        + "\n"
        + "  confluent.type.Decimal test_cflt_decimal = 1 [(confluent.field_meta) = {\n"
        + "    doc: \"test decimal\",\n"
        + "    params: [\n"
        + "      {\n"
        + "        value: \"8\",\n"
        + "        key: \"precision\"\n"
        + "      },\n"
        + "      {\n"
        + "        value: \"3\",\n"
        + "        key: \"scale\"\n"
        + "      }\n"
        + "    ]\n"
        + "  }];\n"
        + "  google.type.CalendarPeriod test_calendar_period = 2;\n"
        + "  google.type.Color test_color = 3;\n"
        + "  google.type.Date test_date = 4;\n"
        + "  google.type.DateTime test_datetime = 5;\n"
        + "  google.type.DayOfWeek test_dayofweek = 6;\n"
        + "  google.type.Decimal test_decimal = 7;\n"
        + "  google.type.Expr test_expr = 8;\n"
        + "  google.type.Fraction test_fraction = 9;\n"
        + "  google.type.Interval test_interval = 10;\n"
        + "  google.type.LatLng test_latlng = 11;\n"
        + "  google.type.Money test_money = 12;\n"
        + "  google.type.Month test_month = 13;\n"
        + "  google.type.PhoneNumber test_phone_number = 14;\n"
        + "  google.type.PostalAddress test_postal_address = 15;\n"
        + "  google.type.Quaternion test_quaternion = 16;\n"
        + "  google.type.TimeOfDay test_timeofday = 17;\n"
        + "  google.protobuf.Any test_any = 18;\n"
        + "  google.protobuf.Api test_api = 19;\n"
        + "  google.protobuf.DescriptorProto test_descriptor = 20;\n"
        + "  google.protobuf.Duration test_duration = 21;\n"
        + "  google.protobuf.Empty test_empty = 22;\n"
        + "  google.protobuf.FieldMask test_field_mask = 23;\n"
        + "  google.protobuf.SourceContext test_source_context = 24;\n"
        + "  google.protobuf.Struct test_struct = 25;\n"
        + "  google.protobuf.Timestamp test_timestamp = 26;\n"
        + "  google.protobuf.Type test_type = 27;\n"
        + "  google.protobuf.StringValue test_wrapper = 28;\n"
        + "}\n";

    ProtobufSchema schema = new ProtobufSchema(schemaString);
    assertNotNull(schema.toDescriptor());
  }

  @Test
  public void testParams() {
    String schemaString = "syntax = \"proto3\";\n"
        + "package com.acme;\n"
        + "import \"confluent/type/decimal.proto\";\n"
        + "import \"google/protobuf/timestamp.proto\";\n"
        + "message MyMessage {\n"
        + " .google.protobuf.Timestamp MIT_DATE = 1;\n"
        + " int64 MIT_LOC_ID = 2;\n"
        + " int64 MIT_MI_ID = 3;\n"
        + " int64 MIT_R_ID = 4;\n"
        + " int32 MIT_COUNT = 5;\n"
        + " .confluent.type.Decimal MIT_PRICE = 6 [(confluent.field_meta) = {\n"
        + "  params: {\n"
        + "   key: \"scale\",\n"
        + "   value: \"2\"\n"
        + "  }\n"
        + " }];\n"
        + " int64 MIT_PC_ID = 7;\n"
        + " .google.protobuf.Timestamp MIT_CREATE_DATE = 8;\n"
        + " int64 MIT_CREATE_BY_USER_ID = 9;\n"
        + " .google.protobuf.Timestamp MIT_MODIFY_DATE = 10;\n"
        + " int64 MIT_MODIFY_BY_USER_ID = 11;\n"
        + " int64 MIT_CONCEPT_ID = 12;\n"
        + " .confluent.type.Decimal MIT_ACTUAL_PRICE = 13 [(confluent.field_meta) = {\n"
        + "  params: {\n"
        + "   key: \"scale\",\n"
        + "   value: \"2\"\n"
        + "  }\n"
        + " }];\n"
        + "}";
    ProtobufSchema schema = new ProtobufSchema(schemaString);
    FieldDescriptor fd = schema.toDescriptor().findFieldByName("MIT_ACTUAL_PRICE");
    Meta meta = fd.getOptions().getExtension(MetaProto.fieldMeta);
    assertEquals("2", meta.getParamsOrThrow("scale"));

    // Ensure we can process params when creating a dynamic schema
    assertNotNull(schema.toDynamicSchema());
  }


  @Test
  public void testNormalization() {
    String schemaString = "syntax = \"proto3\";\n"
        + "package my.package;\n"
        + "\n"
        + "import \"google/protobuf/timestamp.proto\";\n"
        + "import \"confluent/type/decimal.proto\";\n"
        + "\n"
        + "option java_package = \"my.package\";\n"
        + "option java_outer_classname = \"Outer\";\n"
        + "option java_multiple_files = true;\n"
        + "option java_string_check_utf8 = true;\n"
        + "option optimize_for = CODE_SIZE;\n"
        + "option go_package = \"go.package\";\n"
        + "option cc_generic_services = false;\n"
        + "option java_generic_services = true;\n"
        + "option py_generic_services = false;\n"
        + "option cc_enable_arenas = true;\n"
        + "option objc_class_prefix = \"objc\";\n"
        + "option csharp_namespace = \"csharp\";\n"
        + "option swift_prefix = \"swift\";\n"
        + "option php_class_prefix = \"php\";\n"
        + "option php_namespace = \"php_ns\";\n"
        + "option php_metadata_namespace = \"php_md_ns\";\n"
        + "option ruby_package = \"ruby\";\n"
        + "\n"
        + "message Nested {\n"
        + "  confluent.type.Decimal test_cflt_decimal = 1 [(confluent.field_meta) = {\n"
        + "    params: [\n"
        + "      {\n"
        + "        value: \"8\",\n"
        + "        key: \"precision\"\n"
        + "      },\n"
        + "      {\n"
        + "        value: \"3\",\n"
        + "        key: \"scale\"\n"
        + "      }\n"
        + "    ],\n"
        + "    doc: \"test decimal\"\n"
        + "  }];\n"
        + "  google.protobuf.Timestamp test_timestamp = 2;\n"
        + "  map<string, InnerMessage> test_map = 3;\n"
        + "\n"
        + "  message InnerMessage {\n"
        + "    reserved \"foo\", \"bar\";\n"
        + "    reserved 14, 15, 9 to 11;\n"
        + "    reserved 1, 20, 29 to 31;\n"
        + "  \n"
        + "    option no_standard_descriptor_accessor = true;\n"
        + "    option deprecated = true;\n"
        + "  \n"
        + "    InnerMessage.DeepMessage deep2 = 4;\n"
        + "    Nested.InnerMessage.DeepMessage deep3 = 5;\n"
        + "    my.package.Nested.InnerMessage.DeepMessage deep4 = 6;\n"
        + "    .my.package.Nested.InnerMessage.DeepMessage deep5 = 7;\n"
        + "    string id = 1 [json_name = \"id\"];\n"
        + "    repeated int32 ids = 2 [packed = true];\n"
        + "    DeepMessage deep1 = 3;\n"
        + "  \n"
        + "    oneof some_val {\n"
        + "      string one_id = 12;\n"
        + "      int32 other_id = 11;\n"
        + "    }\n"
        + "    oneof some_val2 {\n"
        + "      string one_id2 = 13;\n"
        + "      int32 other_id2 = 10 [\n"
        + "        deprecated = true,\n"
        + "        ctype = CORD,\n"
        + "        jstype = JS_STRING,\n"
        + "        json_name = \"otherId2\"\n"
        + "      ];\n"
        + "    }\n"
        + "  \n"
        + "    message DeepMessage {\n"
        + "      string id = 1;\n"
        + "    }\n"
        + "    enum InnerEnum {\n"
        + "      reserved 100 to 110;\n"
        + "      option allow_alias = true;\n"
        + "      TWO = 2;\n"
        + "      ONE = 1;\n"
        + "      ZERO = 0 [deprecated = true];\n"
        + "      ALSO_ZERO = 0;\n"
        + "    }\n"
        + "  }\n"
        + "}\n"
        + "enum Status {\n"
        + "  INACTIVE = 1;\n"
        + "  ACTIVE = 0;\n"
        + "}\n"
        + "\n"
        + "service MyService {\n"
        + "  option deprecated = true;\n"
        + "\n"
        + "  rpc MyMethod2 (stream Nested) returns (Nested.InnerMessage);\n"
        + "  rpc MyMethod1 (Nested.InnerMessage) returns (stream Nested) {\n"
        + "    option idempotency_level = NO_SIDE_EFFECTS;\n"
        + "    option deprecated = true;\n"
        + "  };\n"
        + "}\n";

    String normalized = "syntax = \"proto3\";\n"
        + "package my.package;\n"
        + "\n"
        + "import \"confluent/type/decimal.proto\";\n"
        + "import \"google/protobuf/timestamp.proto\";\n"
        + "\n"
        + "option cc_enable_arenas = true;\n"
        + "option cc_generic_services = false;\n"
        + "option csharp_namespace = \"csharp\";\n"
        + "option go_package = \"go.package\";\n"
        + "option java_generic_services = true;\n"
        + "option java_multiple_files = true;\n"
        + "option java_outer_classname = \"Outer\";\n"
        + "option java_package = \"my.package\";\n"
        + "option java_string_check_utf8 = true;\n"
        + "option objc_class_prefix = \"objc\";\n"
        + "option optimize_for = CODE_SIZE;\n"
        + "option php_class_prefix = \"php\";\n"
        + "option php_metadata_namespace = \"php_md_ns\";\n"
        + "option php_namespace = \"php_ns\";\n"
        + "option py_generic_services = false;\n"
        + "option ruby_package = \"ruby\";\n"
        + "option swift_prefix = \"swift\";\n"
        + "\n"
        + "message Nested {\n"
        + "  .confluent.type.Decimal test_cflt_decimal = 1 [(confluent.field_meta) = {\n"
        + "    doc: \"test decimal\",\n"
        + "    params: [\n"
        + "      {\n"
        + "        key: \"precision\",\n"
        + "        value: \"8\"\n"
        + "      },\n"
        + "      {\n"
        + "        key: \"scale\",\n"
        + "        value: \"3\"\n"
        + "      }\n"
        + "    ]\n"
        + "  }];\n"
        + "  .google.protobuf.Timestamp test_timestamp = 2;\n"
        + "  map<string, .my.package.Nested.InnerMessage> test_map = 3;\n"
        + "\n"
        + "  message InnerMessage {\n"
        + "    reserved 1;\n"
        + "    reserved 9 to 11;\n"
        + "    reserved 14;\n"
        + "    reserved 15;\n"
        + "    reserved 20;\n"
        + "    reserved 29 to 31;\n"
        + "    reserved \"bar\";\n"
        + "    reserved \"foo\";\n"
        + "  \n"
        + "    option deprecated = true;\n"
        + "    option no_standard_descriptor_accessor = true;\n"
        + "  \n"
        + "    string id = 1 [json_name = \"id\"];\n"
        + "    repeated int32 ids = 2 [packed = true];\n"
        + "    .my.package.Nested.InnerMessage.DeepMessage deep1 = 3;\n"
        + "    .my.package.Nested.InnerMessage.DeepMessage deep2 = 4;\n"
        + "    .my.package.Nested.InnerMessage.DeepMessage deep3 = 5;\n"
        + "    .my.package.Nested.InnerMessage.DeepMessage deep4 = 6;\n"
        + "    .my.package.Nested.InnerMessage.DeepMessage deep5 = 7;\n"
        + "  \n"
        + "    oneof some_val2 {\n"
        + "      int32 other_id2 = 10 [\n"
        + "        ctype = CORD,\n"
        + "        deprecated = true,\n"
        + "        json_name = \"otherId2\",\n"
        + "        jstype = JS_STRING\n"
        + "      ];\n"
        + "      string one_id2 = 13;\n"
        + "    }\n"
        + "    oneof some_val {\n"
        + "      int32 other_id = 11;\n"
        + "      string one_id = 12;\n"
        + "    }\n"
        + "  \n"
        + "    message DeepMessage {\n"
        + "      string id = 1;\n"
        + "    }\n"
        + "    enum InnerEnum {\n"
        + "      reserved 100 to 110;\n"
        + "      option allow_alias = true;\n"
        + "      ALSO_ZERO = 0;\n"
        + "      ZERO = 0 [deprecated = true];\n"
        + "      ONE = 1;\n"
        + "      TWO = 2;\n"
        + "    }\n"
        + "  }\n"
        + "}\n"
        + "enum Status {\n"
        + "  ACTIVE = 0;\n"
        + "  INACTIVE = 1;\n"
        + "}\n"
        + "\n"
        + "service MyService {\n"
        + "  option deprecated = true;\n"
        + "\n"
        + "  rpc MyMethod2 (stream .my.package.Nested) returns (.my.package.Nested.InnerMessage);\n"
        + "  rpc MyMethod1 (.my.package.Nested.InnerMessage) returns (stream .my.package.Nested) {\n"
        + "    option deprecated = true;\n"
        + "    option idempotency_level = NO_SIDE_EFFECTS;\n"
        + "  };\n"
        + "}\n";

    ProtobufSchema schema = new ProtobufSchema(schemaString);
    assertEquals(schemaString, schema.canonicalString());
    Descriptor descriptor = schema.toDescriptor();
    assertNotNull(descriptor);
    ProtobufSchema normalizedSchema = schema.normalize();
    assertEquals(normalized, normalizedSchema.canonicalString());
    descriptor = normalizedSchema.toDescriptor();
    assertNotNull(descriptor);
    normalizedSchema = new ProtobufSchema(descriptor).normalize();
    assertEquals(normalized, normalizedSchema.canonicalString());
  }

  @Test
  public void testNormalizationWithExtensions() {
    String schemaString = "package my.package;\n"
        + "\n"
        + "message ExtendedDummy {\n"
        + "    // just to namespace the extensions\n"
        + "    extend Extended {\n"
        + "        optional string extension_normal2 = 101;\n"
        + "        optional string extension_normal = 100;\n"
        + "    }\n"
        + "\n"
        + "    message Nested {\n"
        + "        // but these are to test insane but legit definitions\n"
        + "        extend package.Extended {\n"
        + "            optional string extension_identifier2 = 103;\n"
        + "            optional string extension_identifier = 102;\n"
        + "        }\n"
        + "        message Oh {\n"
        + "            extend my.package.Extended {\n"
        + "                optional string extension_vault_replace2 = 105;\n"
        + "                optional string extension_vault_replace = 104;\n"
        + "            }\n"
        + "            message My {\n"
        + "                extend .my.package.Extended {\n"
        + "                    optional string extension_fidelius_token2 = 107;\n"
        + "                    optional string extension_fidelius_token = 106;\n"
        + "                }\n"
        + "                message God {\n"
        + "                    extend Extended.NestedExtended {\n"
        + "                        optional string extension_nested_entity2 = 109;\n"
        + "                        optional string extension_nested_entity = 108;\n"
        + "                    }\n"
        + "                    extend my.package.Extended.NestedExtended {\n"
        + "                        optional string extension_nested_again2 = 111;\n"
        + "                        optional string extension_nested_again = 110;\n"
        + "                    }\n"
        + "                }\n"
        + "            }\n"
        + "        }\n"
        + "    }\n"
        + "}\n"
        + "\n"
        + "message Extended {\n"
        + "    optional string vaulted_data = 1;\n"
        + "    optional string field_normal = 2;\n"
        + "    extensions 100 to 199;\n"
        + "\n"
        + "    message NestedExtended {\n"
        + "        optional string vaulted_data = 1;\n"
        + "        optional string field_normal = 2;\n"
        + "        optional string field_vault_replace = 3;\n"
        + "        extensions 100 to 199;\n"
        + "        extend NestedExtended {\n"
        + "            optional string extension_nested_trouble2 = 113;\n"
        + "            optional string extension_nested_trouble = 112;\n"
        + "        }\n"
        + "    }\n"
        + "}\n";

    String canonical = "package my.package;\n"
        + "\n"
        + "message ExtendedDummy {\n"
        + "  extend Extended {\n"
        + "    optional string extension_normal2 = 101;\n"
        + "    optional string extension_normal = 100;\n"
        + "  }\n"
        + "\n"
        + "  message Nested {\n"
        + "    extend package.Extended {\n"
        + "      optional string extension_identifier2 = 103;\n"
        + "      optional string extension_identifier = 102;\n"
        + "    }\n"
        + "  \n"
        + "    message Oh {\n"
        + "      extend my.package.Extended {\n"
        + "        optional string extension_vault_replace2 = 105;\n"
        + "        optional string extension_vault_replace = 104;\n"
        + "      }\n"
        + "    \n"
        + "      message My {\n"
        + "        extend .my.package.Extended {\n"
        + "          optional string extension_fidelius_token2 = 107;\n"
        + "          optional string extension_fidelius_token = 106;\n"
        + "        }\n"
        + "      \n"
        + "        message God {\n"
        + "          extend Extended.NestedExtended {\n"
        + "            optional string extension_nested_entity2 = 109;\n"
        + "            optional string extension_nested_entity = 108;\n"
        + "          }\n"
        + "          extend my.package.Extended.NestedExtended {\n"
        + "            optional string extension_nested_again2 = 111;\n"
        + "            optional string extension_nested_again = 110;\n"
        + "          }\n"
        + "        }\n"
        + "      }\n"
        + "    }\n"
        + "  }\n"
        + "}\n"
        + "message Extended {\n"
        + "  optional string vaulted_data = 1;\n"
        + "  optional string field_normal = 2;\n"
        + "\n"
        + "  extensions 100 to 199;\n"
        + "\n"
        + "  message NestedExtended {\n"
        + "    optional string vaulted_data = 1;\n"
        + "    optional string field_normal = 2;\n"
        + "    optional string field_vault_replace = 3;\n"
        + "  \n"
        + "    extensions 100 to 199;\n"
        + "  \n"
        + "    extend NestedExtended {\n"
        + "      optional string extension_nested_trouble2 = 113;\n"
        + "      optional string extension_nested_trouble = 112;\n"
        + "    }\n"
        + "  }\n"
        + "}\n";

    String normalized = "package my.package;\n"
        + "\n"
        + "message ExtendedDummy {\n"
        + "  extend .my.package.Extended {\n"
        + "    optional string extension_normal = 100;\n"
        + "    optional string extension_normal2 = 101;\n"
        + "  }\n"
        + "\n"
        + "  message Nested {\n"
        + "    extend .my.package.Extended {\n"
        + "      optional string extension_identifier = 102;\n"
        + "      optional string extension_identifier2 = 103;\n"
        + "    }\n"
        + "  \n"
        + "    message Oh {\n"
        + "      extend .my.package.Extended {\n"
        + "        optional string extension_vault_replace = 104;\n"
        + "        optional string extension_vault_replace2 = 105;\n"
        + "      }\n"
        + "    \n"
        + "      message My {\n"
        + "        extend .my.package.Extended {\n"
        + "          optional string extension_fidelius_token = 106;\n"
        + "          optional string extension_fidelius_token2 = 107;\n"
        + "        }\n"
        + "      \n"
        + "        message God {\n"
        + "          extend .my.package.Extended.NestedExtended {\n"
        + "            optional string extension_nested_entity = 108;\n"
        + "            optional string extension_nested_entity2 = 109;\n"
        + "            optional string extension_nested_again = 110;\n"
        + "            optional string extension_nested_again2 = 111;\n"
        + "          }\n"
        + "        }\n"
        + "      }\n"
        + "    }\n"
        + "  }\n"
        + "}\n"
        + "message Extended {\n"
        + "  optional string vaulted_data = 1;\n"
        + "  optional string field_normal = 2;\n"
        + "\n"
        + "  extensions 100 to 199;\n"
        + "\n"
        + "  message NestedExtended {\n"
        + "    optional string vaulted_data = 1;\n"
        + "    optional string field_normal = 2;\n"
        + "    optional string field_vault_replace = 3;\n"
        + "  \n"
        + "    extensions 100 to 199;\n"
        + "  \n"
        + "    extend .my.package.Extended.NestedExtended {\n"
        + "      optional string extension_nested_trouble = 112;\n"
        + "      optional string extension_nested_trouble2 = 113;\n"
        + "    }\n"
        + "  }\n"
        + "}\n";

    ProtobufSchema schema = new ProtobufSchema(schemaString);
    assertEquals(canonical, schema.canonicalString());
    Descriptor descriptor = schema.toDescriptor();
    assertNotNull(descriptor);
    ProtobufSchema normalizedSchema = schema.normalize();
    assertEquals(normalized, normalizedSchema.canonicalString());
    descriptor = normalizedSchema.toDescriptor();
    assertNotNull(descriptor);
    normalizedSchema = new ProtobufSchema(descriptor).normalize();
    assertEquals(normalized, normalizedSchema.canonicalString());

    String expected = "package my.package;\n"
        + "\n"
        + "message ExtendedDummy {\n"
        + "  message Nested {\n"
        + "    message Oh {\n"
        + "      message My {\n"
        + "        message God {}\n"
        + "      }\n"
        + "    }\n"
        + "  }\n"
        + "}\n"
        + "message Extended {\n"
        + "  optional string vaulted_data = 1;\n"
        + "  optional string field_normal = 2;\n"
        + "\n"
        + "  message NestedExtended {\n"
        + "    optional string vaulted_data = 1;\n"
        + "    optional string field_normal = 2;\n"
        + "    optional string field_vault_replace = 3;\n"
        + "  }\n"
        + "}\n";
    String noExtSchema = normalizedSchema.formattedString(Format.IGNORE_EXTENSIONS.symbol());
    assertEquals(expected, noExtSchema);
  }

  @Test
  public void testNormalizationWithExtensions2() {
    // Same as CustomOptions2.proto
    String schemaString = "syntax = \"proto2\";\n"
        + "package io.confluent.kafka.serializers.protobuf.test;\n"
        + "\n"
        + "import \"google/protobuf/descriptor.proto\";\n"
        + "\n"
        + "option java_package = \"io.confluent.kafka.serializers.protobuf.test\";\n"
        + "\n"
        + "message FooBar {\n"
        + "  extensions 100 to 200;\n"
        + "\n"
        + "  optional int32 foo = 1;\n"
        + "  optional string bar = 2;\n"
        + "  repeated FooBar nested = 3;\n"
        + "\n"
        + "  message More {\n"
        + "    repeated int32 serial = 1;\n"
        + "\n"
        + "    extend FooBar {\n"
        + "      optional string more_string = 150;\n"
        + "    }\n"
        + "\n"
        + "    option (my_message_option) = {[FooBar.More2.more2_string]: \"foobar\", [rep]: []};\n"
        + "  }\n"
        + "\n"
        + "  extend google.protobuf.EnumOptions {\n"
        + "    optional string foobar_string = 71001;\n"
        + "  }\n"
        + "\n"
        + "  enum FooBarBazEnum {\n"
        + "    option (FooBar.foobar_string) = \"foobar\";\n"
        + "\n"
        + "    FOO = 1;\n"
        + "    BAR = 2;\n"
        + "    BAZ = 3;\n"
        + "  }\n"
        + "}\n"
        + "\n"
        + "extend google.protobuf.MessageOptions {\n"
        + "  optional FooBar my_message_option = 50001;\n"
        + "}\n"
        + "\n"
        + "extend FooBar {\n"
        + "  optional FooBar.FooBarBazEnum ext = 101;\n"
        + "  repeated FooBar.FooBarBazEnum rep = 102;\n"
        + "}";

    String canonical = "syntax = \"proto2\";\n"
        + "package io.confluent.kafka.serializers.protobuf.test;\n"
        + "\n"
        + "import \"google/protobuf/descriptor.proto\";\n"
        + "\n"
        + "option java_package = \"io.confluent.kafka.serializers.protobuf.test\";\n"
        + "\n"
        + "message FooBar {\n"
        + "  optional int32 foo = 1;\n"
        + "  optional string bar = 2;\n"
        + "  repeated FooBar nested = 3;\n"
        + "\n"
        + "  extensions 100 to 200;\n"
        + "\n"
        + "  extend google.protobuf.EnumOptions {\n"
        + "    optional string foobar_string = 71001;\n"
        + "  }\n"
        + "\n"
        + "  message More {\n"
        + "    option (my_message_option) = {\n"
        + "      [FooBar.More2.more2_string]: \"foobar\",\n"
        + "      [rep]: [\n"
        + "      ]\n"
        + "    };\n"
        + "  \n"
        + "    repeated int32 serial = 1;\n"
        + "  \n"
        + "    extend FooBar {\n"
        + "      optional string more_string = 150;\n"
        + "    }\n"
        + "  }\n"
        + "  enum FooBarBazEnum {\n"
        + "    option (FooBar.foobar_string) = \"foobar\";\n"
        + "    FOO = 1;\n"
        + "    BAR = 2;\n"
        + "    BAZ = 3;\n"
        + "  }\n"
        + "}\n"
        + "\n"
        + "extend google.protobuf.MessageOptions {\n"
        + "  optional FooBar my_message_option = 50001;\n"
        + "}\n"
        + "extend FooBar {\n"
        + "  optional FooBar.FooBarBazEnum ext = 101;\n"
        + "  repeated FooBar.FooBarBazEnum rep = 102;\n"
        + "}\n";

    String normalized = "package io.confluent.kafka.serializers.protobuf.test;\n"
        + "\n"
        + "import \"google/protobuf/descriptor.proto\";\n"
        + "\n"
        + "option java_package = \"io.confluent.kafka.serializers.protobuf.test\";\n"
        + "\n"
        + "message FooBar {\n"
        + "  optional int32 foo = 1;\n"
        + "  optional string bar = 2;\n"
        + "  repeated .io.confluent.kafka.serializers.protobuf.test.FooBar nested = 3;\n"
        + "\n"
        + "  extensions 100 to 200;\n"
        + "\n"
        + "  extend .google.protobuf.EnumOptions {\n"
        + "    optional string foobar_string = 71001;\n"
        + "  }\n"
        + "\n"
        + "  message More {\n"
        + "    option (io.confluent.kafka.serializers.protobuf.test.my_message_option) = {\n"
        + "      [FooBar.More2.more2_string]: \"foobar\"\n"
        + "    };\n"
        + "  \n"
        + "    repeated int32 serial = 1;\n"
        + "  \n"
        + "    extend .io.confluent.kafka.serializers.protobuf.test.FooBar {\n"
        + "      optional string more_string = 150;\n"
        + "    }\n"
        + "  }\n"
        + "  enum FooBarBazEnum {\n"
        + "    option (io.confluent.kafka.serializers.protobuf.test.FooBar.foobar_string) = \"foobar\";\n"
        + "    FOO = 1;\n"
        + "    BAR = 2;\n"
        + "    BAZ = 3;\n"
        + "  }\n"
        + "}\n"
        + "\n"
        + "extend .google.protobuf.MessageOptions {\n"
        + "  optional .io.confluent.kafka.serializers.protobuf.test.FooBar my_message_option = 50001;\n"
        + "}\n"
        + "extend .io.confluent.kafka.serializers.protobuf.test.FooBar {\n"
        + "  optional .io.confluent.kafka.serializers.protobuf.test.FooBar.FooBarBazEnum ext = 101;\n"
        + "  repeated .io.confluent.kafka.serializers.protobuf.test.FooBar.FooBarBazEnum rep = 102;\n"
        + "}\n";

    String normalizedWithoutCustomOptions = "package io.confluent.kafka.serializers.protobuf.test;\n"
        + "\n"
        + "import \"google/protobuf/descriptor.proto\";\n"
        + "\n"
        + "option java_package = \"io.confluent.kafka.serializers.protobuf.test\";\n"
        + "\n"
        + "message FooBar {\n"
        + "  optional int32 foo = 1;\n"
        + "  optional string bar = 2;\n"
        + "  repeated .io.confluent.kafka.serializers.protobuf.test.FooBar nested = 3;\n"
        + "\n"
        + "  extensions 100 to 200;\n"
        + "\n"
        + "  extend .google.protobuf.EnumOptions {\n"
        + "    optional string foobar_string = 71001;\n"
        + "  }\n"
        + "\n"
        + "  message More {\n"
        + "    repeated int32 serial = 1;\n"
        + "  \n"
        + "    extend .io.confluent.kafka.serializers.protobuf.test.FooBar {\n"
        + "      optional string more_string = 150;\n"
        + "    }\n"
        + "  }\n"
        + "  enum FooBarBazEnum {\n"
        + "    FOO = 1;\n"
        + "    BAR = 2;\n"
        + "    BAZ = 3;\n"
        + "  }\n"
        + "}\n"
        + "\n"
        + "extend .google.protobuf.MessageOptions {\n"
        + "  optional .io.confluent.kafka.serializers.protobuf.test.FooBar my_message_option = 50001;\n"
        + "}\n"
        + "extend .io.confluent.kafka.serializers.protobuf.test.FooBar {\n"
        + "  optional .io.confluent.kafka.serializers.protobuf.test.FooBar.FooBarBazEnum ext = 101;\n"
        + "  repeated .io.confluent.kafka.serializers.protobuf.test.FooBar.FooBarBazEnum rep = 102;\n"
        + "}\n";

    ProtobufSchema schema = new ProtobufSchema(schemaString);
    assertEquals(canonical, schema.canonicalString());
    Descriptor descriptor = schema.toDescriptor();
    assertNotNull(descriptor);
    ProtobufSchema normalizedSchema = schema.normalize();
    assertEquals(normalized, normalizedSchema.canonicalString());
    descriptor = normalizedSchema.toDescriptor();
    assertNotNull(descriptor);
    normalizedSchema = new ProtobufSchema(descriptor).normalize();
    assertEquals(normalizedWithoutCustomOptions, normalizedSchema.canonicalString());

    String expected = "package io.confluent.kafka.serializers.protobuf.test;\n"
        + "\n"
        + "import \"google/protobuf/descriptor.proto\";\n"
        + "\n"
        + "option java_package = \"io.confluent.kafka.serializers.protobuf.test\";\n"
        + "\n"
        + "message FooBar {\n"
        + "  optional int32 foo = 1;\n"
        + "  optional string bar = 2;\n"
        + "  repeated .io.confluent.kafka.serializers.protobuf.test.FooBar nested = 3;\n"
        + "\n"
        + "  message More {\n"
        + "    repeated int32 serial = 1;\n"
        + "  }\n"
        + "  enum FooBarBazEnum {\n"
        + "    FOO = 1;\n"
        + "    BAR = 2;\n"
        + "    BAZ = 3;\n"
        + "  }\n"
        + "}\n";
    String noExtSchema = normalizedSchema.formattedString(Format.IGNORE_EXTENSIONS.symbol());
    assertEquals(expected, noExtSchema);
  }

  @Test
  public void testNormalizationWithComplexCustomOptions() {
    String schemaString = "package acme.common;\n"
        + "\n"
        + "import \"google/protobuf/descriptor.proto\";\n"
        + "\n"
        + "option java_outer_classname = \"ExternalMetadata\";\n"
        + "option java_package = \"com.acme.protos.common\";\n"
        + "\n"
        + "message ExternalMetadata {\n"
        + "  /** The content type of the blob contained in metadata **/\n"
        + "  optional string content_type = 1;\n"
        + "  /** The arbitrary encoding of bytes **/\n"
        + "  optional bytes metadata = 2 [\n"
        + "    default = 0, (length).min = 1.0, (length).max = 1024.0];\n"
        + "}\n"
        + "\n"
        + "/** Field level validation options */\n"
        + "extend google.protobuf.FieldOptions {\n"
        + "  optional Range length = 22301;\n"
        + "}\n"
        + "\n"
        + "/** A range of numeric values */\n"
        + "message Range {\n"
        + "  /** The minimum allowable value */\n"
        + "  optional double min = 1 [default = -inf];\n;\n"
        + "\n"
        + "  /** The maximum allowable value */\n"
        + "  optional double max = 2 [default = nan];\n;\n"
        + "}\n";
    String normalized = "package acme.common;\n"
        + "\n"
        + "import \"google/protobuf/descriptor.proto\";\n"
        + "\n"
        + "option java_outer_classname = \"ExternalMetadata\";\n"
        + "option java_package = \"com.acme.protos.common\";\n"
        + "\n"
        + "message ExternalMetadata {\n"
        + "  optional string content_type = 1;\n"
        + "  optional bytes metadata = 2 [\n"
        + "    (acme.common.length) = {\n"
        + "      max: 1024,\n"
        + "      min: 1\n"
        + "    },\n"
        + "    default = 0\n"
        + "  ];\n"
        + "}\n"
        + "message Range {\n"
        + "  optional double min = 1 [default = -inf];\n"
        + "  optional double max = 2 [default = nan];\n"
        + "}\n"
        + "\n"
        + "extend .google.protobuf.FieldOptions {\n"
        + "  optional .acme.common.Range length = 22301;\n"
        + "}\n";
    ProtobufSchema schema = new ProtobufSchema(schemaString);
    ProtobufSchema normalizedSchema = schema.normalize();
    assertEquals(normalized, normalizedSchema.canonicalString());
  }

  @Test
  public void testNormalizationWithNestedComplexCustomOptions() {
    // Two dotted-path option assignments (`.range.min` and `.range.max`) share the
    // singular nested message field `range`; normalization must merge them into a
    // single message literal rather than collapsing them into an invalid list.
    String schemaString = "package acme.common;\n"
        + "\n"
        + "import \"google/protobuf/descriptor.proto\";\n"
        + "\n"
        + "message Container {\n"
        + "  optional string value = 1 [\n"
        + "    (constraints).range.min = 1.0, (constraints).range.max = 1024.0];\n"
        + "}\n"
        + "\n"
        + "extend google.protobuf.FieldOptions {\n"
        + "  optional Constraints constraints = 22302;\n"
        + "}\n"
        + "\n"
        + "message Constraints {\n"
        + "  optional Range range = 1;\n"
        + "}\n"
        + "\n"
        + "message Range {\n"
        + "  optional double min = 1;\n"
        + "  optional double max = 2;\n"
        + "}\n";
    String normalized = "package acme.common;\n"
        + "\n"
        + "import \"google/protobuf/descriptor.proto\";\n"
        + "\n"
        + "message Container {\n"
        + "  optional string value = 1 [(acme.common.constraints) = {\n"
        + "    range: {\n"
        + "      max: 1024,\n"
        + "      min: 1\n"
        + "    }\n"
        + "  }];\n"
        + "}\n"
        + "message Constraints {\n"
        + "  optional .acme.common.Range range = 1;\n"
        + "}\n"
        + "message Range {\n"
        + "  optional double min = 1;\n"
        + "  optional double max = 2;\n"
        + "}\n"
        + "\n"
        + "extend .google.protobuf.FieldOptions {\n"
        + "  optional .acme.common.Constraints constraints = 22302;\n"
        + "}\n";
    ProtobufSchema schema = new ProtobufSchema(schemaString);
    ProtobufSchema normalizedSchema = schema.normalize();
    assertEquals(normalized, normalizedSchema.canonicalString());
  }

  @Test
  public void testNormalizationWithRepeatedNestedCustomOptions() {
    // Two dotted-path option assignments (`.tags.name = "a"` and `.tags.name = "b"`) share
    // the intermediate path segment `tags`, but `tags` is a *repeated* submessage field, so
    // each assignment must remain a separate list entry rather than being deep-merged into
    // a single message (which would incorrectly turn the singular `name` field into a list).
    String schemaString = "package acme.common;\n"
        + "\n"
        + "import \"google/protobuf/descriptor.proto\";\n"
        + "\n"
        + "message Container {\n"
        + "  optional string value = 1 [\n"
        + "    (wrapper).tags.name = \"a\", (wrapper).tags.name = \"b\"];\n"
        + "}\n"
        + "\n"
        + "extend google.protobuf.FieldOptions {\n"
        + "  optional Wrapper wrapper = 22303;\n"
        + "}\n"
        + "\n"
        + "message Wrapper {\n"
        + "  repeated Tag tags = 1;\n"
        + "}\n"
        + "\n"
        + "message Tag {\n"
        + "  optional string name = 1;\n"
        + "}\n";
    String normalized = "package acme.common;\n"
        + "\n"
        + "import \"google/protobuf/descriptor.proto\";\n"
        + "\n"
        + "message Container {\n"
        + "  optional string value = 1 [(acme.common.wrapper) = {\n"
        + "    tags: [\n"
        + "      {\n"
        + "        name: \"a\"\n"
        + "      },\n"
        + "      {\n"
        + "        name: \"b\"\n"
        + "      }\n"
        + "    ]\n"
        + "  }];\n"
        + "}\n"
        + "message Wrapper {\n"
        + "  repeated .acme.common.Tag tags = 1;\n"
        + "}\n"
        + "message Tag {\n"
        + "  optional string name = 1;\n"
        + "}\n"
        + "\n"
        + "extend .google.protobuf.FieldOptions {\n"
        + "  optional .acme.common.Wrapper wrapper = 22303;\n"
        + "}\n";
    ProtobufSchema schema = new ProtobufSchema(schemaString);
    ProtobufSchema normalizedSchema = schema.normalize();
    assertEquals(normalized, normalizedSchema.canonicalString());
  }

  @Test
  public void testNormalizationWithPackagePrefix() {
    String schemaString = "syntax = \"proto3\";\n"
        + "package confluent.package;\n"
        + "\n"
        + "import \"confluent/type/decimal.proto\";\n"
        + "\n"
        + "message Nested {\n"
        + "  type.Decimal test_cflt_decimal = 1;\n"
        + "}\n";

    String normalized = "syntax = \"proto3\";\n"
        + "package confluent.package;\n"
        + "\n"
        + "import \"confluent/type/decimal.proto\";\n"
        + "\n"
        + "message Nested {\n"
        + "  .confluent.type.Decimal test_cflt_decimal = 1;\n"
        + "}\n";

    ProtobufSchema schema = new ProtobufSchema(schemaString);
    assertEquals(schemaString, schema.canonicalString());
    Descriptor descriptor = schema.toDescriptor();
    assertNotNull(descriptor);
    ProtobufSchema normalizedSchema = schema.normalize();
    assertEquals(normalized, normalizedSchema.canonicalString());
    descriptor = normalizedSchema.toDescriptor();
    assertNotNull(descriptor);
    normalizedSchema = new ProtobufSchema(descriptor).normalize();
    assertEquals(normalized, normalizedSchema.canonicalString());
  }

  @Test
  public void testEnumAfterMessage() {
    assertEquals(enumAfterMessageSchemaString, enumBeforeMessageSchema.canonicalString());
    assertEquals(enumAfterMessageSchemaString,
        new ProtobufSchema(enumBeforeMessageSchema.toDescriptor()).canonicalString());
  }

  @Test
  public void testContainedEnum() {
    String sampleProtoFile = "syntax = \"proto2\";\n" +
        "\n" +
        "package sample;\n" +
        "\n" +
        "import \"withenum/imported.proto\";\n" +
        "\n" +
        "message SampleMessage {\n" +
        "\n" +
        "  optional uint64 timestamp = 1;\n" +
        "  optional withenum.ContainingNestedEnum containing_nested_enum = 5;\n" +
        "}\n" +
        "\n" +
        "message Action {\n" +
        "  optional string id = 1;\n" +
        "}";
    String importedProto = "syntax = \"proto2\";\n" +
        "\n" +
        "package withenum;\n" +
        "\n" +
        "message ContainingNestedEnum {\n" +
        "\n" +
        "  optional Action action = 1;\n" +
        "\n" +
        "  enum Action {\n" +
        "    TEST = 1;\n" +
        "  }\n" +
        "}";

    ProtobufSchema protobufSchema = new ProtobufSchema(sampleProtoFile,
        Collections.singletonList(new SchemaReference("withenum/imported.proto", "withenum/imported.proto", 1)),
        new HashMap<String, String>() {{
          put("withenum/imported.proto", importedProto);
        }},
        1,
        null);
    assertEquals(protobufSchema.canonicalString(),
        new ProtobufSchema(protobufSchema.toDescriptor()).canonicalString());
  }

  @Test
  public void testParseSchema() {
    SchemaProvider protobufSchemaProvider = new ProtobufSchemaProvider();
    ParsedSchema parsedSchema = protobufSchemaProvider.parseSchemaOrElseThrow(
        new Schema(null, null, null, ProtobufSchema.TYPE, new ArrayList<>(), recordSchemaString), false, false);
    Optional<ParsedSchema> parsedSchemaOptional = protobufSchemaProvider.parseSchema(recordSchemaString,
            new ArrayList<>(), false, false);

    assertNotNull(parsedSchema);
    assertTrue(parsedSchemaOptional.isPresent());
  }

  @Test(expected = IllegalArgumentException.class)
  public void testParseSchemaThrowException() {
    SchemaProvider protobufSchemaProvider = new ProtobufSchemaProvider();
    protobufSchemaProvider.parseSchemaOrElseThrow(
        new Schema(null, null, null, ProtobufSchema.TYPE, new ArrayList<>(), invalidSchemaString), false, false);
  }

  @Test
  public void testParseSchemaSuppressException() {
    SchemaProvider protobufSchemaProvider = new ProtobufSchemaProvider();
    Optional<ParsedSchema> parsedSchema = protobufSchemaProvider.parseSchema(invalidSchemaString,
            new ArrayList<>(), false, false);
    assertFalse(parsedSchema.isPresent());
  }

  @Test
  public void testEnumMethods() {
    EnumDescriptor enumDescriptor = enumSchema.getEnumDescriptor("TestEnum.Suit");
    ProtobufSchema enumSchema2 = new ProtobufSchema(enumDescriptor);
    EnumDescriptor enumDescriptor2 = enumSchema2.getEnumDescriptor("TestEnum.Suit");
    assertEquals(enumDescriptor.getFullName(), enumDescriptor2.getFullName());
  }

  @Test
  public void testNumberFormats() {
    FormatContext ctx = new FormatContext(false, true);
    checkNumber(ctx, "123", "123");
    checkNumber(ctx, "0123", "83"); // octal
    checkNumber(ctx, "0x123", "291"); // hex
    checkNumber(ctx, "0123.0", "123");
    checkNumber(ctx, "123.", "123");
    checkNumber(ctx, "123.0", "123");
    checkNumber(ctx, "123.00", "123");
    checkNumber(ctx, "123e1", "1230");
    checkNumber(ctx, "123E1", "1230");
    checkNumber(ctx, "123E+1", "1230");
    checkNumber(ctx, "123E-1", "12.3");
    checkNumber(ctx, ".123E+3", "123");
    checkNumber(ctx, "1.23E+3", "1230");
    checkNumber(ctx, "12.3E+3", "12300");
    checkNumber(ctx, "123.E+3", "123000");
    checkNumber(ctx, "123.4E+3", "123400");
    checkNumber(ctx, "123.45E+3", "123450");
    checkNumber(ctx, "123.456E+3", "123456");
    checkNumber(ctx, "123.4567E+2", "12345.67");
  }

  @Test
  public void testBasicAddAndRemoveSchemaTags() {
    String schemaString = "syntax = \"proto3\";\n" +
      "package com.example.mynamespace;\n" +
      "\n" +
      "import \"confluent/meta.proto\";\n" +
      "import \"confluent/type/decimal.proto\";\n" +
      "\n" +
      "option java_package = \"io.confluent.kafka.serializers.protobuf.test\";\n" +
      "option java_outer_classname = \"ComplexProto\";\n" +
      "option (confluent.file_meta).tags = \"FILE\";\n" +
      "\n" +
      "message SampleRecord {\n" +
      "  option (confluent.message_meta).tags = \"OTHER\";\n" +
      "\n" +
      "  int32 my_field1 = 1 [\n" +
      "    (confluent.field_meta).tags = \"OTHER\",\n" +
      "    (confluent.field_meta).tags = \"PRIVATE\"\n" +
      "  ];\n" +
      "  double my_field2 = 2 [(confluent.field_meta) = {\n" +
      "    tags: [ \"PRIVATE\" ]\n" +
      "  }];\n" +
      "  NestedRecord my_field3 = 3 [(confluent.field_meta) = {\n" +
      "    doc: \"field_meta\"\n" +
      "  }];\n" +
      "\n" +
      "  message NestedRecord {\n" +
      "    int64 nested_filed1 = 4;\n" +
      "  }\n" +
      "  enum Kind {\n" +
      "    option (confluent.enum_meta).tags = \"ENUM\";\n" +
      "    APPLE = 6 [(confluent.enum_value_meta) = {\n" +
      "      tags: [\n" +
      "        \"CONST\"\n" +
      "      ]\n" +
      "    }];\n" +
      "    BANANA = 7;\n" +
      "  }\n" +
      "}\n";

    String expectedString = "syntax = \"proto3\";\n" +
      "package com.example.mynamespace;\n" +
      "\n" +
      "import \"confluent/meta.proto\";\n" +
      "import \"confluent/type/decimal.proto\";\n" +
      "\n" +
      "option java_package = \"io.confluent.kafka.serializers.protobuf.test\";\n" +
      "option java_outer_classname = \"ComplexProto\";\n" +
      "option (confluent.file_meta).tags = \"FILE\";\n" +
      "\n" +
      "message SampleRecord {\n" +
      "  option (confluent.message_meta) = {\n" +
      "    tags: [\n" +
      "      \"OTHER\",\n" +
      "      \"PII\"\n" +
      "    ]\n" +
      "  };\n" +
      "\n" +
      "  int32 my_field1 = 1 [(confluent.field_meta) = {\n" +
      "    tags: [\n" +
      "      \"OTHER\",\n" +
      "      \"PRIVATE\",\n" +
      "      \"PII\"\n" +
      "    ]\n" +
      "  }];\n" +
      "  double my_field2 = 2 [(confluent.field_meta) = {\n" +
      "    tags: [\n" +
      "      \"PRIVATE\",\n" +
      "      \"PII\"\n" +
      "    ]\n" +
      "  }];\n" +
      "  NestedRecord my_field3 = 3 [(confluent.field_meta) = {\n" +
      "    doc: \"field_meta\",\n" +
      "    tags: [\n" +
      "      \"PII\"\n" +
      "    ]\n" +
      "  }];\n" +
      "\n" +
      "  message NestedRecord {\n" +
      "    option (confluent.message_meta) = {\n" +
      "      tags: [\n" +
      "        \"PII\"\n" +
      "      ]\n" +
      "    };\n" +
      "  \n" +
      "    int64 nested_filed1 = 4 [(confluent.field_meta) = {\n" +
      "      tags: [\n" +
      "        \"PII\"\n" +
      "      ]\n" +
      "    }];\n" +
      "  }\n" +
      "  enum Kind {\n" +
      "    option (confluent.enum_meta).tags = \"ENUM\";\n" +
      "    APPLE = 6 [(confluent.enum_value_meta) = {\n" +
      "      tags: [\n" +
      "        \"CONST\"\n" +
      "      ]\n" +
      "    }];\n" +
      "    BANANA = 7;\n" +
      "  }\n" +
      "}\n";

    String removedTagSchema = "syntax = \"proto3\";\n" +
      "package com.example.mynamespace;\n" +
      "\n" +
      "import \"confluent/meta.proto\";\n" +
      "import \"confluent/type/decimal.proto\";\n" +
      "\n" +
      "option java_package = \"io.confluent.kafka.serializers.protobuf.test\";\n" +
      "option java_outer_classname = \"ComplexProto\";\n" +
      "option (confluent.file_meta).tags = \"FILE\";\n" +
      "\n" +
      "message SampleRecord {\n" +
      "  option (confluent.message_meta) = {\n" +
      "    tags: [\n" +
      "      \"PII\"\n" +
      "    ]\n" +
      "  };\n" +
      "\n" +
      "  int32 my_field1 = 1 [(confluent.field_meta) = {\n" +
      "    tags: [\n" +
      "      \"PRIVATE\",\n" +
      "      \"PII\"\n" +
      "    ]\n" +
      "  }];\n" +
      "  double my_field2 = 2 [(confluent.field_meta) = {\n" +
      "    tags: [\n" +
      "      \"PII\"\n" +
      "    ]\n" +
      "  }];\n" +
      "  NestedRecord my_field3 = 3 [(confluent.field_meta) = {\n" +
      "    doc: \"field_meta\"\n" +
      "  }];\n" +
      "\n" +
      "  message NestedRecord {\n" +
      "    int64 nested_filed1 = 4 [(confluent.field_meta) = {\n" +
      "      tags: [\n" +
      "        \"PII\"\n" +
      "      ]\n" +
      "    }];\n" +
      "  }\n" +
      "  enum Kind {\n" +
      "    option (confluent.enum_meta).tags = \"ENUM\";\n" +
      "    APPLE = 6 [(confluent.enum_value_meta) = {\n" +
      "      tags: [\n" +
      "        \"CONST\"\n" +
      "      ]\n" +
      "    }];\n" +
      "    BANANA = 7;\n" +
      "  }\n" +
      "}\n";

    Map<SchemaEntity, Set<String>> tagsToAdd = new HashMap<>();
    tagsToAdd.put(new SchemaEntity(".SampleRecord.my_field1",
      SchemaEntity.EntityType.SR_FIELD),
      Collections.singleton("PII"));
    tagsToAdd.put(new SchemaEntity(".SampleRecord.my_field2",
        SchemaEntity.EntityType.SR_FIELD),
      Collections.singleton("PII"));
    tagsToAdd.put(new SchemaEntity(".SampleRecord.my_field3",
        SchemaEntity.EntityType.SR_FIELD),
      Collections.singleton("PII"));
    tagsToAdd.put(new SchemaEntity(".SampleRecord.NestedRecord.nested_filed1",
        SchemaEntity.EntityType.SR_FIELD),
      Collections.singleton("PII"));
    tagsToAdd.put(new SchemaEntity(".SampleRecord",
        SchemaEntity.EntityType.SR_RECORD),
      Collections.singleton("PII"));
    tagsToAdd.put(new SchemaEntity(".SampleRecord.NestedRecord",
        SchemaEntity.EntityType.SR_RECORD),
      Collections.singleton("PII"));
    ParsedSchema schema = new ProtobufSchema(schemaString).copy(tagsToAdd, Collections.emptyMap());
    assertEquals(expectedString, schema.canonicalString());
    assertEquals(ImmutableSet.of("FILE", "OTHER", "PII", "PRIVATE", "ENUM", "CONST"), schema.inlineTags());
    Map<SchemaEntity, Set<String>> expectedTags = new HashMap<>(tagsToAdd);
    expectedTags.put(new SchemaEntity(
        "SampleRecord",
        SchemaEntity.EntityType.SR_RECORD),
        ImmutableSet.of("OTHER", "PII"));
    expectedTags.put(new SchemaEntity(
        "SampleRecord.my_field1",
        SchemaEntity.EntityType.SR_FIELD),
        ImmutableSet.of("OTHER", "PRIVATE", "PII"));
    expectedTags.put(new SchemaEntity(
        "SampleRecord.my_field2",
        SchemaEntity.EntityType.SR_FIELD),
        ImmutableSet.of("PRIVATE", "PII"));
    assertEquals(expectedTags, schema.inlineTaggedEntities());

    Map<SchemaEntity, Set<String>> tagsToRemove = new HashMap<>();
    tagsToRemove.put(new SchemaEntity(".SampleRecord.my_field1",
        SchemaEntity.EntityType.SR_FIELD),
      Collections.singleton("OTHER"));
    tagsToRemove.put(new SchemaEntity(".SampleRecord.my_field2",
        SchemaEntity.EntityType.SR_FIELD),
      Collections.singleton("PRIVATE"));
    tagsToRemove.put(new SchemaEntity(".SampleRecord.my_field3",
        SchemaEntity.EntityType.SR_FIELD),
      Collections.singleton("PII"));
    tagsToRemove.put(new SchemaEntity(".SampleRecord.NestedRecord.nested_filed1",
        SchemaEntity.EntityType.SR_FIELD),
      Collections.singleton("DOES_NOT_EXIST"));
    tagsToRemove.put(new SchemaEntity(".SampleRecord",
        SchemaEntity.EntityType.SR_RECORD),
      Collections.singleton("OTHER"));
    tagsToRemove.put(new SchemaEntity(".SampleRecord.NestedRecord",
        SchemaEntity.EntityType.SR_RECORD),
      Collections.singleton("PII"));
    schema = new ProtobufSchema(schema.canonicalString()).copy(Collections.emptyMap(), tagsToRemove);
    assertEquals(removedTagSchema, schema.canonicalString());
    assertEquals(ImmutableSet.of("FILE", "PII", "PRIVATE", "ENUM", "CONST"), schema.inlineTags());

    Map<String, Set<String>> pathTags =
        Collections.singletonMap("some.path", Collections.singleton("EXTERNAL"));
    Metadata metadata = new Metadata(pathTags, null, null);
    schema = schema.copy(metadata, null);
    assertEquals(ImmutableSet.of("FILE", "PII", "PRIVATE", "ENUM", "CONST", "EXTERNAL"), schema.tags());
  }

  @Test
  public void testAddBeforeRemoveTags() {
    String schemaString = "syntax = \"proto3\";\n" +
        "package com.example.mynamespace;\n" +
        "\n" +
        "import \"confluent/meta.proto\";\n" +
        "\n" +
        "message SampleRecord {\n" +
        "  string my_field1 = 1 [(confluent.field_meta) = {\n" +
        "    tags: [\n" +
        "      \"EXISTING\"\n" +
        "    ]\n" +
        "  }];\n" +
        "}\n";

    SchemaEntity fieldEntity = new SchemaEntity(".SampleRecord.my_field1",
        SchemaEntity.EntityType.SR_FIELD);

    // Use same tag "OVERLAP" in both add and remove, plus "EXISTING" in remove
    Map<SchemaEntity, Set<String>> tagsToAdd = new HashMap<>();
    tagsToAdd.put(fieldEntity, ImmutableSet.of("OVERLAP", "NEW"));
    Map<SchemaEntity, Set<String>> tagsToRemove = new HashMap<>();
    tagsToRemove.put(fieldEntity, ImmutableSet.of("OVERLAP", "EXISTING"));

    // addBeforeRemove=true: add then remove, so OVERLAP is removed (remove wins)
    ParsedSchema resultAddFirst = new ProtobufSchema(schemaString)
        .copy(tagsToAdd, tagsToRemove, true);
    Map<SchemaEntity, Set<String>> addBeforeRemoveTags = resultAddFirst.inlineTaggedEntities();
    SchemaEntity normalizedField = new SchemaEntity("SampleRecord.my_field1",
        SchemaEntity.EntityType.SR_FIELD);
    assertEquals(ImmutableSet.of("NEW"), addBeforeRemoveTags.get(normalizedField));

    // addBeforeRemove=false: remove then add, so OVERLAP is added (add wins)
    ParsedSchema resultRemoveFirst = new ProtobufSchema(schemaString)
        .copy(tagsToAdd, tagsToRemove, false);
    Map<SchemaEntity, Set<String>> removeFirstTags = resultRemoveFirst.inlineTaggedEntities();
    assertEquals(ImmutableSet.of("OVERLAP", "NEW"), removeFirstTags.get(normalizedField));
  }

  @Test
  public void testAddDuplicateTags() {
    String schemaString = "syntax = \"proto3\";\n" +
        "package com.example.mynamespace;\n" +
        "\n" +
        "import \"confluent/meta.proto\";\n" +
        "import \"confluent/type/decimal.proto\";\n" +
        "\n" +
        "option java_package = \"io.confluent.kafka.serializers.protobuf.test\";\n" +
        "option java_outer_classname = \"ComplexProto\";\n" +
        "\n" +
        "message SampleRecord {\n" +
        "  int32 my_field1 = 1 [(confluent.field_meta).tags = \"PRIVATE\"];\n" +
        "  double my_field2 = 2 [(confluent.field_meta) = {\n" +
        "    tags: [\n" +
        "      \"PRIVATE\"\n" +
        "    ]\n" +
        "  }];\n" +
        "  NestedRecord my_field3 = 3 [(confluent.field_meta) = {\n" +
        "    doc: \"field_meta\"\n" +
        "  }];\n" +
        "\n" +
        "  message NestedRecord {\n" +
        "    int64 nested_filed1 = 4;\n" +
        "  }\n" +
        "}\n";

    String expectedSchemaString = "syntax = \"proto3\";\n" +
      "package com.example.mynamespace;\n" +
      "\n" +
      "import \"confluent/meta.proto\";\n" +
      "import \"confluent/type/decimal.proto\";\n" +
      "\n" +
      "option java_package = \"io.confluent.kafka.serializers.protobuf.test\";\n" +
      "option java_outer_classname = \"ComplexProto\";\n" +
      "\n" +
      "message SampleRecord {\n" +
      "  int32 my_field1 = 1 [(confluent.field_meta) = {\n" +
      "    tags: [\n" +
      "      \"PRIVATE\"\n" +
      "    ]\n" +
      "  }];\n" +
      "  double my_field2 = 2 [(confluent.field_meta) = {\n" +
      "    tags: [\n" +
      "      \"PRIVATE\"\n" +
      "    ]\n" +
      "  }];\n" +
      "  NestedRecord my_field3 = 3 [(confluent.field_meta) = {\n" +
      "    doc: \"field_meta\"\n" +
      "  }];\n" +
      "\n" +
      "  message NestedRecord {\n" +
      "    int64 nested_filed1 = 4;\n" +
      "  }\n" +
      "}\n";

    Map<SchemaEntity, Set<String>> tags = new HashMap<>();
    tags.put(new SchemaEntity(".SampleRecord.my_field1",
      SchemaEntity.EntityType.SR_FIELD),
      Collections.singleton("PRIVATE"));
    ParsedSchema schema = new ProtobufSchema(schemaString).copy(tags, Collections.emptyMap());
    assertEquals(expectedSchemaString, schema.canonicalString());
    assertEquals(ImmutableSet.of("PRIVATE"), schema.inlineTags());
  }

  @Test
  public void testComplexRemove() {
    String schemaString = "syntax = \"proto3\";\n" +
        "package com.example.mynamespace;\n" +
        "\n" +
        "import \"confluent/meta.proto\";\n" +
        "import \"confluent/type/decimal.proto\";\n" +
        "\n" +
        "option java_package = \"io.confluent.kafka.serializers.protobuf.test\";\n" +
        "option java_outer_classname = \"ComplexProto\";\n" +
        "\n" +
        "message SampleRecord {\n" +
        "  int32 my_field1 = 1 [(confluent.field_meta).tags = \"PRIVATE\"];\n" +
        "  double my_field2 = 2 [(confluent.field_meta) = {\n" +
        "    doc: \"no tag\"\n" +
        "  }];\n" +
        "  NestedRecord my_field3 = 3 [(confluent.field_meta) = {\n" +
        "    doc: \"field_meta\",\n" +
        "    tags: [\n" +
        "      \"PII\",\n" +
        "      \"PRIVATE\"\n" +
        "    ]\n" +
        "  }];\n" +
        "  int32 my_field4 = 5 [\n" +
        "    otherOption = \"foo\",\n" +
        "    (confluent.field_meta).tags = \"PRIVATE\"\n" +
        "  ];\n" +
        "  oneof some_val {\n" +
        "    int32 other_id = 11 [(confluent.field_meta).tags = \"PRIVATE\"];\n" +
        "    string one_id = 12;\n" +
        "  }\n" +
        "\n" +
        "  message NestedRecord {\n" +
        "    int64 nested_filed1 = 4 [(confluent.field_meta).tags = [\"PII\"]];\n" +
        "  }\n" +
        "}\n";

    String afterRemovedTag = "syntax = \"proto3\";\n" +
      "package com.example.mynamespace;\n" +
      "\n" +
      "import \"confluent/meta.proto\";\n" +
      "import \"confluent/type/decimal.proto\";\n" +
      "\n" +
      "option java_package = \"io.confluent.kafka.serializers.protobuf.test\";\n" +
      "option java_outer_classname = \"ComplexProto\";\n" +
      "\n" +
      "message SampleRecord {\n" +
      "  int32 my_field1 = 1;\n" +
      "  double my_field2 = 2 [(confluent.field_meta) = {\n" +
      "    doc: \"no tag\"\n" +
      "  }];\n" +
      "  NestedRecord my_field3 = 3 [(confluent.field_meta) = {\n" +
      "    doc: \"field_meta\",\n" +
      "    tags: [\n" +
      "      \"PII\"\n" +
      "    ]\n" +
      "  }];\n" +
      "  int32 my_field4 = 5 [otherOption = \"foo\"];\n" +
      "\n" +
      "  oneof some_val {\n" +
      "    int32 other_id = 11;\n" +
      "    string one_id = 12;\n" +
      "  }\n" +
      "\n" +
      "  message NestedRecord {\n" +
      "    int64 nested_filed1 = 4 [(confluent.field_meta) = {\n" +
      "      tags: [\n" +
      "        \"PII\"\n" +
      "      ]\n" +
      "    }];\n" +
      "  }\n" +
      "}\n";

    Map<SchemaEntity, Set<String>> tags = new HashMap<>();
    tags.put(new SchemaEntity(".SampleRecord.my_field1",
      SchemaEntity.EntityType.SR_FIELD), Collections.singleton("PRIVATE"));
    tags.put(new SchemaEntity(".SampleRecord.my_field2",
      SchemaEntity.EntityType.SR_FIELD), Collections.singleton("PRIVATE"));
    tags.put(new SchemaEntity(".SampleRecord.my_field3",
      SchemaEntity.EntityType.SR_FIELD), Collections.singleton("PRIVATE"));
    tags.put(new SchemaEntity(".SampleRecord.my_field4",
      SchemaEntity.EntityType.SR_FIELD), Collections.singleton("PRIVATE"));
    tags.put(new SchemaEntity(".SampleRecord.NestedRecord.nested_filed1",
      SchemaEntity.EntityType.SR_FIELD), Collections.singleton("PRIVATE"));
    tags.put(new SchemaEntity(".SampleRecord.some_val.other_id",
        SchemaEntity.EntityType.SR_FIELD), Collections.singleton("PRIVATE"));
    ParsedSchema schema = new ProtobufSchema(schemaString).copy(Collections.emptyMap(), tags);
    assertEquals(afterRemovedTag, schema.canonicalString());
    assertEquals(ImmutableSet.of("PII"), schema.inlineTags());
  }

  @Test
  public void testOptionalOneOfFieldName() {
    String schemaString = "syntax = \"proto3\";\n" +
        "package com.example.mynamespace;\n" +
        "\n" +
        "message SampleRecord {\n" +
        "  oneof test_oneof {\n" +
        "    string f1 = 1;\n" +
        "    int32 f2 = 2;\n" +
        "  }\n" +
        "}\n";

    String expectedSchemaString = "syntax = \"proto3\";\n" +
        "package com.example.mynamespace;\n" +
        "\n" +
        "message SampleRecord {\n" +
        "  oneof test_oneof {\n" +
        "    string f1 = 1 [(confluent.field_meta) = {\n" +
        "      tags: [\n" +
        "        \"TAG1\",\n" +
        "        \"TAG2\"\n" +
        "      ]\n" +
        "    }];\n" +
        "    int32 f2 = 2 [(confluent.field_meta) = {\n" +
        "      tags: [\n" +
        "        \"TAG3\",\n" +
        "        \"TAG4\"\n" +
        "      ]\n" +
        "    }];\n" +
        "  }\n" +
        "}\n";

    Map<SchemaEntity, Set<String>> tags = new LinkedHashMap<>();
    tags.put(new SchemaEntity(".SampleRecord.f1",
        SchemaEntity.EntityType.SR_FIELD), Collections.singleton("TAG1"));
    tags.put(new SchemaEntity(".SampleRecord.test_oneof.f1",
        SchemaEntity.EntityType.SR_FIELD), Collections.singleton("TAG2"));
    tags.put(new SchemaEntity("SampleRecord.f2",
        SchemaEntity.EntityType.SR_FIELD), Collections.singleton("TAG3"));
    tags.put(new SchemaEntity("SampleRecord.test_oneof.f2",
        SchemaEntity.EntityType.SR_FIELD), Collections.singleton("TAG4"));
    ParsedSchema result = new ProtobufSchema(schemaString).copy(tags, Collections.emptyMap());
    assertEquals(expectedSchemaString, result.canonicalString());
    assertEquals(ImmutableSet.of("TAG1", "TAG2", "TAG3", "TAG4"), result.inlineTags());
  }

  @Test
  public void testInvalidPath() {
    String schemaString = "syntax = \"proto3\";\n" +
        "package com.example.mynamespace;\n" +
        "\n" +
        "message SampleRecord {\n" +
        "  oneof test_oneof {\n" +
        "    string f1 = 1;\n" +
        "    int32 test_oneof = 2;\n" +
        "  }\n" +
        "}\n";
    ParsedSchema origin = new ProtobufSchema(schemaString);
    Set<String> toAdd = Collections.singleton("TAG1");

    Map<SchemaEntity, Set<String>> tags = new HashMap<>();
    tags.put(new SchemaEntity("SampleRecord", SchemaEntity.EntityType.SR_FIELD), toAdd);
    assertThrows("Missing field", IllegalArgumentException.class,
        () -> origin.copy(tags, Collections.emptyMap()));

    Map<SchemaEntity, Set<String>> tags2 = new HashMap<>();
    tags2.put(new SchemaEntity("SampleRecord.bad_oneof.f1", SchemaEntity.EntityType.SR_FIELD), toAdd);
    assertThrows("Bad oneOf fieldName", IllegalArgumentException.class,
        () -> origin.copy(tags2, Collections.emptyMap()));

    Map<SchemaEntity, Set<String>> tags3 = new HashMap<>();
    tags3.put(new SchemaEntity("SampleRecord.f3", SchemaEntity.EntityType.SR_FIELD), toAdd);
    assertThrows("Non-existing field", IllegalArgumentException.class,
        () -> origin.copy(tags3, Collections.emptyMap()));

    Map<SchemaEntity, Set<String>> tags4 = new HashMap<>();
    tags4.put(new SchemaEntity("badRecord", SchemaEntity.EntityType.SR_RECORD), toAdd);
    assertThrows("Non-existing message", IllegalArgumentException.class,
        () -> origin.copy(tags4, Collections.emptyMap()));

    Map<SchemaEntity, Set<String>> tags5 = new HashMap<>();
    tags5.put(new SchemaEntity("..SampleRecord", SchemaEntity.EntityType.SR_RECORD), toAdd);
    assertThrows("Invalid path", IllegalArgumentException.class,
        () -> origin.copy(tags5, Collections.emptyMap()));

    Map<SchemaEntity, Set<String>> tags6 = new HashMap<>();
    tags6.put(new SchemaEntity(".SampleRecord.f1", SchemaEntity.EntityType.SR_RECORD), toAdd);
    assertThrows("Missing oneOf fieldName", IllegalArgumentException.class,
        () -> origin.copy(tags6, Collections.emptyMap()));
  }

  @Test
  public void testProtoFileElementDeserializer() {
    String schemaString = "syntax = \"proto3\";\n" +
        "package com.example.mynamespace;\n" +
        "\n" +
        "import \"confluent/meta.proto\";\n" +
        "import \"confluent/type/decimal.proto\";\n" +
        "\n" +
        "option java_package = \"io.confluent.kafka.serializers.protobuf.test\";\n" +
        "option java_outer_classname = \"ComplexProto\";\n" +
        "option java_multiple_files = true;\n" +
        "option optimize_for = CODE_SIZE;\n" +
        "option int_num = 1;\n" +
        "option double = 2.2;\n" +
        "option (confluent.file_meta).tags = [\"PII\", \"PRIVATE\"];\n" +
        "\n" +
        "message SampleRecord {\n" +
        "  int32 my_field1 = 1 [\n" +
        "    tag = \"PII\",\n" +
        "    (confluent.field_meta).tags = \"PRIVATE\"\n" +
        "  ];\n" +
        "  double my_field2 = 2 [(com.util.meta) = {\n" +
        "    needValidation: false,\n" +
        "    boolArray: [ true, false ],\n" +
        "    numArray: [ 1, 2 ],\n" +
        "    textArray: [ \"aaa\", \"bbb\" ]\n" +
        "    customOption: {\n" +
        "      kind: \"custom\",\n" +
        "      value: true\n" +
        "    }\n" +
        "    customOption2: {\n" +
        "      kind: \"custom2\",\n" +
        "      value: [\"text\"]\n" +
        "    }\n" +
        "    fileMap: [\n" +
        "      { key: \"t\", value: \"raw_orders\"},\n" +
        "      { otherKey: \"t\", otherValue: 2.0}\n" +
        "    ]\n" +
        "  }];\n" +
        "  repeated string my_field3 = 3;\n" +
        "  com.example.mynamespace.SampleRecord2 my_field4 = 4;\n" +
        "  SampleRecord2 my_field5 = 5 [\n" +
        "    tag = 1,\n" +
        "    tag3 = \"noop\"\n" +
        "  ];\n" +
        "  optional confluent.type.Decimal value = 6 [(confluent.field_meta) = {\n" +
        "    params: [\n" +
        "      { key: \"precision\", value: \"8\" },\n" +
        "      { key: \"scale\", value: \"3\" }\n" +
        "    ],\n" +
        "    tags: [\n" +
        "      \"PII\",\n" +
        "      \"PRIVATE\"\n" +
        "    ]\n" +
        "  }];\n" +
        "  oneof qux {\n" +
        "    option (my_oneof_option) = 7;\n" +
        "    string quux = 8;\n" +
        "  }\n" +
        "}\n" +
        "message SampleRecord2 {\n" +
        "  int32 my_field1 = 1;\n" +
        "  NestedRecord proto_field4 = 5;\n" +
        "  Kind fruit = 8;\n" +
        "\n" +
        "  extensions 100 to 200;\n" +
        "  extensions 300;\n" +
        "\n" +
        "  message NestedRecord {\n" +
        "    reserved 9, 11 to 13;\n" +
        "    reserved \"foo\", \"bar\";\n" +
        "\n" +
        "    int64 nested_filed1 = 4;\n" +
        "  }\n" +
        "  enum Kind {\n" +
        "    APPLE = 6;\n" +
        "    BANANA = 7;\n" +
        "  }\n" +
        "}\n" +
        "\n" +
        "extend SampleRecord2 {\n" +
        "  optional int32 options = 122;\n" +
        "}\n" +
        "\n" +
        "service SearchService {\n" +
        "  rpc Search (SampleRecord2) returns (SampleRecord);\n" +
        "}\n\n";

    ObjectMapper mapper = new ObjectMapper();
    SimpleModule module = new SimpleModule();
    module.addDeserializer(ProtoFileElement.class, new ProtoFileElementDeserializer());
    mapper.registerModule(module);

    ProtobufSchema parsedSchema = new ProtobufSchema(schemaString);
    JsonNode jsonNode = mapper.valueToTree(parsedSchema.rawSchema());
    String serialized = jsonNode.toString();

    try {
      ProtoFileElement result = mapper.readValue(serialized, ProtoFileElement.class);
      ParsedSchema resultParsedSchema = new ProtobufSchema(result, parsedSchema.references(), parsedSchema.dependencies());
      assertEquals(parsedSchema, resultParsedSchema);
    } catch (IOException e) {
      fail("Error deserializing Json to ProtoFileElement.");
    }
  }

  @Test
  public void testGoogleDescriptor() throws Exception {
    ResourceLoader resourceLoader = new ResourceLoader("/");
    // v36 uses EDITION_2026, which needs protobuf-java 4.35 or later
    for (int i = 19; i < 36; i++) {
      ProtoFileElement original = resourceLoader.readObj("com/google/protobuf/descriptor-v" + i + ".proto");
      ProtobufSchema schema = new ProtobufSchema(original, Collections.emptyList(), Collections.emptyMap());
      Descriptor desc = schema.toDescriptor();
      ProtobufSchema schema2 = new ProtobufSchema(desc);
      ProtobufSchema normalizedSchema = schema.normalize();
      ProtobufSchema normalizedSchema2 = schema2.normalize();
      // v24 has an incompatible change of edition string "2023" changing to edition enum EDITION_2023
      if (i != 24) {
        assertEquals(normalizedSchema.canonicalString(), normalizedSchema2.canonicalString());
      }
    }
  }

  private void checkNumber(FormatContext ctx, String in, String out) {
    assertEquals(out, ctx.formatNumber(ctx.parseNumber(in)));
  }

  private static JsonNode jsonTree(String jsonData) {
    try {
      return objectMapper.readTree(jsonData);
    } catch (Exception e) {
      throw new RuntimeException("Failed to parse JSON", e);
    }
  }

  private static String readFile(String fileName) {
    ResourceLoader resourceLoader = new ResourceLoader(
        "/io/confluent/kafka/schemaregistry/protobuf/diff/");
    return resourceLoader.toString(fileName);
  }

  /** Appends a suffix to every string leaf, so a transform walk's reach is observable. */
  private static final FieldTransform SUFFIX_TRANSFORM =
      (ctx, fieldCtx, value) -> value instanceof String ? value + "-suffix" : value;

  private static RuleContext transformContext(ProtobufSchema schema) {
    Rule rule = new Rule("t", null, RuleKind.TRANSFORM, RuleMode.WRITE, "TEST",
        null, null, null, null, null, false);
    return new RuleContext(Collections.emptyMap(), null, null, schema,
        "topic-value", "topic", null, null, null, false,
        RuleMode.WRITE, rule, 0, Collections.singletonList(rule));
  }

  /**
   * A field with explicit presence that is unset has nothing to transform. Writing a
   * transformed default back would materialize it: an absent message would become present,
   * carrying a value the producer never set. The validation walk already skips such fields.
   */
  @Test
  public void testTransformMessageLeavesAbsentFieldsAbsent() throws Exception {
    String schemaString = "syntax = \"proto3\";\n"
        + "package test;\n"
        + "message Outer {\n"
        + "  test.Inner inner = 1;\n"
        + "  string top = 2;\n"
        + "  optional string maybe = 3;\n"
        + "}\n"
        + "message Inner { string s = 1; }\n";
    ProtobufSchema schema = new ProtobufSchema(schemaString);
    Descriptor desc = schema.toDescriptor("test.Outer");
    // Only `top` is set: `inner` is an absent message, `maybe` an unset optional scalar.
    DynamicMessage msg = DynamicMessage.newBuilder(desc)
        .setField(desc.findFieldByName("top"), "hello").build();

    Message result = (Message) schema.transformMessage(
        transformContext(schema), SUFFIX_TRANSFORM, msg);

    Descriptor resultDesc = result.getDescriptorForType();
    assertFalse("the absent message was materialized",
        result.hasField(resultDesc.findFieldByName("inner")));
    assertFalse("the unset optional scalar was materialized",
        result.hasField(resultDesc.findFieldByName("maybe")));
    // The field that is set is still transformed.
    assertEquals("hello-suffix", result.getField(resultDesc.findFieldByName("top")));
  }

  /**
   * With use.latest.version the registered schema and the message's own descriptor can
   * differ. A field the schema does not declare carries no tags, so no transform applies to
   * it - and reading its options off a null descriptor would throw.
   */
  @Test
  public void testTransformMessageSkipsFieldsAbsentFromTheSchema() throws Exception {
    String registered = "syntax = \"proto3\";\n"
        + "package test;\n"
        + "message Outer { string top = 1; }\n";
    String runtime = "syntax = \"proto3\";\n"
        + "package test;\n"
        + "message Outer { string top = 1; string extra = 2; }\n";
    ProtobufSchema schema = new ProtobufSchema(registered);
    Descriptor runtimeDesc = new ProtobufSchema(runtime).toDescriptor("test.Outer");
    DynamicMessage msg = DynamicMessage.newBuilder(runtimeDesc)
        .setField(runtimeDesc.findFieldByName("top"), "hello")
        .setField(runtimeDesc.findFieldByName("extra"), "x").build();

    Message result = (Message) schema.transformMessage(
        transformContext(schema), SUFFIX_TRANSFORM, msg);

    Descriptor resultDesc = result.getDescriptorForType();
    assertEquals("hello-suffix", result.getField(resultDesc.findFieldByName("top")));
    // The field the schema does not know is left as it is, rather than throwing.
    assertEquals("x", result.getField(resultDesc.findFieldByName("extra")));
  }

  /**
   * The fields the transform walk reaches, for comparison with the validation walk: a
   * nested message is descended into with its own descriptor, and every element of a
   * repeated field is visited.
   */
  @Test
  public void testTransformMessageReachesNestedAndRepeatedFields() throws Exception {
    String schemaString = "syntax = \"proto3\";\n"
        + "package test;\n"
        + "message Outer {\n"
        + "  test.Inner inner = 1;\n"
        + "  repeated string tags = 2;\n"
        + "  repeated test.Inner items = 3;\n"
        + "}\n"
        + "message Inner { string s = 1; }\n";
    ProtobufSchema schema = new ProtobufSchema(schemaString);
    Descriptor desc = schema.toDescriptor("test.Outer");
    Descriptor innerDesc = schema.toDescriptor("test.Inner");
    FieldDescriptor innerS = innerDesc.findFieldByName("s");
    DynamicMessage msg = DynamicMessage.newBuilder(desc)
        .setField(desc.findFieldByName("inner"),
            DynamicMessage.newBuilder(innerDesc).setField(innerS, "a").build())
        .addRepeatedField(desc.findFieldByName("tags"), "t1")
        .addRepeatedField(desc.findFieldByName("tags"), "t2")
        .addRepeatedField(desc.findFieldByName("items"),
            DynamicMessage.newBuilder(innerDesc).setField(innerS, "b").build())
        .build();

    Message result = (Message) schema.transformMessage(
        transformContext(schema), SUFFIX_TRANSFORM, msg);

    Descriptor resultDesc = result.getDescriptorForType();
    Message inner = (Message) result.getField(resultDesc.findFieldByName("inner"));
    assertEquals("a-suffix",
        inner.getField(inner.getDescriptorForType().findFieldByName("s")));
    assertEquals(Arrays.asList("t1-suffix", "t2-suffix"),
        result.getField(resultDesc.findFieldByName("tags")));
    Message item = (Message) result.getRepeatedField(
        resultDesc.findFieldByName("items"), 0);
    assertEquals("b-suffix",
        item.getField(item.getDescriptorForType().findFieldByName("s")));
  }

  /**
   * A map field arrives as a list of entry messages, so the transform walk reaches the
   * entry's key as well as its value. A key is part of the map's identity rather than a
   * value to transform - rewriting it moves the entry - and the validation walk never
   * evaluates anything on a key either.
   */
  @Test
  public void testTransformMessageLeavesMapKeysAlone() throws Exception {
    String schemaString = "syntax = \"proto3\";\n"
        + "package test;\n"
        + "message Outer {\n"
        + "  map<string, string> labels = 1;\n"
        + "  map<string, test.Item> items = 2;\n"
        + "}\n"
        + "message Item { string v = 1; }\n";
    ProtobufSchema schema = new ProtobufSchema(schemaString);
    Descriptor desc = schema.toDescriptor("test.Outer");
    Descriptor itemDesc = schema.toDescriptor("test.Item");
    FieldDescriptor labels = desc.findFieldByName("labels");
    FieldDescriptor items = desc.findFieldByName("items");
    Descriptor labelEntry = labels.getMessageType();
    Descriptor itemEntry = items.getMessageType();
    DynamicMessage msg = DynamicMessage.newBuilder(desc)
        .addRepeatedField(labels, DynamicMessage.newBuilder(labelEntry)
            .setField(labelEntry.findFieldByName("key"), "k1")
            .setField(labelEntry.findFieldByName("value"), "v1").build())
        .addRepeatedField(items, DynamicMessage.newBuilder(itemEntry)
            .setField(itemEntry.findFieldByName("key"), "a")
            .setField(itemEntry.findFieldByName("value"),
                DynamicMessage.newBuilder(itemDesc)
                    .setField(itemDesc.findFieldByName("v"), "x").build()).build())
        .build();

    Message result = (Message) schema.transformMessage(
        transformContext(schema), SUFFIX_TRANSFORM, msg);

    Descriptor resultDesc = result.getDescriptorForType();
    Message labelEntryResult = (Message) result.getRepeatedField(
        resultDesc.findFieldByName("labels"), 0);
    Descriptor labelEntryDesc = labelEntryResult.getDescriptorForType();
    assertEquals("k1", labelEntryResult.getField(labelEntryDesc.findFieldByName("key")));
    assertEquals("v1-suffix",
        labelEntryResult.getField(labelEntryDesc.findFieldByName("value")));

    Message itemEntryResult = (Message) result.getRepeatedField(
        resultDesc.findFieldByName("items"), 0);
    Descriptor itemEntryDesc = itemEntryResult.getDescriptorForType();
    assertEquals("a", itemEntryResult.getField(itemEntryDesc.findFieldByName("key")));
    Message item = (Message) itemEntryResult.getField(itemEntryDesc.findFieldByName("value"));
    assertEquals("x-suffix",
        item.getField(item.getDescriptorForType().findFieldByName("v")));
  }

  /** Records the field context of every leaf the walk hands over, and suffixes strings. */
  private static class RecordingTransform implements FieldTransform {
    private final List<String> visited = new ArrayList<>();

    @Override
    public Object transform(RuleContext ctx, FieldContext fieldCtx, Object fieldValue) {
      visited.add(fieldCtx.getName() + "|" + fieldCtx.getFullName());
      return fieldValue instanceof String ? fieldValue + "-suffix" : fieldValue;
    }
  }

  /**
   * Protobuf identifies a field by its number, and renaming a field at the same number is a
   * compatible change, so with use.latest.version the registered schema's name for a field
   * can differ from the message's. Resolving the schema-side field by name would find
   * nothing and silently skip the field's rules - including CSFLE and redaction - leaving a
   * tagged field untouched. The names reported to the rule come from the registered schema,
   * which is what the rule was written against.
   */
  @Test
  public void testTransformMessageResolvesRenamedFieldsByNumber() throws Exception {
    String registered = "syntax = \"proto3\";\n"
        + "package test;\n"
        + "import \"confluent/meta.proto\";\n"
        + "message Outer {\n"
        + "  string renamed = 1 [(confluent.field_meta).tags = \"PII\"];\n"
        + "}\n";
    String runtime = "syntax = \"proto3\";\n"
        + "package test;\n"
        + "message Outer { string original = 1; }\n";
    ProtobufSchema schema = new ProtobufSchema(registered);
    Descriptor runtimeDesc = new ProtobufSchema(runtime).toDescriptor("test.Outer");
    DynamicMessage msg = DynamicMessage.newBuilder(runtimeDesc)
        .setField(runtimeDesc.findFieldByName("original"), "hello").build();

    // The rule only applies to fields tagged PII, so it fires only if the tag was found on
    // the registered field.
    Rule rule = new Rule("t", null, RuleKind.TRANSFORM, RuleMode.WRITE, "TEST",
        Collections.singleton("PII"), null, null, null, null, false);
    RuleContext ctx = new RuleContext(Collections.emptyMap(), null, null, schema,
        "topic-value", "topic", null, null, null, false,
        RuleMode.WRITE, rule, 0, Collections.singletonList(rule));
    RecordingTransform recorder = new RecordingTransform();

    Message result = (Message) schema.transformMessage(ctx, recorder, msg);

    Descriptor resultDesc = result.getDescriptorForType();
    assertEquals("hello-suffix", result.getField(resultDesc.findFieldByName("original")));
    // The name reported is the registered schema's, not the message's.
    assertEquals(Collections.singletonList("renamed|test.Outer.renamed"), recorder.visited);
  }

  /**
   * The validation walk resolves the schema-side field the same way, so a rule declared on a
   * renamed field still fires - and reports the violation under the registered schema's name.
   */
  @Test
  public void testValidateMessageResolvesRenamedFieldsByNumber() {
    String registered = "syntax = \"proto3\";\n"
        + "package test;\n"
        + "import \"confluent/meta.proto\";\n"
        + "message Outer {\n"
        + "  string renamed = 1 [(confluent.field_meta) = {\n"
        + "    rules: [{name: \"r\", expr: \"true\"}]\n"
        + "  }];\n"
        + "}\n";
    String runtime = "syntax = \"proto3\";\n"
        + "package test;\n"
        + "message Outer { string original = 1; }\n";
    ProtobufSchema schema = new ProtobufSchema(registered);
    Descriptor runtimeDesc = new ProtobufSchema(runtime).toDescriptor("test.Outer");
    DynamicMessage msg = DynamicMessage.newBuilder(runtimeDesc)
        .setField(runtimeDesc.findFieldByName("original"), "hello").build();

    List<ValidationRuleError> errors =
        schema.validateMessage((rule, sch, value) -> Boolean.FALSE, msg);

    assertEquals(1, errors.size());
    assertEquals("r", errors.get(0).getRule().getName());
    assertEquals("renamed", errors.get(0).getFieldPath());
  }

  /**
   * A re-export-only schema (no local messages or enums, just an
   * {@code import public}) should expose the publicly-imported type as its
   * canonical name. Without the fall-through, {@link ProtobufSchema#name()}
   * throws "Protobuf schema definition contains no type definitions".
   */
  @Test
  public void testNameFallsThroughToPublicImport() {
    String leafProto = "syntax = \"proto3\";\n"
        + "package com;\n"
        + "message Foo {\n"
        + "  string id = 1;\n"
        + "}\n";
    String reExportProto = "syntax = \"proto3\";\n"
        + "package com;\n"
        + "import public \"leaf.proto\";\n";

    Map<String, String> resolved = new HashMap<>();
    resolved.put("leaf.proto", leafProto);
    ProtobufSchema reExport = new ProtobufSchema(
        reExportProto,
        Collections.singletonList(new SchemaReference("leaf.proto", "leaf-subject", 1)),
        resolved,
        1,
        null);

    // name() must resolve through the public import to com.Foo.
    assertEquals("com.Foo", reExport.name());

    // canonicalString() preserves the `import public` form (re-emitted by the
    // existing publicDependency-aware rendering — verifying it isn't broken).
    assertTrue("expected `import public` in canonical form, got: "
            + reExport.canonicalString(),
        reExport.canonicalString().contains("import public \"leaf.proto\""));

    // toDescriptor() should resolve through the public dep and return the
    // imported type's Descriptor.
    Descriptor desc = reExport.toDescriptor();
    assertNotNull("expected a Descriptor for the publicly-imported type", desc);
    assertEquals("Foo", desc.getName());
    assertEquals("com.Foo", desc.getFullName());
  }

  /**
   * Index round-trip for an empty public-import file: encoding a leaf type's
   * fully-qualified name to {@link MessageIndexes} and back must produce the
   * same name. With two messages in the leaf, a non-zero index ({@code Bar}
   * at position 1) verifies the wrapper delegates to the leaf's index space
   * rather than collapsing everything to {@code [0]}.
   */
  @Test
  public void testIndexesRoundTripThroughPublicImport() {
    String leafProto = "syntax = \"proto3\";\n"
        + "package com;\n"
        + "message Foo {\n"
        + "  string id = 1;\n"
        + "}\n"
        + "message Bar {\n"
        + "  int32 n = 1;\n"
        + "}\n";
    String topProto = "syntax = \"proto3\";\n"
        + "package com;\n"
        + "import public \"leaf.proto\";\n";

    Map<String, String> resolved = new HashMap<>();
    resolved.put("leaf.proto", leafProto);
    ProtobufSchema top = new ProtobufSchema(
        topProto,
        Collections.singletonList(new SchemaReference("leaf.proto", "leaf-subject", 1)),
        resolved,
        1,
        null);

    MessageIndexes fooIdx = top.toMessageIndexes("com.Foo");
    assertEquals(Collections.singletonList(0), fooIdx.indexes());
    assertEquals("com.Foo", top.toMessageName(fooIdx));

    MessageIndexes barIdx = top.toMessageIndexes("com.Bar");
    assertEquals(Collections.singletonList(1), barIdx.indexes());
    assertEquals("com.Bar", top.toMessageName(barIdx));
  }

  /**
   * {@link ProtobufSchema#hasTopLevelField} for an empty public-import wrapper
   * must report fields from the publicly-imported file, not from the wrapper's
   * (empty) local types.
   */
  @Test
  public void testHasTopLevelFieldThroughPublicImport() {
    String leafProto = "syntax = \"proto3\";\n"
        + "package com;\n"
        + "message Foo {\n"
        + "  string id = 1;\n"
        + "}\n";
    String topProto = "syntax = \"proto3\";\n"
        + "package com;\n"
        + "import public \"leaf.proto\";\n";

    Map<String, String> resolved = new HashMap<>();
    resolved.put("leaf.proto", leafProto);
    ProtobufSchema top = new ProtobufSchema(
        topProto,
        Collections.singletonList(new SchemaReference("leaf.proto", "leaf-subject", 1)),
        resolved,
        1,
        null);

    assertTrue(top.hasTopLevelField("id"));
    assertFalse(top.hasTopLevelField("nonexistent"));
  }

  /**
   * {@link ProtobufSchema#fullName} for an empty public-import wrapper returns
   * the wrapper file's own generated class name (e.g.,
   * {@code com.LeafWrapper}), not the imported type's class. This matches
   * what {@code protoc} generates for an empty {@code import public} file —
   * a real Java class with a {@code getDescriptor()} returning the
   * {@link FileDescriptor}. {@code toSpecificDescriptor} can then load that
   * class and return the file descriptor.
   */
  @Test
  public void testFullNameOfEmptyPublicImportWrapper() {
    String leafProto = "syntax = \"proto3\";\n"
        + "package com;\n"
        + "message Foo {\n"
        + "  string id = 1;\n"
        + "}\n";
    String topProto = "syntax = \"proto3\";\n"
        + "package com;\n"
        + "import public \"leaf.proto\";\n";

    Map<String, String> resolved = new HashMap<>();
    resolved.put("leaf.proto", leafProto);
    ProtobufSchema top = new ProtobufSchema(
        topProto,
        Collections.singletonList(new SchemaReference("leaf.proto", "leaf-subject", 1)),
        resolved,
        1,
        null);

    // Without a path, the class is the root's, and the imported file has no
    // java_outer_classname or java_multiple_files to derive it from.
    assertNull(top.fullName());
    // With an originalPath, fullName derives the outer class name from the
    // file name — for an empty wrapper that's the file-level class protoc
    // generates (e.g. "Wrapper" → "com.Wrapper").
    assertEquals("com.Wrapper", top.fullName("Wrapper.proto"));
  }

  /**
   * Empty public-import wrapper around a well-known proto (e.g.,
   * {@code google/protobuf/timestamp.proto}) must be detected as a wrapper.
   * Well-known types live in {@code KNOWN_DEPENDENCIES}, not user-provided
   * {@code dependencies}, so wrapper resolution must consult the same
   * dep map that descriptor resolution uses.
   */
  @Test
  public void testPublicImportOfWellKnownType() {
    String topProto = "syntax = \"proto3\";\n"
        + "package com;\n"
        + "import public \"google/protobuf/timestamp.proto\";\n";

    ProtobufSchema top = new ProtobufSchema(
        topProto,
        Collections.emptyList(),
        Collections.emptyMap(),
        1,
        null);

    // name() should resolve through to the well-known Timestamp type.
    assertEquals("google.protobuf.Timestamp", top.name());
    // hasTopLevelField sees Timestamp's fields (seconds, nanos).
    assertTrue(top.hasTopLevelField("seconds"));
    assertTrue(top.hasTopLevelField("nanos"));
  }

  /**
   * A schema with both its own local types AND an {@code import public} is
   * NOT a public-import wrapper — its local types take precedence. The
   * delegating methods ({@link ProtobufSchema#name},
   * {@link ProtobufSchema#toMessageIndexes}, {@link ProtobufSchema#hasTopLevelField})
   * must read the wrapper's local types, not the imported file's.
   */
  @Test
  public void testLocalTypesWinOverPublicImport() {
    String leafProto = "syntax = \"proto3\";\n"
        + "package com;\n"
        + "message Imported {\n"
        + "  string id = 1;\n"
        + "}\n";
    String topProto = "syntax = \"proto3\";\n"
        + "package com;\n"
        + "import public \"leaf.proto\";\n"
        + "message Local {\n"
        + "  int32 n = 1;\n"
        + "}\n";

    Map<String, String> resolved = new HashMap<>();
    resolved.put("leaf.proto", leafProto);
    ProtobufSchema top = new ProtobufSchema(
        topProto,
        Collections.singletonList(new SchemaReference("leaf.proto", "leaf-subject", 1)),
        resolved,
        1,
        null);

    // name() must return the LOCAL type, not the imported one.
    assertEquals("com.Local", top.name());
    // hasTopLevelField must see the local type's fields, not the imported one's.
    assertTrue(top.hasTopLevelField("n"));
    assertFalse(top.hasTopLevelField("id"));
    // toMessageIndexes must encode the local type at index 0.
    MessageIndexes localIdx = top.toMessageIndexes("com.Local");
    assertEquals(Collections.singletonList(0), localIdx.indexes());
    assertEquals("com.Local", top.toMessageName(localIdx));
  }

  private static String rootParamWrapper(String publicImport, String otherImport, String root) {
    return "syntax = \"proto3\";\n"
        + "import \"confluent/meta.proto\";\n"
        + (otherImport != null ? "import \"" + otherImport + "\";\n" : "")
        + "import public \"" + publicImport + "\";\n"
        + "option (confluent.file_meta) = { params: [ { key: \"logical.root\", value: \"" + root
        + "\" } ] };\n";
  }

  @Test
  public void testRootParamPicksTheRootOfAPublicImportWrapper() {
    ProtobufSchema schema = new ProtobufSchema(
        rootParamWrapper("google/protobuf/wrappers.proto", null, "google.protobuf.Int64Value"));
    assertEquals("google.protobuf.Int64Value", schema.name());
    assertEquals("google.protobuf.Int64Value", schema.toDescriptor().getFullName());
    MessageIndexes indexes = schema.toMessageIndexes(schema.name());
    assertEquals(Collections.singletonList(2), indexes.indexes());
    assertEquals("google.protobuf.Int64Value", schema.toMessageName(indexes));
    // Normalizing keeps the param and the meta import
    ProtobufSchema normalized = new ProtobufSchema(schema.normalize().canonicalString());
    assertEquals("google.protobuf.Int64Value", normalized.name());
    schema.validate(false);
  }

  // A generated class's schema finds a primitive or external DDL root stored as a public-import
  // wrapper of its file, comparing the files that file imports by their text.
  @Test
  public void testNativeFileLooksUpItsPublicImportWrapper() throws Exception {
    MockSchemaRegistryClient client = new MockSchemaRegistryClient(
        Collections.singletonList(new ProtobufSchemaProvider()));
    int bigint = client.register("bigint", new ProtobufSchema(
        rootParamWrapper("google/protobuf/wrappers.proto", null, "google.protobuf.Int64Value")));
    ProtobufSchema generated = new ProtobufSchema(Int64Value.getDescriptor());
    assertEquals(bigint, client.getId("bigint", generated));
    // Normalized, the lookup still finds it
    assertEquals(bigint, client.getId("bigint", generated, true));
    // Registered, it is the wrapper's version, which is left as it was and answers for it
    RegisterSchemaResponse response =
        client.registerWithResponse("bigint", generated, false, false);
    assertEquals(bigint, response.getId());
    assertEquals(Collections.singletonList(1), client.getAllVersions("bigint"));
    assertEquals(1, client.getVersion("bigint", generated));
    ProtobufSchema stored = (ProtobufSchema) client.getSchemaBySubjectAndId("bigint", bigint);
    assertEquals("google.protobuf.Int64Value", stored.name());
    assertEquals(stored.canonicalString(), response.getSchema());
    assertEquals(stored, client.getSchemaByGuid(response.getGuid(), null));

    String other = "syntax = \"proto3\";\npackage com;\nmessage Other {\n  int32 n = 1;\n}\n";
    String leaf = "syntax = \"proto3\";\npackage com;\nimport \"other.proto\";\n"
        + "message Foo {\n  string id = 1;\n}\nmessage Bar {\n  com.Other o = 1;\n}\n";
    List<SchemaReference> otherRef =
        Collections.singletonList(new SchemaReference("other.proto", "other", 1));
    Map<String, String> resolved = Collections.singletonMap("other.proto", other);
    client.register("other", new ProtobufSchema(other));
    client.register("leaf", new ProtobufSchema(leaf, otherRef, resolved, null, null));
    // Resolved as the registry resolves references, transitively
    Map<String, String> wrapperResolved = new HashMap<>(resolved);
    wrapperResolved.put("com.Bar", leaf);
    int external = client.register("external", new ProtobufSchema(
        rootParamWrapper("com.Bar", null, "com.Bar"),
        Collections.singletonList(new SchemaReference("com.Bar", "leaf", 1)),
        wrapperResolved, null, null));
    assertEquals(external, client.getId("external",
        new ProtobufSchema(leaf, otherRef, resolved, null, null)));

    // Other text, or an import of other text, finds nothing
    assertNotFound(client, "external", new ProtobufSchema(
        leaf.replace("string id", "bytes id"), otherRef, resolved, null, null));
    String other2 = other.replace("int32 n", "int64 n");
    client.register("other2", new ProtobufSchema(other2));
    assertNotFound(client, "external", new ProtobufSchema(leaf,
        Collections.singletonList(new SchemaReference("other.proto", "other2", 1)),
        Collections.singletonMap("other.proto", other2), null, null));
    // The wrapper does not find a version holding the file
    assertNotFound(client, "leaf", new ProtobufSchema(
        rootParamWrapper("com.Bar", null, "com.Bar"),
        Collections.singletonList(new SchemaReference("com.Bar", "leaf", 1)),
        wrapperResolved, null, null));
  }

  // As in the registry, a native file finds the newest wrapper of its file, and a permanently
  // deleted wrapper is not found again.
  @Test
  public void testNativeFileFindsTheNewestLiveWrapper() throws Exception {
    MockSchemaRegistryClient client = new MockSchemaRegistryClient(
        Collections.singletonList(new ProtobufSchemaProvider()));
    String wrappers = "google/protobuf/wrappers.proto";
    client.register("number",
        new ProtobufSchema(rootParamWrapper(wrappers, null, "google.protobuf.Int64Value")));
    int newest = client.register("number", new ProtobufSchema(
        "syntax = \"proto3\";\nimport public \"" + wrappers + "\";\n"));
    ProtobufSchema generated = new ProtobufSchema(Int64Value.getDescriptor());
    assertEquals(newest, client.getId("number", generated));
    assertEquals(newest, client.register("number", generated));
    assertEquals(Arrays.asList(1, 2), client.getAllVersions("number"));

    client.register("bigint",
        new ProtobufSchema(rootParamWrapper(wrappers, null, "google.protobuf.Int64Value")));
    client.register("bigint", generated);
    client.deleteSchemaVersion("bigint", "1", true);
    int again = client.register("bigint", generated);
    assertFalse(client.getAllVersions("bigint").isEmpty());
    assertEquals(again, client.getId("bigint", generated));
  }

  // As in the registry, a deleted wrapper is not found by its native file, which registered is
  // a version of its own.
  @Test
  public void testNativeFileDoesNotFindADeletedWrapper() throws Exception {
    MockSchemaRegistryClient client = new MockSchemaRegistryClient(
        Collections.singletonList(new ProtobufSchemaProvider()));
    client.register("bigint", new ProtobufSchema(
        rootParamWrapper("google/protobuf/wrappers.proto", null, "google.protobuf.Int64Value")));
    client.deleteSchemaVersion("bigint", "1");
    ProtobufSchema generated = new ProtobufSchema(Int64Value.getDescriptor());
    assertNotFound(client, "bigint", generated);
    RegisterSchemaResponse response =
        client.registerWithResponse("bigint", generated, false, false);
    assertEquals(generated.canonicalString(), response.getSchema());
    assertEquals(1, client.getAllVersions("bigint").size());
  }

  // As in the registry, a lookup by the schema in any form comes before one with the latest
  // version's metadata, so the version found is the one whose id is found.
  @Test
  public void testVersionOfANativeFileIsTheOneItsIdIsFoundAt() throws Exception {
    MockSchemaRegistryClient client = new MockSchemaRegistryClient(
        Collections.singletonList(new ProtobufSchemaProvider()));
    int wrapper = client.register("bigint", new ProtobufSchema(
        rootParamWrapper("google/protobuf/wrappers.proto", null, "google.protobuf.Int64Value")));
    ProtobufSchema generated = new ProtobufSchema(Int64Value.getDescriptor());
    client.register("bigint", generated.copy(
        new Metadata(null, Collections.singletonMap("owner", "x"), null), null));
    assertEquals(Arrays.asList(1, 2), client.getAllVersions("bigint"));
    assertEquals(wrapper, client.getId("bigint", generated));
    assertEquals(1, client.getVersion("bigint", generated));
  }

  // A version given on registration is a version of its own, as in an import.
  @Test
  public void testRegisteringAGivenVersionAddsIt() throws Exception {
    MockSchemaRegistryClient client = new MockSchemaRegistryClient(
        Collections.singletonList(new ProtobufSchemaProvider()));
    ProtobufSchema schema = new ProtobufSchema(
        "syntax = \"proto3\";\nmessage M {\n  int32 n = 1;\n}\n");
    int id = client.register("explicit", schema);
    assertEquals(id, client.register("explicit", schema.copy(2), 2, id));
    assertEquals(Arrays.asList(1, 2), client.getAllVersions("explicit"));

    // Another form that looks up a version is a schema of its own, which leaves that one as it was
    ProtobufSchema wrapper = new ProtobufSchema(
        rootParamWrapper("google/protobuf/wrappers.proto", null, "google.protobuf.Int64Value"));
    int wrapperId = client.register("bigint", wrapper);
    ProtobufSchema generated = new ProtobufSchema(Int64Value.getDescriptor());
    assertFalse(wrapperId == client.register("bigint", generated.copy(2), 2, -1));
    assertEquals(Arrays.asList(1, 2), client.getAllVersions("bigint"));
    assertEquals(wrapper.canonicalString(),
        client.getSchemaBySubjectAndId("bigint", wrapperId).canonicalString());
    assertEquals(wrapper.canonicalString(), client.getSchemaById(wrapperId).canonicalString());
  }

  // A normalized lookup drops a map entry message, which moves a later message's indexes; it does
  // not find a wrapper of a raw file holding one, whose indexes a reader resolves.
  @Test
  public void testNormalizedLookupSkipsAWrapperOfAFileWithMapEntries() throws Exception {
    MockSchemaRegistryClient client = new MockSchemaRegistryClient(
        Collections.singletonList(new ProtobufSchemaProvider()));
    String leaf = "syntax = \"proto3\";\npackage com;\n"
        + "message Parent {\n  repeated ItemsEntry items = 1;\n"
        + "  message ItemsEntry {\n    option map_entry = true;\n"
        + "    string key = 1;\n    string value = 2;\n  }\n"
        + "  message Child {\n    int32 n = 1;\n  }\n}\n";
    ProtobufSchema generated = new ProtobufSchema(leaf);
    assertFalse(generated.toMessageIndexes("com.Parent.Child", false)
        .equals(generated.toMessageIndexes("com.Parent.Child", true)));
    client.register("leaf", generated);
    int id = client.register("child", new ProtobufSchema(
        rootParamWrapper("leaf.proto", null, "com.Parent.Child"),
        Collections.singletonList(new SchemaReference("leaf.proto", "leaf", 1)),
        Collections.singletonMap("leaf.proto", leaf), null, null));
    assertEquals(id, client.getId("child", generated));
    RestClientException e = assertThrows(RestClientException.class,
        () -> client.getId("child", generated, true));
    assertEquals(404, e.getStatus());
  }

  // A wrapper registered in two subjects carrying different versions is live in each.
  @Test
  public void testNativeFileFindsAWrapperRegisteredInAnotherSubjectToo() throws Exception {
    MockSchemaRegistryClient client = new MockSchemaRegistryClient(
        Collections.singletonList(new ProtobufSchemaProvider()));
    ProtobufSchema wrapper = new ProtobufSchema(
        rootParamWrapper("google/protobuf/wrappers.proto", null, "google.protobuf.Int64Value"));
    int a = client.register("a", wrapper.copy(1));
    int b = client.register("b", wrapper.copy(2));
    ProtobufSchema generated = new ProtobufSchema(Int64Value.getDescriptor());
    assertEquals(a, client.getId("a", generated));
    assertEquals(b, client.getId("b", generated));
  }

  // As a version holding a file is found by any of its messages, the wrapper is found by another
  // message of its file than its root; the payload's message indexes pick the type read.
  @Test
  public void testAnotherMessageOfTheFileFindsTheWrapper() throws Exception {
    MockSchemaRegistryClient client = new MockSchemaRegistryClient(
        Collections.singletonList(new ProtobufSchemaProvider()));
    int bigint = client.register("bigint", new ProtobufSchema(
        rootParamWrapper("google/protobuf/wrappers.proto", null, "google.protobuf.Int64Value")));
    assertEquals(bigint, client.getId("bigint", new ProtobufSchema(Int32Value.getDescriptor())));
    int file = client.register("native", new ProtobufSchema(Int64Value.getDescriptor()));
    assertEquals(file, client.getId("native", new ProtobufSchema(Int32Value.getDescriptor())));
  }

  // As in the registry, a version of the native file's own content comes before a newer wrapper
  // of it, in lookups and in the ids the metadata reads give.
  @Test
  public void testNativeFileFindsItsOwnVersionBeforeAWrapper() throws Exception {
    MockSchemaRegistryClient client = new MockSchemaRegistryClient(
        Collections.singletonList(new ProtobufSchemaProvider()));
    ProtobufSchema generated = new ProtobufSchema(Int64Value.getDescriptor());
    int own = client.register("bigint", generated.copy(1));
    int wrapper = client.register("bigint", new ProtobufSchema(
        rootParamWrapper("google/protobuf/wrappers.proto", null, "google.protobuf.Int64Value")));
    assertFalse(own == wrapper);
    assertEquals(own, client.getId("bigint", generated));
    assertEquals(1, client.getVersion("bigint", generated));
    assertEquals(own, (int) client.getSchemaMetadata("bigint", 1).getId());
    assertEquals(own, (int) client.getByVersion("bigint", 1, false).getId());
    assertEquals(wrapper, (int) client.getSchemaMetadata("bigint", 2).getId());
  }

  // An import of a built-in file compares by its text, a dependency of its name before the built-in.
  @Test
  public void testNativeFileComparesBuiltInImportsByText() throws Exception {
    MockSchemaRegistryClient client = new MockSchemaRegistryClient(
        Collections.singletonList(new ProtobufSchemaProvider()));
    String leaf = "syntax = \"proto3\";\npackage com;\n"
        + "import \"google/protobuf/timestamp.proto\";\n"
        + "message Event {\n  google.protobuf.Timestamp at = 1;\n}\n";
    // Made from a descriptor, as a generated class's schema is, with the built-in among its
    // dependencies
    ProtobufSchema generated = new ProtobufSchema(new ProtobufSchema(leaf).toDescriptor());
    assertTrue(generated.dependencies().containsKey("google/protobuf/timestamp.proto"));
    client.register("leaf", generated);
    int id = client.register("event", new ProtobufSchema(
        rootParamWrapper("leaf.proto", null, "com.Event"),
        Collections.singletonList(new SchemaReference("leaf.proto", "leaf", 1)),
        Collections.singletonMap("leaf.proto", generated.canonicalString()), null, null));
    assertEquals(id, client.getId("event", generated));

    String custom = "syntax = \"proto3\";\npackage google.protobuf;\n"
        + "message Timestamp {\n  string at = 1;\n}\n";
    Map<String, String> resolved = new HashMap<>();
    resolved.put("leaf.proto", leaf);
    resolved.put("google/protobuf/timestamp.proto", custom);
    client.register("custom", new ProtobufSchema(
        rootParamWrapper("leaf.proto", null, "com.Event"),
        Arrays.asList(new SchemaReference("leaf.proto", "leaf", 1),
            new SchemaReference("google/protobuf/timestamp.proto", "ts", 1)),
        resolved, null, null));
    assertNotFound(client, "custom", new ProtobufSchema(leaf));
  }

  private static void assertNotFound(
      MockSchemaRegistryClient client, String subject, ProtobufSchema schema) {
    RestClientException e = assertThrows(RestClientException.class,
        () -> client.getId(subject, schema));
    assertEquals(404, e.getStatus());
  }

  @Test
  public void testRootParamCanNameANestedMessage() {
    String leafProto = "syntax = \"proto3\";\n"
        + "package com;\n"
        + "message Outer {\n"
        + "  message Inner {\n"
        + "    string id = 1;\n"
        + "  }\n"
        + "  Inner inner = 1;\n"
        + "}\n"
        + "enum Kind { KIND_UNSPECIFIED = 0; }\n";
    ProtobufSchema schema = leafWrapper(leafProto, "com.Outer.Inner");
    assertEquals("com.Outer.Inner", schema.name());
    assertEquals("com.Outer.Inner", schema.toDescriptor().getFullName());
    // An enum can't be a root
    assertThrows(IllegalArgumentException.class,
        () -> leafWrapper(leafProto, "com.Kind").validate(false));
  }

  // derive.type asks without a path, and gets the root's class from the imported file.
  @Test
  public void testFullNameOfAPublicImportWrapperIsItsRoot() {
    assertEquals("com.google.protobuf.Int64Value", new ProtobufSchema(rootParamWrapper(
        "google/protobuf/wrappers.proto", null, "google.protobuf.Int64Value")).fullName());
    assertEquals("com.google.protobuf.DoubleValue", new ProtobufSchema(
        "syntax = \"proto3\";\nimport public \"google/protobuf/wrappers.proto\";\n").fullName());
    String leafProto = "syntax = \"proto3\";\n"
        + "package com;\n"
        + "option java_package = \"com.acme\";\n"
        + "option java_outer_classname = \"Leaf\";\n"
        + "message Outer {\n"
        + "  message Inner {\n"
        + "    string id = 1;\n"
        + "  }\n"
        + "}\n";
    ProtobufSchema schema = leafWrapper(leafProto, "com.Outer.Inner");
    assertEquals("com.acme.Leaf$Outer$Inner", schema.fullName());
    // A path still names the wrapper file's own class
    assertTrue(schema.fullName("Wrapper.proto").endsWith(".Wrapper"));
  }

  private static ProtobufSchema leafWrapper(String leafProto, String root) {
    return new ProtobufSchema(
        rootParamWrapper("leaf.proto", null, root),
        Collections.singletonList(new SchemaReference("leaf.proto", "leaf-subject", 1)),
        Collections.singletonMap("leaf.proto", leafProto), null, null);
  }

  @Test
  public void testRootParamNamingNoMessageIsRejected() {
    for (String root : Arrays.asList("google.protobuf.Missing", "Int64Value")) {
      ProtobufSchema schema = new ProtobufSchema(
          rootParamWrapper("google/protobuf/wrappers.proto", null, root));
      assertThrows(root, IllegalArgumentException.class, () -> schema.validate(false));
    }
  }

  private static String rootedFile(String root) {
    return "syntax = \"proto3\";\npackage p;\n"
        + "import \"confluent/meta.proto\";\n"
        + "option (confluent.file_meta) = { params: [ { key: \"logical.root\", value: \"" + root
        + "\" } ] };\n"
        + "message A { int32 a = 1; message Inner { int32 i = 1; } }\n"
        + "message B { int32 b = 1; }\n";
  }

  @Test
  public void testRootParamPicksTheRootOfAFileOfSeveralMessages() {
    ProtobufSchema local = new ProtobufSchema(rootedFile("p.B"));
    local.validate(false);
    assertEquals("p.B", local.name());
    assertEquals("p.B", local.toDescriptor().getFullName());
    assertEquals("p.B", local.rootParam());
    assertFalse(local.readsAsSeveralMessages());
    // Without the param, its records may carry either message, whatever name the schema is given
    ProtobufSchema unrooted = new ProtobufSchema("syntax = \"proto3\";\npackage p;\n"
        + "message A { int32 a = 1; }\nmessage B { int32 b = 1; }\n");
    assertNull(unrooted.rootParam());
    assertTrue(unrooted.readsAsSeveralMessages());
    assertTrue(unrooted.copy("p.B").readsAsSeveralMessages());
    assertEquals("p.B", unrooted.copy("p.B").name());
    // A name still picks the message the schema denotes, over the param
    assertEquals("p.A", local.copy("p.A").name());
  }

  @Test
  public void testRootParamOfAFileMustNameOneOfItsTopLevelMessages() {
    for (String root : Arrays.asList("p.A.Inner", "p.Missing", "B")) {
      ProtobufSchema schema = new ProtobufSchema(rootedFile(root));
      assertThrows(root, IllegalArgumentException.class, () -> schema.validate(false));
      // A name given to the schema doesn't excuse its file's param
      assertThrows(root, IllegalArgumentException.class,
          () -> schema.copy("p.A").validate(false));
    }
  }

  @Test
  public void testRootParamOutsideAResolvableWrapperNamesNothing() {
    // A private import other than the meta import means no wrapper, so no types at all
    ProtobufSchema notWrapper = new ProtobufSchema(rootParamWrapper(
        "google/protobuf/wrappers.proto", "google/protobuf/timestamp.proto",
        "google.protobuf.Int64Value"));
    assertThrows(IllegalArgumentException.class, notWrapper::name);
  }

  /**
   * A message-level rule binds {@code this} to the message and its CEL environment is built
   * from the registered schema, so the message it evaluates has to be in the schema's terms
   * too. Otherwise a rule written against a renamed field reads a missing field and rejects a
   * valid message.
   */
  @Test
  public void testValidateMessageEvaluatesMessageRulesInSchemaTerms() {
    String registered = "syntax = \"proto3\";\n"
        + "package test;\n"
        + "import \"confluent/meta.proto\";\n"
        + "message Outer {\n"
        + "  option (confluent.message_meta) = {\n"
        + "    rules: [{name: \"m\", expr: \"this.renamed == 'hello'\"}]\n"
        + "  };\n"
        + "  string renamed = 1;\n"
        + "}\n";
    String runtime = "syntax = \"proto3\";\n"
        + "package test;\n"
        + "message Outer { string original = 1; }\n";
    ProtobufSchema schema = new ProtobufSchema(registered);
    Descriptor runtimeDesc = new ProtobufSchema(runtime).toDescriptor("test.Outer");
    DynamicMessage msg = DynamicMessage.newBuilder(runtimeDesc)
        .setField(runtimeDesc.findFieldByName("original"), "hello").build();

    // Stands in for a CEL environment built from the registered schema: the rule can only
    // read the value if the message it is handed is in the schema's terms.
    ValidationRuleExecutor executor = (rule, sch, value) -> {
      Message evaluated = (Message) value;
      FieldDescriptor fd = evaluated.getDescriptorForType().findFieldByName("renamed");
      return fd != null && "hello".equals(evaluated.getField(fd));
    };

    List<ValidationRuleError> errors = schema.validateMessage(executor, msg);

    assertEquals("the rule was evaluated against the wrong names: " + errors,
        Collections.emptyList(), errors);
  }

  // 40 layers of two files, each importing both files of the layer below: 80 files, but
  // 2^41 import paths, so this finishes only if a shared import is converted once.
  @Test(timeout = 60000)
  public void testSharedImportsConvertedOncePerFile() throws Exception {
    List<FileDescriptor> files = layeredFiles("shared", 40, 2);
    FileDescriptor root = fileImporting("shared/root.proto", "shared.root", files.subList(78, 80));

    ProtobufSchema schema = new ProtobufSchema(root.getMessageTypes().get(0));

    assertEquals(80, schema.dependencies().size());
    for (FileDescriptor file : files) {
      assertEquals(new ProtobufSchema(file).rawSchema(),
          schema.dependencies().get(file.getName()));
    }
    assertEquals(new ProtobufSchema(root).rawSchema(), schema.rawSchema());
  }

  // Schemas of two types that share an import hold the one converted file, and schemas over
  // the same file share its canonical string, so it is formatted once.
  @Test
  public void testSharedImportsShareFileAndCanonicalString() throws Exception {
    FileDescriptor shared =
        fileImporting("sharing/shared.proto", "sharing.shared", Collections.emptyList());
    FileDescriptor first = fileImporting(
        "sharing/first.proto", "sharing.first", Collections.singletonList(shared));
    FileDescriptor second = fileImporting(
        "sharing/second.proto", "sharing.second", Collections.singletonList(shared));

    ProtoFileElement file = new ProtobufSchema(first).dependencies().get(shared.getName());
    assertSame(file, new ProtobufSchema(second).dependencies().get(shared.getName()));

    ProtobufSchema one = new ProtobufSchema(file, Collections.emptyList(), Collections.emptyMap());
    ProtobufSchema two = new ProtobufSchema(file, Collections.emptyList(), Collections.emptyMap());
    assertSame(one.canonicalString(), two.canonicalString());
    assertEquals(new ProtobufSchema(shared).canonicalString(), one.canonicalString());
    assertEquals(one, two);
  }

  // `layers` layers of `width` files, lowest layer first; every file imports, and has a
  // field of, each file in the layer below it.
  private static List<FileDescriptor> layeredFiles(String tag, int layers, int width)
      throws Exception {
    List<FileDescriptor> files = new ArrayList<>();
    List<FileDescriptor> below = Collections.emptyList();
    for (int layer = layers; layer >= 1; layer--) {
      List<FileDescriptor> current = new ArrayList<>();
      for (int i = 0; i < width; i++) {
        current.add(fileImporting(tag + "/layer" + layer + "_" + i + ".proto",
            tag + ".layer" + layer + ".f" + i, below));
      }
      files.addAll(current);
      below = current;
    }
    return files;
  }

  private static FileDescriptor fileImporting(
      String name, String packageName, List<FileDescriptor> imports) throws Exception {
    FileDescriptorProto.Builder file = FileDescriptorProto.newBuilder()
        .setName(name)
        .setPackage(packageName)
        .setSyntax("proto3");
    DescriptorProto.Builder message = DescriptorProto.newBuilder().setName("M");
    message.addField(FieldDescriptorProto.newBuilder()
        .setName("id")
        .setNumber(1)
        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
        .setType(FieldDescriptorProto.Type.TYPE_STRING));
    for (FileDescriptor imported : imports) {
      file.addDependency(imported.getName());
      int number = message.getFieldCount() + 1;
      message.addField(FieldDescriptorProto.newBuilder()
          .setName("ref" + number)
          .setNumber(number)
          .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
          .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
          .setTypeName("." + imported.getPackage() + ".M"));
    }
    file.addMessageType(message);
    return FileDescriptor.buildFrom(file.build(), imports.toArray(new FileDescriptor[0]));
  }

  @Test
  public void testCustomOptionNameFromDescriptorNeedsLeadingDot() throws Exception {
    FileDescriptor options = optionsFile("options.proto", "acme.options",
        extension("marker", ".google.protobuf.FieldOptions"));
    FieldOptions marker = FieldOptions.newBuilder()
        .setField(options.findExtensionByName("marker"), true)
        .build();

    // protoc finds the package com.acme first, and looks for com.acme.options.marker
    String text = eventText("com.acme.events", marker, options);
    assertTrue(text, text.contains("string value = 1 [(.acme.options.marker) = true];"));
    // No enclosing scope has a name acme
    text = eventText("acme.events", marker, options);
    assertTrue(text, text.contains("string value = 1 [(acme.options.marker) = true];"));
    text = eventText("", marker, options);
    assertTrue(text, text.contains("string value = 1 [(acme.options.marker) = true];"));
  }

  @Test
  public void testOneofCustomOptionNameFromDescriptorNeedsLeadingDot() throws Exception {
    FileDescriptor options = optionsFile("options.proto", "acme.options",
        extension("required", ".google.protobuf.OneofOptions"));
    OneofOptions oneofOptions = OneofOptions.newBuilder()
        .setField(options.findExtensionByName("required"), true)
        .build();
    FileDescriptor event = FileDescriptor.buildFrom(FileDescriptorProto.newBuilder()
        .setName("event.proto")
        .setSyntax("proto3")
        .setPackage("com.acme.events")
        .addDependency("options.proto")
        .addMessageType(DescriptorProto.newBuilder()
            .setName("Reply")
            .addOneofDecl(OneofDescriptorProto.newBuilder()
                .setName("outcome")
                .setOptions(oneofOptions))
            .addField(stringField("ok", 1).setOneofIndex(0)))
        .build(), new FileDescriptor[]{options});

    // As for a field's options: protoc finds the package com.acme first
    String text = new ProtobufSchema(event).canonicalString();
    assertTrue(text, text.contains("option (.acme.options.required) = true;"));
  }

  @Test
  public void testCustomOptionNameFromDescriptorNestedScope() throws Exception {
    FileDescriptor options = optionsFile("options.proto", "zeta",
        extension("fo", ".google.protobuf.FieldOptions"),
        extension("mo", ".google.protobuf.MessageOptions"));
    FieldOptions fieldOptions = FieldOptions.newBuilder()
        .setField(options.findExtensionByName("fo"), true)
        .build();
    MessageOptions messageOptions = MessageOptions.newBuilder()
        .setField(options.findExtensionByName("mo"), true)
        .build();
    FileDescriptor event = FileDescriptor.buildFrom(FileDescriptorProto.newBuilder()
        .setName("event.proto")
        .setSyntax("proto3")
        .setPackage("acme")
        .addDependency("options.proto")
        .addMessageType(DescriptorProto.newBuilder()
            .setName("Event")
            .setOptions(messageOptions)
            .addField(stringField("value", 1).setOptions(fieldOptions))
            .addNestedType(DescriptorProto.newBuilder().setName("zeta")))
        .build(), new FileDescriptor[]{options});

    // A message's options are looked up from outside it, its fields' options from inside
    String text = new ProtobufSchema(event).canonicalString();
    assertTrue(text, text.contains("option (zeta.mo) = true;"));
    assertTrue(text, text.contains("string value = 1 [(.zeta.fo) = true];"));
  }

  @Test
  public void testCustomOptionNameFromDescriptorVisibleImports() throws Exception {
    FileDescriptor deep = FileDescriptor.buildFrom(FileDescriptorProto.newBuilder()
        .setName("deep.proto")
        .setPackage("com.acme.zeta")
        .build(), new FileDescriptor[0]);
    FieldDescriptorProto marker = extension("marker", ".google.protobuf.FieldOptions");
    FileDescriptor options = FileDescriptor.buildFrom(FileDescriptorProto.newBuilder()
        .setName("options.proto")
        .setPackage("zeta")
        .addDependency("google/protobuf/descriptor.proto")
        .addDependency("deep.proto")
        .addExtension(marker)
        .build(), new FileDescriptor[]{DescriptorProtos.getDescriptor(), deep});
    FileDescriptor publicOptions = FileDescriptor.buildFrom(FileDescriptorProto.newBuilder()
        .setName("options.proto")
        .setPackage("zeta")
        .addDependency("google/protobuf/descriptor.proto")
        .addDependency("deep.proto")
        .addPublicDependency(1)
        .addExtension(marker)
        .build(), new FileDescriptor[]{DescriptorProtos.getDescriptor(), deep});

    // The package com.acme.zeta is only seen through a public import
    String text = eventText("com.acme.events", FieldOptions.newBuilder()
        .setField(options.findExtensionByName("marker"), true).build(), options);
    assertTrue(text, text.contains("[(zeta.marker) = true]"));
    text = eventText("com.acme.events", FieldOptions.newBuilder()
        .setField(publicOptions.findExtensionByName("marker"), true).build(), publicOptions);
    assertTrue(text, text.contains("[(.zeta.marker) = true]"));
  }

  @Test
  public void testCustomOptionNameFromDescriptorWithoutPackage() throws Exception {
    FileDescriptor options = optionsFile("options.proto", "",
        extension("marker", ".google.protobuf.FieldOptions"));
    FieldOptions fieldOptions = FieldOptions.newBuilder()
        .setField(options.findExtensionByName("marker"), true)
        .build();
    FileDescriptor event = FileDescriptor.buildFrom(FileDescriptorProto.newBuilder()
        .setName("event.proto")
        .setSyntax("proto3")
        .setPackage("acme")
        .addDependency("options.proto")
        .addMessageType(DescriptorProto.newBuilder()
            .setName("Event")
            .addField(stringField("value", 1).setOptions(fieldOptions))
            .addField(stringField("marker", 2)))
        .addMessageType(DescriptorProto.newBuilder()
            .setName("Other")
            .addField(stringField("value", 1).setOptions(fieldOptions)))
        .build(), new FileDescriptor[]{options});

    // A name of one part is any name found, here the field Event.marker
    String text = new ProtobufSchema(event).canonicalString();
    assertTrue(text, text.contains("message Event {\n  string value = 1 [(.marker) = true];"));
    assertTrue(text, text.contains("message Other {\n  string value = 1 [(marker) = true];"));
  }

  @Test
  public void testConfluentMetaNameFromDescriptorNeedsLeadingDot() throws Exception {
    FieldOptions meta = FieldOptions.newBuilder()
        .setExtension(MetaProto.fieldMeta, Meta.newBuilder().addTags("PII").build())
        .build();
    FileDescriptor[] imports = new FileDescriptor[]{MetaProto.getDescriptor()};

    String text = eventText("acme.events", meta, imports);
    assertTrue(text, text.contains("[(confluent.field_meta) = {"));
    // protoc finds the package io.confluent first, and looks for io.confluent.field_meta
    text = eventText("io.confluent.events", meta, imports);
    assertTrue(text, text.contains("[(.confluent.field_meta) = {"));

    // The qualified name is still read as the Confluent meta, and is not a custom option
    ProtobufSchema schema = new ProtobufSchema(text);
    assertEquals(Collections.singleton("PII"),
        schema.inlineTaggedEntities().values().iterator().next());
    assertTrue(schema.formattedString(Format.IGNORE_EXTENSIONS.symbol())
        .contains("[(.confluent.field_meta) = {"));
  }

  @Test
  public void testNormalizedCustomOptionNameNeedsLeadingDot() throws Exception {
    String options = "package acme.options;\n"
        + "\n"
        + "import \"google/protobuf/descriptor.proto\";\n"
        + "\n"
        + "extend .google.protobuf.FieldOptions {\n"
        + "  optional bool marker = 50001;\n"
        + "}\n"
        + "extend .google.protobuf.MessageOptions {\n"
        + "  optional bool message_marker = 50001;\n"
        + "}\n";
    String event = "syntax = \"proto3\";\n"
        + "package %s;\n"
        + "\n"
        + "import \"options.proto\";\n"
        + "\n"
        + "message Event {\n"
        + "  option (%smessage_marker) = true;\n"
        + "\n"
        + "  string value = 1 [(%smarker) = true];\n"
        + "\n"
        + "  message acme {}\n"
        + "}\n";
    List<SchemaReference> refs =
        Collections.singletonList(new SchemaReference("options.proto", "options", 1));
    Map<String, String> resolved = Collections.singletonMap("options.proto", options);

    // However the name is written, it is normalized to the same text, which protoc accepts
    String expected = String.format(event, "com.acme.events", ".acme.options.", ".acme.options.");
    for (String prefix : new String[]{"acme.options.", ".acme.options."}) {
      ProtobufSchema schema = new ProtobufSchema(
          String.format(event, "com.acme.events", prefix, prefix), refs, resolved, null, null);
      assertEquals(expected, schema.normalize().canonicalString());
    }
    // Only the nested message acme captures the name, and only from inside the message
    expected = String.format(event, "foo.events", "acme.options.", ".acme.options.");
    for (String prefix : new String[]{"acme.options.", ".acme.options."}) {
      ProtobufSchema schema = new ProtobufSchema(
          String.format(event, "foo.events", prefix, prefix), refs, resolved, null, null);
      assertEquals(expected, schema.normalize().canonicalString());
    }
  }

  @Test
  public void testLookupIgnoresLeadingDotOnCustomOptionName() {
    String event = "syntax = \"proto3\";\n"
        + "package io.confluent.events;\n"
        + "\n"
        + "import \"confluent/meta.proto\";\n"
        + "\n"
        + "message Event {\n"
        + "  string value = 1 [(%s) = {\n"
        + "    tags: [\"PII\"]\n"
        + "  }];\n"
        + "}\n";
    ProtobufSchema unqualified = new ProtobufSchema(String.format(event, "confluent.field_meta"));
    ProtobufSchema qualified = new ProtobufSchema(String.format(event, ".confluent.field_meta"));
    ProtobufSchema other = new ProtobufSchema(String.format(event, ".confluent.other_meta"));
    MockSchemaRegistryClient fetcher = new MockSchemaRegistryClient();

    // A schema an earlier version wrote without the dot is found, and the reverse
    assertNotEquals(unqualified, qualified);
    assertTrue(qualified.canLookup(unqualified, fetcher));
    assertTrue(unqualified.canLookup(qualified, fetcher));
    assertFalse(qualified.canLookup(other, fetcher));
    assertFalse(unqualified.canLookup(other, fetcher));
  }

  @Test
  public void testLookupKeepsOptionNameThatIsAnotherExtension() {
    Map<String, String> resolved = new HashMap<>();
    resolved.put("opts.proto", fieldOptionText("opts", "marker", 50001));
    resolved.put("app_opts.proto", fieldOptionText("app.opts", "marker", 50002));
    List<SchemaReference> refs = Arrays.asList(
        new SchemaReference("opts.proto", "opts", 1),
        new SchemaReference("app_opts.proto", "app_opts", 1));
    String event = "syntax = \"proto2\";\n"
        + "package %s;\n"
        + "\n"
        + "import \"opts.proto\";\n"
        + "import \"app_opts.proto\";\n"
        + "\n"
        + "message Event {\n"
        + "  optional string value = 1 [(%s) = true];\n"
        + "}\n";
    MockSchemaRegistryClient fetcher = new MockSchemaRegistryClient();

    // In package app, (opts.marker) is app.opts.marker: not the same schema as with the dot
    ProtobufSchema unqualified = new ProtobufSchema(
        String.format(event, "app", "opts.marker"), refs, resolved, null, null);
    ProtobufSchema qualified = new ProtobufSchema(
        String.format(event, "app", ".opts.marker"), refs, resolved, null, null);
    assertFalse(qualified.canLookup(unqualified, fetcher));
    assertFalse(unqualified.canLookup(qualified, fetcher));

    // In package com.opts, protoc finds no com.opts.marker, so only opts.marker can be meant
    unqualified = new ProtobufSchema(
        String.format(event, "com.opts", "opts.marker"), refs, resolved, null, null);
    qualified = new ProtobufSchema(
        String.format(event, "com.opts", ".opts.marker"), refs, resolved, null, null);
    assertTrue(qualified.canLookup(unqualified, fetcher));
    assertTrue(unqualified.canLookup(qualified, fetcher));
  }

  @Test
  public void testNormalizedCustomOptionNameCapturedByGroup() {
    Map<String, String> resolved = new HashMap<>();
    resolved.put("bare.proto", fieldOptionText("", "grp", 50001));
    resolved.put("zcap.proto", fieldOptionText("Zeta", "marker", 50002));
    List<SchemaReference> refs = Arrays.asList(
        new SchemaReference("bare.proto", "bare", 1),
        new SchemaReference("zcap.proto", "zcap", 1));
    String event = "syntax = \"proto2\";\n"
        + "package acme;\n"
        + "\n"
        + "import \"bare.proto\";\n"
        + "import \"zcap.proto\";\n"
        + "\n"
        + "message Event {\n"
        + "  optional group Grp = 1 {\n"
        + "    optional int32 x = 1;\n"
        + "  }\n"
        + "  optional string a = 2 [(.grp) = true];\n"
        + "  optional string b = 3 [(.Zeta.marker) = true];\n"
        + "  oneof choice {\n"
        + "    group Zeta = 4 {\n"
        + "      optional int32 y = 1;\n"
        + "    }\n"
        + "    int32 c = 5;\n"
        + "  }\n"
        + "}\n";

    // A group declares a field grp and a message Zeta in Event, which protoc finds first
    String text = new ProtobufSchema(event, refs, resolved, null, null)
        .normalize().canonicalString();
    assertTrue(text, text.contains("optional string a = 2 [(.grp) = true];"));
    assertTrue(text, text.contains("optional string b = 3 [(.Zeta.marker) = true];"));
  }

  @Test
  public void testNormalizedCustomOptionNameCapturedInsideGroup() {
    Map<String, String> resolved =
        Collections.singletonMap("bare.proto", fieldOptionText("", "marker", 50001));
    List<SchemaReference> refs =
        Collections.singletonList(new SchemaReference("bare.proto", "bare", 1));
    String event = "syntax = \"proto2\";\n"
        + "package acme;\n"
        + "\n"
        + "import \"bare.proto\";\n"
        + "\n"
        + "message Event {\n"
        + "  optional group Grp = 1 {\n"
        + "    optional int32 marker = 1;\n"
        + "    optional int32 x = 2 [(.marker) = true];\n"
        + "  }\n"
        + "  optional string a = 3 [(.marker) = true];\n"
        + "  oneof choice {\n"
        + "    group Other = 4 {\n"
        + "      optional int32 marker = 1;\n"
        + "      optional int32 y = 2 [(.marker) = true];\n"
        + "    }\n"
        + "    int32 c = 5;\n"
        + "  }\n"
        + "}\n";

    // A group is the scope of its fields: protoc finds its field marker first, from inside it
    String text = new ProtobufSchema(event, refs, resolved, null, null)
        .normalize().canonicalString();
    assertTrue(text, text.contains("optional int32 x = 2 [(.marker) = true];"));
    assertTrue(text, text.contains("optional int32 y = 2 [(.marker) = true];"));
    assertTrue(text, text.contains("optional string a = 3 [(marker) = true];"));
  }

  @Test
  public void testTagEditWritesConfluentMetaNameWithLeadingDot() {
    String event = "syntax = \"proto3\";\n"
        + "package %s;\n"
        + "\n"
        + "import \"confluent/meta.proto\";\n"
        + "\n"
        + "message Event {\n"
        + "  string value = 1 [(%s) = {\n"
        + "    tags: [\"PII\"]\n"
        + "  }];\n"
        + "  string other = 2;\n"
        + "}\n";
    Map<SchemaEntity, Set<String>> tags = new HashMap<>();
    tags.put(new SchemaEntity("Event.value", SchemaEntity.EntityType.SR_FIELD),
        Collections.singleton("PRIVATE"));
    tags.put(new SchemaEntity("Event.other", SchemaEntity.EntityType.SR_FIELD),
        Collections.singleton("PUBLIC"));
    tags.put(new SchemaEntity("Event", SchemaEntity.EntityType.SR_RECORD),
        Collections.singleton("EVENT"));

    // In package io.confluent.events, protoc needs the dot: kept where written, and added
    ProtobufSchema schema = new ProtobufSchema(
        String.format(event, "io.confluent.events", ".confluent.field_meta"));
    for (boolean addBeforeRemove : new boolean[]{true, false}) {
      String text = schema.copy(tags, Collections.emptyMap(), addBeforeRemove).canonicalString();
      assertTrue(text, text.contains("option (.confluent.message_meta) = {"));
      assertTrue(text, text.contains("string value = 1 [(.confluent.field_meta) = {"));
      assertTrue(text, text.contains("string other = 2 [(.confluent.field_meta) = {"));
      assertFalse(text, text.contains("(confluent."));
      // Removing tags keeps it too
      text = new ProtobufSchema(text).copy(Collections.emptyMap(), tags, addBeforeRemove)
          .canonicalString();
      assertTrue(text, text.contains("string value = 1 [(.confluent.field_meta) = {"));
      assertFalse(text, text.contains("(confluent."));
    }

    // An option written without the dot stays as it is, and nothing else changes in a package
    // where protoc needs none
    for (String packageName : new String[]{"io.confluent.events", "acme.events"}) {
      String text = new ProtobufSchema(String.format(event, packageName, "confluent.field_meta"))
          .copy(tags, Collections.emptyMap()).canonicalString();
      assertTrue(text, text.contains("string value = 1 [(confluent.field_meta) = {"));
    }
    String text = new ProtobufSchema(String.format(event, "acme.events", "confluent.field_meta"))
        .copy(tags, Collections.emptyMap()).canonicalString();
    assertTrue(text, text.contains("option (confluent.message_meta) = {"));
    assertTrue(text, text.contains("string other = 2 [(confluent.field_meta) = {"));
  }

  @Test
  public void testNormalizedCustomOptionNameCapturedByMapEntry() {
    Map<String, String> resolved = new HashMap<>();
    resolved.put("attrs.proto", fieldOptionText("AttrsEntry", "marker", 50001));
    resolved.put("my_attrs.proto", fieldOptionText("MyAttrsEntry", "marker", 50002));
    List<SchemaReference> refs = Arrays.asList(
        new SchemaReference("attrs.proto", "attrs", 1),
        new SchemaReference("my_attrs.proto", "my_attrs", 1));
    String event = "syntax = \"proto3\";\n"
        + "package acme;\n"
        + "\n"
        + "import \"attrs.proto\";\n"
        + "import \"my_attrs.proto\";\n"
        + "\n"
        + "message Event {\n"
        + "  %s\n"
        + "  map<string, string> my_attrs = 2;\n"
        + "  string a = 3 [(.AttrsEntry.marker) = true];\n"
        + "  string b = 4 [(.MyAttrsEntry.marker) = true];\n"
        + "}\n"
        + "message Other {\n"
        + "  string a = 1 [(.AttrsEntry.marker) = true];\n"
        + "}\n";
    String spelledOut = "repeated attrsEntry attrs = 1;\n"
        + "  message attrsEntry {\n"
        + "    option map_entry = true;\n"
        + "    string key = 1;\n"
        + "    string value = 2;\n"
        + "  }";

    // For a map field protoc declares a message AttrsEntry or MyAttrsEntry in Event, which it
    // finds first; also for an entry message spelled out, which is normalized to a map field
    for (String attrs : new String[]{"map<string, string> attrs = 1;", spelledOut}) {
      String text = new ProtobufSchema(String.format(event, attrs), refs, resolved, null, null)
          .normalize().canonicalString();
      assertTrue(text, text.contains("map<string, string> attrs = 1;"));
      assertTrue(text, text.contains("string a = 3 [(.AttrsEntry.marker) = true];"));
      assertTrue(text, text.contains("string b = 4 [(.MyAttrsEntry.marker) = true];"));
      assertTrue(text, text.contains("string a = 1 [(AttrsEntry.marker) = true];"));
    }
  }

  @Test
  public void testLookupWithSpelledOutMapEntry() {
    Map<String, String> resolved = new HashMap<>();
    resolved.put("attrs.proto", fieldOptionText("AttrsEntry", "marker", 50001));
    resolved.put("app_attrs.proto", fieldOptionText("app.AttrsEntry", "marker", 50002));
    List<SchemaReference> refs = Arrays.asList(
        new SchemaReference("attrs.proto", "attrs", 1),
        new SchemaReference("app_attrs.proto", "app_attrs", 1));
    String event = "syntax = \"proto3\";\n"
        + "package app;\n"
        + "\n"
        + "import \"attrs.proto\";\n"
        + "import \"app_attrs.proto\";\n"
        + "\n"
        + "message Event {\n"
        + "  %s\n"
        + "  string a = 2 [(%s) = true];\n"
        + "}\n";
    String spelledOut = "repeated attrsEntry attrs = 1;\n"
        + "  message attrsEntry {\n"
        + "    option map_entry = true;\n"
        + "    string key = 1;\n"
        + "    string value = 2;\n"
        + "  }";
    MockSchemaRegistryClient fetcher = new MockSchemaRegistryClient();

    // The schema declares no AttrsEntry in Event, so (AttrsEntry.marker) is app.AttrsEntry.marker
    ProtobufSchema unqualified = new ProtobufSchema(
        String.format(event, spelledOut, "AttrsEntry.marker"), refs, resolved, null, null);
    ProtobufSchema qualified = new ProtobufSchema(
        String.format(event, spelledOut, ".AttrsEntry.marker"), refs, resolved, null, null);
    assertFalse(qualified.canLookup(unqualified, fetcher));
    assertFalse(unqualified.canLookup(qualified, fetcher));

    // For a map field protoc declares one, where it finds no marker: only the name with the
    // dot can be meant
    String map = "map<string, string> attrs = 1;";
    unqualified = new ProtobufSchema(
        String.format(event, map, "AttrsEntry.marker"), refs, resolved, null, null);
    qualified = new ProtobufSchema(
        String.format(event, map, ".AttrsEntry.marker"), refs, resolved, null, null);
    assertTrue(qualified.canLookup(unqualified, fetcher));
    assertTrue(unqualified.canLookup(qualified, fetcher));
  }

  private static String fieldOptionText(String packageName, String name, int number) {
    return "syntax = \"proto2\";\n"
        + (packageName.isEmpty() ? "" : "package " + packageName + ";\n")
        + "import \"google/protobuf/descriptor.proto\";\n"
        + "extend google.protobuf.FieldOptions {\n"
        + "  optional bool " + name + " = " + number + ";\n"
        + "}\n";
  }

  private static FieldDescriptorProto extension(String name, String extendee) {
    return FieldDescriptorProto.newBuilder()
        .setName(name)
        .setNumber(50001)
        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
        .setType(FieldDescriptorProto.Type.TYPE_BOOL)
        .setExtendee(extendee)
        .build();
  }

  private static FieldDescriptorProto.Builder stringField(String name, int number) {
    return FieldDescriptorProto.newBuilder()
        .setName(name)
        .setNumber(number)
        .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
        .setType(FieldDescriptorProto.Type.TYPE_STRING);
  }

  private static FileDescriptor optionsFile(
      String name, String packageName, FieldDescriptorProto... extensions) throws Exception {
    return FileDescriptor.buildFrom(FileDescriptorProto.newBuilder()
        .setName(name)
        .setPackage(packageName)
        .addDependency("google/protobuf/descriptor.proto")
        .addAllExtension(Arrays.asList(extensions))
        .build(), new FileDescriptor[]{DescriptorProtos.getDescriptor()});
  }

  // The text of a file in the given package whose one field carries the given options
  private static String eventText(
      String packageName, FieldOptions options, FileDescriptor... imports) throws Exception {
    FileDescriptorProto.Builder file = FileDescriptorProto.newBuilder()
        .setName("event.proto")
        .setSyntax("proto3")
        .setPackage(packageName)
        .addMessageType(DescriptorProto.newBuilder()
            .setName("Event")
            .addField(stringField("value", 1).setOptions(options)));
    for (FileDescriptor imported : imports) {
      file.addDependency(imported.getName());
    }
    return new ProtobufSchema(FileDescriptor.buildFrom(file.build(), imports)).canonicalString();
  }

  @Test
  public void testMessageIndexesRoundTrip() {
    List<Integer> indexes = Arrays.asList(1, 0, 3);
    byte[] bytes = new MessageIndexes(indexes).toByteArray();
    assertEquals(indexes, MessageIndexes.readFrom(bytes).indexes());
    assertEquals(MessageIndexes.DEFAULT_INDEX, MessageIndexes.readFrom(new byte[]{0}).indexes());
  }

  @Test(expected = SerializationException.class)
  public void testMessageIndexesCountExceedsRemaining() {
    MessageIndexes.readFrom(varints(100, 1, 2));
  }

  @Test(expected = SerializationException.class)
  public void testMessageIndexesNegativeCount() {
    MessageIndexes.readFrom(varints(-1, 1));
  }

  private static byte[] varints(int... values) {
    ByteBuffer buffer = ByteBuffer.allocate(values.length * 5);
    for (int value : values) {
      ByteUtils.writeVarint(value, buffer);
    }
    return Arrays.copyOf(buffer.array(), buffer.position());
  }
}
