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

package io.confluent.kafka.schemaregistry.json;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.BooleanNode;
import com.fasterxml.jackson.databind.node.FloatNode;
import com.fasterxml.jackson.databind.node.IntNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.NullNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.node.TextNode;
import com.github.erosb.jsonsKema.JsonObject;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.confluent.kafka.schemaregistry.CompatibilityPolicy;
import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.SchemaProvider;
import io.confluent.kafka.schemaregistry.client.rest.entities.Metadata;
import io.confluent.kafka.schemaregistry.client.rest.entities.Schema;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaEntity;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaReference;
import io.confluent.kafka.schemaregistry.json.diff.Difference;
import io.confluent.kafka.schemaregistry.json.diff.SchemaDiff;
import io.confluent.kafka.schemaregistry.json.jackson.Jackson;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.everit.json.schema.ValidationException;
import org.json.JSONObject;
import org.junit.Test;

public class JsonSchemaTest {

  private static final ObjectMapper objectMapper = new ObjectMapper();

  private static final String recordSchemaString = "{\"properties\": {\n"
      + "     \"null\": {\"type\": \"null\"},\n"
      + "     \"boolean\": {\"type\": \"boolean\"},\n"
      + "     \"number\": {\"type\": \"number\"},\n"
      + "     \"string\": {\"type\": \"string\"}\n"
      + "  },\n"
      + "  \"additionalProperties\": false\n"
      + "}";

  private static final JsonSchema recordSchema = new JsonSchema(recordSchemaString);

  private static final String recordWithDefaultsSchemaString = "{\"properties\": {\n"
      + "     \"null\": {\"type\": \"null\", \"default\": null},\n"
      + "     \"boolean\": {\"type\": \"boolean\", \"default\": true},\n"
      + "     \"number\": {\"type\": \"number\", \"default\": 123},\n"
      + "     \"string\": {\"type\": \"string\", \"default\": \"abc\"}\n"
      + "  },\n"
      + "  \"additionalProperties\": false\n"
      + "}";

  private static final JsonSchema recordWithDefaultsSchema =
      new JsonSchema(recordWithDefaultsSchemaString);

  private static final String arraySchemaString = "{\"type\": \"array\", \"items\": { \"type\": "
      + "\"string\" } }";

  private static final JsonSchema arraySchema = new JsonSchema(arraySchemaString);

  private static final String unionSchemaString = "{\n"
      + "  \"oneOf\": [\n"
      + "    { \"type\": \"string\", \"maxLength\": 5 },\n"
      + "    { \"type\": \"number\", \"minimum\": 0 }\n"
      + "  ]\n"
      + "}";

  private static final JsonSchema unionSchema = new JsonSchema(unionSchemaString);

  private static final String enumSchemaString = "{ \"type\": \"string\", \"enum\": [\"red\", "
      + "\"amber\", \"green\"] }";

  private static final JsonSchema enumSchema = new JsonSchema(enumSchemaString);

  private static final String invalidSchemaString = "{\"properties\": {\n"
      + "  \"string\": {\"type\": \"str\"}\n"
      + "  }"
      + "  \"additionalProperties\": false\n"
      + "}";

  private static final String schema = "{\n"
      + "  \"$schema\": \"http://json-schema.org/draft-07/schema#\",\n"
      + "  \"$id\": \"task.schema.json\",\n"
      + "  \"title\": \"Task\",\n"
      + "  \"description\": \"A task\",\n"
      + "  \"type\": [\"null\", \"object\"],\n"
      + "  \"properties\": {\n"
      + "    \"parent\": {\n"
      + "        \"$ref\": \"task.schema.json\"\n"
      + "    },    \n"
      + "    \"title\": {\n"
      + "        \"description\": \"Task title\",\n"
      + "        \"type\": \"string\"\n"
      + "    }\n"
      + "  }\n"
      + "}";

  @Test
  public void testHasTopLevelField() {
    ParsedSchema parsedSchema = new JsonSchema(schema);
    assertTrue(parsedSchema.hasTopLevelField("parent"));
    assertFalse(parsedSchema.hasTopLevelField("doesNotExist"));
  }

  @Test
  public void testGetReservedFields() {
    Metadata reservedFieldMetadata = new Metadata(Collections.emptyMap(),
        Collections.singletonMap(ParsedSchema.RESERVED, "name, city"),
        Collections.emptySet());
    ParsedSchema parsedSchema = new JsonSchema(schema,
        Collections.emptyList(),
        Collections.emptyMap(),
        reservedFieldMetadata,
        null,
        null);
    assertEquals(ImmutableSet.of("name", "city"), parsedSchema.getReservedFields());
  }

  @Test
  public void testPrimitiveTypesToJsonSchema() throws Exception {
    Object envelope = JsonSchemaUtils.toObject((String) null, createPrimitiveSchema("null"));
    JsonNode result = (JsonNode) JsonSchemaUtils.getValue(envelope);
    assertEquals(NullNode.getInstance(), result);

    envelope = JsonSchemaUtils.toObject("true", createPrimitiveSchema("boolean"));
    result = (JsonNode) JsonSchemaUtils.getValue(envelope);
    assertTrue(result.asBoolean());

    envelope = JsonSchemaUtils.toObject(BooleanNode.getTrue(), createPrimitiveSchema("boolean"));
    result = (JsonNode) JsonSchemaUtils.getValue(envelope);
    assertEquals(BooleanNode.getTrue(), result);

    envelope = JsonSchemaUtils.toObject("false", createPrimitiveSchema("boolean"));
    result = (JsonNode) JsonSchemaUtils.getValue(envelope);
    assertFalse(result.asBoolean());

    envelope = JsonSchemaUtils.toObject(BooleanNode.getFalse(), createPrimitiveSchema("boolean"));
    result = (JsonNode) JsonSchemaUtils.getValue(envelope);
    assertEquals(BooleanNode.getFalse(), result);

    envelope = JsonSchemaUtils.toObject("12", createPrimitiveSchema("number"));
    result = (JsonNode) JsonSchemaUtils.getValue(envelope);
    assertEquals(12, result.asInt());

    envelope = JsonSchemaUtils.toObject(IntNode.valueOf(12), createPrimitiveSchema("number"));
    result = (JsonNode) JsonSchemaUtils.getValue(envelope);
    assertEquals(IntNode.valueOf(12), result);

    envelope = JsonSchemaUtils.toObject("23.2", createPrimitiveSchema("number"));
    result = (JsonNode) JsonSchemaUtils.getValue(envelope);
    assertEquals(23.2, result.asDouble(), 0.1);

    envelope = JsonSchemaUtils.toObject(FloatNode.valueOf(23.2f), createPrimitiveSchema("number"));
    result = (JsonNode) JsonSchemaUtils.getValue(envelope);
    assertEquals(FloatNode.valueOf(23.2f), result);

    envelope = JsonSchemaUtils.toObject("\"a string\"", createPrimitiveSchema("string"));
    result = (JsonNode) JsonSchemaUtils.getValue(envelope);
    assertEquals("a string", result.asText());

    envelope = JsonSchemaUtils.toObject(TextNode.valueOf("a string"), createPrimitiveSchema("string"));
    result = (JsonNode) JsonSchemaUtils.getValue(envelope);
    assertEquals(TextNode.valueOf("a string"), result);
  }

  @Test
  public void testRecordToJsonSchema() throws Exception {
    String json = "{\n"
        + "    \"null\": null,\n"
        + "    \"boolean\": true,\n"
        + "    \"number\": 12,\n"
        + "    \"string\": \"string\"\n"
        + "}";

    JsonNode envelope = (JsonNode) JsonSchemaUtils.toObject(json, recordSchema);
    JsonNode result = (JsonNode) JsonSchemaUtils.getValue(envelope);
    assertTrue(result.get("null").isNull());
    assertTrue(result.get("boolean").booleanValue());
    assertEquals(12, result.get("number").intValue());
    assertEquals("string", result.get("string").textValue());
  }

  @Test
  public void testRecordWithDefaultsToJsonSchema() throws Exception {
    String json = "{}";

    JsonNode envelope = (JsonNode) JsonSchemaUtils.toObject(json, recordWithDefaultsSchema);
    JsonNode result = (JsonNode) JsonSchemaUtils.getValue(envelope);
    assertEquals(true, result.get("null").isNull());
    assertEquals(true, result.get("boolean").booleanValue());
    assertEquals(123, result.get("number").intValue());
    assertEquals("abc", result.get("string").textValue());
  }

  @Test
  public void testDraft2020BigNumbersInObjectAndArrayValues() throws Exception {
    String big = "3000000000";
    String bigger = "123456789012345678901234567890";
    JsonSchema schema = new JsonSchema("{\"$schema\": "
        + "\"https://json-schema.org/draft/2020-12/schema\", \"properties\": {\n"
        + "     \"c\": {\"const\": {\"id\": " + big + "}},\n"
        + "     \"e\": {\"enum\": [[" + bigger + ", 1]]},\n"
        + "     \"d\": {\"type\": \"object\", \"default\": {\"n\": " + big + ", \"f\": 1e400}}\n"
        + "  },\n"
        + "  \"x-custom\": {\"big\": [" + big + "]}\n"
        + "}");

    // The Everit view is translated from json-sKema; numbers must survive it intact
    JsonNode raw = objectMapper.copy()
        .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
        .readTree(schema.rawSchema().toString());
    JsonNode props = raw.get("properties");
    assertEquals(new BigInteger(big), props.get("c").get("const").get("id").bigIntegerValue());
    assertEquals(new BigInteger(bigger),
        props.get("e").get("enum").get(0).get(0).bigIntegerValue());
    assertEquals(new BigInteger(big), props.get("d").get("default").get("n").bigIntegerValue());
    assertEquals(0, new BigDecimal("1e400")
        .compareTo(props.get("d").get("default").get("f").decimalValue()));
    assertEquals(new BigInteger(big), raw.get("x-custom").get("big").get(0).bigIntegerValue());
  }

  @Test
  public void testDraft2020DefaultsInCompositionsAndRefs() throws Exception {
    String draft2020 = "{\"$schema\": \"https://json-schema.org/draft/2020-12/schema\", ";

    // oneOf: only the matching branch contributes defaults
    JsonNode result = new JsonSchema(draft2020 + "\"oneOf\": ["
        + "{\"properties\": {\"k\": {\"const\": 1}, \"a\": {\"default\": \"A\"}}, \"required\": [\"k\"]},"
        + "{\"properties\": {\"k\": {\"const\": 2}, \"b\": {\"default\": \"B\"}}, \"required\": [\"k\"]}"
        + "]}").validate(objectMapper.readTree("{\"k\": 2}"));
    assertEquals(objectMapper.readTree("{\"k\": 2, \"b\": \"B\"}"), result);

    // anyOf: every matching branch contributes defaults
    result = new JsonSchema(draft2020 + "\"anyOf\": ["
        + "{\"properties\": {\"a\": {\"default\": \"A\"}}},"
        + "{\"properties\": {\"b\": {\"default\": \"B\"}}}"
        + "]}").validate(objectMapper.readTree("{}"));
    assertEquals(objectMapper.readTree("{\"a\": \"A\", \"b\": \"B\"}"), result);

    // $ref, array items and unevaluatedProperties
    result = new JsonSchema(draft2020
        + "\"$defs\": {\"X\": {\"properties\": {\"i\": {\"default\": 1}}}},"
        + "\"properties\": {\"x\": {\"$ref\": \"#/$defs/X\"},"
        + "\"arr\": {\"items\": {\"$ref\": \"#/$defs/X\"}}, \"d\": {\"default\": 2}},"
        + "\"unevaluatedProperties\": false"
        + "}").validate(objectMapper.readTree("{\"x\": {}, \"arr\": [{}, {\"i\": 5}]}"));
    assertEquals(objectMapper.readTree(
        "{\"x\": {\"i\": 1}, \"arr\": [{\"i\": 1}, {\"i\": 5}], \"d\": 2}"), result);

    // Draft 2019-09 goes through the same validator
    result = new JsonSchema("{\"$schema\": \"https://json-schema.org/draft/2019-09/schema\", "
        + "\"properties\": {\"n\": {\"properties\": {\"i\": {\"default\": 1}}}, "
        + "\"d\": {\"default\": 2}}}").validate(objectMapper.readTree("{\"n\": {}}"));
    assertEquals(objectMapper.readTree("{\"n\": {\"i\": 1}, \"d\": 2}"), result);
  }

  @Test
  public void testDraft2020BinaryInObjectAndArray() throws Exception {
    String draft2020 = "{\"$schema\": \"https://json-schema.org/draft/2020-12/schema\", ";
    byte[] bytes = new byte[] {1, 2, 3};

    // Binary nodes are validated as base64 strings; a default forces the result to be rebuilt
    ObjectNode object = objectMapper.createObjectNode();
    object.put("bin", bytes);
    JsonNode result = new JsonSchema(draft2020 + "\"properties\": {"
        + "\"bin\": {\"type\": \"string\"}, \"d\": {\"default\": 1}}}").validate(object);
    assertEquals("AQID", result.get("bin").textValue());
    assertEquals(1, result.get("d").intValue());

    ArrayNode array = objectMapper.createArrayNode();
    array.add(bytes);
    result = new JsonSchema(draft2020
        + "\"prefixItems\": [{\"type\": \"string\"}, {\"default\": 1}]}").validate(array);
    assertEquals(objectMapper.readTree("[\"AQID\", 1]"), result);
  }

  public static class BinaryHolder {
    public byte[] bin = new byte[] {1, 2, 3};
  }

  @Test
  public void testEveritValidateBinaryAndCollections() throws Exception {
    org.everit.json.schema.Schema binSchema = new JsonSchema("{\"properties\": {\"bin\": {\"const\": \"AQID\"}}, "
        + "\"required\": [\"bin\"]}").rawSchema();

    // A byte[] in a POJO, Map or Java array is validated as its base64 string
    assertEquals("AQID", JsonSchema.validate(binSchema, new BinaryHolder()).get("bin").textValue());
    Map<String, Object> map = new HashMap<>();
    map.put("bin", new byte[] {1, 2, 3});
    assertEquals("AQID", JsonSchema.validate(binSchema, map).get("bin").textValue());
    org.everit.json.schema.Schema stringItems = new JsonSchema("{\"items\": {\"const\": \"AQID\"}}").rawSchema();
    assertEquals(objectMapper.readTree("[\"AQID\"]"),
        JsonSchema.validate(stringItems, new Object[] {new byte[] {1, 2, 3}}));

    // A List is validated as an array, not as an empty object
    assertEquals(objectMapper.readTree("[\"AQID\"]"),
        JsonSchema.validate(stringItems, Collections.singletonList("AQID")));
    assertThrows(ValidationException.class,
        () -> JsonSchema.validate(stringItems, Collections.singletonList(1)));
  }

  @Test
  public void testObjectDeserializersRejectNonObjects() {
    ObjectMapper mapper = Jackson.newObjectMapper();
    for (Class<?> type : Arrays.asList(JSONObject.class, JsonObject.class)) {
      assertThrows(IllegalArgumentException.class,
          () -> mapper.convertValue(Collections.singletonList(1), type));
      assertThrows(IllegalArgumentException.class, () -> mapper.convertValue("s", type));
    }
  }

  @Test
  public void testRecordWithDefaultsToJsonSchemaDraft2020() throws Exception {
    JsonSchema schema = new JsonSchema("{\"$schema\": "
        + "\"https://json-schema.org/draft/2020-12/schema\", \"properties\": {\n"
        + "     \"null\": {\"type\": \"null\", \"default\": null},\n"
        + "     \"boolean\": {\"type\": \"boolean\", \"default\": true},\n"
        + "     \"number\": {\"type\": \"number\", \"default\": 123},\n"
        + "     \"string\": {\"type\": \"string\", \"default\": \"abc\"},\n"
        + "     \"bigint\": {\"type\": \"integer\", \"default\": 123456789012345678901234567890},\n"
        + "     \"decimal\": {\"type\": \"number\", \"default\": 1.25},\n"
        + "     \"nested\": {\"type\": \"object\", \"properties\": {\n"
        + "       \"inner\": {\"type\": \"string\", \"default\": \"def\"}}}\n"
        + "  },\n"
        + "  \"additionalProperties\": false\n"
        + "}");

    JsonNode envelope = (JsonNode) JsonSchemaUtils.toObject("{\"nested\": {}}", schema);
    JsonNode result = (JsonNode) JsonSchemaUtils.getValue(envelope);
    assertTrue(result.get("null").isNull());
    assertTrue(result.get("boolean").booleanValue());
    assertEquals(123, result.get("number").intValue());
    assertEquals("abc", result.get("string").textValue());
    assertEquals(new BigInteger("123456789012345678901234567890"),
        result.get("bigint").bigIntegerValue());
    assertEquals(1.25, result.get("decimal").doubleValue(), 0.0);
    assertEquals("def", result.get("nested").get("inner").textValue());

    // A float in the data is kept when defaults are filled in beside it
    result = schema.validate(objectMapper.copy()
        .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
        .readTree("{\"decimal\": 2.5}"));
    assertEquals(new BigDecimal("2.5"), result.get("decimal").decimalValue());
    assertEquals("abc", result.get("string").textValue());

    // Key order and an explicit null are kept, with defaults appended
    result = schema.validate(
        objectMapper.readTree("{\"string\": \"s\", \"null\": null, \"boolean\": false}"));
    List<String> names = new ArrayList<>();
    result.fieldNames().forEachRemaining(names::add);
    assertEquals(Arrays.asList("string", "null", "boolean", "number", "bigint", "decimal"), names);
    assertTrue(result.get("null").isNull());

    // With nothing to fill in, the same node is returned
    JsonNode full = objectMapper.readTree("{\"null\": null, \"boolean\": false, \"number\": 1, "
        + "\"string\": \"s\", \"bigint\": 1, \"decimal\": 1.5, \"nested\": {\"inner\": \"i\"}}");
    assertSame(full, schema.validate(full));
  }

  @Test(expected = ValidationException.class)
  public void testInvalidRecordToJsonSchema() throws Exception {
    String json = "{\n"
        + "    \"null\": null,\n"
        + "    \"boolean\": true,\n"
        + "    \"number\": 12,\n"
        + "    \"string\": \"string\",\n"
        + "    \"badString\": \"string\"\n"
        + "}";

    JsonNode envelope = (JsonNode) JsonSchemaUtils.toObject(json, recordSchema);
    JsonNode result = (JsonNode) JsonSchemaUtils.getValue(envelope);
    assertTrue(result.get("null").isNull());
    assertTrue(result.get("boolean").booleanValue());
    assertEquals(12, result.get("number").intValue());
    assertEquals("string", result.get("string").textValue());
  }

  @Test
  public void testArrayToJsonSchema() throws Exception {
    String json = "[\"one\", \"two\", \"three\"]";

    Object envelope = JsonSchemaUtils.toObject(json, arraySchema);
    JsonNode result = (JsonNode) JsonSchemaUtils.getValue(envelope);
    ArrayNode arrayNode = (ArrayNode) result;
    Iterator<JsonNode> elements = arrayNode.elements();
    List<String> strings = new ArrayList<>();
    while (elements.hasNext()) {
      strings.add(elements.next().textValue());
    }
    assertArrayEquals(new String[]{"one", "two", "three"}, strings.toArray());
  }

  @Test
  public void testUnionToJsonSchema() throws Exception {
    Object envelope = JsonSchemaUtils.toObject("\"test\"", unionSchema);
    JsonNode result = (JsonNode) JsonSchemaUtils.getValue(envelope);
    assertEquals("test", result.asText());

    envelope = JsonSchemaUtils.toObject("12", unionSchema);
    result = (JsonNode) JsonSchemaUtils.getValue(envelope);
    assertEquals(12, result.asInt());

    try {
      JsonSchemaUtils.toObject("-1", unionSchema);
      fail("Trying to use negative number should fail");
    } catch (Exception e) {
      // expected
    }
  }

  @Test
  public void testEnumToJsonSchema() throws Exception {
    Object envelope = JsonSchemaUtils.toObject("\"red\"", enumSchema);
    JsonNode result = (JsonNode) JsonSchemaUtils.getValue(envelope);
    assertEquals("red", result.asText());

    try {
      JsonSchemaUtils.toObject("\"yellow\"", enumSchema);
      fail("Trying to use non-enum should fail");
    } catch (Exception e) {
      // expected
    }
  }

  @Test
  public void testPrimitiveTypesToJson() throws Exception {
    JsonNode result = objectMapper.readTree(JsonSchemaUtils.toJson(0));
    assertTrue(result.isNumber());

    result = objectMapper.readTree(JsonSchemaUtils.toJson((long) 0));
    assertTrue(result.isNumber());

    result = objectMapper.readTree(JsonSchemaUtils.toJson(0.1f));
    assertTrue(result.isNumber());

    result = objectMapper.readTree(JsonSchemaUtils.toJson(0.1));
    assertTrue(result.isNumber());

    result = objectMapper.readTree(JsonSchemaUtils.toJson(true));
    assertTrue(result.isBoolean());

    // "Primitive" here refers to JsonSchema primitive types, which are returned as standalone
    // objects,
    // which can't have attached schemas. This includes, for example, Strings and byte[] even
    // though they are not Java primitives

    result = objectMapper.readTree(JsonSchemaUtils.toJson("abcdefg"));
    assertTrue(result.isTextual());
    assertEquals("abcdefg", result.textValue());
  }

  @Test
  public void testRecordToJson() throws Exception {
    String json = "{\n"
        + "    \"null\": null,\n"
        + "    \"boolean\": true,\n"
        + "    \"number\": 12,\n"
        + "    \"string\": \"string\"\n"
        + "}";
    JsonNode data = new ObjectMapper().readTree(json);
    JsonNode result = objectMapper.readTree(JsonSchemaUtils.toJson(data));
    assertTrue(result.isObject());
    assertTrue(result.get("null").isNull());
    assertTrue(result.get("boolean").isBoolean());
    assertTrue(result.get("boolean").booleanValue());
    assertTrue(result.get("number").isIntegralNumber());
    assertEquals(12, result.get("number").intValue());
    assertTrue(result.get("string").isTextual());
    assertEquals("string", result.get("string").textValue());
  }

  @Test
  public void testArrayToJson() throws Exception {
    String json = "[\"one\", \"two\", \"three\"]";
    JsonNode data = new ObjectMapper().readTree(json);
    JsonNode result = objectMapper.readTree(JsonSchemaUtils.toJson(data));

    assertTrue(result.isArray());
    assertEquals(3, result.size());
    assertEquals(JsonNodeFactory.instance.textNode("one"), result.get(0));
    assertEquals(JsonNodeFactory.instance.textNode("two"), result.get(1));
    assertEquals(JsonNodeFactory.instance.textNode("three"), result.get(2));
  }

  @Test
  public void testSchemaWithDraft4() throws Exception {
    TestObj testObj = new TestObj();
    String actual =
        JsonSchemaUtils.getSchema(testObj, SpecificationVersion.DRAFT_4, true, null).toString();
    String expected = "{\"$schema\":\"http://json-schema.org/draft-04/schema#\","
        + "\"title\":\"Test Obj\",\"type\":\"object\",\"additionalProperties\":false,"
        + "\"properties\":{\"prop\":{\"oneOf\":[{\"type\":\"null\",\"title\":\"Not included\"},"
        + "{\"type\":\"string\"}]}}}";
    assertEquals(expected, actual);
  }

  @Test
  public void testSchemaWithDraft_2020_12() throws Exception {
    TestObj testObj = new TestObj();
    String actual =
        JsonSchemaUtils.getSchema(testObj, SpecificationVersion.DRAFT_2020_12, true, null).toString();
    String expected = "{\"$schema\":\"http://json-schema.org/draft/2020-12/schema#\","
        + "\"title\":\"Test Obj\",\"type\":\"object\",\"additionalProperties\":false,"
        + "\"properties\":{\"prop\":{\"oneOf\":[{\"type\":\"null\",\"title\":\"Not included\"},"
        + "{\"type\":\"string\"}]}}}";
    assertEquals(expected, actual);
  }

  @Test
  public void testSchemaWithPackageScan() throws Exception {
    TestObj testObj = new TestObj();
    String actual =
        JsonSchemaUtils.getSchema(testObj, SpecificationVersion.DRAFT_4,
            Arrays.asList("io.confluent.kafka.schemaregistry.json"), true, true,
            new ObjectMapper(), null).toString();
    String expected = "{\"$schema\":\"http://json-schema.org/draft-04/schema#\","
        + "\"title\":\"Test Obj\",\"type\":\"object\",\"additionalProperties\":false,"
        + "\"properties\":{\"prop\":{\"oneOf\":[{\"type\":\"null\",\"title\":\"Not included\"},"
        + "{\"type\":\"string\"}]}}}";
    assertEquals(expected, actual);
  }

  @Test
  public void testSchemaWithOneofs() throws Exception {
    TestObj testObj = new TestObj();
    String actual = JsonSchemaUtils.getSchema(testObj).toString();
    String expected = "{\"$schema\":\"http://json-schema.org/draft-07/schema#\","
        + "\"title\":\"Test Obj\",\"type\":\"object\",\"additionalProperties\":false,"
        + "\"properties\":{\"prop\":{\"oneOf\":[{\"type\":\"null\",\"title\":\"Not included\"},"
        + "{\"type\":\"string\"}]}}}";
    assertEquals(expected, actual);
  }

  @Test
  public void testSchemaWithoutOneofs() throws Exception {
    TestObj testObj = new TestObj();
    String actual =
        JsonSchemaUtils.getSchema(testObj, SpecificationVersion.DRAFT_7, false, null).toString();
    String expected = "{\"$schema\":\"http://json-schema.org/draft-07/schema#\","
        + "\"title\":\"Test Obj\",\"type\":\"object\",\"additionalProperties\":false,"
        + "\"properties\":{\"prop\":{\"type\":\"string\"}}}";
    assertEquals(expected, actual);
  }

  @Test
  public void testSchemaWithAdditionalProperties() throws Exception {
    TestObj testObj = new TestObj();
    String actual =
        JsonSchemaUtils.getSchema(testObj, SpecificationVersion.DRAFT_7, false, false, null).toString();
    String expected = "{\"$schema\":\"http://json-schema.org/draft-07/schema#\","
        + "\"title\":\"Test Obj\",\"type\":\"object\",\"additionalProperties\":true,"
        + "\"properties\":{\"prop\":{\"type\":\"string\"}}}";
    assertEquals(expected, actual);
  }

  @Test
  public void testEnvelopeWithReferences() throws Exception {
    String draft = "\"$schema\": \"http://json-schema.org/draft-07/schema#\"";
    testEnvelopeWithReferences(draft);
  }

  @Test
  public void testEnvelopeWithReferencesDraft_2019_09() throws Exception {
    String draft = "\"$schema\": \"https://json-schema.org/draft/2019-09/schema\"";
    testEnvelopeWithReferences(draft);
  }

  @Test
  public void testEnvelopeWithReferencesDraft_2020_12() throws Exception {
    String draft = "\"$schema\": \"https://json-schema.org/draft/2020-12/schema\"";
    testEnvelopeWithReferences(draft);
  }

  @Test
  public void testEnvelopeWithReferencesDraft_2019_09_TrailingHash() throws Exception {
    String draft = "\"$schema\": \"https://json-schema.org/draft/2019-09/schema#\"";
    testEnvelopeWithReferences(draft);
  }

  @Test
  public void testEnvelopeWithReferencesDraft_2020_12_TrailingHash() throws Exception {
    String draft = "\"$schema\": \"https://json-schema.org/draft/2020-12/schema#\"";
    testEnvelopeWithReferences(draft);
  }

  @Test
  public void testEnvelopeWithReferencesDraft_2019_09_RawHttp() throws Exception {
    String draft = "\"$schema\": \"http://json-schema.org/draft/2019-09/schema\"";
    testEnvelopeWithReferences(draft);
  }

  @Test
  public void testEnvelopeWithReferencesDraft_2019_09_RawHttpTrailingHash() throws Exception {
    String draft = "\"$schema\": \"http://json-schema.org/draft/2019-09/schema#\"";
    testEnvelopeWithReferences(draft);
  }

  @Test
  public void testEnvelopeWithReferencesDraft_2020_12_RawHttp() throws Exception {
    String draft = "\"$schema\": \"http://json-schema.org/draft/2020-12/schema\"";
    testEnvelopeWithReferences(draft);
  }

  @Test
  public void testEnvelopeWithReferencesDraft_2020_12_RawHttpTrailingHash() throws Exception {
    String draft = "\"$schema\": \"http://json-schema.org/draft/2020-12/schema#\"";
    testEnvelopeWithReferences(draft);
  }

  private void testEnvelopeWithReferences(String draft) throws Exception {
    Map<String, String> schemas = getJsonSchemaWithReferences(draft);
    SchemaReference ref = new SchemaReference("ref.json", "reference", 1);
    JsonSchema schema = new JsonSchema(schemas.get("main.json"), Collections.singletonList(ref),
        Collections.singletonMap("ref.json", schemas.get("ref.json")), null);
    schema.validate(true);
    Object envelope = JsonSchemaUtils.envelope(schema, null);
    JsonSchema schema2 = JsonSchemaUtils.getSchema(envelope);
    schema2.validate(true);
    assertEquals(schema, schema2);
  }

  @Test(expected = ValidationException.class)
  public void testUnevaluatedProperties() throws Exception {
    String schema = " {\n"
        + "              \"$schema\": \"https://json-schema.org/draft/2019-09/schema\",\n"
        + "              \"if\": {\n"
        + "                \"properties\": {\n"
        + "                  \"type\": {\n"
        + "                    \"const\": \"business\"\n"
        + "                  }\n"
        + "                },\n"
        + "                \"required\": [\n"
        + "                  \"type\"\n"
        + "                ],\n"
        + "                \"type\": \"object\"\n"
        + "              },\n"
        + "              \"properties\": {\n"
        + "                \"city\": {\n"
        + "                  \"type\": \"string\"\n"
        + "                },\n"
        + "                \"state\": {\n"
        + "                  \"type\": \"string\"\n"
        + "                },\n"
        + "                \"street_address\": {\n"
        + "                  \"type\": \"string\"\n"
        + "                },\n"
        + "                \"type\": {\n"
        + "                  \"enum\": [\n"
        + "                    \"residential\",\n"
        + "                    \"business\"\n"
        + "                  ]\n"
        + "                }\n"
        + "              },\n"
        + "              \"required\": [\n"
        + "                \"street_address\",\n"
        + "                \"city\",\n"
        + "                \"state\",\n"
        + "                \"type\"\n"
        + "              ],\n"
        + "              \"then\": {\n"
        + "                \"properties\": {\n"
        + "                  \"department\": {\n"
        + "                    \"type\": \"string\"\n"
        + "                  }\n"
        + "                }\n"
        + "              },\n"
        + "              \"title\": \"MyTestSchema\",\n"
        + "              \"type\": \"object\",\n"
        + "              \"unevaluatedProperties\": false\n"
        + "            }\n";
    JsonSchema jsonSchema = new JsonSchema(schema);
    String json = " {\n"
        + "              \"street_address\": \"1600 Pennsylvania Avenue NW\",\n"
        + "              \"city\": \"Washington\",\n"
        + "              \"state\": \"DC\",\n"
        + "              \"type\": \"residential\",\n"
        + "              \"department\": \"HR\"\n"
        + "            }\n";
    JsonNode data = new ObjectMapper().readTree(json);
    jsonSchema.validate(data);
  }

  @Test
  public void testRecursiveSchema() {
    String schema = "{\n"
        + "  \"$schema\": \"http://json-schema.org/draft-07/schema#\",\n"
        + "  \"$id\": \"task.schema.json\",\n"
        + "  \"title\": \"Task\",\n"
        + "  \"description\": \"A task\",\n"
        + "  \"type\": [\"null\", \"object\"],\n"
        + "  \"properties\": {\n"
        + "    \"parent\": {\n"
        + "        \"$ref\": \"task.schema.json\"\n"
        + "    },    \n"
        + "    \"title\": {\n"
        + "        \"description\": \"Task title\",\n"
        + "        \"type\": \"string\"\n"
        + "    }\n"
        + "  }\n"
        + "}";
    JsonSchema jsonSchema = new JsonSchema(schema);
    List<Difference> diff = SchemaDiff.compare(jsonSchema.rawSchema(), jsonSchema.rawSchema());
    assertEquals(0, diff.size());
  }

  @Test
  public void testRefWithReadOnly() {
    String schema = "{\n"
        + "    \"$schema\": \"https://json-schema.org/draft/2020-12/schema\",\n"
        + "    \"type\": \"object\",\n"
        + "    \"properties\": { \"incidentContext\": { \"$ref\": \"#/$defs/IncidentContext\" } },\n"
        + "    \"$defs\": {\n"
        + "      \"IncidentContext\": {\n"
        + "        \"type\": \"object\",\n"
        + "        \"properties\": { \"incidentInvolvedParties\": {\n"
        + "          \"type\": \"array\", \"items\": { \"$ref\": \"#/$defs/RelatedPerson\" } } }\n"
        + "      },\n"
        + "      \"RelatedPerson\": {\n"
        + "        \"type\": \"object\",\n"
        + "        \"properties\": { \"sanctionsCheckResult\": { \"readOnly\": true, \"$ref\": \"#/$defs/SanctionsCheckResult\" } },\n"
        + "        \"discriminator\": {\n"
        + "          \"propertyName\": \"relatedPersonType\",\n"
        + "          \"mapping\": { \"NaturalPerson\": \"#/$defs/NaturalPerson\", \"LegalPerson\": \"#/$defs/LegalPerson\" }\n"
        + "        }\n"
        + "      },\n"
        + "      \"NaturalPerson\": { \"type\": \"object\", \"allOf\": [], \"properties\": {} },\n"
        + "      \"LegalPerson\":   { \"type\": \"object\", \"allOf\": [], \"properties\": {} },\n"
        + "      \"SanctionsCheckResult\": { \"type\": \"object\", \"properties\": {} }\n"
        + "    }\n"
        + "  }";
    JsonSchema jsonSchema = new JsonSchema(schema);
    List<Difference> diff = SchemaDiff.compare(jsonSchema.rawSchema(), jsonSchema.rawSchema());
    assertEquals(0, diff.size());
  }

  @Test
  public void testParseSchema() {
    SchemaProvider jsonSchemaProvider = new JsonSchemaProvider();
    ParsedSchema parsedSchema = jsonSchemaProvider.parseSchemaOrElseThrow(
        new Schema(null, null, null, JsonSchema.TYPE, new ArrayList<>(), recordSchemaString), false, false);
    Optional<ParsedSchema> parsedSchemaOptional = jsonSchemaProvider.parseSchema(recordSchemaString,
            new ArrayList<>(), false, false);

    assertNotNull(parsedSchema.rawSchema());
    assertTrue(parsedSchemaOptional.isPresent());
  }

  @Test
  public void testParseSchemaDraft4() {
    String schemaString = "{\"$schema\":\"http://json-schema.org/draft-04/schema#\","
        + "\"title\":\"Test Obj\",\"type\":\"object\",\"additionalProperties\":false,"
        + "\"properties\":{\"prop\":{\"oneOf\":[{\"type\":\"null\",\"title\":\"Not included\"},"
        + "{\"type\":\"string\"}]}}}";
    SchemaProvider jsonSchemaProvider = new JsonSchemaProvider();
    ParsedSchema parsedSchema = jsonSchemaProvider.parseSchemaOrElseThrow(
        new Schema(null, null, null, JsonSchema.TYPE, new ArrayList<>(), schemaString), false, false);
    Optional<ParsedSchema> parsedSchemaOptional = jsonSchemaProvider.parseSchema(schemaString,
            new ArrayList<>(), false, false);

    assertNotNull(parsedSchema.rawSchema());
    assertTrue(parsedSchemaOptional.isPresent());
  }

  @Test(expected = IllegalArgumentException.class)
  public void testParseSchemaThrowException() {
    SchemaProvider jsonSchemaProvider = new JsonSchemaProvider();
    jsonSchemaProvider.parseSchemaOrElseThrow(
        new Schema(null, null, null, JsonSchema.TYPE, new ArrayList<>(), invalidSchemaString), false, false);
  }

  @Test
  public void testParseSchemaSuppressException() {
    SchemaProvider jsonSchemaProvider = new JsonSchemaProvider();
    Optional<ParsedSchema> parsedSchema = jsonSchemaProvider.parseSchema(invalidSchemaString,
            new ArrayList<>(), false, false);
    assertFalse(parsedSchema.isPresent());
  }

  @Test
  public void testSchemasDifferentFieldOrder() {
    String schema1 = "{\n"
        + "  \"title\": \"Person\",\n"
        + "  \"type\": \"object\",\n"
        + "  \"properties\": {\n"
        + "    \"lastName\": {\n"
        + "      \"type\": \"string\",\n"
        + "      \"description\": \"The person's last name.\"\n"
        + "    },\n"
        + "    \"firstName\": {\n"
        + "      \"type\": \"string\",\n"
        + "      \"description\": \"The person's first name.\"\n"
        + "    }\n" + "  }\n"
        + "}";
    String schema2 = "{\n"
        + "  \"title\": \"Person\",\n"
        + "  \"type\": \"object\",\n"
        + "  \"properties\": {\n"
        + "    \"firstName\": {\n"
        + "      \"type\": \"string\",\n"
        + "      \"description\": \"The person's first name.\"\n"
        + "    },\n"
        + "    \"lastName\": {\n"
        + "      \"type\": \"string\",\n"
        + "      \"description\": \"The person's last name.\"\n"
        + "    }\n" + "  }\n"
        + "}";
    JsonSchema jsonSchema1 = new JsonSchema(schema1);
    JsonSchema jsonSchema2 = new JsonSchema(schema2);
    assertNotEquals(jsonSchema1, jsonSchema2);
  }

  @Test
  public void testBasicAddAndRemoveTags() {
    String schemaString = "{\n" +
      "  \"$schema\": \"http://json-schema.org/draft-07/schema#\",\n" +
      "  \"$id\": \"http://example.com/myURI.schema.json\",\n" +
      "  \"title\": \"SampleRecord\",\n" +
      "  \"description\": \"Sample schema to help you get started.\",\n" +
      "  \"type\": \"object\",\n" +
      "  \"additionalProperties\": false,\n" +
      "  \"properties\": {\n" +
      "    \"myfield1\": {\n" +
      "      \"type\": \"array\",\n" +
      "      \"items\": {\n" +
      "        \"type\": \"object\",\n" +
      "        \"title\": \"arrayRecord\",\n" +
      "        \"properties\": {\n" +
      "          \"field1\" : {\n" +
      "            \"type\": \"string\"\n" +
      "          },\n" +
      "          \"field2\": {\n" +
      "            \"type\": \"number\"\n" +
      "          }\n" +
      "        }\n" +
      "      }\n" +
      "    },\n" +
      "    \"myfield2\": {\n" +
      "      \"allOf\": [\n" +
      "        { \"type\": \"string\" },\n" +
      "        { \"type\": \"object\",\n" +
      "          \"title\": \"nestedUnion\",\n" +
      "          \"properties\": {\n" +
      "            \"nestedUnionField1\": { \"type\": \"boolean\"},\n" +
      "            \"nestedUnionField2\": { \"type\": \"number\"}\n" +
      "          }\n" +
      "        }\n" +
      "      ]\n" +
      "    },\n" +
      "    \"myfield3\": {\n" +
      "      \"not\": {\n" +
      "        \"type\": \"object\",\n" +
      "        \"title\": \"nestedNot\",\n" +
      "        \"properties\": {\n" +
      "          \"nestedNotField1\": { \"type\": \"boolean\"},\n" +
      "          \"nestedNotField2\": { \"type\": \"string\"}\n" +
      "        }\n" +
      "      }\n" +
      "    },\n" +
      "    \"myfield4\": { \"enum\": [\"red\", \"amber\", \"green\"]}\n" +
      "  }\n" +
      "}";

    String addedTagSchema = "{\n" +
      "  \"$schema\": \"http://json-schema.org/draft-07/schema#\",\n" +
      "  \"$id\": \"http://example.com/myURI.schema.json\",\n" +
      "  \"title\": \"SampleRecord\",\n" +
      "  \"description\": \"Sample schema to help you get started.\",\n" +
      "  \"type\": \"object\",\n" +
      "  \"additionalProperties\": false,\n" +
      "  \"properties\": {\n" +
      "    \"myfield1\": {\n" +
      "      \"type\": \"array\",\n" +
      "      \"items\": {\n" +
      "        \"type\": \"object\",\n" +
      "        \"title\": \"arrayRecord\",\n" +
      "        \"properties\": {\n" +
      "          \"field1\" : {\n" +
      "            \"type\": \"string\",\n" +
      "            \"confluent:tags\": [ \"PII\" ]\n" +
      "          },\n" +
      "          \"field2\": {\n" +
      "            \"type\": \"number\"\n" +
      "          }\n" +
      "        },\n" +
      "        \"confluent:tags\": [ \"record\" ]\n" +
      "      }\n" +
      "    },\n" +
      "    \"myfield2\": {\n" +
      "      \"allOf\": [\n" +
      "        { \"type\": \"string\" },\n" +
      "        { \"type\": \"object\",\n" +
      "          \"title\": \"nestedUnion\",\n" +
      "          \"properties\": {\n" +
      "            \"nestedUnionField1\": { \"type\": \"boolean\"},\n" +
      "            \"nestedUnionField2\": { \n" +
      "              \"type\": \"number\", \n" +
      "              \"confluent:tags\": [ \"PII\" ]\n" +
      "            }\n" +
      "          },\n" +
      "          \"confluent:tags\": [ \"record\" ]\n" +
      "        }\n" +
      "      ]\n" +
      "    },\n" +
      "    \"myfield3\": {\n" +
      "      \"not\": {\n" +
      "        \"type\": \"object\",\n" +
      "        \"title\": \"nestedNot\",\n" +
      "        \"properties\": {\n" +
      "          \"nestedNotField1\": { \"type\": \"boolean\" },\n" +
      "          \"nestedNotField2\": {\n" +
      "            \"type\": \"string\",\n" +
      "            \"confluent:tags\": [ \"PII\" ]\n" +
      "          }\n" +
      "        },\n" +
      "        \"confluent:tags\": [ \"record\" ]\n" +
      "      }\n" +
      "    },\n" +
      "    \"myfield4\": { \n" +
      "      \"enum\": [\"red\", \"amber\", \"green\"],\n" +
      "      \"confluent:tags\": [ \"PII\" ]\n" +
      "    }\n" +
      "  }\n" +
      "}\n";

    JsonSchema schema = new JsonSchema(schemaString);
    JsonSchema expectSchema = new JsonSchema(addedTagSchema);
    Map<SchemaEntity, Set<String>> tags = new HashMap<>();
    tags.put(new SchemaEntity("object.myfield1.array.object.field1",
      SchemaEntity.EntityType.SR_FIELD),
      Collections.singleton("PII"));
    tags.put(new SchemaEntity("object.myfield2.allof.0.object.nestedUnionField2",
        SchemaEntity.EntityType.SR_FIELD),
      Collections.singleton("PII"));
    tags.put(new SchemaEntity("object.myfield3.not.object.nestedNotField2",
        SchemaEntity.EntityType.SR_FIELD),
      Collections.singleton("PII"));
    tags.put(new SchemaEntity("object.myfield4",
        SchemaEntity.EntityType.SR_FIELD),
      Collections.singleton("PII"));
    tags.put(new SchemaEntity("object.myfield1.array.object",
        SchemaEntity.EntityType.SR_RECORD),
      Collections.singleton("record"));
    tags.put(new SchemaEntity("object.myfield2.allof.0.object",
        SchemaEntity.EntityType.SR_RECORD),
      Collections.singleton("record"));
    tags.put(new SchemaEntity("object.myfield3.not.object",
        SchemaEntity.EntityType.SR_RECORD),
      Collections.singleton("record"));

    ParsedSchema resultSchema = schema.copy(tags, Collections.emptyMap());
    assertEquals(expectSchema.canonicalString(), resultSchema.canonicalString());
    assertEquals(ImmutableSet.of("record", "PII"), resultSchema.inlineTags());
    Map<SchemaEntity, Set<String>> expectedTags = new HashMap<>(tags);
    assertEquals(expectedTags, resultSchema.inlineTaggedEntities());

    resultSchema = resultSchema.copy(Collections.emptyMap(), tags);
    assertEquals(schema.canonicalString(), resultSchema.canonicalString());
    assertEquals(ImmutableSet.of(), resultSchema.inlineTags());

    Map<String, Set<String>> pathTags =
        Collections.singletonMap("some.path", Collections.singleton("EXTERNAL"));
    Metadata metadata = new Metadata(pathTags, null, null);
    resultSchema = resultSchema.copy(metadata, null);
    assertEquals(ImmutableSet.of("EXTERNAL"), resultSchema.tags());
  }

  @Test
  public void testAddBeforeRemoveTags() {
    String schemaString = "{\n" +
      "  \"$schema\": \"http://json-schema.org/draft-07/schema#\",\n" +
      "  \"title\": \"SampleRecord\",\n" +
      "  \"type\": \"object\",\n" +
      "  \"properties\": {\n" +
      "    \"myfield1\": {\n" +
      "      \"type\": \"string\",\n" +
      "      \"confluent:tags\": [ \"EXISTING\" ]\n" +
      "    }\n" +
      "  }\n" +
      "}";

    JsonSchema schema = new JsonSchema(schemaString);
    SchemaEntity fieldEntity = new SchemaEntity("object.myfield1",
        SchemaEntity.EntityType.SR_FIELD);

    // Use same tag "OVERLAP" in both add and remove, plus "EXISTING" in remove
    Map<SchemaEntity, Set<String>> tagsToAdd = new HashMap<>();
    tagsToAdd.put(fieldEntity, ImmutableSet.of("OVERLAP", "NEW"));
    Map<SchemaEntity, Set<String>> tagsToRemove = new HashMap<>();
    tagsToRemove.put(fieldEntity, ImmutableSet.of("OVERLAP", "EXISTING"));

    // addBeforeRemove=true: add then remove, so OVERLAP is removed (remove wins)
    ParsedSchema resultAddFirst = schema.copy(tagsToAdd, tagsToRemove, true);
    Map<SchemaEntity, Set<String>> expectedAddFirst = new HashMap<>();
    expectedAddFirst.put(fieldEntity, ImmutableSet.of("NEW"));
    assertEquals(expectedAddFirst, resultAddFirst.inlineTaggedEntities());

    // addBeforeRemove=false: remove then add, so OVERLAP is added (add wins)
    ParsedSchema resultRemoveFirst = schema.copy(tagsToAdd, tagsToRemove, false);
    Map<SchemaEntity, Set<String>> expectedRemoveFirst = new HashMap<>();
    expectedRemoveFirst.put(fieldEntity, ImmutableSet.of("OVERLAP", "NEW"));
    assertEquals(expectedRemoveFirst, resultRemoveFirst.inlineTaggedEntities());
  }

  @Test
  // https://confluentinc.atlassian.net/browse/DGS-23701
  public void testComparatorWithCircularRef() {
    // Regression test: sorting a CombinedSchema (oneOf) whose subschemas are
    // ReferenceSchema objects pointing back to the parent used to cause
    // StackOverflowError in JsonSchemaComparator
    // Build a oneOf with self-referencing $ref:"#" to simulate the circular
    // schemas created by JsonSchema.replaceRefs() during tag extraction.
    org.everit.json.schema.Schema circularSchema = org.everit.json.schema.loader.SchemaLoader
        .builder()
        .schemaJson(new org.json.JSONObject("{"
            + "\"oneOf\": ["
            + "  {\"$ref\": \"#\"},"
            + "  {\"$ref\": \"#\"}"
            + "]"
            + "}"))
        .build().load().build();
    List<org.everit.json.schema.Schema> schemas = Arrays.asList(circularSchema, circularSchema);
    schemas.sort(new JsonSchemaComparator());
    assertEquals(0, new JsonSchemaComparator().compare(circularSchema, circularSchema));
  }

  @Test
  public void testComparatorOrderingOnAcyclicSchemas() {
    JsonSchema schema = new JsonSchema("{"
        + "\"definitions\": {"
        + "  \"a\": {\"type\": \"array\", \"items\": {\"$ref\": \"#/definitions/b\"}},"
        + "  \"b\": {\"oneOf\": [{\"type\": \"string\"}, {\"enum\": [\"x\", \"y\"]}]}"
        + "},"
        + "\"anyOf\": ["
        + "  {\"$ref\": \"#/definitions/a\"},"
        + "  {\"$ref\": \"#/definitions/b\"},"
        + "  {\"type\": \"string\", \"title\": \"t\"},"
        + "  {\"type\": \"string\"},"
        + "  {\"const\": 1},"
        + "  {\"not\": {\"type\": \"null\"}},"
        + "  {\"if\": {\"type\": \"string\"}, \"then\": {\"$ref\": \"#/definitions/a\"}},"
        + "  {\"type\": \"object\", \"properties\": {\"p\": {}}, \"required\": [\"p\"]},"
        + "  {\"allOf\": [{\"$ref\": \"#/definitions/b\"}, {\"type\": \"number\"}]},"
        + "  {\"type\": \"array\", \"items\": {\"type\": \"null\"}},"
        + "  {\"type\": \"array\"}"
        + "]}");
    assertConsistentOrdering(rootSubschemas(schema));
  }

  @Test
  public void testComparatorWithMutuallyRecursiveRefs() {
    JsonSchema schema = new JsonSchema("{"
        + "\"definitions\": {"
        + "  \"a\": {\"anyOf\": [{\"$ref\": \"#/definitions/b\"}, {\"type\": \"null\"}]},"
        + "  \"b\": {\"anyOf\": [{\"$ref\": \"#/definitions/a\"}, {\"type\": \"null\"}]}"
        + "},"
        + "\"anyOf\": [{\"$ref\": \"#/definitions/a\"}, {\"$ref\": \"#/definitions/b\"}]"
        + "}");
    assertConsistentOrdering(rootSubschemas(schema));
    assertNotNull(schema.inlineTaggedEntities());
  }

  @Test
  public void testComparatorWithSiblingRefCycle() {
    String schemaString = "{\"oneOf\": [{\"$ref\": \"#/oneOf/1\"}, {\"$ref\": \"#/oneOf/0\"}]}";
    JsonSchema schema = new JsonSchema(schemaString);
    assertConsistentOrdering(rootSubschemas(schema));
    assertNotNull(schema.inlineTaggedEntities());

    JsonNode node1 = schema.toJsonNode();
    JsonNode node2 = schema.toJsonNode().deepCopy();
    assertEquals(0, new JsonNodeComparator().compare(node1, node2));
  }

  @Test(timeout = 10000)
  public void testComparatorWithDenseRefCycle() {
    // Each definition refers to every definition, so the reference graph is dense and cyclic.
    int n = 40;
    StringBuilder defs = new StringBuilder();
    StringBuilder anyOf = new StringBuilder();
    for (int i = 0; i < n; i++) {
      if (i > 0) {
        defs.append(",");
        anyOf.append(",");
      }
      defs.append("\"d").append(i).append("\": {\"anyOf\": [");
      for (int j = 0; j < n; j++) {
        if (j > 0) {
          defs.append(",");
        }
        defs.append("{\"$ref\": \"#/definitions/d").append(j).append("\"}");
      }
      defs.append("]}");
      anyOf.append("{\"$ref\": \"#/definitions/d").append(i).append("\"}");
    }
    JsonSchema schema =
        new JsonSchema("{\"definitions\": {" + defs + "}, \"anyOf\": [" + anyOf + "]}");
    assertConsistentOrdering(rootSubschemas(schema));
    assertNotNull(schema.inlineTaggedEntities());
  }

  @Test
  public void testComparatorWithDeeplyNestedRefCycle() {
    // Each definition nests the next reference, wrapping around, 20 levels deep, so comparisons
    // run past the direct-recursion depth. Kept shallow enough for the schema loader, which
    // follows the references recursively, to fit in a default thread stack.
    int n = 4;
    StringBuilder defs = new StringBuilder();
    for (int i = 0; i < n; i++) {
      if (i > 0) {
        defs.append(",");
      }
      String nested = "{\"$ref\": \"#/definitions/d" + ((i + 1) % n) + "\"}";
      for (int k = 0; k < 20; k++) {
        nested = "{\"anyOf\": [" + nested + ", {\"type\": \"null\"}]}";
      }
      defs.append("\"d").append(i).append("\": ").append(nested);
    }
    JsonSchema schema = new JsonSchema("{\"definitions\": {" + defs + "},"
        + "\"anyOf\": [{\"$ref\": \"#/definitions/d0\"}, {\"$ref\": \"#/definitions/d1\"}]}");
    assertConsistentOrdering(rootSubschemas(schema));
    assertNotNull(schema.inlineTaggedEntities());
  }

  @Test(timeout = 10000)
  public void testComparatorWithDeeplyNestedCombinedSchemas() {
    // Each level is an anyOf of the deeper levels and a short look-alike, with no references.
    // Comparing the two sorts the deep member's subschemas again unless sorted lists are reused,
    // which multiplies the work at every level. 70 levels is past the direct-recursion depth.
    for (int levels : new int[] {40, 70}) {
      String nested = "{\"type\": \"string\"}";
      for (int level = 0; level < levels; level++) {
        String lookAlike = "{\"type\": \"number\"}";
        for (int k = 0; k < Math.min(3, level); k++) {
          lookAlike = "{\"anyOf\": [" + lookAlike + ", {\"type\": \"number\"}]}";
        }
        nested = "{\"anyOf\": [" + nested + ", " + lookAlike + "]}";
      }
      JsonSchema schema = new JsonSchema(nested);
      assertConsistentOrdering(rootSubschemas(schema));
      assertNotNull(schema.inlineTaggedEntities());
    }
  }

  @Test
  public void testComparatorFollowsAcyclicRefs() {
    // The two members differ only at the end of 50 acyclic reference hops, past the
    // direct-recursion depth.
    int n = 50;
    StringBuilder defs = new StringBuilder();
    for (String chain : new String[] {"a", "b"}) {
      for (int i = 0; i < n; i++) {
        if (defs.length() > 0) {
          defs.append(",");
        }
        String next = i + 1 < n
            ? "{\"$ref\": \"#/definitions/" + chain + (i + 1) + "\"}"
            : "{\"type\": \"" + (chain.equals("a") ? "null" : "string") + "\"}";
        defs.append("\"").append(chain).append(i).append("\": {\"type\": \"array\", \"items\": ")
            .append(next).append("}");
      }
    }
    JsonSchema schema = new JsonSchema("{\"definitions\": {" + defs + "},"
        + "\"anyOf\": [{\"$ref\": \"#/definitions/a0\"}, {\"$ref\": \"#/definitions/b0\"}]}");
    List<org.everit.json.schema.Schema> subschemas = rootSubschemas(schema);
    JsonSchemaComparator comparator = new JsonSchemaComparator();
    assertTrue(comparator.compare(subschemas.get(0), subschemas.get(1)) < 0);
    assertTrue(comparator.compare(subschemas.get(1), subschemas.get(0)) > 0);
    assertConsistentOrdering(subschemas);
  }

  @Test
  public void testComparatorKeepsStructuralOrderAcrossRefCycles() {
    // The items of "cyclic" refer back to it; the items of "finite" refer to a schema that ends.
    // Comparing them still terminates by structure two levels down (null items sort before
    // reference items), and that order must be kept.
    JsonSchema schema = new JsonSchema("{"
        + "\"definitions\": {"
        + "  \"cyclic\": {\"type\": \"array\", \"items\": {\"$ref\": \"#/definitions/cyclic\"}},"
        + "  \"finite\": {\"type\": \"array\", \"items\": {\"$ref\": \"#/definitions/leaf\"}},"
        + "  \"leaf\": {\"type\": \"array\", \"items\": {\"type\": \"null\"}}"
        + "},"
        + "\"anyOf\": [{\"$ref\": \"#/definitions/cyclic\"}, {\"$ref\": \"#/definitions/finite\"}]"
        + "}");
    List<org.everit.json.schema.Schema> subschemas = rootSubschemas(schema);
    JsonSchemaComparator comparator = new JsonSchemaComparator();
    assertTrue(comparator.compare(subschemas.get(1), subschemas.get(0)) < 0);
    assertTrue(comparator.compare(subschemas.get(0), subschemas.get(1)) > 0);
    assertConsistentOrdering(subschemas);
  }

  @Test
  public void testComparatorWithNonConvergingRefCycle() {
    // Comparing these members by successively deeper truncations never settles on one order.
    JsonSchema schema = new JsonSchema("{"
        + "\"definitions\": {"
        + "  \"d0\": {\"anyOf\": [{\"$ref\": \"#/definitions/d1\"}, {\"$ref\": \"#/definitions/d2\"}]},"
        + "  \"d1\": {\"oneOf\": [{\"$ref\": \"#/definitions/d1\"}]},"
        + "  \"d2\": {\"anyOf\": [{\"$ref\": \"#/definitions/d0\"}, "
        + "{\"type\": \"string\", \"title\": \"t1\"}]}"
        + "},"
        + "\"anyOf\": [{\"not\": {\"not\": {\"$ref\": \"#/definitions/d2\"}}}, "
        + "{\"not\": {\"not\": {\"$ref\": \"#/definitions/d0\"}}}]"
        + "}");
    List<org.everit.json.schema.Schema> subschemas = rootSubschemas(schema);
    assertConsistentOrdering(subschemas);
    assertNotNull(schema.inlineTaggedEntities());
  }

  @Test
  public void testComparatorIsConsistentOnCyclicRefs() {
    String[] members = {
        "{\"anyOf\": [{\"$ref\": \"#/definitions/d0\"}, {\"$ref\": \"#/definitions/d2\"}]}",
        "{\"$ref\": \"#/definitions/d1\"}",
        "{\"type\": \"array\", \"items\": {\"type\": \"array\", \"items\": {\"type\": \"string\"}}}",
        "{\"type\": \"array\", \"items\": {\"$ref\": \"#/definitions/d1\"}}",
        "{\"$ref\": \"#/definitions/d3\"}",
        "{\"type\": \"string\", \"title\": \"t0\"}",
        "{\"$ref\": \"#/definitions/d2\"}"
    };
    StringBuilder anyOf = new StringBuilder();
    for (int i = 0; i < 6 * members.length; i++) {
      if (i > 0) {
        anyOf.append(",");
      }
      anyOf.append(members[i % members.length]);
    }
    JsonSchema schema = new JsonSchema("{"
        + "\"definitions\": {"
        + "  \"d0\": {\"anyOf\": [{\"$ref\": \"#/definitions/d2\"}, {\"$ref\": \"#/definitions/d1\"}]},"
        + "  \"d1\": {\"anyOf\": [{\"$ref\": \"#/definitions/d2\"}, {\"type\": \"string\"}]},"
        + "  \"d2\": {\"anyOf\": [{\"$ref\": \"#/definitions/d3\"}, {\"$ref\": \"#/definitions/d1\"}]},"
        + "  \"d3\": {\"anyOf\": [{\"$ref\": \"#/definitions/d0\"}, {\"$ref\": \"#/definitions/d3\"}]}"
        + "},"
        + "\"anyOf\": [" + anyOf + "]}");
    List<org.everit.json.schema.Schema> subschemas = rootSubschemas(schema);
    assertConsistentOrdering(subschemas);
    subschemas.sort(new JsonSchemaComparator());
    assertNotNull(schema.inlineTaggedEntities());
  }

  /**
   * Asserts that the comparator is antisymmetric and transitive over {@code schemas}, and that
   * comparing by direct recursion and comparing iteratively give the same results.
   */
  private static void assertConsistentOrdering(List<org.everit.json.schema.Schema> schemas) {
    JsonSchemaComparator comparator = new JsonSchemaComparator();
    JsonSchemaComparator iterative = new JsonSchemaComparator(0);
    int n = schemas.size();
    int[][] cmp = new int[n][n];
    for (int i = 0; i < n; i++) {
      for (int j = 0; j < n; j++) {
        cmp[i][j] = Integer.signum(comparator.compare(schemas.get(i), schemas.get(j)));
        assertEquals(cmp[i][j],
            Integer.signum(iterative.compare(schemas.get(i), schemas.get(j))));
      }
    }
    for (int i = 0; i < n; i++) {
      for (int j = 0; j < n; j++) {
        assertEquals(-cmp[j][i], cmp[i][j]);
        for (int k = 0; k < n; k++) {
          if (cmp[i][j] <= 0 && cmp[j][k] <= 0) {
            assertTrue(cmp[i][k] <= 0);
          }
        }
      }
    }
  }

  private static List<org.everit.json.schema.Schema> rootSubschemas(JsonSchema schema) {
    return new ArrayList<>(
        ((org.everit.json.schema.CombinedSchema) schema.rawSchema()).getSubschemas());
  }

  @Test
  public void testInlineTagsForRefInArray() {
    String schemaString = "{\n"
        + "  \"definitions\": {\n"
        + "    \"MetricData\": {\n"
        + "      \"additionalProperties\": false,\n"
        + "      \"properties\": {\n"
        + "        \"name\": {\n"
        + "          \"oneOf\": [\n"
        + "            {\n"
        + "              \"title\": \"Not included\",\n"
        + "              \"type\": \"null\"\n"
        + "            },\n"
        + "            {\n"
        + "              \"type\": \"string\"\n"
        + "            }\n"
        + "          ],\n"
        + "          \"confluent:tags\": [ \"PII\" ]\n"
        + "        },\n"
        + "        \"value\": {\n"
        + "          \"oneOf\": [\n"
        + "            {\n"
        + "              \"title\": \"Not included\",\n"
        + "              \"type\": \"null\"\n"
        + "            },\n"
        + "            {\n"
        + "              \"type\": \"string\"\n"
        + "            }\n"
        + "          ]\n"
        + "        }\n"
        + "      },\n"
        + "      \"type\": \"object\"\n"
        + "    },\n"
        + "    \"SensorData\": {\n"
        + "      \"additionalProperties\": false,\n"
        + "      \"properties\": {\n"
        + "        \"metricData\": {\n"
        + "          \"oneOf\": [\n"
        + "            {\n"
        + "              \"title\": \"Not included\",\n"
        + "              \"type\": \"null\"\n"
        + "            },\n"
        + "            {\n"
        + "              \"items\": {\n"
        + "                \"$ref\": \"#/definitions/MetricData\"\n"
        + "              },\n"
        + "              \"type\": \"array\"\n"
        + "            }\n"
        + "          ]\n"
        + "        }\n"
        + "      },\n"
        + "      \"type\": \"object\"\n"
        + "    }\n"
        + "  },\n"
        + "  \"properties\": {\n"
        + "    \"sensorData\": {\n"
        + "      \"oneOf\": [\n"
        + "        {\n"
        + "          \"title\": \"Not included\",\n"
        + "          \"type\": \"null\"\n"
        + "        },\n"
        + "        {\n"
        + "          \"items\": {\n"
        + "            \"$ref\": \"#/definitions/SensorData\"\n"
        + "          },\n"
        + "          \"type\": \"array\"\n"
        + "        }\n"
        + "      ]\n"
        + "    }\n"
        + "  },\n"
        + "  \"type\": \"object\"\n"
        + "}\n";
    JsonSchema schema = new JsonSchema(schemaString);

    Map<SchemaEntity, Set<String>> tags = new HashMap<>();
    tags.put(new SchemaEntity("object.definitions.MetricData.object.name",
            SchemaEntity.EntityType.SR_FIELD),
        Collections.singleton("PII"));
    Map<SchemaEntity, Set<String>> expectedTags = new HashMap<>(tags);
    assertEquals(expectedTags, schema.inlineTaggedEntities());
  }

  @Test
  public void testInlineTagsForNullInArray() {
    String s = "{\n"
        + "  \"$id\": \"http://example.com/myURI.schema.json\",\n"
        + "  \"$schema\": \"http://json-schema.org/draft-07/schema#\",\n"
        + "  \"additionalProperties\": false,\n"
        + "  \"description\": \"Sample schema to help you get started.\",\n"
        + "  \"definitions\": {\n"
        + "    \"banana\": {\n"
        + "      \"type\": \"string\",\n"
        + "      \"enum\": [\"a\", \"b\", null]\n"
        + "    }\n"
        + "  },\n"
        + "  \"properties\": {\n"
        + "    \"f1\": {\n"
        + "      \"$ref\": \"#/definitions/banana\",\n"
        + "      \"confluent:tags\": [ \"PII\" ]\n"
        + "    }\n"
        + "  },\n"
        + "  \"title\": \"SampleRecord\",\n"
        + "  \"type\": \"object\"\n"
        + "}";
    JsonSchema schema = new JsonSchema(s);

    Map<SchemaEntity, Set<String>> tags = new HashMap<>();
    tags.put(new SchemaEntity("object.f1",
            SchemaEntity.EntityType.SR_FIELD),
        Collections.singleton("PII"));
    Map<SchemaEntity, Set<String>> expectedTags = new HashMap<>(tags);
    assertEquals(expectedTags, schema.inlineTaggedEntities());
  }

  @Test
  public void testNestedCombinedSchemasDraft_2020_12() {
    String schemaString = "{\n" +
        "  \"$schema\": \"https://json-schema.org/draft/2020-12/schema\",\n" +
        "  \"$id\": \"http://example.com/myURI.schema.json\",\n" +
        "  \"title\": \"SampleRecord\",\n" +
        "  \"description\": \"Sample schema to help you get started.\",\n" +
        "  \"type\": \"object\",\n" +
        "  \"additionalProperties\": false,\n" +
        "  \"properties\": {\n" +
        "    \"myfield1\": {\n" +
        "      \"type\": \"array\",\n" +
        "      \"items\": {\n" +
        "        \"type\": \"object\",\n" +
        "        \"title\": \"arrayRecord\",\n" +
        "        \"properties\": {\n" +
        "          \"field1\" : {\n" +
        "            \"type\": \"string\",\n" +
        "            \"confluent:tags\": [ \"PII\" ]\n" +
        "          },\n" +
        "          \"field2\": {\n" +
        "            \"type\": \"number\"\n" +
        "          }\n" +
        "        }\n" +
        "      }\n" +
        "    },\n" +
        "    \"myfield2\": {\n" +
        "      \"allOf\": [\n" +
        "        { \"type\": \"string\" },\n" +
        "        { \"type\": \"object\",\n" +
        "          \"title\": \"nestedUnion\",\n" +
        "          \"properties\": {\n" +
        "            \"nestedUnionField1\": { \"type\": \"boolean\"},\n" +
        "            \"nestedUnionField2\": { \"type\": \"number\"}\n" +
        "          }\n" +
        "        },\n" +
        "        {\n" +
        "          \"oneOf\": [\n" +
        "            {\n" +
        "              \"title\": \"Not included\",\n" +
        "              \"type\": \"null\"\n" +
        "            },\n" +
        "            {\n" +
        "              \"type\": \"string\"\n" +
        "            }\n" +
        "          ]\n" +
        "        }\n" +
        "      ]\n" +
        "    }\n" +
        "  }\n" +
        "}";
    JsonSchema schema = new JsonSchema(schemaString);

    Map<SchemaEntity, Set<String>> tags = new HashMap<>();
    tags.put(new SchemaEntity("object.myfield1.array.object.field1",
            SchemaEntity.EntityType.SR_FIELD),
        Collections.singleton("PII"));
    Map<SchemaEntity, Set<String>> expectedTags = new HashMap<>(tags);
    assertEquals(expectedTags, schema.inlineTaggedEntities());
  }

  @Test
  public void testAddTagsToConditional() {
    String schemaString = "{\n" +
      "  \"else\": {\n" +
      "    \"properties\": {\n" +
      "      \"postal_code\": {\n" +
      "        \"pattern\": \"[A-Z][0-9][A-Z] [0-9][A-Z][0-9]\"\n" +
      "      }\n" +
      "    }\n" +
      "  },\n" +
      "  \"if\": {\n" +
      "    \"properties\": {\n" +
      "      \"country\": {\n" +
      "        \"const\": \"United States of America\"\n" +
      "      }\n" +
      "    }\n" +
      "  },\n" +
      "  \"properties\": {\n" +
      "    \"country\": {\n" +
      "      \"default\": \"United States of America\",\n" +
      "      \"enum\": [\n" +
      "        \"United States of America\",\n" +
      "        \"Canada\"\n" +
      "      ]\n" +
      "    },\n" +
      "    \"street_address\": {\n" +
      "      \"type\": \"string\"\n" +
      "    }\n" +
      "  },\n" +
      "  \"then\": {\n" +
      "    \"properties\": {\n" +
      "      \"postal_code\": {\n" +
      "        \"pattern\": \"[0-9]{5}(-[0-9]{4})?\"\n" +
      "      }\n" +
      "    }\n" +
      "  },\n" +
      "  \"type\": \"object\"\n" +
      "}\n";

    String addedTagSchema = "{\n" +
      "  \"else\": {\n" +
      "    \"properties\": {\n" +
      "      \"postal_code\": {\n" +
      "        \"pattern\": \"[A-Z][0-9][A-Z] [0-9][A-Z][0-9]\",\n" +
      "        \"confluent:tags\": [ \"testConditional\" ]\n" +
      "      }\n" +
      "    }\n" +
      "  },\n" +
      "  \"if\": {\n" +
      "    \"properties\": {\n" +
      "      \"country\": {\n" +
      "        \"const\": \"United States of America\"\n" +
      "      }\n" +
      "    },\n" +
      "    \"confluent:tags\": [ \"record\" ]\n" +
      "  },\n" +
      "  \"properties\": {\n" +
      "    \"country\": {\n" +
      "      \"default\": \"United States of America\",\n" +
      "      \"enum\": [\n" +
      "        \"United States of America\",\n" +
      "        \"Canada\"\n" +
      "      ],\n" +
      "      \"confluent:tags\": [ \"testConditional\" ]\n" +
      "    },\n" +
      "    \"street_address\": {\n" +
      "      \"type\": \"string\"\n" +
      "    }\n" +
      "  },\n" +
      "  \"then\": {\n" +
      "    \"properties\": {\n" +
      "      \"postal_code\": {\n" +
      "        \"pattern\": \"[0-9]{5}(-[0-9]{4})?\"\n" +
      "      }\n" +
      "    }\n" +
      "  },\n" +
      "  \"type\": \"object\",\n" +
      "  \"confluent:tags\": [ \"record\" ]\n" +
      "}\n";

    JsonSchema schema = new JsonSchema(schemaString);
    JsonSchema expectSchema = new JsonSchema(addedTagSchema);
    Map<SchemaEntity, Set<String>> tags = new HashMap<>();
    tags.put(new SchemaEntity("allof.0.conditional.else.object.postal_code",
      SchemaEntity.EntityType.SR_FIELD),
      Collections.singleton("testConditional"));
    tags.put(new SchemaEntity("allof.1.object.country",
        SchemaEntity.EntityType.SR_FIELD),
      Collections.singleton("testConditional"));
    tags.put(new SchemaEntity("allof.1.object",
        SchemaEntity.EntityType.SR_RECORD),
      Collections.singleton("record"));
    tags.put(new SchemaEntity("allof.0.conditional.if.object",
        SchemaEntity.EntityType.SR_RECORD),
      Collections.singleton("record"));

    ParsedSchema resultSchema = schema.copy(tags, Collections.emptyMap());
    assertEquals(expectSchema.canonicalString(), resultSchema.canonicalString());
    assertEquals(ImmutableSet.of("record", "testConditional"), resultSchema.inlineTags());
  }

  @Test
  public void testAddTagToRecursiveSchema() {
    String schema = "{\n" +
      "  \"$id\": \"task.schema.json\",\n" +
      "  \"$schema\": \"http://json-schema.org/draft-07/schema#\",\n" +
      "  \"description\": \"A task\",\n" +
      "  \"properties\": {\n" +
      "    \"parent\": {\n" +
      "      \"$ref\": \"task.schema.json\",\n" +
      "      \"confluent:tags\": [ \"testRecursive\" ]\n" +
      "    },\n" +
      "    \"title\": {\n" +
      "      \"description\": \"Task title\",\n" +
      "      \"type\": \"string\"\n" +
      "    }\n" +
      "  },\n" +
      "  \"title\": \"Task\",\n" +
      "  \"type\": [\n" +
      "    \"null\",\n" +
      "    \"object\"\n" +
      "  ]\n" +
      "}\n";

    String addedTagSchema = "{\n" +
      "  \"$id\": \"task.schema.json\",\n" +
      "  \"$schema\": \"http://json-schema.org/draft-07/schema#\",\n" +
      "  \"description\": \"A task\",\n" +
      "  \"properties\": {\n" +
      "    \"parent\": {\n" +
      "      \"$ref\": \"task.schema.json\",\n" +
      "      \"confluent:tags\": [ \"testRecursive\", \"PII\" ]\n" +
      "    },\n" +
      "    \"title\": {\n" +
      "      \"description\": \"Task title\",\n" +
      "      \"type\": \"string\"\n" +
      "    }\n" +
      "  },\n" +
      "  \"title\": \"Task\",\n" +
      "  \"type\": [\n" +
      "    \"null\",\n" +
      "    \"object\"\n" +
      "  ]\n" +
      "}\n";

    JsonSchema jsonSchema = new JsonSchema(schema);
    JsonSchema expectSchema = new JsonSchema(addedTagSchema);
    Map<SchemaEntity, Set<String>> tags = new HashMap<>();
    tags.put(new SchemaEntity("anyof.1.object.parent",
      SchemaEntity.EntityType.SR_FIELD),
      Collections.singleton("PII"));

    ParsedSchema resultSchema = jsonSchema.copy(tags, Collections.emptyMap());
    assertEquals(expectSchema.canonicalString(), resultSchema.canonicalString());
    assertEquals(ImmutableSet.of("testRecursive", "PII"), resultSchema.inlineTags());
  }

  @Test
  public void testAddTagToCompositeField() {
    String schema = "{\n" +
        "    \"$schema\": \"http://json-schema.org/draft-07/schema#\",\n" +
        "    \"title\": \"Customer\",\n" +
        "    \"type\": \"object\",\n" +
        "    \"additionalProperties\": false,\n" +
        "    \"properties\": {\n" +
        "        \"cc_details\": {\n" +
        "            \"oneOf\": [\n" +
        "                {\n" +
        "                    \"type\": \"null\",\n" +
        "                    \"title\": \"Not included\"\n" +
        "                },\n" +
        "                {\n" +
        "                    \"$ref\": \"#/definitions/CardDetails\"\n" +
        "                }\n" +
        "            ]\n" +
        "        }\n" +
        "    },\n" +
        "    \"definitions\": {\n" +
        "        \"Another.Details\": {\n" +
        "            \"additionalProperties\": false,\n" +
        "            \"properties\": {\n" +
        "              \"additional.field1\": {\n" +
        "                \"type\": \"string\"\n" +
        "              },\n" +
        "              \"field2\": {\n" +
        "                \"type\": \"number\"\n" +
        "              }\n" +
        "            },\n" +
        "            \"type\": \"object\"\n" +
        "          },\n" +
        "        \"CardDetails\": {\n" +
        "            \"type\": \"object\",\n" +
        "            \"additionalProperties\": false,\n" +
        "            \"properties\": {\n" +
        "                \"credit_card\": {\n" +
        "                    \"oneOf\": [\n" +
        "                        {\n" +
        "                            \"type\": \"null\",\n" +
        "                            \"title\": \"Not included\"\n" +
        "                        },\n" +
        "                        {\n" +
        "                            \"type\": \"string\"\n" +
        "                        }\n" +
        "                    ]\n" +
        "                }\n" +
        "            }\n" +
        "        }\n" +
        "    }\n" +
        "}";

    String addedTagSchema = "{\n" +
        "    \"$schema\": \"http://json-schema.org/draft-07/schema#\",\n" +
        "    \"title\": \"Customer\",\n" +
        "    \"type\": \"object\",\n" +
        "    \"additionalProperties\": false,\n" +
        "    \"properties\": {\n" +
        "        \"cc_details\": {\n" +
        "            \"oneOf\": [\n" +
        "                {\n" +
        "                    \"type\": \"null\",\n" +
        "                    \"title\": \"Not included\"\n" +
        "                },\n" +
        "                {\n" +
        "                    \"$ref\": \"#/definitions/CardDetails\"\n" +
        "                }\n" +
        "            ]\n" +
        "        }\n" +
        "    },\n" +
        "    \"definitions\": {\n" +
        "        \"Another.Details\": {\n" +
        "            \"additionalProperties\": false,\n" +
        "            \"properties\": {\n" +
        "              \"additional.field1\": {\n" +
        "                \"type\": \"string\",\n" +
        "                \"confluent:tags\": [ \"TEST2\" ]\n" +
        "              },\n" +
        "              \"field2\": {\n" +
        "                \"type\": \"number\"\n" +
        "              }\n" +
        "            },\n" +
        "            \"type\": \"object\"\n" +
        "          },\n" +
        "        \"CardDetails\": {\n" +
        "            \"type\": \"object\",\n" +
        "            \"additionalProperties\": false,\n" +
        "            \"properties\": {\n" +
        "                \"credit_card\": {\n" +
        "                    \"oneOf\": [\n" +
        "                        {\n" +
        "                            \"type\": \"null\",\n" +
        "                            \"title\": \"Not included\"\n" +
        "                        },\n" +
        "                        {\n" +
        "                            \"type\": \"string\"\n" +
        "                        }\n" +
        "                    ],\n" +
        "                    \"confluent:tags\": [ \"PII\" ]\n" +
        "                }\n" +
        "            },\n" +
        "            \"confluent:tags\": [ \"TEST3\" ]\n" +
        "        }\n" +
        "    }\n" +
        "}";

    JsonSchema jsonSchema = new JsonSchema(schema);
    JsonSchema expectSchema = new JsonSchema(addedTagSchema);
    Map<SchemaEntity, Set<String>> tags = new HashMap<>();
    tags.put(new SchemaEntity("object.definitions.CardDetails.object.credit_card",
            SchemaEntity.EntityType.SR_FIELD),
        Collections.singleton("PII"));
    tags.put(new SchemaEntity("object.definitions.Another.Details.object.additional.field1",
            SchemaEntity.EntityType.SR_FIELD),
        Collections.singleton("TEST2"));
    tags.put(new SchemaEntity("object.definitions.CardDetails.object",
            SchemaEntity.EntityType.SR_RECORD),
        Collections.singleton("TEST3"));

    ParsedSchema resultSchema = jsonSchema.copy(tags, Collections.emptyMap());
    assertEquals(expectSchema.canonicalString(), resultSchema.canonicalString());
    assertEquals(ImmutableSet.of("PII", "TEST2", "TEST3"), resultSchema.inlineTags());
  }

  @Test
  public void testBadFormat() throws Exception {
    String schema = "{\n"
        + "  \"$schema\": \"http://json-schema.org/draft-07/schema#\",\n"
        + "  \"$id\": \"task.schema.json\",\n"
        + "  \"title\": \"Task\",\n"
        + "  \"description\": \"A task\",\n"
        + "  \"type\": [\"null\", \"object\"],\n"
        + "  \"properties\": {\n"
        + "    \"parent\": {\n"
        + "        \"$ref\": \"task.schema.json\"\n"
        + "    },    \n"
        + "    \"title\": {\n"
        + "        \"description\": \"Task title\",\n"
        + "        \"type\": \"string\"\n"
        + "    }\n"
        + "  }\n"
        + "}";
    JsonSchema jsonSchema = new JsonSchema(schema);
    assertEquals(jsonSchema.canonicalString(), jsonSchema.formattedString("serialized"));
  }

  @Test
  public void testRestrictedFields() {
    String schema = "{\n"
        + "  \"$schema\": \"http://json-schema.org/draft-07/schema#\",\n"
        + "  \"$id\": \"task.schema.json\",\n"
        + "  \"title\": \"Task\",\n"
        + "  \"description\": \"A task\",\n"
        + "  \"type\": \"object\",\n"
        + "  \"properties\": {\n"
        + "    \"$id\": {\n"
        + "        \"type\": \"string\"\n"
        + "    },    \n"
        + "    \"$$title\": {\n"
        + "        \"description\": \"Task title\",\n"
        + "        \"type\": \"string\"\n"
        + "    },    \n"
        + "    \"status\": {\n"
        + "        \"type\": \"string\"\n"
        + "    }\n"
        + "  }\n"
        + "}";
    JsonSchema jsonSchema = new JsonSchema(schema);
    jsonSchema.validate(false);
    assertThrows(ValidationException.class, () -> jsonSchema.validate(true));
    String stringSchema = "{\n"
        + "  \"$schema\": \"http://json-schema.org/draft-07/schema#\",\n"
        + "  \"$id\": \"task.schema.json\",\n"
        + "  \"title\": \"Task\",\n"
        + "  \"description\": \"A task\",\n"
        + "  \"type\": \"object\",\n"
        + "  \"properties\": {\n"
        + "    \"$id\": {\n"
        + "        \"type\": \"string\"\n"
        + "    },    \n"
        + "    \"title\": {\n"
        + "        \"description\": \"Task title\",\n"
        + "        \"type\": \"string\"\n"
        + "    },    \n"
        + "    \"status\": {\n"
        + "        \"type\": \"string\"\n"
        + "    }\n"
        + "  }\n"
        + "}";
    JsonSchema validSchema = new JsonSchema(stringSchema);
    validSchema.validate(true);
  }

  @Test
  public void testMultiTypeSchemaDraft_2019_09() {
    String schema = "{ \n"
        + "  \"$schema\": \"https://json-schema.org/draft/2019-09/schema\",\n"
        + "  \"type\": \"object\",\n"
        + "  \"properties\": {\n"
        + "   \"object_details\": {\n"
        + "      \"additionalProperties\": true,\n"
        + "      \"properties\": {\n"
        + "        \"object_parents\": {\n"
        + "          \"items\": {\n"
        + "            \"properties\": {\n"
        + "              \"object_parents_file_location\": {\n"
        + "                \"type\": [\n"
        + "                  \"string\",\n"
        + "                  \"null\"\n"
        + "                ]\n"
        + "              },\n"
        + "              \"object_parents_id\": {\n"
        + "                \"type\": [\n"
        + "                  \"string\",\n"
        + "                  \"null\"\n"
        + "                ]\n"
        + "              }\n"
        + "            },\n"
        + "            \"type\": [\n"
        + "              \"object\",\n"
        + "              \"null\"\n"
        + "            ]\n"
        + "          },\n"
        + "          \"type\": [\n"
        + "            \"array\",\n"
        + "            \"null\"\n"
        + "          ]\n"
        + "        }\n"
        + "      }\n"
        + "    }\n"
        + "  }\n"
        + "}";
    JsonSchema jsonSchema = new JsonSchema(schema);
    JsonSchema jsonSchema2 = jsonSchema.copyIgnoringModernDialects();
    assertTrue(jsonSchema2.isBackwardCompatible(jsonSchema).isEmpty());
    assertTrue(jsonSchema.isBackwardCompatible(jsonSchema2).isEmpty());
  }

  @Test
  public void testMultiTypeSchemaDraft_2020_12() {
    String schema = "{ \n"
        + "  \"$schema\": \"https://json-schema.org/draft/2020-12/schema\",\n"
        + "  \"type\": \"object\",\n"
        + "  \"properties\": {\n"
        + "   \"object_details\": {\n"
        + "      \"additionalProperties\": true,\n"
        + "      \"properties\": {\n"
        + "        \"object_parents\": {\n"
        + "          \"items\": {\n"
        + "            \"properties\": {\n"
        + "              \"object_parents_file_location\": {\n"
        + "                \"type\": [\n"
        + "                  \"string\",\n"
        + "                  \"null\"\n"
        + "                ]\n"
        + "              },\n"
        + "              \"object_parents_id\": {\n"
        + "                \"type\": [\n"
        + "                  \"string\",\n"
        + "                  \"null\"\n"
        + "                ]\n"
        + "              }\n"
        + "            },\n"
        + "            \"type\": [\n"
        + "              \"object\",\n"
        + "              \"null\"\n"
        + "            ]\n"
        + "          },\n"
        + "          \"type\": [\n"
        + "            \"array\",\n"
        + "            \"null\"\n"
        + "          ]\n"
        + "        }\n"
        + "      }\n"
        + "    }\n"
        + "  }\n"
        + "}";
    JsonSchema jsonSchema = new JsonSchema(schema);
    JsonSchema jsonSchema2 = jsonSchema.copyIgnoringModernDialects();
    assertTrue(jsonSchema2.isBackwardCompatible(jsonSchema).isEmpty());
    assertTrue(jsonSchema.isBackwardCompatible(jsonSchema2).isEmpty());
  }

  @Test
  public void testLocalReferenceDraft_2019_09() {
    String parent = "{\n"
        + "    \"$id\": \"acme.webhooks.checkout-application_updated.jsonschema.json\",\n"
        + "    \"$schema\": \"https://json-schema.org/draft/2019-09/schema\",\n"
        + "    \"$scope\": \"r:application\",\n"
        + "    \"title\": \"ApplicationUpdatedEvent\",\n"
        + "    \"description\": \"Application updated event representing a state change in application data.\",\n"
        + "    \"type\": \"object\",\n"
        + "    \"properties\": {\n"
        + "        \"application\": {\n"
        + "            \"$ref\": \"./checkout.common.webhooks.jsonschema.json#/components/schemas/Application\"\n"
        + "        }\n"
        + "    },\n"
        + "    \"required\": [\n"
        + "        \"identity\",\n"
        + "        \"application\"\n"
        + "    ]\n"
        + "}";
    String child = "{\n"
        + "  \"$schema\": \"https://json-schema.org/draft/2019-09/schema\",\n"
        + "  \"components\": {\n"
        + "    \"schemas\": {\n"
        + "      \"Application\": {\n"
        + "        \"properties\": {\n"
        + "          \"id\": {\n"
        + "            \"description\": \"The unique identifier of the Application.\",\n"
        + "            \"format\": \"uuid\",\n"
        + "            \"readOnly\": true,\n"
        + "            \"type\": \"string\"\n"
        + "          }\n"
        + "        },\n"
        + "        \"title\": \"Application\",\n"
        + "        \"type\": \"object\"\n"
        + "      }\n"
        + "    }\n"
        + "  }\n"
        + "}";
    SchemaReference ref = new SchemaReference("checkout.common.webhooks.jsonschema.json", "reference", 1);
    JsonSchema jsonSchema = new JsonSchema(parent, Collections.singletonList(ref),
        Collections.singletonMap("checkout.common.webhooks.jsonschema.json", child), null);
    jsonSchema.validate(true);
  }

  @Test
  public void testLocalReferenceDraft_2020_12() {
    String parent = "{\n"
        + "    \"$id\": \"acme.webhooks.checkout-application_updated.jsonschema.json\",\n"
        + "    \"$schema\": \"https://json-schema.org/draft/2020-12/schema\",\n"
        + "    \"$scope\": \"r:application\",\n"
        + "    \"title\": \"ApplicationUpdatedEvent\",\n"
        + "    \"description\": \"Application updated event representing a state change in application data.\",\n"
        + "    \"type\": \"object\",\n"
        + "    \"properties\": {\n"
        + "        \"application\": {\n"
        + "            \"$ref\": \"./checkout.common.webhooks.jsonschema.json#/components/schemas/Application\"\n"
        + "        }\n"
        + "    },\n"
        + "    \"required\": [\n"
        + "        \"identity\",\n"
        + "        \"application\"\n"
        + "    ]\n"
        + "}";
    String child = "{\n"
        + "  \"$schema\": \"https://json-schema.org/draft/2020-12/schema\",\n"
        + "  \"components\": {\n"
        + "    \"schemas\": {\n"
        + "      \"Application\": {\n"
        + "        \"properties\": {\n"
        + "          \"id\": {\n"
        + "            \"description\": \"The unique identifier of the Application.\",\n"
        + "            \"format\": \"uuid\",\n"
        + "            \"readOnly\": true,\n"
        + "            \"type\": \"string\"\n"
        + "          }\n"
        + "        },\n"
        + "        \"title\": \"Application\",\n"
        + "        \"type\": \"object\"\n"
        + "      }\n"
        + "    }\n"
        + "  }\n"
        + "}";
    SchemaReference ref = new SchemaReference("checkout.common.webhooks.jsonschema.json", "reference", 1);
    JsonSchema jsonSchema = new JsonSchema(parent, Collections.singletonList(ref),
        Collections.singletonMap("checkout.common.webhooks.jsonschema.json", child), null);
    jsonSchema.validate(true);
  }

  @Test
  public void testNestedReferenceDraft_2019_09() {
    String parent = "{\n"
        + "  \"$schema\" : \"https://json-schema.org/draft/2019-09/schema\",\n"
        + "  \"type\" : \"object\",\n"
        + "  \"properties\" : {\n"
        + "    \"applicationSchema\" : {\n"
        + "      \"$ref\" : \"#/$defs/ApplicationSchema\"\n"
        + "    },\n"
        + "    \"additionalProperties\" : false\n"
        + "  },\n"
        + "  \"$defs\" : {\n"
        + "    \"ApplicationSchema\" : {\n"
        + "      \"type\" : \"object\",\n"
        + "      \"properties\" : {\n"
        + "        \"protocolVersion\" : {\n"
        + "          \"type\" : \"array\",\n"
        + "          \"minItems\" : 0,\n"
        + "          \"items\" : {\n"
        + "            \"$ref\" : \"child.schema.json#/$defs/ProtocolVersionName\"\n"
        + "          }\n"
        + "        }\n"
        + "      },\n"
        + "      \"additionalProperties\" : false\n"
        + "    }\n"
        + "  },\n"
        + "  \"additionalProperties\" : false\n"
        + "}\n";
    String child = "{\n"
        + "    \"$schema\": \"https://json-schema.org/draft/2019-09/schema\",\n"
        + "    \"type\": \"object\",\n"
        + "    \"properties\": {\n"
        + "        \"message\": {\n"
        + "            \"$ref\": \"#/$defs/Message\"\n"
        + "        },\n"
        + "        \"additionalProperties\": false\n"
        + "    },\n"
        + "    \"$defs\": {\n"
        + "        \"Message\": {\n"
        + "            \"type\": \"object\",\n"
        + "            \"properties\": {\n"
        + "                \"messageId\": {\n"
        + "                    \"$ref\": \"grandchild.schema.json#/$defs/MessageId\"\n"
        + "                }\n"
        + "            },\n"
        + "            \"additionalProperties\": false\n"
        + "        },\n"
        + "        \"ProtocolVersionName\": {\n"
        + "            \"type\": \"object\",\n"
        + "            \"properties\": {\n"
        + "                \"version\": {\n"
        + "                    \"type\": \"string\"\n"
        + "                },\n"
        + "                \"name\": {\n"
        + "                    \"type\": \"string\"\n"
        + "                }\n"
        + "            },\n"
        + "            \"required\": [\n"
        + "                \"name\",\n"
        + "                \"version\"\n"
        + "            ],\n"
        + "            \"additionalProperties\": false\n"
        + "        }\n"
        + "    },\n"
        + "    \"additionalProperties\": false\n"
        + "}\n";
    String messageDef = "{\n"
        + "    \"type\": \"object\",\n"
        + "    \"properties\": {\n"
        + "        \"messageId\": {\n"
        + "            \"$ref\": \"grandchild.schema.json#/$defs/MessageId\"\n"
        + "        }\n"
        + "    },\n"
        + "    \"additionalProperties\": false\n"
        + "}\n";
    String protocolDef = "{\n"
        + "    \"type\": \"object\",\n"
        + "    \"properties\": {\n"
        + "        \"version\": {\n"
        + "            \"type\": \"string\"\n"
        + "        },\n"
        + "        \"name\": {\n"
        + "            \"type\": \"string\"\n"
        + "        }\n"
        + "    },\n"
        + "    \"required\": [\n"
        + "        \"name\",\n"
        + "        \"version\"\n"
        + "    ],\n"
        + "    \"additionalProperties\": false\n"
        + "}\n";
    String grandchild = "{\n"
        + "    \"$schema\": \"https://json-schema.org/draft/2019-09/schema\",\n"
        + "    \"type\": \"object\",\n"
        + "    \"properties\": {\n"
        + "        \"additionalProperties\": false\n"
        + "    },\n"
        + "    \"$defs\": {\n"
        + "        \"MessageId\": {\n"
        + "            \"type\": \"object\",\n"
        + "            \"properties\": {\n"
        + "                \"id\": {\n"
        + "                    \"type\": \"string\"\n"
        + "                }\n"
        + "            },\n"
        + "            \"additionalProperties\": false\n"
        + "        }\n"
        + "    },\n"
        + "    \"additionalProperties\": false\n"
        + "}\n";
    String applicationDef = "{\n"
        + "    \"type\" : \"object\",\n"
        + "    \"properties\" : {\n"
        + "      \"protocolVersion\" : {\n"
        + "        \"type\" : \"array\",\n"
        + "        \"minItems\" : 0,\n"
        + "        \"items\" : {\n"
        + "          \"$ref\" : \"child.schema.json#/$defs/ProtocolVersionName\"\n"
        + "        }\n"
        + "      }\n"
        + "    },\n"
        + "    \"additionalProperties\" : false\n"
        + "}\n";
    SchemaReference ref0 = new SchemaReference("grandchild.schema.json", "reference", 1);
    JsonSchema jsonSchema0 = new JsonSchema(child, Collections.singletonList(ref0),
        Collections.singletonMap("grandchild.schema.json", grandchild), null);
    jsonSchema0.validate(true);

    JsonSchema protocolDefSchema = new JsonSchema(protocolDef);
    JsonSchema messageDefSchema = new JsonSchema(messageDef, Collections.singletonList(ref0),
        Collections.singletonMap("grandchild.schema.json", grandchild), null);
    Map<String, Object> defs = (Map<String, Object>)
        jsonSchema0.rawSchema().getUnprocessedProperties().get("$defs");
    assertEquals(protocolDefSchema.rawSchema(), defs.get("ProtocolVersionName"));
    assertEquals(messageDefSchema.rawSchema(), defs.get("Message"));

    SchemaReference ref = new SchemaReference("child.schema.json", "reference", 1);
    JsonSchema jsonSchema = new JsonSchema(parent, ImmutableList.of(ref, ref0),
        ImmutableMap.of("child.schema.json", child,
            "grandchild.schema.json", grandchild), null);
    jsonSchema.validate(true);

    JsonSchema applicationDefSchema = new JsonSchema(applicationDef, ImmutableList.of(ref, ref0),
        ImmutableMap.of("child.schema.json", child,
            "grandchild.schema.json", grandchild), null);
    defs = (Map<String, Object>)
        jsonSchema.rawSchema().getUnprocessedProperties().get("$defs");
    assertEquals(applicationDefSchema.rawSchema(), defs.get("ApplicationSchema"));
  }

  @Test
  public void testNestedReferenceDraft_2020_12() {
    String parent = "{\n"
        + "  \"$schema\" : \"https://json-schema.org/draft/2020-12/schema\",\n"
        + "  \"type\" : \"object\",\n"
        + "  \"properties\" : {\n"
        + "    \"applicationSchema\" : {\n"
        + "      \"$ref\" : \"#/$defs/ApplicationSchema\"\n"
        + "    },\n"
        + "    \"additionalProperties\" : false\n"
        + "  },\n"
        + "  \"$defs\" : {\n"
        + "    \"ApplicationSchema\" : {\n"
        + "      \"type\" : \"object\",\n"
        + "      \"properties\" : {\n"
        + "        \"protocolVersion\" : {\n"
        + "          \"type\" : \"array\",\n"
        + "          \"minItems\" : 0,\n"
        + "          \"items\" : {\n"
        + "            \"$ref\" : \"child.schema.json#/$defs/ProtocolVersionName\"\n"
        + "          }\n"
        + "        }\n"
        + "      },\n"
        + "      \"additionalProperties\" : false\n"
        + "    }\n"
        + "  },\n"
        + "  \"additionalProperties\" : false\n"
        + "}\n";
    String child = "{\n"
        + "    \"$schema\": \"https://json-schema.org/draft/2020-12/schema\",\n"
        + "    \"type\": \"object\",\n"
        + "    \"properties\": {\n"
        + "        \"message\": {\n"
        + "            \"$ref\": \"#/$defs/Message\"\n"
        + "        },\n"
        + "        \"additionalProperties\": false\n"
        + "    },\n"
        + "    \"$defs\": {\n"
        + "        \"Message\": {\n"
        + "            \"type\": \"object\",\n"
        + "            \"properties\": {\n"
        + "                \"messageId\": {\n"
        + "                    \"$ref\": \"grandchild.schema.json#/$defs/MessageId\"\n"
        + "                }\n"
        + "            },\n"
        + "            \"additionalProperties\": false\n"
        + "        },\n"
        + "        \"ProtocolVersionName\": {\n"
        + "            \"type\": \"object\",\n"
        + "            \"properties\": {\n"
        + "                \"version\": {\n"
        + "                    \"type\": \"string\"\n"
        + "                },\n"
        + "                \"name\": {\n"
        + "                    \"type\": \"string\"\n"
        + "                }\n"
        + "            },\n"
        + "            \"required\": [\n"
        + "                \"name\",\n"
        + "                \"version\"\n"
        + "            ],\n"
        + "            \"additionalProperties\": false\n"
        + "        }\n"
        + "    },\n"
        + "    \"additionalProperties\": false\n"
        + "}\n";
    String messageDef = "{\n"
        + "    \"type\": \"object\",\n"
        + "    \"properties\": {\n"
        + "        \"messageId\": {\n"
        + "            \"$ref\": \"grandchild.schema.json#/$defs/MessageId\"\n"
        + "        }\n"
        + "    },\n"
        + "    \"additionalProperties\": false\n"
        + "}\n";
    String protocolDef = "{\n"
        + "    \"type\": \"object\",\n"
        + "    \"properties\": {\n"
        + "        \"version\": {\n"
        + "            \"type\": \"string\"\n"
        + "        },\n"
        + "        \"name\": {\n"
        + "            \"type\": \"string\"\n"
        + "        }\n"
        + "    },\n"
        + "    \"required\": [\n"
        + "        \"name\",\n"
        + "        \"version\"\n"
        + "    ],\n"
        + "    \"additionalProperties\": false\n"
        + "}\n";
    String grandchild = "{\n"
        + "    \"$schema\": \"https://json-schema.org/draft/2020-12/schema\",\n"
        + "    \"type\": \"object\",\n"
        + "    \"properties\": {\n"
        + "        \"additionalProperties\": false\n"
        + "    },\n"
        + "    \"$defs\": {\n"
        + "        \"MessageId\": {\n"
        + "            \"type\": \"object\",\n"
        + "            \"properties\": {\n"
        + "                \"id\": {\n"
        + "                    \"type\": \"string\"\n"
        + "                }\n"
        + "            },\n"
        + "            \"additionalProperties\": false\n"
        + "        }\n"
        + "    },\n"
        + "    \"additionalProperties\": false\n"
        + "}\n";
    String applicationDef = "{\n"
        + "    \"type\" : \"object\",\n"
        + "    \"properties\" : {\n"
        + "      \"protocolVersion\" : {\n"
        + "        \"type\" : \"array\",\n"
        + "        \"minItems\" : 0,\n"
        + "        \"items\" : {\n"
        + "          \"$ref\" : \"child.schema.json#/$defs/ProtocolVersionName\"\n"
        + "        }\n"
        + "      }\n"
        + "    },\n"
        + "    \"additionalProperties\" : false\n"
        + "}\n";
    SchemaReference ref0 = new SchemaReference("grandchild.schema.json", "reference", 1);
    JsonSchema jsonSchema0 = new JsonSchema(child, Collections.singletonList(ref0),
        Collections.singletonMap("grandchild.schema.json", grandchild), null);
    jsonSchema0.validate(true);

    JsonSchema protocolDefSchema = new JsonSchema(protocolDef);
    JsonSchema messageDefSchema = new JsonSchema(messageDef, Collections.singletonList(ref0),
        Collections.singletonMap("grandchild.schema.json", grandchild), null);
    Map<String, Object> defs = (Map<String, Object>)
        jsonSchema0.rawSchema().getUnprocessedProperties().get("$defs");
    assertEquals(protocolDefSchema.rawSchema(), defs.get("ProtocolVersionName"));
    assertEquals(messageDefSchema.rawSchema(), defs.get("Message"));

    SchemaReference ref = new SchemaReference("child.schema.json", "reference", 1);
    JsonSchema jsonSchema = new JsonSchema(parent, ImmutableList.of(ref, ref0),
        ImmutableMap.of("child.schema.json", child,
            "grandchild.schema.json", grandchild), null);
    jsonSchema.validate(true);

    JsonSchema applicationDefSchema = new JsonSchema(applicationDef, ImmutableList.of(ref, ref0),
        ImmutableMap.of("child.schema.json", child,
            "grandchild.schema.json", grandchild), null);
    defs = (Map<String, Object>)
        jsonSchema.rawSchema().getUnprocessedProperties().get("$defs");
    assertEquals(applicationDefSchema.rawSchema(), defs.get("ApplicationSchema"));
  }

  @Test
  public void testRecursiveDefinition() {
    String schema = "{\n"
        + "  \"$schema\" : \"https://json-schema.org/draft/2020-12/schema\",\n"
        + "  \"$defs\" : {\n"
        + "    \"Permission\" : {\n"
        + "      \"type\" : \"object\",\n"
        + "      \"properties\" : {\n"
        + "        \"service\" : {\n"
        + "          \"$ref\" : \"#\"\n"
        + "        }\n"
        + "      }\n"
        + "    }\n"
        + "  },\n"
        + "  \"type\" : \"object\",\n"
        + "  \"properties\" : {\n"
        + "    \"permission\" : {\n"
        + "      \"$ref\" : \"#/$defs/Permission\"\n"
        + "    }\n"
        + "  }\n"
        + "}";
    ParsedSchema parsedSchema = new JsonSchema(schema);
    parsedSchema.validate(true);
  }

  @Test
  public void testRecursiveDefinition2() {
    String schema = "{\n"
        + "    \"$schema\": \"https://json-schema.org/draft/2020-12/schema\",\n"
        + "    \"type\": \"object\",\n"
        + "    \"title\": \"ExampleEvent\",\n"
        + "    \"properties\": {\n"
        + "        \"data\": {\"$ref\": \"#/$defs/JsonValue\"}\n"
        + "    },\n"
        + "    \"$defs\": {\n"
        + "        \"JsonValue\": {\n"
        + "            \"anyOf\": [\n"
        + "                {\"type\": \"null\"},\n"
        + "                {\"type\": \"boolean\"},\n"
        + "                {\"type\": \"integer\"},\n"
        + "                {\"type\": \"number\"},\n"
        + "                {\"type\": \"string\"},\n"
        + "                {\"type\": \"array\", \"items\": {\"$ref\": \"#/$defs/JsonValue\"}},\n"
        + "                {\"type\": \"object\", \"additionalProperties\": {\"$ref\": \"#/$defs/JsonValue\"}}\n"
        + "            ]\n"
        + "        }\n"
        + "    }\n"
        + "}";
    ParsedSchema parsedSchema = new JsonSchema(schema);
    parsedSchema.validate(true);
  }

  private static Map<String, String> getJsonSchemaWithReferences(String draft) {
    Map<String, String> schemas = new HashMap<>();
    String reference = "{"
        + draft
        + ",\"type\":\"object\",\"additionalProperties\":false,\"definitions\":"
        + "{\"ExternalType\":{\"type\":\"object\",\"properties\":{\"name\":{\"type\":\"string\"}},"
        + "\"additionalProperties\":false}}}";
    schemas.put("ref.json", new JsonSchema(reference).canonicalString());
    String schemaString = "{"
        + draft
        + ",\"$id\": \"https://acme.com/referrer.json\","
        + "\"type\":\"object\",\"properties\":{\"Ref\":"
        + "{\"$ref\":\"ref.json#/definitions/ExternalType\"}},\"additionalProperties\":false}";
    schemas.put("main.json", schemaString);
    return schemas;
  }

  private static JsonSchema createPrimitiveSchema(String type) {
    String schemaString = String.format("{\"type\" : \"%s\"}", type);
    return new JsonSchema(schemaString);
  }

  @Test
  public void testRecursiveMetaSchemaReference() {
    String schemaString = "{"
        + "\"$schema\":\"https://json-schema.org/draft-07/schema#\","
        + "\"type\":\"object\","
        + "\"properties\":{\"x\":{\"$ref\":\"https://json-schema.org/draft-07/schema#\"}}"
        + "}";
    JsonSchema jsonSchema = new JsonSchema(schemaString);
    assertNotNull(jsonSchema.rawSchema());
  }

  @Test
  public void testRecursiveMetaSchemaReferenceWithDraft_2020_12() {
    String schemaString = "{"
        + "\"$schema\":\"https://json-schema.org/draft/2020-12/schema\","
        + "\"type\":\"object\","
        + "\"properties\":{\"x\":{\"$ref\":\"https://json-schema.org/draft/2020-12/schema\"}}"
        + "}";
    JsonSchema jsonSchema = new JsonSchema(schemaString);
    assertNotNull(jsonSchema.rawSchema());
  }

  @Test
  public void testRecursiveMetaSchemaReferenceCrossDraft() {
    String schemaString = "{"
        + "\"$schema\":\"https://json-schema.org/draft/2020-12/schema\","
        + "\"type\":\"object\","
        + "\"properties\":{\"x\":{\"$ref\":\"https://json-schema.org/draft-07/schema#\"}}"
        + "}";
    JsonSchema jsonSchema = new JsonSchema(schemaString);
    assertNotNull(jsonSchema.rawSchema());
  }

  @Test
  public void testLenientPolicyWithSimpleAllOf() {
    String originalSchema = "{\n"
        + "  \"type\": \"object\",\n"
        + "  \"allOf\": [\n"
        + "    {\"properties\": {\"name\": {\"type\": \"string\"}}, \"required\": [\"name\"]},\n"
        + "    {\"properties\": {\"age\": {\"type\": \"number\"}}}\n"
        + "  ]\n"
        + "}";

    // Add optional property to open content model in second subschema
    String updatedSchema = "{\n"
        + "  \"type\": \"object\",\n"
        + "  \"allOf\": [\n"
        + "    {\"properties\": {\"name\": {\"type\": \"string\"}}, \"required\": [\"name\"]},\n"
        + "    {\"properties\": {\"age\": {\"type\": \"number\"}, \"email\": {\"type\": \"string\"}}}\n"
        + "  ]\n"
        + "}";

    JsonSchema original = new JsonSchema(originalSchema);
    JsonSchema updated = new JsonSchema(updatedSchema);

    // Strict should reject
    List<String> strictErrors = updated.isBackwardCompatible(CompatibilityPolicy.STRICT, original);
    assertFalse("Strict policy should reject", strictErrors.isEmpty());

    // Lenient should allow
    List<String> lenientErrors = updated.isBackwardCompatible(CompatibilityPolicy.LENIENT, original);
    assertTrue("Lenient policy should allow adding optional properties. Errors: " + lenientErrors,
               lenientErrors.isEmpty());
  }

  // The following tests cover the {add,remove} x {optional,required} x {closed,open} matrix
  // for backward compatibility under STRICT vs LENIENT policies.

  @Test
  public void testStrictVsLenientAddOptionalToClosedModel() {
    String original = "{\"type\":\"object\","
        + "\"properties\":{\"name\":{\"type\":\"string\"}},"
        + "\"required\":[\"name\"],"
        + "\"additionalProperties\":false}";
    String updated = "{\"type\":\"object\","
        + "\"properties\":{\"name\":{\"type\":\"string\"},\"email\":{\"type\":\"string\"}},"
        + "\"required\":[\"name\"],"
        + "\"additionalProperties\":false}";
    assertCompatible(original, updated, CompatibilityPolicy.STRICT);
    assertCompatible(original, updated, CompatibilityPolicy.LENIENT);
  }

  @Test
  public void testStrictVsLenientAddOptionalToOpenModel() {
    String original = "{\"type\":\"object\","
        + "\"properties\":{\"name\":{\"type\":\"string\"}},"
        + "\"required\":[\"name\"],"
        + "\"additionalProperties\":true}";
    String updated = "{\"type\":\"object\","
        + "\"properties\":{\"name\":{\"type\":\"string\"},\"email\":{\"type\":\"string\"}},"
        + "\"required\":[\"name\"],"
        + "\"additionalProperties\":true}";
    assertIncompatible(original, updated, CompatibilityPolicy.STRICT);
    assertCompatible(original, updated, CompatibilityPolicy.LENIENT);
  }

  @Test
  public void testStrictVsLenientRemoveOptionalFromClosedModel() {
    String original = "{\"type\":\"object\","
        + "\"properties\":{\"name\":{\"type\":\"string\"},\"email\":{\"type\":\"string\"}},"
        + "\"required\":[\"name\"],"
        + "\"additionalProperties\":false}";
    String updated = "{\"type\":\"object\","
        + "\"properties\":{\"name\":{\"type\":\"string\"}},"
        + "\"required\":[\"name\"],"
        + "\"additionalProperties\":false}";
    assertIncompatible(original, updated, CompatibilityPolicy.STRICT);
    assertCompatible(original, updated, CompatibilityPolicy.LENIENT);
  }

  @Test
  public void testStrictVsLenientRemoveOptionalFromOpenModel() {
    String original = "{\"type\":\"object\","
        + "\"properties\":{\"name\":{\"type\":\"string\"},\"email\":{\"type\":\"string\"}},"
        + "\"required\":[\"name\"],"
        + "\"additionalProperties\":true}";
    String updated = "{\"type\":\"object\","
        + "\"properties\":{\"name\":{\"type\":\"string\"}},"
        + "\"required\":[\"name\"],"
        + "\"additionalProperties\":true}";
    assertCompatible(original, updated, CompatibilityPolicy.STRICT);
    assertCompatible(original, updated, CompatibilityPolicy.LENIENT);
  }

  @Test
  public void testStrictVsLenientAddRequiredToClosedModel() {
    String original = "{\"type\":\"object\","
        + "\"properties\":{\"name\":{\"type\":\"string\"}},"
        + "\"required\":[\"name\"],"
        + "\"additionalProperties\":false}";
    String updated = "{\"type\":\"object\","
        + "\"properties\":{\"name\":{\"type\":\"string\"},\"email\":{\"type\":\"string\"}},"
        + "\"required\":[\"name\",\"email\"],"
        + "\"additionalProperties\":false}";
    assertIncompatible(original, updated, CompatibilityPolicy.STRICT);
    assertIncompatible(original, updated, CompatibilityPolicy.LENIENT);
  }

  @Test
  public void testStrictVsLenientAddRequiredWithDefaultToClosedModel() {
    String original = "{\"type\":\"object\","
        + "\"properties\":{\"name\":{\"type\":\"string\"}},"
        + "\"required\":[\"name\"],"
        + "\"additionalProperties\":false}";
    String updated = "{\"type\":\"object\","
        + "\"properties\":{\"name\":{\"type\":\"string\"},"
        + "\"email\":{\"type\":\"string\",\"default\":\"unknown\"}},"
        + "\"required\":[\"name\",\"email\"],"
        + "\"additionalProperties\":false}";
    assertCompatible(original, updated, CompatibilityPolicy.STRICT);
    assertCompatible(original, updated, CompatibilityPolicy.LENIENT);
  }

  @Test
  public void testStrictVsLenientAddRequiredToOpenModel() {
    String original = "{\"type\":\"object\","
        + "\"properties\":{\"name\":{\"type\":\"string\"}},"
        + "\"required\":[\"name\"],"
        + "\"additionalProperties\":true}";
    String updated = "{\"type\":\"object\","
        + "\"properties\":{\"name\":{\"type\":\"string\"},\"email\":{\"type\":\"string\"}},"
        + "\"required\":[\"name\",\"email\"],"
        + "\"additionalProperties\":true}";
    assertIncompatible(original, updated, CompatibilityPolicy.STRICT);
    assertIncompatible(original, updated, CompatibilityPolicy.LENIENT);
  }

  @Test
  public void testStrictVsLenientAddRequiredWithDefaultToOpenModel() {
    String original = "{\"type\":\"object\","
        + "\"properties\":{\"name\":{\"type\":\"string\"}},"
        + "\"required\":[\"name\"],"
        + "\"additionalProperties\":true}";
    String updated = "{\"type\":\"object\","
        + "\"properties\":{\"name\":{\"type\":\"string\"},"
        + "\"email\":{\"type\":\"string\",\"default\":\"unknown\"}},"
        + "\"required\":[\"name\",\"email\"],"
        + "\"additionalProperties\":true}";
    assertIncompatible(original, updated, CompatibilityPolicy.STRICT);
    assertCompatible(original, updated, CompatibilityPolicy.LENIENT);
  }

  @Test
  public void testStrictVsLenientRemoveRequiredFromClosedModel() {
    String original = "{\"type\":\"object\","
        + "\"properties\":{\"name\":{\"type\":\"string\"},\"email\":{\"type\":\"string\"}},"
        + "\"required\":[\"name\",\"email\"],"
        + "\"additionalProperties\":false}";
    String updated = "{\"type\":\"object\","
        + "\"properties\":{\"name\":{\"type\":\"string\"}},"
        + "\"required\":[\"name\"],"
        + "\"additionalProperties\":false}";
    assertIncompatible(original, updated, CompatibilityPolicy.STRICT);
    assertCompatible(original, updated, CompatibilityPolicy.LENIENT);
  }

  @Test
  public void testStrictVsLenientRemoveRequiredFromOpenModel() {
    String original = "{\"type\":\"object\","
        + "\"properties\":{\"name\":{\"type\":\"string\"},\"email\":{\"type\":\"string\"}},"
        + "\"required\":[\"name\",\"email\"],"
        + "\"additionalProperties\":true}";
    String updated = "{\"type\":\"object\","
        + "\"properties\":{\"name\":{\"type\":\"string\"}},"
        + "\"required\":[\"name\"],"
        + "\"additionalProperties\":true}";
    assertCompatible(original, updated, CompatibilityPolicy.STRICT);
    assertCompatible(original, updated, CompatibilityPolicy.LENIENT);
  }

  private static void assertCompatible(
      String originalSchema, String updatedSchema, CompatibilityPolicy policy) {
    JsonSchema original = new JsonSchema(originalSchema);
    JsonSchema updated = new JsonSchema(updatedSchema);
    List<String> errors = updated.isBackwardCompatible(policy, original);
    assertTrue(policy + " policy should accept change. Errors: " + errors, errors.isEmpty());
  }

  private static void assertIncompatible(
      String originalSchema, String updatedSchema, CompatibilityPolicy policy) {
    JsonSchema original = new JsonSchema(originalSchema);
    JsonSchema updated = new JsonSchema(updatedSchema);
    List<String> errors = updated.isBackwardCompatible(policy, original);
    assertFalse(policy + " policy should reject change", errors.isEmpty());
  }

  static class TestObj {
    private String prop;

    public String getProp() {
      return prop;
    }

    public void setProp(String prop) {
      this.prop = prop;
    }
  }
}
