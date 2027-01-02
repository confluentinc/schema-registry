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

package io.confluent.kafka.serializers.json;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.BooleanNode;
import com.fasterxml.jackson.databind.node.DoubleNode;
import com.fasterxml.jackson.databind.node.FloatNode;
import com.fasterxml.jackson.databind.node.IntNode;
import com.fasterxml.jackson.databind.node.LongNode;
import com.fasterxml.jackson.databind.node.NullNode;
import com.fasterxml.jackson.databind.node.TextNode;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.kjetland.jackson.jsonSchema.annotations.JsonSchemaInject;
import com.kjetland.jackson.jsonSchema.annotations.JsonSchemaString;
import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.ParsedSchemaAndValue;
import io.confluent.kafka.schemaregistry.client.rest.entities.LifecyclePolicy;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationCreateOrUpdateInfo;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationCreateOrUpdateRequest;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.schemaregistry.json.JsonSchema;
import io.confluent.kafka.schemaregistry.json.JsonSchemaProvider;
import io.confluent.kafka.schemaregistry.json.JsonSchemaUtils;
import io.confluent.kafka.serializers.subject.AssociatedNameStrategy;
import io.confluent.kafka.serializers.subject.RecordNameStrategy;
import io.confluent.kafka.serializers.subject.TopicNameStrategy;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import org.apache.kafka.common.errors.DisconnectException;
import org.apache.kafka.common.errors.InvalidConfigurationException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.ThrottlingQuotaExceededException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.Test;

import javax.validation.constraints.Min;
import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;

import io.confluent.kafka.schemaregistry.client.MockSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import org.mockito.Mockito;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doThrow;

public class KafkaJsonSchemaSerializerTest {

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

  private final Properties config;
  private final SchemaRegistryClient schemaRegistry;
  private KafkaJsonSchemaSerializer<Object> serializer;
  private KafkaJsonSchemaSerializer<Object> latestSerializer;
  private KafkaJsonSchemaDeserializer<Object> deserializer;
  private final String topic;

  public KafkaJsonSchemaSerializerTest() {
    config = createSerializerConfig();
    schemaRegistry = new MockSchemaRegistryClient(
        Collections.singletonList(new JsonSchemaProvider()));
    serializer = new KafkaJsonSchemaSerializer<>(schemaRegistry, new HashMap(config));
    deserializer = getDeserializer(Object.class);
    Properties latestConfig = new Properties(config);
    latestConfig.put(KafkaJsonSchemaSerializerConfig.AUTO_REGISTER_SCHEMAS, false);
    latestConfig.put(KafkaJsonSchemaSerializerConfig.SCHEMA_REGISTRY_URL_CONFIG, "bogus");
    latestConfig.put(KafkaJsonSchemaSerializerConfig.USE_LATEST_VERSION, true);
    latestConfig.put(KafkaJsonSchemaSerializerConfig.LATEST_COMPATIBILITY_STRICT, false);
    latestConfig.put(KafkaJsonSchemaSerializerConfig.DEFAULT_PROPERTY_INCLUSION, "NON_NULL");
    latestSerializer = new KafkaJsonSchemaSerializer<>(schemaRegistry, new HashMap(latestConfig));
    topic = "test";
  }

  protected Properties createSerializerConfig() {
    Properties serializerConfig = new Properties();
    serializerConfig.put(KafkaJsonSchemaSerializerConfig.AUTO_REGISTER_SCHEMAS, true);
    serializerConfig.put(KafkaJsonSchemaSerializerConfig.SCHEMA_REGISTRY_URL_CONFIG, "bogus");
    serializerConfig.put(KafkaJsonSchemaSerializerConfig.FAIL_INVALID_SCHEMA, true);
    serializerConfig.put(KafkaJsonSchemaSerializerConfig.WRITE_DATES_AS_ISO8601, true);
    return serializerConfig;
  }

  private <T> KafkaJsonSchemaDeserializer<T> getDeserializer(Class<T> cls) {
    return new KafkaJsonSchemaDeserializer<>(schemaRegistry, new HashMap(config), cls);
  }

  @Test
  public void subclassByteArrayOverrideHandlesBuffers() {
    KafkaJsonSchemaDeserializer<Object> subclass =
        new KafkaJsonSchemaDeserializer<Object>(schemaRegistry, new HashMap(config)) {
          @Override
          public Object deserialize(String topic, Headers headers, byte[] bytes) {
            return bytes == null ? "null" : Arrays.toString(bytes);
          }
        };
    ByteBuffer heap = ByteBuffer.wrap(new byte[] {9, 1, 2, 9}, 1, 2);
    assertEquals("[1, 2]", subclass.deserialize(topic, null, heap));
    assertEquals("[]", subclass.deserialize(topic, null, ByteBuffer.allocate(0)));
    assertEquals("null", subclass.deserialize(topic, null, (ByteBuffer) null));
  }

  @Test
  public void deserializeBoundedBuffers() {
    RecordHeaders headers = new RecordHeaders();
    Object expected = true;
    byte[] frame = serializer.serialize(topic, headers, expected);
    byte[] fetch = new byte[frame.length + 7];
    Arrays.fill(fetch, (byte) '!');
    System.arraycopy(frame, 0, fetch, 4, frame.length);
    ByteBuffer heap = ByteBuffer.wrap(fetch, 1, fetch.length - 1).slice();
    heap.position(3).limit(3 + frame.length);
    ByteBuffer direct = ByteBuffer.allocateDirect(fetch.length);
    direct.put(fetch).position(4).limit(4 + frame.length);
    for (ByteBuffer input : Arrays.asList(heap, heap.asReadOnlyBuffer(), direct)) {
      int position = input.position();
      int limit = input.limit();
      assertEquals(expected, deserializer.deserialize(topic, headers, input));
      assertEquals(position, input.position());
      assertEquals(limit, input.limit());
    }
    assertNull(deserializer.deserialize(topic, headers, (ByteBuffer) null));
    RuntimeException empty = assertThrows(RuntimeException.class,
        () -> deserializer.deserialize(topic, null, new byte[0]));
    assertThrows(empty.getClass(),
        () -> deserializer.deserialize(topic, null, ByteBuffer.allocate(0)));
  }

  @Test
  public void testKafkaJsonSchemaSerializer() {
    byte[] bytes;

    RecordHeaders headers = new RecordHeaders();
    bytes = serializer.serialize(topic, headers, null);
    assertEquals(null, deserializer.deserialize(topic, headers, bytes));

    headers = new RecordHeaders();
    bytes = serializer.serialize(topic, headers, NullNode.getInstance());
    assertEquals(null, deserializer.deserialize(topic, headers, bytes));

    headers = new RecordHeaders();
    bytes = serializer.serialize(topic, headers, true);
    assertEquals(true, deserializer.deserialize(topic, headers, bytes));

    headers = new RecordHeaders();
    bytes = serializer.serialize(topic, headers, BooleanNode.getTrue());
    assertEquals(true, deserializer.deserialize(topic, headers, bytes));

    headers = new RecordHeaders();
    bytes = serializer.serialize(topic, headers, 123);
    assertEquals(123, deserializer.deserialize(topic, headers, bytes));

    headers = new RecordHeaders();
    bytes = serializer.serialize(topic, headers, IntNode.valueOf(123));
    assertEquals(123, deserializer.deserialize(topic, headers, bytes));

    headers = new RecordHeaders();
    bytes = serializer.serialize(topic, headers, 345L);
    // JSON can't distinguish longs
    assertEquals(345, deserializer.deserialize(topic, headers, bytes));

    headers = new RecordHeaders();
    bytes = serializer.serialize(topic, headers, LongNode.valueOf(345L));
    // JSON can't distinguish longs
    assertEquals(345, deserializer.deserialize(topic, headers, bytes));

    headers = new RecordHeaders();
    bytes = serializer.serialize(topic, headers, 1.23f);
    // JSON can't distinguish doubles
    assertEquals(new BigDecimal("1.23"), deserializer.deserialize(topic, headers, bytes));

    headers = new RecordHeaders();
    bytes = serializer.serialize(topic, headers, FloatNode.valueOf(1.23f));
    // JSON can't distinguish doubles
    assertEquals(new BigDecimal("1.23"), deserializer.deserialize(topic, headers, bytes));

    headers = new RecordHeaders();
    bytes = serializer.serialize(topic, headers, 2.34d);
    assertEquals(new BigDecimal("2.34"), deserializer.deserialize(topic, headers, bytes));

    headers = new RecordHeaders();
    bytes = serializer.serialize(topic, headers, DoubleNode.valueOf(2.34d));
    assertEquals(new BigDecimal("2.34"), deserializer.deserialize(topic, headers, bytes));

    headers = new RecordHeaders();
    bytes = serializer.serialize(topic, headers, "abc");
    assertEquals("abc", deserializer.deserialize(topic, headers, bytes));

    headers = new RecordHeaders();
    bytes = serializer.serialize(topic, headers, TextNode.valueOf("abc"));
    assertEquals("abc", deserializer.deserialize(topic, headers, bytes));
  }

  @Test
  public void testSerializeWithSchema() throws Exception {
    User user = new User("john", "doe", (short) 50, "jack", null);
    JsonSchema schema = JsonSchemaUtils.getSchema(
        user, null, null, true, true, serializer.objectMapper(), schemaRegistry);

    RecordHeaders headers = new RecordHeaders();
    byte[] bytes = serializer.serialize(topic, headers, user, schema);
    Object deserialized = getDeserializer(User.class).deserialize(topic, headers, bytes);
    assertEquals(user, deserialized);

    // verify null returns null
    headers = new RecordHeaders();
    byte[] nullBytes = serializer.serialize(topic, headers, null, schema);
    assertEquals(null, nullBytes);

    // verify same result as regular serialize
    headers = new RecordHeaders();
    byte[] regularBytes = serializer.serialize(topic, headers, user);
    RecordHeaders headers2 = new RecordHeaders();
    byte[] withSchemaBytes = serializer.serialize(topic, headers2, user, schema);
    Object regular = getDeserializer(User.class).deserialize(topic, headers, regularBytes);
    Object withSchema = getDeserializer(User.class).deserialize(topic, headers2, withSchemaBytes);
    assertEquals(regular, withSchema);
  }

  @Test
  public void testKafkaJsonSchemaSerializerForKey() {
    serializer.configure(new HashMap(config), true);
    assertTrue(serializer.isKey());

    // restore configs
    serializer.configure(new HashMap(config), false);
  }

  @Test
  public void testKafkaJsonSchemaSerializerExceptionHandler() throws IOException, RestClientException {
    KafkaJsonSchemaSerializer unconfiguredSerializer = new KafkaJsonSchemaSerializer();
    User user = new User();
    RecordHeaders headers = new RecordHeaders();
    assertThrows(InvalidConfigurationException.class, () -> unconfiguredSerializer.serialize("foo", headers, user));
    SchemaRegistryClient mockClient = Mockito.spy(SchemaRegistryClient.class);
    HashMap serializerConfig = new HashMap(config);
    serializerConfig.put(KafkaJsonSchemaSerializerConfig.VALUE_SUBJECT_NAME_STRATEGY,
        TopicNameStrategy.class.getName());
    KafkaJsonSchemaSerializer serializer = new KafkaJsonSchemaSerializer<>(mockClient, serializerConfig);

    doThrow(new RestClientException("err", 429, 0)).when(mockClient).registerWithResponse(any(), any(), anyBoolean(), anyBoolean());
    assertThrows(ThrottlingQuotaExceededException.class, () -> serializer.serialize("foo", headers, user));

    doThrow(new RestClientException("err", 408, 0)).when(mockClient).registerWithResponse(any(), any(), anyBoolean(), anyBoolean());
    assertThrows(TimeoutException.class, () -> serializer.serialize("foo", headers, user));

    doThrow(new RestClientException("err", 503, 0)).when(mockClient).registerWithResponse(any(), any(), anyBoolean(), anyBoolean());
    assertThrows(TimeoutException.class, () -> serializer.serialize("foo", headers, user));

    doThrow(new RestClientException("err", 504, 0)).when(mockClient).registerWithResponse(any(), any(), anyBoolean(), anyBoolean());
    assertThrows(TimeoutException.class, () -> serializer.serialize("foo", headers, user));

    doThrow(new RestClientException("err", 500, 0)).when(mockClient).registerWithResponse(any(), any(), anyBoolean(), anyBoolean());
    assertThrows(TimeoutException.class, () -> serializer.serialize("foo", headers, user));

    doThrow(new RestClientException("err", 502, 0)).when(mockClient).registerWithResponse(any(), any(), anyBoolean(), anyBoolean());
    assertThrows(DisconnectException.class, () -> serializer.serialize("foo", headers, user));

    doThrow(new RestClientException("err", 501, 0)).when(mockClient).registerWithResponse(any(), any(), anyBoolean(), anyBoolean());
    assertThrows(SerializationException.class, () -> serializer.serialize("foo", headers, user));
  }

  @Test
  public void testKafkaJsonSchemaDeserializerExceptionHandler() throws RestClientException, IOException {
    KafkaJsonSchemaDeserializer unconfiguredSerializer = new KafkaJsonSchemaDeserializer();
    Map<String, Object> message = new HashMap<>();
    message.put("foo", "bar");
    message.put("baz", new BigDecimal("354.99"));

    RecordHeaders headers = new RecordHeaders();
    byte[] randomBytes = serializer.serialize("foo", headers, message);
    assertThrows(InvalidConfigurationException.class, () -> unconfiguredSerializer.deserialize("foo", headers, randomBytes));


    SchemaRegistryClient mockClient = Mockito.spy(SchemaRegistryClient.class);
    HashMap deserializerConfig = new HashMap(config);
    deserializerConfig.put(KafkaJsonSchemaDeserializerConfig.VALUE_SUBJECT_NAME_STRATEGY,
        TopicNameStrategy.class.getName());
    KafkaJsonSchemaDeserializer deserializer = new KafkaJsonSchemaDeserializer<>(mockClient, deserializerConfig);

    doThrow(new RestClientException("err", 429, 0)).when(mockClient).getSchemaBySubjectAndId(any(), anyInt());
    doThrow(new RestClientException("err", 429, 0)).when(mockClient).getSchemaByGuid(any(), any());
    assertThrows(ThrottlingQuotaExceededException.class, () -> deserializer.deserialize("foo", headers, randomBytes));

    doThrow(new RestClientException("err", 408, 0)).when(mockClient).getSchemaBySubjectAndId(any(), anyInt());
    doThrow(new RestClientException("err", 408, 0)).when(mockClient).getSchemaByGuid(any(), any());
    assertThrows(TimeoutException.class, () -> deserializer.deserialize("foo", headers, randomBytes));

    doThrow(new RestClientException("err", 503, 0)).when(mockClient).getSchemaBySubjectAndId(any(), anyInt());
    doThrow(new RestClientException("err", 503, 0)).when(mockClient).getSchemaByGuid(any(), any());
    assertThrows(TimeoutException.class, () -> deserializer.deserialize("foo", headers, randomBytes));

    doThrow(new RestClientException("err", 504, 0)).when(mockClient).getSchemaBySubjectAndId(any(), anyInt());
    doThrow(new RestClientException("err", 504, 0)).when(mockClient).getSchemaByGuid(any(), any());
    assertThrows(TimeoutException.class, () -> deserializer.deserialize("foo", headers, randomBytes));

    doThrow(new RestClientException("err", 500, 0)).when(mockClient).getSchemaBySubjectAndId(any(), anyInt());
    doThrow(new RestClientException("err", 500, 0)).when(mockClient).getSchemaByGuid(any(), any());
    assertThrows(TimeoutException.class, () -> deserializer.deserialize("foo", headers, randomBytes));

    doThrow(new RestClientException("err", 500, 0)).when(mockClient).getSchemaBySubjectAndId(any(), anyInt());
    doThrow(new RestClientException("err", 500, 0)).when(mockClient).getSchemaByGuid(any(), any());
    assertThrows(TimeoutException.class, () -> deserializer.deserialize("foo", headers, randomBytes));
    assertThrows(TimeoutException.class, () -> deserializer.deserialize("foo", headers, randomBytes));

    doThrow(new RestClientException("err", 502, 0)).when(mockClient).getSchemaBySubjectAndId(any(), anyInt());
    doThrow(new RestClientException("err", 502, 0)).when(mockClient).getSchemaByGuid(any(), any());
    assertThrows(DisconnectException.class, () -> deserializer.deserialize("foo", headers, randomBytes));

    doThrow(new RestClientException("err", 501, 0)).when(mockClient).getSchemaBySubjectAndId(any(), anyInt());
    doThrow(new RestClientException("err", 501, 0)).when(mockClient).getSchemaByGuid(any(), any());
    assertThrows(SerializationException.class, () -> deserializer.deserialize("foo", headers, randomBytes));
  }

  @Test
  public void serializeNull() {
    RecordHeaders headers = new RecordHeaders();
    assertNull(serializer.serialize("foo", headers, null));
  }

  @Test
  public void serializeMap() throws Exception {
    Map<String, Object> message = new HashMap<>();
    message.put("foo", "bar");
    message.put("baz", new BigDecimal("354.99"));

    RecordHeaders headers = new RecordHeaders();
    byte[] bytes = serializer.serialize("foo", headers, message);
    Object deserialized = deserializer.deserialize(topic, headers, bytes);
    assertEquals(message, deserialized);
  }

  @Test
  public void serializeUser() throws Exception {
    User user = new User("john", "doe", (short) 50, "jack", LocalDate.parse("2018-12-27"));

    RecordHeaders headers = new RecordHeaders();
    byte[] bytes = serializer.serialize(topic, headers, user);
    Object deserialized = getDeserializer(User.class).deserialize(topic, headers, bytes);
    assertEquals(user, deserialized);

    ParsedSchemaAndValue schemaAndValue = getDeserializer(User.class)
        .deserializeWithSchema(topic, headers, bytes);
    ParsedSchema expectedSchema = JsonSchemaUtils.getSchema(
        user, null, null, true, true, serializer.objectMapper(), schemaRegistry);
    assertEquals(expectedSchema.normalize().canonicalString(),
        schemaAndValue.getSchema().normalize().canonicalString());
    assertEquals(user, schemaAndValue.getValue());

    // Test for javaType property
    deserialized = getDeserializer(null).deserialize(topic, headers, bytes);
    assertEquals(user, deserialized);

    // Test javaType overrides the default Object.class
    deserialized = getDeserializer(Object.class).deserialize(topic, headers, bytes);
    assertEquals(user, deserialized);
  }

  @Test
  public void javaTypeAllowlistAcceptsClassInPackage() {
    User user = new User("john", "doe", (short) 50, "jack", null);
    RecordHeaders headers = new RecordHeaders();
    byte[] bytes = serializer.serialize(topic, headers, user);

    Object deserialized = getDeserializerWithAllowedPackages(
        null, "io.confluent.kafka.serializers.json.")
        .deserialize(topic, headers, bytes);
    assertEquals(user, deserialized);
  }

  @Test
  public void javaTypeAllowlistRejectsClassOutsidePackage() {
    User user = new User("john", "doe", (short) 50, "jack", null);
    RecordHeaders headers = new RecordHeaders();
    byte[] bytes = serializer.serialize(topic, headers, user);

    KafkaJsonSchemaDeserializer<Object> deser =
        getDeserializerWithAllowedPackages(null, "com.mycorp.");
    SerializationException ex = assertThrows(SerializationException.class,
        () -> deser.deserialize(topic, headers, bytes));
    assertTrue(ex.getMessage(),
        ex.getMessage().contains("not in json.type.allowed.packages")
            || (ex.getCause() != null
                && ex.getCause().getMessage().contains("not in json.type.allowed.packages")));
  }

  @Test
  public void javaTypeAllowlistEmptyDisablesResolution() {
    User user = new User("john", "doe", (short) 50, "jack", null);
    RecordHeaders headers = new RecordHeaders();
    byte[] bytes = serializer.serialize(topic, headers, user);

    KafkaJsonSchemaDeserializer<Object> deser =
        getDeserializerWithAllowedPackages(null, "");
    SerializationException ex = assertThrows(SerializationException.class,
        () -> deser.deserialize(topic, headers, bytes));
    String msg = ex.getMessage() + (ex.getCause() != null ? " | " + ex.getCause().getMessage() : "");
    assertTrue(msg, msg.contains("javaType resolution is disabled"));
  }

  @Test
  public void javaTypeAllowlistTreatsEmptyStringEntryAsNoop() {
    User user = new User("john", "doe", (short) 50, "jack", null);
    RecordHeaders headers = new RecordHeaders();
    byte[] bytes = serializer.serialize(topic, headers, user);

    // A list entry of "" must not act as a wildcard (every string startsWith("")).
    KafkaJsonSchemaDeserializer<Object> deser =
        getDeserializerWithAllowedPackages(null, ",");
    SerializationException ex = assertThrows(SerializationException.class,
        () -> deser.deserialize(topic, headers, bytes));
    String msg = ex.getMessage() + (ex.getCause() != null ? " | " + ex.getCause().getMessage() : "");
    assertTrue(msg, msg.contains("not in json.type.allowed.packages"));
  }

  @Test
  public void javaTypeRefusesScalarPayload() throws Exception {
    String schemaStr = "{\"type\":\"string\","
        + "\"javaType\":\"java.lang.String\"}";
    JsonSchema schema = new JsonSchema(schemaStr);
    schemaRegistry.register(topic + "-value", schema);

    RecordHeaders headers = new RecordHeaders();
    byte[] bytes = latestSerializer.serialize(topic, headers, "hello");

    KafkaJsonSchemaDeserializer<Object> deser = getDeserializer(null);
    SerializationException ex = assertThrows(SerializationException.class,
        () -> deser.deserialize(topic, headers, bytes));
    String msg = ex.getMessage() + (ex.getCause() != null ? " | " + ex.getCause().getMessage() : "");
    assertTrue(msg, msg.contains("non-object/array JSON payload"));
  }

  private <T> KafkaJsonSchemaDeserializer<T> getDeserializerWithAllowedPackages(
      Class<T> cls, String allowedPackages) {
    HashMap cfg = new HashMap(config);
    cfg.put(KafkaJsonSchemaDeserializerConfig.TYPE_ALLOWED_PACKAGES, allowedPackages);
    return new KafkaJsonSchemaDeserializer<>(schemaRegistry, cfg, cls);
  }

  @Test(expected = SerializationException.class)
  public void serializeInvalidUser() throws Exception {
    User user = new User("john", "doe", (short) -1, "jack", LocalDate.parse("2018-12-27"));

    RecordHeaders headers = new RecordHeaders();
    byte[] bytes = serializer.serialize("foo", headers, user);
    Object deserialized = getDeserializer(User.class).deserialize(topic, headers, bytes);
    assertEquals(user, deserialized);
  }

  @Test
  public void testValidateBeforeDomainRules() throws Exception {
    Properties validateBeforeConfig = createSerializerConfig();
    validateBeforeConfig.put(
        KafkaJsonSchemaSerializerConfig.VALIDATE_BEFORE_DOMAIN_RULES, true);
    KafkaJsonSchemaSerializer<Object> validateBeforeSerializer =
        new KafkaJsonSchemaSerializer<>(schemaRegistry, new HashMap(validateBeforeConfig));

    // Valid user should succeed
    User validUser = new User("john", "doe", (short) 50, "jack", LocalDate.parse("2018-12-27"));
    RecordHeaders headers = new RecordHeaders();
    byte[] bytes = validateBeforeSerializer.serialize(topic, headers, validUser);
    Object deserialized = getDeserializer(User.class).deserialize(topic, headers, bytes);
    assertEquals(validUser, deserialized);

    // Invalid user (age < 0 violates @Min(0)) should fail validation before domain rules
    User invalidUser = new User("john", "doe", (short) -1, "jack", LocalDate.parse("2018-12-27"));
    RecordHeaders headers2 = new RecordHeaders();
    assertThrows(SerializationException.class,
        () -> validateBeforeSerializer.serialize(topic, headers2, invalidUser));
  }

  @Test
  public void serializeUserIgnoreNulls() throws Exception {
    User user = new User("john", "doe", (short) 50, "jack", null);
    JsonSchema userSchema = JsonSchemaUtils.getSchema(user, null, false, null);
    schemaRegistry.register(topic + "-value", userSchema);

    RecordHeaders headers = new RecordHeaders();
    byte[] bytes = latestSerializer.serialize(topic, headers, user);
    Object deserialized = getDeserializer(User.class).deserialize(topic, headers, bytes);
    assertEquals(user, deserialized);
  }

  @Test
  public void serializeUserRef() throws Exception {
    String schema = "{\n"
        + "  \"$schema\": \"http://json-schema.org/draft-07/schema#\",\n"
        + "  \"title\": \"Schema references\",\n"
        + "  \"description\": \"List of schema references for multiple types in a single topic\",\n"
        + "  \"oneOf\": [\n"
        + "    { \"$ref\": \"customer.json\"},\n"
        + "    { \"$ref\": \"user.json\"}\n"
        + "  ]\n"
        + "}";

    Customer customer = new Customer("acme", null);
    User user = new User("john", "doe", (short) 50, "jack", null);
    JsonSchema userSchema = JsonSchemaUtils.getSchema(user);
    JsonSchema customerSchema = JsonSchemaUtils.getSchema(customer);
    schemaRegistry.register("user", userSchema);
    schemaRegistry.register("customer", customerSchema);
    List<io.confluent.kafka.schemaregistry.client.rest.entities.SchemaReference> refs =
        ImmutableList.of(
            new io.confluent.kafka.schemaregistry.client.rest.entities.SchemaReference(
                "user.json", "user", 1),
            new io.confluent.kafka.schemaregistry.client.rest.entities.SchemaReference(
                "customer.json", "customer", 1));
    Map<String, String> resolvedRefs = ImmutableMap.of(
        "user.json", userSchema.canonicalString(),
        "customer.json", customerSchema.canonicalString());
    JsonSchema jsonSchema = new JsonSchema(schema, refs, resolvedRefs, null);
    schemaRegistry.register(topic + "-value", jsonSchema);

    RecordHeaders headers = new RecordHeaders();
    byte[] bytes = latestSerializer.serialize(topic, headers, user);

    // Test for javaType property
    Object deserialized = getDeserializer(null).deserialize(topic, headers, bytes);
    assertEquals(user, deserialized);

    headers = new RecordHeaders();
    bytes = latestSerializer.serialize(topic, headers, customer);

    // Test for javaType property
    deserialized = getDeserializer(null).deserialize(topic, headers, bytes);
    assertEquals(customer, deserialized);
  }

  @Test
  public void serializeRecordWithDefaults() throws Exception {
    schemaRegistry.register(topic + "-value", recordWithDefaultsSchema);

    String json = "{}";
    JsonNode record = new ObjectMapper().readTree(json);
    RecordHeaders headers = new RecordHeaders();
    byte[] bytes = latestSerializer.serialize(topic, headers, record);

    String expectedJson = "{\n"
        + "    \"null\": null,\n"
        + "    \"boolean\": true,\n"
        + "    \"number\": 123,\n"
        + "    \"string\": \"abc\"\n"
        + "}";
    JsonNode expectedRecord = new ObjectMapper().readTree(expectedJson);
    Object deserialized = getDeserializer(null).deserialize(topic, headers, bytes);
    assertEquals(expectedRecord, deserialized);
  }

  @Test
  public void serializeRecordEnvelope() throws Exception {
    String json = "{\n"
        + "    \"null\": null,\n"
        + "    \"boolean\": true,\n"
        + "    \"number\": 123,\n"
        + "    \"string\": \"abc\"\n"
        + "}";
    ObjectMapper objectMapper = new ObjectMapper();
    JsonNode record = objectMapper.readTree(json);
    JsonNode schemaNode = objectMapper.readTree(recordWithDefaultsSchemaString);
    JsonNode envelope = JsonSchemaUtils.envelope(schemaNode, record);

    RecordHeaders headers = new RecordHeaders();
    byte[] bytes = serializer.serialize(topic, headers, envelope);

    Object deserialized = getDeserializer(null).deserialize(topic, headers, bytes);
    assertEquals(record, deserialized);
  }

  @Test
  public void serializeRecordEnvelopeWithoutDetection() throws Exception {
    Properties noDetectionConfig = createSerializerConfig();
    noDetectionConfig.put(KafkaJsonSchemaSerializerConfig.JSON_ENVELOPE_DETECTION, false);
    KafkaJsonSchemaSerializer<Object> noDetectionSerializer =
        new KafkaJsonSchemaSerializer<>(schemaRegistry, new HashMap(noDetectionConfig));

    String json = "{\n"
        + "    \"null\": null,\n"
        + "    \"boolean\": true,\n"
        + "    \"number\": 123,\n"
        + "    \"string\": \"abc\"\n"
        + "}";
    ObjectMapper objectMapper = new ObjectMapper();
    JsonNode record = objectMapper.readTree(json);
    JsonNode schemaNode = objectMapper.readTree(recordWithDefaultsSchemaString);
    JsonNode envelope = JsonSchemaUtils.envelope(schemaNode, record);

    RecordHeaders headers = new RecordHeaders();
    byte[] bytes = noDetectionSerializer.serialize(topic, headers, envelope);

    Object deserialized = getDeserializer(null).deserialize(topic, headers, bytes);
    assertEquals(envelope, deserialized);
  }

  @Test
  public void testKafkaJsonSchemaDeserializerWithAssociatedNameStrategy()
      throws IOException, RestClientException {
    User user = new User("john", "doe", (short) 50, "jack", null);
    JsonSchema schema = JsonSchemaUtils.getSchema(user);
    schemaRegistry.register("mysubject", schema);
    AssociationCreateOrUpdateRequest request = new AssociationCreateOrUpdateRequest(
        topic,
        "myresourcens",
        "123",
        "topic",
        ImmutableList.of(
            new AssociationCreateOrUpdateInfo(
                "mysubject",
                "value",
                LifecyclePolicy.WEAK,
                false,
                null,
                null
            )
        )
    );
    schemaRegistry.createAssociation(request);

    Map configs = ImmutableMap.of(
        KafkaJsonSchemaDeserializerConfig.SCHEMA_REGISTRY_URL_CONFIG,
        "bogus",
        KafkaJsonSchemaDeserializerConfig.AUTO_REGISTER_SCHEMAS,
        false,
        KafkaJsonSchemaDeserializerConfig.USE_LATEST_VERSION,
        true,
        KafkaJsonSchemaDeserializerConfig.VALUE_SUBJECT_NAME_STRATEGY,
        AssociatedNameStrategy.class.getName()
    );
    serializer.configure(configs, false);
    deserializer.configure(configs, false);
    RecordHeaders headers = new RecordHeaders();
    byte[] bytes = serializer.serialize(topic, headers, user);
    assertEquals(user, deserializer.deserialize(topic, headers, bytes));

    // restore configs
    serializer.configure(new HashMap(config), false);
    deserializer.configure(new HashMap(config), false);
  }

  @Test
  public void testKafkaJsonSchemaSerializerWithAssociatedNameStrategyFallback()
      throws IOException, RestClientException {
    // No association is created, so it should fall back to TopicNameStrategy
    User user = new User("john", "doe", (short) 50, "jack", null);
    String fallbackTopic = "fallback-test";

    // Pre-register the schema with TopicNameStrategy subject name
    JsonSchema schema = JsonSchemaUtils.getSchema(user);
    schemaRegistry.register(fallbackTopic + "-value", schema);

    Map configs = ImmutableMap.of(
        KafkaJsonSchemaDeserializerConfig.SCHEMA_REGISTRY_URL_CONFIG,
        "bogus",
        KafkaJsonSchemaDeserializerConfig.AUTO_REGISTER_SCHEMAS,
        false,
        KafkaJsonSchemaDeserializerConfig.USE_LATEST_VERSION,
        true,
        KafkaJsonSchemaDeserializerConfig.VALUE_SUBJECT_NAME_STRATEGY,
        AssociatedNameStrategy.class.getName()
        // subject.name.strategy.fallback.type defaults to "TOPIC"
    );
    serializer.configure(configs, false);
    deserializer.configure(configs, false);
    RecordHeaders headers = new RecordHeaders();
    // Should fall back to TopicNameStrategy since no association exists
    byte[] bytes = serializer.serialize(fallbackTopic, headers, user);
    assertEquals(user, deserializer.deserialize(fallbackTopic, headers, bytes));

    // restore configs
    serializer.configure(new HashMap(config), false);
  }

  @Test
  public void testKafkaJsonSchemaSerializerWithAssociatedNameStrategyRecordFallback()
      throws IOException, RestClientException {
    // No association is created, so it should fall back to RecordNameStrategy
    User user = new User("john", "doe", (short) 50, "jack", null);

    // Pre-register the schema with RecordNameStrategy subject name
    JsonSchema schema = JsonSchemaUtils.getSchema(user);
    schemaRegistry.register("com.acme.User", schema);

    Map configs = ImmutableMap.of(
        KafkaJsonSchemaDeserializerConfig.SCHEMA_REGISTRY_URL_CONFIG,
        "bogus",
        KafkaJsonSchemaDeserializerConfig.AUTO_REGISTER_SCHEMAS,
        false,
        KafkaJsonSchemaDeserializerConfig.USE_LATEST_VERSION,
        false,
        KafkaJsonSchemaDeserializerConfig.VALUE_SUBJECT_NAME_STRATEGY,
        AssociatedNameStrategy.class.getName(),
        AssociatedNameStrategy.FALLBACK_TYPE,
        "RECORD"
    );
    serializer.configure(configs, false);
    deserializer.configure(configs, false);
    RecordHeaders headers = new RecordHeaders();
    // Should fall back to RecordNameStrategy since no association exists
    byte[] bytes = serializer.serialize(topic, headers, user);
    assertEquals(user, deserializer.deserialize(topic, headers, bytes));

    // restore configs
    serializer.configure(new HashMap(config), false);
  }

  @Test(expected = SerializationException.class)
  public void testKafkaJsonSchemaSerializerWithAssociatedNameStrategyNoFallback()
      throws IOException, RestClientException {
    // No association is created and fallback is disabled
    String noFallbackTopic = "no-fallback-test";
    User user = new User("john", "doe", (short) 50, "jack", null);

    Map configs = ImmutableMap.of(
        KafkaJsonSchemaDeserializerConfig.SCHEMA_REGISTRY_URL_CONFIG,
        "bogus",
        KafkaJsonSchemaDeserializerConfig.AUTO_REGISTER_SCHEMAS,
        false,
        KafkaJsonSchemaDeserializerConfig.USE_LATEST_VERSION,
        true,
        KafkaJsonSchemaDeserializerConfig.VALUE_SUBJECT_NAME_STRATEGY,
        AssociatedNameStrategy.class.getName(),
        AssociatedNameStrategy.FALLBACK_TYPE,
        "NONE"
    );
    serializer.configure(configs, false);
    RecordHeaders headers = new RecordHeaders();
    // Should throw SerializationException since no association exists and fallback is disabled
    serializer.serialize(noFallbackTopic, headers, user);
  }

  @Test
  public void testKafkaJsonSchemaDeserializerWithPreRegisteredUseLatestRecordNameStrategy()
      throws IOException, RestClientException {
    Map configs = ImmutableMap.of(
        KafkaJsonSchemaDeserializerConfig.SCHEMA_REGISTRY_URL_CONFIG,
        "bogus",
        KafkaJsonSchemaSerializerConfig.AUTO_REGISTER_SCHEMAS,
        false,
        KafkaJsonSchemaSerializerConfig.USE_LATEST_VERSION,
        true,
        KafkaJsonSchemaSerializerConfig.VALUE_SUBJECT_NAME_STRATEGY,
        RecordNameStrategy.class.getName()
    );
    serializer.configure(configs, false);
    deserializer.configure(configs, false);
    User user = new User("john", "doe", (short) 50, "jack", null);
    JsonSchema schema = JsonSchemaUtils.getSchema(user);
    schemaRegistry.register("com.acme.User", schema);
    RecordHeaders headers = new RecordHeaders();
    byte[] bytes = serializer.serialize(topic, headers, user);
    assertEquals(user, deserializer.deserialize(topic, headers, bytes));

    // restore configs
    serializer.configure(new HashMap(config), false);
  }

  // Generate javaType property
  @JsonSchemaInject(strings = {@JsonSchemaString(path="javaType",
      value="io.confluent.kafka.serializers.json.KafkaJsonSchemaSerializerTest$Customer")})
  public static class Customer {
    @JsonProperty
    public String customerName;
    @JsonProperty
    public LocalDate acquireDate;

    public Customer() {}

    public Customer(String customerName, LocalDate acquireDate) {
      this.customerName = customerName;
      this.acquireDate = acquireDate;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      Customer customer = (Customer) o;
      return Objects.equals(customerName, customer.customerName)
          && Objects.equals(acquireDate, customer.acquireDate);
    }

    @Override
    public int hashCode() {
      return Objects.hash(customerName, acquireDate);
    }
  }

  // Generate javaType property
  @JsonSchemaInject(strings = {@JsonSchemaString(path="javaType",
      value="io.confluent.kafka.serializers.json.KafkaJsonSchemaSerializerTest$User"),
      @JsonSchemaString(path="title", value="com.acme.User")})
  public static class User {
    @JsonProperty
    public String firstName;
    @JsonProperty
    public String lastName;
    @JsonProperty
    @Min(0)
    public short age;
    @JsonProperty
    public Optional<String> nickName;
    @JsonProperty
    public LocalDate birthdate;

    public User() {}

    public User(String firstName, String lastName, short age, String nickName, LocalDate birthdate) {
      this.firstName = firstName;
      this.lastName = lastName;
      this.age = age;
      this.nickName = Optional.ofNullable(nickName);
      this.birthdate = birthdate;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      User user = (User) o;
      return age == user.age
          && Objects.equals(firstName, user.firstName)
          && Objects.equals(lastName, user.lastName)
          && Objects.equals(nickName, user.nickName)
          && Objects.equals(birthdate, user.birthdate);
    }

    @Override
    public int hashCode() {
      return Objects.hash(firstName, lastName, age, nickName, birthdate);
    }
  }

  @Test
  public void testDeserializeWithSchemaFunction() throws Exception {
    User user = new User("john", "doe", (short) 50, "jack", LocalDate.parse("2018-12-27"));

    RecordHeaders headers = new RecordHeaders();
    byte[] bytes = serializer.serialize(topic, headers, user);

    // Test deserializeWithSchema with a function that returns the same schema
    ParsedSchemaAndValue schemaAndValue = getDeserializer(User.class)
        .deserializeWithSchema(topic, headers, bytes, writerSchema -> writerSchema);

    ParsedSchema expectedSchema = JsonSchemaUtils.getSchema(
        user, null, null, true, true, serializer.objectMapper(), schemaRegistry);
    assertEquals(expectedSchema.normalize().canonicalString(),
        schemaAndValue.getSchema().normalize().canonicalString());
    assertEquals(user, schemaAndValue.getValue());

    // Test with null function (should use default behavior)
    schemaAndValue = getDeserializer(User.class)
        .deserializeWithSchema(topic, headers, bytes, null);
    assertEquals(expectedSchema.normalize().canonicalString(),
        schemaAndValue.getSchema().normalize().canonicalString());
    assertEquals(user, schemaAndValue.getValue());
  }
}
