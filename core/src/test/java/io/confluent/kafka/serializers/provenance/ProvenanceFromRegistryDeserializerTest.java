/*
 * Copyright 2026 Confluent Inc.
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

package io.confluent.kafka.serializers.provenance;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.DynamicMessage;
import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.entities.Config;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaProvenance;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.schemaregistry.json.JsonSchema;
import io.confluent.kafka.schemaregistry.json.JsonSchemaUtils;
import io.confluent.kafka.schemaregistry.protobuf.ProtobufSchema;
import io.confluent.kafka.schemaregistry.type.logical.provenance.ProvenanceMockSchemaRegistryClient;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaDeserializer;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaSerializer;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufDeserializer;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufSerializer;
import io.confluent.kafka.serializers.provenance.strategy.ClientProvenanceStrategy;
import io.confluent.kafka.serializers.provenance.strategy.ProvenanceStrategy;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.GenericRecordBuilder;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * {@code provenance.algorithm=registry}: one deserializer reads a subject the registry says is
 * ENABLED by provenance, and any other as {@code disabled} would, asking once per subject and
 * failing a record, rather than reading it as usual, when the registry cannot say.
 *
 * <p>Each history drops a column and re-adds one at its name or number: by provenance the re-added
 * column is new, so it does not take the old value, which a read by name or number gives it.
 */
class ProvenanceFromRegistryDeserializerTest {

  private static final String ON = "on";
  private static final String OFF = "off";
  private static final ObjectMapper MAPPER = new ObjectMapper();

  private CountingClient client;

  @BeforeEach
  void init() throws Exception {
    client = new CountingClient();
    Config enabled = new Config();
    enabled.setProvenanceAlgorithm("ENABLED");
    client.updateConfig(ON + "-value", enabled);
  }

  // --- Avro --------------------------------------------------------------------------------------

  @Test
  void avroReadsOnlyTheEnabledSubjectByProvenance() throws Exception {
    KafkaAvroDeserializer deserializer = new KafkaAvroDeserializer(client, config());
    assertEquals("none", avroNote(deserializer, ON, avroHistory(ON)));
    assertEquals("old", avroNote(deserializer, OFF, avroHistory(OFF)));
  }

  @Test
  void eachSubjectIsAskedOnceAndADisabledOneCostsNothingMore() throws Exception {
    byte[] on = avroHistory(ON);
    byte[] off = avroHistory(OFF);
    KafkaAvroDeserializer deserializer = new KafkaAvroDeserializer(client, config());
    for (int i = 0; i < 3; i++) {
      assertEquals("old", avroNote(deserializer, OFF, off));
    }
    assertEquals(1, client.questions.get());
    assertEquals(0, client.pairs.get());

    for (int i = 0; i < 3; i++) {
      assertEquals("none", avroNote(deserializer, ON, on));
    }
    assertEquals(2, client.questions.get());
    assertEquals(1, client.pairs.get());

    // A record read without a reader schema needs no provenance, so asks nothing.
    byte[] plain = avroHistory("plain");
    deserializer.deserialize("plain", plain);
    assertEquals(2, client.questions.get());
  }

  @Test
  void aSubjectEnabledLaterIsReadByProvenanceOnceItsAnswerExpires() throws Exception {
    byte[] off = avroHistory(OFF);
    Map<String, Object> config = config();
    config.put("provenance.cache.ttl.sec", 0);
    KafkaAvroDeserializer deserializer = new KafkaAvroDeserializer(client, config);
    assertEquals("old", avroNote(deserializer, OFF, off));

    Config enabled = new Config();
    enabled.setProvenanceAlgorithm("ENABLED");
    client.updateConfig(OFF + "-value", enabled);
    assertEquals("none", avroNote(deserializer, OFF, off));
  }

  @Test
  void aRecordFailsWhenTheRegistryCannotSayAndAsksAgainNextTime() throws Exception {
    byte[] off = avroHistory(OFF);
    KafkaAvroDeserializer deserializer = new KafkaAvroDeserializer(client, config());

    client.failure = Failure.UNREACHABLE;
    assertTrue(trace(assertThrows(Exception.class, () -> avroNote(deserializer, OFF, off)))
        .contains("Could not learn whether subject off-value reads by provenance"));
    assertThrows(Exception.class, () -> avroNote(deserializer, OFF, off));
    assertEquals(2, client.questions.get());

    client.failure = Failure.FORBIDDEN;
    assertTrue(causedBy(assertThrows(Exception.class, () -> avroNote(deserializer, OFF, off)),
        AuthorizationException.class));

    client.failure = Failure.OLDER_REGISTRY;
    assertTrue(trace(assertThrows(Exception.class, () -> avroNote(deserializer, OFF, off)))
        .contains("may predate provenanceAlgorithm"));

    client.failure = Failure.NONE;
    assertEquals("old", avroNote(deserializer, OFF, off));
  }

  @Test
  void aStrategyThatCannotSayFailsTheRecord() throws Exception {
    byte[] off = avroHistory(OFF);
    Map<String, Object> config = config();
    config.put("provenance.strategy", PairsOnly.class);
    KafkaAvroDeserializer deserializer = new KafkaAvroDeserializer(client, config);
    assertTrue(trace(assertThrows(Exception.class, () -> avroNote(deserializer, OFF, off)))
        .contains("cannot say whether a subject reads by provenance"));
  }

  // v1 [id, note], v2 [id], v3 [id, note]: a record of v1 with note "old".
  private byte[] avroHistory(String topic) throws Exception {
    Schema v1 = avro("{\"name\":\"note\",\"type\":\"string\"}");
    client.register(topic + "-value", new AvroSchema(v1));
    byte[] bytes = new KafkaAvroSerializer(client, serializerConfig()).serialize(topic,
        new GenericRecordBuilder(v1).set("id", 7).set("note", "old").build());
    client.register(topic + "-value", new AvroSchema(avro()));
    client.register(topic + "-value", new AvroSchema(avroV3()));
    return bytes;
  }

  private static String avroNote(KafkaAvroDeserializer deserializer, String topic, byte[] bytes) {
    GenericRecord read = (GenericRecord) deserializer.deserializeWithSchema(
        topic, new RecordHeaders(), bytes, avroV3()).getValue();
    return read.get("note").toString();
  }

  private static Schema avroV3() {
    return avro("{\"name\":\"note\",\"type\":\"string\",\"default\":\"none\"}");
  }

  private static Schema avro(String... more) {
    return new Schema.Parser().parse("{\"type\":\"record\",\"name\":\"Row\",\"namespace\":\"p\","
        + "\"fields\":[{\"name\":\"id\",\"type\":\"int\"}"
        + (more.length > 0 ? "," + String.join(",", more) : "") + "]}");
  }

  // --- Protobuf ----------------------------------------------------------------------------------

  @Test
  void protobufReadsOnlyTheEnabledSubjectByProvenance() throws Exception {
    KafkaProtobufDeserializer<DynamicMessage> deserializer =
        new KafkaProtobufDeserializer<>(client, config());
    assertEquals("", protobufMemo(deserializer, ON, protobufHistory(ON)));
    assertEquals("ada", protobufMemo(deserializer, OFF, protobufHistory(OFF)));
  }

  @Test
  void aMessageTheReaderDoesNotDeclareFailsOnlyTheEnabledSubject() throws Exception {
    // Read as usual, the refund's amount is the order's total; by provenance the record fails.
    KafkaProtobufDeserializer<DynamicMessage> deserializer =
        new KafkaProtobufDeserializer<>(client, config());
    ProtobufSchema reader = file("message Order { int32 id = 1; int32 total = 2; }");
    DynamicMessage off = (DynamicMessage) deserializer.deserializeWithSchema(
        OFF, new RecordHeaders(), refundHistory(OFF, reader), writer -> reader).getValue();
    assertEquals(42, off.getField(off.getDescriptorForType().findFieldByName("total")));
    byte[] on = refundHistory(ON, reader);
    assertTrue(trace(assertThrows(Exception.class, () -> deserializer.deserializeWithSchema(
        ON, new RecordHeaders(), on, writer -> reader)))
        .contains("p.Refund, which the reader schema does not declare"));
  }

  // v1 [id = 1, note = 2], v2 [id = 1], v3 [id = 1, memo = 2]: a record of v1 with note "ada".
  private byte[] protobufHistory(String topic) throws Exception {
    ProtobufSchema v1 = row("int32 id = 1;", "string note = 2;");
    client.register(topic + "-value", v1);
    Descriptor row = v1.toDescriptor();
    byte[] bytes = new KafkaProtobufSerializer<DynamicMessage>(client, serializerConfig())
        .serialize(topic, DynamicMessage.newBuilder(row)
            .setField(row.findFieldByName("id"), 7)
            .setField(row.findFieldByName("note"), "ada").build());
    client.register(topic + "-value", row("int32 id = 1;"));
    client.register(topic + "-value", protobufV3());
    return bytes;
  }

  private static Object protobufMemo(KafkaProtobufDeserializer<DynamicMessage> deserializer,
      String topic, byte[] bytes) {
    ProtobufSchema v3 = protobufV3();
    DynamicMessage read = (DynamicMessage) deserializer.deserializeWithSchema(
        topic, new RecordHeaders(), bytes, writer -> v3).getValue();
    return read.getField(read.getDescriptorForType().findFieldByName("memo"));
  }

  // A refund, written by a file declaring an order and a refund, read by an order-only reader.
  private byte[] refundHistory(String topic, ProtobufSchema reader) throws Exception {
    ProtobufSchema writer = file("message Order { int32 id = 1; int32 total = 2; }",
        "message Refund { int32 id = 1; int32 amount = 2; }");
    client.register(topic + "-value", writer);
    Descriptor refund = writer.toDescriptor("p.Refund");
    byte[] bytes = new KafkaProtobufSerializer<DynamicMessage>(client, serializerConfig())
        .serialize(topic, DynamicMessage.newBuilder(refund)
            .setField(refund.findFieldByName("id"), 7)
            .setField(refund.findFieldByName("amount"), 42).build());
    client.register(topic + "-value", reader);
    return bytes;
  }

  private static ProtobufSchema protobufV3() {
    return row("int32 id = 1;", "string memo = 2;");
  }

  private static ProtobufSchema row(String... members) {
    return file("message Row {\n  " + String.join("\n  ", members) + "\n}");
  }

  private static ProtobufSchema file(String... members) {
    return new ProtobufSchema("syntax = \"proto3\";\npackage p;\n" + String.join("\n", members)
        + "\n");
  }

  // --- JSON Schema -------------------------------------------------------------------------------

  @Test
  void jsonSchemaReadsOnlyTheEnabledSubjectByProvenance() throws Exception {
    KafkaJsonSchemaDeserializer<JsonNode> deserializer =
        new KafkaJsonSchemaDeserializer<>(client, config());
    assertFalse(json(deserializer, ON, jsonHistory(ON)).has("note"));
    assertEquals("ada", json(deserializer, OFF, jsonHistory(OFF)).get("note").asText());
  }

  // v1 [id, note], v2 [id], v3 [id, note]: a record of v1 with note "ada".
  private byte[] jsonHistory(String topic) throws Exception {
    JsonSchema v1 = object("\"note\": {\"type\": \"string\"}");
    client.register(topic + "-value", v1);
    byte[] bytes = new KafkaJsonSchemaSerializer<Object>(client, serializerConfig()).serialize(
        topic, JsonSchemaUtils.envelope(v1, MAPPER.readTree("{\"id\": 7, \"note\": \"ada\"}")));
    client.register(topic + "-value", object());
    client.register(topic + "-value", jsonV3());
    return bytes;
  }

  private static JsonNode json(KafkaJsonSchemaDeserializer<JsonNode> deserializer, String topic,
      byte[] bytes) {
    JsonSchema v3 = jsonV3();
    return (JsonNode) deserializer.deserializeWithSchema(
        topic, new RecordHeaders(), bytes, writer -> v3).getValue();
  }

  // The description only keeps v3 from being deduplicated into v1, which it otherwise equals.
  private static JsonSchema jsonV3() {
    return object("\"note\": {\"type\": \"string\", \"description\": \"new\"}");
  }

  private static JsonSchema object(String... more) {
    return new JsonSchema("{\"type\": \"object\", \"title\": \"Row\", \"properties\": {"
        + "\"id\": {\"type\": \"number\"}"
        + (more.length > 0 ? ", " + String.join(", ", more) : "") + "}}");
  }

  // --- Shared ------------------------------------------------------------------------------------

  private static Map<String, Object> config() {
    Map<String, Object> config = serializerConfig();
    config.put("provenance.algorithm", "registry");
    return config;
  }

  private static Map<String, Object> serializerConfig() {
    Map<String, Object> config = new HashMap<>();
    config.put("schema.registry.url", "bogus");
    config.put("auto.register.schemas", false);
    config.put("use.latest.version", false);
    return config;
  }

  private static boolean causedBy(Throwable e, Class<? extends Throwable> type) {
    for (Throwable t = e; t != null; t = t.getCause()) {
      if (type.isInstance(t)) {
        return true;
      }
    }
    return false;
  }

  private static String trace(Throwable e) {
    StringWriter trace = new StringWriter();
    e.printStackTrace(new PrintWriter(trace));
    return trace.toString();
  }

  enum Failure { NONE, UNREACHABLE, FORBIDDEN, OLDER_REGISTRY }

  // Counts the questions about a subject's setting and the provenance pairings asked for, and
  // fails the questions as set.
  static final class CountingClient extends ProvenanceMockSchemaRegistryClient {
    final AtomicInteger questions = new AtomicInteger();
    final AtomicInteger pairs = new AtomicInteger();
    volatile Failure failure = Failure.NONE;

    @Override
    public SchemaProvenance getProvenanceByVersion(String subject, String fromVersion,
        String toVersion, boolean includeInterior, String compatibilityPolicy, boolean ifEnabled)
        throws IOException, RestClientException {
      if (ifEnabled) {
        questions.incrementAndGet();
        switch (failure) {
          case UNREACHABLE:
            throw new IOException("down");
          case FORBIDDEN:
            throw new RestClientException("no", 403, 40301);
          case OLDER_REGISTRY:
            SchemaProvenance answer = super.getProvenanceByVersion(subject, fromVersion,
                toVersion, includeInterior, compatibilityPolicy, false);
            answer.setProvenanceAlgorithm(null);
            return answer;
          default:
            break;
        }
      }
      return super.getProvenanceByVersion(subject, fromVersion, toVersion, includeInterior,
          compatibilityPolicy, ifEnabled);
    }

    @Override
    public SchemaProvenance getProvenanceById(String subject, int fromId, int toId,
        boolean includeInterior) throws IOException, RestClientException {
      pairs.incrementAndGet();
      return super.getProvenanceById(subject, fromId, toId, includeInterior);
    }

    @Override
    public SchemaProvenance getProvenanceToVersion(String subject, int fromId, int toVersion,
        boolean includeInterior) throws IOException, RestClientException {
      pairs.incrementAndGet();
      return super.getProvenanceToVersion(subject, fromId, toVersion, includeInterior);
    }
  }

  /** A strategy that pairs versions but cannot say whether a subject reads by provenance. */
  public static class PairsOnly implements ProvenanceStrategy {
    @Override
    public void configure(Map<String, ?> configs) {
    }

    @Override
    public SchemaProvenance provenance(SchemaRegistryClient client, String subject, int fromId,
        int toId) {
      return new ClientProvenanceStrategy().provenance(client, subject, fromId, toId);
    }
  }
}
