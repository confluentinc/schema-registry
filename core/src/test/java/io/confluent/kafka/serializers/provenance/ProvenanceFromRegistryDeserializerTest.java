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

package io.confluent.kafka.serializers.provenance;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.DynamicMessage;
import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.avro.AvroSchemaProvider;
import io.confluent.kafka.schemaregistry.client.MockSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.entities.Config;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaProvenance;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.schemaregistry.json.JsonSchema;
import io.confluent.kafka.schemaregistry.json.JsonSchemaProvider;
import io.confluent.kafka.schemaregistry.json.JsonSchemaUtils;
import io.confluent.kafka.schemaregistry.protobuf.ProtobufSchema;
import io.confluent.kafka.schemaregistry.protobuf.ProtobufSchemaProvider;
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
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.GenericRecordBuilder;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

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

  // --- Every format ------------------------------------------------------------------------------

  static Stream<Format> formats() {
    return Stream.of(new AvroFormat(), new ProtobufFormat(), new JsonFormat());
  }

  @ParameterizedTest
  @MethodSource("formats")
  void onlyTheEnabledSubjectIsReadByProvenance(Format format) throws Exception {
    Object deserializer = format.deserializer(client, config());
    assertEquals(format.byProvenance(), format.read(deserializer, ON, format.history(client, ON)));
    assertEquals(format.byName(), format.read(deserializer, OFF, format.history(client, OFF)));
  }

  // The plain mock, which a mock:// URL gives, cannot compute provenance but answers the question.
  @ParameterizedTest
  @MethodSource("formats")
  void thePlainMockReadsASubjectThatIsNotEnabledAsUsual(Format format) throws Exception {
    SchemaRegistryClient plain = new MockSchemaRegistryClient(Arrays.asList(
        new AvroSchemaProvider(), new ProtobufSchemaProvider(), new JsonSchemaProvider()));
    Object deserializer = format.deserializer(plain, config());
    assertEquals(format.byName(), format.read(deserializer, OFF, format.history(plain, OFF)));

    // An ENABLED subject is not read as usual: its record fails.
    Config enabled = new Config();
    enabled.setProvenanceAlgorithm("ENABLED");
    plain.updateConfig(ON + "-value", enabled);
    byte[] on = format.history(plain, ON);
    assertThrows(Exception.class, () -> format.read(deserializer, ON, on));
  }

  @ParameterizedTest
  @MethodSource("formats")
  void eachSubjectIsAskedOnceAndADisabledOneCostsNothingMore(Format format) throws Exception {
    byte[] on = format.history(client, ON);
    byte[] off = format.history(client, OFF);
    Object deserializer = format.deserializer(client, config());
    for (int i = 0; i < 3; i++) {
      assertEquals(format.byName(), format.read(deserializer, OFF, off));
    }
    assertEquals(1, client.questions.get());
    assertEquals(0, client.pairs.get());

    // An enabled subject: one more question, then pairing as with provenance.algorithm=enabled.
    assertEquals(format.byProvenance(), format.read(deserializer, ON, on));
    int pairs = client.pairs.get();
    assertTrue(pairs >= 1);
    for (int i = 0; i < 2; i++) {
      assertEquals(format.byProvenance(), format.read(deserializer, ON, on));
    }
    assertEquals(2, client.questions.get());
    assertEquals(pairs, client.pairs.get());

    // A record read without a reader schema needs no provenance, so asks nothing.
    format.readWithoutReader(deserializer, "plain", format.history(client, "plain"));
    assertEquals(2, client.questions.get());
  }

  @ParameterizedTest
  @MethodSource("formats")
  void aSubjectEnabledLaterIsReadByProvenanceOnceItsAnswerExpires(Format format)
      throws Exception {
    byte[] off = format.history(client, OFF);
    Map<String, Object> config = config();
    config.put("provenance.cache.ttl.sec", 0);
    Object deserializer = format.deserializer(client, config);
    assertEquals(format.byName(), format.read(deserializer, OFF, off));

    Config enabled = new Config();
    enabled.setProvenanceAlgorithm("ENABLED");
    client.updateConfig(OFF + "-value", enabled);
    assertEquals(format.byProvenance(), format.read(deserializer, OFF, off));
  }

  @ParameterizedTest
  @MethodSource("formats")
  void aRecordFailsWhenTheRegistryCannotSayAndAsksAgainNextTime(Format format)
      throws Exception {
    byte[] off = format.history(client, OFF);
    // A TTL of 0, so no back-off: each record asks, as each failure here is a different one.
    Map<String, Object> config = config();
    config.put("provenance.cache.ttl.sec", 0);
    Object deserializer = format.deserializer(client, config);

    client.failure = Failure.UNREACHABLE;
    assertTrue(trace(assertThrows(Exception.class, () -> format.read(deserializer, OFF, off)))
        .contains("Could not learn whether subject off-value reads by provenance"));
    assertThrows(Exception.class, () -> format.read(deserializer, OFF, off));
    assertEquals(2, client.questions.get());

    client.failure = Failure.FORBIDDEN;
    assertTrue(causedBy(assertThrows(Exception.class, () -> format.read(deserializer, OFF, off)),
        AuthorizationException.class));

    client.failure = Failure.OLDER_REGISTRY;
    assertTrue(trace(assertThrows(Exception.class, () -> format.read(deserializer, OFF, off)))
        .contains("may predate provenanceAlgorithm"));

    client.failure = Failure.OLDER_REGISTRY_ERROR;
    assertTrue(trace(assertThrows(Exception.class, () -> format.read(deserializer, OFF, off)))
        .contains("Could not learn whether subject off-value reads by provenance"));

    client.failure = Failure.NONE;
    assertEquals(format.byName(), format.read(deserializer, OFF, off));
  }

  @ParameterizedTest
  @MethodSource("formats")
  void anEnabledSubjectWhoseLatestVersionCannotBeComputedStillReplaysByProvenance(Format format)
      throws Exception {
    // The latest version has no logical form, or there is no live latest version: the registry
    // answers the question with ENABLED rather than the error, and older pairs still pair.
    byte[] on = format.history(client, ON);
    for (Failure failure : new Failure[] {Failure.NO_LOGICAL_FORM, Failure.NO_LATEST}) {
      client.failure = failure;
      Object deserializer = format.deserializer(client, config());
      assertEquals(format.byProvenance(), format.read(deserializer, ON, on), failure.name());
    }
  }

  @ParameterizedTest
  @MethodSource("formats")
  void aStrategyThatCannotSayFailsTheRecord(Format format) throws Exception {
    byte[] off = format.history(client, OFF);
    Map<String, Object> config = config();
    config.put("provenance.strategy", PairsOnly.class);
    Object deserializer = format.deserializer(client, config);
    assertTrue(trace(assertThrows(Exception.class, () -> format.read(deserializer, OFF, off)))
        .contains("cannot say whether a subject reads by provenance"));
  }

  @Test
  void aSubjectEnabledLaterIsNoticedOnTheFirstRecordOfANewVersion() throws Exception {
    AvroFormat avro = new AvroFormat();
    byte[] old = avro.history(client, OFF);
    KafkaAvroDeserializer deserializer = new KafkaAvroDeserializer(client, config());
    assertEquals("old", avro.read(deserializer, OFF, old));
    assertEquals("old", avro.read(deserializer, OFF, old));
    assertEquals(1, client.questions.get());

    // Enabled, then a version only provenance pairs: its first record asks again, no TTL waited.
    Config enabled = new Config();
    enabled.setProvenanceAlgorithm("ENABLED");
    client.updateConfig(OFF + "-value", enabled);
    Schema v4 = avro("{\"name\":\"note\",\"type\":\"string\",\"default\":\"none\"}",
        "{\"name\":\"extra\",\"type\":\"int\",\"default\":0}");
    client.register(OFF + "-value", new AvroSchema(v4));
    byte[] fresh = new KafkaAvroSerializer(client, serializerConfig()).serialize(OFF,
        new GenericRecordBuilder(v4).set("id", 8).set("note", "fresh").set("extra", 1).build());
    assertEquals("fresh", avro.read(deserializer, OFF, fresh));
    assertEquals(2, client.questions.get());
    // From then on the subject reads by provenance, its older records too.
    assertEquals("none", avro.read(deserializer, OFF, old));
    assertEquals(2, client.questions.get());
  }

  @Test
  void anEnabledSubjectWhoseProvenanceCannotBeComputedReadsAsEnabledDoes() throws Exception {
    // A recursive schema has no provenance: asking about the subject fails as its pairing does,
    // which says it is ENABLED, so it falls back as provenance.algorithm=enabled does.
    Config enabled = new Config();
    enabled.setProvenanceAlgorithm("ENABLED");
    client.updateConfig("list-value", enabled);
    Schema v1 = node();
    client.register("list-value", new AvroSchema(v1));
    byte[] bytes = new KafkaAvroSerializer(client, serializerConfig()).serialize("list",
        new GenericRecordBuilder(v1).set("value", 1).set("next", null).build());
    Schema v2 = node("{\"name\":\"note\",\"type\":\"string\",\"default\":\"x\"}");
    client.register("list-value", new AvroSchema(v2));
    assertEquals(42220, assertThrows(RestClientException.class,
        () -> client.getProvenanceByVersion("list-value", "1", "2", false)).getErrorCode());

    Map<String, Object> asEnabled = serializerConfig();
    asEnabled.put("provenance.algorithm", "enabled");
    Object expected = new KafkaAvroDeserializer(client, asEnabled)
        .deserializeWithSchema("list", new RecordHeaders(), bytes, v2).getValue();
    KafkaAvroDeserializer deserializer = new KafkaAvroDeserializer(client, config());
    for (int i = 0; i < 2; i++) {
      assertEquals(expected, deserializer.deserializeWithSchema(
          "list", new RecordHeaders(), bytes, v2).getValue());
    }
    assertEquals(1, client.questions.get());
  }

  private static Schema node(String... more) {
    return new Schema.Parser().parse("{\"type\":\"record\",\"name\":\"Node\",\"namespace\":\"p\","
        + "\"fields\":[{\"name\":\"value\",\"type\":\"int\"},"
        + "{\"name\":\"next\",\"type\":[\"null\",\"Node\"],\"default\":null}"
        + (more.length > 0 ? "," + String.join(",", more) : "") + "]}");
  }

  /**
   * A format's history dropping a column and re-adding one at its name or number, a record written
   * before the drop, and what reading it with the latest version gives for the re-added column.
   */
  abstract static class Format {
    abstract byte[] history(SchemaRegistryClient client, String topic) throws Exception;

    abstract Object deserializer(SchemaRegistryClient client, Map<String, Object> config);

    // The re-added column as read with the latest version, or ABSENT.
    abstract String read(Object deserializer, String topic, byte[] bytes);

    abstract void readWithoutReader(Object deserializer, String topic, byte[] bytes);

    // What provenance reads: the re-added column is new.
    abstract String byProvenance();

    // What a read by name or number gives: the old value.
    abstract String byName();

    @Override
    public String toString() {
      return getClass().getSimpleName();
    }
  }

  static final String ABSENT = "<absent>";

  // --- Avro --------------------------------------------------------------------------------------

  // v1 [id, note], v2 [id], v3 [id, note]: a record of v1 with note "old".
  static final class AvroFormat extends Format {
    @Override
    byte[] history(SchemaRegistryClient client, String topic) throws Exception {
      Schema v1 = avro("{\"name\":\"note\",\"type\":\"string\"}");
      client.register(topic + "-value", new AvroSchema(v1));
      byte[] bytes = new KafkaAvroSerializer(client, serializerConfig()).serialize(topic,
          new GenericRecordBuilder(v1).set("id", 7).set("note", "old").build());
      client.register(topic + "-value", new AvroSchema(avro()));
      client.register(topic + "-value", new AvroSchema(avroV3()));
      return bytes;
    }

    @Override
    Object deserializer(SchemaRegistryClient client, Map<String, Object> config) {
      return new KafkaAvroDeserializer(client, config);
    }

    @Override
    String read(Object deserializer, String topic, byte[] bytes) {
      GenericRecord read = (GenericRecord) ((KafkaAvroDeserializer) deserializer)
          .deserializeWithSchema(topic, new RecordHeaders(), bytes, avroV3()).getValue();
      return read.get("note").toString();
    }

    @Override
    void readWithoutReader(Object deserializer, String topic, byte[] bytes) {
      ((KafkaAvroDeserializer) deserializer).deserialize(topic, bytes);
    }

    @Override
    String byProvenance() {
      return "none";
    }

    @Override
    String byName() {
      return "old";
    }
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
  static final class ProtobufFormat extends Format {
    @Override
    byte[] history(SchemaRegistryClient client, String topic) throws Exception {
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

    @Override
    Object deserializer(SchemaRegistryClient client, Map<String, Object> config) {
      return new KafkaProtobufDeserializer<DynamicMessage>(client, config);
    }

    @Override
    @SuppressWarnings("unchecked")
    String read(Object deserializer, String topic, byte[] bytes) {
      ProtobufSchema v3 = protobufV3();
      DynamicMessage read = (DynamicMessage) ((KafkaProtobufDeserializer<DynamicMessage>)
          deserializer).deserializeWithSchema(topic, new RecordHeaders(), bytes, writer -> v3)
          .getValue();
      return (String) read.getField(read.getDescriptorForType().findFieldByName("memo"));
    }

    @Override
    @SuppressWarnings("unchecked")
    void readWithoutReader(Object deserializer, String topic, byte[] bytes) {
      ((KafkaProtobufDeserializer<DynamicMessage>) deserializer).deserialize(topic, bytes);
    }

    @Override
    String byProvenance() {
      return "";
    }

    @Override
    String byName() {
      return "ada";
    }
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

  // v1 [id, note], v2 [id], v3 [id, note]: a record of v1 with note "ada".
  static final class JsonFormat extends Format {
    @Override
    byte[] history(SchemaRegistryClient client, String topic) throws Exception {
      JsonSchema v1 = object("\"note\": {\"type\": \"string\"}");
      client.register(topic + "-value", v1);
      byte[] bytes = new KafkaJsonSchemaSerializer<Object>(client, serializerConfig()).serialize(
          topic, JsonSchemaUtils.envelope(v1, MAPPER.readTree("{\"id\": 7, \"note\": \"ada\"}")));
      client.register(topic + "-value", object());
      client.register(topic + "-value", jsonV3());
      return bytes;
    }

    @Override
    Object deserializer(SchemaRegistryClient client, Map<String, Object> config) {
      return new KafkaJsonSchemaDeserializer<JsonNode>(client, config);
    }

    @Override
    @SuppressWarnings("unchecked")
    String read(Object deserializer, String topic, byte[] bytes) {
      JsonSchema v3 = jsonV3();
      JsonNode read = (JsonNode) ((KafkaJsonSchemaDeserializer<JsonNode>) deserializer)
          .deserializeWithSchema(topic, new RecordHeaders(), bytes, writer -> v3).getValue();
      return read.has("note") ? read.get("note").asText() : ABSENT;
    }

    @Override
    @SuppressWarnings("unchecked")
    void readWithoutReader(Object deserializer, String topic, byte[] bytes) {
      ((KafkaJsonSchemaDeserializer<JsonNode>) deserializer).deserialize(topic, bytes);
    }

    @Override
    String byProvenance() {
      return ABSENT;
    }

    @Override
    String byName() {
      return "ada";
    }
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

  enum Failure {
    NONE, UNREACHABLE, FORBIDDEN, OLDER_REGISTRY, OLDER_REGISTRY_ERROR, NO_LOGICAL_FORM, NO_LATEST
  }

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
          case OLDER_REGISTRY_ERROR:
            // A registry that ignores ifEnabled, failing to compute a subject it cannot know.
            throw new RestClientException("recursive", 422, 42220);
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

    // The latest version, as the registry computes it for an ENABLED subject's question.
    @Override
    public SchemaProvenance getProvenanceByVersion(String subject, String fromVersion,
        String toVersion, boolean includeInterior) throws IOException, RestClientException {
      if ("latest".equals(toVersion) && failure == Failure.NO_LOGICAL_FORM) {
        throw new RestClientException("no logical form", 422, 42201);
      }
      if ("latest".equals(toVersion) && failure == Failure.NO_LATEST) {
        throw new RestClientException("no live version", 404, 40402);
      }
      return super.getProvenanceByVersion(subject, fromVersion, toVersion, includeInterior);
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
