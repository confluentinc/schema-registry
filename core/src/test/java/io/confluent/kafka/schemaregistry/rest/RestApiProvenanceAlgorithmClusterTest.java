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

package io.confluent.kafka.schemaregistry.rest;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.confluent.kafka.schemaregistry.ClusterTestHarness;
import io.confluent.kafka.schemaregistry.CompatibilityLevel;
import io.confluent.kafka.schemaregistry.RestApp;
import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.RestService;
import io.confluent.kafka.schemaregistry.client.rest.entities.Config;
import io.confluent.kafka.schemaregistry.client.rest.entities.ProvenanceVersion;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaProvenance;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.ConfigUpdateRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.RegisterSchemaRequest;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.schemaregistry.rest.exceptions.Errors;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.List;
import java.util.Optional;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.GenericRecordBuilder;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.function.Executable;

/**
 * A subject's provenanceAlgorithm over REST: under LOGICAL, ENABLED pairs fields by provenance
 * check id and allows deleting them; it may be ENABLED only on a subject, and a subject with
 * versions cannot turn it off.
 */
@Tag("IntegrationTest")
public class RestApiProvenanceAlgorithmClusterTest {

  static final String BEFORE = "{\"type\":\"record\",\"name\":\"R\",\"namespace\":\"ns\","
      + "\"fields\":[{\"name\":\"id\",\"type\":\"int\"},{\"name\":\"a\",\"type\":\"string\"}]}";
  static final String RENAMED = "{\"type\":\"record\",\"name\":\"R\",\"namespace\":\"ns\","
      + "\"fields\":[{\"name\":\"id\",\"type\":\"int\"},"
      + "{\"name\":\"b\",\"type\":\"string\",\"aliases\":[\"a\"]}]}";
  static final String DROPPED = "{\"type\":\"record\",\"name\":\"R\",\"namespace\":\"ns\","
      + "\"fields\":[{\"name\":\"id\",\"type\":\"int\"}]}";
  static final String READDED = "{\"type\":\"record\",\"name\":\"R\",\"namespace\":\"ns\","
      + "\"fields\":[{\"name\":\"id\",\"type\":\"int\"},"
      + "{\"name\":\"a\",\"type\":\"string\",\"default\":\"none\"}]}";
  // A required field with a default: Iceberg v3 stores column defaults, v2 does not.
  static final String DEFAULTED = "{\"type\":\"record\",\"name\":\"R\",\"namespace\":\"ns\","
      + "\"fields\":[{\"name\":\"id\",\"type\":\"int\"},{\"name\":\"a\",\"type\":\"string\"},"
      + "{\"name\":\"c\",\"type\":\"int\",\"default\":0}]}";

  private final ClusterTestHarness harness =
      new ClusterTestHarness(1, true, CompatibilityLevel.BACKWARD.name);

  @BeforeEach
  public void setUpTest(TestInfo testInfo) throws Exception {
    harness.setUpTest(testInfo);
  }

  @AfterEach
  public void tearDown() throws Exception {
    harness.tearDown();
  }

  @Test
  public void testAnEnabledSubjectPairsFieldsByCheckIdAndMayDeleteOne() throws Exception {
    RestService client = harness.getRestApp().restClient;
    client.registerSchema(BEFORE, AvroSchema.TYPE, Collections.emptyList(), "enabled");
    client.updateConfig(logical("ENABLED"), "enabled");
    assertEquals(List.of(), testCompatibility(client, RENAMED, "enabled"));
    client.registerSchema(RENAMED, AvroSchema.TYPE, Collections.emptyList(), "enabled");
    client.registerSchema(DROPPED, AvroSchema.TYPE, Collections.emptyList(), "enabled");
    assertEquals("ENABLED", client.getConfig("enabled").getProvenanceAlgorithm());

    // Without provenance, the same deletion is a logical incompatibility.
    client.registerSchema(BEFORE, AvroSchema.TYPE, Collections.emptyList(), "disabled");
    client.updateConfig(logical(null), "disabled");
    assertFalse(testCompatibility(client, DROPPED, "disabled").isEmpty());
  }

  @Test
  public void testTheProvenanceValidityFlagUsesTheSubjectsChecks() throws Exception {
    RestService client = harness.getRestApp().restClient;
    client.registerSchema(BEFORE, AvroSchema.TYPE, Collections.emptyList(), "enabled");
    client.updateConfig(logical("ENABLED"), "enabled");
    client.registerSchema(DROPPED, AvroSchema.TYPE, Collections.emptyList(), "enabled");
    ProvenanceVersion step = client.getProvenanceByVersion(RestService.DEFAULT_REQUEST_PROPERTIES,
        "enabled", "1", "2", false, "LOGICAL").getVersions().get(1);
    assertEquals(Boolean.TRUE, step.getCompatible(), String.valueOf(step.getMessages()));

    // Native BACKWARD accepts the same deletion; the flag, paired by check id, does not.
    client.registerSchema(BEFORE, AvroSchema.TYPE, Collections.emptyList(), "disabled");
    client.registerSchema(DROPPED, AvroSchema.TYPE, Collections.emptyList(), "disabled");
    step = client.getProvenanceByVersion(RestService.DEFAULT_REQUEST_PROPERTIES,
        "disabled", "1", "2", false, "LOGICAL").getVersions().get(1);
    assertEquals(Boolean.FALSE, step.getCompatible());
    assertTrue(String.valueOf(step.getMessages()).contains("FIELD_DELETED"),
        String.valueOf(step.getMessages()));
  }

  @Test
  public void testTheProvenanceEndpointReportsTheSetting() throws Exception {
    RestService client = harness.getRestApp().restClient;
    client.registerSchema(BEFORE, AvroSchema.TYPE, Collections.emptyList(), "enabled");
    client.updateConfig(logical("ENABLED"), "enabled");
    client.registerSchema(BEFORE, AvroSchema.TYPE, Collections.emptyList(), "disabled");

    SchemaProvenance enabled = provenance(client, "enabled", false);
    assertEquals("ENABLED", enabled.getProvenanceAlgorithm());
    assertEquals(enabled, provenance(client, "enabled", true));
    SchemaProvenance disabled = provenance(client, "disabled", false);
    assertEquals("DISABLED", disabled.getProvenanceAlgorithm());
    assertEquals(1, disabled.getVersions().size());

    // With ifEnabled, a subject that is not ENABLED gets its name and setting only.
    SchemaProvenance stub = provenance(client, "disabled", true);
    assertEquals("disabled", stub.getSubject());
    assertEquals("DISABLED", stub.getProvenanceAlgorithm());
    assertNull(stub.getVersions());
    // A malformed version is still the request's mistake.
    assertErrorCode(42202, () -> client.getProvenanceByVersion(
        RestService.DEFAULT_REQUEST_PROPERTIES, "disabled", "1", "x", false, null, true));
    // So does a subject that does not exist, asked about as latest.
    assertEquals("DISABLED", client.getProvenanceByVersion(RestService.DEFAULT_REQUEST_PROPERTIES,
        "missing", "latest", "latest", false, null, true).getProvenanceAlgorithm());

    // The setting stands whatever the policy, as while hard-deleting under LENIENT.
    ConfigUpdateRequest lenient = new ConfigUpdateRequest();
    lenient.setCompatibilityPolicy("LENIENT");
    client.updateConfig(lenient, "enabled");
    assertEquals("ENABLED", provenance(client, "enabled", true).getProvenanceAlgorithm());
  }

  @Test
  public void testAnEnabledSubjectWhoseProvenanceCannotBeComputedIsStillAnswered()
      throws Exception {
    RestService client = harness.getRestApp().restClient;
    String recursive = "{\"type\":\"record\",\"name\":\"Node\",\"namespace\":\"ns\","
        + "\"fields\":[{\"name\":\"next\",\"type\":[\"null\",\"Node\"],\"default\":null}]}";
    client.registerSchema(recursive, AvroSchema.TYPE, Collections.emptyList(), "list");
    client.updateConfig(logical("ENABLED"), "list");
    // Asked with ifEnabled, it says ENABLED, which is what was asked; without, the error stands.
    SchemaProvenance answer = client.getProvenanceByVersion(RestService.DEFAULT_REQUEST_PROPERTIES,
        "list", "latest", "latest", false, null, true);
    assertEquals("ENABLED", answer.getProvenanceAlgorithm());
    assertNull(answer.getVersions());
    assertErrorCode(42220, () -> client.getProvenanceByVersion(
        RestService.DEFAULT_REQUEST_PROPERTIES, "list", "latest", "latest", false));
    // A mistake in the request keeps its error, ifEnabled or not.
    assertErrorCode(40402, () -> client.getProvenanceByVersion(
        RestService.DEFAULT_REQUEST_PROPERTIES, "list", "1", "7", false, null, true));
    assertErrorCode(42202, () -> client.getProvenanceByVersion(
        RestService.DEFAULT_REQUEST_PROPERTIES, "list", "1", "x", false, null, true));
  }

  @Test
  public void testTheValidityFlagFollowsTheRequestedPolicy() throws Exception {
    RestService client = harness.getRestApp().restClient;
    client.registerSchema(BEFORE, AvroSchema.TYPE, Collections.emptyList(), "defaulted");
    client.registerSchema(DEFAULTED, AvroSchema.TYPE, Collections.emptyList(), "defaulted");
    ProvenanceVersion v2 = client.getProvenanceByVersion(RestService.DEFAULT_REQUEST_PROPERTIES,
        "defaulted", "1", "2", false, "LOGICAL").getVersions().get(1);
    assertEquals(Boolean.FALSE, v2.getCompatible());
    assertTrue(String.valueOf(v2.getMessages()).contains("REQUIRED_FIELD_ADDED"),
        String.valueOf(v2.getMessages()));
    v2 = client.getProvenanceByVersion(RestService.DEFAULT_REQUEST_PROPERTIES,
        "defaulted", "1", "2", false, "LOGICAL_V3").getVersions().get(1);
    assertEquals(Boolean.TRUE, v2.getCompatible(), String.valueOf(v2.getMessages()));
  }

  @Test
  public void testADeserializerFollowingTheRegistryReadsOnlyAnEnabledSubjectByProvenance()
      throws Exception {
    RestService rest = harness.getRestApp().restClient;
    CachedSchemaRegistryClient client = new CachedSchemaRegistryClient(rest, 10);
    Map<String, Object> config = new HashMap<>();
    config.put("schema.registry.url", harness.getRestApp().restConnect);
    config.put("auto.register.schemas", false);
    byte[] on = writeDroppedAndReAdded(client, config, "on");
    rest.updateConfig(logical("ENABLED"), "on-value");
    byte[] off = writeDroppedAndReAdded(client, config, "off");

    config.put("provenance.algorithm", "registry");
    KafkaAvroDeserializer deserializer = new KafkaAvroDeserializer(client, config);
    // By provenance, v3's note is a new column: it takes its default, not v1's value.
    assertEquals("none", readNote(deserializer, "on", on));
    assertEquals("old", readNote(deserializer, "off", off));
  }

  // v1 [id, a], v2 [id], v3 [id, a with a default]: a record of v1 with a = "old".
  private static byte[] writeDroppedAndReAdded(CachedSchemaRegistryClient client,
      Map<String, Object> config, String topic) throws Exception {
    String subject = topic + "-value";
    Schema v1 = new Schema.Parser().parse(BEFORE);
    client.register(subject, new AvroSchema(v1));
    byte[] bytes = new KafkaAvroSerializer(client, config).serialize(topic,
        new GenericRecordBuilder(v1).set("id", 7).set("a", "old").build());
    client.register(subject, new AvroSchema(DROPPED));
    client.register(subject, new AvroSchema(READDED));
    return bytes;
  }

  private static String readNote(KafkaAvroDeserializer deserializer, String topic, byte[] bytes) {
    GenericRecord read = (GenericRecord) deserializer.deserializeWithSchema(topic,
        new RecordHeaders(), bytes, new Schema.Parser().parse(READDED))
        .getValue();
    return read.get("a").toString();
  }

  @Test
  public void testEnabledIsOnlyForASubject() throws Exception {
    RestService client = harness.getRestApp().restClient;
    for (String scope : new String[] {null, ":.ctx:", ":.__GLOBAL:"}) {
      assertErrorCode(Errors.OPERATION_NOT_PERMITTED_ERROR_CODE,
          () -> client.updateConfig(provenance("ENABLED"), scope));
      client.updateConfig(provenance("DISABLED"), scope);
    }
    client.updateConfig(provenance("ENABLED"), ":.ctx:s");
    assertEquals("ENABLED", client.getConfig(":.ctx:s").getProvenanceAlgorithm());
    assertErrorCode(Errors.INVALID_COMPATIBILITY_LEVEL_ERROR_CODE,
        () -> client.updateConfig(provenance("on"), "s"));
  }

  @Test
  public void testAnEnabledSubjectWithVersionsStaysEnabled() throws Exception {
    RestService client = harness.getRestApp().restClient;
    String subject = "locked";
    client.registerSchema(BEFORE, AvroSchema.TYPE, Collections.emptyList(), subject);
    client.updateConfig(logical("ENABLED"), subject);
    client.registerSchema(RENAMED, AvroSchema.TYPE, Collections.emptyList(), subject);

    assertErrorCode(Errors.OPERATION_NOT_PERMITTED_ERROR_CODE,
        () -> client.updateConfig(provenance("DISABLED"), subject));
    ConfigUpdateRequest clear = new ConfigUpdateRequest();
    clear.setProvenanceAlgorithm(Optional.empty());
    assertErrorCode(Errors.OPERATION_NOT_PERMITTED_ERROR_CODE,
        () -> client.updateConfig(clear, subject));
    assertErrorCode(Errors.OPERATION_NOT_PERMITTED_ERROR_CODE,
        () -> client.deleteConfig(subject));

    // To hard-delete a version, the policy leaves LOGICAL for a while; provenance stays.
    ConfigUpdateRequest lenient = new ConfigUpdateRequest();
    lenient.setCompatibilityPolicy("LENIENT");
    client.updateConfig(lenient, subject);
    client.deleteSchemaVersion(RestService.DEFAULT_REQUEST_PROPERTIES, subject, "2");
    client.deleteSchemaVersion(RestService.DEFAULT_REQUEST_PROPERTIES, subject, "2", true);
    Config config = client.getConfig(subject);
    assertEquals("LENIENT", config.getCompatibilityPolicy());
    assertEquals("ENABLED", config.getProvenanceAlgorithm());

    // A soft-deleted version is still a version.
    client.deleteSubject(RestService.DEFAULT_REQUEST_PROPERTIES, subject);
    assertErrorCode(Errors.OPERATION_NOT_PERMITTED_ERROR_CODE,
        () -> client.updateConfig(provenance("DISABLED"), subject));
  }

  @Test
  public void testASubjectWithoutVersionsMayBeTurnedOff() throws Exception {
    RestService client = harness.getRestApp().restClient;
    String subject = "new";
    client.updateConfig(provenance("ENABLED"), subject);
    client.updateConfig(provenance("DISABLED"), subject);
    assertEquals("DISABLED", client.getConfig(subject).getProvenanceAlgorithm());
    client.updateConfig(provenance("ENABLED"), subject);
    client.deleteConfig(subject);
  }

  static ConfigUpdateRequest provenance(String provenanceAlgorithm) {
    ConfigUpdateRequest request = new ConfigUpdateRequest();
    request.setProvenanceAlgorithm(provenanceAlgorithm);
    return request;
  }

  static ConfigUpdateRequest logical(String provenanceAlgorithm) {
    ConfigUpdateRequest request = provenance(provenanceAlgorithm);
    request.setCompatibilityLevel(CompatibilityLevel.BACKWARD.name);
    request.setCompatibilityPolicy("LOGICAL");
    return request;
  }

  static SchemaProvenance provenance(RestService client, String subject, boolean ifEnabled)
      throws Exception {
    return client.getProvenanceByVersion(RestService.DEFAULT_REQUEST_PROPERTIES, subject, "1",
        "1", false, null, ifEnabled);
  }

  static List<String> testCompatibility(RestService client, String schema, String subject)
      throws Exception {
    RegisterSchemaRequest request = new RegisterSchemaRequest();
    request.setSchema(schema);
    request.setSchemaType(AvroSchema.TYPE);
    return client.testCompatibility(request, subject, null, false, true);
  }

  static void assertErrorCode(int errorCode, Executable executable) {
    RestClientException e = assertThrows(RestClientException.class, executable);
    assertEquals(errorCode, e.getErrorCode(), e.getMessage());
  }
}
