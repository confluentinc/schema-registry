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

package io.confluent.kafka.schemaregistry.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.confluent.kafka.schemaregistry.ClusterTestHarness;
import io.confluent.kafka.schemaregistry.CompatibilityLevel;
import io.confluent.kafka.schemaregistry.RestApp;
import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.rest.RestService;
import io.confluent.kafka.schemaregistry.client.rest.entities.Metadata;
import io.confluent.kafka.schemaregistry.client.rest.entities.Schema;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaReference;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.ConfigUpdateRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.RegisterSchemaRequest;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.schemaregistry.json.JsonSchema;
import io.confluent.kafka.schemaregistry.protobuf.ProtobufSchema;
import io.confluent.kafka.schemaregistry.rest.SchemaRegistryConfig;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

public class LookupMissCacheIntegrationTest extends ClusterTestHarness {

  private static final String AVRO_1 =
      "{\"type\":\"record\",\"name\":\"r1\",\"fields\":[{\"name\":\"f1\",\"type\":\"string\"}]}";
  private static final String AVRO_2 =
      "{\"type\":\"record\",\"name\":\"r2\",\"fields\":[{\"name\":\"f2\",\"type\":\"int\"}]}";

  private RestApp other;

  public LookupMissCacheIntegrationTest() {
    super(1, true, CompatibilityLevel.NONE.name);
  }

  @AfterEach
  public void tearDownOther() throws Exception {
    if (other != null) {
      other.stop();
    }
  }

  @Test
  public void testAvroMissIsCachedUntilRegistered() throws Exception {
    testMissIsCachedUntilRegistered(AvroSchema.TYPE, AVRO_1, AVRO_2);
  }

  @Test
  public void testJsonMissIsCachedUntilRegistered() throws Exception {
    testMissIsCachedUntilRegistered(JsonSchema.TYPE,
        "{\"type\":\"object\",\"properties\":{\"f1\":{\"type\":\"string\"}}}",
        "{\"type\":\"object\",\"properties\":{\"f2\":{\"type\":\"integer\"}}}");
  }

  @Test
  public void testProtobufMissIsCachedUntilRegistered() throws Exception {
    testMissIsCachedUntilRegistered(ProtobufSchema.TYPE,
        "syntax = \"proto3\";\nmessage M1 {\n  string f1 = 1;\n}\n",
        "syntax = \"proto3\";\nmessage M2 {\n  int32 f2 = 1;\n}\n");
  }

  private void testMissIsCachedUntilRegistered(String type, String looked, String otherSchema)
      throws Exception {
    String subject = "s";
    assertErrorCode(40401, () -> lookUp(type, looked, subject, false));
    assertErrorCode(40401, () -> lookUp(type, looked, subject, false));
    assertEquals(1, missCache(restApp).size());

    // Another schema of the subject: still a miss, now with its subject found
    restApp.restClient.registerSchema(otherSchema, type, Collections.emptyList(), subject);
    assertErrorCode(40403, () -> lookUp(type, looked, subject, false));

    restApp.restClient.registerSchema(looked, type, Collections.emptyList(), subject);
    assertEquals(2, lookUp(type, looked, subject, false).getVersion());
  }

  @Test
  public void testMissIsServedFromTheCache() throws Exception {
    String subject = "s";
    assertErrorCode(40401, () -> lookUp(AvroSchema.TYPE, AVRO_1, subject, false));

    // A version put straight into the local store reads no record, so drops no miss
    LookupCache<SchemaRegistryKey, SchemaRegistryValue> store =
        ((AbstractSchemaRegistry) restApp.schemaRegistry()).getLookupCache();
    SchemaKey key = new SchemaKey(subject, 1);
    SchemaValue value = new SchemaValue(new Schema(subject, 1, 100, AvroSchema.TYPE,
        Collections.emptyList(), new AvroSchema(AVRO_1).canonicalString()));
    store.put(key, value);
    store.schemaRegistered(key, value, null);

    // Still a miss, now with its subject found; a lookup under another key finds the version
    assertErrorCode(40403, () -> lookUp(AvroSchema.TYPE, AVRO_1, subject, false));
    assertEquals(1, lookUp(AvroSchema.TYPE, AVRO_1, subject, true).getVersion());
  }

  @Test
  public void testSoftDeleteAndReregister() throws Exception {
    String subject = "s";
    restApp.restClient.registerSchema(AVRO_1, subject);
    restApp.restClient.deleteSchemaVersion(RestService.DEFAULT_REQUEST_PROPERTIES, subject, "1");

    assertErrorCode(40401, () -> lookUp(AvroSchema.TYPE, AVRO_1, subject, false));
    // The cached miss is for lookups without deleted versions only
    assertEquals(1, lookUp(AvroSchema.TYPE, AVRO_1, subject, true).getVersion());

    restApp.restClient.registerSchema(AVRO_1, subject);
    assertNotNull(lookUp(AvroSchema.TYPE, AVRO_1, subject, false));
  }

  @Test
  public void testConfigChangeDropsMiss() throws Exception {
    String subject = "s";
    // Version 1 carries metadata; version 2, the latest, has none to pass on to a lookup
    RegisterSchemaRequest withMetadata = new RegisterSchemaRequest(new AvroSchema(AVRO_1));
    withMetadata.setMetadata(new Metadata(null, Collections.singletonMap("k", "v"), null));
    restApp.restClient.registerSchema(withMetadata, subject, false);
    RegisterSchemaRequest withoutMetadata = new RegisterSchemaRequest(new AvroSchema(AVRO_2));
    withoutMetadata.setMetadata(new Metadata(null, null, null));
    restApp.restClient.registerSchema(withoutMetadata, subject, false);

    assertErrorCode(40403, () -> lookUp(AvroSchema.TYPE, AVRO_1, subject, false));

    // The override gives the lookup the metadata of version 1
    ConfigUpdateRequest config = new ConfigUpdateRequest();
    config.setOverrideMetadata(new Metadata(null, Collections.singletonMap("k", "v"), null));
    restApp.restClient.updateConfig(config, subject);
    assertEquals(1, lookUp(AvroSchema.TYPE, AVRO_1, subject, false).getVersion());
  }

  @Test
  public void testMissOfAFailedContextLookupIsCachedUntilAWrite() throws Exception {
    // The reference resolves in the default context, but not in .ctx, whose lookup then fails
    String b = "{\"type\":\"record\",\"name\":\"B\",\"namespace\":\"ns\","
        + "\"fields\":[{\"name\":\"x\",\"type\":\"int\"}]}";
    String a = "{\"type\":\"record\",\"name\":\"A\",\"namespace\":\"ns\","
        + "\"fields\":[{\"name\":\"b\",\"type\":\"ns.B\"}]}";
    restApp.restClient.registerSchema(b, "b-value");
    restApp.restClient.registerSchema(AVRO_2, ":.ctx:foo");
    List<SchemaReference> refs = List.of(new SchemaReference("ns.B", "b-value", 1));

    assertErrorCode(40401, () -> restApp.restClient.lookUpSubjectVersion(
        a, AvroSchema.TYPE, refs, "foo", false));
    assertEquals(1, missCache(restApp).size());

    // Only writes can make the reference resolve in .ctx, and they drop the miss
    restApp.restClient.registerSchema(
        b, AvroSchema.TYPE, Collections.emptyList(), ":.ctx:b-value");
    restApp.restClient.registerSchema(a, AvroSchema.TYPE, refs, ":.ctx:foo");
    Schema found =
        restApp.restClient.lookUpSubjectVersion(a, AvroSchema.TYPE, refs, "foo", false);
    assertEquals(":.ctx:foo", found.getSubject());
    assertEquals(2, found.getVersion());
  }

  @Test
  public void testContextWithOnlySoftDeletedVersions() throws Exception {
    restApp.restClient.registerSchema(AVRO_1, ":.ctx:foo");
    restApp.restClient.deleteSchemaVersion(
        RestService.DEFAULT_REQUEST_PROPERTIES, ":.ctx:foo", "1");

    // Skipped unless deleted versions are looked up
    assertErrorCode(40401, () -> lookUp(AvroSchema.TYPE, AVRO_1, "foo", false));
    Schema found = lookUp(AvroSchema.TYPE, AVRO_1, "foo", true);
    assertEquals(":.ctx:foo", found.getSubject());
    assertEquals(1, found.getVersion());
  }

  @Test
  public void testContextWithOnlyAVersionAtMaxVersion() throws Exception {
    // The range read of a context's versions excludes its upper bound
    restApp.restClient.setMode("IMPORT", ":.ctx:foo");
    restApp.restClient.registerSchema(AVRO_1, ":.ctx:foo", Integer.MAX_VALUE, 100);

    Schema found = lookUp(AvroSchema.TYPE, AVRO_1, "foo", false);
    assertEquals(":.ctx:foo", found.getSubject());
    assertEquals(Integer.MAX_VALUE, found.getVersion());
  }

  @Test
  public void testNewContextDropsMiss() throws Exception {
    // A context without the subject, which the lookup skips
    restApp.restClient.registerSchema(AVRO_2, ":.other:bar");
    assertErrorCode(40401, () -> lookUp(AvroSchema.TYPE, AVRO_1, "foo", false));

    restApp.restClient.registerSchema(AVRO_1, ":.ctx:foo");
    Schema found = lookUp(AvroSchema.TYPE, AVRO_1, "foo", false);
    assertEquals(":.ctx:foo", found.getSubject());
    assertEquals(1, found.getVersion());
  }

  @Test
  public void testFollowerDropsMissOnReadingTheWrite() throws Exception {
    other = new RestApp(choosePort(), null, brokerList, KAFKASTORE_TOPIC,
        CompatibilityLevel.NONE.name, false, null);
    other.start();
    String subject = "s";

    assertErrorCode(40401, () -> other.restClient.lookUpSubjectVersion(
        AVRO_1, AvroSchema.TYPE, Collections.emptyList(), subject, false));
    assertEquals(1, missCache(other).size());

    restApp.restClient.registerSchema(AVRO_1, subject);
    ((KafkaSchemaRegistry) other.schemaRegistry()).getKafkaStore()
        .waitUntilKafkaReaderReachesLastOffset(30000);
    assertEquals(1, other.restClient.lookUpSubjectVersion(
        AVRO_1, AvroSchema.TYPE, Collections.emptyList(), subject, false).getVersion());
  }

  @Test
  public void testDisabled() throws Exception {
    Properties props = new Properties();
    props.put(SchemaRegistryConfig.SCHEMA_MISSING_CACHE_SIZE_CONFIG, 0);
    other = new RestApp(choosePort(), null, brokerList, KAFKASTORE_TOPIC,
        CompatibilityLevel.NONE.name, false, props);
    other.start();
    assertNull(missCache(other));

    assertErrorCode(40401, () -> other.restClient.lookUpSubjectVersion(
        AVRO_1, AvroSchema.TYPE, Collections.emptyList(), "s", false));
  }

  private Schema lookUp(String type, String schema, String subject, boolean deleted)
      throws Exception {
    return restApp.restClient.lookUpSubjectVersion(
        schema, type, Collections.emptyList(), subject, deleted);
  }

  private static LookupMissCache missCache(RestApp app) {
    return ((AbstractSchemaRegistry) app.schemaRegistry()).lookupMissCache();
  }

  private static void assertErrorCode(int errorCode, Lookup lookup) {
    RestClientException e = assertThrows(RestClientException.class, lookup::run);
    assertEquals(errorCode, e.getErrorCode());
  }

  private interface Lookup {
    void run() throws Exception;
  }
}
