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

package io.confluent.kafka.schemaregistry.client;

import com.google.common.collect.ImmutableMap;
import com.google.common.testing.FakeTicker;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaProvenance;
import io.confluent.kafka.schemaregistry.client.rest.entities.Metadata;
import io.confluent.kafka.schemaregistry.client.rest.entities.RuleSet;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.RegisterSchemaRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.RegisterSchemaResponse;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaRegistryDeployment;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaRegistryServerVersion;
import java.util.ArrayList;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.apache.kafka.common.config.ConfigException;

import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.schemaregistry.client.rest.entities.Schema;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaReference;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaString;
import io.confluent.kafka.schemaregistry.client.rest.entities.Mode;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.ModeUpdateRequest;
import io.confluent.kafka.schemaregistry.client.rest.RestService;
import io.confluent.kafka.schemaregistry.ParsedSchema;

import static org.easymock.EasyMock.anyBoolean;
import static org.easymock.EasyMock.anyObject;
import static org.easymock.EasyMock.anyString;
import static org.easymock.EasyMock.createNiceMock;
import static org.easymock.EasyMock.eq;
import static org.easymock.EasyMock.expect;
import static org.easymock.EasyMock.expectLastCall;
import static org.easymock.EasyMock.isNull;
import static org.easymock.EasyMock.replay;
import static org.easymock.EasyMock.reset;
import static org.easymock.EasyMock.verify;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.fail;

public class CachedSchemaRegistryClientTest {

  private static final int CACHE_CAPACITY = 5;
  private static final String SCHEMA_STR_0 = avroSchemaString(0);
  private static final AvroSchema AVRO_SCHEMA_0 = avroSchema(0);
  private static final AvroSchema AVRO_SCHEMA_0_WITH_METADATA =
      AVRO_SCHEMA_0.copy(new Metadata(null, ImmutableMap.of("confluent:version", "1"), null), null);
  private static final AvroSchema SCHEMA_WITH_DECIMAL = new AvroSchema(
          "{\n"
              + "    \"type\": \"record\",\n"
              + "    \"name\": \"MyRecord\",\n"
              + "    \"fields\": [\n"
              + "        {\n"
              + "            \"name\": \"field1\",\n"
              + "            \"type\": [\n"
              + "                \"null\",\n"
              + "                {\n"
              + "                    \"type\": \"bytes\",\n"
              + "                    \"scale\": 4,\n"
              + "                    \"precision\": 17,\n"
              + "                    \"logicalType\": \"decimal\"\n"
              + "                }\n"
              + "            ],\n"
              + "            \"default\": null\n"
              + "        }\n"
              + "    ]\n"
              + "}");
  private static final AvroSchema SCHEMA_WITH_DECIMAL2 = new AvroSchema(
          "{\n"
              + "    \"type\": \"record\",\n"
              + "    \"name\": \"MyRecord\",\n"
              + "    \"fields\": [\n"
              + "        {\n"
              + "            \"name\": \"field1\",\n"
              + "            \"type\": [\n"
              + "                \"null\",\n"
              + "                {\n"
              + "                    \"type\": \"bytes\",\n"
              + "                    \"logicalType\": \"decimal\",\n"
              + "                    \"precision\": 17,\n"
              + "                    \"scale\": 4\n"
              + "                }\n"
              + "            ],\n"
              + "            \"default\": null\n"
              + "        }\n"
              + "    ]\n"
              + "}");
  private static final String SUBJECT_0 = "foo";
  private static final int VERSION_1 = 1;
  private static final int VERSION_2 = 2;
  private static final int ID_25 = 25;
  private static final int ID_50 = 50;
  private static final io.confluent.kafka.schemaregistry.client.rest.entities.Schema SCHEMA_DETAILS
      = new io.confluent.kafka.schemaregistry.client.rest.entities.Schema(
          SUBJECT_0, 7, ID_25, AvroSchema.TYPE, Collections.emptyList(), SCHEMA_STR_0);

  private RestService restService;
  private CachedSchemaRegistryClient client;

  @Before
  public void setUp() {
    restService = createNiceMock(RestService.class);

    client = new CachedSchemaRegistryClient(restService, CACHE_CAPACITY, new HashMap<>());
  }

  @Test
  public void testHttpHeaderConfiguration() {
    Map<String, String> headers = Collections.singletonMap("Authorization", "Bearer RGFuIGlzIGEgZG93bmVy");
    restService.setHttpHeaders(eq(headers));
    expectLastCall();

    replay(restService);
    // Headers should be configured regardless of the value of the "configs" parameter
    new CachedSchemaRegistryClient(
        restService,
        CACHE_CAPACITY,
        null,
        headers
    );

    verify(restService);
  }

  @Test
  public void testRandomizeConfiguration() {
    reset(restService);

    Map<String, ?> configs = Collections.singletonMap(
        SchemaRegistryClientConfig.URL_RANDOMIZE, "true");
    restService.configure(configs);
    expectLastCall();
    replay(restService);

    Map<String, ?> clientConfigs = Collections.singletonMap(
        "schema.registry.url.randomize", "true");
    new CachedSchemaRegistryClient(
        restService,
        CACHE_CAPACITY,
        clientConfigs
    );

    verify(restService);
  }

  @Test
  public void testDuplicateClientNamespaceConfiguration() {
    Map<String, String> configs = Collections.singletonMap("key", "value");
    restService.configure(configs);
    expectLastCall();

    replay(restService);

    Map<String, String> duplicateConfigs = new HashMap<>();
    duplicateConfigs.put("key", "value");
    duplicateConfigs.put("schema.registry.key", "value");
    new CachedSchemaRegistryClient(
        restService,
        CACHE_CAPACITY,
        duplicateConfigs,
        null
    );

    verify(restService);
  }

  @Test
  public void testRegisterSchemaCache() throws Exception {
    // Expect one call to register schema
    expect(restService.registerSchema(anyObject(RegisterSchemaRequest.class),
        eq(SUBJECT_0), anyBoolean()))
        .andReturn(new RegisterSchemaResponse(ID_25))
        .once();

    replay(restService);

    assertEquals(ID_25, client.register(SUBJECT_0, AVRO_SCHEMA_0));
    assertEquals(ID_25, client.register(SUBJECT_0, AVRO_SCHEMA_0)); // hit the cache

    verify(restService);
  }

  @Test
  public void testRegisterSchemaCacheWithVersionAndId() throws Exception {
    // Expect one call to register schema
    expect(restService.registerSchema(anyObject(RegisterSchemaRequest.class),
        eq(SUBJECT_0), anyBoolean()))
        .andReturn(new RegisterSchemaResponse(ID_25))
        .once();

    replay(restService);

    assertEquals(ID_25, client.register(SUBJECT_0, AVRO_SCHEMA_0, VERSION_1, ID_25));
    assertEquals(ID_25, client.register(SUBJECT_0, AVRO_SCHEMA_0, VERSION_1, ID_25)); // hit the cache

    verify(restService);
  }

  @Test
  public void testRegisterEquivalentSchemaDifferentid() throws Exception {
    expect(restService.registerSchema(anyObject(RegisterSchemaRequest.class),
        eq(SUBJECT_0), anyBoolean()))
        .andReturn(new RegisterSchemaResponse(ID_25))
        .once();
    expect(restService.registerSchema(anyObject(RegisterSchemaRequest.class),
        eq(SUBJECT_0), anyBoolean()))
        .andReturn(new RegisterSchemaResponse(ID_50))
        .once();

    replay(restService);

    assertEquals(ID_25, client.register(SUBJECT_0, SCHEMA_WITH_DECIMAL, VERSION_1, ID_25));
    assertEquals(ID_50, client.register(SUBJECT_0, SCHEMA_WITH_DECIMAL2, VERSION_2, ID_50));

    verify(restService);
  }

  @Test
  public void testRegisterFollowedByLookupWillSkipCache() throws Exception {
    expect(restService.registerSchema(anyObject(RegisterSchemaRequest.class),
        eq(SUBJECT_0), anyBoolean()))
        .andReturn(new RegisterSchemaResponse(ID_25))
        .once();
    expect(restService.lookUpSubjectVersion(anyObject(RegisterSchemaRequest.class),
        eq(SUBJECT_0), anyBoolean(), anyBoolean()))
        .andReturn(new Schema(SUBJECT_0, ID_25))
        .once();

    replay(restService);

    assertEquals(ID_25, client.register(SUBJECT_0, SCHEMA_WITH_DECIMAL, VERSION_1, ID_25));
    assertEquals(ID_25, client.getIdWithResponse(SUBJECT_0, SCHEMA_WITH_DECIMAL, false).getId());

    verify(restService);
  }

  @Test
  public void testRegisterFollowedByIdLookupWillReturnRegisteredSchema() throws Exception {
    expect(restService.registerSchema(anyObject(RegisterSchemaRequest.class),
        eq(SUBJECT_0), anyBoolean()))
        .andReturn(new RegisterSchemaResponse(new Schema(SUBJECT_0, 1, ID_25, AVRO_SCHEMA_0_WITH_METADATA)))
        .once();

    replay(restService);

    assertEquals(ID_25, client.register(SUBJECT_0, AVRO_SCHEMA_0, VERSION_1, ID_25));
    assertEquals(AVRO_SCHEMA_0_WITH_METADATA, client.getSchemaById(ID_25));

    verify(restService);
  }

  @Test
  public void testRegisterOverCapacity() throws Exception {
    expect(restService.registerSchema(anyObject(RegisterSchemaRequest.class),
        anyString(), anyBoolean()))
        .andReturn(new RegisterSchemaResponse(ID_25))
        .andReturn(new RegisterSchemaResponse(26))
        .andReturn(new RegisterSchemaResponse(27))
        .andReturn(new RegisterSchemaResponse(28))
        .andReturn(new RegisterSchemaResponse(29))
        .andReturn(new RegisterSchemaResponse(30));

    replay(restService);

    for (int i = 0; i != CACHE_CAPACITY; ++i) {
      client.register(SUBJECT_0, avroSchema(i));  // Each one results in new id.
    }

    // This call should exceed the cache capacity
    // Due to BoundedConcurrencyHashMap it should succeed
    client.register(SUBJECT_0, avroSchema(CACHE_CAPACITY));

    verify(restService);
  }

  @Test
  public void testIdCache() throws Exception {
    expect(restService.registerSchema(anyObject(RegisterSchemaRequest.class),
        eq(SUBJECT_0), anyBoolean()))
        .andReturn(new RegisterSchemaResponse(ID_25));

    // Expect only one call to getId (the rest should hit the cache)
    expect(restService.getId(ID_25, SUBJECT_0))
        .andReturn(new SchemaString(SCHEMA_STR_0));

    replay(restService);

    assertEquals(ID_25, client.register(SUBJECT_0, AVRO_SCHEMA_0));
    assertEquals(
        AVRO_SCHEMA_0.rawSchema(),
        ((AvroSchema) client.getSchemaBySubjectAndId(SUBJECT_0, ID_25)).rawSchema()
    );
    assertEquals(
        AVRO_SCHEMA_0.rawSchema(),
        ((AvroSchema) client.getSchemaBySubjectAndId(SUBJECT_0, ID_25)).rawSchema()
    ); // hit the cache

    verify(restService);
  }

  // A schema fetched by GUID reads its references in the context of the subject it is read
  // under, which the GUID alone does not tell; the GUID is fetched once for every context.
  @Test
  public void testGuidReadsReferencesInTheSubjectsContext() throws Exception {
    String inA = "{\"type\": \"record\", \"name\": \"Y\", "
        + "\"fields\": [{\"name\": \"f\", \"type\": \"int\"}]}";
    String inB = "{\"type\": \"record\", \"name\": \"Y\", "
        + "\"fields\": [{\"name\": \"g\", \"type\": \"string\"}]}";
    SchemaString x = new SchemaString("{\"type\": \"record\", \"name\": \"X\", "
        + "\"fields\": [{\"name\": \"a\", \"type\": \"Y\"}]}");
    x.setReferences(Collections.singletonList(new SchemaReference("Y", "y", 1)));
    expect(restService.getByGuid("g1", null)).andReturn(x).once();
    expect(restService.getVersion(":.a:y", 1, true))
        .andReturn(new Schema(":.a:y", 1, 7, AvroSchema.TYPE, Collections.emptyList(), inA))
        .anyTimes();
    expect(restService.getVersion(":.b:y", 1, true))
        .andReturn(new Schema(":.b:y", 1, 8, AvroSchema.TYPE, Collections.emptyList(), inB))
        .anyTimes();
    replay(restService);

    AvroSchema a = (AvroSchema) client.getSchemaBySubjectAndGuid(":.a:x", "g1", null);
    AvroSchema b = (AvroSchema) client.getSchemaBySubjectAndGuid(":.b:x", "g1", null);
    assertNotNull(a.rawSchema().getField("a").schema().getField("f"));
    assertNotNull(b.rawSchema().getField("a").schema().getField("g"));
    verify(restService);
  }

  // A GUID read without a subject, as a deserializer does to name the subject from the schema,
  // and then with one, is fetched once.
  @Test
  public void testGuidReadWithAndWithoutASubjectIsFetchedOnce() throws Exception {
    expect(restService.getByGuid("g1", null)).andReturn(new SchemaString(SCHEMA_STR_0)).once();
    replay(restService);

    AvroSchema bare = (AvroSchema) client.getSchemaByGuid("g1", null);
    AvroSchema named = (AvroSchema) client.getSchemaBySubjectAndGuid(SUBJECT_0, "g1", null);
    assertEquals(AVRO_SCHEMA_0.rawSchema(), bare.rawSchema());
    assertEquals(AVRO_SCHEMA_0.rawSchema(), named.rawSchema());
    verify(restService);
  }

  // A GUID looked up under a subject of one context does not lend that context's parse to a
  // read by GUID alone, which reads the references in the default context.
  @Test
  public void testGuidLookedUpInAContextIsReadAloneInTheDefaultContext() throws Exception {
    String inA = "{\"type\": \"record\", \"name\": \"Y\", "
        + "\"fields\": [{\"name\": \"f\", \"type\": \"int\"}]}";
    String inDefault = "{\"type\": \"record\", \"name\": \"Y\", "
        + "\"fields\": [{\"name\": \"g\", \"type\": \"string\"}]}";
    String body = "{\"type\": \"record\", \"name\": \"X\", "
        + "\"fields\": [{\"name\": \"a\", \"type\": \"Y\"}]}";
    List<SchemaReference> refs = Collections.singletonList(new SchemaReference("Y", "y", 1));
    Schema found = new Schema(":.a:x", 1, 5, AvroSchema.TYPE, refs, body);
    found.setGuid("g1");
    expect(restService.lookUpSubjectVersion(anyObject(RegisterSchemaRequest.class),
        eq(":.a:x"), anyBoolean(), anyBoolean())).andReturn(found);
    SchemaString x = new SchemaString(body);
    x.setReferences(refs);
    expect(restService.getByGuid("g1", null)).andReturn(x);
    expect(restService.getVersion("y", 1, true))
        .andReturn(new Schema("y", 1, 8, AvroSchema.TYPE, Collections.emptyList(), inDefault))
        .anyTimes();
    replay(restService);

    AvroSchema xa = new AvroSchema(body, refs, Collections.singletonMap("Y", inA), null);
    assertEquals("g1", client.getGuid(":.a:x", xa));
    AvroSchema alone = (AvroSchema) client.getSchemaByGuid("g1", null);
    assertNotNull(alone.rawSchema().getField("a").schema().getField("g"));
    verify(restService);
  }

  // A read by GUID alone parses without holding the client's lock: another thread parsing the
  // same schema, whose references it fetches under the lock, would otherwise wait forever.
  @Test
  public void testAGuidReadAloneDoesNotParseHoldingTheLock() throws Exception {
    String y = "{\"type\": \"record\", \"name\": \"Y\", "
        + "\"fields\": [{\"name\": \"f\", \"type\": \"int\"}]}";
    String body = "{\"type\": \"record\", \"name\": \"X\", "
        + "\"fields\": [{\"name\": \"a\", \"type\": \"Y\"}]}";
    List<SchemaReference> refs = Collections.singletonList(new SchemaReference("Y", "y", 1));
    SchemaString x = new SchemaString(body);
    x.setReferences(refs);
    FutureTask<ParsedSchema> other = new FutureTask<>(() -> client.parseSchemaOrElseThrow(
        new Schema("x", null, null, AvroSchema.TYPE, refs, body)));
    // While the GUID's fetch holds the lock, the other thread parses and waits for the lock.
    expect(restService.getByGuid("g1", null)).andAnswer(() -> {
      Thread parser = new Thread(other);
      parser.setDaemon(true);
      parser.start();
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (parser.getState() != Thread.State.BLOCKED) {
        assertTrue(System.nanoTime() < deadline);
        Thread.onSpinWait();
      }
      return x;
    });
    expect(restService.getVersion("y", 1, true))
        .andReturn(new Schema("y", 1, 8, AvroSchema.TYPE, Collections.emptyList(), y))
        .anyTimes();
    replay(restService);

    FutureTask<ParsedSchema> read = new FutureTask<>(() -> client.getSchemaByGuid("g1", null));
    Thread reader = new Thread(read);
    reader.setDaemon(true);
    reader.start();
    assertNotNull(read.get(30, TimeUnit.SECONDS));
    assertNotNull(other.get(30, TimeUnit.SECONDS));
  }

  @Test
  public void testGuidCache() throws Exception {
    expect(restService.registerSchema(anyObject(RegisterSchemaRequest.class),
        eq(SUBJECT_0), anyBoolean()))
        .andReturn(new RegisterSchemaResponse(ID_25));

    // Expect only one call to getId (the rest should hit the cache)

    SchemaString result = new SchemaString(SCHEMA_STR_0);
    String guid = new Schema(SUBJECT_0, 1, ID_25, result).getGuid();
    expect(restService.getByGuid(guid, null)).andReturn(result);

    expect(restService.lookUpSubjectVersion(anyObject(RegisterSchemaRequest.class),
        eq(SUBJECT_0), anyBoolean(), anyBoolean()))
        .andReturn(new Schema(SUBJECT_0, 1, ID_25, result))
        .once();
    replay(restService);

    assertEquals(ID_25, client.register(SUBJECT_0, AVRO_SCHEMA_0));
    assertEquals(
        AVRO_SCHEMA_0.rawSchema(),
        ((AvroSchema) client.getSchemaByGuid(guid, null)).rawSchema()
    );
    assertEquals(
        AVRO_SCHEMA_0.rawSchema(),
        ((AvroSchema) client.getSchemaByGuid(guid, null)).rawSchema()
    ); // hit the cache

    assertEquals(guid, client.getGuid(SUBJECT_0, AVRO_SCHEMA_0));
    assertEquals(guid, client.getGuid(SUBJECT_0, AVRO_SCHEMA_0)); // Hit cache

    verify(restService);
  }

  @Test
  public void testGetGuidWithNoGuidInResponseThrows() throws Exception {
    // A stored schema without a body comes back without a guid; nothing is cached, so the
    // registry is asked again
    expect(restService.lookUpSubjectVersion(anyObject(RegisterSchemaRequest.class),
        eq(SUBJECT_0), anyBoolean(), anyBoolean()))
        .andReturn(new Schema(SUBJECT_0, 1, ID_25))
        .times(2);
    replay(restService);

    for (int i = 0; i < 2; i++) {
      try {
        client.getGuid(SUBJECT_0, AVRO_SCHEMA_0);
        fail("Expected an IOException for a missing guid");
      } catch (IOException e) {
        assertTrue(e.getMessage().contains("no guid"));
      }
    }

    verify(restService);
  }

  @Test
  public void testVersionCache() throws Exception {
    int version = 7;

    expect(restService.registerSchema(anyObject(RegisterSchemaRequest.class),
        eq(SUBJECT_0), anyBoolean()))
        .andReturn(new RegisterSchemaResponse(ID_25));

    // Expect only one call to lookup the subject (the rest should hit the cache)
    expect(restService.lookUpSubjectVersion(anyObject(RegisterSchemaRequest.class),
        eq(SUBJECT_0), anyBoolean(),
        eq(true)))
        .andReturn(
            new io.confluent.kafka.schemaregistry.client.rest.entities.Schema(SUBJECT_0, version,
                ID_25, AvroSchema.TYPE, Collections.emptyList(), SCHEMA_STR_0));

    replay(restService);

    assertEquals(ID_25, client.register(SUBJECT_0, AVRO_SCHEMA_0));
    assertEquals(version, client.getVersion(SUBJECT_0, AVRO_SCHEMA_0));
    assertEquals(version, client.getVersion(SUBJECT_0, AVRO_SCHEMA_0)); // hit the cache

    verify(restService);
  }

  @Test
  public void testIdenticalSchemas() throws Exception {
    SchemaString schemaStringOne = new SchemaString(SCHEMA_STR_0);
    SchemaString schemaStringTwo = new SchemaString(SCHEMA_STR_0);

    String subjectOne = "subjectOne";
    String subjectTwo = "subjectTwo";

    expect(restService.registerSchema(anyObject(RegisterSchemaRequest.class),
        eq(subjectOne), anyBoolean()))
        .andReturn(new RegisterSchemaResponse(ID_25));
    expect(restService.registerSchema(anyObject(RegisterSchemaRequest.class),
        eq(subjectTwo), anyBoolean()))
        .andReturn(new RegisterSchemaResponse(ID_25));

    expect(restService.getId(ID_25, subjectOne))
            .andReturn(schemaStringOne);
    expect(restService.getId(ID_25, subjectTwo))
            .andReturn(schemaStringTwo);

    replay(restService);

    // Make sure they still get the same ID
    assertEquals(ID_25, client.register(subjectOne, AVRO_SCHEMA_0));
    assertEquals(ID_25, client.register(subjectTwo, AVRO_SCHEMA_0));
    // Neither of these two schemas should be cached yet
    assertEquals(
        AVRO_SCHEMA_0.rawSchema(),
        ((AvroSchema) client.getSchemaBySubjectAndId(subjectOne, ID_25)).rawSchema()
    );
    assertEquals(
        AVRO_SCHEMA_0.rawSchema(),
        ((AvroSchema) client.getSchemaBySubjectAndId(subjectTwo, ID_25)).rawSchema()
    );
    // These two should be cached now
    assertEquals(
        AVRO_SCHEMA_0.rawSchema(),
        ((AvroSchema) client.getSchemaBySubjectAndId(subjectOne, ID_25)).rawSchema()
    );
    assertEquals(
        AVRO_SCHEMA_0.rawSchema(),
        ((AvroSchema) client.getSchemaBySubjectAndId(subjectTwo, ID_25)).rawSchema()
    );

    verify(restService);
  }

  @Test
  public void testLookUpEmptyRuleSetMetadataSchema() throws Exception {
    Metadata emptyMetadata = new Metadata(new HashMap<>(), new HashMap<>(), Collections.emptySet());
    RuleSet emptyRuleset = new RuleSet(Collections.emptyList(), Collections.emptyList());

    AvroSchema schemaWithEmptyFields = new AvroSchema(
        AVRO_SCHEMA_0.canonicalString(),
        new ArrayList<>(),
        new HashMap<>(),
        emptyMetadata,
        emptyRuleset,
        1,
        true
    );

    String subjectOne = "subjectOne";
    io.confluent.kafka.schemaregistry.client.rest.entities.Schema emptySchemaDetails
        = new io.confluent.kafka.schemaregistry.client.rest.entities.Schema(
        SUBJECT_0, 1, ID_25, AvroSchema.TYPE, Collections.emptyList(), schemaWithEmptyFields.canonicalString());

    expect(restService.registerSchema(anyObject(RegisterSchemaRequest.class),
        eq(subjectOne), anyBoolean()))
        .andReturn(new RegisterSchemaResponse(ID_25));
    expect(restService.lookUpSubjectVersion(anyObject(RegisterSchemaRequest.class), eq(subjectOne), anyBoolean(), anyBoolean()))
        .andReturn(emptySchemaDetails);
    expect(restService.getId(ID_25, subjectOne))
        .andReturn(new SchemaString(schemaWithEmptyFields.canonicalString()));

    replay(restService);

    assertEquals(ID_25, client.register(subjectOne, schemaWithEmptyFields));
    assertEquals(
        AVRO_SCHEMA_0.rawSchema(),
        ((AvroSchema) client.getSchemaBySubjectAndId(subjectOne, ID_25)).rawSchema()
    );
    assertEquals(ID_25, client.getId(subjectOne, schemaWithEmptyFields, false));

    verify(restService);
  }

  @Test
  public void testDeleteSchemaCache() throws Exception {
    expect(restService.registerSchema(anyObject(RegisterSchemaRequest.class),
        eq(SUBJECT_0), anyBoolean()))
        .andReturn(new RegisterSchemaResponse(ID_25))
        .once();

    expect(restService.deleteSubject(RestService.DEFAULT_REQUEST_PROPERTIES, SUBJECT_0, false))
        .andReturn(Arrays.asList(0));

    expect(restService.deleteSubject(RestService.DEFAULT_REQUEST_PROPERTIES, SUBJECT_0, true))
            .andReturn(Arrays.asList(1));

    replay(restService);

    assertEquals(ID_25, client.register(SUBJECT_0, AVRO_SCHEMA_0));
    assertEquals(ID_25, client.register(SUBJECT_0, AVRO_SCHEMA_0)); // hit the cache

    assertEquals(Arrays.asList(0), client.deleteSubject(SUBJECT_0));
    assertEquals(Arrays.asList(1), client.deleteSubject(SUBJECT_0, true));

    verify(restService);
  }

  @Test
  public void testDeleteVersionCache() throws Exception {
    int version = 7;

    expect(restService.registerSchema(anyObject(RegisterSchemaRequest.class),
        eq(SUBJECT_0), anyBoolean()))
        .andReturn(new RegisterSchemaResponse(ID_25));

    // Expect only one call to lookup the subject (the rest should hit the cache)
    expect(restService.lookUpSubjectVersion(anyObject(RegisterSchemaRequest.class),
        eq(SUBJECT_0), anyBoolean(), eq(true)))
        .andReturn(new io.confluent.kafka.schemaregistry.client.rest.entities.Schema(SUBJECT_0,
                                                                                     version,
            ID_25, AvroSchema.TYPE, Collections.emptyList(), SCHEMA_STR_0));

    expect(restService.deleteSchemaVersion(RestService.DEFAULT_REQUEST_PROPERTIES,
        SUBJECT_0, String.valueOf(version), false))
        .andReturn(0);

    expect(restService.deleteSchemaVersion(RestService.DEFAULT_REQUEST_PROPERTIES,
            SUBJECT_0, String.valueOf(version), true))
            .andReturn(1);

    replay(restService);

    assertEquals(ID_25, client.register(SUBJECT_0, AVRO_SCHEMA_0));
    assertEquals(version, client.getVersion(SUBJECT_0, AVRO_SCHEMA_0));
    assertEquals(version, client.getVersion(SUBJECT_0, AVRO_SCHEMA_0)); // hit the cache

    assertEquals(Integer.valueOf(0),
            client.deleteSchemaVersion(SUBJECT_0, String.valueOf(version)));

    assertEquals(Integer.valueOf(1),
            client.deleteSchemaVersion(SUBJECT_0, String.valueOf(version), true));

    verify(restService);
  }

  @Test
  public void testSetMode() throws Exception {
    final String mode = "READONLY";

    reset(restService);

    ModeUpdateRequest modeUpdateRequest = new ModeUpdateRequest(mode);
    expect(restService.setMode(eq(mode))).andReturn(modeUpdateRequest);

    replay(restService);

    assertEquals(mode, client.setMode(mode));

    verify(restService);
  }

  @Test
  public void testGetMode() throws Exception {
    final String mode = "READONLY";

    reset(restService);

    Mode modeGetResponse = new Mode(mode);
    expect(restService.getMode()).andReturn(modeGetResponse);

    replay(restService);

    assertEquals(mode, client.getMode());

    verify(restService);
  }

  public void testDeleteVersionNotInVersionCache() throws Exception {
    expect(client.deleteSchemaVersion(Collections.emptyMap(), SUBJECT_0, "0"))
        .andReturn(10);

    replay(restService);

    final Integer result = client.deleteSchemaVersion(Collections.emptyMap(), SUBJECT_0, "0");

    assertEquals((Integer)10, result);
    verify(restService);
  }

  @Test(expected = NullPointerException.class)
  public void testDeleteNullSubjectThrows() throws Exception {
    client.deleteSubject(null);
  }

  @Test(expected = NullPointerException.class)
  public void testDeleteNullSubjectThrowsPermanent() throws Exception {
    client.deleteSubject(null, true);
  }

  @Test
  public void testThreadSafe() throws Exception {
    expect(restService.registerSchema(anyObject(RegisterSchemaRequest.class),
        eq(SUBJECT_0), anyBoolean()))
        .andReturn(new RegisterSchemaResponse(ID_25))
        .anyTimes();

    expect(restService.getId(ID_25, SUBJECT_0))
        .andReturn(new SchemaString(SCHEMA_STR_0))
        .anyTimes();

    expect(restService.lookUpSubjectVersion(anyObject(RegisterSchemaRequest.class),
        eq(SUBJECT_0), anyBoolean(), anyBoolean()))
        .andReturn(SCHEMA_DETAILS)
        .anyTimes();

    replay(restService);

    IntStream.range(0, 1_000)
        .parallel()
        .forEach(idx -> {
          try {
            final int id = client.register(SUBJECT_0, AVRO_SCHEMA_0);
            final int version = client.getVersion(SUBJECT_0, AVRO_SCHEMA_0);
            client.getId(SUBJECT_0, AVRO_SCHEMA_0);
            client.getBySubjectAndId(SUBJECT_0, id);
            client.deleteSchemaVersion(SUBJECT_0, String.valueOf(version));
            client.deleteSubject(SUBJECT_0);
          } catch (final IOException | RestClientException e) {
            throw new RuntimeException(e);
          }
        });
  }

  @Test(expected = ConfigException.class)
  public void testMultipleCredentialProvider() throws Exception {
    Map<String, String> config = new HashMap<>();
    // Default credential provider
    config.put(SchemaRegistryClientConfig.BASIC_AUTH_CREDENTIALS_SOURCE, "URL");
    config.put(SchemaRegistryClientConfig.BEARER_AUTH_CREDENTIALS_SOURCE, "STATIC_TOKEN");
    config.put(SchemaRegistryClientConfig.BEARER_AUTH_TOKEN_CONFIG, "auth-token");

    // Throws ConfigException if both credential providers are fully configured.
    new CachedSchemaRegistryClient(
            // Sets initial credential set for URL provider
            new RestService("http://user:password@sr.com:8020"),
        CACHE_CAPACITY,
            config,
            null
    );
  }

  @Test
  public void testGetSchemas() throws Exception {
    expect(restService.registerSchema(anyObject(RegisterSchemaRequest.class),
        anyString(), anyBoolean()))
            .andReturn(new RegisterSchemaResponse(ID_25))
            .andReturn(new RegisterSchemaResponse(26))
            .andReturn(new RegisterSchemaResponse(27))
            .andReturn(new RegisterSchemaResponse(28))
            .andReturn(new RegisterSchemaResponse(29));

    List<Schema> schemas = IntStream.range(0, 5)
        .mapToObj( idx -> new Schema(
                SUBJECT_0,
                7,
                idx + 25,
                AvroSchema.TYPE,
                Collections.emptyList(),
                avroSchemaString(idx)
          )
        ).collect(Collectors.toList());


    expect(restService.getSchemas(anyString(), anyBoolean(), anyBoolean())).andReturn(schemas);

    replay(restService);

    for (int i = 0; i != CACHE_CAPACITY; ++i) {
      client.register(SUBJECT_0, avroSchema(i));  // Each one results in new id.
    }

    List<ParsedSchema> parsedSchemas = client.getSchemas(SUBJECT_0, false, true);
    assertEquals(5, parsedSchemas.size());
    IntStream.range(0, 5).forEach(idx -> {
            assertEquals(new AvroSchema(avroSchemaString(idx)), parsedSchemas.get(idx));
            assertEquals(AvroSchema.TYPE, parsedSchemas.get(idx).schemaType());
    });
  }

  @Test
  public void testGetSchemasEmptyReturn() throws Exception {
    List<Schema> emptyList = Collections.emptyList();
    expect(restService.getSchemas(anyString(), anyBoolean(), anyBoolean())).andReturn(emptyList);

    replay(restService);

    List<ParsedSchema> parsedSchemas = client.getSchemas(SUBJECT_0, false, true);
    assertEquals(0, parsedSchemas.size());
  }

  @Test
  public void testGetSchemaEntities() throws Exception {
    List<Schema> schemas = IntStream.range(0, 3)
        .mapToObj(idx -> new Schema(
                SUBJECT_0 + idx,
                idx + 1,
                idx + 25,
                AvroSchema.TYPE,
                Collections.emptyList(),
                avroSchemaString(idx)
          )
        ).collect(Collectors.toList());

    expect(restService.getSchemas(SUBJECT_0, true, false)).andReturn(schemas).times(2);

    replay(restService);

    // Unparsed and uncached, so each call asks the registry.
    assertEquals(schemas, client.getSchemaEntities(SUBJECT_0, true, false));
    assertEquals(schemas, client.getSchemaEntities(SUBJECT_0, true, false));
    verify(restService);
  }

  @Test
  public void testLatestVersionCache() throws Exception {
    Map<String, Object> configs = new HashMap<>();
    configs.put(SchemaRegistryClientConfig.LATEST_CACHE_TTL_CONFIG, 60L);

    FakeTicker fakeTicker = new FakeTicker();
    client = new CachedSchemaRegistryClient(
        restService,
        CACHE_CAPACITY,
        null,
        configs,
        null,
        fakeTicker
    );

    expect(restService.getLatestVersion(eq(SUBJECT_0)))
        .andReturn(
            new io.confluent.kafka.schemaregistry.client.rest.entities.Schema(SUBJECT_0, 1,
                ID_25, AvroSchema.TYPE, Collections.emptyList(), SCHEMA_STR_0))
        .andReturn(
            new io.confluent.kafka.schemaregistry.client.rest.entities.Schema(SUBJECT_0, 1,
                ID_25, AvroSchema.TYPE, Collections.emptyList(), SCHEMA_STR_0));

    replay(restService);

    SchemaMetadata schemaMetadata = client.getLatestSchemaMetadata(SUBJECT_0);
    assertEquals(ID_25, schemaMetadata.getId());

    fakeTicker.advance(59, TimeUnit.SECONDS);

    // Should hit the cache
    schemaMetadata = client.getLatestSchemaMetadata(SUBJECT_0);
    assertEquals(ID_25, schemaMetadata.getId());

    fakeTicker.advance(2, TimeUnit.SECONDS);
    Thread.sleep(100);
    assertNotNull(client.getLatestSchemaMetadata(SUBJECT_0));
  }

  @Test
  public void testLatestWithMetadataCache() throws Exception {
    Map<String, Object> configs = new HashMap<>();
    configs.put(SchemaRegistryClientConfig.LATEST_CACHE_TTL_CONFIG, 60L);

    FakeTicker fakeTicker = new FakeTicker();
    client = new CachedSchemaRegistryClient(
        restService,
        CACHE_CAPACITY,
        null,
        configs,
        null,
        fakeTicker
    );

    expect(restService.getLatestWithMetadata(eq(SUBJECT_0), anyObject(), eq(false)))
        .andReturn(
            new io.confluent.kafka.schemaregistry.client.rest.entities.Schema(SUBJECT_0, 1,
                ID_25, AvroSchema.TYPE, Collections.emptyList(), SCHEMA_STR_0))
        .andReturn(
            new io.confluent.kafka.schemaregistry.client.rest.entities.Schema(SUBJECT_0, 1,
                ID_25, AvroSchema.TYPE, Collections.emptyList(), SCHEMA_STR_0));

    replay(restService);

    Map<String, String> metadata = ImmutableMap.of("key", "value");
    SchemaMetadata schemaMetadata = client.getLatestWithMetadata(SUBJECT_0, metadata, false);
    assertEquals(ID_25, schemaMetadata.getId());

    fakeTicker.advance(59, TimeUnit.SECONDS);

    // Should hit the cache
    schemaMetadata = client.getLatestWithMetadata(SUBJECT_0, metadata, false);
    assertEquals(ID_25, schemaMetadata.getId());

    fakeTicker.advance(2, TimeUnit.SECONDS);
    Thread.sleep(100);
    assertNotNull(client.getLatestWithMetadata(SUBJECT_0, metadata, false));
  }

  @Test
  public void testMissingIdCache() throws Exception {
    Map<String, Object> configs = new HashMap<>();
    configs.put(SchemaRegistryClientConfig.MISSING_ID_CACHE_TTL_CONFIG, 60L);
    configs.put(SchemaRegistryClientConfig.MISSING_SCHEMA_CACHE_TTL_CONFIG, 60L);

    FakeTicker fakeTicker = new FakeTicker();
    client = new CachedSchemaRegistryClient(
        restService,
        CACHE_CAPACITY,
        null,
        configs,
        null,
        fakeTicker
    );

    expect(restService.getId(ID_25, SUBJECT_0))
        .andThrow(new RestClientException("Schema 25 not found", 404, 40403))
        .andReturn(new SchemaString(SCHEMA_STR_0));

    replay(restService);

    try {
      client.getSchemaBySubjectAndId(SUBJECT_0, ID_25);
      fail();
    } catch (RestClientException rce) {
      assertEquals("Schema 25 not found; error code: 40403", rce.getMessage());
    }

    fakeTicker.advance(59, TimeUnit.SECONDS);

    // Should hit the cache
    try {
      client.getSchemaBySubjectAndId(SUBJECT_0, ID_25);
      fail();
    } catch (RestClientException rce) {
      assertEquals("Schema 25 not found; error code: 40403", rce.getMessage());
    }

    fakeTicker.advance(2, TimeUnit.SECONDS);
    Thread.sleep(100);
    assertNotNull(client.getSchemaBySubjectAndId(SUBJECT_0, ID_25));
  }

  @Test
  public void testMissingSubjectCache() throws Exception {
    Map<String, Object> configs = new HashMap<>();
    configs.put(SchemaRegistryClientConfig.MISSING_ID_CACHE_TTL_CONFIG, 60L);
    configs.put(SchemaRegistryClientConfig.MISSING_SCHEMA_CACHE_TTL_CONFIG, 60L);

    FakeTicker fakeTicker = new FakeTicker();
    client = new CachedSchemaRegistryClient(
            restService,
            CACHE_CAPACITY,
            null,
            configs,
            null,
            fakeTicker
    );

    int version = 7;
    expect(restService.lookUpSubjectVersion(anyObject(RegisterSchemaRequest.class),
            eq(SUBJECT_0), anyBoolean(),
            eq(false)))
            .andThrow(new RestClientException("Subject not found",
                    404, 40401))
            .andReturn(
                    new io.confluent.kafka.schemaregistry.client.rest.entities.Schema(SUBJECT_0, version,
                            ID_25, AvroSchema.TYPE, Collections.emptyList(), SCHEMA_STR_0));

    replay(restService);

    try {
      client.getId(SUBJECT_0, AVRO_SCHEMA_0);
      fail();
    } catch (RestClientException rce) {
      assertEquals("Subject not found; error code: 40401", rce.getMessage());
    }

    fakeTicker.advance(59, TimeUnit.SECONDS);

    try {
      client.getId(SUBJECT_0, AVRO_SCHEMA_0);
      fail();
    } catch (RestClientException rce) {
      assertEquals("Schema not found; error code: 40403", rce.getMessage());
    }

    fakeTicker.advance(2, TimeUnit.SECONDS);
    Thread.sleep(100);
    client.getId(SUBJECT_0, AVRO_SCHEMA_0);
  }

  @Test
  public void testMissingSchemaCache() throws Exception {
    Map<String, Object> configs = new HashMap<>();
    configs.put(SchemaRegistryClientConfig.MISSING_ID_CACHE_TTL_CONFIG, 60L);
    configs.put(SchemaRegistryClientConfig.MISSING_SCHEMA_CACHE_TTL_CONFIG, 60L);

    FakeTicker fakeTicker = new FakeTicker();
    client = new CachedSchemaRegistryClient(
        restService,
        CACHE_CAPACITY,
        null,
        configs,
        null,
        fakeTicker
    );

    int version = 7;
    expect(restService.lookUpSubjectVersion(anyObject(RegisterSchemaRequest.class),
        eq(SUBJECT_0), anyBoolean(),
        eq(false)))
        .andThrow(new RestClientException("Schema not found",
            404, 40403))
        .andReturn(
            new io.confluent.kafka.schemaregistry.client.rest.entities.Schema(SUBJECT_0, version,
                ID_25, AvroSchema.TYPE, Collections.emptyList(), SCHEMA_STR_0));

    replay(restService);

    try {
      client.getId(SUBJECT_0, AVRO_SCHEMA_0);
      fail();
    } catch (RestClientException rce) {
      assertEquals("Schema not found; error code: 40403", rce.getMessage());
    }

    fakeTicker.advance(59, TimeUnit.SECONDS);

    try {
      client.getId(SUBJECT_0, AVRO_SCHEMA_0);
      fail();
    } catch (RestClientException rce) {
      assertEquals("Schema not found; error code: 40403", rce.getMessage());
    }

    fakeTicker.advance(2, TimeUnit.SECONDS);
    Thread.sleep(100);
    client.getId(SUBJECT_0, AVRO_SCHEMA_0);
  }

  @Test
  public void testGetSchemaMetadataInAFormatFindsADeletedVersion() throws Exception {
    expect(restService.getVersion(anyObject(), eq(SUBJECT_0), eq(VERSION_1), eq("logical"),
        eq(true), isNull()))
        .andReturn(SCHEMA_DETAILS);

    replay(restService);

    SchemaMetadata metadata = client.getSchemaMetadata(SUBJECT_0, VERSION_1, "logical", true);
    assertEquals(ID_25, metadata.getId());
    assertEquals(SCHEMA_STR_0, metadata.getSchema());

    verify(restService);
  }

  @Test
  public void testGetLatestSchemaMetadataFindsADeletedVersion() throws Exception {
    // a lookup of deleted versions is never served from the latest cache
    expect(restService.getLatestVersion(anyObject(), eq(SUBJECT_0), isNull(), eq(true), isNull()))
        .andReturn(SCHEMA_DETAILS)
        .times(2);
    expect(restService.getLatestVersion(anyObject(), eq(SUBJECT_0), eq("logical"), eq(true),
        isNull()))
        .andReturn(SCHEMA_DETAILS);

    replay(restService);

    assertEquals(ID_25, client.getLatestSchemaMetadata(SUBJECT_0, true).getId());
    assertEquals(ID_25, client.getLatestSchemaMetadata(SUBJECT_0, true).getId());
    assertEquals(ID_25, client.getLatestSchemaMetadata(SUBJECT_0, "logical", true).getId());

    verify(restService);
  }

  @Test
  public void testLatestReferenceResolvesToALiveVersion() throws Exception {
    String inner =
        "{\"type\":\"record\",\"name\":\"Inner\",\"fields\":[{\"name\":\"f\",\"type\":\"string\"}]}";
    String outer =
        "{\"type\":\"record\",\"name\":\"Outer\",\"fields\":[{\"name\":\"inner\",\"type\":\"Inner\"}]}";
    // The registry's answers when latest, version 2, is soft-deleted
    expect(restService.getVersion("inner", -1, true)).andStubReturn(
        new Schema("inner", 2, 2, AvroSchema.TYPE, Collections.emptyList(), inner));
    expect(restService.getVersion("inner", -1, false)).andReturn(
        new Schema("inner", 1, 1, AvroSchema.TYPE, Collections.emptyList(), inner));
    replay(restService);

    ParsedSchema parsed = client.parseSchema(new Schema(null, null, null, AvroSchema.TYPE,
        Collections.singletonList(new SchemaReference("Inner", "inner", -1)), outer)).get();
    assertEquals(1, (int) parsed.references().get(0).getVersion());

    verify(restService);
  }

  @Test
  public void testGetSchemaRegistryDeployment() throws Exception {
    List<String> deploymentAttributes = new ArrayList<>(Collections.singleton("deploymentScope:opensource"));
    SchemaRegistryDeployment expectedDeployment = new SchemaRegistryDeployment(deploymentAttributes);

    expect(restService.getSchemaRegistryDeployment())
        .andReturn(expectedDeployment);

    replay(restService);

    SchemaRegistryDeployment deployment = client.getSchemaRegistryDeployment();

    assertNotNull(deployment);
    assertEquals(expectedDeployment.getAttributes(), deployment.getAttributes());

    verify(restService);
  }

  @Test
  public void testGetSchemaRegistryServerVersion() throws Exception {
    String version = "7.5.0";
    String commitId = "abc123def456";
    SchemaRegistryServerVersion expectedVersion = new SchemaRegistryServerVersion(version, commitId);

    expect(restService.getSchemaRegistryServerVersion())
        .andReturn(expectedVersion);

    replay(restService);

    SchemaRegistryServerVersion serverVersion = client.getSchemaRegistryServerVersion();

    assertNotNull(serverVersion);
    assertEquals(version, serverVersion.getVersion());
    assertEquals(commitId, serverVersion.getCommitId());

    verify(restService);
  }
  @Test
  public void testLatestVersionCacheInvalidatedOnRegister() throws Exception {
    String schemaStr1 = avroSchemaString(1);
    String schemaStr2 = avroSchemaString(2);
    AvroSchema schema = avroSchema(2);

    // Mock the initial getLatestSchemaMetadata call - returns version 1
    expect(restService.getLatestVersion(eq(SUBJECT_0)))
        .andReturn(
            new io.confluent.kafka.schemaregistry.client.rest.entities.Schema(
                SUBJECT_0, VERSION_1, ID_25, AvroSchema.TYPE, Collections.emptyList(), schemaStr1))
        .once();

    // Mock the register call for schema2 - returns version 2
    RegisterSchemaResponse registerResponse = new RegisterSchemaResponse(ID_50);
    registerResponse.setVersion(VERSION_2);
    expect(restService.registerSchema(anyObject(RegisterSchemaRequest.class),
        eq(SUBJECT_0), anyBoolean()))
        .andReturn(registerResponse)
        .once();

    // Mock the second getLatestSchemaMetadata call after registration - should return version 2
    expect(restService.getLatestVersion(eq(SUBJECT_0)))
        .andReturn(
            new io.confluent.kafka.schemaregistry.client.rest.entities.Schema(
                SUBJECT_0, VERSION_2, ID_50, AvroSchema.TYPE, Collections.emptyList(), schemaStr2))
        .once();

    replay(restService);

    SchemaMetadata metadata1 = client.getLatestSchemaMetadata(SUBJECT_0);
    assertEquals(VERSION_1, metadata1.getVersion());
    assertEquals(ID_25, metadata1.getId());

    // Register a new schema version
    int registeredId = client.register(SUBJECT_0, schema);
    assertEquals(ID_50, registeredId);

    // Get latest schema metadata again - should return version 2 (not cached version 1)
    // This verifies that the latestVersionCache was invalidated on registration
    SchemaMetadata metadata2 = client.getLatestSchemaMetadata(SUBJECT_0);
    assertEquals(VERSION_2, metadata2.getVersion());
    assertEquals(ID_50, metadata2.getId());

    verify(restService);
  }



  private static AvroSchema avroSchema(final int i) {
    return new AvroSchema(avroSchemaString(i));
  }

  private static String avroSchemaString(final int i) {
    return "{\"type\": \"record\", \"name\": \"Blah" + i + "\", "
        + "\"fields\": [{ \"name\": \"name\", \"type\": \"string\" }]}";
  }

  @Test
  public void testProvenanceIsFetchedUncachedAndPassedThroughUnchanged() throws Exception {
    SchemaProvenance byId = new SchemaProvenance(SUBJECT_0, Collections.emptyList());
    SchemaProvenance byVersion = new SchemaProvenance(SUBJECT_0, Collections.emptyList());
    expect(restService.getProvenanceById(anyObject(), eq(SUBJECT_0), eq(2), eq(1), eq(true)))
        .andReturn(byId).times(2);
    expect(restService.getProvenanceByVersion(anyObject(), eq(SUBJECT_0), eq("1"), eq("latest"),
        eq(false))).andReturn(byVersion);
    replay(restService);

    // Asked twice, fetched twice: the registry caches per history, the caller per mapping.
    assertSame(byId, client.getProvenanceById(SUBJECT_0, 2, 1, true));
    assertSame(byId, client.getProvenanceById(SUBJECT_0, 2, 1, true));
    assertSame(byVersion, client.getProvenanceByVersion(SUBJECT_0, "1", "latest", false));
    verify(restService);
  }
}
