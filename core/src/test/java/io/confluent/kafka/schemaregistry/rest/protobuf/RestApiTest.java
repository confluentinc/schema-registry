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

package io.confluent.kafka.schemaregistry.rest.protobuf;

import io.confluent.kafka.schemaregistry.CompatibilityLevel;
import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.RestApp;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.entities.Metadata;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaEntity;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaTags;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.ConfigUpdateRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.RegisterSchemaResponse;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.TagSchemaRequest;
import io.confluent.kafka.schemaregistry.utils.ResourceLoader;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import io.confluent.kafka.schemaregistry.client.rest.RestService;
import io.confluent.kafka.schemaregistry.client.rest.entities.Schema;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaReference;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaString;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.RegisterSchemaRequest;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.schemaregistry.protobuf.ProtobufSchema;
import io.confluent.kafka.schemaregistry.protobuf.ProtobufSchemaProvider;
import io.confluent.kafka.schemaregistry.protobuf.ProtobufSchemaUtils;
import io.confluent.kafka.schemaregistry.rest.exceptions.Errors;
import io.confluent.kafka.serializers.protobuf.test.Root;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("IntegrationTest")
public abstract class RestApiTest {

  private static final Random random = new Random();

  protected RestApp restApp = null;

  public void setRestApp(RestApp restApp) {
    this.restApp = restApp;
  }

  protected int expectedSchemaId(int sequentialId) {
    return sequentialId;
  }

  @Test
  public void testBasic() throws Exception {
    String subject1 = "testTopic1";
    String subject2 = "testTopic2";
    int schemasInSubject1 = 10;
    List<Integer> allVersionsInSubject1 = new ArrayList<Integer>();
    List<String> allSchemasInSubject1 = getRandomProtobufSchemas(schemasInSubject1);
    int schemasInSubject2 = 5;
    List<Integer> allVersionsInSubject2 = new ArrayList<Integer>();
    List<String> allSchemasInSubject2 = getRandomProtobufSchemas(schemasInSubject2);
    List<String> allSubjects = new ArrayList<String>();

    // test getAllSubjects with no existing data
    assertEquals(
        allSubjects,
        restApp.restClient.getAllSubjects(),
        "Getting all subjects should return empty"
    );

    // test registering and verifying new schemas in subject1
    int schemaIdCounter = 1;
    for (int i = 0; i < schemasInSubject1; i++) {
      String schema = allSchemasInSubject1.get(i);
      int expectedVersion = i + 1;
      registerAndVerifySchema(restApp.restClient, schema, expectedSchemaId(schemaIdCounter), subject1);
      schemaIdCounter++;
      allVersionsInSubject1.add(expectedVersion);
    }
    allSubjects.add(subject1);

    // test re-registering existing schemas
    for (int i = 0; i < schemasInSubject1; i++) {
      int expectedId = expectedSchemaId(i + 1);
      String schemaString = allSchemasInSubject1.get(i);
      int foundId = restApp.restClient.registerSchema(schemaString,
          ProtobufSchema.TYPE,
          Collections.emptyList(),
          subject1
      ).getId();
      assertEquals(
          expectedId,
          foundId,
          "Re-registering an existing schema should return the existing version"
      );
    }

    // test registering schemas in subject2
    for (int i = 0; i < schemasInSubject2; i++) {
      String schema = allSchemasInSubject2.get(i);
      int expectedVersion = i + 1;
      registerAndVerifySchema(restApp.restClient, schema, expectedSchemaId(schemaIdCounter), subject2);
      schemaIdCounter++;
      allVersionsInSubject2.add(expectedVersion);
    }
    allSubjects.add(subject2);

    // test getAllVersions with existing data
    assertEquals(
        allVersionsInSubject1,
        restApp.restClient.getAllVersions(subject1),
        "Getting all versions from subject1 should match all registered versions"
    );
    assertEquals(
        allVersionsInSubject2,
        restApp.restClient.getAllVersions(subject2),
        "Getting all versions from subject2 should match all registered versions"
    );

    // test getAllSubjects with existing data
    assertEquals(
        allSubjects,
        restApp.restClient.getAllSubjects(),
        "Getting all subjects should match all registered subjects"
    );
  }

  @Test
  public void testSchemaReferences() throws Exception {
    Map<String, String> schemas = getProtobufSchemaWithDependencies();
    String subject = "confluent/meta.proto";
    registerAndVerifySchema(restApp.restClient, schemas.get("confluent/meta.proto"), expectedSchemaId(1), subject);
    subject = "reference";
    registerAndVerifySchema(restApp.restClient, schemas.get("ref.proto"), expectedSchemaId(2), subject);

    RegisterSchemaRequest request = new RegisterSchemaRequest();
    request.setSchema(schemas.get("root.proto"));
    request.setSchemaType(ProtobufSchema.TYPE);
    SchemaReference ref = new SchemaReference("ref.proto", "reference", 1);
    SchemaReference meta = new SchemaReference("confluent/meta.proto", "confluent/meta.proto", 1);
    List<SchemaReference> refs = Arrays.asList(ref, meta);
    request.setReferences(refs);
    int registeredId = restApp.restClient.registerSchema(request, "referrer", false).getId();
    assertEquals(expectedSchemaId(3), registeredId, "Registering a new schema should succeed");

    SchemaString schemaString = restApp.restClient.getId(registeredId);
    // the newly registered schema should be immediately readable on the leader
    assertEquals(
        schemas.get("root.proto"),
        schemaString.getSchemaString(),
        "Registered schema should be found"
    );
    schemaString = restApp.restClient.getId(RestService.DEFAULT_REQUEST_PROPERTIES, expectedSchemaId(3), null, "serialized", null, false);
    // the newly registered schema should be immediately readable on the leader
    assertEquals(
        schemas.get("root.proto"),
        new ProtobufSchema(schemaString.getSchemaString()).canonicalString(),
        "Registered schema should be found"
    );

    assertEquals(
        refs,
        schemaString.getReferences(),
        "Schema dependencies should be found"
    );

    Root.ReferrerMessage referrer = Root.ReferrerMessage.newBuilder().build();
    ProtobufSchema schema = ProtobufSchemaUtils.getSchema(referrer);
    schema = schema.copy(refs);
    Schema registeredSchema = restApp.restClient.lookUpSubjectVersion(schema.canonicalString(),
            ProtobufSchema.TYPE, schema.references(), "referrer", false);
    assertEquals(expectedSchemaId(3), registeredSchema.getId().intValue(), "Registered schema should be found");
    request = new RegisterSchemaRequest();
    request.setSchema(schema.canonicalString());
    request.setSchemaType(schema.schemaType());
    request.setReferences(schema.references());
    Schema registeredSchema2 = restApp.restClient.lookUpSubjectVersion(
        RestService.DEFAULT_REQUEST_PROPERTIES, request, "referrer", false, "serialized", false);
    assertEquals(
        registeredSchema.getSchema(),
        new ProtobufSchema(registeredSchema2.getSchema()).canonicalString(),
        "Registered schema should be found"
    );

    Schema latestSchema = restApp.restClient.getLatestVersion("referrer");
    assertEquals(expectedSchemaId(3), latestSchema.getId().intValue(), "Registered schema should be found");
    Schema latestSchema2 = restApp.restClient.getLatestVersion(
        RestService.DEFAULT_REQUEST_PROPERTIES, "referrer", "serialized", null);
    assertEquals(
        latestSchema.getSchema(),
        new ProtobufSchema(latestSchema2.getSchema()).canonicalString(),
        "Registered schema should be found"
    );
  }

  @Test
  public void testLookupSchemaWithoutLeadingDotOnOptionNames() throws Exception {
    Map<String, String> schemas = getProtobufSchemaWithDependencies();
    String subject = "confluent/meta.proto";
    restApp.restClient.registerSchema(
        schemas.get("confluent/meta.proto"), ProtobufSchema.TYPE, Collections.emptyList(), subject);
    restApp.restClient.registerSchema(
        schemas.get("ref.proto"), ProtobufSchema.TYPE, Collections.emptyList(), "reference");
    SchemaReference ref = new SchemaReference("ref.proto", "reference", 1);
    SchemaReference meta = new SchemaReference("confluent/meta.proto", "confluent/meta.proto", 1);
    List<SchemaReference> refs = Arrays.asList(ref, meta);

    // The text an earlier version made from the generated class, with no leading dot
    String oldText = schemas.get("root.proto").replace("(.confluent.", "(confluent.");
    int oldId = restApp.restClient.registerSchema(
        oldText, ProtobufSchema.TYPE, refs, "referrer").getId();

    ProtobufSchema schema = ProtobufSchemaUtils.getSchema(
        Root.ReferrerMessage.newBuilder().build()).copy(refs);
    assertNotEquals(oldText, schema.canonicalString());
    Schema found = restApp.restClient.lookUpSubjectVersion(schema.canonicalString(),
        ProtobufSchema.TYPE, schema.references(), "referrer", false);
    assertEquals(oldId, found.getId().intValue(), "The earlier text should be found");
    assertEquals(oldText, found.getSchema());

    // Registering it is not a new version
    int newId = restApp.restClient.registerSchema(
        schema.canonicalString(), ProtobufSchema.TYPE, refs, "referrer").getId();
    assertEquals(oldId, newId);
    assertEquals(Collections.singletonList(1), restApp.restClient.getAllVersions("referrer"));

    // The reverse: the earlier text finds a version registered with the dot
    int qualifiedId = restApp.restClient.registerSchema(
        schema.canonicalString(), ProtobufSchema.TYPE, refs, "referrer2").getId();
    found = restApp.restClient.lookUpSubjectVersion(
        oldText, ProtobufSchema.TYPE, refs, "referrer2", false);
    assertEquals(qualifiedId, found.getId().intValue());
  }

  @Test
  public void testSchemaReferencesPkg() throws Exception {
    String msg1 = "syntax = \"proto3\";\n" +
        "package pkg1;\n" +
        "\n" +
        "option go_package = \"pkg1pb\";\n" +
        "option java_multiple_files = true;\n" +
        "option java_outer_classname = \"Msg1Proto\";\n" +
        "option java_package = \"com.pkg1\";\n" +
        "\n" +
        "message Message1 {\n" +
        "  string s = 1;\n" +
        "}\n";
    String subject = "pkg1/msg1.proto";
    registerAndVerifySchema(restApp.restClient, msg1, expectedSchemaId(1), subject);
    subject = "pkg2/msg2.proto";
    String msg2 = "syntax = \"proto3\";\n" +
        "package pkg2;\n" +
        "\n" +
        "option go_package = \"pkg2pb\";\n" +
        "option java_multiple_files = true;\n" +
        "option java_outer_classname = \"Msg2Proto\";\n" +
        "option java_package = \"com.pkg2\";\n" +
        "\n" +
        "import \"pkg1/msg1.proto\";\n" +
        "\n" +
        "message Message2 {\n" +
        "  map<string, pkg1.Message1> map = 1;\n" +
        "  pkg1.Message1 f2 = 2;\n" +
        "}\n";
    RegisterSchemaRequest request = new RegisterSchemaRequest();
    request.setSchema(msg2);
    request.setSchemaType(ProtobufSchema.TYPE);
    SchemaReference meta = new SchemaReference("pkg1/msg1.proto", "pkg1/msg1.proto", 1);
    List<SchemaReference> refs = Arrays.asList(meta);
    request.setReferences(refs);
    int registeredId = restApp.restClient.registerSchema(request, subject, false).getId();
    assertEquals(expectedSchemaId(2), registeredId, "Registering a new schema should succeed");
  }

  @Test
  public void testSchemaMissingReferences() throws Exception {
    assertThrows(RestClientException.class, () -> {
      Map<String, String> schemas = getProtobufSchemaWithDependencies();

      RegisterSchemaRequest request = new RegisterSchemaRequest();
      request.setSchema(schemas.get("root.proto"));
      request.setSchemaType(ProtobufSchema.TYPE);
      request.setReferences(Collections.emptyList());
      restApp.restClient.registerSchema(request, "referrer", false);
    });
  }

  @Test
  public void testIncompatibleSchema() throws Exception {
    String subject = "testSubject";

    // Make two incompatible schemas - field 'myField2' has different types
    String schema1String = "syntax = \"proto3\";\n" +
                             "package pkg3;\n" +
                             "\n" +
                             "message Schema1 {\n" +
                             "  string f1 = 1;\n" +
                             "  string f2 = 2;\n" +
                             "}\n";

    RegisterSchemaRequest registerRequest = new RegisterSchemaRequest();
    registerRequest.setSchema(schema1String);
    registerRequest.setSchemaType(ProtobufSchema.TYPE);

    String schema2String = "syntax = \"proto3\";\n" +
                             "package pkg3;\n" +
                             "\n" +
                             "message Schema1 {\n" +
                             "  string f1 = 1;\n" +
                             "  int32 f2 = 2;\n" +
                             "}\n";

    // ensure registering incompatible schemas will raise an error
    restApp.restClient.updateCompatibility(
      CompatibilityLevel.FULL.name, subject);

    // test that compatibility check for incompatible schema returns false and the appropriate
    // error response from Avro
    int idOfRegisteredSchema1Subject1 = restApp.restClient.registerSchema(registerRequest, subject, true).getId();

    try {
      registerRequest.setSchema(schema2String);
      registerRequest.setSchemaType(ProtobufSchema.TYPE);
      restApp.restClient.registerSchema(registerRequest, subject, true);
      fail("Registering incompatible schema should fail with "
             + Errors.INCOMPATIBLE_SCHEMA_ERROR_CODE);
    } catch (RestClientException e) {
      assertTrue(e.getMessage().length() > 0);
      assertTrue(e.getMessage().contains("oldSchemaVersion:"));
      assertTrue(e.getMessage().contains("oldSchema:"));
      assertTrue(e.getMessage().contains("compatibility:"));
    }

    List<String> response = restApp.restClient.testCompatibility(registerRequest, subject,
      String.valueOf(1),
      false,
      true);
    assertTrue(response.size() > 0);
    assertTrue(response.get(2).contains("oldSchemaVersion:"));
    assertTrue(response.get(3).contains("oldSchema:"));
    assertTrue(response.get(4).contains("compatibility:"));
  }

  @Test
  public void testSchemaNormalization() throws Exception {
    String subject1 = "testSubject1";

    String msg1 = "syntax = \"proto3\";\n" +
        "package pkg1;\n" +
        "\n" +
        "option go_package = \"pkg1pb\";\n" +
        "option java_multiple_files = true;\n" +
        "option java_outer_classname = \"Msg1Proto\";\n" +
        "option java_package = \"com.pkg1\";\n" +
        "\n" +
        "message Message1 {\n" +
        "  string s = 1;\n" +
        "}\n";
    String subject = "pkg1/msg1.proto";
    registerAndVerifySchema(restApp.restClient, msg1, expectedSchemaId(1), subject);
    String msg2 = "syntax = \"proto3\";\n" +
        "package pkg2;\n" +
        "\n" +
        "option go_package = \"pkg2pb\";\n" +
        "option java_multiple_files = true;\n" +
        "option java_outer_classname = \"Msg2Proto\";\n" +
        "option java_package = \"com.pkg2\";\n" +
        "\n" +
        "message Message2 {\n" +
        "  string s = 1;\n" +
        "}\n";
    subject = "pkg2/msg2.proto";
    registerAndVerifySchema(restApp.restClient, msg2, expectedSchemaId(2), subject);

    String msg3 = "syntax = \"proto3\";\n" +
        "package pkg3;\n" +
        "\n" +
        "option go_package = \"pkg3pb\";\n" +
        "option java_multiple_files = true;\n" +
        "option java_outer_classname = \"Msg3Proto\";\n" +
        "option java_package = \"com.pkg3\";\n" +
        "\n" +
        "import \"pkg1/msg1.proto\";\n" +
        "import \"pkg2/msg2.proto\";\n" +
        "\n" +
        "message Message3 {\n" +
        "  map<string, pkg1.Message1> map = 1;\n" +
        "  pkg1.Message1 f1 = 2;\n" +
        "  pkg2.Message2 f2 = 3;\n" +
        "}\n";
    RegisterSchemaRequest request = new RegisterSchemaRequest();
    request.setSchema(msg3);
    request.setSchemaType(ProtobufSchema.TYPE);
    SchemaReference ref1 = new SchemaReference("pkg1/msg1.proto", "pkg1/msg1.proto", 1);
    SchemaReference ref2 = new SchemaReference("pkg2/msg2.proto", "pkg2/msg2.proto", 1);
    List<SchemaReference> refs = Arrays.asList(ref1, ref2);
    request.setReferences(refs);
    int registeredId = restApp.restClient.registerSchema(request, subject1, true).getId();
    assertEquals(expectedSchemaId(3), registeredId, "Registering a new schema should succeed");

    // Alternate version of same schema
    msg3 = "syntax = \"proto3\";\n" +
        "package pkg3;\n" +
        "\n" +
        "option java_package = \"com.pkg3\";\n" +
        "option java_outer_classname = \"Msg3Proto\";\n" +
        "option java_multiple_files = true;\n" +
        "option go_package = \"pkg3pb\";\n" +
        "\n" +
        "import \"pkg2/msg2.proto\";\n" +
        "import \"pkg1/msg1.proto\";\n" +
        "\n" +
        "message Message3 {\n" +
        "  pkg2.Message2 f2 = 3;\n" +
        "  pkg1.Message1 f1 = 2;\n" +
        "  map<string, pkg1.Message1> map = 1;\n" +
        "}\n";

    RegisterSchemaRequest lookUpRequest = new RegisterSchemaRequest();
    lookUpRequest.setSchema(msg3);
    lookUpRequest.setSchemaType(ProtobufSchema.TYPE);
    lookUpRequest.setReferences(Arrays.asList(ref2, ref1));
    int versionOfRegisteredSchema1Subject1 =
        restApp.restClient.lookUpSubjectVersion(lookUpRequest, subject1, true, false).getVersion();
    assertEquals(
        1,
        versionOfRegisteredSchema1Subject1,
        "1st schema under subject1 should have version 1"
    );
    assertEquals(
        expectedSchemaId(3),
        registeredId,
        "1st schema registered globally should have id 3"
    );
  }

  @Test
  public void testBad() throws Exception {
    String subject1 = "testTopic1";
    List<String> allSubjects = new ArrayList<String>();

    // test getAllSubjects with no existing data
    assertEquals(
        allSubjects,
        restApp.restClient.getAllSubjects(),
        "Getting all subjects should return empty"
    );

    try {
      registerAndVerifySchema(restApp.restClient, getBadSchema(), expectedSchemaId(1), subject1);
      fail("Registering bad schema should fail with " + Errors.INVALID_SCHEMA_ERROR_CODE);
    } catch (RestClientException rce) {
      assertEquals(
          Errors.INVALID_SCHEMA_ERROR_CODE,
          rce.getErrorCode(),
          "Invalid schema"
      );
    }

    try {
      registerAndVerifySchema(restApp.restClient, getRandomProtobufSchemas(1).get(0),
          Arrays.asList(new SchemaReference("bad", "bad", 100)), expectedSchemaId(1), subject1);
      fail("Registering bad reference should fail with " + Errors.INVALID_SCHEMA_ERROR_CODE);
    } catch (RestClientException rce) {
      assertEquals(
          Errors.INVALID_SCHEMA_ERROR_CODE,
          rce.getErrorCode(),
          "Invalid schema"
      );
    }

    // test getAllSubjects with existing data
    assertEquals(
        allSubjects,
        restApp.restClient.getAllSubjects(),
        "Getting all subjects should match all registered subjects"
    );
  }

  @Test
  public void testRegisterEmptyCanonicalSchema() throws Exception {
    String subject = "testSubject";

    // valid .proto files whose canonical form is empty
    for (String schemaString : Arrays.asList("// just a comment", ";")) {
      RestClientException rce = assertThrows(RestClientException.class,
          () -> restApp.restClient.registerSchema(
              schemaString, ProtobufSchema.TYPE, Collections.emptyList(), subject));
      assertEquals(Errors.INVALID_SCHEMA_ERROR_CODE, rce.getErrorCode());
    }

    // normalizing drops the default proto2 syntax line
    RegisterSchemaRequest request = new RegisterSchemaRequest();
    request.setSchema("syntax = \"proto2\";");
    request.setSchemaType(ProtobufSchema.TYPE);
    RestClientException rce = assertThrows(RestClientException.class,
        () -> restApp.restClient.registerSchema(request, subject, true));
    assertEquals(Errors.INVALID_SCHEMA_ERROR_CODE, rce.getErrorCode());
    assertEquals(Collections.emptyList(), restApp.restClient.getAllSubjects());

    registerAndVerifySchema(
        restApp.restClient, "syntax = \"proto3\";", expectedSchemaId(1), subject);
  }

  @Test
  public void testLookUpEmptyCanonicalSchema() throws Exception {
    String subject = "testSubject";
    registerAndVerifySchema(
        restApp.restClient, getRandomProtobufSchemas(1).get(0), expectedSchemaId(1), subject);

    RestClientException rce = assertThrows(RestClientException.class,
        () -> restApp.restClient.lookUpSubjectVersion(
            "// just a comment", ProtobufSchema.TYPE, Collections.emptyList(), subject, false));
    assertEquals(Errors.INVALID_SCHEMA_ERROR_CODE, rce.getErrorCode());

    rce = assertThrows(RestClientException.class,
        () -> restApp.restClient.testCompatibility("// just a comment", ProtobufSchema.TYPE,
            Collections.emptyList(), subject, "latest", false));
    assertEquals(Errors.INVALID_SCHEMA_ERROR_CODE, rce.getErrorCode());

    assertEquals(Collections.singletonList("Empty schema"),
        restApp.restClient.testCompatibility("// just a comment", ProtobufSchema.TYPE,
            Collections.emptyList(), subject, null, true));
  }

  @Test
  public void testCustomOption() throws Exception {
    String subject = "test-proto";
    String enumOptionSchemaString = "syntax = \"proto3\";\n"
        + "\n"
        + "import \"google/protobuf/descriptor.proto\";\n"
        + "\n"
        + "option java_package = \"io.confluent.kafka.serializers.protobuf.test\";\n"
        + "option java_outer_classname = \"TestEnumProtos\";\n"
        + "option php_namespace = \"Bug\\\\V1\";\n"
        + "\n"
        + "message TestEnum {\n"
        + "  option (some_ref) = \"https://test.com\";\n"
        + "\n"
        + "  Suit suit = 1;\n"
        + "\n"
        + "  oneof test_oneof {\n"
        + "    option (some_ref) = \"https://test.com\";\n"
        + "  \n"
        + "    string name = 2;\n"
        + "    int32 age = 3;\n"
        + "  }\n"
        + "\n"
        + "  enum Suit {\n"
        + "    option (some_ref) = \"https://test.com\";\n"
        + "    SPADES = 0;\n"
        + "    HEARTS = 1;\n"
        + "    DIAMONDS = 2;\n"
        + "    CLUBS = 3;\n"
        + "  }\n"
        + "}\n";

    registerAndVerifySchema(restApp.restClient, enumOptionSchemaString, expectedSchemaId(1), subject);
  }

  @Test
  public void testRegisterSchemaTagsBasic() throws Exception {
    String subject = "test";
    String schemaString = "syntax = \"proto3\";\n" +
        "package com.example;\n" +
        "\n" +
        "message Message1 {\n" +
        "  string f1 = 1;\n" +
        "  string f2 = 2;\n" +
        "}\n";
    registerAndVerifySchema(restApp.restClient, schemaString, expectedSchemaId(1), subject);

    RegisterSchemaRequest tagSchemaRequest = new RegisterSchemaRequest(new ProtobufSchema(schemaString));
    tagSchemaRequest.setSchemaTagsToAdd(Arrays.asList(
        new SchemaTags(new SchemaEntity("Message1.f1", SchemaEntity.EntityType.SR_FIELD),
            Arrays.asList("TAG1")),
        new SchemaTags(new SchemaEntity(".Message1.f1", SchemaEntity.EntityType.SR_FIELD),
            Arrays.asList("TAG2"))
    ));

    String newSchemaString = "syntax = \"proto3\";\n" +
        "package com.example;\n" +
        "\n" +
        "message Message1 {\n" +
        "  string f1 = 1 [(confluent.field_meta) = {\n" +
        "    tags: [\n" +
        "      \"TAG1\",\n" +
        "      \"TAG2\"\n" +
        "    ]\n" +
        "  }];\n" +
        "  string f2 = 2;\n" +
        "}\n";
    RegisterSchemaResponse responses = restApp.restClient
        .registerSchema(RestService.DEFAULT_REQUEST_PROPERTIES, tagSchemaRequest, subject, false);
    assertEquals(expectedSchemaId(2), responses.getId());

    Schema result = restApp.restClient.getLatestVersion(subject);
    assertEquals(newSchemaString, result.getSchema());
    assertEquals((Integer) 2, result.getVersion());
    assertEquals("2", result.getMetadata().getProperties().get("confluent:version"));

    tagSchemaRequest = new RegisterSchemaRequest(new ProtobufSchema(newSchemaString));
    tagSchemaRequest.setVersion(3);
    tagSchemaRequest.setSchemaTagsToRemove(Collections.singletonList(
        new SchemaTags(new SchemaEntity("Message1.f1", SchemaEntity.EntityType.SR_FIELD),
            Arrays.asList("TAG2"))));

    newSchemaString = "syntax = \"proto3\";\n" +
        "package com.example;\n" +
        "\n" +
        "message Message1 {\n" +
        "  string f1 = 1 [(confluent.field_meta) = {\n" +
        "    tags: [\n" +
        "      \"TAG1\"\n" +
        "    ]\n" +
        "  }];\n" +
        "  string f2 = 2;\n" +
        "}\n";
    responses = restApp.restClient
        .registerSchema(RestService.DEFAULT_REQUEST_PROPERTIES, tagSchemaRequest, subject, false);
    assertEquals(expectedSchemaId(3), responses.getId());

    result = restApp.restClient.getLatestVersion(subject);
    assertEquals(newSchemaString, result.getSchema());
    assertEquals((Integer) 3, result.getVersion());
    assertEquals("3", responses.getMetadata().getProperties().get("confluent:version"));
  }

  @Test
  public void testRegisterSchemaTagsBasicDeprecated() throws Exception {
    String subject = "test";
    String schemaString = "syntax = \"proto3\";\n" +
        "package com.example;\n" +
        "\n" +
        "message Message1 {\n" +
        "  string f1 = 1;\n" +
        "  string f2 = 2;\n" +
        "}\n";
    registerAndVerifySchema(restApp.restClient, schemaString, expectedSchemaId(1), subject);

    TagSchemaRequest tagSchemaRequest = new TagSchemaRequest();
    tagSchemaRequest.setTagsToAdd(Arrays.asList(
        new SchemaTags(new SchemaEntity("Message1.f1", SchemaEntity.EntityType.SR_FIELD),
            Arrays.asList("TAG1")),
        new SchemaTags(new SchemaEntity(".Message1.f1", SchemaEntity.EntityType.SR_FIELD),
            Arrays.asList("TAG2"))
        ));

    String expectedSchema = "syntax = \"proto3\";\n" +
        "package com.example;\n" +
        "\n" +
        "message Message1 {\n" +
        "  string f1 = 1 [(confluent.field_meta) = {\n" +
        "    tags: [\n" +
        "      \"TAG1\",\n" +
        "      \"TAG2\"\n" +
        "    ]\n" +
        "  }];\n" +
        "  string f2 = 2;\n" +
        "}\n";
    RegisterSchemaResponse responses = restApp.restClient
        .modifySchemaTags(RestService.DEFAULT_REQUEST_PROPERTIES, tagSchemaRequest, subject, "latest");
    assertEquals(expectedSchemaId(2), responses.getId());

    Schema result = restApp.restClient.getLatestVersion(subject);
    assertEquals(expectedSchema, result.getSchema());
    assertEquals((Integer) 2, result.getVersion());
    assertEquals("2", result.getMetadata().getProperties().get("confluent:version"));

    tagSchemaRequest = new TagSchemaRequest();
    tagSchemaRequest.setNewVersion(3);
    tagSchemaRequest.setTagsToRemove(Collections.singletonList(
        new SchemaTags(new SchemaEntity("Message1.f1", SchemaEntity.EntityType.SR_FIELD),
            Arrays.asList("TAG2"))));

    expectedSchema = "syntax = \"proto3\";\n" +
        "package com.example;\n" +
        "\n" +
        "message Message1 {\n" +
        "  string f1 = 1 [(confluent.field_meta) = {\n" +
        "    tags: [\n" +
        "      \"TAG1\"\n" +
        "    ]\n" +
        "  }];\n" +
        "  string f2 = 2;\n" +
        "}\n";
    responses = restApp.restClient
        .modifySchemaTags(RestService.DEFAULT_REQUEST_PROPERTIES, tagSchemaRequest, subject, "latest");
    assertEquals(expectedSchemaId(3), responses.getId());

    result = restApp.restClient.getLatestVersion(subject);
    assertEquals(expectedSchema, result.getSchema());
    assertEquals((Integer) 3, result.getVersion());
    assertEquals("3", responses.getMetadata().getProperties().get("confluent:version"));
  }

  @Test
  public void testConfluentVersion() throws Exception {
    String subject = "test";
    String schemaString = "syntax = \"proto3\";\n" +
        "package com.example;\n" +
        "\n" +
        "message Message1 {\n" +
        "  string f1 = 1;\n" +
        "  string f2 = 2;\n" +
        "}\n";

    RegisterSchemaRequest request = new RegisterSchemaRequest();
    request.setSchemaType(ProtobufSchema.TYPE);
    request.setSchema(schemaString);
    // Register with null version
    registerAndVerifySchema(restApp.restClient, request, expectedSchemaId(1), subject);

    Schema result = restApp.restClient.getLatestVersion(subject);
    assertEquals(schemaString, result.getSchema());
    assertEquals((Integer) 1, result.getVersion());
    assertNull(result.getMetadata());

    // Register schema with version -1
    request.setVersion(-1);
    request.setMetadata(null);
    registerAndVerifySchema(restApp.restClient, request, expectedSchemaId(1), subject);

    // Register schema with version 2
    request.setVersion(2);
    request.setMetadata(null);
    registerAndVerifySchema(restApp.restClient, request, expectedSchemaId(2), subject);

    // Register schema with version -1
    request.setVersion(-1);
    request.setMetadata(null);
    registerAndVerifySchema(restApp.restClient, request, expectedSchemaId(2), subject);

    result = restApp.restClient.getLatestVersion(subject);
    assertEquals(schemaString, result.getSchema());
    assertEquals((Integer) 2, result.getVersion());
    assertEquals("2", result.getMetadata().getProperties().get("confluent:version"));

    // Lookup schema with null version
    request.setVersion(null);
    request.setMetadata(null);
    result = restApp.restClient.lookUpSubjectVersion(request, subject, false, false);
    assertEquals(schemaString, result.getSchema());
    assertEquals((Integer) 1, result.getVersion());
    assertNull(result.getMetadata());

    // Lookup schema with confluent:version 1 (should return one without metadata)
    request.setVersion(null);
    request.setMetadata(new Metadata(null, Collections.singletonMap("confluent:version", "1"), null));
    result = restApp.restClient.lookUpSubjectVersion(request, subject, false, false);
    assertEquals(schemaString, result.getSchema());
    assertEquals((Integer) 1, result.getVersion());
    assertNull(result.getMetadata());

    // Lookup schema with confluent:version 2
    request.setVersion(null);
    request.setMetadata(new Metadata(null, Collections.singletonMap("confluent:version", "2"), null));
    result = restApp.restClient.lookUpSubjectVersion(request, subject, false, false);
    assertEquals(schemaString, result.getSchema());
    assertEquals((Integer) 2, result.getVersion());
    assertEquals("2", result.getMetadata().getProperties().get("confluent:version"));

    // Delete version 1
    restApp.restClient.deleteSchemaVersion(RestService.DEFAULT_REQUEST_PROPERTIES, subject, "1");

    // Lookup schema with null version
    request.setVersion(null);
    request.setMetadata(null);
    result = restApp.restClient.lookUpSubjectVersion(request, subject, false, false);
    assertEquals(schemaString, result.getSchema());
    assertEquals((Integer) 2, result.getVersion());
    assertEquals("2", result.getMetadata().getProperties().get("confluent:version"));

    // Register schema with null version
    registerAndVerifySchema(restApp.restClient, request, expectedSchemaId(2), subject);

    result = restApp.restClient.getLatestVersion(subject);
    assertEquals(schemaString, result.getSchema());
    assertEquals((Integer) 2, result.getVersion());
    assertEquals("2", result.getMetadata().getProperties().get("confluent:version"));

    // Register schema with version 3
    request.setVersion(3);
    request.setMetadata(null);
    registerAndVerifySchema(restApp.restClient, request, expectedSchemaId(3), subject);

    // Register schema with version -1
    request.setVersion(-1);
    request.setMetadata(null);
    registerAndVerifySchema(restApp.restClient, request, expectedSchemaId(3), subject);

    // Register schema with version -1
    request.setVersion(-1);
    request.setMetadata(null);
    registerAndVerifySchema(restApp.restClient, request, expectedSchemaId(3), subject);

    result = restApp.restClient.getLatestVersion(subject);
    assertEquals(schemaString, result.getSchema());
    assertEquals((Integer) 3, result.getVersion());
    assertEquals("3", result.getMetadata().getProperties().get("confluent:version"));

    // Register schema with version 3
    request.setVersion(3);
    request.setMetadata(null);
    try {
      registerAndVerifySchema(restApp.restClient, request, expectedSchemaId(3), subject);
      fail("Registering version that is not next version should fail with " + Errors.INVALID_SCHEMA_ERROR_CODE);
    } catch (RestClientException rce) {
      assertEquals(
          Errors.INVALID_SCHEMA_ERROR_CODE,
          rce.getErrorCode(),
          "Invalid schema"
      );
    }

    // Register schema with version 4
    request.setVersion(4);
    request.setMetadata(null);
    registerAndVerifySchema(restApp.restClient, request, expectedSchemaId(4), subject);

    // Lookup schema with null version
    request.setVersion(null);
    request.setMetadata(null);
    result = restApp.restClient.lookUpSubjectVersion(request, subject, false, false);
    assertEquals(schemaString, result.getSchema());
    assertEquals((Integer) 4, result.getVersion());
    assertEquals("4", result.getMetadata().getProperties().get("confluent:version"));

    // Register schema with confluent:version -1
    request.setVersion(null);
    request.setMetadata(new Metadata(null, Collections.singletonMap("confluent:version", "-1"), null));
    registerAndVerifySchema(restApp.restClient, request, expectedSchemaId(5), subject);

    result = restApp.restClient.getLatestVersion(subject);
    assertEquals(schemaString, result.getSchema());
    assertEquals((Integer) 5, result.getVersion());
    assertEquals("5", result.getMetadata().getProperties().get("confluent:version"));

    // Register schema with confluent:version 2
    request.setVersion(null);
    request.setMetadata(new Metadata(null, Collections.singletonMap("confluent:version", "2"), null));
    registerAndVerifySchema(restApp.restClient, request, expectedSchemaId(2), subject);

    // Register schema with confluent:version 3
    request.setVersion(null);
    request.setMetadata(new Metadata(null, Collections.singletonMap("confluent:version", "3"), null));
    registerAndVerifySchema(restApp.restClient, request, expectedSchemaId(3), subject);

    // Register schema with confluent:version 0
    request.setVersion(null);
    request.setMetadata(new Metadata(null, Collections.singletonMap("confluent:version", "0"), null));
    registerAndVerifySchema(restApp.restClient, request, expectedSchemaId(6), subject);

    result = restApp.restClient.getLatestVersion(subject);
    assertEquals(schemaString, result.getSchema());
    assertEquals((Integer) 6, result.getVersion());
    assertEquals("6", result.getMetadata().getProperties().get("confluent:version"));

    // Register schema with empty metadata
    request.setVersion(null);
    request.setMetadata(new Metadata(null, Collections.emptyMap(), null));
    registerAndVerifySchema(restApp.restClient, request, expectedSchemaId(6), subject);

    // Register schema with new metadata
    request.setVersion(null);
    request.setMetadata(new Metadata(null, Collections.singletonMap("mykey", "myvalue"), null));
    registerAndVerifySchema(restApp.restClient, request, expectedSchemaId(7), subject);

    result = restApp.restClient.getLatestVersion(subject);
    assertEquals(schemaString, result.getSchema());
    assertEquals((Integer) 7, result.getVersion());
    assertNull(result.getMetadata().getProperties().get("confluent:version"));

    // Register schema with confluent:version -1
    request.setVersion(-1);
    request.setMetadata(null);
    registerAndVerifySchema(restApp.restClient, request, expectedSchemaId(8), subject);

    result = restApp.restClient.getLatestVersion(subject);
    assertEquals(schemaString, result.getSchema());
    assertEquals((Integer) 8, result.getVersion());
    assertEquals("8", result.getMetadata().getProperties().get("confluent:version"));

    // Lookup schema with new metadata
    request.setVersion(null);
    request.setMetadata(new Metadata(null, Collections.singletonMap("mykey", "myvalue"), null));
    result = restApp.restClient.lookUpSubjectVersion(request, subject, false, false);
    assertEquals(schemaString, result.getSchema());
    assertEquals((Integer) 7, result.getVersion());
    assertNull(result.getMetadata().getProperties().get("confluent:version"));

    // Delete version 7
    restApp.restClient.deleteSchemaVersion(RestService.DEFAULT_REQUEST_PROPERTIES, subject, "7");

    // Lookup schema with new metadata
    request.setVersion(null);
    request.setMetadata(new Metadata(null, Collections.singletonMap("mykey", "myvalue"), null));
    result = restApp.restClient.lookUpSubjectVersion(request, subject, false, false);
    assertEquals(schemaString, result.getSchema());
    assertEquals((Integer) 8, result.getVersion());
    assertEquals("8", result.getMetadata().getProperties().get("confluent:version"));
  }

  @Test
  public void testGuidIsCorrectWithSerializedFormat() throws Exception {
    String subject = "testSubject";
    String schemaString = "syntax = \"proto3\";\n"
        + "package io.confluent.kafka.serializers.protobuf.test;\n"
        + "\n"
        + "message MyRecord {\n"
        + "  string f1 = 1;\n"
        + "}\n";

    restApp.restClient.registerSchema(schemaString, ProtobufSchema.TYPE,
        Collections.emptyList(), subject);

    // Fetch the canonical version and record the guid
    Schema canonical = restApp.restClient.getLatestVersion(subject);
    String expectedGuid = canonical.getGuid();

    // getLatestVersion with format=serialized (SubjectVersionsResource.getSchemaByVersion)
    Schema serializedByVersion = restApp.restClient.getLatestVersion(
        RestService.DEFAULT_REQUEST_PROPERTIES, subject, "serialized", null);
    assertFalse(schemaString.equals(serializedByVersion.getSchema()),
        "Serialized schema string should differ from the canonical string");
    assertEquals(expectedGuid, serializedByVersion.getGuid(),
        "Guid should be unchanged when format=serialized is used in getLatestVersion");

    // lookUpSubjectVersion with format=serialized (SubjectsResource.lookUpSchemaUnderSubject)
    RegisterSchemaRequest request = new RegisterSchemaRequest();
    request.setSchema(schemaString);
    request.setSchemaType(ProtobufSchema.TYPE);
    Schema serializedByLookup = restApp.restClient.lookUpSubjectVersion(
        RestService.DEFAULT_REQUEST_PROPERTIES, request, subject, false, "serialized", false);
    assertEquals(expectedGuid, serializedByLookup.getGuid(),
        "Guid should be unchanged when format=serialized is used in lookUpSubjectVersion");
  }

  public void registerAndVerifySchema(
      RestService restService,
      String schemaString,
      int expectedId,
      String subject
  ) throws IOException, RestClientException {
    registerAndVerifySchema(
        restService, schemaString, Collections.emptyList(), expectedId, subject);
  }

  @Test
  public void testParsedSchemaCacheAcrossSubjects() throws Exception {
    String subject1 = "testCacheSubject1";
    String subject2 = "testCacheSubject2";

    // Register the same schema under two different subjects — same content gets the same ID
    String schemaString =
        "syntax = \"proto3\";\npackage io.confluent.kafka.serializers.protobuf.test;\n\n"
            + "message CacheTestMessage {\n  string name = 1;\n  bool is_active = 2;\n}\n";
    int id1 = restApp.restClient.registerSchema(
        schemaString, ProtobufSchema.TYPE, Collections.emptyList(), subject1).getId();
    int id2 = restApp.restClient.registerSchema(
        schemaString, ProtobufSchema.TYPE, Collections.emptyList(), subject2).getId();
    assertEquals(id1, id2, "Same schema content should get the same ID");

    // Create a CachedSchemaRegistryClient to test the cache behavior
    CachedSchemaRegistryClient client = new CachedSchemaRegistryClient(
        restApp.restClient, 10,
        Collections.singletonList(new ProtobufSchemaProvider()), new HashMap<>(), null);

    // Look up the same schema ID under two different subjects
    ParsedSchema parsedSchema1 = client.getSchemaBySubjectAndId(subject1, id1);
    ParsedSchema parsedSchema2 = client.getSchemaBySubjectAndId(subject2, id2);

    // The schemas should be equal in content
    assertEquals(parsedSchema1, parsedSchema2,
        "Same schema looked up under different subjects should be equal");

    // Same schema content should return the same cached ParsedSchema instance
    assertSame(parsedSchema1, parsedSchema2,
        "Same schema looked up under different subjects should return the same cached instance");
  }

  public static void registerAndVerifySchema(
      RestService restService,
      String schemaString,
      List<SchemaReference> references,
      int expectedId,
      String subject
  ) throws IOException, RestClientException {
    int registeredId = restService.registerSchema(schemaString,
        ProtobufSchema.TYPE,
        references,
        subject
    ).getId();
    assertEquals(
        (long) expectedId,
        (long) registeredId,
        "Registering a new schema should succeed"
    );
    assertEquals(
        schemaString.trim(),
        restService.getId(expectedId).getSchemaString().trim(),
        "Registered schema should be found"
    );
  }

  public static void registerAndVerifySchema(
      RestService restService,
      RegisterSchemaRequest request,
      int expectedId,
      String subject
  ) throws IOException, RestClientException {
    int registeredId = restService.registerSchema(request, subject, false).getId();
    assertEquals(
        (long) expectedId,
        (long) registeredId,
        "Registering a new schema should succeed"
    );
    assertEquals(
        request.getSchema().trim(),
        restService.getId(expectedId).getSchemaString().trim(),
        "Registered schema should be found"
    );
  }

  @Test
  public void testValidateFieldsRejectsBrokenReference() throws Exception {
    // Schema that defines FeatureDataFloatArray
    String floatArraySchema = "syntax = \"proto3\";\n"
        + "package com.example;\n"
        + "\n"
        + "message FeatureDataFloatArray {\n"
        + "  repeated float values = 1;\n"
        + "}\n";

    // Schema that uses FeatureDataFloatArray but does NOT import it
    String brokenSchema = "syntax = \"proto3\";\n"
        + "package com.example;\n"
        + "\n"
        + "message FeatureData {\n"
        + "  map<string, FeatureDataFloatArray> float_array_features = 1;\n"
        + "}\n";

    // Register the dependency schema
    String depSubject = "float_array.proto";
    registerAndVerifySchema(restApp.restClient, floatArraySchema, expectedSchemaId(1), depSubject);

    // Enable validateFields
    ConfigUpdateRequest configUpdateRequest = new ConfigUpdateRequest();
    configUpdateRequest.setValidateFields(true);
    restApp.restClient.updateConfig(configUpdateRequest, null);

    // Register the broken schema with SR-level reference but missing proto import
    RegisterSchemaRequest request = new RegisterSchemaRequest();
    request.setSchema(brokenSchema);
    request.setSchemaType(ProtobufSchema.TYPE);
    SchemaReference ref = new SchemaReference("float_array.proto", depSubject, 1);
    request.setReferences(Collections.singletonList(ref));

    try {
      restApp.restClient.registerSchema(request, "broken_referrer", false);
      fail("Registration should fail with INVALID_SCHEMA_ERROR_CODE");
    } catch (RestClientException rce) {
      assertEquals(Errors.INVALID_SCHEMA_ERROR_CODE, rce.getErrorCode());
    }
  }

  @Test
  public void testValidateFieldsAcceptsValidReference() throws Exception {
    // Schema that defines FeatureDataFloatArray
    String floatArraySchema = "syntax = \"proto3\";\n"
        + "package com.example;\n"
        + "\n"
        + "message FeatureDataFloatArray {\n"
        + "  repeated float values = 1;\n"
        + "}\n";

    // Schema that uses FeatureDataFloatArray AND properly imports it
    String validSchema = "syntax = \"proto3\";\n"
        + "package com.example;\n"
        + "\n"
        + "import \"float_array.proto\";\n"
        + "\n"
        + "message FeatureData {\n"
        + "  map<string, FeatureDataFloatArray> float_array_features = 1;\n"
        + "}\n";

    // Register the dependency schema
    String depSubject = "float_array.proto";
    registerAndVerifySchema(restApp.restClient, floatArraySchema, expectedSchemaId(1), depSubject);

    // Enable validateFields
    ConfigUpdateRequest configUpdateRequest = new ConfigUpdateRequest();
    configUpdateRequest.setValidateFields(true);
    restApp.restClient.updateConfig(configUpdateRequest, null);

    // Register the valid schema — should succeed
    RegisterSchemaRequest request = new RegisterSchemaRequest();
    request.setSchema(validSchema);
    request.setSchemaType(ProtobufSchema.TYPE);
    SchemaReference ref = new SchemaReference("float_array.proto", depSubject, 1);
    request.setReferences(Collections.singletonList(ref));

    int registeredId = restApp.restClient.registerSchema(request, "valid_referrer", false).getId();
    assertEquals(expectedSchemaId(2), registeredId, "Valid schema with references should register");
  }

  @Test
  public void testValidateFieldsAcceptsWellKnownImports() throws Exception {
    // Schema that imports well-known types — no SR references needed
    String schemaWithWellKnown = "syntax = \"proto3\";\n"
        + "package com.example;\n"
        + "\n"
        + "import \"google/protobuf/timestamp.proto\";\n"
        + "import \"google/protobuf/duration.proto\";\n"
        + "\n"
        + "message Event {\n"
        + "  string name = 1;\n"
        + "  google.protobuf.Timestamp created_at = 2;\n"
        + "  google.protobuf.Duration ttl = 3;\n"
        + "}\n";

    // Enable validateFields
    ConfigUpdateRequest configUpdateRequest = new ConfigUpdateRequest();
    configUpdateRequest.setValidateFields(true);
    restApp.restClient.updateConfig(configUpdateRequest, null);

    RegisterSchemaRequest request = new RegisterSchemaRequest();
    request.setSchema(schemaWithWellKnown);
    request.setSchemaType(ProtobufSchema.TYPE);

    int registeredId = restApp.restClient.registerSchema(request, "wellknown_subject", false).getId();
    assertEquals(expectedSchemaId(1), registeredId,
        "Schema with well-known imports should register");
  }

  @Test
  public void testValidateFieldsDisabledAcceptsBrokenReference() throws Exception {
    // Schema that defines FeatureDataFloatArray
    String floatArraySchema = "syntax = \"proto3\";\n"
        + "package com.example;\n"
        + "\n"
        + "message FeatureDataFloatArray {\n"
        + "  repeated float values = 1;\n"
        + "}\n";

    // Schema that uses FeatureDataFloatArray but does NOT import it
    String brokenSchema = "syntax = \"proto3\";\n"
        + "package com.example;\n"
        + "\n"
        + "message FeatureData {\n"
        + "  map<string, FeatureDataFloatArray> float_array_features = 1;\n"
        + "}\n";

    // Register the dependency schema
    String depSubject = "float_array.proto";
    registerAndVerifySchema(restApp.restClient, floatArraySchema, expectedSchemaId(1), depSubject);

    // Explicitly disable validateFields (CP default)
    ConfigUpdateRequest configUpdateRequest = new ConfigUpdateRequest();
    configUpdateRequest.setValidateFields(false);
    restApp.restClient.updateConfig(configUpdateRequest, null);

    // Register the broken schema — should succeed when validation is disabled
    RegisterSchemaRequest request = new RegisterSchemaRequest();
    request.setSchema(brokenSchema);
    request.setSchemaType(ProtobufSchema.TYPE);
    SchemaReference ref = new SchemaReference("float_array.proto", depSubject, 1);
    request.setReferences(Collections.singletonList(ref));

    int registeredId = restApp.restClient.registerSchema(request, "broken_referrer", false).getId();
    assertEquals(expectedSchemaId(2), registeredId,
        "Broken schema should register when validateFields is disabled");
  }

  public static List<String> getRandomProtobufSchemas(int num) {
    List<String> schemas = new ArrayList<>();
    for (int i = 0; i < num; i++) {
      String schema =
          "syntax = \"proto3\";\npackage io.confluent.kafka.serializers.protobuf.test;\n\n"
              + "message MyMessage {\n  string f"
              + random.nextInt(Integer.MAX_VALUE)
              + " = 1;\n  bool is_active = 2;\n}\n";
      schemas.add(schema);
    }
    return schemas;
  }

  public static Map<String, String> getProtobufSchemaWithDependencies() {
    Map<String, String> schemas = new HashMap<>();
    String meta = ResourceLoader.DEFAULT.toString("confluent/meta.proto");
    schemas.put("confluent/meta.proto", meta);
    String reference =
        "syntax = \"proto3\";\npackage io.confluent.kafka.serializers.protobuf.test;\n\n"
            + "message ReferencedMessage {\n  string ref_id = 1;\n  bool is_active = 2;\n}\n";
    schemas.put("ref.proto", reference);
    String schemaString = "syntax = \"proto3\";\n"
        + "package io.confluent.kafka.serializers.protobuf.test;\n"
        + "\n"
        + "import \"ref.proto\";\n"
        + "import \"confluent/meta.proto\";\n"
        + "\n"
        + "message ReferrerMessage {\n"
        + "  option (.confluent.message_meta) = {\n"
        + "    doc: \"ReferrerMessage\"\n"
        + "  };\n"
        + "\n"
        + "  string root_id = 1;\n"
        + "  .io.confluent.kafka.serializers.protobuf.test.ReferencedMessage ref = 2 [(.confluent.field_meta) = {\n"
        + "    doc: \"ReferencedMessage\"\n"
        + "  }];\n"
        + "}\n";
    schemas.put("root.proto", schemaString);
    return schemas;
  }

  public static String getBadSchema() {
    String schema =
        "syntax = \"proto3\";\npackage io.confluent.kafka.serializers.protobuf.test;\n\n"
            + "bad-message MyMessage {\n  string f"
            + random.nextInt(Integer.MAX_VALUE)
            + " = 1;\n  bool is_active = 2;\n}\n";
    return schema;
  }
}

