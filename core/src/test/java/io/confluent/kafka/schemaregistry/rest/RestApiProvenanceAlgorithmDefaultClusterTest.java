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

import static io.confluent.kafka.schemaregistry.rest.RestApiProvenanceAlgorithmClusterTest.BEFORE;
import static io.confluent.kafka.schemaregistry.rest.RestApiProvenanceAlgorithmClusterTest.DROPPED;
import static io.confluent.kafka.schemaregistry.rest.RestApiProvenanceAlgorithmClusterTest.assertErrorCode;
import static io.confluent.kafka.schemaregistry.rest.RestApiProvenanceAlgorithmClusterTest.logical;
import static io.confluent.kafka.schemaregistry.rest.RestApiProvenanceAlgorithmClusterTest.provenance;
import static io.confluent.kafka.schemaregistry.rest.RestApiProvenanceAlgorithmClusterTest.testCompatibility;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;

import io.confluent.kafka.schemaregistry.ClusterTestHarness;
import io.confluent.kafka.schemaregistry.CompatibilityLevel;
import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.rest.RestService;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaProvenance;
import io.confluent.kafka.schemaregistry.rest.exceptions.Errors;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

/**
 * With {@code schema.provenance.algorithm=enabled}, a subject that sets no provenanceAlgorithm
 * is ENABLED. Only a subject without versions may opt out.
 */
@Tag("IntegrationTest")
public class RestApiProvenanceAlgorithmDefaultClusterTest {

  private final ClusterTestHarness harness;

  public RestApiProvenanceAlgorithmDefaultClusterTest() {
    harness = new ClusterTestHarness(1, true, CompatibilityLevel.BACKWARD.name);
    Properties props = new Properties();
    props.setProperty(SchemaRegistryConfig.SCHEMA_PROVENANCE_ALGORITHM_CONFIG, "enabled");
    harness.injectSchemaRegistryProperties(props);
  }

  @BeforeEach
  public void setUpTest(TestInfo testInfo) throws Exception {
    harness.setUpTest(testInfo);
  }

  @AfterEach
  public void tearDown() throws Exception {
    harness.tearDown();
  }

  @Test
  public void testTheServerDefaultEnablesASubjectThatSetsNone() throws Exception {
    RestService client = harness.getRestApp().restClient;
    String subject = "inherits";
    client.registerSchema(BEFORE, AvroSchema.TYPE, Collections.emptyList(), subject);
    client.updateConfig(logical(null), subject);
    assertEquals("ENABLED", client.getConfig(subject, true).getProvenanceAlgorithm());
    assertEquals(List.of(), testCompatibility(client, DROPPED, subject));
    SchemaProvenance answer = provenance(client, subject, true);
    assertEquals("ENABLED", answer.getProvenanceAlgorithm());
    assertEquals(1, answer.getVersions().size());
    // A subject that does not exist has the default's setting too, not a 404, whichever way
    // latest is named.
    for (String latest : new String[] {"latest", "-1"}) {
      SchemaProvenance missing = client.getProvenanceByVersion(
          RestService.DEFAULT_REQUEST_PROPERTIES, "missing", latest, latest, false, null, true);
      assertEquals("ENABLED", missing.getProvenanceAlgorithm());
      assertNull(missing.getVersions());
    }

    // Neither the subject, which has a version, nor a scope it inherits from may opt out.
    for (String scope : new String[] {subject, null, ":.__GLOBAL:"}) {
      assertErrorCode(Errors.OPERATION_NOT_PERMITTED_ERROR_CODE,
          () -> client.updateConfig(provenance("DISABLED"), scope));
    }

    // A subject without versions may, and then pairs fields by name.
    String optedOut = "opted_out";
    client.updateConfig(logical("DISABLED"), optedOut);
    client.registerSchema(BEFORE, AvroSchema.TYPE, Collections.emptyList(), optedOut);
    assertEquals("DISABLED", client.getConfig(optedOut, true).getProvenanceAlgorithm());
    assertFalse(testCompatibility(client, DROPPED, optedOut).isEmpty());
  }
}
