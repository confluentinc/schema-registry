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

import io.confluent.kafka.schemaregistry.ClusterTestHarness;
import io.confluent.kafka.schemaregistry.CompatibilityLevel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestInfo;

import java.util.Properties;

/**
 * Runs {@link RestApiProvenanceTest} against an embedded cluster, with compatibility off so that
 * the tests can register renames, drops and re-adds a stricter level would refuse.
 */
public class RestApiProvenanceClusterTest extends RestApiProvenanceTest {

  protected ClusterTestHarness harness;

  public RestApiProvenanceClusterTest() {
    this.harness = new ClusterTestHarness(1, true, CompatibilityLevel.NONE.name);
    Properties props = new Properties();
    // Small, so a test can cross it.
    props.setProperty(SchemaRegistryConfig.PROVENANCE_INTERIOR_MAX_VERSIONS_CONFIG, "3");
    harness.injectSchemaRegistryProperties(props);
  }

  @BeforeEach
  public void setUpTest(TestInfo testInfo) throws Exception {
    harness.setUpTest(testInfo);
    setRestApp(harness.getRestApp());
  }

  @AfterEach
  public void tearDown() throws Exception {
    harness.tearDown();
  }
}
