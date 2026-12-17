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

package io.confluent.kafka.serializers;

import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import io.confluent.kafka.schemaregistry.client.MockSchemaRegistryClient;
import java.util.HashMap;
import java.util.Map;
import org.junit.Test;

/**
 * Reading by provenance needs kafka-schema-registry-logical-types, which this module's tests do
 * not have: configuring a deserializer to read by provenance fails, whether it does for every
 * subject or as the registry says, and reading as usual does not need it.
 */
public class ProvenanceArtifactTest {

  @Test
  public void readingByProvenanceWithoutTheArtifactFailsConfiguration() {
    for (String algorithm : new String[] {"enabled", "registry"}) {
      Exception e = assertThrows(Exception.class, () -> deserializer(algorithm));
      assertTrue(algorithm + ": " + e,
          messages(e).contains("requires kafka-schema-registry-logical-types"));
    }
  }

  @Test
  public void readingAsUsualDoesNotNeedTheArtifact() {
    deserializer("disabled").close();
  }

  private static KafkaAvroDeserializer deserializer(String algorithm) {
    Map<String, Object> config = new HashMap<>();
    config.put("schema.registry.url", "bogus");
    config.put("provenance.algorithm", algorithm);
    return new KafkaAvroDeserializer(new MockSchemaRegistryClient(), config);
  }

  private static String messages(Throwable e) {
    StringBuilder messages = new StringBuilder();
    for (Throwable t = e; t != null; t = t.getCause()) {
      messages.append(t.getMessage()).append('\n');
    }
    return messages.toString();
  }
}
