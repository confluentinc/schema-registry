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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import io.confluent.kafka.schemaregistry.avro.AvroSchemaProvider;
import io.confluent.kafka.schemaregistry.client.MockSchemaRegistryClient;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDe;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.provenance.strategy.ClientProvenanceStrategy;
import io.confluent.kafka.serializers.provenance.strategy.ProvenanceStrategy;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.common.config.ConfigException;
import org.junit.Test;

/**
 * A misspelt provenance setting fails configuration rather than quietly turning it off, and the
 * strategy asked for provenance is configured as the others are.
 */
public class ProvenanceAlgorithmConfigTest {

  @Test
  public void enabledOrDisabledIsAcceptedInAnyCase() {
    assertTrue(config("enabled").isProvenanceEnabled());
    assertTrue(config("ENABLED").isProvenanceEnabled());
    assertFalse(config("disabled").isProvenanceEnabled());
    assertFalse(config("Disabled").isProvenanceEnabled());
    assertFalse(config("").isProvenanceEnabled());
  }

  @Test
  public void registryReadsByProvenanceAsTheRegistrySays() {
    for (String value : new String[] {"registry", "REGISTRY"}) {
      assertTrue(config(value).isProvenanceEnabled());
      assertTrue(config(value).isProvenanceFromRegistry());
    }
    assertFalse(config("enabled").isProvenanceFromRegistry());
    assertFalse(config("disabled").isProvenanceFromRegistry());
  }

  @Test
  public void provenanceIsDisabledByDefault() {
    AbstractKafkaSchemaSerDeConfig config = config(null);
    assertEquals("disabled",
        config.getString(AbstractKafkaSchemaSerDeConfig.PROVENANCE_ALGORITHM));
    assertFalse(config.isProvenanceEnabled());
  }

  @Test
  public void anyOtherValueFailsConfiguration() {
    assertThrows(ConfigException.class, () -> config("enable"));
    assertThrows(ConfigException.class, () -> config("on"));
    assertThrows(ConfigException.class, () -> config("none"));
    // A version would pin every transition, disagreeing with the Metastore once one is stamped.
    assertThrows(ConfigException.class, () -> config("v1"));
  }

  @Test
  public void theStrategyDefaultsToAskingTheRegistryAndCanBeReplaced() {
    assertTrue(config("enabled").provenanceStrategy() instanceof ClientProvenanceStrategy);

    Map<String, Object> props = new HashMap<>();
    props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, "bogus");
    props.put(AbstractKafkaSchemaSerDeConfig.PROVENANCE_STRATEGY,
        ConfiguredStrategy.class.getName());
    ProvenanceStrategy strategy = new AbstractKafkaSchemaSerDeConfig(
        AbstractKafkaSchemaSerDeConfig.baseConfigDef(), props).provenanceStrategy();
    assertTrue(strategy instanceof ConfiguredStrategy);
    assertEquals("bogus", ((ConfiguredStrategy) strategy).configs
        .get(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG));
  }

  @Test
  public void theStrategyIsClosedWhenReconfiguredAndWhenClosed() throws Exception {
    Map<String, Object> props = new HashMap<>();
    props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, "bogus");
    props.put(AbstractKafkaSchemaSerDeConfig.PROVENANCE_ALGORITHM, "enabled");
    props.put(AbstractKafkaSchemaSerDeConfig.PROVENANCE_STRATEGY,
        ClosingStrategy.class.getName());
    ClosingStrategy.closed.set(0);
    Serde serde = new Serde(true);
    serde.configure(props);
    serde.configure(props);
    assertEquals(1, ClosingStrategy.closed.get());
    serde.close();
    assertEquals(2, ClosingStrategy.closed.get());
  }

  @Test
  public void aSerdeNotReadingByProvenanceBuildsNoStrategy() {
    // A serializer sharing a deserializer's config: no strategy, and provenance is off.
    Map<String, Object> props = new HashMap<>();
    props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, "bogus");
    props.put(AbstractKafkaSchemaSerDeConfig.PROVENANCE_ALGORITHM, "enabled");
    props.put(AbstractKafkaSchemaSerDeConfig.PROVENANCE_STRATEGY,
        ClosingStrategy.class.getName());
    ClosingStrategy.created.set(0);
    Serde serde = new Serde(false);
    serde.configure(props);
    assertEquals(0, ClosingStrategy.created.get());
    assertFalse(serde.enabled());
  }

  @Test
  public void cacheBoundsAreCheckedAtConfiguration() {
    // A negative size would fail only on the first record; a TTL below -1 would mean no TTL.
    assertThrows(ConfigException.class,
        () -> config(AbstractKafkaSchemaSerDeConfig.PROVENANCE_CACHE_SIZE, -1));
    assertThrows(ConfigException.class,
        () -> config(AbstractKafkaSchemaSerDeConfig.PROVENANCE_CACHE_TTL, -2));
    assertEquals(0, config(AbstractKafkaSchemaSerDeConfig.PROVENANCE_CACHE_SIZE, 0)
        .getProvenanceCacheSize());
    assertEquals(-1, config(AbstractKafkaSchemaSerDeConfig.PROVENANCE_CACHE_TTL, -1)
        .getProvenanceCacheTtl());
  }

  private static AbstractKafkaSchemaSerDeConfig config(String name, int value) {
    Map<String, Object> props = new HashMap<>();
    props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, "bogus");
    props.put(name, value);
    return new AbstractKafkaSchemaSerDeConfig(AbstractKafkaSchemaSerDeConfig.baseConfigDef(),
        props);
  }

  private static AbstractKafkaSchemaSerDeConfig config(String algorithm) {
    Map<String, Object> props = new HashMap<>();
    props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, "bogus");
    if (algorithm != null) {
      props.put(AbstractKafkaSchemaSerDeConfig.PROVENANCE_ALGORITHM, algorithm);
    }
    return new AbstractKafkaSchemaSerDeConfig(AbstractKafkaSchemaSerDeConfig.baseConfigDef(),
        props);
  }

  /** Counts how often any instance is created and closed. */
  public static class ClosingStrategy extends ClientProvenanceStrategy {

    static final AtomicInteger created = new AtomicInteger();
    static final AtomicInteger closed = new AtomicInteger();

    public ClosingStrategy() {
      created.incrementAndGet();
    }

    @Override
    public void close() {
      closed.incrementAndGet();
    }
  }

  /** A serde configured as a deserializer, or a serializer, is, against a mock registry. */
  private static final class Serde extends AbstractKafkaSchemaSerDe {

    private final boolean reads;

    Serde(boolean reads) {
      this.reads = reads;
      schemaRegistry = new MockSchemaRegistryClient();
    }

    @Override
    protected boolean readsByProvenance() {
      return reads;
    }

    boolean enabled() {
      return provenanceEnabled;
    }

    void configure(Map<String, Object> props) {
      configureClientProperties(new AbstractKafkaSchemaSerDeConfig(
          AbstractKafkaSchemaSerDeConfig.baseConfigDef(), props), new AvroSchemaProvider());
    }
  }

  /** Remembers the configuration it was given. */
  public static class ConfiguredStrategy extends ClientProvenanceStrategy {

    Map<String, ?> configs;

    @Override
    public void configure(Map<String, ?> configs) {
      this.configs = configs;
    }
  }
}
