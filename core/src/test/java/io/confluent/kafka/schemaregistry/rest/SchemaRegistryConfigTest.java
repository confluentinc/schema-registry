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

package io.confluent.kafka.schemaregistry.rest;

import io.confluent.kafka.schemaregistry.exceptions.SchemaRegistryException;
import io.confluent.kafka.schemaregistry.storage.AbstractSchemaRegistry;
import io.confluent.kafka.schemaregistry.storage.SchemaRegistry;
import io.confluent.rest.NamedURI;
import io.confluent.rest.RestConfig;
import io.confluent.rest.RestConfigException;

import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.junit.Test;

import java.io.IOException;
import java.util.*;
import java.util.stream.Collectors;

import static org.junit.Assert.assertEquals;

public class SchemaRegistryConfigTest {

  @Test
  public void testFilterBrokerEndpointsSinglePlaintext() {
    String endpoint = "PLAINTEXT://hostname:1234";
    List<String> endpointsList = new ArrayList<String>();
    endpointsList.add(endpoint);
    assertEquals("Expected one PLAINTEXT endpoint for localhost", endpoint,
        SchemaRegistryConfig
            .endpointsToBootstrapServers(endpointsList, SecurityProtocol.PLAINTEXT.toString())
    );
  }

  @Test(expected = ConfigException.class)
  public void testGetBrokerEndpointsEmpty() {
    SchemaRegistryConfig.endpointsToBootstrapServers(
        new ArrayList<String>(),
        SecurityProtocol.PLAINTEXT.toString()
    );
  }

  @Test(expected = ConfigException.class)
  public void testGetBrokerEndpointsNoSecurityProtocolMatches() {
    SchemaRegistryConfig.endpointsToBootstrapServers(
        Collections.singletonList("SSL://localhost:1234"),
        SecurityProtocol.PLAINTEXT.toString()
    );
  }

  @Test(expected = ConfigException.class)
  public void testGetBrokerEndpointsUnsupportedSecurityProtocol() {
    SchemaRegistryConfig
        .endpointsToBootstrapServers(Collections.singletonList("TRACE://localhost:1234"), "TRACE");
  }

  @Test
  public void testGetBrokerEndpointsMixed() throws IOException {
    List<String> endpointsList = new ArrayList<String>(4);
    endpointsList.add("PLAINTEXT://localhost0:1234");
    endpointsList.add("PLAINTEXT://localhost1:1234");
    endpointsList.add("SASL_PLAINTEXT://localhost1:1235");
    endpointsList.add("SSL://localhost1:1236");
    endpointsList.add("SASL_SSL://localhost2:1234");
    endpointsList.add("TRACE://localhost3:1234");

    assertEquals(
        "PLAINTEXT://localhost0:1234,PLAINTEXT://localhost1:1234",
        SchemaRegistryConfig
            .endpointsToBootstrapServers(endpointsList, SecurityProtocol.PLAINTEXT.toString())
    );

    assertEquals(
        "SASL_PLAINTEXT://localhost1:1235",
        SchemaRegistryConfig
            .endpointsToBootstrapServers(endpointsList, SecurityProtocol.SASL_PLAINTEXT.toString())
    );

    assertEquals(
        "SSL://localhost1:1236",
        SchemaRegistryConfig
            .endpointsToBootstrapServers(endpointsList, SecurityProtocol.SSL.toString())
    );

    assertEquals(
        "SASL_SSL://localhost2:1234",
        SchemaRegistryConfig
            .endpointsToBootstrapServers(endpointsList, SecurityProtocol.SASL_SSL.toString())
    );

    List<String> noprotocolEndpointsList = new ArrayList<String>();
    noprotocolEndpointsList.add("localhost0:1234");
    noprotocolEndpointsList.add("localhost1:1234");

    assertEquals(
        "PLAINTEXT://localhost0:1234,PLAINTEXT://localhost1:1234",
        SchemaRegistryConfig
            .endpointsToBootstrapServers(noprotocolEndpointsList, SecurityProtocol.PLAINTEXT.toString())
    );
  }

  @Test
  public void useDeprecatedInterInstanceProtocolIfDefined() throws RestConfigException {
    Properties props = new Properties();
    // We should obey the deprecated value if it is defined, even if the new one is defined as well
    props.setProperty(SchemaRegistryConfig.SCHEMAREGISTRY_INTER_INSTANCE_PROTOCOL_CONFIG, "https");
    props.setProperty(SchemaRegistryConfig.INTER_INSTANCE_PROTOCOL_CONFIG, "foo");
    SchemaRegistryConfig config = new SchemaRegistryConfig(props);
    assertEquals("https", config.interInstanceProtocol());
  }

  @Test
  public void unprefixedInterInstanceProtocol() throws RestConfigException {
    Properties props = new Properties();
    // Validate that setting the new config name only works
    props.setProperty(SchemaRegistryConfig.INTER_INSTANCE_PROTOCOL_CONFIG, "https");
    SchemaRegistryConfig config = new SchemaRegistryConfig(props);
    assertEquals("https", config.interInstanceProtocol());
  }

  @Test
  public void defaultInterInstanceProtocol() throws RestConfigException {
    Properties props = new Properties();
    SchemaRegistryConfig config = new SchemaRegistryConfig(props);
    assertEquals("http", config.interInstanceProtocol());
  }

  @Test
  public void defaultAssociationsEnable() throws RestConfigException {
    Properties props = new Properties();
    SchemaRegistryConfig config = new SchemaRegistryConfig(props);
    assertEquals(true, config.getBoolean(SchemaRegistryConfig.ASSOCIATIONS_ENABLE));
  }

  @Test
  public void defaultMutabilityMode() throws RestConfigException {
    Properties props = new Properties();
    SchemaRegistryConfig config = new SchemaRegistryConfig(props);
    assertEquals(true, config.getBoolean(SchemaRegistryConfig.MODE_MUTABILITY));
  }

  @Test
  public void testSslConfigOverride() throws RestConfigException, SchemaRegistryException {
    Properties props = new Properties();

    props.setProperty(RestConfig.LISTENERS_CONFIG, "alice://localhost:123, bob://localhost:456, https://localhost:789");
    props.setProperty(SchemaRegistryConfig.INTER_INSTANCE_LISTENER_NAME_CONFIG, "alice");
    props.setProperty(RestConfig.LISTENER_PROTOCOL_MAP_CONFIG, "alice:https, bob:https");
    props.setProperty(RestConfig.SSL_KEYSTORE_LOCATION_CONFIG, "/mnt/keystore/keystore.jks");
    props.setProperty("listener.name.alice." + RestConfig.SSL_KEYSTORE_LOCATION_CONFIG , "/mnt/keystore/internal/keystore.jks");
    SchemaRegistryConfig config = new SchemaRegistryConfig(props);

    NamedURI internalListener = AbstractSchemaRegistry.getInterInstanceListener(config.getListeners(),
      config.getString(SchemaRegistryConfig.INTER_INSTANCE_LISTENER_NAME_CONFIG),
      SchemaRegistryConfig.HTTPS);
    Map<String, Object> overrides = config.getOverriddenSslConfigs(internalListener);
    assertEquals("/mnt/keystore/internal/keystore.jks", overrides.get(SchemaRegistryConfig.SSL_KEYSTORE_LOCATION_CONFIG));

    NamedURI externalListener = config.getListeners().stream()
        .filter(l -> Optional.ofNullable(l.getName()).orElse("").equalsIgnoreCase("bob"))
        .collect(Collectors.toList()).get(0);
    overrides = config.getOverriddenSslConfigs(externalListener);
    assertEquals("/mnt/keystore/keystore.jks", overrides.get(SchemaRegistryConfig.SSL_KEYSTORE_LOCATION_CONFIG));

    NamedURI unnamedListener = config.getListeners().stream().filter(l -> l.getName() == null).collect(Collectors.toList()).get(0);
    overrides = config.getOverriddenSslConfigs(unnamedListener);
    assertEquals("/mnt/keystore/keystore.jks", overrides.get(SchemaRegistryConfig.SSL_KEYSTORE_LOCATION_CONFIG));

  }

  @Test
  public void requestTimeoutDefaultExposedToRestLayerOnly() throws RestConfigException {
    Properties props = new Properties();
    SchemaRegistryConfig config = new SchemaRegistryConfig(props);
    // The 10-minute blanket default is passed up to RestConfig so the Jetty layer enforces it...
    assertEquals("600000", config.originals().get("request.timeout.ms"));
    // ...but it is deliberately kept out of the properties forwarded to Kafka clients, where
    // "request.timeout.ms" is a distinct client setting.
    assertEquals(null, config.originalProperties().getProperty("request.timeout.ms"));

    // Interrupt-on-timeout is enabled by default (so timed-out work can be reclaimed), and is
    // likewise kept out of the Kafka-client properties.
    assertEquals("true", config.originals().get("request.timeout.interrupt.enable"));
    assertEquals(null,
        config.originalProperties().getProperty("request.timeout.interrupt.enable"));
  }

  @Test
  public void requestTimeoutOperatorOverrideRespected() throws RestConfigException {
    Properties props = new Properties();
    props.setProperty("request.timeout.ms", "1000");
    props.setProperty("request.timeout.interrupt.enable", "false");
    SchemaRegistryConfig config = new SchemaRegistryConfig(props);
    // Explicit operator values are honored and left untouched (including in originalProperties).
    assertEquals("1000", config.originals().get("request.timeout.ms"));
    assertEquals("1000", config.originalProperties().getProperty("request.timeout.ms"));
    assertEquals("false", config.originals().get("request.timeout.interrupt.enable"));
    assertEquals("false",
        config.originalProperties().getProperty("request.timeout.interrupt.enable"));
  }

  @Test
  public void logicalChecksAcceptsSignedRuleNames() throws RestConfigException {
    Properties props = new Properties();
    props.setProperty(SchemaRegistryConfig.SCHEMA_LOGICAL_CHECKS_CONFIG,
        "+FIELD_REORDERED, -FIELD_DELETED");
    SchemaRegistryConfig config = new SchemaRegistryConfig(props);
    assertEquals(Arrays.asList("+FIELD_REORDERED", "-FIELD_DELETED"),
        config.getList(SchemaRegistryConfig.SCHEMA_LOGICAL_CHECKS_CONFIG));
  }

  @Test(expected = ConfigException.class)
  public void logicalChecksRejectsAnUnknownRule() throws RestConfigException {
    Properties props = new Properties();
    props.setProperty(SchemaRegistryConfig.SCHEMA_LOGICAL_CHECKS_CONFIG, "-FIELD_DELETD");
    new SchemaRegistryConfig(props);
  }

  @Test
  public void provenanceFieldPairingDefaultsToName() throws RestConfigException {
    SchemaRegistryConfig config = new SchemaRegistryConfig(new Properties());
    assertEquals("NAME",
        config.getString(SchemaRegistryConfig.PROVENANCE_FIELD_PAIRING_CONFIG));
  }

  @Test
  public void provenanceFieldPairingAcceptsEitherCase() throws RestConfigException {
    for (String value : Arrays.asList("CHECK_ID", "check_id", "name")) {
      Properties props = new Properties();
      props.setProperty(SchemaRegistryConfig.PROVENANCE_FIELD_PAIRING_CONFIG, value);
      assertEquals(value, new SchemaRegistryConfig(props)
          .getString(SchemaRegistryConfig.PROVENANCE_FIELD_PAIRING_CONFIG));
    }
  }

  @Test(expected = ConfigException.class)
  public void provenanceFieldPairingRejectsAnUnknownValue() throws RestConfigException {
    Properties props = new Properties();
    props.setProperty(SchemaRegistryConfig.PROVENANCE_FIELD_PAIRING_CONFIG, "ID");
    new SchemaRegistryConfig(props);
  }
}
