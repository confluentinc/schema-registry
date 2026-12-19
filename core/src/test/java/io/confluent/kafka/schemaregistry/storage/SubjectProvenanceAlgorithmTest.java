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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import io.confluent.kafka.schemaregistry.ProvenanceAlgorithm;
import io.confluent.kafka.schemaregistry.client.rest.entities.Config;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.ConfigUpdateRequest;
import io.confluent.kafka.schemaregistry.exceptions.OperationNotPermittedException;
import io.confluent.kafka.schemaregistry.utils.JacksonMapper;
import java.util.Collections;
import java.util.Iterator;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/**
 * The provenanceAlgorithm config field as stored and merged, and the rules for setting it: ENABLED
 * only on a subject, and never turned off for a subject with versions.
 */
class SubjectProvenanceAlgorithmTest {

  private static final String SUBJECT = "s";
  private static final String CONTEXT = ":.ctx:";
  private static final String CONTEXT_SUBJECT = ":.ctx:s";

  @Test
  void storedConfigRoundTripsTheField() throws Exception {
    ConfigValue value = new ConfigValue(SUBJECT, config(null, "ENABLED"));
    String json = JacksonMapper.INSTANCE.writeValueAsString(value);
    assertTrue(json.contains("\"provenanceAlgorithm\":\"ENABLED\""), json);
    ConfigValue read = JacksonMapper.INSTANCE.readValue(json, ConfigValue.class);
    assertEquals(ProvenanceAlgorithm.ENABLED, read.getProvenanceAlgorithm());
    assertEquals("ENABLED", read.toConfigEntity().getProvenanceAlgorithm());
  }

  @Test
  void aStoredConfigFromBeforeTheFieldReadsAsUnset() throws Exception {
    ConfigValue read = JacksonMapper.INSTANCE.readValue(
        "{\"subject\":\"s\",\"compatibilityLevel\":\"BACKWARD\"}", ConfigValue.class);
    assertNull(read.getProvenanceAlgorithm());
  }

  @Test
  void anUpdateKeepsSetsOrClearsTheField() {
    ConfigValue old = new ConfigValue(SUBJECT, config("BACKWARD", "ENABLED"));
    ConfigUpdateRequest levelOnly = new ConfigUpdateRequest();
    levelOnly.setCompatibilityLevel("FULL");
    assertEquals(ProvenanceAlgorithm.ENABLED,
        ConfigValue.update(SUBJECT, old, levelOnly, null).getProvenanceAlgorithm());

    ConfigUpdateRequest disable = new ConfigUpdateRequest();
    disable.setProvenanceAlgorithm("disabled");
    assertEquals(ProvenanceAlgorithm.DISABLED,
        ConfigValue.update(SUBJECT, old, disable, null).getProvenanceAlgorithm());

    ConfigUpdateRequest clear = new ConfigUpdateRequest();
    clear.setProvenanceAlgorithm(Optional.empty());
    assertNull(ConfigValue.update(SUBJECT, old, clear, null).getProvenanceAlgorithm());
  }

  @Test
  void aScopeInheritsTheFieldItDoesNotSet() {
    Config parent = config(null, "DISABLED");
    assertEquals("DISABLED",
        Config.mergeConfigs(parent, config("FULL", null)).getProvenanceAlgorithm());
    assertEquals("ENABLED",
        Config.mergeConfigs(parent, config(null, "ENABLED")).getProvenanceAlgorithm());
  }

  @Test
  void anUnknownNameIsNeverStoredAsUnset() {
    ConfigValue old = new ConfigValue(SUBJECT, config(null, "ENABLED"));
    assertThrows(IllegalArgumentException.class,
        () -> ConfigValue.update(SUBJECT, old, set("on"), null));
    assertThrows(IllegalArgumentException.class,
        () -> ConfigValue.update(SUBJECT, null, set("on"), null));
    assertThrows(IllegalArgumentException.class,
        () -> new ConfigValue(SUBJECT, config(null, "on")));
  }

  @Test
  void aTenantsWildcardIsNotASubject() throws Exception {
    SchemaRegistry registry = registry(null, null, false);
    doReturn("tenant1").when(registry).tenant();
    assertThrows(OperationNotPermittedException.class,
        () -> registry.checkProvenanceAlgorithmUpdate("tenant1_*", set("ENABLED")));
    assertDoesNotThrow(
        () -> registry.checkProvenanceAlgorithmUpdate("tenant1_s", set("ENABLED")));
  }

  @Test
  void enabledIsOnlyForASubject() throws Exception {
    SchemaRegistry registry = registry(null, null, false);
    assertDoesNotThrow(() -> registry.checkProvenanceAlgorithmUpdate(SUBJECT, set("ENABLED")));
    assertDoesNotThrow(
        () -> registry.checkProvenanceAlgorithmUpdate(CONTEXT_SUBJECT, set("ENABLED")));
    for (String scope : new String[] {null, CONTEXT, ":.__GLOBAL:"}) {
      OperationNotPermittedException e = assertThrows(OperationNotPermittedException.class,
          () -> registry.checkProvenanceAlgorithmUpdate(scope, set("ENABLED")));
      assertTrue(e.getMessage().contains("only on a subject"), e.getMessage());
      assertDoesNotThrow(() -> registry.checkProvenanceAlgorithmUpdate(scope, set("DISABLED")));
    }
  }

  @Test
  void anEnabledSubjectWithVersionsCannotBeTurnedOff() throws Exception {
    SchemaRegistry registry = registry("ENABLED", "ENABLED", true);
    assertThrows(OperationNotPermittedException.class,
        () -> registry.checkProvenanceAlgorithmUpdate(SUBJECT, set("DISABLED")));
    assertThrows(OperationNotPermittedException.class,
        () -> registry.checkProvenanceAlgorithmUpdate(SUBJECT, clear()));
    assertThrows(OperationNotPermittedException.class,
        () -> registry.checkProvenanceAlgorithmDelete(SUBJECT));
    // Neither touching the field nor setting it again is turning it off.
    assertDoesNotThrow(
        () -> registry.checkProvenanceAlgorithmUpdate(SUBJECT, new ConfigUpdateRequest()));
    assertDoesNotThrow(() -> registry.checkProvenanceAlgorithmUpdate(SUBJECT, set("ENABLED")));
  }

  @Test
  void aSubjectInheritingEnabledCannotSetDisabled() throws Exception {
    SchemaRegistry registry = registry(null, "ENABLED", true);
    assertThrows(OperationNotPermittedException.class,
        () -> registry.checkProvenanceAlgorithmUpdate(SUBJECT, set("DISABLED")));
    // Clearing or deleting what it does not set leaves it inheriting ENABLED.
    assertDoesNotThrow(() -> registry.checkProvenanceAlgorithmUpdate(SUBJECT, clear()));
    assertDoesNotThrow(() -> registry.checkProvenanceAlgorithmDelete(SUBJECT));
  }

  @Test
  void aSubjectWithoutVersionsMayBeTurnedOff() throws Exception {
    SchemaRegistry registry = registry("ENABLED", "ENABLED", false);
    assertDoesNotThrow(() -> registry.checkProvenanceAlgorithmUpdate(SUBJECT, set("DISABLED")));
    assertDoesNotThrow(() -> registry.checkProvenanceAlgorithmUpdate(SUBJECT, clear()));
    assertDoesNotThrow(() -> registry.checkProvenanceAlgorithmDelete(SUBJECT));
  }

  @Test
  void theLockReadsVersionsThroughItsOverridableHook() throws Exception {
    // A registry whose listing lags its writes overrides the hook; the guards must ask it alone.
    SchemaRegistry lagging = registry("ENABLED", "ENABLED", false);
    doReturn(true).when(lagging).hasAnyVersionForProvenanceLock(SUBJECT);
    assertThrows(OperationNotPermittedException.class,
        () -> lagging.checkProvenanceAlgorithmUpdate(SUBJECT, set("DISABLED")));
    assertThrows(OperationNotPermittedException.class,
        () -> lagging.checkProvenanceAlgorithmUpdate(SUBJECT, clear()));
    assertThrows(OperationNotPermittedException.class,
        () -> lagging.checkProvenanceAlgorithmDelete(SUBJECT));

    SchemaRegistry none = registry("ENABLED", "ENABLED", true);
    doReturn(false).when(none).hasAnyVersionForProvenanceLock(SUBJECT);
    assertDoesNotThrow(() -> none.checkProvenanceAlgorithmUpdate(SUBJECT, set("DISABLED")));
    assertDoesNotThrow(() -> none.checkProvenanceAlgorithmUpdate(SUBJECT, clear()));
    assertDoesNotThrow(() -> none.checkProvenanceAlgorithmDelete(SUBJECT));
  }

  @Test
  void theLockReadsVersionsOnlyForAnEnabledConfig() throws Exception {
    // A registry may read versions remotely, so a config the lock cannot hold skips that read.
    for (String own : new String[] {null, "DISABLED"}) {
      SchemaRegistry registry = registry(own, own, true);
      assertDoesNotThrow(() -> registry.checkProvenanceAlgorithmUpdate(SUBJECT, set("DISABLED")));
      assertDoesNotThrow(() -> registry.checkProvenanceAlgorithmUpdate(SUBJECT, clear()));
      assertDoesNotThrow(() -> registry.checkProvenanceAlgorithmDelete(SUBJECT));
      verify(registry, never()).hasAnyVersionForProvenanceLock(anyString());
    }

    SchemaRegistry locked = registry("ENABLED", "ENABLED", true);
    assertThrows(OperationNotPermittedException.class,
        () -> locked.checkProvenanceAlgorithmDelete(SUBJECT));
    verify(locked).hasAnyVersionForProvenanceLock(SUBJECT);
  }

  @Test
  void aScopeInheritingEnabledCannotSetDisabled() throws Exception {
    SchemaRegistry registry = registry(null, "ENABLED", false);
    for (String scope : new String[] {null, CONTEXT}) {
      assertThrows(OperationNotPermittedException.class,
          () -> registry.checkProvenanceAlgorithmUpdate(scope, set("DISABLED")));
    }
  }

  @Test
  void aScopeMayDropItsOwnDisabled() throws Exception {
    SchemaRegistry registry = registry("DISABLED", "DISABLED", false);
    assertDoesNotThrow(() -> registry.checkProvenanceAlgorithmUpdate(CONTEXT, clear()));
    assertDoesNotThrow(() -> registry.checkProvenanceAlgorithmDelete(CONTEXT));
  }

  @Test
  void anUnknownValueIsRejected() throws Exception {
    SchemaRegistry registry = registry(null, null, false);
    assertThrows(OperationNotPermittedException.class,
        () -> registry.checkProvenanceAlgorithmUpdate(SUBJECT, set("on")));
  }

  // A registry whose every scope has the own and effective values given, and whose subject has a
  // version, soft-deleted or not, if hasVersions.
  private static SchemaRegistry registry(String own, String effective, boolean hasVersions)
      throws Exception {
    SchemaRegistry registry = mock(SchemaRegistry.class, CALLS_REAL_METHODS);
    doReturn(config(null, own)).when(registry).getConfig(any());
    doReturn(config(null, effective)).when(registry).getConfigInScope(any());
    Iterator<SchemaKey> versions = hasVersions
        ? Collections.singletonList(new SchemaKey(SUBJECT, 1)).iterator()
        : Collections.emptyIterator();
    doReturn(versions).when(registry).getAllVersions(anyString(), any());
    return registry;
  }

  private static Config config(String level, String provenanceAlgorithm) {
    Config config = new Config(level);
    config.setProvenanceAlgorithm(provenanceAlgorithm);
    return config;
  }

  private static ConfigUpdateRequest set(String provenanceAlgorithm) {
    ConfigUpdateRequest request = new ConfigUpdateRequest();
    request.setProvenanceAlgorithm(provenanceAlgorithm);
    return request;
  }

  private static ConfigUpdateRequest clear() {
    ConfigUpdateRequest request = new ConfigUpdateRequest();
    request.setProvenanceAlgorithm(Optional.empty());
    return request;
  }
}
