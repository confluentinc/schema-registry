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
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import io.confluent.kafka.schemaregistry.client.rest.entities.Association;
import io.confluent.kafka.schemaregistry.client.rest.entities.Schema;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationBatchGetRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationBatchResponse;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationGetRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationInfo;
import io.confluent.kafka.schemaregistry.exceptions.AssociationBatchLimitExceededException;
import io.confluent.kafka.schemaregistry.metrics.MetricsContainer;
import io.confluent.kafka.schemaregistry.rest.SchemaRegistryConfig;
import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class AbstractSchemaRegistryAssociationBatchGetTest {

  private AbstractSchemaRegistry registry;

  @BeforeEach
  void setUp() throws Exception {
    registry = mock(AbstractSchemaRegistry.class, CALLS_REAL_METHODS);
    // The mock skips the constructor, so set the final metrics field the handler records into.
    Field metrics = AbstractSchemaRegistry.class.getDeclaredField("metricsContainer");
    metrics.setAccessible(true);
    metrics.set(registry, mock(MetricsContainer.class, RETURNS_DEEP_STUBS));
    useLimits(true, 10);
    doReturn(Collections.emptyList()).when(registry)
        .getAssociationsByResourceId(any(), any(), any(), any());
    doReturn(Collections.emptyList()).when(registry)
        .getAssociationsByResourceName(any(), any(), any(), any(), any());
  }

  private void useLimits(boolean enabled, int maxAssociations) throws Exception {
    Properties props = new Properties();
    props.put(SchemaRegistryConfig.KAFKASTORE_BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
    props.put(SchemaRegistryConfig.ASSOCIATION_BATCH_GET_LIMITS_ENABLED_CONFIG,
        Boolean.toString(enabled));
    props.put(SchemaRegistryConfig.MAX_ASSOCIATION_NUM_PER_GET_BATCH_CONFIG,
        Integer.toString(maxAssociations));
    doReturn(new SchemaRegistryConfig(props)).when(registry).config();
  }

  private static Association association(String subject, String type, String resourceId) {
    return new Association(subject, "guid-" + subject + "-" + resourceId, resourceId + "-name",
        "lkc-1", resourceId, "topic", type, null, false);
  }

  private static AssociationGetRequest byId(String resourceId) {
    return new AssociationGetRequest(resourceId, "topic", null, null);
  }

  private static AssociationBatchGetRequest get(AssociationGetRequest... queries) {
    return new AssociationBatchGetRequest(Arrays.asList(queries));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void eachEntryIsLookedUpOnce(boolean limitsEnabled) throws Exception {
    useLimits(limitsEnabled, 10);
    List<Association> t1 = List.of(association("orders-value", "value", "t1"));
    doReturn(t1).when(registry).getAssociationsByResourceId(eq("t1"), any(), any(), any());

    AssociationBatchResponse response =
        registry.batchGetAssociations(false, get(byId("t1"), byId("t2")));

    verify(registry, times(1)).getAssociationsByResourceId(eq("t1"), any(), any(), any());
    verify(registry, times(1)).getAssociationsByResourceId(eq("t2"), any(), any(), any());
    assertEquals(2, response.getResults().size());
    assertNull(response.getResults().get(0).getError());
    assertEquals(1, response.getResults().get(0).getResult().getAssociations().size());
    assertEquals("t1-name", response.getResults().get(0).getResult().getResourceName());
    assertNull(response.getResults().get(1).getError());
    assertEquals(0, response.getResults().get(1).getResult().getAssociations().size());
  }

  @Test
  void nullAndInvalidEntriesStillGetPerEntryErrors() throws Exception {
    List<Association> t1 = List.of(association("orders-value", "value", "t1"));
    doReturn(t1).when(registry).getAssociationsByResourceId(eq("t1"), any(), any(), any());

    AssociationBatchResponse response = registry.batchGetAssociations(false, get(
        null,
        new AssociationGetRequest("orders", null, "topic", null, null),
        byId("t1")));

    assertEquals(3, response.getResults().size());
    assertNotNull(response.getResults().get(0).getError());
    assertNotNull(response.getResults().get(1).getError());
    assertNull(response.getResults().get(2).getError());
    verify(registry, never()).getAssociationsByResourceName(any(), any(), any(), any(), any());
    verify(registry, times(1)).getAssociationsByResourceId(eq("t1"), any(), any(), any());
  }

  @Test
  void passingTheLimitStillFailsTheWholeBatchBeforeAnySchemaRead() throws Exception {
    useLimits(true, 1);
    List<Association> t1 = List.of(association("orders-value", "value", "t1"),
        association("orders-key", "key", "t1"));
    doReturn(t1).when(registry).getAssociationsByResourceId(eq("t1"), any(), any(), any());

    assertThrows(AssociationBatchLimitExceededException.class,
        () -> registry.batchGetAssociations(true, get(byId("t1"))));
    verify(registry, never()).getLatestVersion(anyString());
  }

  @Test
  void latestVersionIsReadOncePerSubjectPerBatch() throws Exception {
    Schema value = mock(Schema.class);
    Schema key = mock(Schema.class);
    doReturn(value).when(registry)
        .getLatestVersion(argThat(s -> s != null && s.endsWith("orders-value")));
    doReturn(key).when(registry)
        .getLatestVersion(argThat(s -> s != null && s.endsWith("orders-key")));
    List<Association> t1 = List.of(association("orders-value", "value", "t1"),
        association("orders-key", "key", "t1"));
    List<Association> t2 = List.of(association("orders-value", "value", "t2"));
    doReturn(t1).when(registry).getAssociationsByResourceId(eq("t1"), any(), any(), any());
    doReturn(t2).when(registry).getAssociationsByResourceId(eq("t2"), any(), any(), any());

    AssociationBatchResponse response =
        registry.batchGetAssociations(true, get(byId("t1"), byId("t2")));

    verify(registry, times(2)).getLatestVersion(anyString());
    List<AssociationInfo> first = response.getResults().get(0).getResult().getAssociations();
    List<AssociationInfo> second = response.getResults().get(1).getResult().getAssociations();
    assertEquals(2, first.size());
    assertEquals(1, second.size());
    for (AssociationInfo info : first) {
      assertSame("value".equals(info.getAssociationType()) ? value : key, info.getSchema());
    }
    assertSame(value, second.get(0).getSchema());
  }

  @Test
  void aSubjectWithNoLatestVersionIsReadOnce() throws Exception {
    doReturn(null).when(registry).getLatestVersion(anyString());
    doReturn(List.of(association("orders-value", "value", "t1")))
        .when(registry).getAssociationsByResourceId(eq("t1"), any(), any(), any());
    doReturn(List.of(association("orders-value", "value", "t2")))
        .when(registry).getAssociationsByResourceId(eq("t2"), any(), any(), any());

    AssociationBatchResponse response =
        registry.batchGetAssociations(true, get(byId("t1"), byId("t2")));

    verify(registry, times(1)).getLatestVersion(anyString());
    assertNull(response.getResults().get(0).getError());
    assertNull(response.getResults().get(0).getResult().getAssociations().get(0).getSchema());
  }
}
