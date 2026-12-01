/*
 * Copyright 2026 Confluent Inc.
 *
 * Licensed under the Confluent Community License (the "License"); you may not use
 * this file except in compliance with the License.  You may obtain a copy of the
 * License at
 *
 * http://www.confluent.io/confluent-community-license
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OF ANY KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations under the License.
 */

package io.confluent.kafka.schemaregistry.rest;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.confluent.kafka.schemaregistry.storage.AbstractSchemaRegistry;
import io.confluent.kafka.schemaregistry.storage.SchemaRegistry;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.eclipse.jetty.server.Handler;
import org.junit.jupiter.api.Test;

public class CustomHandlersTest {

  @Test
  public void handlersAreKeptInTheRegistrysPropertiesInTheOrderAdded() {
    Map<String, Object> properties = new ConcurrentHashMap<>();
    SchemaRegistry registry = mock(SchemaRegistry.class);
    when(registry.properties()).thenReturn(properties);
    Handler.Singleton first = new Handler.Wrapper();
    Handler.Singleton second = new Handler.Wrapper();

    assertTrue(CustomHandlers.get(registry).isEmpty());
    CustomHandlers.add(registry, first);
    CustomHandlers.add(registry, second);
    assertEquals(List.of(first, second), CustomHandlers.get(registry));
    assertSame(CustomHandlers.get(registry),
        properties.get(AbstractSchemaRegistry.CUSTOM_HANDLERS_KEY));

    CustomHandlers.remove(registry, first);
    assertEquals(List.of(second), CustomHandlers.get(registry));
  }

  @Test
  public void aRegistryWithNoPropertiesHasNoHandlers() {
    SchemaRegistry registry = mock(SchemaRegistry.class);
    assertTrue(CustomHandlers.get(registry).isEmpty());
  }

  // The deprecated methods and CustomHandlers share one list, whichever way a handler is added.
  @Test
  @SuppressWarnings("deprecation")
  public void theDeprecatedMethodsSeeTheSameHandlers() {
    AbstractSchemaRegistry registry = mock(AbstractSchemaRegistry.class, CALLS_REAL_METHODS);
    doReturn(new ConcurrentHashMap<String, Object>()).when(registry).properties();
    Handler.Singleton old = new Handler.Wrapper();
    Handler.Singleton added = new Handler.Wrapper();

    registry.addCustomHandler(old);
    CustomHandlers.add(registry, added);
    assertEquals(List.of(old, added), CustomHandlers.get(registry));
    assertSame(registry.getCustomHandler(), CustomHandlers.get(registry));

    registry.removeCustomHandler(added);
    CustomHandlers.remove(registry, old);
    assertTrue(registry.getCustomHandler().isEmpty());
  }
}
