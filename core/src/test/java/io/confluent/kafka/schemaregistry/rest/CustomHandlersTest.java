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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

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
        properties.get(CustomHandlers.KEY));

    CustomHandlers.remove(registry, first);
    assertEquals(List.of(second), CustomHandlers.get(registry));
  }

  @Test
  public void aRegistryWithNoPropertiesHasNoHandlers() {
    SchemaRegistry registry = mock(SchemaRegistry.class);
    assertTrue(CustomHandlers.get(registry).isEmpty());
  }
}
