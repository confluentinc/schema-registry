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

import io.confluent.kafka.schemaregistry.storage.SchemaRegistry;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.eclipse.jetty.server.Handler;

/**
 * The Jetty handlers extensions add to the server's request chain. They are kept in a schema
 * registry's {@link SchemaRegistry#properties()}, so that any implementation of it carries them
 * and the registry itself needs no Jetty type. The server inserts them after its security
 * handler, in the order added.
 */
public final class CustomHandlers {

  /**
   * The key the handlers are kept under in {@link SchemaRegistry#properties()}.
   */
  public static final String KEY = "customHandlers";

  private CustomHandlers() {
  }

  /**
   * The handlers added to a schema registry, in the order added: the list itself, which a
   * handler may add to while a request is handled.
   */
  public static List<Handler.Singleton> get(SchemaRegistry schemaRegistry) {
    Map<String, Object> properties = schemaRegistry.properties();
    return properties == null ? Collections.emptyList() : of(properties);
  }

  /** Adds a handler to a schema registry's, after those added before it. */
  public static void add(SchemaRegistry schemaRegistry, Handler.Singleton handler) {
    of(schemaRegistry.properties()).add(handler);
  }

  /** Removes a handler from a schema registry's. */
  public static void remove(SchemaRegistry schemaRegistry, Handler.Singleton handler) {
    of(schemaRegistry.properties()).remove(handler);
  }

  @SuppressWarnings("unchecked")
  private static List<Handler.Singleton> of(Map<String, Object> properties) {
    return (List<Handler.Singleton>) properties.computeIfAbsent(
        KEY, key -> new CopyOnWriteArrayList<Handler.Singleton>());
  }
}
