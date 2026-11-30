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

package io.confluent.kafka.schemaregistry.type.logical.statements;

import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.client.SchemaMetadata;
import io.confluent.kafka.schemaregistry.client.rest.entities.Config;
import io.confluent.kafka.schemaregistry.type.logical.LogicalType;
import java.io.UncheckedIOException;
import java.util.List;

/**
 * What this package asks of a schema registry, so that a client of one and a registry's own code
 * can both answer. A subject is named as the registry names it, with its context if it has one.
 * A lookup that fails throws an unchecked exception of the implementation's.
 */
public interface TypeLookup {

  /** The latest live version of a subject, or null if it has none. */
  SchemaMetadata latest(String subject);

  /** A version of a subject, soft-deleted or not, or null if there is none. */
  SchemaMetadata version(String subject, int version);

  /**
   * A stored version's schema, parsed in its subject's context with its references and with
   * the version's metadata and rule set: what a schema's text does not hold is read from them,
   * as the names of an Avro root union's branches.
   */
  ParsedSchema parse(SchemaMetadata version);

  /** A subject's version numbers, the soft-deleted ones too if asked; none if it has none. */
  List<Integer> versions(String subject, boolean deleted);

  /**
   * The logical type of a stored version, as the registry gives it for {@code format=logical}.
   * A registry that could not be reached throws an {@link UncheckedIOException}: a referred
   * version that cannot be read as a type is left out of what a statement is judged by, and
   * one that could not be asked for fails the statement.
   */
  LogicalType logicalType(String subject, SchemaMetadata version);

  /** A subject's settings, with the registry's for those it doesn't set itself. */
  Config config(String subject);
}
