/*
 * Copyright 2020 Confluent Inc.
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

package io.confluent.kafka.schemaregistry.json.diff;

import io.confluent.kafka.schemaregistry.json.JsonSchemaCancellation;
import io.confluent.kafka.schemaregistry.json.diff.Difference.Type;
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.everit.json.schema.ArraySchema;
import org.everit.json.schema.CombinedSchema;
import org.everit.json.schema.ConstSchema;
import org.everit.json.schema.EmptySchema;
import org.everit.json.schema.EnumSchema;
import org.everit.json.schema.FalseSchema;
import org.everit.json.schema.NotSchema;
import org.everit.json.schema.NumberSchema;
import org.everit.json.schema.ObjectSchema;
import org.everit.json.schema.ReferenceSchema;
import org.everit.json.schema.Schema;
import org.everit.json.schema.StringSchema;

public class SchemaDiff {
  public static final Set<Difference.Type> COMPATIBLE_CHANGES_LENIENT;
  public static final Set<Difference.Type> COMPATIBLE_CHANGES_STRICT;

  private static final String CONNECT_TYPE_PROP = "connect.type";
  private static final String BYTES_VAL = "bytes";

  static {
    Set<Difference.Type> changes = new HashSet<>();

    changes.add(Type.ID_CHANGED);
    changes.add(Type.DESCRIPTION_CHANGED);
    changes.add(Type.TITLE_CHANGED);
    changes.add(Type.DEFAULT_CHANGED);
    changes.add(Type.SCHEMA_REMOVED);
    changes.add(Type.TYPE_EXTENDED);

    changes.add(Type.MAX_LENGTH_INCREASED);
    changes.add(Type.MAX_LENGTH_REMOVED);
    changes.add(Type.MIN_LENGTH_DECREASED);
    changes.add(Type.MIN_LENGTH_REMOVED);
    changes.add(Type.PATTERN_REMOVED);

    changes.add(Type.MAXIMUM_INCREASED);
    changes.add(Type.MAXIMUM_REMOVED);
    changes.add(Type.MINIMUM_DECREASED);
    changes.add(Type.MINIMUM_REMOVED);
    changes.add(Type.EXCLUSIVE_MAXIMUM_INCREASED);
    changes.add(Type.EXCLUSIVE_MAXIMUM_REMOVED);
    changes.add(Type.EXCLUSIVE_MINIMUM_DECREASED);
    changes.add(Type.EXCLUSIVE_MINIMUM_REMOVED);
    changes.add(Type.MULTIPLE_OF_REDUCED);
    changes.add(Type.MULTIPLE_OF_REMOVED);

    changes.add(Type.REQUIRED_ATTRIBUTE_WITH_DEFAULT_ADDED);
    changes.add(Type.REQUIRED_ATTRIBUTE_REMOVED);
    changes.add(Type.DEPENDENCY_ARRAY_NARROWED);
    changes.add(Type.DEPENDENCY_ARRAY_REMOVED);
    changes.add(Type.DEPENDENCY_SCHEMA_REMOVED);
    changes.add(Type.MAX_PROPERTIES_INCREASED);
    changes.add(Type.MAX_PROPERTIES_REMOVED);
    changes.add(Type.MIN_PROPERTIES_DECREASED);
    changes.add(Type.MIN_PROPERTIES_REMOVED);
    changes.add(Type.ADDITIONAL_PROPERTIES_ADDED);
    changes.add(Type.ADDITIONAL_PROPERTIES_EXTENDED);
    changes.add(Type.UNEVALUATED_PROPERTIES_ADDED);
    changes.add(Type.UNEVALUATED_PROPERTIES_EXTENDED);
    changes.add(Type.PROPERTY_WITH_EMPTY_SCHEMA_ADDED_TO_OPEN_CONTENT_MODEL);
    changes.add(Type.REQUIRED_PROPERTY_WITH_DEFAULT_ADDED_TO_UNOPEN_CONTENT_MODEL);
    changes.add(Type.OPTIONAL_PROPERTY_ADDED_TO_UNOPEN_CONTENT_MODEL);
    changes.add(Type.PROPERTY_WITH_FALSE_REMOVED_FROM_CLOSED_CONTENT_MODEL);
    changes.add(Type.PROPERTY_REMOVED_FROM_OPEN_CONTENT_MODEL);
    changes.add(Type.PROPERTY_ADDED_IS_COVERED_BY_PARTIALLY_OPEN_CONTENT_MODEL);
    changes.add(Type.PROPERTY_REMOVED_IS_COVERED_BY_PARTIALLY_OPEN_CONTENT_MODEL);

    changes.add(Type.MAX_ITEMS_INCREASED);
    changes.add(Type.MAX_ITEMS_REMOVED);
    changes.add(Type.MIN_ITEMS_DECREASED);
    changes.add(Type.MIN_ITEMS_REMOVED);
    changes.add(Type.MAX_CONTAINS_INCREASED);
    changes.add(Type.MAX_CONTAINS_REMOVED);
    changes.add(Type.MIN_CONTAINS_DECREASED);
    changes.add(Type.MIN_CONTAINS_REMOVED);
    changes.add(Type.UNIQUE_ITEMS_REMOVED);
    changes.add(Type.ADDITIONAL_ITEMS_ADDED);
    changes.add(Type.ADDITIONAL_ITEMS_EXTENDED);
    changes.add(Type.UNEVALUATED_ITEMS_ADDED);
    changes.add(Type.UNEVALUATED_ITEMS_EXTENDED);
    changes.add(Type.ITEM_WITH_EMPTY_SCHEMA_ADDED_TO_OPEN_CONTENT_MODEL);
    changes.add(Type.ITEM_ADDED_TO_CLOSED_CONTENT_MODEL);
    changes.add(Type.ITEM_WITH_FALSE_REMOVED_FROM_CLOSED_CONTENT_MODEL);
    changes.add(Type.ITEM_REMOVED_FROM_OPEN_CONTENT_MODEL);
    changes.add(Type.ITEM_ADDED_IS_COVERED_BY_PARTIALLY_OPEN_CONTENT_MODEL);
    changes.add(Type.ITEM_REMOVED_IS_COVERED_BY_PARTIALLY_OPEN_CONTENT_MODEL);

    changes.add(Type.ENUM_ARRAY_EXTENDED);

    changes.add(Type.COMBINED_TYPE_EXTENDED);
    changes.add(Type.PRODUCT_TYPE_NARROWED);
    changes.add(Type.SUM_TYPE_EXTENDED);
    changes.add(Type.NOT_TYPE_NARROWED);

    COMPATIBLE_CHANGES_STRICT = Collections.unmodifiableSet(new HashSet<>(changes));

    changes.add(Type.ADDITIONAL_PROPERTIES_NARROWED);
    changes.add(Type.ADDITIONAL_PROPERTIES_REMOVED);
    changes.add(Type.UNEVALUATED_PROPERTIES_NARROWED);
    changes.add(Type.UNEVALUATED_PROPERTIES_REMOVED);
    changes.add(Type.REQUIRED_PROPERTY_WITH_DEFAULT_ADDED_TO_OPEN_CONTENT_MODEL);
    changes.add(Type.OPTIONAL_PROPERTY_ADDED_TO_OPEN_CONTENT_MODEL);
    changes.add(Type.PROPERTY_REMOVED_FROM_OPEN_CONTENT_MODEL);
    changes.add(Type.PROPERTY_REMOVED_FROM_CLOSED_CONTENT_MODEL);
    changes.add(Type.PROPERTY_ADDED_NOT_COVERED_BY_PARTIALLY_OPEN_CONTENT_MODEL);
    changes.add(Type.PROPERTY_REMOVED_NOT_COVERED_BY_PARTIALLY_OPEN_CONTENT_MODEL);

    COMPATIBLE_CHANGES_LENIENT = Collections.unmodifiableSet(new HashSet<>(changes));
  }

  public static List<Difference> compare(
      Set<Difference.Type> compatibleChanges, final Schema original, final Schema update) {
    // Cross-branch memoization optimistically truncates recursive cycles as compatible. A pair can
    // therefore be cached compatible under an assumption about an in-progress ancestor that later
    // proves incompatible, and reusing that cached result in a sibling branch could mask a real
    // incompatibility. To remain sound we iterate to a fixpoint: each pass feeds back the pairs
    // found incompatible so that, when a cycle re-enters one of them, its real differences are
    // propagated instead of an optimistic "compatible". The incompatible set grows monotonically
    // and is bounded by the number of distinct schema pairs, so this converges; a pass that never
    // truncated a cycle optimistically is already exact and ends the loop immediately (the common,
    // non-recursive case costs a single pass).
    Map<Context.SchemaPair, List<Difference>> incompatibleSeed = Collections.emptyMap();
    while (true) {
      final Context ctx = new Context(compatibleChanges, incompatibleSeed);
      compare(ctx, original, update);
      Map<Context.SchemaPair, List<Difference>> incompatible = ctx.collectIncompatiblePairs();
      if (!ctx.usedOptimisticTruncation()
          || incompatible.keySet().equals(incompatibleSeed.keySet())) {
        return ctx.getDifferences();
      }
      incompatibleSeed = incompatible;
    }
  }

  public static List<Difference> compare(final Schema original, final Schema update) {
    return compare(COMPATIBLE_CHANGES_STRICT, original, update);
  }

  @SuppressWarnings("ConstantConditions")
  static void compare(final Context ctx, Schema original, Schema update) {
    // Cooperative cancellation: this method is the recursion hub for the (potentially
    // exponential) compatibility diff over oneOf/anyOf/$ref schemas — every per-type diff
    // recurses back through here. If the worker thread has been interrupted (e.g. by the
    // rest-utils request timeout with interrupt enabled), abort the whole computation so the
    // thread can be reclaimed instead of burning CPU to completion.
    JsonSchemaCancellation.throwIfInterrupted();
    if (original == null && update == null) {
      return;
    } else if (original == null) {
      ctx.addDifference(Type.SCHEMA_ADDED);
      return;
    } else if (update == null) {
      ctx.addDifference(Type.SCHEMA_REMOVED);
      return;
    }

    final Schema normalizedOriginal = normalizeSchema(original);
    final Schema normalizedUpdate = normalizeSchema(update);

    // Compare the pair through the memoization layer to bound recursion over schemas where many
    // definitions refer to one another, then rebase the (pair-relative) result onto the current
    // path. The memo also breaks cycles: a pair already on the stack is treated as compatible.
    List<Difference> diffs = ctx.compareMemoized(normalizedOriginal, normalizedUpdate,
        subctx -> compareTypes(subctx, normalizedOriginal, normalizedUpdate));
    ctx.addDifferencesRebased(diffs);
  }

  private static void compareTypes(final Context ctx, final Schema original, final Schema update) {
    if (!(original instanceof CombinedSchema) && update instanceof CombinedSchema) {
      CombinedSchema combinedSchema = (CombinedSchema) update;
      // Special case of singleton unions
      if (combinedSchema.getSubschemas().size() == 1) {
        final Context subctx = ctx.getSubcontext();
        compare(subctx, original, combinedSchema.getSubschemas().iterator().next());
        if (subctx.isCompatible()) {
          ctx.addDifferences(subctx.getDifferences());
          return;
        }
      } else if (combinedSchema.getCriterion() == CombinedSchema.ANY_CRITERION
          || combinedSchema.getCriterion() == CombinedSchema.ONE_CRITERION) {
        for (Schema subschema : combinedSchema.getSubschemas()) {
          final Context subctx = ctx.getSubcontext();
          compare(subctx, original, subschema);
          if (subctx.isCompatible()) {
            ctx.addDifferences(subctx.getDifferences());
            ctx.addDifference(Type.SUM_TYPE_EXTENDED);
            return;
          }
        }
      }
    } else if (original instanceof CombinedSchema && !(update instanceof CombinedSchema)) {
      // Special case of singleton unions
      CombinedSchema combinedSchema = (CombinedSchema) original;
      if (combinedSchema.getSubschemas().size() == 1) {
        final Context subctx = ctx.getSubcontext();
        compare(subctx, combinedSchema.getSubschemas().iterator().next(), update);
        if (subctx.isCompatible()) {
          ctx.addDifferences(subctx.getDifferences());
          return;
        }
      } else if (combinedSchema.getCriterion() == CombinedSchema.ALL_CRITERION) {
        for (Schema subschema : combinedSchema.getSubschemas()) {
          final Context subctx = ctx.getSubcontext();
          compare(subctx, subschema, update);
          if (subctx.isCompatible()) {
            ctx.addDifferences(subctx.getDifferences());
            ctx.addDifference(Type.PRODUCT_TYPE_NARROWED);
            return;
          }
        }
      }
    }

    // A const is an enum of one value, so the two are compared as one type.
    boolean constAndEnum = EnumSchemaDiff.isConstOrEnum(original)
        && EnumSchemaDiff.isConstOrEnum(update);
    if (!schemaTypesEqual(original, update) && !constAndEnum) {
      // TrueSchema extends EmptySchema
      if (original instanceof FalseSchema || update instanceof EmptySchema) {
        return;
      }

      Object originalConnectType = original.getUnprocessedProperties().get(CONNECT_TYPE_PROP);
      Object updateConnectType = update.getUnprocessedProperties().get(CONNECT_TYPE_PROP);
      if (BYTES_VAL.equals(originalConnectType) && BYTES_VAL.equals(updateConnectType)) {
        // Allow two types with connect.type of bytes to be considered equivalent.
        // This is to allow a fix for decimal conversions in the JSON converter to
        // be considered backwards compatible.
        return;
      }

      ctx.addDifference(Type.TYPE_CHANGED);
      return;
    }

    if (!Objects.equals(original.getId(), update.getId())) {
      ctx.addDifference(Type.ID_CHANGED);
    }
    if (!Objects.equals(original.getTitle(), update.getTitle())) {
      ctx.addDifference(Type.TITLE_CHANGED);
    }
    if (!Objects.equals(original.getDescription(), update.getDescription())) {
      ctx.addDifference(Type.DESCRIPTION_CHANGED);
    }
    if (!Objects.equals(original.getDefaultValue(), update.getDefaultValue())) {
      ctx.addDifference(Type.DEFAULT_CHANGED);
    }

    if (original instanceof StringSchema) {
      StringSchemaDiff.compare(ctx, (StringSchema) original, (StringSchema) update);
    } else if (original instanceof NumberSchema) {
      NumberSchemaDiff.compare(ctx, (NumberSchema) original, (NumberSchema) update);
    } else if (original instanceof ConstSchema && update instanceof ConstSchema) {
      ConstSchemaDiff.compare(ctx, (ConstSchema) original, (ConstSchema) update);
    } else if (original instanceof EnumSchema && update instanceof EnumSchema) {
      EnumSchemaDiff.compare(ctx, (EnumSchema) original, (EnumSchema) update);
    } else if (EnumSchemaDiff.isConstOrEnum(original)) {
      EnumSchemaDiff.compareConstAndEnum(ctx, original, update);
    } else if (original instanceof CombinedSchema) {
      CombinedSchemaDiff.compare(ctx, (CombinedSchema) original, (CombinedSchema) update);
    } else if (original instanceof NotSchema) {
      NotSchemaDiff.compare(ctx, (NotSchema) original, (NotSchema) update);
    } else if (original instanceof ObjectSchema) {
      ObjectSchemaDiff.compare(ctx, (ObjectSchema) original, (ObjectSchema) update);
    } else if (original instanceof ArraySchema) {
      ArraySchemaDiff.compare(ctx, (ArraySchema) original, (ArraySchema) update);
    }
  }

  // Follows a chain of references (a definition that is itself only a $ref) to its end, so both
  // sides are compared by what they refer to rather than by how many hops it takes to get there.
  private static Schema normalizeSchema(final Schema schema) {
    Schema current = schema;
    Set<Schema> seen = null;
    while (current instanceof ReferenceSchema) {
      ReferenceSchema referenceSchema = (ReferenceSchema) current;
      if (seen == null) {
        seen = Collections.newSetFromMap(new IdentityHashMap<>());
      }
      if (!seen.add(referenceSchema)) {
        throw new InvalidReferenceException(
            "Cyclic $ref '" + referenceSchema.getReferenceValue() + "'");
      }
      Schema referredSchema = referenceSchema.getReferredSchema();
      if (referredSchema == null) {
        throw new InvalidReferenceException(
            "Unresolved $ref '" + referenceSchema.getReferenceValue() + "'");
      }
      current = referredSchema;
    }
    return current;
  }

  public static boolean schemaTypesEqual(final Schema schema1, final Schema schema2) {
    return (schema1.getClass().equals(schema2.getClass()))
        // to handle CombinedSchema and CombinedSchemaExt comparisons
        || (schema1 instanceof CombinedSchema && schema2 instanceof CombinedSchema);
  }
}
