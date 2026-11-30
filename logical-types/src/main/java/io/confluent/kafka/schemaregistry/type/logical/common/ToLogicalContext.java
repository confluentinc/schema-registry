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

package io.confluent.kafka.schemaregistry.type.logical.common;

import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaReference;
import io.confluent.kafka.schemaregistry.type.logical.Schema;

import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Mutable context for converting a format-specific schema to logical type {@link Schema}.
 * Wraps the input {@link ParsedSchema} and accumulates conversion-time state
 * (named types — both local and lazy-promoted externals — plus union branch
 * metadata and cycle tracking).
 *
 * <p><b>Named types vs externals.</b> {@link #putNamedType} populates the unified
 * map fed to {@link io.confluent.kafka.schemaregistry.type.logical.LogicalType#getNamedTypes}.
 * Entries that originated from an external schema are also marked via
 * {@link #addExternalType} so the resulting LT can distinguish them via
 * {@link io.confluent.kafka.schemaregistry.type.logical.LogicalType#getExternalTypes}.
 * Field handlers consult {@link #isExternalType} to decide whether a
 * NAMED_TYPE_REF body should be lazy-promoted as external (and re-emitted as
 * an import on write) or treated as locally defined.
 *
 * @param <T> the type used for cycle detection (e.g., org.apache.avro.Schema or String)
 */
public final class ToLogicalContext<T> extends CycleContext<T> {

  /**
   * Maximum type-nesting depth accepted when converting an external schema into
   * a logical type. Deeply nested (but non-cyclic) inputs would otherwise recurse
   * until the JVM stack overflows; the to-logical converters check this bound and
   * raise a ValidationException instead. Unlike CHECK-constraint parsing (an
   * iterative walk that can safely cap at a much higher depth), type conversion
   * is genuinely recursive and consumes several stack frames per nesting level,
   * so this cap sits well below the stack's frame budget to fire deterministically
   * before exhaustion. A StackOverflowError backstop at each converter entry
   * covers environments whose stack is smaller still.
   *
   * <p>The one nesting limit: the logical policy check applies it with named types inlined, and
   * provenance to a location's path. Each counts levels a little differently, so one may reject a
   * level or two sooner; none accepts what another rejects by more.
   */
  public static final int MAX_TYPE_DEPTH = 100;

  private final ParsedSchema parsedSchema;
  private final LogicalTypeVersion version;
  private Map<String, Object> unionMetadata;
  private final Map<String, Schema> namedTypes = new LinkedHashMap<>();
  private final Set<String> externalTypes = new LinkedHashSet<>();
  // typeName → original $ref URI for synthetic-wrapper externals (JSON only).
  // Populated by the JSON reader when it generates Ref<N>-style names for
  // non-canonical $refs; consumed by the JSON writer to emit a local
  // `#/$defs/<name>` passthrough whose body is the original URI.
  private final Map<String, String> externalImports = new LinkedHashMap<>();
  // Reverse map of externalImports: URI → already-assigned typeName. Used to
  // dedupe Ref<N> assignment so the same URI seen in multiple field positions
  // resolves to a single synthesized name.
  private final Map<String, String> assignedRefNameByUri = new LinkedHashMap<>();
  // The base its branches' generated type names derive from, by native union (Avro).
  private final Map<Object, String> unionNameBases = new IdentityHashMap<>();
  // Per-LT counter for Ref<N> synthesis. Bumps past names already in
  // namedTypes (populated by the active schema's $defs walk before the body
  // walk runs) so a synthesized name never silently shadows an authored one.
  private int nextRefIndex = 1;

  // Whether a type's native name is recorded unless this version's writer would derive that
  // very name. Unset, a name either version's writer derives is taken as derived.
  private boolean namesAsWritten;

  private boolean foreign;

  // Where each name is first read from and where the $refs of the schema itself are to, by
  // the names they are read by.
  private final Map<String, Set<String>> placesReferredTo = new LinkedHashMap<>();
  // The names the schema has for the documents it refers to, by what its loader calls them.
  private final Map<String, String> documentNames = new LinkedHashMap<>();
  // The keys a document referred to has under both $defs and definitions, by its name.
  private final Set<String> definedTwice = new LinkedHashSet<>();

  public ToLogicalContext(ParsedSchema parsedSchema) {
    this(parsedSchema, Map.of(), LogicalTypeVersion.V2);
  }

  public ToLogicalContext(
      ParsedSchema parsedSchema, Map<String, Object> unionMetadata) {
    this(parsedSchema, unionMetadata, LogicalTypeVersion.V2);
  }

  public ToLogicalContext(
      ParsedSchema parsedSchema, Map<String, Object> unionMetadata,
      LogicalTypeVersion version) {
    this.parsedSchema = parsedSchema;
    this.unionMetadata = unionMetadata != null ? unionMetadata : Map.of();
    this.version = version != null ? version : LogicalTypeVersion.V2;
    // Seed externals from the SR reference list. Each entry's `name` is the
    // import string used in the schema text — for proto enum-only files
    // (which have no top-level messages and so don't get walked by the
    // reader's pre-walk) this is the only signal that the named type is
    // external. Per-format readers add MORE FQNs via addExternalType during
    // their own pre-walks (e.g., the proto reader walks each external file's
    // FileDescriptor to register every message/enum FQN).
    if (parsedSchema != null && parsedSchema.references() != null) {
      for (SchemaReference ref : parsedSchema.references()) {
        externalTypes.add(ref.getName());
      }
    }
  }

  public void putUnionNameBase(Object union, String base) {
    unionNameBases.put(union, base);
  }

  public String getUnionNameBase(Object union) {
    return unionNameBases.get(union);
  }

  public ParsedSchema getParsedSchema() {
    return parsedSchema;
  }

  public LogicalTypeVersion getVersion() {
    return version;
  }

  public boolean namesAsWritten() {
    return namesAsWritten;
  }

  public void setNamesAsWritten(boolean namesAsWritten) {
    this.namesAsWritten = namesAsWritten;
  }

  public boolean isV1() {
    return version == LogicalTypeVersion.V1;
  }

  public List<SchemaReference> getReferences() {
    return parsedSchema != null && parsedSchema.references() != null
        ? parsedSchema.references() : List.of();
  }

  public Map<String, Object> getUnionMetadata() {
    return unionMetadata;
  }

  public void setUnionMetadata(Map<String, Object> unionMetadata) {
    this.unionMetadata = unionMetadata != null ? unionMetadata : Map.of();
  }

  public Map<String, Schema> getNamedTypes() {
    return namedTypes;
  }

  public void putNamedType(String name, Schema schema) {
    namedTypes.put(name, schema);
  }

  public boolean hasNamedType(String name) {
    return namedTypes.containsKey(name);
  }

  /**
   * Mark {@code name} as an externally-defined named type (its body originated
   * from a {@code resolvedReferences} entry rather than from the active
   * schema). Used both at pre-walk time (to flag what's external) and at
   * field-handler time (to propagate external status into the LT's
   * {@code externalTypes} set).
   */
  public void addExternalType(String name) {
    externalTypes.add(name);
  }

  /**
   * Records where a name is first read from, or where a {@code $ref} of the schema itself is
   * to, by the name it is read by. A name is one type: one of two places is two read as one.
   */
  public void addPlaceReferredTo(String name, String place) {
    placesReferredTo.computeIfAbsent(name, n -> new LinkedHashSet<>()).add(place);
  }

  public Map<String, Set<String>> getPlacesReferredTo() {
    return placesReferredTo;
  }

  /**
   * Records the name the schema has for a document it refers to, by what its loader calls
   * the document: under a root id that is the name resolved against the id.
   */
  public void putDocumentName(String document, String name) {
    documentNames.putIfAbsent(document, name);
  }

  /**
   * The name the schema has for a document, or the document as the loader calls it.
   */
  public String documentName(String document) {
    return documentNames.getOrDefault(document, document);
  }

  /**
   * Records a key a document referred to has under both {@code $defs} and
   * {@code definitions}: two definitions, where a key under either is else told as one.
   */
  public void addDefinedTwice(String document, String key) {
    definedTwice.add(document + "#" + key);
  }

  public boolean isDefinedTwice(String document, String key) {
    return definedTwice.contains(document + "#" + key);
  }

  /**
   * Where a name was first read from, or null for one not read yet.
   */
  public String firstPlaceOf(String name) {
    Set<String> places = placesReferredTo.get(name);
    return places == null || places.isEmpty() ? null : places.iterator().next();
  }

  /**
   * Whether {@code name} is one the schema has for a schema it refers to.
   */
  public boolean isReferenceName(String name) {
    return parsedSchema != null && parsedSchema.references() != null
        && parsedSchema.references().stream().anyMatch(ref -> ref.getName().equals(name));
  }

  public boolean isExternalType(String name) {
    return externalTypes.contains(name);
  }

  /**
   * Whether what is being converted is a part of a schema referred to, and not of the
   * schema itself: a name met there is that schema's, however it is referred to.
   */
  public boolean isForeign() {
    return foreign;
  }

  /**
   * Sets {@link #isForeign()}, and returns what it was.
   */
  public boolean setForeign(boolean foreign) {
    boolean was = this.foreign;
    this.foreign = foreign;
    return was;
  }

  public Set<String> getExternalTypes() {
    return externalTypes;
  }

  /**
   * Synthesize (or look up) a {@code Ref<N>} typeName for a non-canonical
   * {@code $ref} URI. Same URI returns the same name; new URIs get the next
   * available index that isn't already in {@code namedTypes}. The returned
   * name is automatically registered as external and bound to {@code uri} via
   * {@link #getExternalImports}.
   */
  public String synthesizeRefName(String uri) {
    String existing = assignedRefNameByUri.get(uri);
    if (existing != null) {
      return existing;
    }
    String name;
    do {
      name = "Ref" + nextRefIndex++;
    } while (namedTypes.containsKey(name));
    assignedRefNameByUri.put(uri, name);
    externalImports.put(name, uri);
    externalTypes.add(name);
    return name;
  }

  /**
   * Direct registration for synthetic externals discovered from the active
   * schema's $defs (entries carrying the {@code logical.ref} marker). Caller
   * has the typeName and URI already; we just record the binding and mark
   * the name as external.
   */
  public void registerSyntheticExternal(String name, String uri) {
    if (assignedRefNameByUri.putIfAbsent(uri, name) == null) {
      // Keep the synthesizer counter past any user-assigned Ref<N> name so
      // future synthesis doesn't collide with what we just registered.
      if (name.startsWith("Ref")) {
        try {
          int n = Integer.parseInt(name.substring(3));
          if (n >= nextRefIndex) {
            nextRefIndex = n + 1;
          }
        } catch (NumberFormatException ignored) {
          // not a Ref<N> — leave the counter alone
        }
      }
    }
    externalImports.put(name, uri);
    externalTypes.add(name);
  }

  public Map<String, String> getExternalImports() {
    return externalImports;
  }

  /**
   * Captures what a conversion attempt can change, named types and their placeholders included;
   * running the result undoes the attempt.
   */
  @Override
  public Runnable checkpoint() {
    final Runnable cycle = super.checkpoint();
    final Map<String, Schema> types = new LinkedHashMap<>(namedTypes);
    final Set<String> externals = new LinkedHashSet<>(externalTypes);
    final Map<String, String> imports = new LinkedHashMap<>(externalImports);
    final Map<String, String> assigned = new LinkedHashMap<>(assignedRefNameByUri);
    // And where each name was read from: a name the attempt made may be made again.
    final Map<String, Set<String>> places = new LinkedHashMap<>();
    placesReferredTo.forEach((name, at) -> places.put(name, new LinkedHashSet<>(at)));
    final int next = nextRefIndex;
    return () -> {
      cycle.run();
      namedTypes.clear();
      namedTypes.putAll(types);
      externalTypes.clear();
      externalTypes.addAll(externals);
      externalImports.clear();
      externalImports.putAll(imports);
      assignedRefNameByUri.clear();
      assignedRefNameByUri.putAll(assigned);
      placesReferredTo.clear();
      placesReferredTo.putAll(places);
      nextRefIndex = next;
    };
  }
}
