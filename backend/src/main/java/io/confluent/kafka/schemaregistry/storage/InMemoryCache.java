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

package io.confluent.kafka.schemaregistry.storage;

import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.rest.entities.Config;
import io.confluent.kafka.schemaregistry.client.rest.entities.ContextId;
import io.confluent.kafka.schemaregistry.client.rest.entities.Schema;
import io.confluent.kafka.schemaregistry.storage.exceptions.StoreException;
import io.confluent.kafka.schemaregistry.storage.exceptions.StoreInitializationException;

import io.confluent.kafka.schemaregistry.storage.serialization.Serializer;
import io.confluent.kafka.schemaregistry.utils.QualifiedSubject;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentNavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.function.BiPredicate;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static io.confluent.kafka.schemaregistry.storage.SchemaRegistry.MAX_VERSION;
import static io.confluent.kafka.schemaregistry.storage.SchemaRegistry.MIN_VERSION;
import static io.confluent.kafka.schemaregistry.utils.QualifiedSubject.CONTEXT_DELIMITER;
import static io.confluent.kafka.schemaregistry.utils.QualifiedSubject.DEFAULT_CONTEXT;
import static io.confluent.kafka.schemaregistry.utils.QualifiedSubject.GLOBAL_CONTEXT_NAME;
import static io.confluent.kafka.schemaregistry.utils.QualifiedSubject.WILDCARD;


/**
 * In-memory store based on maps
 */
public class InMemoryCache<K, V> implements LookupCache<K, V> {
  private final ConcurrentNavigableMap<K, V> store;
  // Every version of each subject carrying a schema ID, by tenant, context and ID: a version
  // going leaves the others, such as a soft-deleted one kept on re-registration, to resolve it.
  private final Map<String, Map<String, Map<Integer, Map<String, NavigableSet<Integer>>>>>
      guidToSubjectVersions;
  private final Map<String, Map<String, Map<MD5, Integer>>> hashToGuid;
  private final Map<String, Map<String, Map<SchemaKey, Set<ContextId>>>> referencedBy;

  private final Map<String, Map<String, AssociationValue>> associationsByGuid;
  private final Map<String, Map<String, Set<AssociationValue>>> associationsBySubject;
  private final Map<String, Map<String, Set<AssociationValue>>> associationsByResourceId;

  public InMemoryCache(Serializer<K, V> serializer) {
    this.store = new ConcurrentSkipListMap<>(new SubjectKeyComparator<>(this));
    this.guidToSubjectVersions = new ConcurrentHashMap<>();
    this.hashToGuid = new ConcurrentHashMap<>();
    this.referencedBy = new ConcurrentHashMap<>();
    this.associationsByGuid = new ConcurrentHashMap<>();
    this.associationsBySubject = new ConcurrentHashMap<>();
    this.associationsByResourceId = new ConcurrentHashMap<>();
  }

  @Override
  public void init() throws StoreInitializationException {
    // do nothing
  }

  @Override
  public V get(K key) throws StoreException {
    return store.get(key);
  }

  @Override
  public V put(K key, V value) throws StoreException {
    return store.put(key, value);
  }

  @Override
  public CloseableIterator<V> getAll(K key1, K key2) throws StoreException {
    ConcurrentNavigableMap<K, V> subMap = (key1 == null && key2 == null)
                                          ? store
                                          : store.subMap(key1, key2);
    return new DelegatingIterator<>(subMap.values().iterator());
  }

  @Override
  public void putAll(Map<K, V> entries) throws StoreException {
    store.putAll(entries);
  }

  @Override
  public V delete(K key) throws StoreException {
    return store.remove(key);
  }

  @Override
  public CloseableIterator<K> getAllKeys() throws StoreException {
    return new DelegatingIterator<>(store.keySet().iterator());
  }

  @Override
  public void flush() throws StoreException {
  }

  @Override
  public void close() throws StoreException {
    store.clear();
  }

  @Override
  public SchemaIdAndSubjects schemaIdAndSubjects(Schema schema) throws StoreException {
    String ctx = QualifiedSubject.contextFor(tenant(), schema.getSubject());
    MD5 md5 = MD5.ofSchema(schema);
    Map<String, Map<MD5, Integer>> ctxHashes =
        hashToGuid.getOrDefault(tenant(), Collections.emptyMap());
    Map<MD5, Integer> hashes = ctxHashes.getOrDefault(ctx, Collections.emptyMap());
    Integer id = hashes.get(md5);
    if (id == null) {
      return null;
    }
    Map<String, Integer> latest = new HashMap<>();
    subjectVersionsOf(ctx, id).forEach((subject, versions) -> {
      Integer version = latest(versions);
      if (version != null) {
        latest.put(subject, version);
      }
    });
    return latest.isEmpty() ? null : new SchemaIdAndSubjects(id, latest);
  }

  @Override
  public boolean containsSchema(Schema schema) throws StoreException {
    return schemaIdAndSubjects(schema) != null;
  }

  @Override
  public Set<ContextId> referencesSchema(SchemaKey schema) throws StoreException {
    String ctx = QualifiedSubject.contextFor(tenant(), schema.getSubject());
    Map<String, Map<SchemaKey, Set<ContextId>>> ctxRefBy =
        referencedBy.getOrDefault(tenant(), Collections.emptyMap());
    Map<SchemaKey, Set<ContextId>> refBy = ctxRefBy.getOrDefault(ctx, Collections.emptyMap());
    return refBy.getOrDefault(schema, Collections.emptySet());
  }

  @Override
  public SchemaKey schemaKeyById(Integer id, String subject) throws StoreException {
    QualifiedSubject qs = QualifiedSubject.create(tenant(), subject);
    String ctx = qs != null ? qs.getContext() : DEFAULT_CONTEXT;
    Map<String, NavigableSet<Integer>> subjectVersions = subjectVersionsOf(ctx, id);
    if (qs == null || qs.getSubject().isEmpty()) {
      for (Map.Entry<String, NavigableSet<Integer>> entry : subjectVersions.entrySet()) {
        Integer version = latest(entry.getValue());
        if (version != null) {
          return new SchemaKey(entry.getKey(), version);
        }
      }
      return null;
    } else {
      Integer version =
          latest(subjectVersions.getOrDefault(subject, Collections.emptyNavigableSet()));
      return version != null ? new SchemaKey(subject, version) : null;
    }
  }

  @Override
  public Map<String, ? extends Set<Integer>> subjectVersionsById(int id, String subject) {
    String ctx = QualifiedSubject.contextFor(tenant(), subject);
    return Collections.unmodifiableMap(subjectVersionsOf(ctx, id));
  }

  @Override
  public Integer idByGuid(String guid, String context) throws StoreException {
    MD5 md5;
    try {
      md5 = MD5.fromString(guid);
    } catch (IllegalArgumentException e) {
      return null;
    }
    QualifiedSubject qs = QualifiedSubject.create(tenant(), context);
    String ctx = qs != null ? qs.getContext() : DEFAULT_CONTEXT;
    Map<String, Map<MD5, Integer>> ctxIds =
        hashToGuid.getOrDefault(tenant(), Collections.emptyMap());
    Map<MD5, Integer> ids = ctxIds.getOrDefault(ctx, Collections.emptyMap());
    return ids.get(md5);
  }

  @Override
  public void schemaDeleted(
      SchemaKey schemaKey, SchemaValue schemaValue, SchemaValue oldSchemaValue) {
    unindexReplacedId(schemaKey, schemaValue, oldSchemaValue);
    addSubjectVersion(schemaKey, schemaValue.getId());
    // We ensure the schema is registered by its hash; this is necessary in case of a
    // compaction when the previous non-deleted schemaValue will not get registered
    addToSchemaHashToGuid(schemaKey, schemaValue);
  }

  @Override
  public void schemaTombstoned(SchemaKey schemaKey, SchemaValue schemaValue) {
    if (schemaValue == null) {
      return;
    }
    String ctx = QualifiedSubject.contextFor(tenant(), schemaKey.getSubject());
    removeSubjectVersion(schemaKey, schemaValue.getId());
    // Another version with this ID has the same content, references included, so it still refers
    // to them: only the last one removes its ID from the references.
    if (!subjectVersionsOf(ctx, schemaValue.getId()).isEmpty()) {
      return;
    }
    for (SchemaReference ref : schemaValue.getReferences()) {
      QualifiedSubject refSubject = QualifiedSubject.qualifySubjectWithParent(
          tenant(), schemaKey.getSubject(), ref.getSubject());
      SchemaKey refKey = new SchemaKey(refSubject.toQualifiedSubject(), ref.getVersion());
      Map<String, Map<SchemaKey, Set<ContextId>>> ctxRefBy =
          referencedBy.getOrDefault(tenant(), Collections.emptyMap());
      Map<SchemaKey, Set<ContextId>> refBy =
          ctxRefBy.getOrDefault(refSubject.getContext(), Collections.emptyMap());
      if (refBy != null) {
        Set<ContextId> ids = refBy.get(refKey);
        if (ids != null) {
          ids.remove(new ContextId(ctx, schemaValue.getId()));
          if (ids.isEmpty()) {
            refBy.remove(refKey);
          }
        }
      }
    }
  }

  @Override
  public void schemaRegistered(
      SchemaKey schemaKey, SchemaValue schemaValue, SchemaValue oldSchemaValue) {
    String ctx = QualifiedSubject.contextFor(tenant(), schemaKey.getSubject());
    unindexReplacedId(schemaKey, schemaValue, oldSchemaValue);
    addSubjectVersion(schemaKey, schemaValue.getId());
    addToSchemaHashToGuid(schemaKey, schemaValue);
    for (SchemaReference ref : schemaValue.getReferences()) {
      QualifiedSubject refSubject = QualifiedSubject.qualifySubjectWithParent(
          tenant(), schemaKey.getSubject(), ref.getSubject());
      SchemaKey refKey = new SchemaKey(refSubject.toQualifiedSubject(), ref.getVersion());
      Map<String, Map<SchemaKey, Set<ContextId>>> ctxRefBy =
          referencedBy.computeIfAbsent(tenant(), k -> new ConcurrentHashMap<>());
      Map<SchemaKey, Set<ContextId>> refBy =
          ctxRefBy.computeIfAbsent(refSubject.getContext(), k -> new ConcurrentHashMap<>());
      Set<ContextId> ids = refBy.computeIfAbsent(
              refKey, k -> Collections.newSetFromMap(new ConcurrentHashMap<>()));
      ids.add(new ContextId(ctx, schemaValue.getId()));
    }
  }

  // An IMPORT overwrite can give this version a different ID, seen as a registration or, when
  // compaction removed the overwrite before a lagging reader saw it, a soft delete.
  private void unindexReplacedId(SchemaKey schemaKey, SchemaValue schemaValue,
      SchemaValue oldSchemaValue) {
    if (oldSchemaValue != null && !oldSchemaValue.getId().equals(schemaValue.getId())) {
      removeSubjectVersion(schemaKey, oldSchemaValue.getId());
    }
  }

  // The versions of each subject carrying schema ID id in context ctx; empty when there are none.
  private Map<String, NavigableSet<Integer>> subjectVersionsOf(String ctx, int id) {
    return guidToSubjectVersions.getOrDefault(tenant(), Collections.emptyMap())
        .getOrDefault(ctx, Collections.emptyMap())
        .getOrDefault(id, Collections.emptyMap());
  }

  private void addSubjectVersion(SchemaKey schemaKey, int id) {
    String ctx = QualifiedSubject.contextFor(tenant(), schemaKey.getSubject());
    guidToSubjectVersions.computeIfAbsent(tenant(), k -> new ConcurrentHashMap<>())
        .computeIfAbsent(ctx, k -> new ConcurrentHashMap<>())
        .compute(id, (k, subjectVersions) -> {
          // Add inside compute so it serializes with removeSubjectVersion unlinking the id entry
          Map<String, NavigableSet<Integer>> updated =
              subjectVersions != null ? subjectVersions : new ConcurrentHashMap<>();
          updated.computeIfAbsent(schemaKey.getSubject(), s -> new ConcurrentSkipListSet<>())
              .add(schemaKey.getVersion());
          return updated;
        });
  }

  private void removeSubjectVersion(SchemaKey schemaKey, int id) {
    String ctx = QualifiedSubject.contextFor(tenant(), schemaKey.getSubject());
    Map<String, Map<Integer, Map<String, NavigableSet<Integer>>>> ctxGuids =
        guidToSubjectVersions.get(tenant());
    Map<Integer, Map<String, NavigableSet<Integer>>> guids =
        ctxGuids != null ? ctxGuids.get(ctx) : null;
    if (guids == null) {
      return;
    }
    guids.computeIfPresent(id, (k, subjectVersions) -> {
      subjectVersions.computeIfPresent(schemaKey.getSubject(), (s, versions) -> {
        versions.remove(schemaKey.getVersion());
        return versions.isEmpty() ? null : versions;
      });
      return subjectVersions.isEmpty() ? null : subjectVersions;
    });
  }

  // The highest of versions, or null when there are none.
  private static Integer latest(NavigableSet<Integer> versions) {
    Iterator<Integer> it = versions.descendingIterator();
    return it.hasNext() ? it.next() : null;
  }

  private void addToSchemaHashToGuid(SchemaKey schemaKey, SchemaValue schemaValue) {
    String ctx = QualifiedSubject.contextFor(tenant(), schemaKey.getSubject());
    MD5 md5 = MD5.ofSchema(schemaValue);
    Map<String, Map<MD5, Integer>> ctxHashes =
        hashToGuid.computeIfAbsent(tenant(), k -> new ConcurrentHashMap<>());
    Map<MD5, Integer> hashes = ctxHashes.computeIfAbsent(ctx, k -> new ConcurrentHashMap<>());
    hashes.put(md5, schemaValue.getId());
  }

  @Override
  public AssociationValue associationByGuid(String guid)
      throws StoreException {
    Map<String, AssociationValue> tenantAssociations =
        associationsByGuid.getOrDefault(tenant(), Collections.emptyMap());
    return tenantAssociations.get(guid);
  }

  @Override
  public CloseableIterator<AssociationValue> associationsBySubject(String subject)
      throws StoreException {
    Map<String, Set<AssociationValue>> tenantAssociations =
        associationsBySubject.getOrDefault(tenant(), Collections.emptyMap());
    Set<AssociationValue> associations =
        tenantAssociations.getOrDefault(subject, Collections.emptySet());
    return new DelegatingIterator<>(associations.iterator());
  }

  @Override
  public CloseableIterator<AssociationValue> associationsByResourceId(String resourceId)
      throws StoreException {
    Map<String, Set<AssociationValue>> tenantAssociations =
        associationsByResourceId.getOrDefault(tenant(), Collections.emptyMap());
    Set<AssociationValue> associations =
        tenantAssociations.getOrDefault(resourceId, Collections.emptySet());
    return new DelegatingIterator<>(associations.iterator());
  }

  @Override
  public void associationRegistered(
      AssociationKey key, AssociationValue value, AssociationValue oldValue) {
    Map<String, AssociationValue> tenantAssociationsByGuid =
        associationsByGuid.computeIfAbsent(key.getTenant(), k -> new ConcurrentHashMap<>());
    tenantAssociationsByGuid.put(value.getGuid(), value);
    Map<String, Set<AssociationValue>> tenantAssociationsBySubject =
        associationsBySubject.computeIfAbsent(
            key.getTenant(), k -> new ConcurrentHashMap<>());
    tenantAssociationsBySubject.computeIfAbsent(
        key.getSubject(), k -> ConcurrentHashMap.newKeySet());
    tenantAssociationsBySubject.get(key.getSubject()).add(value);
    Map<String, Set<AssociationValue>> tenantAssociationsByResourceId =
        associationsByResourceId.computeIfAbsent(
            key.getTenant(), k -> new ConcurrentHashMap<>());
    tenantAssociationsByResourceId.computeIfAbsent(
        value.getResourceId(), k -> ConcurrentHashMap.newKeySet());
    tenantAssociationsByResourceId.get(value.getResourceId()).add(value);

    if (oldValue != null && !oldValue.equals(value)) {
      // Remove old association if it exists
      associationTombstoned(key, oldValue);
    }
  }

  @Override
  public void associationTombstoned(AssociationKey key, AssociationValue value) {
    if (value == null) {
      return;
    }
    Map<String, AssociationValue> tenantAssociationsByGuid =
        associationsByGuid.getOrDefault(key.getTenant(), Collections.emptyMap());
    tenantAssociationsByGuid.remove(value.getGuid());
    Map<String, Set<AssociationValue>> tenantAssociationsBySubject =
        associationsBySubject.getOrDefault(key.getTenant(), Collections.emptyMap());
    tenantAssociationsBySubject.get(key.getSubject()).remove(value);
    Map<String, Set<AssociationValue>> tenantAssociationsByResourceId =
        associationsByResourceId.getOrDefault(key.getTenant(), Collections.emptyMap());
    tenantAssociationsByResourceId.get(value.getResourceId()).remove(value);
    if (tenantAssociationsBySubject.get(key.getSubject()).isEmpty()) {
      tenantAssociationsBySubject.remove(key.getSubject());
    }
    if (tenantAssociationsByResourceId.get(value.getResourceId()).isEmpty()) {
      tenantAssociationsByResourceId.remove(value.getResourceId());
    }
  }

  @Override
  @SuppressWarnings("unchecked")
  public Config config(String subject,
                       boolean returnTopLevelIfNotFound,
                       Config defaultForTopLevel
  ) throws StoreException {
    ConfigKey subjectConfigKey = new ConfigKey(subject);
    ConfigValue configValue = (ConfigValue) get((K) subjectConfigKey);
    if (configValue != null) {
      return populateCompatibilityLevel(configValue.toConfigEntity(), defaultForTopLevel);
    }
    QualifiedSubject qs = QualifiedSubject.create(tenant(), subject);
    if (!returnTopLevelIfNotFound) {
      return subject == null || qs.getContext().equals(GLOBAL_CONTEXT_NAME)
          ? defaultForTopLevel
          : null;
    }
    if (qs != null && !DEFAULT_CONTEXT.equals(qs.getContext())) {
      configValue = (ConfigValue) get((K) new ConfigKey(qs.toQualifiedContext()));
    } else {
      configValue = (ConfigValue) get((K) new ConfigKey(null));
    }
    if (configValue != null) {
      return populateCompatibilityLevel(configValue.toConfigEntity(), defaultForTopLevel);
    }
    qs = QualifiedSubject.createFromUnqualified(tenant(),
        CONTEXT_DELIMITER + GLOBAL_CONTEXT_NAME + CONTEXT_DELIMITER);
    configValue = (ConfigValue) get((K) new ConfigKey(qs.toQualifiedContext()));
    if (configValue != null) {
      return populateCompatibilityLevel(configValue.toConfigEntity(), defaultForTopLevel);
    }
    return defaultForTopLevel;
  }

  private Config populateCompatibilityLevel(Config config, Config defaultConfig) {
    if (config != null && config.getCompatibilityLevel() == null && defaultConfig != null) {
      config.setCompatibilityLevel(defaultConfig.getCompatibilityLevel());
    }
    return config;
  }

  @Override
  @SuppressWarnings("unchecked")
  public Mode mode(String subject,
                   boolean returnTopLevelIfNotFound,
                   Mode defaultForTopLevel
  ) throws StoreException {
    ModeKey modeKey = new ModeKey(subject);
    ModeValue modeValue = (ModeValue) get((K) modeKey);
    if (modeValue != null) {
      return modeValue.getMode();
    }
    QualifiedSubject qs = QualifiedSubject.create(tenant(), subject);
    if (!returnTopLevelIfNotFound) {
      return subject == null || qs.getContext().equals(GLOBAL_CONTEXT_NAME)
          ? defaultForTopLevel
          : null;
    }
    if (qs != null && !DEFAULT_CONTEXT.equals(qs.getContext())) {
      modeValue = (ModeValue) get((K) new ModeKey(qs.toQualifiedContext()));
    } else {
      modeValue = (ModeValue) get((K) new ModeKey(null));
    }
    if (modeValue != null) {
      return modeValue.getMode();
    }
    qs = QualifiedSubject.createFromUnqualified(tenant(),
        CONTEXT_DELIMITER + GLOBAL_CONTEXT_NAME + CONTEXT_DELIMITER);
    modeValue = (ModeValue) get((K) new ModeKey(qs.toQualifiedContext()));
    if (modeValue != null) {
      return modeValue.getMode();
    }
    return defaultForTopLevel;
  }

  @Override
  public Set<String> subjects(String subject, boolean lookupDeletedSubjects) throws StoreException {
    return subjects(matchingSubjectPredicate(subject), lookupDeletedSubjects);
  }

  private Set<String> subjects(Predicate<String> match, boolean lookupDeletedSubjects) {
    return store.entrySet().stream()
        .flatMap(e -> {
          K k = e.getKey();
          V v = e.getValue();
          if (k instanceof SchemaKey) {
            SchemaKey key = (SchemaKey) k;
            SchemaValue value = (SchemaValue) v;
            if (value != null && (!value.isDeleted() || lookupDeletedSubjects)) {
              return match.test(key.getSubject()) ? Stream.of(key.getSubject()) : Stream.empty();
            }
          }
          return Stream.empty();
        })
        .collect(Collectors.toCollection(LinkedHashSet::new));
  }

  @Override
  public boolean hasSubjects(String subject, boolean lookupDeletedSubjects) throws StoreException {
    // A context or a wildcard, which a subclass's predicate may treat as a prefix, is scanned
    if (subject != null && !subject.contains(WILDCARD)
        && !QualifiedSubject.isContext(tenant(), subject)) {
      return hasVersions(subject, lookupDeletedSubjects);
    }
    return hasSubjects(matchingSubjectPredicate(subject), lookupDeletedSubjects);
  }

  private boolean hasSubjects(Predicate<String> match, boolean lookupDeletedSubjects) {
    return store.entrySet().stream()
        .anyMatch(e -> {
          K k = e.getKey();
          V v = e.getValue();
          if (k instanceof SchemaKey) {
            SchemaKey key = (SchemaKey) k;
            SchemaValue value = (SchemaValue) v;
            if (value != null && (!value.isDeleted() || lookupDeletedSubjects)) {
              return match.test(key.getSubject());
            }
          }
          return false;
        });
  }

  // The versions of one subject are adjacent in the store, so only their range is read; the
  // name is still compared, as the order treats spellings of one subject alike
  @SuppressWarnings("unchecked")
  private boolean hasVersions(String subject, boolean lookupDeletedSubjects) {
    return store.subMap((K) new SchemaKey(subject, MIN_VERSION), true,
            (K) new SchemaKey(subject, MAX_VERSION), true)
        .entrySet().stream()
        .anyMatch(e -> e.getKey() instanceof SchemaKey
            && subject.equals(((SchemaKey) e.getKey()).getSubject())
            && isVisible(e.getValue(), lookupDeletedSubjects));
  }

  private static boolean isVisible(Object value, boolean lookupDeletedSubjects) {
    return value instanceof SchemaValue
        && (lookupDeletedSubjects || !((SchemaValue) value).isDeleted());
  }

  @Override
  public Map<String, Integer> clearSubjects(String subject) throws StoreException {
    return clearSubjects(subject, matchingSubjectPredicate(subject));
  }

  private Map<String, Integer> clearSubjects(String subject, Predicate<String> match) {
    String ctx = QualifiedSubject.contextFor(tenant(), subject);
    BiPredicate<String, Integer> matchDeleted = matchDeleted(match);

    Map<String, Map<Integer, Map<String, NavigableSet<Integer>>>> ctxGuids =
        guidToSubjectVersions.getOrDefault(tenant(), Collections.emptyMap());
    Map<Integer, Map<String, NavigableSet<Integer>>> guids =
        ctxGuids.getOrDefault(ctx, Collections.emptyMap());
    Iterator<Map.Entry<Integer, Map<String, NavigableSet<Integer>>>> it =
        guids.entrySet().iterator();
    while (it.hasNext()) {
      Map<String, NavigableSet<Integer>> subjectVersions = it.next().getValue();
      subjectVersions.entrySet().removeIf(e -> {
        e.getValue().removeIf(version -> matchDeleted.test(e.getKey(), version));
        return e.getValue().isEmpty();
      });
      if (subjectVersions.isEmpty()) {
        it.remove();
      }
    }

    // Delete from store later as the previous deletions rely on the store
    Map<String, Integer> counts = new HashMap<>();
    store.entrySet().removeIf(e -> {
      if (e.getKey() instanceof SchemaKey) {
        SchemaKey key = (SchemaKey) e.getKey();
        SchemaValue value = (SchemaValue) e.getValue();
        boolean isMatch = match.test(key.getSubject()) && value.isDeleted();
        if (isMatch) {
          String schemaType = value.getSchemaType();
          if (schemaType == null) {
            schemaType = AvroSchema.TYPE;
          }
          counts.merge(schemaType, 1, Integer::sum);
        }
        return isMatch;
      }
      return false;
    });
    return counts;
  }

  protected Predicate<String> matchingSubjectPredicate(String subject) {
    QualifiedSubject qs = QualifiedSubject.create(tenant(), subject);
    return s -> qs == null
        || subject.equals(s)
        // check context match for a qualified subject with an empty subject
        || QualifiedSubject.isSubjectInContext(tenant(), s, qs);
  }

  private BiPredicate<String, Integer> matchDeleted(Predicate<String> match) {
    return (subject, version) -> {
      if (match.test(subject)) {
        SchemaValue value = (SchemaValue) store.get(new SchemaKey(subject, version));
        // The value returned from the store should not be null since we clean up caches
        // after tombstoning, but we still check defensively
        return value == null || value.isDeleted();
      }
      return false;
    };
  }
}
