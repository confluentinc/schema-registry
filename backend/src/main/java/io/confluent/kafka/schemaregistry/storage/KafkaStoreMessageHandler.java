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

import com.google.common.annotations.VisibleForTesting;
import io.confluent.kafka.schemaregistry.SchemaProvider;
import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.id.IdGenerator;
import io.confluent.kafka.schemaregistry.metrics.MetricsContainer;
import io.confluent.kafka.schemaregistry.metrics.SchemaRegistryMetric;
import io.confluent.kafka.schemaregistry.rest.SchemaRegistryConfig;
import io.confluent.kafka.schemaregistry.storage.exceptions.StoreException;
import io.confluent.kafka.schemaregistry.utils.QualifiedSubject;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class KafkaStoreMessageHandler implements SchemaUpdateHandler {

  private static final Logger log = LoggerFactory.getLogger(KafkaStoreMessageHandler.class);
  private final SchemaRegistry schemaRegistry;
  private final LookupCache<SchemaRegistryKey, SchemaRegistryValue> lookupCache;
  private final IdGenerator idGenerator;
  private final List<String> canonicalizeSchemaTypes;
  private final Map<TopicPartition, Long> offsets = new ConcurrentHashMap<>();

  public KafkaStoreMessageHandler(SchemaRegistry schemaRegistry,
                                  LookupCache<SchemaRegistryKey, SchemaRegistryValue> lookupCache,
                                  IdGenerator idGenerator) {
    this.schemaRegistry = schemaRegistry;
    this.lookupCache = lookupCache;
    this.idGenerator = idGenerator;
    this.canonicalizeSchemaTypes = schemaRegistry.config().getList(
        SchemaRegistryConfig.SCHEMA_CANONICALIZE_ON_CONSUME_CONFIG);
  }

  /**
   * Invoked before every new K,V pair written to the store
   *
   * @param key   Key associated with the data
   * @param value Data written to the store
   */
  @Override
  public ValidationStatus validateUpdate(SchemaRegistryKey key, SchemaRegistryValue value,
                                         TopicPartition tp, long offset, long timestamp) {
    if (value == null) {
      return ValidationStatus.SUCCESS;
    }

    // Store the offset and timestamp in the cached value
    value.setOffset(offset);
    value.setTimestamp(timestamp);

    if (key.getKeyType() == SchemaRegistryKeyType.SCHEMA) {
      SchemaValue schemaObj = (SchemaValue) value;
      String schemaType = schemaObj.getSchemaType();
      if (canonicalizeSchemaTypes.contains(schemaType)) {
        SchemaProvider schemaProvider = schemaRegistry.schemaProvider(schemaType);
        if (schemaProvider != null) {
          canonicalize(schemaProvider, schemaObj);
        }
      }
      try {
        String qctx = QualifiedSubject.qualifiedContextFor(
            schemaRegistry.tenant(), schemaObj.getSubject());
        SchemaKey oldKey = lookupCache.schemaKeyById(schemaObj.getId(), qctx);
        if (oldKey != null) {
          SchemaValue oldSchema;
          oldSchema = (SchemaValue) lookupCache.get(oldKey);
          if (oldSchema != null && !oldSchema.getSchema().equals(schemaObj.getSchema())) {
            log.error("Found a schema with duplicate ID {}.  This schema will not be "
                    + "registered since a schema already exists with this ID.",
                schemaObj.getId());
            return schemaRegistry.isLeader()
                ? ValidationStatus.ROLLBACK_FAILURE : ValidationStatus.IGNORE_FAILURE;
          }
        }
      } catch (StoreException e) {
        log.error("Error while retrieving schema", e);
        return schemaRegistry.isLeader()
            ? ValidationStatus.ROLLBACK_FAILURE : ValidationStatus.IGNORE_FAILURE;
      }
    } else if (key.getKeyType() == SchemaRegistryKeyType.CONFIG
        || key.getKeyType() == SchemaRegistryKeyType.MODE) {
      SubjectValue subjectValue = (SubjectValue) value;
      if (subjectValue.getSubject() == null) {
        // handle legacy values that don't have subject in the value
        subjectValue.setSubject(((SubjectKey) key).getSubject());
      }
    }
    return ValidationStatus.SUCCESS;
  }

  @VisibleForTesting
  protected static void canonicalize(SchemaProvider schemaProvider, SchemaValue schemaValue) {
    // Canonicalize the schema (due to changes in canonicalization)
    schemaProvider.parseSchema(schemaValue.getSchema(), Collections.emptyList())
        .ifPresent(parsedSchema -> schemaValue.setSchema(parsedSchema.canonicalString()));
  }

  /**
   * Invoked on every new schema written to the Kafka store
   *
   * @param key   Key associated with the schema.
   * @param value Value written to the Kafka lookupCache
   */
  @Override
  public void handleUpdate(SchemaRegistryKey key,
                           SchemaRegistryValue value,
                           SchemaRegistryValue oldValue,
                           TopicPartition tp,
                           long offset,
                           long timestamp) {
    if (key.getKeyType() == SchemaRegistryKeyType.ASSOC) {
      handleAssociationUpdate((AssociationKey) key,
          (AssociationValue) value,
          (AssociationValue) oldValue);
    } else if (key.getKeyType() == SchemaRegistryKeyType.SCHEMA) {
      handleSchemaUpdate((SchemaKey) key,
          (SchemaValue) value,
          (SchemaValue) oldValue);
    } else if (value == null) {
      // ignore non-schema tombstone
    } else if (key.getKeyType() == SchemaRegistryKeyType.DELETE_SUBJECT) {
      handleDeleteSubject((DeleteSubjectValue) value);
    } else if (key.getKeyType() == SchemaRegistryKeyType.CLEAR_SUBJECT) {
      handleClearSubject((ClearSubjectValue) value);
    }
    offsets.put(tp, offset + 1);
  }

  private void handleDeleteSubject(DeleteSubjectValue deleteSubjectValue) {
    //mark all versions as deleted in the local lookupCache
    String subject = deleteSubjectValue.getSubject();
    Integer deleteTillVersion = deleteSubjectValue.getVersion();
    for (int version = 1; version <= deleteTillVersion; version++) {
      try {

        SchemaKey schemaKey = new SchemaKey(subject, version);
        SchemaValue schemaValue = (SchemaValue) this.lookupCache.get(schemaKey);
        if (schemaValue != null && !schemaValue.isDeleted()) {
          schemaValue.setDeleted(true);
          SchemaValue oldSchemaValue = (SchemaValue) lookupCache.put(schemaKey, schemaValue);
          lookupCache.schemaDeleted(schemaKey, schemaValue, oldSchemaValue);
          schemaRegistry.invalidateFromNewSchemaCache(schemaValue.toHashKey());
        }
      } catch (StoreException e) {
        log.error("Failed to delete subject {} in the local cache", subject, e);
      }
    }
  }

  private void handleClearSubject(ClearSubjectValue clearSubjectValue) {
    String subject = clearSubjectValue.getSubject();
    try {
      lookupCache.clearSubjects(subject);
    } catch (StoreException e) {
      log.error("Failed to clear subject {} in the local cache", subject, e);
    }
    schemaRegistry.clearNewSchemaCache();
    schemaRegistry.clearOldSchemaCache();
  }

  private void handleSchemaUpdate(SchemaKey schemaKey,
                                  SchemaValue schemaValue,
                                  SchemaValue oldSchemaValue) {
    final MetricsContainer metricsContainer = schemaRegistry.getMetricsContainer();
    if (schemaValue != null && schemaValue.getCreateTimestamp() == null) {
      schemaValue.setCreateTimestamp(oldSchemaValue != null
          && oldSchemaValue.getCreateTimestamp() != null
          ? oldSchemaValue.getCreateTimestamp() : schemaValue.getTimestamp());
    }
    if (schemaValue != null) {
      // Update the maximum id seen so far
      idGenerator.schemaRegistered(schemaKey, schemaValue);

      if (schemaValue.isDeleted()) {
        lookupCache.schemaDeleted(schemaKey, schemaValue, oldSchemaValue);
        schemaRegistry.invalidateFromNewSchemaCache(schemaValue.toHashKey());
        updateMetrics(metricsContainer.getSchemasDeleted(),
                      metricsContainer.getSchemasDeleted(getSchemaType(schemaValue)));
      } else {
        lookupCache.schemaRegistered(schemaKey, schemaValue, oldSchemaValue);
        updateMetrics(metricsContainer.getSchemasCreated(),
                      metricsContainer.getSchemasCreated(getSchemaType(schemaValue)));
      }
    } else {
      lookupCache.schemaTombstoned(schemaKey, oldSchemaValue);
      // Need to clear entire cache until we can prevent hard deleting referenced schemas
      schemaRegistry.clearOldSchemaCache();
    }
  }

  private void handleAssociationUpdate(AssociationKey key,
      AssociationValue value,
      AssociationValue oldValue) {
    if (value != null) {
      value.setCreateTimestamp(oldValue != null
          ? oldValue.getCreateTimestamp()
          : value.getTimestamp());
      lookupCache.associationRegistered(key, value, oldValue);
    } else {
      lookupCache.associationTombstoned(key, oldValue);
    }
  }

  @Override
  public Map<TopicPartition, Long> checkpoint(int count) {
    return offsets;
  }

  private static String getSchemaType(SchemaValue schemaValue) {
    return schemaValue.getSchemaType() == null ? AvroSchema.TYPE : schemaValue.getSchemaType();
  }

  private static void updateMetrics(SchemaRegistryMetric total, SchemaRegistryMetric perType) {
    total.record();
    if (perType != null) {
      perType.record();
    }
  }
}
