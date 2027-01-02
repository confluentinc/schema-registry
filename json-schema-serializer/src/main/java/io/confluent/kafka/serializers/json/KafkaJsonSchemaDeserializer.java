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

package io.confluent.kafka.serializers.json;

import com.google.common.annotations.VisibleForTesting;
import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.serializers.DeserializerWithSchema;
import java.nio.ByteBuffer;
import java.util.function.Function;
import org.apache.kafka.common.header.Headers;

import java.io.IOException;
import java.util.Map;

import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.serializers.provenance.ReaderSchema;
import io.confluent.kafka.serializers.schema.id.SchemaIdDeserializer;

/**
 * Generic JSON deserializer.
 */
public class KafkaJsonSchemaDeserializer<T> extends AbstractKafkaJsonSchemaDeserializer<T>
    implements DeserializerWithSchema<T> {

  /**
   * Constructor used by Kafka consumer.
   */
  public KafkaJsonSchemaDeserializer() {
  }

  public KafkaJsonSchemaDeserializer(SchemaRegistryClient client) {
    this.schemaRegistry = client;
    this.ticker = ticker(client);
  }

  public KafkaJsonSchemaDeserializer(SchemaRegistryClient client, Map<String, ?> props) {
    this(client, props, null);
  }

  @VisibleForTesting
  public KafkaJsonSchemaDeserializer(
      SchemaRegistryClient client,
      Map<String, ?> props,
      Class<T> type
  ) {
    this.schemaRegistry = client;
    this.ticker = ticker(client);
    configure(deserializerConfig(props), type);
  }

  @Override
  public void configure(Map<String, ?> props, boolean isKey) {
    configure(new KafkaJsonSchemaDeserializerConfig(props), isKey);
  }

  @SuppressWarnings("unchecked")
  protected void configure(KafkaJsonSchemaDeserializerConfig config, boolean isKey) {
    this.isKey = isKey;
    if (isKey) {
      configure(
          config,
          (Class<T>) config.getClass(KafkaJsonSchemaDeserializerConfig.JSON_KEY_TYPE)
      );
    } else {
      configure(
          config,
          (Class<T>) config.getClass(KafkaJsonSchemaDeserializerConfig.JSON_VALUE_TYPE)
      );
    }
  }

  @Override
  public T deserialize(String topic, byte[] data) {
    return deserialize(topic, null, data);
  }

  @Override
  public T deserialize(String topic, Headers headers, ByteBuffer data) {
    // Subclasses may customize decoding through the byte-array methods.
    if (getClass() != KafkaJsonSchemaDeserializer.class || data == null || !data.hasArray()) {
      byte[] bytes = data == null ? null : SchemaIdDeserializer.recordBytes(data);
      return deserialize(topic, headers, bytes);
    }
    return (T) deserializeBuffer(false, topic, isKey, headers, data, null, false);
  }

  @Override
  public T deserialize(String topic, Headers headers, byte[] bytes) {
    return (T) deserialize(false, topic, isKey, headers, bytes);
  }

  @Override
  public JsonSchemaAndValue deserializeWithSchema(
      String topic, Headers headers, byte[] bytes) {
    return deserializeWithSchemaAndVersion(topic, isKey, headers, bytes);
  }

  @Override
  public JsonSchemaAndValue deserializeWithSchema(
      String topic, Headers headers, byte[] bytes,
      Function<ParsedSchema, ParsedSchema> writerToReaderSchemaFunc) {
    return deserializeWithSchemaAndVersion(topic, isKey, headers, bytes, writerToReaderSchemaFunc);
  }

  @Override
  public JsonSchemaAndValue deserializeWithSchema(
      String topic, Headers headers, byte[] bytes,
      Function<ParsedSchema, ParsedSchema> writerToReaderSchemaFunc,
      boolean includeRuleResults) {
    return deserializeWithSchemaAndVersion(
        topic, isKey, headers, bytes, writerToReaderSchemaFunc, includeRuleResults);
  }

  /**
   * As {@code deserializeWithSchema} with a reader function, where each reader may carry the
   * subject version, or the schema id, of the registered version it stands for, used by
   * provenance as is.
   */
  public JsonSchemaAndValue deserializeWithReaderSchema(
      String topic, Headers headers, byte[] bytes,
      Function<ParsedSchema, ReaderSchema> readers, boolean includeRuleResults) {
    return deserializeWithSchema(topic, headers, bytes, readerSchemas(readers), includeRuleResults);
  }

  @Override
  public void close() {
    try {
      super.close();
    } catch (IOException e) {
      throw new RuntimeException("Exception while closing deserializer", e);
    }
  }
}
