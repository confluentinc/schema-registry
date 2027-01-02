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

package io.confluent.kafka.serializers;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.confluent.kafka.serializers.jackson.Jackson;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.Deserializer;

import java.nio.ByteBuffer;
import java.util.Map;

/**
 * Generic JSON deserializer.
 */
public class KafkaJsonDeserializer<T> implements Deserializer<T> {

  private ObjectMapper objectMapper;
  private Class<T> type;

  /**
   * Default constructor needed by Kafka
   */
  public KafkaJsonDeserializer() {

  }

  @Override
  public void configure(Map<String, ?> props, boolean isKey) {
    configure(new KafkaJsonDeserializerConfig(props), isKey);
  }

  protected void configure(KafkaJsonDecoderConfig config, Class<T> type) {
    this.objectMapper = Jackson.newObjectMapper();
    this.type = type;

    boolean
        failUnknownProperties =
        config.getBoolean(KafkaJsonDeserializerConfig.FAIL_UNKNOWN_PROPERTIES);
    this.objectMapper.configure(
        DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, failUnknownProperties);
  }

  @SuppressWarnings("unchecked")
  private void configure(KafkaJsonDeserializerConfig config, boolean isKey) {
    if (isKey) {
      configure(config, (Class<T>) config.getClass(KafkaJsonDeserializerConfig.JSON_KEY_TYPE));
    } else {
      configure(config, (Class<T>) config.getClass(KafkaJsonDeserializerConfig.JSON_VALUE_TYPE));
    }
  }

  public ObjectMapper objectMapper() {
    return objectMapper;
  }

  @Override
  public T deserialize(String ignored, byte[] bytes) {
    return readValue(bytes, 0, bytes == null ? 0 : bytes.length);
  }

  @Override
  public T deserialize(String topic, Headers headers, ByteBuffer data) {
    // Subclasses may customize decoding through the byte-array methods.
    if (getClass() != KafkaJsonDeserializer.class || data == null || !data.hasArray()) {
      byte[] bytes = null;
      if (data != null) {
        bytes = new byte[data.remaining()];
        data.duplicate().get(bytes);
      }
      return deserialize(topic, headers, bytes);
    }
    return readValue(data.array(), data.arrayOffset() + data.position(), data.remaining());
  }

  private T readValue(byte[] bytes, int offset, int length) {
    if (length == 0) {
      return null;
    }

    try {
      return objectMapper.readValue(bytes, offset, length, type);
    } catch (Exception e) {
      throw new SerializationException(e);
    }
  }

  protected Class<T> getType() {
    return type;
  }

  @Override
  public void close() {

  }
}
