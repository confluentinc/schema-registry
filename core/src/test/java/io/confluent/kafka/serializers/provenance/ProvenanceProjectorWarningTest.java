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

package io.confluent.kafka.serializers.provenance;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.common.base.Ticker;
import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.ProvenanceAlgorithm;
import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.MockSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaProvenance;
import io.confluent.kafka.serializers.provenance.strategy.ProvenanceStrategy;
import io.confluent.kafka.serializers.schema.id.SchemaId;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.Test;

/**
 * {@code provenance.algorithm=registry} during an outage: reading by the last answer warns once
 * per back-off, whichever record the failed question was for.
 */
class ProvenanceProjectorWarningTest {

  private static final String SUBJECT = "s-value";
  private static final ParsedSchema READER = new AvroSchema("\"string\"");
  private static final int TTL_SEC = 300;

  @Test
  void readingByTheLastAnswerWarnsOncePerBackOffEvenAfterANewPairFailed() {
    Answers answers = new Answers();
    FakeTicker ticker = new FakeTicker();
    ProvenanceProjector<String> projector = new ProvenanceProjector<>(
        new MockSchemaRegistryClient(), 10, TTL_SEC, answers, new ProvenanceReaderMarks(), true,
        ticker);
    try (Warnings warnings = new Warnings(ProvenanceProjector.class)) {
      assertFalse(reads(projector, 1));
      ticker.advance(TTL_SEC);
      answers.failure = new ProvenanceRetriableException("down");

      // The failed question was for a new pair: the record fails, and nothing is read stale yet.
      assertThrows(SerializationException.class, () -> reads(projector, 2));
      assertEquals(0, warnings.messages.size());
      // The first read by the last answer in this back-off warns; later ones do not.
      assertFalse(reads(projector, 1));
      assertFalse(reads(projector, 1));
      assertEquals(1, warnings.messages.size());

      // The next back-off warns again, once.
      ticker.advance(ProvenanceProjector.BACKOFF_SEC);
      assertFalse(reads(projector, 1));
      assertFalse(reads(projector, 1));
      assertEquals(2, warnings.messages.size());
    }
  }

  private static boolean reads(ProvenanceProjector<String> projector, int writerId) {
    return projector.readsByProvenance(SUBJECT, new SchemaId(AvroSchema.TYPE, writerId,
        (String) null), null, READER);
  }

  // Says DISABLED, or fails as set.
  private static final class Answers implements ProvenanceStrategy {
    volatile RuntimeException failure;

    @Override
    public void configure(Map<String, ?> configs) {
    }

    @Override
    public SchemaProvenance provenance(SchemaRegistryClient client, String subject, int fromId,
        int toId) {
      throw new UnsupportedOperationException();
    }

    @Override
    public ProvenanceAlgorithm provenanceAlgorithm(SchemaRegistryClient client, String subject) {
      if (failure != null) {
        throw failure;
      }
      return ProvenanceAlgorithm.DISABLED;
    }
  }

  // A clock that moves only when told to.
  private static final class FakeTicker extends Ticker {
    private final AtomicLong nanos = new AtomicLong();

    void advance(long seconds) {
      nanos.addAndGet(TimeUnit.SECONDS.toNanos(seconds));
    }

    @Override
    public long read() {
      return nanos.get();
    }
  }

  // Collects what a class logs at WARN while open.
  private static final class Warnings extends AbstractAppender implements AutoCloseable {

    final List<String> messages = new CopyOnWriteArrayList<>();
    private final Logger logger;

    Warnings(Class<?> type) {
      super("warnings-" + type.getSimpleName(), null, null, true, Property.EMPTY_ARRAY);
      logger = (Logger) LogManager.getLogger(type);
      start();
      logger.addAppender(this);
    }

    @Override
    public void append(LogEvent event) {
      if (event.getLevel() == Level.WARN) {
        messages.add(event.getMessage().getFormattedMessage());
      }
    }

    @Override
    public void close() {
      logger.removeAppender(this);
      stop();
    }
  }
}
