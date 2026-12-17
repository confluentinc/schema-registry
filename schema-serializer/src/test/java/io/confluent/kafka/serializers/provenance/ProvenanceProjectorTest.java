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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.base.Ticker;
import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.ProvenanceAlgorithm;
import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.MockSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.entities.Metadata;
import io.confluent.kafka.schemaregistry.client.rest.entities.ProvenanceVersion;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaProvenance;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.serializers.provenance.strategy.ProvenanceStrategy;
import io.confluent.kafka.serializers.schema.id.SchemaId;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.SerializationException;
import org.junit.Test;

public class ProvenanceProjectorTest {

  private static final String SUBJECT = "s-value";

  @Test
  public void anUnavailableOutcomeIsCachedWithoutATtl() throws Exception {
    CountingClient client = new CountingClient();
    ProvenanceProjector<String> projector = new ProvenanceProjector<>(client, 10, -1);
    ask(projector, client);
    ask(projector, client);
    assertEquals(1, client.asked);
  }

  @Test
  public void pairsAskedAboutAtOnceAreAskedAboutOnce() throws Exception {
    // The first records of a pair, arriving together, share one request.
    CountingClient client = new CountingClient();
    client.gate = new CountDownLatch(1);
    ProvenanceProjector<String> projector = new ProvenanceProjector<>(client, 10, -1);
    List<Throwable> failures = new CopyOnWriteArrayList<>();
    List<Thread> askers = new ArrayList<>();
    for (int i = 0; i < 4; i++) {
      Thread asker = new Thread(() -> {
        try {
          ask(projector, client);
        } catch (Throwable e) {
          failures.add(e);
        }
      });
      askers.add(asker);
      asker.start();
    }
    // Released only once all four wait, one on the request and three on the projector sharing it,
    // so none can be a later cache hit.
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (!askers.stream().allMatch(ProvenanceProjectorTest::parked)
        && System.nanoTime() < deadline) {
      Thread.onSpinWait();
    }
    assertTrue("not every asker waited", askers.stream().allMatch(ProvenanceProjectorTest::parked));
    assertEquals(1, client.askedAtOnce.get());
    client.gate.countDown();
    for (Thread asker : askers) {
      asker.join(10_000);
      assertFalse("an asker did not finish", asker.isAlive());
    }
    assertTrue(failures.toString(), failures.isEmpty());
    assertEquals(1, client.askedAtOnce.get());
  }

  @Test
  public void aStrategyIsAskedInsteadOfTheClient() throws Exception {
    CountingClient client = new CountingClient();
    RecordingStrategy strategy = new RecordingStrategy();
    ask(new ProvenanceProjector<>(client, 10, -1, strategy), client);
    assertEquals(0, client.asked);
    assertEquals(Arrays.asList(SUBJECT, client.writer, client.readerId), strategy.lastRequest);
    assertTrue(strategy.client == client);
  }

  @Test
  public void aStrategysRetriableFailureFailsTheRecordAndIsAskedAgain() throws Exception {
    CountingClient client = new CountingClient();
    RecordingStrategy strategy = new RecordingStrategy();
    strategy.failure = new ProvenanceRetriableException("down");
    ProvenanceProjector<String> projector =
        new ProvenanceProjector<>(client, 10, -1, strategy);
    assertThrows(SerializationException.class, () -> ask(projector, client));
    assertThrows(SerializationException.class, () -> ask(projector, client));
    assertEquals(2, strategy.asked);
  }

  @Test
  public void aStrategysNaturallyTransientFailureIsRetriedNotCached() throws Exception {
    for (RuntimeException transientFailure : Arrays.<RuntimeException>asList(
        new UncheckedIOException(new IOException("reset")), new TimeoutException("slow"),
        new InterruptException("stopped"))) {
      CountingClient client = new CountingClient();
      RecordingStrategy strategy = new RecordingStrategy();
      strategy.failure = transientFailure;
      ProvenanceProjector<String> projector =
          new ProvenanceProjector<>(client, 10, -1, strategy);
      try {
        assertThrows(SerializationException.class, () -> ask(projector, client));
        assertThrows(SerializationException.class, () -> ask(projector, client));
        assertEquals(2, strategy.asked);
      } finally {
        // InterruptException sets the thread's flag, as a real interruption would.
        Thread.interrupted();
      }
    }
  }

  @Test
  public void eachFailureSaysItsMessageOnceAndKeepsWhereItArose() throws Exception {
    // A cached failure with no cause of its own, then an uncached one wrapping a retriable cause.
    CountingClient client = new CountingClient();
    RecordingStrategy strategy = new RecordingStrategy();
    strategy.returnsNull = true;
    ProvenanceProjector<String> cached =
        new ProvenanceProjector<>(client, 10, -1, strategy);
    assertThrows(SerializationException.class, () -> ask(cached, client));
    SerializationException none = assertThrows(SerializationException.class,
        () -> ask(cached, client));
    assertTrue(none.getCause() instanceof SerializationException);
    assertEquals(none.getMessage(), none.getCause().getMessage());
    assertNull(none.getCause().getCause());

    strategy.returnsNull = false;
    strategy.failure = new ProvenanceRetriableException("down");
    ProvenanceProjector<String> uncached =
        new ProvenanceProjector<>(client, 10, -1, strategy);
    SerializationException retried = assertThrows(SerializationException.class,
        () -> ask(uncached, client));
    assertTrue(retried.getCause() instanceof ProvenanceRetriableException);
  }

  @Test
  public void aStrategysRejectionFailsEveryRecordFromThatWriter() throws Exception {
    CountingClient client = new CountingClient();
    RecordingStrategy strategy = new RecordingStrategy();
    strategy.failure = new ProvenanceRejectedException("range too long");
    ProvenanceProjector<String> projector =
        new ProvenanceProjector<>(client, 10, -1, strategy);
    for (int record = 0; record < 2; record++) {
      SerializationException e = assertThrows(SerializationException.class,
          () -> ask(projector, client));
      assertTrue(e.getMessage(), e.getMessage().contains("was rejected"));
    }
    assertEquals(1, strategy.asked);
  }

  @Test
  public void aStrategysUnavailableAnswerIsReadWithoutProvenanceAndCached() throws Exception {
    CountingClient client = new CountingClient();
    RecordingStrategy strategy = new RecordingStrategy();
    ProvenanceProjector<String> projector =
        new ProvenanceProjector<>(client, 10, -1, strategy);
    ask(projector, client);
    ask(projector, client);
    assertEquals(1, strategy.asked);
  }

  @Test
  public void aStrategysAuthFailurePassesThroughAndIsAskedAgain() throws Exception {
    // Thrown directly, as a strategy that is not the registry's client would.
    CountingClient client = new CountingClient();
    RecordingStrategy strategy = new RecordingStrategy();
    ProvenanceProjector<String> projector =
        new ProvenanceProjector<>(client, 10, -1, strategy);
    strategy.failure = new AuthenticationException("who");
    assertThrows(AuthenticationException.class, () -> ask(projector, client));
    strategy.failure = new AuthorizationException("no");
    assertThrows(AuthorizationException.class, () -> ask(projector, client));
    assertEquals(2, strategy.asked);
  }

  @Test
  public void aStrategyBreakingItsContractFailsEveryRecordFromThatWriter() throws Exception {
    // An Error too: cached, so a strategy missing a class is not asked for every record.
    for (Throwable broken : Arrays.asList(null, new UnsupportedOperationException("not here"),
        new IllegalStateException("bug"), new AssertionError("broken"))) {
      CountingClient client = new CountingClient();
      RecordingStrategy strategy = new RecordingStrategy();
      strategy.failure = broken;
      strategy.returnsNull = broken == null;
      ProvenanceProjector<String> projector =
          new ProvenanceProjector<>(client, 10, -1, strategy);
      assertThrows(SerializationException.class, () -> ask(projector, client));
      assertThrows(SerializationException.class, () -> ask(projector, client));
      assertEquals(1, strategy.asked);
    }
  }

  @Test
  public void aStrategyLettingTheClientsOwnFailureThroughIsReadAsTheClientsStrategyReadsIt()
      throws Exception {
    // A rejection fails every record from the writer, rather than reading it without provenance.
    CountingClient client = new CountingClient();
    RecordingStrategy strategy = new RecordingStrategy();
    strategy.failure = new RestClientException("bad version", 422, 42202);
    ProvenanceProjector<String> projector =
        new ProvenanceProjector<>(client, 10, -1, strategy);
    for (int record = 0; record < 2; record++) {
      SerializationException e = assertThrows(SerializationException.class,
          () -> ask(projector, client));
      assertTrue(e.getMessage(), e.getMessage().contains("was rejected"));
    }
    assertEquals(1, strategy.asked);
    // An unreachable registry fails the record, and the next asks again.
    RecordingStrategy transientOnly = new RecordingStrategy();
    transientOnly.failure = new IOException("unreachable");
    ProvenanceProjector<String> retrying =
        new ProvenanceProjector<>(client, 10, -1, transientOnly);
    for (int record = 0; record < 2; record++) {
      SerializationException e = assertThrows(SerializationException.class,
          () -> ask(retrying, client));
      assertTrue(e.getCause() instanceof ProvenanceRetriableException);
    }
    assertEquals(2, transientOnly.asked);
  }

  @Test
  public void aStrategysWaitCutShortFailsTheRecordKeepsTheInterruptAndIsAskedAgain()
      throws Exception {
    // As at shutdown, in a strategy written without checked exceptions.
    for (Exception cut : Arrays.asList(new InterruptedException("stopping"),
        new java.util.concurrent.TimeoutException("too slow"))) {
      CountingClient client = new CountingClient();
      RecordingStrategy strategy = new RecordingStrategy();
      strategy.failure = cut;
      ProvenanceProjector<String> projector =
          new ProvenanceProjector<>(client, 10, -1, strategy);
      for (int record = 0; record < 2; record++) {
        SerializationException e = assertThrows(SerializationException.class,
            () -> ask(projector, client));
        assertTrue(e.getCause() instanceof ProvenanceRetriableException);
        assertEquals(cut instanceof InterruptedException, Thread.interrupted());
      }
      assertEquals(2, strategy.asked);
    }
  }

  @Test
  public void aStrategysUnknownWriterIsMatchedByStructure() throws Exception {
    CountingClient client = new CountingClient();
    RecordingStrategy strategy = new RecordingStrategy();
    strategy.knownIn = client;
    ParsedSchema withMetadata = client.writerSchema.copy(
        new Metadata(null, Collections.singletonMap("owner", "x"), null), null);
    int foreign = client.register("other-value", withMetadata);
    ProvenanceProjector<String> projector =
        new ProvenanceProjector<>(client, 10, -1, strategy);
    projector.project(SUBJECT, new SchemaId(AvroSchema.TYPE, foreign, (String) null),
        withMetadata, client.reader, m -> "built");
    assertEquals(2, strategy.asked);
    assertEquals(client.writer, strategy.lastRequest.get(1));
  }

  @Test
  public void aClientThatCannotListSoftDeletedVersionsMatchesNoReaderByStructure()
      throws Exception {
    // Without its soft-deleted versions a match could settle on a later version: read as written.
    CountingClient client = new CountingClient();
    client.listsDeletedVersions = false;
    ParsedSchema respelled = client.reader.copy(
        new Metadata(null, Collections.singletonMap("owner", "x"), null), null);
    ProvenanceProjector<String> projector = new ProvenanceProjector<>(client, 10, -1);
    assertEquals(Optional.empty(), projector.project(SUBJECT,
        new SchemaId(AvroSchema.TYPE, client.writer, (String) null), client.writerSchema,
        respelled, m -> "built"));
    assertEquals(0, client.asked);
  }

  @Test
  public void anExpiredOutcomeIsWorkedOutAfresh() throws Exception {
    CountingClient client = new CountingClient();
    ProvenanceProjector<String> projector = new ProvenanceProjector<>(client, 10, 0);
    ask(projector, client);
    ask(projector, client);
    assertEquals(2, client.asked);
  }

  @Test
  public void theCacheHoldsNoMoreThanItsSize() throws Exception {
    CountingClient client = new CountingClient();
    ProvenanceProjector<String> projector = new ProvenanceProjector<>(client, 1, -1);
    ask(projector, client, client.writer);
    ask(projector, client, client.otherWriter);
    ask(projector, client, client.writer);
    assertEquals(3, client.asked);
  }

  @Test
  public void aSuppliedReaderIdIsUsedAsIs() throws Exception {
    CountingClient client = new CountingClient();
    ProvenanceProjector<String> projector = new ProvenanceProjector<>(client, 10, -1);
    // Registered nowhere, as a reader with a writer's rules merged onto it is not.
    ParsedSchema merged = new AvroSchema("\"double\"");
    ParsedSchema handedOver = projector.readerSchemas(
        writer -> ReaderSchema.of(merged, client.readerId)).apply(client.writerSchema);

    projector.project(SUBJECT, new SchemaId(AvroSchema.TYPE, client.writer, (String) null),
        client.writerSchema, handedOver, mapping -> "built");
    assertEquals(1, client.asked);
    assertEquals(client.readerId, client.lastReaderId);
  }

  @Test
  public void equalReadersSuppliedWithDifferentIdsKeepTheirOwn() throws Exception {
    // Equal as schemas, as two Avro versions differing only in a doc are, but pinned to
    // different versions: each is asked about by its own.
    CountingClient client = new CountingClient();
    ProvenanceProjector<String> projector = new ProvenanceProjector<>(client, 10, -1);
    ParsedSchema first = projector.readerSchemas(writer -> ReaderSchema.of(
        new AvroSchema("\"double\""), client.readerId)).apply(client.writerSchema);
    projector.readerSchemas(writer -> ReaderSchema.of(
        new AvroSchema("\"double\""), client.otherWriter)).apply(client.writerSchema);

    projector.project(SUBJECT, new SchemaId(AvroSchema.TYPE, client.writer, (String) null),
        client.writerSchema, first, mapping -> "built");
    assertEquals(client.readerId, client.lastReaderId);
  }

  @Test
  public void aReaderPinnedToAVersionIsAskedAboutByIt() throws Exception {
    // One schema id may sit under several versions: the version, not the id, says which.
    CountingClient client = new CountingClient();
    client.provenance = new SchemaProvenance(SUBJECT, Arrays.asList(
        new ProvenanceVersion(1, client.writer, "STRUCT", Collections.emptyList()),
        new ProvenanceVersion(3, client.readerId, "STRUCT", Collections.emptyList())));
    ProvenanceProjector<String> projector = new ProvenanceProjector<>(client, 10, -1);
    ParsedSchema handedOver = projector.readerSchemas(
        writer -> ReaderSchema.of(client.reader, SUBJECT, 3)).apply(client.writerSchema);

    for (int record = 0; record < 2; record++) {
      Optional<String> built = projector.project(SUBJECT,
          new SchemaId(AvroSchema.TYPE, client.writer, (String) null), client.writerSchema,
          handedOver, mapping -> "built");
      assertEquals(Optional.of("built"), built);
    }
    assertEquals(1, client.asked);
    assertEquals(client.writer, client.lastWriterId);
    assertEquals(3, client.lastReaderVersion);
    assertTrue(projector.isPinned(handedOver));
  }

  @Test
  public void aWriterOfThePinnedVersionItselfIsReadAsWritten() throws Exception {
    CountingClient client = new CountingClient();
    client.provenance = new SchemaProvenance(SUBJECT, Collections.singletonList(
        new ProvenanceVersion(3, client.readerId, "STRUCT", Collections.emptyList())));
    ProvenanceProjector<String> projector = new ProvenanceProjector<>(client, 10, -1);
    ParsedSchema handedOver = projector.readerSchemas(
        writer -> ReaderSchema.of(client.reader, SUBJECT, 3)).apply(client.reader);
    Optional<String> built = projector.project(SUBJECT,
        new SchemaId(AvroSchema.TYPE, client.readerId, (String) null), client.reader,
        handedOver, mapping -> "built", () -> "same");
    assertEquals(Optional.of("same"), built);
  }

  @Test
  public void aReaderPinnedToAnotherSubjectsVersionFailsEveryRecord() throws Exception {
    CountingClient client = new CountingClient();
    ProvenanceProjector<String> projector = new ProvenanceProjector<>(client, 10, -1);
    ParsedSchema handedOver = projector.readerSchemas(
        writer -> ReaderSchema.of(client.reader, "other-value", 3)).apply(client.writerSchema);
    SchemaId id = new SchemaId(AvroSchema.TYPE, client.writer, (String) null);
    for (int record = 0; record < 2; record++) {
      SerializationException e = assertThrows(SerializationException.class, () ->
          projector.project(SUBJECT, id, client.writerSchema, handedOver, m -> "built"));
      assertTrue(e.getMessage(), e.getMessage().contains("other-value"));
    }
    assertEquals(0, client.asked);
  }

  @Test
  public void aPinnedVersionTheRegistryDoesNotHaveFailsEveryRecord() throws Exception {
    CountingClient client = new CountingClient();
    client.failure = new RestClientException("Version 9 not found.", 404, 40402);
    ProvenanceProjector<String> projector = new ProvenanceProjector<>(client, 10, -1);
    ParsedSchema handedOver = projector.readerSchemas(
        writer -> ReaderSchema.of(client.reader, SUBJECT, 9)).apply(client.writerSchema);
    SchemaId id = new SchemaId(AvroSchema.TYPE, client.writer, (String) null);
    for (int record = 0; record < 2; record++) {
      assertThrows(SerializationException.class, () ->
          projector.project(SUBJECT, id, client.writerSchema, handedOver, m -> "built"));
    }
    assertEquals(1, client.asked);
  }

  @Test
  public void aStrategyThatCannotPinAVersionFailsEveryRecord() throws Exception {
    // Rather than read against whichever version carries the reader's schema id.
    CountingClient client = new CountingClient();
    ProvenanceStrategy byIdOnly = new ProvenanceStrategy() {
      @Override
      public void configure(Map<String, ?> configs) {
      }

      @Override
      public SchemaProvenance provenance(SchemaRegistryClient c, String subject, int fromId,
          int toId) {
        throw new AssertionError("asked by schema id");
      }
    };
    ProvenanceProjector<String> projector =
        new ProvenanceProjector<>(client, 10, -1, byIdOnly);
    ParsedSchema handedOver = projector.readerSchemas(
        writer -> ReaderSchema.of(client.reader, SUBJECT, 3)).apply(client.writerSchema);
    SchemaId id = new SchemaId(AvroSchema.TYPE, client.writer, (String) null);
    SerializationException e = assertThrows(SerializationException.class, () ->
        projector.project(SUBJECT, id, client.writerSchema, handedOver, m -> "built"));
    assertTrue(e.getMessage(), e.getMessage().contains("cannot pin"));
  }

  @Test
  public void aPinnedReaderWhoseVersionCannotBeFetchedFailsEveryRecord() throws Exception {
    // The structure check fetches the pinned version: a failure the registry will repeat must
    // fail the records, never fall back to reading without provenance.
    CountingClient client = new CountingClient();
    client.provenance = new SchemaProvenance(SUBJECT, Arrays.asList(
        new ProvenanceVersion(1, client.writer, "STRUCT", Collections.emptyList()),
        new ProvenanceVersion(3, client.readerId, "STRUCT", Collections.emptyList())));
    client.schemaByIdFailure = new RestClientException("Schema not found", 404, 40403);
    ProvenanceProjector<String> projector = new ProvenanceProjector<>(client, 10, -1);
    ParsedSchema handedOver = projector.readerSchemas(
        writer -> ReaderSchema.of(client.reader, SUBJECT, 3)).apply(client.writerSchema);
    SchemaId id = new SchemaId(AvroSchema.TYPE, client.writer, (String) null);
    // Every record fails, and for the fetch: the 40403 is in the cause chain each time.
    for (int i = 0; i < 2; i++) {
      SerializationException e = assertThrows(SerializationException.class, () ->
          projector.project(SUBJECT, id, client.writerSchema, handedOver, m -> "built"));
      boolean caused = false;
      for (Throwable t = e; t != null; t = t.getCause()) {
        caused |= t == client.schemaByIdFailure;
      }
      assertTrue("not failed by the fetch: " + e, caused);
    }
  }

  @Test
  public void aPinnedVersionMustBeAVersionNumber() {
    assertThrows(IllegalArgumentException.class,
        () -> ReaderSchema.of(new AvroSchema("\"int\""), SUBJECT, -1));
    assertThrows(NullPointerException.class,
        () -> ReaderSchema.of(new AvroSchema("\"int\""), null, 1));
    assertThrows(IllegalArgumentException.class,
        () -> ReaderSchema.of(new AvroSchema("\"int\""), " ", 1));
  }

  @Test
  public void aRejectedRequestFailsEveryRecordFromThatWriter() throws Exception {
    for (int[] rejection : new int[][] {{422, 42202}, {422, 42215}, {404, 40402},
        {422, 42219}}) {
      CountingClient client = new CountingClient();
      client.failure = new RestClientException("rejected", rejection[0], rejection[1]);
      ProvenanceProjector<String> projector = new ProvenanceProjector<>(client, 10, -1);
      for (int record = 0; record < 2; record++) {
        SerializationException e = assertThrows(SerializationException.class,
            () -> ask(projector, client));
        assertTrue(e.getMessage(), e.getMessage().contains("was rejected"));
      }
      assertEquals(1, client.asked);
    }
  }

  @Test
  public void eachRecordFailingFromOneCachedFailureGetsItsOwnException() throws Exception {
    // A cached failure is rethrown to every record; one instance shared by all would collect
    // whatever each caller added to it.
    CountingClient client = new CountingClient();
    client.failure = new RestClientException("rejected", 422, 42202);
    ProvenanceProjector<String> projector = new ProvenanceProjector<>(client, 10, -1);
    SerializationException first = assertThrows(SerializationException.class,
        () -> ask(projector, client));
    SerializationException second = assertThrows(SerializationException.class,
        () -> ask(projector, client));
    assertTrue(first != second);
    assertEquals(first.getMessage(), second.getMessage());
    // Said once: the cause is the failure's own, not a copy of the record's.
    assertTrue(first.getCause() instanceof ProvenanceRejectedException);
  }

  @Test
  public void anAuthFailureFailsTheRecordAsASchemaFetchWouldAndIsAskedAgain() throws Exception {
    // Not a fallback: a principal without access to the endpoint must not read without it.
    CountingClient client = new CountingClient();
    client.failure = new RestClientException("unauthorized", 401, 401);
    ProvenanceProjector<String> projector = new ProvenanceProjector<>(client, 10, -1);
    assertThrows(AuthenticationException.class, () -> ask(projector, client));
    client.failure = new RestClientException("forbidden", 403, 40301);
    assertThrows(AuthorizationException.class, () -> ask(projector, client));
    assertEquals(2, client.asked);
  }

  @Test
  public void aServerErrorFailsTheRecordAndIsAskedAgain() throws Exception {
    CountingClient client = new CountingClient();
    client.failure = new RestClientException("boom", 500, 500);
    ProvenanceProjector<String> projector = new ProvenanceProjector<>(client, 10, -1);
    assertThrows(SerializationException.class, () -> ask(projector, client));
    assertThrows(SerializationException.class, () -> ask(projector, client));
    assertEquals(2, client.asked);
  }

  @Test
  public void aBuildThatFindsTheResponseInconsistentFailsEveryRecord() throws Exception {
    CountingClient client = new CountingClient();
    client.provenance = new SchemaProvenance(SUBJECT, Arrays.asList(
        new ProvenanceVersion(1, client.writer, "STRUCT", Collections.emptyList()),
        new ProvenanceVersion(3, client.readerId, "STRUCT", Collections.emptyList())));
    ProvenanceProjector<String> projector = new ProvenanceProjector<>(client, 10, -1);
    SchemaId id = new SchemaId(AvroSchema.TYPE, client.writer, (String) null);
    for (int record = 0; record < 2; record++) {
      assertThrows(SerializationException.class, () -> projector.project(SUBJECT, id,
          client.writerSchema, client.reader, mapping -> {
            throw new SerializationException("inconsistent");
          }));
    }
    assertEquals(1, client.asked);
  }

  @Test
  public void aBuildFailingWithUnsupportedOperationFailsEveryRecord() throws Exception {
    // A defect of the build, not a client lacking support: read without provenance, a new pid
    // would take the writer's value.
    CountingClient client = new CountingClient();
    client.provenance = new SchemaProvenance(SUBJECT, Arrays.asList(
        new ProvenanceVersion(1, client.writer, "STRUCT", Collections.emptyList()),
        new ProvenanceVersion(3, client.readerId, "STRUCT", Collections.emptyList())));
    ProvenanceProjector<String> projector = new ProvenanceProjector<>(client, 10, -1);
    SchemaId id = new SchemaId(AvroSchema.TYPE, client.writer, (String) null);
    for (int record = 0; record < 2; record++) {
      assertThrows(SerializationException.class, () -> projector.project(SUBJECT, id,
          client.writerSchema, client.reader, mapping -> {
            throw new UnsupportedOperationException("immutable");
          }));
    }
    assertEquals(1, client.asked);
  }

  @Test
  public void aStackOverflowIsNotCachedAsTheWritersFailure() throws Exception {
    // The overflow is the thread's: another with more stack builds the same projection.
    CountingClient client = new CountingClient();
    client.provenance = new SchemaProvenance(SUBJECT, Arrays.asList(
        new ProvenanceVersion(1, client.writer, "STRUCT", Collections.emptyList()),
        new ProvenanceVersion(3, client.readerId, "STRUCT", Collections.emptyList())));
    ProvenanceProjector<String> projector = new ProvenanceProjector<>(client, 10, -1);
    SchemaId id = new SchemaId(AvroSchema.TYPE, client.writer, (String) null);
    assertThrows(SerializationException.class, () -> projector.project(SUBJECT, id,
        client.writerSchema, client.reader, mapping -> {
          throw new StackOverflowError();
        }));
    AtomicReference<Optional<String>> built = new AtomicReference<>();
    Thread larger = new Thread(() -> built.set(projector.project(SUBJECT, id,
        client.writerSchema, client.reader, mapping -> "built")));
    larger.start();
    larger.join(10_000);
    assertFalse(larger.isAlive());
    assertEquals(Optional.of("built"), built.get());
  }

  @Test
  public void aStackOverflowInABuildFailsTheRecordAndOtherErrorsOfTheJvmPass() throws Exception {
    // A deep schema may overflow the stack: the record fails, named. An out of memory is the JVM's.
    CountingClient client = new CountingClient();
    client.provenance = new SchemaProvenance(SUBJECT, Arrays.asList(
        new ProvenanceVersion(1, client.writer, "STRUCT", Collections.emptyList()),
        new ProvenanceVersion(3, client.readerId, "STRUCT", Collections.emptyList())));
    ProvenanceProjector<String> projector = new ProvenanceProjector<>(client, 10, -1);
    SchemaId id = new SchemaId(AvroSchema.TYPE, client.writer, (String) null);
    SerializationException e = assertThrows(SerializationException.class, () ->
        projector.project(SUBJECT, id, client.writerSchema, client.reader, mapping -> {
          throw new StackOverflowError();
        }));
    assertTrue(e.getMessage(), e.getMessage().contains("StackOverflowError"));
    assertThrows(OutOfMemoryError.class, () ->
        projector.project(SUBJECT, id, client.writerSchema, client.reader, mapping -> {
          throw new OutOfMemoryError();
        }));
  }

  @Test
  public void aWriterNamedByGuidIsAskedAboutByItsId() throws Exception {
    CountingClient client = new CountingClient();
    ProvenanceProjector<String> projector = new ProvenanceProjector<>(client, 10, -1);
    SchemaId byGuid = new SchemaId(AvroSchema.TYPE, null,
        client.getGuid(SUBJECT, client.writerSchema));
    for (int record = 0; record < 2; record++) {
      projector.project(SUBJECT, byGuid, client.writerSchema, client.reader, m -> "built");
    }
    assertEquals(1, client.asked);
    assertEquals(client.writer, client.lastWriterId);
  }

  @Test
  public void aWriterNamedByGuidOfNoVersionFallsBack() throws Exception {
    CountingClient client = new CountingClient();
    ParsedSchema foreign = new AvroSchema("\"boolean\"");
    client.register("other-value", foreign);
    ProvenanceProjector<String> projector = new ProvenanceProjector<>(client, 10, -1);
    Optional<String> built = projector.project(SUBJECT,
        new SchemaId(AvroSchema.TYPE, null, client.getGuid("other-value", foreign)), foreign,
        client.reader, m -> "built");
    assertFalse(built.isPresent());
    assertEquals(0, client.asked);
  }

  @Test
  public void aWriterIdUnderNoVersionIsMatchedByStructure() throws Exception {
    CountingClient client = new CountingClient();
    client.rejectsForeignWriters = true;
    // The writer's own schema is the subject's first version with other metadata on it.
    ParsedSchema withMetadata = client.writerSchema.copy(
        new Metadata(null, Collections.singletonMap("owner", "x"), null), null);
    int foreign = client.register("other-value", withMetadata);
    ProvenanceProjector<String> projector = new ProvenanceProjector<>(client, 10, -1);
    projector.project(SUBJECT, new SchemaId(AvroSchema.TYPE, foreign, (String) null),
        withMetadata, client.reader, m -> "built");
    assertEquals(2, client.asked);
    assertEquals(client.writer, client.lastWriterId);
  }

  private static boolean parked(Thread thread) {
    return thread.getState() == Thread.State.WAITING
        || thread.getState() == Thread.State.TIMED_WAITING;
  }

  private static void ask(ProvenanceProjector<String> projector, CountingClient client)
      throws Exception {
    ask(projector, client, client.writer);
  }

  private static void ask(ProvenanceProjector<String> projector, CountingClient client,
      int writerId) throws Exception {
    SchemaId id = new SchemaId(AvroSchema.TYPE, writerId, (String) null);
    Optional<String> built = projector.project(SUBJECT, id, client.writerSchema, client.reader, mapping -> "built");
    assertFalse(built.isPresent());
  }

  // Records what it is asked; fails as set, or answers that provenance is unavailable.
  private static final class RecordingStrategy implements ProvenanceStrategy {

    SchemaRegistryClient client;
    List<Object> lastRequest;
    // Thrown unchecked, as a strategy written without checked exceptions may throw anything.
    Throwable failure;
    boolean returnsNull;
    // Where set, a writer id under no version of the subject there is unknown.
    CountingClient knownIn;
    int asked;

    @Override
    public void configure(Map<String, ?> configs) {
    }

    @Override
    public SchemaProvenance provenance(SchemaRegistryClient client, String subject, int fromId,
        int toId) {
      asked++;
      this.client = client;
      lastRequest = Arrays.asList(subject, fromId, toId);
      try {
        if (knownIn != null && !knownIn.idsOf(subject).contains(fromId)) {
          throw new ProvenanceUnknownWriterException("not a version");
        }
      } catch (IOException | RestClientException e) {
        throw new IllegalStateException(e);
      }
      if (failure != null) {
        throw ProvenanceProjectorTest.<RuntimeException>uncheckedOf(failure);
      }
      if (returnsNull) {
        return null;
      }
      throw new ProvenanceUnavailableException("no provenance here");
    }
  }

  @SuppressWarnings("unchecked")
  private static <E extends Throwable> E uncheckedOf(Throwable t) throws E {
    throw (E) t;
  }

  // Answers every provenance request as unavailable, or as set, counting how often it is asked.
  private static final class CountingClient extends MockSchemaRegistryClient {

    List<Integer> idsOf(String subject) throws IOException, RestClientException {
      List<Integer> ids = new ArrayList<>();
      for (int version : getAllVersions(subject)) {
        ids.add(getSchemaMetadata(subject, version).getId());
      }
      return ids;
    }

    final ParsedSchema writerSchema = new AvroSchema("\"int\"");
    final ParsedSchema reader = new AvroSchema("\"long\"");
    final int writer;
    final int otherWriter;
    final int readerId;
    int asked;
    int lastWriterId;
    int lastReaderId;
    int lastReaderVersion;
    boolean rejectsForeignWriters;
    // As a client implementing only the basic lookups, without soft-deleted versions.
    boolean listsDeletedVersions = true;
    RestClientException failure;
    RestClientException schemaByIdFailure;
    SchemaProvenance provenance;
    // Holds every request until released, counting them across threads.
    CountDownLatch gate;
    final AtomicInteger askedAtOnce = new AtomicInteger();

    CountingClient() throws Exception {
      writer = register(SUBJECT, writerSchema);
      otherWriter = register(SUBJECT, new AvroSchema("\"string\""));
      readerId = register(SUBJECT, reader);
    }

    @Override
    public List<Integer> getAllVersions(String subject, boolean lookupDeletedSchema)
        throws IOException, RestClientException {
      if (!listsDeletedVersions) {
        throw new UnsupportedOperationException();
      }
      return super.getAllVersions(subject, lookupDeletedSchema);
    }

    @Override
    public SchemaProvenance getProvenanceById(String subject, int fromId, int toId,
        boolean includeInterior)
        throws IOException, RestClientException {
      asked++;
      askedAtOnce.incrementAndGet();
      if (gate != null) {
        try {
          gate.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
      lastWriterId = fromId;
      lastReaderId = toId;
      if (rejectsForeignWriters && !idsOf(subject).contains(fromId)) {
        throw new RestClientException("not a version", 404, 40411);
      }
      if (failure != null) {
        throw failure;
      }
      if (provenance != null) {
        return provenance;
      }
      throw new UnsupportedOperationException("no provenance here");
    }

    @Override
    public ParsedSchema getSchemaBySubjectAndId(String subject, int id)
        throws IOException, RestClientException {
      if (schemaByIdFailure != null) {
        throw schemaByIdFailure;
      }
      return super.getSchemaBySubjectAndId(subject, id);
    }

    @Override
    public SchemaProvenance getProvenanceToVersion(String subject, int fromId, int toVersion,
        boolean includeInterior)
        throws IOException, RestClientException {
      asked++;
      lastWriterId = fromId;
      lastReaderVersion = toVersion;
      if (failure != null) {
        throw failure;
      }
      if (provenance != null) {
        return provenance;
      }
      throw new UnsupportedOperationException("no provenance here");
    }
  }

  @Test
  public void aDisabledSubjectIsAskedAgainForAPairNotReadSinceOrAfterTheTtl() {
    Answers answers = new Answers(ProvenanceAlgorithm.DISABLED);
    FakeTicker ticker = new FakeTicker();
    ProvenanceProjector<String> projector = registryProjector(answers, 300, ticker);
    for (int i = 0; i < 3; i++) {
      assertFalse(asks(projector, 1));
    }
    assertEquals(1, answers.asked.get());
    // A new version brings a pair not read since: the subject may have become enabled.
    assertFalse(asks(projector, 2));
    assertEquals(2, answers.asked.get());
    assertFalse(asks(projector, 1));
    assertFalse(asks(projector, 2));
    assertEquals(2, answers.asked.get());
    // After the TTL, every pair is asked about again.
    ticker.advance(300);
    assertFalse(asks(projector, 1));
    assertEquals(3, answers.asked.get());
  }

  @Test
  public void subjectsAskedAboutAtOnceAreAskedAboutOnce() throws Exception {
    // The first records of a subject, arriving together, share one question.
    Answers answers = new Answers(ProvenanceAlgorithm.DISABLED);
    answers.gate = new CountDownLatch(1);
    ProvenanceProjector<String> projector = registryProjector(answers, 300, new FakeTicker());
    List<Throwable> failures = new CopyOnWriteArrayList<>();
    List<Thread> askers = new ArrayList<>();
    for (int i = 0; i < 4; i++) {
      Thread asker = new Thread(() -> {
        try {
          assertFalse(asks(projector, 1));
        } catch (Throwable e) {
          failures.add(e);
        }
      });
      askers.add(asker);
      asker.start();
    }
    // Released only once all four wait, one on the question and three on it.
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (!askers.stream().allMatch(ProvenanceProjectorTest::waiting)
        && System.nanoTime() < deadline) {
      Thread.onSpinWait();
    }
    assertTrue("not every asker waited", askers.stream().allMatch(ProvenanceProjectorTest::waiting));
    answers.gate.countDown();
    for (Thread asker : askers) {
      asker.join(10_000);
      assertFalse("an asker did not finish", asker.isAlive());
    }
    assertTrue(failures.toString(), failures.isEmpty());
    assertEquals(1, answers.asked.get());
  }

  @Test
  public void aSlowQuestionHoldsUpNoOtherSubject() throws Exception {
    // "Aa" and "BB" share a hash code: subjects that would share a lock stripe still ask apart.
    Answers answers = new Answers(ProvenanceAlgorithm.DISABLED);
    answers.gate = new CountDownLatch(1);
    answers.gated = "Aa";
    ProvenanceProjector<String> projector = registryProjector(answers, 300, new FakeTicker());
    List<Throwable> failures = new CopyOnWriteArrayList<>();
    Thread slow = new Thread(() -> {
      try {
        assertFalse(projector.readsByProvenance("Aa", new SchemaId(AvroSchema.TYPE, 1,
            (String) null), null, READER));
      } catch (Throwable e) {
        failures.add(e);
      }
    });
    slow.start();
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (!(answers.asked.get() == 1 && waiting(slow)) && System.nanoTime() < deadline) {
      Thread.onSpinWait();
    }
    assertTrue("the slow question did not start", waiting(slow));
    Thread other = new Thread(() -> {
      try {
        assertFalse(projector.readsByProvenance("BB", new SchemaId(AvroSchema.TYPE, 1,
            (String) null), null, READER));
      } catch (Throwable e) {
        failures.add(e);
      }
    });
    other.start();
    other.join(10_000);
    boolean otherFinished = !other.isAlive();
    answers.gate.countDown();
    slow.join(10_000);
    assertTrue("another subject waited on the slow question", otherFinished);
    assertFalse("the slow question did not finish", slow.isAlive());
    assertTrue(failures.toString(), failures.isEmpty());
    assertEquals(2, answers.asked.get());
  }

  @Test
  public void aDisabledSubjectRidesThroughARegistryOutageForThePairsItRead() {
    Answers answers = new Answers(ProvenanceAlgorithm.DISABLED);
    FakeTicker ticker = new FakeTicker();
    ProvenanceProjector<String> projector = registryProjector(answers, 300, ticker);
    assertFalse(asks(projector, 1));

    // Unreachable: a new pair may be a version since enabled, so it fails rather than be read.
    answers.failure = new ProvenanceRetriableException("down");
    assertThrows(SerializationException.class, () -> asks(projector, 2));
    assertEquals(2, answers.asked.get());
    // Within the back-off nothing is asked: a pair read before reads by the last answer, another
    // fails at once.
    assertFalse(asks(projector, 1));
    assertThrows(SerializationException.class, () -> asks(projector, 2));
    assertEquals(2, answers.asked.get());

    // Past the TTL, a pair read before is asked about again, once per back-off, and still read.
    ticker.advance(300);
    assertFalse(asks(projector, 1));
    assertFalse(asks(projector, 1));
    assertEquals(3, answers.asked.get());
    ticker.advance(ProvenanceProjector.BACKOFF_SEC);
    assertFalse(asks(projector, 1));
    assertEquals(4, answers.asked.get());
    // Until another TTL has passed since the last answer.
    ticker.advance(300 - ProvenanceProjector.BACKOFF_SEC);
    assertThrows(SerializationException.class, () -> asks(projector, 1));
  }

  @Test
  public void aSubjectKeepsAtMostTheCacheSizeOfPairs() {
    // provenance.cache.size bounds a subject's pairs too: an evicted pair is asked about again,
    // and fails during an outage, as a pair never read does.
    Answers answers = new Answers(ProvenanceAlgorithm.DISABLED);
    ProvenanceProjector<String> projector = new ProvenanceProjector<>(
        new MockSchemaRegistryClient(), 2, 300, answers, new ProvenanceReaderMarks(), true,
        new FakeTicker());
    for (int writerId = 1; writerId <= 3; writerId++) {
      assertFalse(asks(projector, writerId));
    }
    assertEquals(3, answers.asked.get());
    assertFalse(asks(projector, 3));
    assertEquals(3, answers.asked.get());
    answers.failure = new ProvenanceRetriableException("down");
    assertThrows(SerializationException.class, () -> asks(projector, 1));
  }

  @Test
  public void allSubjectsPairsShareTheCacheSize() {
    // provenance.cache.size bounds the pairs of every subject together, not each subject's.
    Answers answers = new Answers(ProvenanceAlgorithm.DISABLED);
    ProvenanceProjector<String> projector = new ProvenanceProjector<>(
        new MockSchemaRegistryClient(), 2, 300, answers, new ProvenanceReaderMarks(), true,
        new FakeTicker());
    assertFalse(asks(projector, "a", 1));
    assertFalse(asks(projector, "a", 2));
    assertFalse(asks(projector, "b", 1));
    assertEquals(3, answers.asked.get());
    // Both subjects' answers are still fresh, but a's first pair was evicted.
    assertFalse(asks(projector, "b", 1));
    assertEquals(3, answers.asked.get());
    assertFalse(asks(projector, "a", 1));
    assertEquals(4, answers.asked.get());
  }

  @Test
  public void aFailureNotForNowIsAskedAboutOncePerBackOffAndNeverAnsweredStale() {
    Answers answers = new Answers(ProvenanceAlgorithm.DISABLED);
    FakeTicker ticker = new FakeTicker();
    ProvenanceProjector<String> projector = registryProjector(answers, 300, ticker);
    assertFalse(asks(projector, 1));

    // An older registry, say: every record fails, but only one question per back-off is sent.
    answers.failure = new ProvenanceRejectedException("predates");
    assertThrows(SerializationException.class, () -> asks(projector, 2));
    assertThrows(SerializationException.class, () -> asks(projector, 2));
    assertEquals(2, answers.asked.get());
    // A pair still answered fresh reads as answered.
    assertFalse(asks(projector, 1));

    // Past the TTL, a pair read before is not read by the last answer after such a failure.
    ticker.advance(300);
    assertThrows(SerializationException.class, () -> asks(projector, 1));
    assertThrows(SerializationException.class, () -> asks(projector, 1));
    assertEquals(3, answers.asked.get());
    ticker.advance(ProvenanceProjector.BACKOFF_SEC);
    assertThrows(SerializationException.class, () -> asks(projector, 1));
    assertEquals(4, answers.asked.get());
  }

  @Test
  public void anAuthFailureIsBackedOffAndKeepsItsType() {
    Answers answers = new Answers(ProvenanceAlgorithm.DISABLED);
    answers.failure = new AuthorizationException("no");
    ProvenanceProjector<String> projector = registryProjector(answers, 300, new FakeTicker());
    assertThrows(AuthorizationException.class, () -> asks(projector, 1));
    assertThrows(AuthorizationException.class, () -> asks(projector, 1));
    assertEquals(1, answers.asked.get());
  }

  @Test
  public void anInterruptBacksNothingOff() {
    Answers answers = new Answers(ProvenanceAlgorithm.DISABLED);
    answers.failure = new ProvenanceRetriableException("stopped", new InterruptedException());
    ProvenanceProjector<String> projector = registryProjector(answers, 300, new FakeTicker());
    assertThrows(SerializationException.class, () -> asks(projector, 1));
    answers.failure = null;
    assertFalse(asks(projector, 1));
    assertEquals(2, answers.asked.get());
  }

  @Test
  public void theLargestTtlIsAccepted() {
    // The outage grace is twice the TTL, which must not overflow.
    Answers answers = new Answers(ProvenanceAlgorithm.DISABLED);
    ProvenanceProjector<String> projector =
        registryProjector(answers, Integer.MAX_VALUE, new FakeTicker());
    assertFalse(asks(projector, 1));
  }

  @Test
  public void aReaderPinnedToAnotherVersionIsANewPair() {
    // Equal schemas pinned to two versions: provenance may pair a record with each differently.
    Answers answers = new Answers(ProvenanceAlgorithm.DISABLED);
    ProvenanceProjector<String> projector = registryProjector(answers, 300, new FakeTicker());
    SchemaId writer = new SchemaId(AvroSchema.TYPE, 1, (String) null);
    for (int version : new int[] {1, 3, 1, 3}) {
      ParsedSchema pinned = projector.readerSchemas(
          w -> ReaderSchema.of(READER, SUBJECT, version)).apply(READER);
      assertFalse(projector.readsByProvenance(SUBJECT, writer, null, pinned));
    }
    assertEquals(2, answers.asked.get());
  }

  @Test
  public void anInterruptFailsTheRecordRatherThanReadItByTheLastAnswer() {
    Answers answers = new Answers(ProvenanceAlgorithm.DISABLED);
    ProvenanceProjector<String> projector = registryProjector(answers, 300, new FakeTicker());
    assertFalse(asks(projector, 1));
    answers.failure = new ProvenanceRetriableException("stopped", new InterruptedException());
    assertThrows(SerializationException.class, () -> asks(projector, 2));
  }

  @Test
  public void anAuthFailureOrARefusalIsNeverAnsweredFromTheLastAnswer() {
    for (RuntimeException failure : new RuntimeException[] {
        new AuthorizationException("no"), new ProvenanceRejectedException("predates")}) {
      Answers answers = new Answers(ProvenanceAlgorithm.DISABLED);
      FakeTicker ticker = new FakeTicker();
      ProvenanceProjector<String> projector = registryProjector(answers, 300, ticker);
      assertFalse(asks(projector, 1));
      answers.failure = failure;
      assertThrows(RuntimeException.class, () -> asks(projector, 2));
    }
  }

  @Test
  public void anEnabledSubjectIsNeverAskedAgainHoweverSmallTheCache() {
    Answers answers = new Answers(ProvenanceAlgorithm.ENABLED);
    ProvenanceProjector<String> projector = new ProvenanceProjector<>(
        new MockSchemaRegistryClient(), 1, 300, answers, new ProvenanceReaderMarks(), true,
        new FakeTicker());
    for (String subject : Arrays.asList("a", "b", "c", "a", "b")) {
      assertTrue(projector.readsByProvenance(subject, new SchemaId(AvroSchema.TYPE, 1,
          (String) null), null, READER));
    }
    assertEquals(3, answers.asked.get());
  }

  private static final ParsedSchema READER = new AvroSchema("\"string\"");

  // Whether the subject reads by provenance for a record of schema id writerId.
  private static boolean asks(ProvenanceProjector<String> projector, int writerId) {
    return projector.readsByProvenance(SUBJECT, new SchemaId(AvroSchema.TYPE, writerId,
        (String) null), null, READER);
  }

  private static boolean asks(ProvenanceProjector<String> projector, String subject,
      int writerId) {
    return projector.readsByProvenance(subject, new SchemaId(AvroSchema.TYPE, writerId,
        (String) null), null, READER);
  }

  private static ProvenanceProjector<String> registryProjector(Answers answers, int ttlSec,
      FakeTicker ticker) {
    return new ProvenanceProjector<>(new MockSchemaRegistryClient(), 10, ttlSec, answers,
        new ProvenanceReaderMarks(), true, ticker);
  }

  private static boolean waiting(Thread thread) {
    return parked(thread) || thread.getState() == Thread.State.BLOCKED;
  }

  // Says what it is set to, counting questions, after a gate if set (for the gated subject only,
  // if one is set), or fails as set.
  private static final class Answers implements ProvenanceStrategy {
    final AtomicInteger asked = new AtomicInteger();
    final ProvenanceAlgorithm answer;
    volatile CountDownLatch gate;
    volatile String gated;
    volatile RuntimeException failure;

    Answers(ProvenanceAlgorithm answer) {
      this.answer = answer;
    }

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
      asked.incrementAndGet();
      if (gate != null && (gated == null || gated.equals(subject))) {
        try {
          gate.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
      if (failure != null) {
        throw failure;
      }
      return answer;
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
}
