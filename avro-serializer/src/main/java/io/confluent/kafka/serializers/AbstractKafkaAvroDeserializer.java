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

import com.fasterxml.jackson.databind.JsonNode;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.ParsedSchemaAndValue;
import io.confluent.kafka.schemaregistry.rules.RuleResult;
import io.confluent.kafka.schemaregistry.client.rest.entities.Metadata;
import io.confluent.kafka.schemaregistry.client.rest.entities.RuleMode;
import io.confluent.kafka.schemaregistry.rules.RulePhase;
import io.confluent.kafka.serializers.provenance.ProvenanceProjector;
import io.confluent.kafka.serializers.provenance.ProvenanceReaderMarks;
import io.confluent.kafka.serializers.provenance.ReaderSchema;
import io.confluent.kafka.serializers.schema.id.SchemaIdDeserializer;
import io.confluent.kafka.serializers.schema.id.SchemaId;
import java.io.InterruptedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;
import org.apache.avro.AvroTypeException;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericContainer;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.DatumReader;
import org.apache.avro.io.DecoderFactory;

import org.apache.avro.specific.SpecificData;
import org.apache.avro.specific.SpecificDatumReader;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.common.errors.InvalidConfigurationException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.avro.reflect.ReflectData;
import org.apache.avro.reflect.ReflectDatumReader;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Map;

import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.avro.AvroSchemaProvider;
import io.confluent.kafka.schemaregistry.avro.AvroSchemaUtils;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.header.Headers;

public abstract class AbstractKafkaAvroDeserializer extends AbstractKafkaSchemaSerDe {
  private final DecoderFactory decoderFactory = DecoderFactory.get();
  protected volatile boolean useSpecificAvroReader = false;
  protected Schema specificAvroReaderSchema = null;
  protected volatile boolean avroReflectionAllowNull = false;
  protected volatile boolean avroUseLogicalTypeConverters = false;
  protected boolean avroFailOnTrailingData = false;
  private volatile ReflectionClassTrust reflectionClassTrust = new ReflectionClassTrust();
  private final Cache<SubjectSchemaId, Schema> readerSchemaCache;
  private final Cache<DatumReaderKey, DatumReader<?>> datumReaderCache;

  public AbstractKafkaAvroDeserializer() {
    // Key by the subject and writer schema id (see SubjectSchemaId), not by schema object
    // identity, so that content-identical schemas arriving as distinct instances share an entry.
    readerSchemaCache = CacheBuilder.newBuilder()
        .maximumSize(DEFAULT_CACHE_CAPACITY)
        .build();
    datumReaderCache = CacheBuilder.newBuilder()
        .maximumSize(DEFAULT_CACHE_CAPACITY)
        .build();
  }

  private volatile ProvenanceProjector<AvroProvenanceProjection> provenanceProjector;
  // Which readers were pinned or derived: kept for the deserializer's life, as a reset during a
  // read must not unmark its reader.
  private final ProvenanceReaderMarks provenanceReaderMarks = new ProvenanceReaderMarks();

  /**
   * {@code readers} as a reader function, with any registered id a reader comes with used for
   * provenance instead of being looked up.
   */
  protected Function<ParsedSchema, ParsedSchema> readerSchemas(
      Function<ParsedSchema, ReaderSchema> readers) {
    // Without provenance a pin means nothing: read with the caller's schema as given.
    if (!provenanceEnabled) {
      return writer -> {
        ReaderSchema reader = readers.apply(writer);
        return reader != null ? reader.getSchema() : null;
      };
    }
    return provenanceProjector().readerSchemas(readers);
  }

  // A class's schema as a reader, built once; for provenance, marked as derived from the class.
  // Bounded: each value holds its key, so weak keys alone would never let one go.
  private final Cache<Schema, AvroSchema> classReaders =
      CacheBuilder.newBuilder().weakKeys().maximumSize(DEFAULT_CACHE_CAPACITY).build();
  // Any other reader schema passed in, wrapped once while provenance is on. Weak values: a
  // wrapper lasts while provenance's cache keys by it, so a schema parsed per record keeps none.
  private final Cache<Schema, AvroSchema> textReaders = CacheBuilder.newBuilder().weakKeys()
      .weakValues().maximumSize(DEFAULT_CACHE_CAPACITY).build();

  /**
   * {@code schema}, a generated or reflected class's, as a reader. Its text leaves out what a
   * version adds besides — metadata, rules — so for provenance it is the latest version it equals.
   */
  private AvroSchema classReader(Schema schema) {
    // Without provenance a reader needs no identity of its own: one per read, as before it.
    if (!provenanceEnabled) {
      return new AvroSchema(schema);
    }
    // A hit without the lock computeIfAbsent takes on every call.
    AvroSchema known = classReaders.getIfPresent(schema);
    if (known != null) {
      return known;
    }
    // The projector first: a load holding the cache's lock must not wait for the monitor a reset,
    // invalidating the cache, holds.
    ProvenanceProjector<AvroProvenanceProjection> projector = provenanceProjector();
    return classReaders.asMap().computeIfAbsent(schema,
        s -> (AvroSchema) projector.derivedReader(new AvroSchema(s)));
  }

  // The configured class's schema, or a generated class's own passed in, is a class reader; any
  // other schema is the caller's own text.
  private AvroSchema readerOf(Schema readerSchema) {
    if (readerSchema == null) {
      return null;
    }
    if (!provenanceEnabled) {
      return new AvroSchema(readerSchema);
    }
    AvroSchema known = classReaders.getIfPresent(readerSchema);
    if (known != null) {
      return known;
    }
    if (readerSchema == specificAvroReaderSchema || isClassSchema(readerSchema)) {
      return classReader(readerSchema);
    }
    // One instance per schema passed in: provenance keys its cache by the reader, whose hash
    // and equality walk the whole schema unless it is the same instance.
    return textReaders.asMap().computeIfAbsent(readerSchema, AvroSchema::new);
  }

  // A reader function's class schema is a class reader too, unless its registered id or version
  // came with it.
  private AvroSchema readerOf(AvroSchema reader) {
    if (reader == null || !provenanceEnabled) {
      return reader;
    }
    boolean bare = reader.metadata() == null && reader.ruleSet() == null;
    return bare && !provenanceProjector().isPinned(reader) && isClassSchema(reader.rawSchema())
        ? classReader(reader.rawSchema()) : reader;
  }

  private boolean isClassSchema(Schema schema) {
    if (schema.getType() != Schema.Type.RECORD) {
      return false;
    }
    if (useSpecificAvroReader) {
      Class<?> type = SpecificData.get().getClass(schema);
      return type != null && schema.equals(SpecificData.get().getSchema(type));
    }
    if (useSchemaReflection) {
      // As this deserializer reflects: allow-null makes every field nullable.
      ReflectData reflect =
          AvroSchemaUtils.getReflectData(avroUseLogicalTypeConverters, avroReflectionAllowNull);
      Class<?> type = reflect.getClass(schema);
      return type != null && schema.equals(reflect.getSchema(type));
    }
    return false;
  }

  /**
   * Forgets the projector, and the class readers built with it: they belong to the configuration
   * they were built under. Under the lock the projector is built under.
   */
  private synchronized void resetProvenance() {
    provenanceProjector = null;
    classReaders.invalidateAll();
    textReaders.invalidateAll();
  }

  @Override
  protected boolean readsByProvenance() {
    return true;
  }

  // Created on first use, once the deserializer is configured, and only once: it holds the ids
  // readers were supplied with and which readers a class derived.
  private ProvenanceProjector<AvroProvenanceProjection> provenanceProjector() {
    ProvenanceProjector<AvroProvenanceProjection> projector = provenanceProjector;
    if (projector == null) {
      synchronized (this) {
        projector = provenanceProjector;
        if (projector == null) {
          projector = new ProvenanceProjector<>(schemaRegistry, provenanceCacheSize,
              provenanceCacheTtlSec, provenanceStrategy, provenanceReaderMarks,
              provenanceFromRegistry);
          provenanceProjector = projector;
        }
      }
    }
    return projector;
  }

  protected void configure(KafkaAvroDeserializerConfig config) {
    configure(config, null);
  }

  /**
   * Sets properties for this deserializer without overriding the schema registry client itself.
   * Useful for testing, where a mock client is injected.
   */
  protected void configure(KafkaAvroDeserializerConfig config,  Class<?> type) {
    configureClientProperties(config, new AvroSchemaProvider());
    useSpecificAvroReader = config
        .getBoolean(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG);

    if (useSpecificAvroReader && type != null) {
      try {
        specificAvroReaderSchema = ((SpecificRecord)type.getDeclaredConstructor().newInstance())
                .getSchema();
      } catch (Exception e) {
        throw new ConfigException(
          String.format(
            "Error getting specificAvroReaderSchema from '%s'",
            type.getName()
          ),
          e
        );
      }
    }

    avroReflectionAllowNull = config
        .getBoolean(KafkaAvroDeserializerConfig.AVRO_REFLECTION_ALLOW_NULL_CONFIG);
    avroUseLogicalTypeConverters = config
        .getBoolean(KafkaAvroDeserializerConfig.AVRO_USE_LOGICAL_TYPE_CONVERTERS_CONFIG);
    avroFailOnTrailingData = config
        .getBoolean(KafkaAvroDeserializerConfig.AVRO_FAIL_ON_TRAILING_DATA_CONFIG);
    reflectionClassTrust = new ReflectionClassTrust(
        config.getList(KafkaAvroDeserializerConfig.AVRO_TRUSTED_CLASSES_CONFIG),
        config.getList(KafkaAvroDeserializerConfig.AVRO_TRUSTED_PACKAGES_CONFIG));
    // Readers cached under an earlier configuration were checked against its settings
    readerSchemaCache.invalidateAll();
    datumReaderCache.invalidateAll();
    // Last, once every flag a projection and its reader are built under is set: one built by a read
    // in between would keep the old ones.
    resetProvenance();
  }

  protected KafkaAvroDeserializerConfig deserializerConfig(Map<String, ?> props) {
    return new KafkaAvroDeserializerConfig(props);
  }

  protected KafkaAvroDeserializerConfig deserializerConfig(Properties props) {
    return new KafkaAvroDeserializerConfig(props);
  }

  /**
   * Deserializes the payload without including schema information for primitive types, maps, and
   * arrays. Just the resulting deserialized object is returned.
   *
   * <p>This behavior is the norm for Decoders/Deserializers.
   *
   * @param payload serialized data
   * @return the deserialized object
   */
  protected Object deserialize(byte[] payload) throws SerializationException {
    return deserialize(null, isKey, payload, specificAvroReaderSchema);
  }

  protected Object deserialize(Headers headers, byte[] payload) throws SerializationException {
    return deserialize(null, isKey, headers, payload, specificAvroReaderSchema);
  }

  /**
   * Just like single-parameter version but accepts an Avro schema to use for reading
   *
   * @param payload      serialized data
   * @param readerSchema schema to use for Avro read (optional, enables Avro projection)
   * @return the deserialized object
   */
  protected Object deserialize(byte[] payload, Schema readerSchema) throws SerializationException {
    return deserialize(null, isKey, payload, readerSchema);
  }

  protected Object deserialize(
      Headers headers, byte[] payload, Schema readerSchema) throws SerializationException {
    return deserialize(null, isKey, headers, payload, readerSchema);
  }

  protected Object deserialize(String topic, Boolean isKey, byte[] payload, Schema readerSchema)
      throws SerializationException {
    return deserialize(topic, isKey, null, payload, readerSchema);
  }

  protected Object deserialize(String topic, Boolean isKey, Headers headers,
      byte[] payload, Schema readerSchema) throws SerializationException {
    return deserializeBuffer(topic, isKey, headers,
        payload == null ? null : ByteBuffer.wrap(payload), readerSchema);
  }

  protected Object deserializeBuffer(String topic, Boolean isKey, Headers headers,
      ByteBuffer payload, Schema readerSchema) throws SerializationException {
    if (schemaRegistry == null) {
      throw new InvalidConfigurationException(
          "SchemaRegistryClient not found. You need to configure the deserializer "
              + "or use deserializer constructor with SchemaRegistryClient.");
    }
    if (payload == null) {
      return null;
    }

    DeserializationContext context =
        new DeserializationContext(topic, isKey, headers, payload, false);
    return context.read(context.schemaFromRegistry(), readerOf(readerSchema));
  }

  private Integer schemaVersion(String topic,
                                boolean isKey,
                                SchemaId id,
                                String subject,
                                AvroSchema schema,
                                Object result) {
    try {
      Integer version = null;
      AvroSchema subjectSchema = (AvroSchema) getSchemaBySchemaId(subject, id);
      Metadata metadata = subjectSchema.metadata();
      if (metadata != null) {
        version = metadata.getConfluentVersionNumber();
      }
      if (version == null) {
        version = schemaRegistry.getVersion(subject, subjectSchema);
      }
      return version;
    } catch (InterruptedIOException e) {
      String errorMessage = "Error retrieving Avro "
          + getSchemaType(isKey)
          + " schema version for id "
          + id;
      throw new TimeoutException(errorMessage, e);
    } catch (IOException e) {
      throw new SerializationException("Error retrieving Avro "
          + getSchemaType(isKey)
          + " schema version for id "
          + id, e);
    } catch (RestClientException e) {
      String errorMessage = "Error retrieving Avro "
          + getSchemaType(isKey)
          + " schema version for id "
          + id;
      throw toKafkaException(e, errorMessage);
    }
  }

  private String subjectName(String topic, boolean isKey, AvroSchema schemaFromRegistry) {
    return getSubjectName(topic, isKey, null, schemaFromRegistry);
  }

  /**
   * Deserializes the payload and includes schema information, with version information from the
   * schema registry embedded in the schema.
   *
   * @param payload the serialized data
   * @return a GenericContainer with the schema and data, either as a {@link NonRecordContainer},
   *     {@link org.apache.avro.generic.GenericRecord}, or {@link SpecificRecord}
   */
  protected GenericContainerWithVersion deserializeWithSchemaAndVersion(
      String topic, boolean isKey, byte[] payload)
      throws SerializationException, InvalidConfigurationException {
    return deserializeWithSchemaAndVersion(topic, isKey, null, payload);
  }

  protected GenericContainerWithVersion deserializeWithSchemaAndVersion(
      String topic, boolean isKey, Headers headers, byte[] payload)
      throws SerializationException, InvalidConfigurationException {
    return deserializeWithSchemaAndVersion(topic, isKey, headers, payload, (Schema) null);
  }

  protected GenericContainerWithVersion deserializeWithSchemaAndVersion(
      String topic, boolean isKey, Headers headers, byte[] payload, Schema readerSchema)
      throws SerializationException, InvalidConfigurationException {
    return deserializeWithSchemaAndVersion(
        topic, isKey, headers, payload,
        writerAvroSchema -> readerOf(readerSchema));
  }

  protected GenericContainerWithVersion deserializeWithSchemaAndVersion(
      String topic, boolean isKey, Headers headers, byte[] payload,
      Function<ParsedSchema, ParsedSchema> writerToReaderSchemaFunc)
      throws SerializationException, InvalidConfigurationException {
    return deserializeWithSchemaAndVersion(
        topic, isKey, headers, payload, writerToReaderSchemaFunc, false);
  }

  protected GenericContainerWithVersion deserializeWithSchemaAndVersion(
      String topic, boolean isKey, Headers headers, byte[] payload,
      Function<ParsedSchema, ParsedSchema> writerToReaderSchemaFunc,
      boolean includeRuleResults)
      throws SerializationException, InvalidConfigurationException {
    // Even if the caller requests schema & version, if the payload is null we cannot include it.
    // The caller must handle this case.
    if (payload == null) {
      return null;
    }

    // Annotate the schema with the version. Note that we only do this if the schema +
    // version are requested, i.e. in Kafka Connect converters. This is critical because that
    // code *will not* rely on exact schema equality. Regular deserializers *must not* include
    // this information because it would return schemas which are not equivalent.
    //
    // Note, however, that we also do not fill in the connect.version field. This allows the
    // Converter to let a version provided by a Kafka Connect source take priority over the
    // schema registry's ordering (which is implicit by auto-registration time rather than
    // explicit from the Connector).
    DeserializationContext context =
        new DeserializationContext(topic, isKey, headers, ByteBuffer.wrap(payload),
            includeRuleResults);
    AvroSchema schema = context.schemaForDeserialize();
    AvroSchema readerAvroSchema = writerToReaderSchemaFunc != null
        ? readerOf((AvroSchema) writerToReaderSchemaFunc.apply(schema))
        : specificAvroReaderSchema != null
            ? classReader(specificAvroReaderSchema)
            : null;
    Object result = context.read(schema, readerAvroSchema);
    readerAvroSchema = context.getReaderSchema();

    Integer version = schemaVersion(topic, isKey, context.getSchemaId(),
        context.getSubject(), schema, result);
    SchemaId schemaId = context.getSchemaId();
    ParsedSchemaAndValue.SchemaInfo writerInfo = new ParsedSchemaAndValue.SchemaInfo(
        context.getSubject(),
        schemaId.getId(),
        version,
        schemaId.getGuid());
    List<RuleResult> ruleResults = context.getRuleResults() == null
        || context.getRuleResults().isEmpty()
        ? Collections.emptyList()
        : Collections.unmodifiableList(new ArrayList<>(context.getRuleResults()));
    if (readerAvroSchema.rawSchema().getType().equals(Schema.Type.RECORD)) {
      return new GenericContainerWithVersion(
          readerAvroSchema, (GenericContainer) result, version,
          writerInfo, schema, ruleResults);
    } else {
      return new GenericContainerWithVersion(
          readerAvroSchema, new NonRecordContainer(readerAvroSchema.rawSchema(), result), version,
          writerInfo, schema, ruleResults);
    }
  }

  protected DatumReader<?> getDatumReader(
      String subject, SchemaId writerSchemaId, Schema writerSchema, Schema readerSchema)
      throws ExecutionException {
    return getCachedDatumReader(subject, writerSchemaId, writerSchema, readerSchema, false);
  }

  /**
   * Returns the reader for a read. When {@code rawVariants} is true, the reader must decode each
   * variant as its raw record, without the variant conversion, since an encrypted variant holds
   * ciphertext until the READ rules have run; the deserializer converts the variants afterwards.
   * Otherwise this calls {@link #getDatumReader(String, SchemaId, Schema, Schema)}, so a subclass
   * overriding that method still supplies the reader for every other read.
   */
  protected DatumReader<?> getDatumReader(
      String subject, SchemaId writerSchemaId, Schema writerSchema, Schema readerSchema,
      boolean rawVariants)
      throws ExecutionException {
    return rawVariants
        ? getCachedDatumReader(subject, writerSchemaId, writerSchema, readerSchema, true)
        : getDatumReader(subject, writerSchemaId, writerSchema, readerSchema);
  }

  private DatumReader<?> getCachedDatumReader(
      String subject, SchemaId writerSchemaId, Schema writerSchema, Schema readerSchema,
      boolean rawVariants)
      throws ExecutionException {
    return checkCachedReader(datumReaderCache.get(
        new DatumReaderKey(subject, writerSchemaId, readerSchema, rawVariants),
        () -> createDatumReader(
            subject, writerSchemaId, writerSchema, readerSchema, rawVariants)));
  }

  // A cached reader may be used under another context class loader, which may resolve the
  // classes its schema names differently; the check remembers the loaders already checked
  private static DatumReader<?> checkCachedReader(DatumReader<?> reader) {
    if (reader instanceof SpecificDatumReader && !(reader instanceof ReflectDatumReader)) {
      AvroSchemaUtils.checkSpecificClasses(((SpecificDatumReader<?>) reader).getExpected());
    }
    return reader;
  }

  private DatumReader<?> createDatumReader(
      String subject, SchemaId writerSchemaId, Schema writerSchema, Schema readerSchema,
      boolean rawVariants) {
    return createDatumReader(
        subject, writerSchemaId, writerSchema, readerSchema, rawVariants, null);
  }

  /**
   * As {@link #createDatumReader(String, SchemaId, Schema, Schema, boolean)}; a generic reader of
   * a provenance rename builds its records under the caller's reader types, not the projection's
   * reader copy.
   */
  private DatumReader<?> createDatumReader(String subject, SchemaId writerSchemaId,
      Schema writerSchema, Schema readerSchema, boolean rawVariants,
      AvroProvenanceProjection projection) {
    Schema finalReaderSchema =
        getReaderSchema(subject, writerSchemaId, writerSchema, readerSchema);
    // A null writerSchema means there is no distinct writer schema (e.g. post-migration the data
    // is already in reader-schema form); read it as an identity against the reader schema.
    Schema finalWriterSchema = writerSchema != null ? writerSchema : finalReaderSchema;
    boolean writerSchemaIsPrimitive =
        AvroSchemaUtils.getPrimitiveSchemas().containsValue(finalWriterSchema);
    if (writerSchemaIsPrimitive) {
      return new GenericDatumReader<>(finalWriterSchema, finalReaderSchema,
          genericData(rawVariants, projection));
    } else if (useSchemaReflection) {
      return new ReflectDatumReader<>(finalWriterSchema, finalReaderSchema,
          AvroSchemaUtils.getReflectData(
              avroUseLogicalTypeConverters, avroReflectionAllowNull));
    } else if (useSpecificAvroReader) {
      // The reader schema may come from the registry, and Avro instantiates the classes it names
      AvroSchemaUtils.checkSpecificClasses(finalReaderSchema);
      return new SpecificDatumReader<>(finalWriterSchema, finalReaderSchema,
          AvroSchemaUtils.getSpecificDataForSchema(
              finalReaderSchema, avroUseLogicalTypeConverters));
    } else {
      return new GenericDatumReader<>(finalWriterSchema, finalReaderSchema,
          genericData(rawVariants, projection));
    }
  }

  private GenericData genericData(boolean rawVariants, AvroProvenanceProjection projection) {
    GenericData base = rawVariants
        ? AvroSchemaUtils.getGenericDataWithRawVariants()
        : AvroSchemaUtils.getGenericData(avroUseLogicalTypeConverters);
    return projection != null ? projection.dataFor(base) : base;
  }

  /**
   * Whether variants are decoded as raw records and converted after the READ rules have run.
   * A variant encrypted by a rule holds ciphertext until then, which the variant conversion
   * would reject while decoding.
   */
  private boolean readsVariantsRaw(AvroSchema schema) {
    if (!avroUseLogicalTypeConverters || useSchemaReflection || useSpecificAvroReader) {
      return false;
    }
    if (schema.ruleSet() == null || schema.ruleSet().getDomainRules().isEmpty()) {
      return false;
    }
    return AvroSchemaUtils.hasVariant(schema.rawSchema());
  }

  /**
   * Returns a BinaryDecoder that uses the given {@code bytes} as its source of data.
   * 
   * <p>Subclasses may override this method to supply a {@code reuse} BinaryDecoder
   * instance, for example, via a {@link ThreadLocal}, to eliminate per-record 
   * decoder allocation on high-throughput unmarshal paths.
   *
   * @param bytes  serialized payload after {@link DeserializationContext} processing.
   * @param start  the offset into the bytes.
   * @param length the number of bytes to read.
   * @param reuse  the BinaryDecoder to attempt to reuse. If null, a new instance is returned.
   * @return a BinaryDecoder positioned at {@code start}
   */
  protected BinaryDecoder getBinaryDecoder(
      byte[] bytes, int start, int length, BinaryDecoder reuse) {
    return decoderFactory.binaryDecoder(bytes, start, length, reuse);
  }

  /**
   * Normalizes the reader schema, puts the resolved schema into the cache. 
   * <li>
   * <ul>if the reader schema is provided, use the provided one</ul>
   * <ul>if the reader schema is cached for the writer schema full name, use the cached value</ul>
   * <ul>if the writer schema is primitive, use the writer one</ul>
   * <ul>if schema reflection is used, generate one from the class referred by writer schema</ul>
   * <ul>if generated classes are used, query the class referred by writer schema</ul>
   * <ul>otherwise use the writer schema</ul>
   * </li>
   */
  private Schema getReaderSchema(
      String subject, SchemaId writerSchemaId, Schema writerSchema, Schema readerSchema) {
    if (readerSchema != null) {
      return readerSchema;
    }
    SubjectSchemaId writerKey = new SubjectSchemaId(subject, writerSchemaId);
    readerSchema = readerSchemaCache.getIfPresent(writerKey);
    if (readerSchema != null) {
      return readerSchema;
    }
    boolean writerSchemaIsPrimitive =
        AvroSchemaUtils.getPrimitiveSchemas().containsValue(writerSchema);
    if (writerSchemaIsPrimitive) {
      readerSchema = writerSchema;
    } else if (useSchemaReflection) {
      readerSchema = getReflectionReaderSchema(writerSchema);
      readerSchemaCache.put(writerKey, readerSchema);
    } else if (useSpecificAvroReader) {
      readerSchema = getSpecificReaderSchema(writerSchema);
      readerSchemaCache.put(writerKey, readerSchema);
    } else {
      readerSchema = writerSchema;
    }
    return readerSchema;
  }

  private Schema getSpecificReaderSchema(Schema writerSchema) {
    return getSpecificReaderSchema(writerSchema, false);
  }

  private Schema getSpecificReaderSchema(Schema writerSchema, boolean allowFallback) {
    switch (writerSchema.getType()) {
      case ARRAY:
        Schema elementSchema = getSpecificReaderSchema(writerSchema.getElementType(), true);
        return Schema.createArray(elementSchema);
      case MAP:
        Schema valueSchema = getSpecificReaderSchema(writerSchema.getValueType(), true);
        return Schema.createMap(valueSchema);
      case UNION:
        List<Schema> readerTypes = new ArrayList<>(writerSchema.getTypes().size());
        for (Schema type : writerSchema.getTypes()) {
          Schema readerType = getSpecificReaderSchema(type, true);
          readerTypes.add(readerType);
        }
        return Schema.createUnion(readerTypes);
      default:
        break;
    }
    if (allowFallback && writerSchema.getType() != Schema.Type.RECORD) {
      // Only a record has a SpecificRecord class to provide the reader's schema
      return writerSchema;
    }
    // Checked without initializing, since the writer schema names the class. Avro then loads it
    // with its own lookup, which applies Avro's class validator where it has one (1.12.2).
    Class<?> readerClass = AvroSchemaUtils.findSpecificClass(writerSchema);
    if (readerClass != null && SpecificRecord.class.isAssignableFrom(readerClass)) {
      readerClass = SpecificData.get().getClass(writerSchema);
    }
    if (readerClass == null) {
      if (allowFallback) {
        // For union/map/array, if the reader schema can't be found,
        // fall back to writerSchema to preserve existing behavior.
        return writerSchema;
      }
      throw new SerializationException("Could not find class "
          + writerSchema.getFullName()
          + " specified in writer's schema whilst finding reader's "
          + "schema for a SpecificRecord.");
    }
    if (!SpecificRecord.class.isAssignableFrom(readerClass)) {
      throw new SerializationException(writerSchema.getFullName()
                                       + " specified by the writers schema is not a "
                                       + "SpecificRecord, so it cannot provide the readers "
                                       + "schema.");
    }
    try {
      return ((SpecificRecord) readerClass.newInstance()).getSchema();
    } catch (InstantiationException e) {
      throw new SerializationException(writerSchema.getFullName()
                                       + " specified by the "
                                       + "writers schema could not be instantiated to "
                                       + "find the readers schema.");
    } catch (IllegalAccessException e) {
      throw new SerializationException(writerSchema.getFullName()
                                       + " specified by the "
                                       + "writers schema is not allowed to be instantiated "
                                       + "to find the readers schema.");
    }
  }

  private Schema getReflectionReaderSchema(Schema writerSchema) {
    ReflectData reflectData =
        AvroSchemaUtils.getReflectData(avroUseLogicalTypeConverters, avroReflectionAllowNull);
    // The writer schema names the class, so check it before Avro loads it
    reflectionClassTrust.checkClassResolvedBy(writerSchema);
    Class<?> readerClass = reflectData.getClass(writerSchema);
    if (readerClass == null) {
      throw new SerializationException("Could not find class "
          + writerSchema.getFullName()
          + " specified in writer's schema whilst finding reader's "
          + "schema for a reflected class.");
    }
    return reflectData.getSchema(readerClass);
  }

  class DeserializationContext {
    private final String topic;
    private final boolean isKey;
    private final Headers headers;
    private final ByteBuffer record;
    private byte[] payload;
    private final ByteBuffer buffer;
    private final SchemaId schemaId;
    private AvroSchema readerSchema;
    private final List<RuleResult> ruleResults;
    private String subject;

    DeserializationContext(
        final String topic, final Boolean key, Headers headers, final ByteBuffer record,
        boolean includeRuleResults) {
      this.topic = topic;
      this.isKey = key != null ? key : AbstractKafkaAvroDeserializer.this.isKey;
      this.headers = headers;
      this.record = record;
      if (record.remaining() == record.array().length) {
        this.payload = record.array();
      }
      this.ruleResults = includeRuleResults ? new ArrayList<>() : null;
      SchemaId schemaId = new SchemaId(AvroSchema.TYPE);
      try (SchemaIdDeserializer schemaIdDeserializer = schemaIdDeserializer(isKey)) {
        ByteBuffer buffer = payload != null
            ? schemaIdDeserializer.deserialize(topic, isKey, headers, payload, schemaId)
            : schemaIdDeserializer.deserializeBuffer(
                topic, isKey, headers, record.slice(), schemaId);
        this.schemaId = schemaId;
        AvroSchema schema = schemaFromRegistry();
        String subjectName = getSubject();
        if (schema.ruleSet() != null && !schema.ruleSet().getEncodingRules().isEmpty()) {
          originalPayload();
        }
        Object buf = executeRules(
            subjectName, topic, headers, payload, RulePhase.ENCODING, RuleMode.READ, null,
            schema, buffer, ruleResults
        );
        this.buffer = buf instanceof byte[] ? ByteBuffer.wrap((byte[]) buf) : (ByteBuffer) buf;
      } catch (IOException e) {
        throw new SerializationException(
            "Error deserializing Avro message for id " + schemaId, e);
      }
    }

    private byte[] originalPayload() {
      if (payload == null) {
        payload = SchemaIdDeserializer.recordBytes(record);
      }
      return payload;
    }

    AvroSchema schemaFromRegistry() {
      try {
        String subjectName = strategyUsesSchema(isKey)
            ? getContext() : getSubject();
        AvroSchema schema = (AvroSchema) getSchemaBySchemaId(subjectName, schemaId);
        if (subjectName == null) {
          this.subject = subjectName(topic, isKey, schema);
          schema = (AvroSchema) getSchemaBySchemaId(this.subject, schemaId);
        }
        return schema;
      } catch (InterruptedIOException e) {
        String errorMessage = "Error retrieving Avro "
            + getSchemaType(isKey)
            + " schema for id "
            + schemaId;
        throw new TimeoutException(errorMessage, e);
      } catch (IOException e) {
        throw new SerializationException("Error retrieving Avro "
                                         + getSchemaType(isKey)
                                         + " schema for id "
                                         + schemaId, e);
      } catch (RestClientException e) {
        String errorMessage = "Error retrieving Avro "
            + getSchemaType(isKey)
            + " schema for id "
            + schemaId;
        throw toKafkaException(e, errorMessage);
      }
    }

    AvroSchema schemaForDeserialize() {
      try {
        return (AvroSchema) getSchemaBySchemaId(getSubject(), schemaId);
      } catch (InterruptedIOException e) {
        String errorMessage = "Error retrieving Avro "
            + getSchemaType(isKey)
            + " schema for id "
            + schemaId;
        throw new TimeoutException(errorMessage, e);
      } catch (IOException e) {
        throw new SerializationException("Error retrieving Avro "
                                         + getSchemaType(isKey)
                                         + " schema for id "
                                         + schemaId, e);
      } catch (RestClientException e) {
        String errorMessage =  "Error retrieving Avro "
            + getSchemaType(isKey)
            + " schema for id "
            + schemaId;
        throw toKafkaException(e, errorMessage);
      }
    }

    String getSubject() {
      if (subject != null) {
        return subject;
      }
      boolean usesSchema = strategyUsesSchema(isKey);
      String subjectName = subjectName(topic, isKey, usesSchema ? schemaFromRegistry() : null);
      if (subjectName != null) {
        this.subject = subjectName;
      }
      return subjectName;
    }

    String getContext() {
      return getContextName(topic);
    }

    String getTopic() {
      return topic;
    }

    boolean isKey() {
      return isKey;
    }


    SchemaId getSchemaId() {
      return schemaId;
    }

    AvroSchema getReaderSchema() {
      return readerSchema;
    }

    List<RuleResult> getRuleResults() {
      return ruleResults;
    }

    /**
     * With provenance enabled, the writer renamed after the reader as provenance pairs
     * them, and the reader with the aliases provenance overrode removed; null to read without it.
     * Only names change, so the resolver still promotes, maps enum symbols, matches unions and
     * fills defaults as it always has. A reader of the writer's own version loses its aliases too.
     */
    private AvroProvenanceProjection projectByProvenance(
        AvroSchema writerAvroSchema, AvroSchema readerAvroSchema) {
      if (!provenanceEnabled || readerAvroSchema == null) {
        return null;
      }
      Schema writer = writerAvroSchema.rawSchema();
      Schema reader = readerAvroSchema.rawSchema();
      return provenanceProjector().project(getSubject(), schemaId, writerAvroSchema,
          readerAvroSchema, mapping -> AvroProvenanceProjection.of(writer, reader, mapping),
          () -> AvroProvenanceProjection.sameVersion(writer, reader)).orElse(null);
    }

    Object read(AvroSchema writerAvroSchema) {
      return read(writerAvroSchema,
          specificAvroReaderSchema != null ? classReader(specificAvroReaderSchema) : null);
    }

    Object read(AvroSchema writerAvroSchema, AvroSchema readerAvroSchema) {
      try {
        List<Migration> migrations = Collections.emptyList();
        if (readerAvroSchema == null) {
          if (metadata != null) {
            readerAvroSchema = (AvroSchema) getLatestWithMetadata(getSubject()).getSchema();
          } else if (useLatestVersion) {
            readerAvroSchema =
                (AvroSchema) lookupLatestVersion(getSubject(), writerAvroSchema, false).getSchema();
          }
          if (readerAvroSchema != null) {
            if (useSchemaReflection) {
              // A reader schema from the registry names the classes that a reflect reader builds
              reflectionClassTrust.checkClassesNamedBy(readerAvroSchema.rawSchema());
            }
            // set version on the writer schema
            writerAvroSchema = schemaForDeserialize();
            Integer version = schemaVersion(
                topic, isKey, schemaId, getSubject(), writerAvroSchema, null);
            writerAvroSchema = writerAvroSchema.copy(version);

            migrations = getMigrations(getSubject(), writerAvroSchema, readerAvroSchema);
          }
        }

        Schema writerSchema = writerAvroSchema.rawSchema();
        Schema readerSchema = readerAvroSchema != null ? readerAvroSchema.rawSchema() : null;
        boolean rawVariants = readsVariantsRaw(
            readerAvroSchema != null ? readerAvroSchema : writerAvroSchema);
        DatumReader<?> reader;
        AvroProvenanceProjection projection = null;
        if (!migrations.isEmpty()) {
          // if migration is required, then initially use GenericDatumReader
          reader = new GenericDatumReader<>(writerSchema, writerSchema,
              genericData(rawVariants, null));
        } else {
          // A specific or reflect reader's schema comes from its class; provenance needs it too.
          AvroSchema provenanceReader = readerAvroSchema;
          if (provenanceReader == null && provenanceEnabled
              && (useSpecificAvroReader || useSchemaReflection)) {
            Schema derived = AbstractKafkaAvroDeserializer.this.getReaderSchema(
                getSubject(), schemaId, writerSchema, null);
            provenanceReader = derived != writerSchema ? classReader(derived) : null;
          }
          projection = projectByProvenance(writerAvroSchema, provenanceReader);
          AvroProvenanceProjection r = projection;
          reader = r == null
              ? getDatumReader(getSubject(), schemaId, writerSchema, readerSchema, rawVariants)
              : checkCachedReader(r.datumReader(() -> createDatumReader(
                  getSubject(), schemaId, r.writer, r.reader, rawVariants, r)));
        }
        int length = buffer.remaining();
        Object result;
        if (writerSchema.getType().equals(Schema.Type.BYTES)) {
          byte[] bytes = new byte[length];
          buffer.get(bytes, 0, length);
          result = bytes;
        } else {
          int start = buffer.position() + buffer.arrayOffset();
          BinaryDecoder decoder = getBinaryDecoder(buffer.array(), start, length, null);
          try {
            result = reader.read(null, decoder);
          } catch (AvroTypeException e) {
            throw projection != null ? projection.explain(e) : e;
          }
          if (avroFailOnTrailingData && !decoder.isEnd()) {
            throw new SerializationException("Trailing data found after deserializing Avro "
                + " message for id " + schemaId);
          }
          if (writerSchema.getType().equals(Schema.Type.STRING)) {
            result = result.toString();
          }
        }

        if (readerAvroSchema == null) {
          readerAvroSchema = writerAvroSchema;
        }
        this.readerSchema = readerAvroSchema;

        if (!migrations.isEmpty() || (readerAvroSchema.ruleSet() != null
            && !readerAvroSchema.ruleSet().getDomainRules().isEmpty())) {
          AvroSchemaUtils.setThreadLocalData(
              readerAvroSchema.rawSchema(), avroUseLogicalTypeConverters, avroReflectionAllowNull);
          try {
            // First apply migration rules
            if (!migrations.isEmpty()) {
              result = executeMigrations(migrations, getSubject(), topic, headers, result);
            }

            if (result instanceof JsonNode) {
              // Writer == reader here (data is already in reader-schema form after migration), so
              // pass a null subject, writer schema id and writer schema: the null id keys this
              // entry distinctly from the normal (wire-writer, reader) entries (which always have
              // a non-null writer id), and the null writer schema makes createDatumReader read it
              // as an identity against the reader schema. The migration reader depends only on the
              // reader schema.
              reader = getDatumReader(
                  null, null, null, readerAvroSchema.rawSchema(), rawVariants);
              result = AvroSchemaUtils.toObject(
                  (JsonNode) result, readerAvroSchema, (DatumReader<Object>) reader);
            }

            // Next apply domain rules
            result = executeRules(
                getSubject(), topic, headers, originalPayload(),
                RulePhase.DOMAIN, RuleMode.READ, null,
                readerAvroSchema, result, ruleResults
            );
            if (rawVariants) {
              result = AvroSchemaUtils.toVariants(readerAvroSchema.rawSchema(), result);
            }
          } finally {
            AvroSchemaUtils.clearThreadLocalData();
          }
        }

        return result;
      } catch (ExecutionException ex) {
        throw new SerializationException("Error deserializing Avro message for id "
            + schemaId, ex.getCause());
      } catch (RestClientException | IOException | RuntimeException e) {
        // avro deserialization may throw AvroRuntimeException, NullPointerException, etc
        throw toDeserializationException(e, "Error deserializing Avro message for id "
            + schemaId);
      } finally {
        postOp(AbstractKafkaAvroDeserializer.this.isKey ? originalPayload() : payload);
      }
    }
  }

  // Cache key for datum readers. The writer dimension is the subject and registry schema id (see
  // SubjectSchemaId); the reader dimension is the reader schema content (the reader schema often
  // has no registry id). A writer key with a null subject and null schema id is a sentinel for the
  // post-migration case where writer == reader: it keeps those entries distinct from the normal
  // (wire-writer, reader) entries, which always carry a non-null schema id.
  static class DatumReaderKey {
    private final SubjectSchemaId writerKey;
    private final Schema readerSchema;
    private final boolean rawVariants;

    DatumReaderKey(String subject, SchemaId writerSchemaId, Schema readerSchema) {
      this(subject, writerSchemaId, readerSchema, false);
    }

    DatumReaderKey(
        String subject, SchemaId writerSchemaId, Schema readerSchema, boolean rawVariants) {
      this.writerKey = new SubjectSchemaId(subject, writerSchemaId);
      this.readerSchema = readerSchema;
      this.rawVariants = rawVariants;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      DatumReaderKey that = (DatumReaderKey) o;
      // Writer dimension compared by subject and schema id, reader dimension by schema content.
      return rawVariants == that.rawVariants
          && Objects.equals(writerKey, that.writerKey)
          && Objects.equals(readerSchema, that.readerSchema);
    }

    @Override
    public int hashCode() {
      return Objects.hash(writerKey, readerSchema, rawVariants);
    }

    @Override
    public String toString() {
      return "DatumReaderKey{"
          + "writerKey=" + writerKey
          + ", readerSchema=" + readerSchema
          + ", rawVariants=" + rawVariants
          + '}';
    }
  }

  private static String getSchemaType(boolean isKey) {
    if (isKey) {
      return "key";
    } else {
      return "value";
    }
  }
}
