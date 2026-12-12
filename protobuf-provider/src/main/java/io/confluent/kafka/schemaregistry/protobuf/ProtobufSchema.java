/*
 * Copyright 2020 Confluent Inc.
 *
 * Licensed under the Confluent Community License (the "License"); you may not use
 * this file except in compliance with the License.  You may obtain a copy of the
 * License at
 *
 * http://www.confluent.io/confluent-community-license
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OF ANY KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations under the License.
 */

package io.confluent.kafka.schemaregistry.protobuf;

import static com.google.common.base.CaseFormat.LOWER_UNDERSCORE;
import static com.google.common.base.CaseFormat.UPPER_CAMEL;
import static io.confluent.kafka.schemaregistry.client.rest.entities.SchemaEntity.EntityType.SR_FIELD;
import static io.confluent.kafka.schemaregistry.client.rest.entities.SchemaEntity.EntityType.SR_RECORD;
import static io.confluent.kafka.schemaregistry.protobuf.ProtobufSchemaUtils.findMatchingElement;
import static io.confluent.kafka.schemaregistry.protobuf.ProtobufSchemaUtils.findMatchingNode;
import static io.confluent.kafka.schemaregistry.protobuf.ProtobufSchemaUtils.jsonToFile;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.base.Throwables;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import com.google.common.collect.EnumHashBiMap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import com.google.common.util.concurrent.ExecutionError;
import com.google.common.util.concurrent.UncheckedExecutionException;
import com.google.protobuf.AnyProto;
import com.google.protobuf.ApiProto;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.DescriptorProto.ExtensionRange;
import com.google.protobuf.DescriptorProtos.DescriptorProto.ReservedRange;
import com.google.protobuf.DescriptorProtos.Edition;
import com.google.protobuf.DescriptorProtos.EnumDescriptorProto;
import com.google.protobuf.DescriptorProtos.EnumDescriptorProto.EnumReservedRange;
import com.google.protobuf.DescriptorProtos.EnumValueDescriptorProto;
import com.google.protobuf.DescriptorProtos.ExtensionRangeOptions.Declaration;
import com.google.protobuf.DescriptorProtos.ExtensionRangeOptions.VerificationState;
import com.google.protobuf.DescriptorProtos.FeatureSet;
import com.google.protobuf.DescriptorProtos.FeatureSet.EnumType;
import com.google.protobuf.DescriptorProtos.FeatureSet.FieldPresence;
import com.google.protobuf.DescriptorProtos.FeatureSet.JsonFormat;
import com.google.protobuf.DescriptorProtos.FeatureSet.MessageEncoding;
import com.google.protobuf.DescriptorProtos.FeatureSet.RepeatedFieldEncoding;
import com.google.protobuf.DescriptorProtos.FeatureSet.Utf8Validation;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldOptions.CType;
import com.google.protobuf.DescriptorProtos.FieldOptions.EditionDefault;
import com.google.protobuf.DescriptorProtos.FieldOptions.FeatureSupport;
import com.google.protobuf.DescriptorProtos.FieldOptions.JSType;
import com.google.protobuf.DescriptorProtos.FieldOptions.OptionRetention;
import com.google.protobuf.DescriptorProtos.FieldOptions.OptionTargetType;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileOptions.OptimizeMode;
import com.google.protobuf.DescriptorProtos.MethodDescriptorProto;
import com.google.protobuf.DescriptorProtos.MethodOptions.IdempotencyLevel;
import com.google.protobuf.DescriptorProtos.OneofDescriptorProto;
import com.google.protobuf.DescriptorProtos.OneofOptions;
import com.google.protobuf.DescriptorProtos.ServiceDescriptorProto;
import com.google.protobuf.Descriptors;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.EnumDescriptor;
import com.google.protobuf.Descriptors.EnumValueDescriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FieldDescriptor.Type;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Descriptors.GenericDescriptor;
import com.google.protobuf.DurationProto;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.EmptyProto;
import com.google.protobuf.ExtensionRegistry;
import com.google.protobuf.FieldMaskProto;
import com.google.protobuf.GeneratedMessage.ExtendableMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.SourceContextProto;
import com.google.protobuf.StructProto;
import com.google.protobuf.TimestampProto;
import com.google.protobuf.TypeProto;
import com.google.protobuf.WrappersProto;
import com.google.type.CalendarPeriodProto;
import com.google.type.ColorProto;
import com.google.type.DateProto;
import com.google.type.DateTimeProto;
import com.google.type.DayOfWeekProto;
import com.google.type.ExprProto;
import com.google.type.FractionProto;
import com.google.type.IntervalProto;
import com.google.type.LatLngProto;
import com.google.type.MoneyProto;
import com.google.type.MonthProto;
import com.google.type.PhoneNumberProto;
import com.google.type.PostalAddressProto;
import com.google.type.QuaternionProto;
import com.google.type.TimeOfDayProto;
import com.squareup.wire.Syntax;
import com.squareup.wire.schema.Field;
import com.squareup.wire.schema.Location;
import com.squareup.wire.schema.ProtoType;
import com.squareup.wire.schema.internal.parser.EnumConstantElement;
import com.squareup.wire.schema.internal.parser.EnumElement;
import com.squareup.wire.schema.internal.parser.ExtendElement;
import com.squareup.wire.schema.internal.parser.ExtensionsElement;
import com.squareup.wire.schema.internal.parser.FieldElement;
import com.squareup.wire.schema.internal.parser.MessageElement;
import com.squareup.wire.schema.internal.parser.OneOfElement;
import com.squareup.wire.schema.internal.parser.OptionElement;
import com.squareup.wire.schema.internal.parser.OptionElement.Kind;
import com.squareup.wire.schema.internal.parser.ProtoFileElement;
import com.squareup.wire.schema.internal.parser.ProtoParser;
import com.squareup.wire.schema.internal.parser.ReservedElement;
import com.squareup.wire.schema.internal.parser.RpcElement;
import com.squareup.wire.schema.internal.parser.ServiceElement;
import com.squareup.wire.schema.internal.parser.TypeElement;
import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.client.SchemaVersionFetcher;
import io.confluent.kafka.schemaregistry.client.rest.entities.Metadata;
import io.confluent.kafka.schemaregistry.client.rest.entities.RuleKind;
import io.confluent.kafka.schemaregistry.client.rest.entities.RuleSet;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaEntity;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaReference;
import io.confluent.kafka.schemaregistry.protobuf.ProtobufSchemaUtils.FormatContext;
import io.confluent.kafka.schemaregistry.protobuf.diff.Context;
import io.confluent.kafka.schemaregistry.protobuf.diff.Difference;
import io.confluent.kafka.schemaregistry.protobuf.diff.SchemaDiff;
import io.confluent.kafka.schemaregistry.protobuf.dynamic.DynamicSchema;
import io.confluent.kafka.schemaregistry.protobuf.dynamic.EnumDefinition;
import io.confluent.kafka.schemaregistry.protobuf.dynamic.FieldDefinition;
import io.confluent.kafka.schemaregistry.protobuf.dynamic.MessageDefinition;
import io.confluent.kafka.schemaregistry.protobuf.dynamic.ServiceDefinition;
import io.confluent.kafka.schemaregistry.rules.FieldTransform;
import io.confluent.kafka.schemaregistry.rules.ValidationRule;
import io.confluent.kafka.schemaregistry.rules.ValidationRuleExecutor;
import io.confluent.kafka.schemaregistry.rules.RuleConditionException;
import io.confluent.kafka.schemaregistry.rules.RuleException;
import io.confluent.kafka.schemaregistry.rules.RuleContext;
import io.confluent.kafka.schemaregistry.rules.RuleContext.FieldContext;
import io.confluent.kafka.schemaregistry.rules.ValidationRuleError;
import io.confluent.kafka.schemaregistry.utils.JacksonMapper;
import io.confluent.protobuf.MetaProto;
import io.confluent.protobuf.MetaProto.Meta;
import io.confluent.protobuf.type.DecimalProto;
import io.confluent.protobuf.type.VariantProto;
import java.io.IOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import kotlin.Pair;
import kotlin.ranges.IntRange;
import org.apache.commons.lang3.math.NumberUtils;
import org.apache.kafka.common.errors.SerializationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ProtobufSchema implements ParsedSchema {

  private static final Logger log = LoggerFactory.getLogger(ProtobufSchema.class);

  // Each compiled file is converted once and each file is formatted once, however many schemas
  // and serializers use it: formatting dominates the cost of hashing a schema. Both are keyed
  // by identity and weakly. File values are weak too: an enum option value refers back to its
  // own descriptor, which would otherwise pin that descriptor and its class loader.
  private static final LoadingCache<FileDescriptor, ProtoFileElement> FILE_ELEMENTS =
      CacheBuilder.newBuilder()
          .weakKeys()
          .weakValues()
          .build(CacheLoader.from(
              (FileDescriptor file) -> toProtoFile(file.toProto(), VisibleNames.of(file))));
  private static final LoadingCache<ProtoFileElement, String> CANONICAL_STRINGS =
      CacheBuilder.newBuilder()
          .weakKeys()
          .build(CacheLoader.from((ProtoFileElement file) -> ProtobufSchemaUtils.toString(file)));

  public static final String TYPE = "PROTOBUF";

  public static final String PROTO2 = "proto2";
  public static final String PROTO3 = "proto3";

  public static final String DOC_FIELD = "doc";
  public static final String PARAMS_FIELD = "params";
  public static final String TAGS_FIELD = "tags";
  public static final String RULES_FIELD = "rules";
  public static final String NAME_FIELD = "name";
  public static final String EXPR_FIELD = "expr";
  public static final String SQL_FIELD = "sql";
  public static final String PRECISION_KEY = "precision";
  public static final String SCALE_KEY = "scale";
  // The file_meta param naming the root of a file of several messages or a public-import wrapper.
  public static final String ROOT_KEY = "logical.root";

  public static final String DEFAULT_NAME = "default";
  public static final String MAP_ENTRY_SUFFIX = "Entry";  // Suffix used by protoc
  public static final String KEY_FIELD = "key";
  public static final String VALUE_FIELD = "value";

  public static final String CONFLUENT_PREFIX = "confluent.";
  public static final String CONFLUENT_FILE_META = "confluent.file_meta";
  public static final String CONFLUENT_MESSAGE_META = "confluent.message_meta";
  public static final String CONFLUENT_FIELD_META = "confluent.field_meta";
  public static final String CONFLUENT_ENUM_META = "confluent.enum_meta";
  public static final String CONFLUENT_ENUM_VALUE_META = "confluent.enum_value_meta";

  private static final String JAVA_PACKAGE = "java_package";
  private static final String JAVA_OUTER_CLASSNAME = "java_outer_classname";
  private static final String JAVA_MULTIPLE_FILES = "java_multiple_files";
  private static final String JAVA_GENERATE_EQUALS_AND_HASH = "java_generate_equals_and_hash";
  private static final String JAVA_STRING_CHECK_UTF8 = "java_string_check_utf8";
  private static final String OPTIMIZE_FOR = "optimize_for";
  private static final String GO_PACKAGE = "go_package";
  private static final String CC_GENERIC_SERVICES = "cc_generic_services";
  private static final String JAVA_GENERIC_SERVICES = "java_generic_services";
  private static final String PY_GENERIC_SERVICES = "py_generic_services";
  private static final String DEPRECATED = "deprecated";
  private static final String DEBUG_REDACT = "debug_redact";
  private static final String RETENTION = "retention";
  private static final String TARGETS = "targets";
  private static final String CC_ENABLE_ARENAS = "cc_enable_arenas";
  private static final String OBJC_CLASS_PREFIX = "objc_class_prefix";
  private static final String CSHARP_NAMESPACE = "csharp_namespace";
  private static final String SWIFT_PREFIX = "swift_prefix";
  private static final String PHP_CLASS_PREFIX = "php_class_prefix";
  private static final String PHP_NAMESPACE = "php_namespace";
  private static final String PHP_METADATA_NAMESPACE = "php_metadata_namespace";
  private static final String RUBY_PACKAGE = "ruby_package";
  private static final String NO_STANDARD_DESCRIPTOR_ACCESSOR = "no_standard_descriptor_accessor";
  private static final String MAP_ENTRY = "map_entry";

  private static final String CTYPE = "ctype";
  private static final String PACKED = "packed";
  private static final String JSTYPE = "jstype";

  private static final String ALLOW_ALIAS = "allow_alias";

  private static final String IDEMPOTENCY_LEVEL = "idempotency_level";

  private static final String DECLARATION = "declaration";
  private static final String NUMBER = "number";
  private static final String FULL_NAME = "full_name";
  private static final String DECL_TYPE = "type";
  private static final String RESERVED = "reserved";
  private static final String REPEATED = "repeated";

  private static final String EDITION_DEFAULTS = "edition_defaults";
  private static final String EDITION = "edition";
  private static final String VALUE = "value";

  private static final String FEATURES = "features";
  private static final String FIELD_PRESENCE = "field_presence";
  private static final String ENUM_TYPE = "enum_type";
  private static final String REPEATED_FIELD_ENCODING = "repeated_field_encoding";
  private static final String UTF8_VALIDATION = "utf8_validation";
  private static final String MESSAGE_ENCODING = "message_encoding";
  private static final String JSON_FORMAT = "json_format";

  private static final String FEATURE_SUPPORT = "feature_support";
  private static final String EDITION_INTRODUCED = "edition_introduced";
  private static final String EDITION_DEPRECATED = "edition_deprecated";
  private static final String DEPRECATION_WARNING = "deprecation_warning";
  private static final String EDITION_REMOVED = "edition_removed";
  private static final String REMOVAL_ERROR = "removal_error";

  private static final String VERIFICATION = "verification";

  public static final Location DEFAULT_LOCATION = Location.get("");

  public static final String CFLT_META_LOCATION = "confluent/meta.proto";
  public static final String CFLT_DECIMAL_LOCATION = "confluent/type/decimal.proto";
  public static final String CFLT_VARIANT_LOCATION = "confluent/type/variant.proto";
  public static final String CALENDAR_PERIOD_LOCATION = "google/type/calendar_period.proto";
  public static final String COLOR_LOCATION = "google/type/color.proto";
  public static final String DATE_LOCATION = "google/type/date.proto";
  public static final String DATETIME_LOCATION = "google/type/datetime.proto";
  public static final String DAY_OF_WEEK_LOCATION = "google/type/dayofweek.proto";
  public static final String DECIMAL_LOCATION = "google/type/decimal.proto";
  public static final String EXPR_LOCATION = "google/type/expr.proto";
  public static final String FRACTION_LOCATION = "google/type/fraction.proto";
  public static final String INTERVAL_LOCATION = "google/type/interval.proto";
  public static final String LATLNG_LOCATION = "google/type/latlng.proto";
  public static final String MONEY_LOCATION = "google/type/money.proto";
  public static final String MONTH_LOCATION = "google/type/month.proto";
  public static final String PHONE_NUMBER_LOCATION = "google/type/phone_number.proto";
  public static final String POSTAL_ADDRESS_LOCATION = "google/type/postal_address.proto";
  public static final String QUATERNION_LOCATION = "google/type/quaternion.proto";
  public static final String TIME_OF_DAY_LOCATION = "google/type/timeofday.proto";
  public static final String ANY_LOCATION = "google/protobuf/any.proto";
  public static final String API_LOCATION = "google/protobuf/api.proto";
  public static final String DESCRIPTOR_LOCATION = "google/protobuf/descriptor.proto";
  public static final String DURATION_LOCATION = "google/protobuf/duration.proto";
  public static final String EMPTY_LOCATION = "google/protobuf/empty.proto";
  public static final String FIELD_MASK_LOCATION = "google/protobuf/field_mask.proto";
  public static final String SOURCE_CONTEXT_LOCATION = "google/protobuf/source_context.proto";
  public static final String STRUCT_LOCATION = "google/protobuf/struct.proto";
  public static final String TIMESTAMP_LOCATION = "google/protobuf/timestamp.proto";
  public static final String TYPE_LOCATION = "google/protobuf/type.proto";
  public static final String WRAPPER_LOCATION = "google/protobuf/wrappers.proto";

  private static final ProtoFileElement CFLT_META_SCHEMA =
      toProtoFile(MetaProto.getDescriptor().toProto()) ;
  private static final ProtoFileElement CFLT_DECIMAL_SCHEMA =
      toProtoFile(DecimalProto.getDescriptor().toProto()) ;
  private static final ProtoFileElement CFLT_VARIANT_SCHEMA =
      toProtoFile(VariantProto.getDescriptor().toProto()) ;
  private static final ProtoFileElement CALENDAR_PERIOD_SCHEMA =
      toProtoFile(CalendarPeriodProto.getDescriptor().toProto()) ;
  private static final ProtoFileElement COLOR_SCHEMA =
      toProtoFile(ColorProto.getDescriptor().toProto()) ;
  private static final ProtoFileElement DATE_SCHEMA =
      toProtoFile(DateProto.getDescriptor().toProto()) ;
  private static final ProtoFileElement DATETIME_SCHEMA =
      toProtoFile(DateTimeProto.getDescriptor().toProto()) ;
  private static final ProtoFileElement DAY_OF_WEEK_SCHEMA =
      toProtoFile(DayOfWeekProto.getDescriptor().toProto()) ;
  private static final ProtoFileElement DECIMAL_SCHEMA =
      toProtoFile(com.google.type.DecimalProto.getDescriptor().toProto()) ;
  private static final ProtoFileElement EXPR_SCHEMA =
      toProtoFile(ExprProto.getDescriptor().toProto()) ;
  private static final ProtoFileElement FRACTION_SCHEMA =
      toProtoFile(FractionProto.getDescriptor().toProto()) ;
  private static final ProtoFileElement INTERVAL_SCHEMA =
      toProtoFile(IntervalProto.getDescriptor().toProto()) ;
  private static final ProtoFileElement LATLNG_SCHEMA =
      toProtoFile(LatLngProto.getDescriptor().toProto()) ;
  private static final ProtoFileElement MONEY_SCHEMA =
      toProtoFile(MoneyProto.getDescriptor().toProto()) ;
  private static final ProtoFileElement MONTH_SCHEMA =
      toProtoFile(MonthProto.getDescriptor().toProto()) ;
  private static final ProtoFileElement PHONE_NUMBER_SCHEMA =
      toProtoFile(PhoneNumberProto.getDescriptor().toProto()) ;
  private static final ProtoFileElement POSTAL_ADDRESS_SCHEMA =
      toProtoFile(PostalAddressProto.getDescriptor().toProto()) ;
  private static final ProtoFileElement QUATERNION_SCHEMA =
      toProtoFile(QuaternionProto.getDescriptor().toProto()) ;
  private static final ProtoFileElement TIME_OF_DAY_SCHEMA =
      toProtoFile(TimeOfDayProto.getDescriptor().toProto()) ;
  private static final ProtoFileElement ANY_SCHEMA =
      toProtoFile(AnyProto.getDescriptor().toProto()) ;
  private static final ProtoFileElement API_SCHEMA =
      toProtoFile(ApiProto.getDescriptor().toProto()) ;
  private static final ProtoFileElement DESCRIPTOR_SCHEMA =
      toProtoFile(DescriptorProtos.getDescriptor().toProto()) ;
  private static final ProtoFileElement DURATION_SCHEMA =
      toProtoFile(DurationProto.getDescriptor().toProto()) ;
  private static final ProtoFileElement EMPTY_SCHEMA =
      toProtoFile(EmptyProto.getDescriptor().toProto()) ;
  private static final ProtoFileElement FIELD_MASK_SCHEMA =
      toProtoFile(FieldMaskProto.getDescriptor().toProto()) ;
  private static final ProtoFileElement SOURCE_CONTEXT_SCHEMA =
      toProtoFile(SourceContextProto.getDescriptor().toProto()) ;
  private static final ProtoFileElement STRUCT_SCHEMA =
      toProtoFile(StructProto.getDescriptor().toProto()) ;
  private static final ProtoFileElement TIMESTAMP_SCHEMA =
      toProtoFile(TimestampProto.getDescriptor().toProto()) ;
  private static final ProtoFileElement TYPE_SCHEMA =
      toProtoFile(TypeProto.getDescriptor().toProto()) ;
  private static final ProtoFileElement WRAPPER_SCHEMA =
      toProtoFile(WrappersProto.getDescriptor().toProto()) ;

  public static final ExtensionRegistry EXTENSION_REGISTRY;
  private static final HashMap<String, ProtoFileElement> KNOWN_DEPENDENCIES;

  static {
    EXTENSION_REGISTRY = ExtensionRegistry.newInstance();
    DecimalProto.registerAllExtensions(EXTENSION_REGISTRY);
    MetaProto.registerAllExtensions(EXTENSION_REGISTRY);
    VariantProto.registerAllExtensions(EXTENSION_REGISTRY);

    KNOWN_DEPENDENCIES = new HashMap<>();
    KNOWN_DEPENDENCIES.put(CFLT_META_LOCATION, CFLT_META_SCHEMA);
    KNOWN_DEPENDENCIES.put(CFLT_DECIMAL_LOCATION, CFLT_DECIMAL_SCHEMA);
    KNOWN_DEPENDENCIES.put(CFLT_VARIANT_LOCATION, CFLT_VARIANT_SCHEMA);
    KNOWN_DEPENDENCIES.put(CALENDAR_PERIOD_LOCATION, CALENDAR_PERIOD_SCHEMA);
    KNOWN_DEPENDENCIES.put(COLOR_LOCATION, COLOR_SCHEMA);
    KNOWN_DEPENDENCIES.put(DATE_LOCATION, DATE_SCHEMA);
    KNOWN_DEPENDENCIES.put(DATETIME_LOCATION, DATETIME_SCHEMA);
    KNOWN_DEPENDENCIES.put(DAY_OF_WEEK_LOCATION, DAY_OF_WEEK_SCHEMA);
    KNOWN_DEPENDENCIES.put(DECIMAL_LOCATION, DECIMAL_SCHEMA);
    KNOWN_DEPENDENCIES.put(EXPR_LOCATION, EXPR_SCHEMA);
    KNOWN_DEPENDENCIES.put(FRACTION_LOCATION, FRACTION_SCHEMA);
    KNOWN_DEPENDENCIES.put(INTERVAL_LOCATION, INTERVAL_SCHEMA);
    KNOWN_DEPENDENCIES.put(LATLNG_LOCATION, LATLNG_SCHEMA);
    KNOWN_DEPENDENCIES.put(MONEY_LOCATION, MONEY_SCHEMA);
    KNOWN_DEPENDENCIES.put(MONTH_LOCATION, MONTH_SCHEMA);
    KNOWN_DEPENDENCIES.put(PHONE_NUMBER_LOCATION, PHONE_NUMBER_SCHEMA);
    KNOWN_DEPENDENCIES.put(POSTAL_ADDRESS_LOCATION, POSTAL_ADDRESS_SCHEMA);
    KNOWN_DEPENDENCIES.put(QUATERNION_LOCATION, QUATERNION_SCHEMA);
    KNOWN_DEPENDENCIES.put(TIME_OF_DAY_LOCATION, TIME_OF_DAY_SCHEMA);
    KNOWN_DEPENDENCIES.put(ANY_LOCATION, ANY_SCHEMA);
    KNOWN_DEPENDENCIES.put(API_LOCATION, API_SCHEMA);
    KNOWN_DEPENDENCIES.put(DESCRIPTOR_LOCATION, DESCRIPTOR_SCHEMA);
    KNOWN_DEPENDENCIES.put(DURATION_LOCATION, DURATION_SCHEMA);
    KNOWN_DEPENDENCIES.put(EMPTY_LOCATION, EMPTY_SCHEMA);
    KNOWN_DEPENDENCIES.put(FIELD_MASK_LOCATION, FIELD_MASK_SCHEMA);
    KNOWN_DEPENDENCIES.put(SOURCE_CONTEXT_LOCATION, SOURCE_CONTEXT_SCHEMA);
    KNOWN_DEPENDENCIES.put(STRUCT_LOCATION, STRUCT_SCHEMA);
    KNOWN_DEPENDENCIES.put(TIMESTAMP_LOCATION, TIMESTAMP_SCHEMA);
    KNOWN_DEPENDENCIES.put(TYPE_LOCATION, TYPE_SCHEMA);
    KNOWN_DEPENDENCIES.put(WRAPPER_LOCATION, WRAPPER_SCHEMA);
  }

  public static Set<String> knownTypes() {
    return KNOWN_DEPENDENCIES.keySet();
  }

  private final ProtoFileElement schemaObj;

  private final Integer version;

  private final String name;

  private final List<SchemaReference> references;

  private final Map<String, ProtoFileElement> dependencies;

  private final Metadata metadata;

  private final RuleSet ruleSet;

  private transient volatile String canonicalString;

  private transient volatile DynamicSchema dynamicSchema;

  private transient volatile Descriptor descriptor;

  private transient volatile int hashCode = NO_HASHCODE;

  // Keyed by the runtime descriptor of a message passed to validateMessage: whether that
  // message has to be re-read through this schema's descriptor before rules can bind `this`
  // to it. Identity-keyed, and a serializer sees a small fixed set of message types. The
  // answer is no only for a class that describes the same fields as the registered schema;
  // a class that has fallen behind it re-reads every record. See needsSchemaView.
  private final transient Map<Descriptor, Boolean> schemaViewNeeded = new ConcurrentHashMap<>();

  private static final int NO_HASHCODE = Integer.MIN_VALUE;

  private static final Base64.Encoder base64Encoder = Base64.getEncoder();

  private static final Base64.Decoder base64Decoder = Base64.getDecoder();

  private static final ObjectMapper jsonMapper = JacksonMapper.INSTANCE;

  private static volatile Method extensionFields;

  public ProtobufSchema(String schemaString) {
    this(schemaString, Collections.emptyList(), Collections.emptyMap(), null, null);
  }

  public ProtobufSchema(
      String schemaString,
      List<SchemaReference> references,
      Map<String, String> resolvedReferences,
      Integer version,
      String name
  ) {
    this(schemaString, references, resolvedReferences, null, null, version, name);
  }

  public ProtobufSchema(
      String schemaString,
      List<SchemaReference> references,
      Map<String, String> resolvedReferences,
      Metadata metadata,
      RuleSet ruleSet,
      Integer version,
      String name
  ) {
    try {
      this.schemaObj = schemaString != null ? toProtoFile(schemaString) : null;
      this.version = version;
      this.name = name;
      this.references = Collections.unmodifiableList(references);
      this.dependencies = Collections.unmodifiableMap(resolvedReferences.entrySet()
          .stream()
          .collect(Collectors.toMap(
              Map.Entry::getKey,
              e -> toProtoFile(e.getValue())
          )));
      this.metadata = metadata;
      this.ruleSet = ruleSet;
    } catch (IllegalArgumentException | IllegalStateException e) {
      log.error("Could not parse Protobuf schema", e);
      throw e;
    }
  }

  public ProtobufSchema(
      ProtoFileElement protoFileElement,
      List<SchemaReference> references,
      Map<String, ProtoFileElement> dependencies
  ) {
    this.schemaObj = protoFileElement;
    this.version = null;
    this.name = null;
    this.references = Collections.unmodifiableList(references);
    this.dependencies = Collections.unmodifiableMap(dependencies);
    this.metadata = null;
    this.ruleSet = null;
  }

  public ProtobufSchema(Descriptor descriptor) {
    this(descriptor, Collections.emptyList());
  }

  public ProtobufSchema(Descriptor descriptor, List<SchemaReference> references) {
    Map<String, ProtoFileElement> dependencies = new HashMap<>();
    this.schemaObj = toProtoFile(descriptor.getFile(), dependencies);
    this.version = null;
    this.name = descriptor.getFullName();
    this.references = Collections.unmodifiableList(references);
    this.dependencies = Collections.unmodifiableMap(dependencies);
    this.metadata = null;
    this.ruleSet = null;
    this.descriptor = descriptor;
  }

  public ProtobufSchema(EnumDescriptor enumDescriptor) {
    this(enumDescriptor, Collections.emptyList());
  }

  public ProtobufSchema(EnumDescriptor enumDescriptor, List<SchemaReference> references) {
    Map<String, ProtoFileElement> dependencies = new HashMap<>();
    this.schemaObj = toProtoFile(enumDescriptor.getFile(), dependencies);
    this.version = null;
    this.name = enumDescriptor.getFullName();
    this.references = Collections.unmodifiableList(references);
    this.dependencies = Collections.unmodifiableMap(dependencies);
    this.metadata = null;
    this.ruleSet = null;
    this.descriptor = null;
  }

  public ProtobufSchema(FileDescriptor fileDescriptor) {
    this(fileDescriptor, Collections.emptyList());
  }

  public ProtobufSchema(FileDescriptor fileDescriptor, List<SchemaReference> references) {
    Map<String, ProtoFileElement> dependencies = new HashMap<>();
    this.schemaObj = toProtoFile(fileDescriptor, dependencies);
    this.version = null;
    this.name = null;
    this.references = Collections.unmodifiableList(references);
    this.dependencies = Collections.unmodifiableMap(dependencies);
    this.metadata = null;
    this.ruleSet = null;
    this.descriptor = null;
  }

  private ProtobufSchema(
      ProtoFileElement schemaObj,
      Integer version,
      String name,
      List<SchemaReference> references,
      Map<String, ProtoFileElement> dependencies,
      Metadata metadata,
      RuleSet ruleSet,
      String canonicalString,
      DynamicSchema dynamicSchema,
      Descriptor descriptor
  ) {
    this.schemaObj = schemaObj;
    this.version = version;
    this.name = name;
    this.references = references;
    this.dependencies = dependencies;
    this.metadata = metadata;
    this.ruleSet = ruleSet;
    this.canonicalString = canonicalString;
    this.dynamicSchema = dynamicSchema;
    this.descriptor = descriptor;
  }

  @Override
  public ProtobufSchema copy() {
    return new ProtobufSchema(
        this.schemaObj,
        this.version,
        this.name,
        this.references,
        this.dependencies,
        this.metadata,
        this.ruleSet,
        this.canonicalString,
        this.dynamicSchema,
        this.descriptor
    );
  }

  @Override
  public ProtobufSchema copy(Integer version) {
    return new ProtobufSchema(
        this.schemaObj,
        version,
        this.name,
        this.references,
        this.dependencies,
        this.metadata,
        this.ruleSet,
        this.canonicalString,
        this.dynamicSchema,
        this.descriptor
    );
  }

  public ProtobufSchema copy(String name) {
    return new ProtobufSchema(
        this.schemaObj,
        this.version,
        name,
        this.references,
        this.dependencies,
        this.metadata,
        this.ruleSet,
        this.canonicalString,
        this.dynamicSchema,
        // reset descriptor if names not equal
        Objects.equals(this.name, name) ? this.descriptor : null
    );
  }

  public ProtobufSchema copy(List<SchemaReference> references) {
    return copy(references, this.dependencies);
  }

  public ProtobufSchema copy(
      List<SchemaReference> references, Map<String, ProtoFileElement> dependencies) {
    return new ProtobufSchema(
        this.schemaObj,
        this.version,
        this.name,
        references,
        dependencies,
        this.metadata,
        this.ruleSet,
        this.canonicalString,
        this.dynamicSchema,
        this.descriptor
    );
  }

  @Override
  public ProtobufSchema copy(Metadata metadata, RuleSet ruleSet) {
    return new ProtobufSchema(
        this.schemaObj,
        this.version,
        this.name,
        this.references,
        this.dependencies,
        metadata,
        ruleSet,
        this.canonicalString,
        this.dynamicSchema,
        this.descriptor
    );
  }

  @Override
  public ParsedSchema copy(Map<SchemaEntity, Set<String>> tagsToAdd,
                           Map<SchemaEntity, Set<String>> tagsToRemove) {
    return copy(tagsToAdd, tagsToRemove, true);
  }

  @Override
  public ParsedSchema copy(Map<SchemaEntity, Set<String>> tagsToAdd,
                           Map<SchemaEntity, Set<String>> tagsToRemove,
                           boolean addBeforeRemove) {
    ProtobufSchema schemaCopy = this.copy();
    JsonNode original = jsonMapper.valueToTree(schemaCopy.rawSchema());
    modifySchemaTags(schemaCopy.rawSchema(), original, tagsToAdd, tagsToRemove, addBeforeRemove);
    try {
      ProtoFileElement newFileElement = jsonToFile(original);
      return new ProtobufSchema(newFileElement.toSchema(),
        schemaCopy.references(),
        schemaCopy.dependencies().entrySet().stream().collect(
            Collectors.toMap(
              Map.Entry::getKey,
              e -> e.getValue().toSchema())),
        schemaCopy.metadata(),
        schemaCopy.ruleSet(),
        schemaCopy.version(),
        schemaCopy.name()
      );
    } catch (JsonProcessingException e) {
      throw new IllegalArgumentException("Cannot deserialize json into ProtoFileElement", e);
    }
  }

  public ProtobufSchema copyWithSchema(String schema) {
    return new ProtobufSchema(
        toProtoFile(schema),
        this.version,
        this.name,
        references,
        this.dependencies,
        this.metadata,
        this.ruleSet,
        schema,
        null,
        null
    );
  }

  // Reads through a cache, rethrowing a failed load as the exception the loader threw.
  private static <K, V> V cached(LoadingCache<K, V> cache, K key) {
    try {
      return cache.getUnchecked(key);
    } catch (UncheckedExecutionException | ExecutionError e) {
      Throwables.throwIfUnchecked(e.getCause());
      throw e;
    }
  }

  private ProtoFileElement toProtoFile(String schema) {
    try {
      return ProtoParser.Companion.parse(DEFAULT_LOCATION, schema);
    } catch (Exception e) {
      try {
        // Attempt to parse binary FileDescriptorProto
        byte[] bytes = base64Decoder.decode(schema);
        return toProtoFile(FileDescriptorProto.parseFrom(bytes, EXTENSION_REGISTRY));
      } catch (Exception pe) {
        throw new IllegalArgumentException("Could not parse Protobuf - " + e.getMessage(), e);
      }
    }
  }

  private static ProtoFileElement toProtoFile(
      FileDescriptor file, Map<String, ProtoFileElement> dependencies
  ) {
    for (FileDescriptor dependency : file.getDependencies()) {
      String depName = dependency.getName();
      // A file is added only after its own imports, so one already present is complete;
      // without this check a file is converted again on every import path that reaches it.
      if (!dependencies.containsKey(depName)) {
        dependencies.put(depName, toProtoFile(dependency, dependencies));
      }
    }
    return cached(FILE_ELEMENTS, file);
  }

  private static ProtoFileElement toProtoFile(FileDescriptorProto file) {
    return toProtoFile(file, VisibleNames.of(file));
  }

  private static ProtoFileElement toProtoFile(FileDescriptorProto file, VisibleNames names) {
    VisibleNames.Scope scope = names.scope(file.getPackage());
    String packageName = file.getPackage();
    // Don't set empty package name
    if (packageName.isEmpty()) {
      packageName = null;
    }
    Syntax syntax = null;
    switch (file.getSyntax()) {
      case PROTO2:
        syntax = Syntax.PROTO_2;
        break;
      case PROTO3:
        syntax = Syntax.PROTO_3;
        break;
      default:
        break;
    }
    ImmutableList.Builder<TypeElement> types = ImmutableList.builder();
    for (DescriptorProto md : file.getMessageTypeList()) {
      MessageElement message = toMessage(scope, file, md);
      types.add(message);
    }
    for (EnumDescriptorProto ed : file.getEnumTypeList()) {
      EnumElement enumer = toEnum(scope, ed);
      types.add(enumer);
    }
    ImmutableList.Builder<ServiceElement> services = ImmutableList.builder();
    for (ServiceDescriptorProto sd : file.getServiceList()) {
      ServiceElement service = toService(scope, sd);
      services.add(service);
    }
    ImmutableList.Builder<String> imports = ImmutableList.builder();
    ImmutableList.Builder<String> publicImports = ImmutableList.builder();
    ImmutableList.Builder<String> weakImports = ImmutableList.builder();
    List<String> dependencyList = file.getDependencyList();
    Set<Integer> publicDependencyList = new HashSet<>(file.getPublicDependencyList());
    Set<Integer> weakDependencyList = new HashSet<>(file.getWeakDependencyList());
    for (int i = 0; i < dependencyList.size(); i++) {
      String depName = dependencyList.get(i);
      if (publicDependencyList.contains(i)) {
        publicImports.add(depName);
      } else if (weakDependencyList.contains(i)) {
        weakImports.add(depName);
      } else {
        imports.add(depName);
      }
    }
    ImmutableList.Builder<OptionElement> options = ImmutableList.builder();
    if (file.getOptions().hasJavaPackage()) {
      options.add(new OptionElement(
          JAVA_PACKAGE, Kind.STRING, file.getOptions().getJavaPackage(), false));
    }
    if (file.getOptions().hasJavaOuterClassname()) {
      options.add(new OptionElement(
          JAVA_OUTER_CLASSNAME, Kind.STRING, file.getOptions().getJavaOuterClassname(), false));
    }
    if (file.getOptions().hasJavaMultipleFiles()) {
      options.add(new OptionElement(
          JAVA_MULTIPLE_FILES, Kind.BOOLEAN, file.getOptions().getJavaMultipleFiles(), false));
    }
    if (file.getOptions().hasJavaGenerateEqualsAndHash()) {
      options.add(new OptionElement(
          JAVA_GENERATE_EQUALS_AND_HASH, Kind.BOOLEAN,
          file.getOptions().getJavaGenerateEqualsAndHash(), false));
    }
    if (file.getOptions().hasJavaStringCheckUtf8()) {
      options.add(new OptionElement(
          JAVA_STRING_CHECK_UTF8, Kind.BOOLEAN, file.getOptions().getJavaStringCheckUtf8(), false));
    }
    if (file.getOptions().hasOptimizeFor()) {
      options.add(new OptionElement(
          OPTIMIZE_FOR, Kind.ENUM, file.getOptions().getOptimizeFor(), false));
    }
    if (file.getOptions().hasGoPackage()) {
      options.add(new OptionElement(
          GO_PACKAGE, Kind.STRING, file.getOptions().getGoPackage(), false));
    }
    if (file.getOptions().hasCcGenericServices()) {
      options.add(new OptionElement(
          CC_GENERIC_SERVICES, Kind.BOOLEAN, file.getOptions().getCcGenericServices(), false));
    }
    if (file.getOptions().hasJavaGenericServices()) {
      options.add(new OptionElement(
          JAVA_GENERIC_SERVICES, Kind.BOOLEAN, file.getOptions().getJavaGenericServices(), false));
    }
    if (file.getOptions().hasPyGenericServices()) {
      options.add(new OptionElement(
          PY_GENERIC_SERVICES, Kind.BOOLEAN, file.getOptions().getPyGenericServices(), false));
    }
    if (file.getOptions().hasDeprecated()) {
      options.add(new OptionElement(
          DEPRECATED, Kind.BOOLEAN, file.getOptions().getDeprecated(), false));
    }
    if (file.getOptions().hasCcEnableArenas()) {
      options.add(new OptionElement(
          CC_ENABLE_ARENAS, Kind.BOOLEAN, file.getOptions().getCcEnableArenas(), false));
    }
    if (file.getOptions().hasObjcClassPrefix()) {
      options.add(new OptionElement(
          OBJC_CLASS_PREFIX, Kind.STRING, file.getOptions().getObjcClassPrefix(), false));
    }
    if (file.getOptions().hasCsharpNamespace()) {
      options.add(new OptionElement(
          CSHARP_NAMESPACE, Kind.STRING, file.getOptions().getCsharpNamespace(), false));
    }
    if (file.getOptions().hasSwiftPrefix()) {
      options.add(new OptionElement(
          SWIFT_PREFIX, Kind.STRING, file.getOptions().getSwiftPrefix(), false));
    }
    if (file.getOptions().hasPhpClassPrefix()) {
      options.add(new OptionElement(
          PHP_CLASS_PREFIX, Kind.STRING, file.getOptions().getPhpClassPrefix(), false));
    }
    if (file.getOptions().hasPhpNamespace()) {
      options.add(new OptionElement(
          PHP_NAMESPACE, Kind.STRING, file.getOptions().getPhpNamespace(), false));
    }
    if (file.getOptions().hasPhpMetadataNamespace()) {
      options.add(new OptionElement(
          PHP_METADATA_NAMESPACE, Kind.STRING, file.getOptions().getPhpMetadataNamespace(), false));
    }
    if (file.getOptions().hasRubyPackage()) {
      options.add(new OptionElement(
          RUBY_PACKAGE, Kind.STRING, file.getOptions().getRubyPackage(), false));
    }
    if (file.getOptions().hasFeatures()) {
      FeatureSet featureSet = file.getOptions().getFeatures();
      options.add(toFeaturesOption(featureSet));
    }
    if (file.getOptions().hasExtension(MetaProto.fileMeta)) {
      Meta meta = file.getOptions().getExtension(MetaProto.fileMeta);
      OptionElement option = toOption(scope.qualify(CONFLUENT_FILE_META), meta);
      if (option != null) {
        options.add(option);
      }
    }
    options.addAll(toCustomOptions(scope, file.getOptions()));
    ImmutableList.Builder<ExtendElement> extendElements =
        toExtendElements(scope, file, file.getExtensionList());
    return new ProtoFileElement(DEFAULT_LOCATION,
        packageName,
        syntax,
        imports.build(),
        publicImports.build(),
        weakImports.build(),
        types.build(),
        services.build(),
        extendElements.build(),
        options.build()
    );
  }

  private static ImmutableList.Builder<ExtendElement> toExtendElements(
      VisibleNames.Scope scope, FileDescriptorProto file, List<FieldDescriptorProto> fields) {
    Map<String, ImmutableList.Builder<FieldElement>> extendFieldElements = new LinkedHashMap<>();
    for (FieldDescriptorProto fd : fields) {
      // Note that the extendee is a fully qualified name
      ImmutableList.Builder<FieldElement> extendFields = extendFieldElements.computeIfAbsent(
          fd.getExtendee(), k -> ImmutableList.builder());
      extendFields.add(toField(scope, file, fd, false));
    }
    ImmutableList.Builder<ExtendElement> extendElements = ImmutableList.builder();
    for (Map.Entry<String, ImmutableList.Builder<FieldElement>> extendFieldElement :
        extendFieldElements.entrySet()) {
      extendElements.add(new ExtendElement(DEFAULT_LOCATION,
          extendFieldElement.getKey(), "", extendFieldElement.getValue().build()));
    }
    return extendElements;
  }

  private static List<OptionElement> toCustomOptions(
      VisibleNames.Scope scope, ExtendableMessage<?> options) {
    // Uncomment this in case the getExtensionFields method is deprecated
    //return options.getAllFields().entrySet().stream()
    return getExtensionFields(options).entrySet().stream()
        .filter(e -> e.getKey().isExtension()
            && !e.getKey().getFullName().startsWith(CONFLUENT_PREFIX))
        .flatMap(e -> toOptionElements(scope.qualify(e.getKey().getFullName()), e.getValue()))
        .collect(Collectors.toList());
  }

  @SuppressWarnings("unchecked")
  private static Map<Descriptors.FieldDescriptor, Object> getExtensionFields(
      ExtendableMessage<?> options) {
    // We use reflection to access getExtensionFields as an optimization over calling getAllFields
    try {
      if (extensionFields == null) {
        synchronized (ProtobufSchema.class) {
          if (extensionFields == null) {
            extensionFields = ExtendableMessage.class.getDeclaredMethod("getExtensionFields");
          }
        }
        extensionFields.setAccessible(true);
      }
      return (Map<Descriptors.FieldDescriptor, Object>) extensionFields.invoke(options);
    } catch (NoSuchMethodException | IllegalAccessException | InvocationTargetException e) {
      throw new RuntimeException(e);
    }
  }

  private static Stream<OptionElement> toOptionElements(String name, Object value) {
    if (value instanceof List) {
      return ((List<?>) value).stream().map(v -> toOptionElement(name, v));
    } else {
      return Stream.of(toOptionElement(name, value));
    }
  }

  private static OptionElement toOptionElement(String name, Object value) {
    return new OptionElement(name, toKind(value), toOptionValue(value, false), true);
  }

  private static Kind toKind(Object value) {
    if (value instanceof String) {
      return Kind.STRING;
    } else if (value instanceof Boolean) {
      return Kind.BOOLEAN;
    } else if (value instanceof Number) {
      return Kind.NUMBER;
    } else if (value instanceof Enum || value instanceof EnumValueDescriptor) {
      return Kind.ENUM;
    } else if (value instanceof List) {
      return Kind.LIST;
    } else if (value instanceof Message) {
      return Kind.MAP;
    } else {
      throw new IllegalArgumentException("Unsupported option type " + value.getClass().getName());
    }
  }

  private static Object toOptionValue(Object value, boolean isMapValue) {
    if (value instanceof List) {
      return ((List<?>) value).stream()
          .map(o -> toOptionValue(o, false))
          .collect(Collectors.toList());
    } else if (value instanceof Message) {
      return toOptionMap((Message) value);
    } else {
      if (isMapValue) {
        if (value instanceof Boolean) {
          return new OptionElement.OptionPrimitive(Kind.BOOLEAN, value);
        } else if (value instanceof Enum) {
          return new OptionElement.OptionPrimitive(Kind.ENUM, value);
        } else if (value instanceof Number) {
          return new OptionElement.OptionPrimitive(Kind.NUMBER, value);
        }
      }
      return value;
    }
  }

  private static Map<String, Object> toOptionMap(Message message) {
    return message.getAllFields().entrySet().stream()
        .map(e -> new Pair<>(toOptionMapKey(e.getKey()), toOptionValue(e.getValue(), true)))
        .filter(p -> p.getSecond() != null)
        .collect(Collectors.toMap(Pair::getFirst, Pair::getSecond,
            (e1, e2) -> e1, LinkedHashMap::new));
  }

  private static String toOptionMapKey(FieldDescriptor field) {
    return field.isExtension() ? "[" + field.getFullName() + "]" : field.getName();
  }

  private static MessageElement toMessage(
      VisibleNames.Scope scope, FileDescriptorProto file, DescriptorProto descriptor) {
    String name = descriptor.getName();
    log.trace("*** msg name: {}", name);
    // The message's own options are looked up from the scope it is in, the rest from its own
    VisibleNames.Scope inner = scope.enter(name);
    ImmutableList.Builder<FieldElement> fields = ImmutableList.builder();
    ImmutableList.Builder<TypeElement> nested = ImmutableList.builder();
    ImmutableList.Builder<ReservedElement> reserved = ImmutableList.builder();
    ImmutableList.Builder<ExtensionsElement> extensions = ImmutableList.builder();
    LinkedHashMap<String, ImmutableList.Builder<FieldElement>> oneofsMap = new LinkedHashMap<>();
    LinkedHashMap<String, OneofOptions> oneofsOptions = new LinkedHashMap<>();
    for (OneofDescriptorProto od : descriptor.getOneofDeclList()) {
      oneofsMap.put(od.getName(), ImmutableList.builder());
      oneofsOptions.put(od.getName(), od.getOptions());
    }
    List<Map.Entry<String, ImmutableList.Builder<FieldElement>>> oneofs =
        new ArrayList<>(oneofsMap.entrySet());
    for (FieldDescriptorProto fd : descriptor.getFieldList()) {
      if (fd.hasOneofIndex() && !fd.getProto3Optional()) {
        FieldElement field = toField(inner, file, fd, true);
        oneofs.get(fd.getOneofIndex()).getValue().add(field);
      } else {
        FieldElement field = toField(inner, file, fd, false);
        fields.add(field);
      }
    }
    for (DescriptorProto nestedDesc : descriptor.getNestedTypeList()) {
      MessageElement nestedMessage = toMessage(inner, file, nestedDesc);
      nested.add(nestedMessage);
    }
    for (EnumDescriptorProto nestedDesc : descriptor.getEnumTypeList()) {
      EnumElement nestedEnum = toEnum(inner, nestedDesc);
      nested.add(nestedEnum);
    }
    for (ReservedRange range : descriptor.getReservedRangeList()) {
      ReservedElement reservedElem = toReserved(range);
      reserved.add(reservedElem);
    }
    for (String reservedName : descriptor.getReservedNameList()) {
      ReservedElement reservedElem = new ReservedElement(
          DEFAULT_LOCATION,
          "",
          Collections.singletonList(reservedName)
      );
      reserved.add(reservedElem);
    }
    for (ExtensionRange extensionRange : descriptor.getExtensionRangeList()) {
      ExtensionsElement extension = toExtension(extensionRange);
      extensions.add(extension);
    }
    ImmutableList.Builder<OptionElement> options = ImmutableList.builder();
    if (descriptor.getOptions().hasNoStandardDescriptorAccessor()) {
      OptionElement option = new OptionElement(
          NO_STANDARD_DESCRIPTOR_ACCESSOR, Kind.BOOLEAN,
          descriptor.getOptions().getNoStandardDescriptorAccessor(), false
      );
      options.add(option);
    }
    if (descriptor.getOptions().hasDeprecated()) {
      OptionElement option = new OptionElement(
          DEPRECATED, Kind.BOOLEAN,
          descriptor.getOptions().getDeprecated(), false
      );
      options.add(option);
    }
    if (descriptor.getOptions().hasMapEntry()) {
      OptionElement option = new OptionElement(
          MAP_ENTRY, Kind.BOOLEAN,
          descriptor.getOptions().getMapEntry(), false
      );
      options.add(option);
    }
    if (descriptor.getOptions().hasFeatures()) {
      FeatureSet featureSet = descriptor.getOptions().getFeatures();
      options.add(toFeaturesOption(featureSet));
    }
    if (descriptor.getOptions().hasExtension(MetaProto.messageMeta)) {
      Meta meta = descriptor.getOptions().getExtension(MetaProto.messageMeta);
      OptionElement option = toOption(scope.qualify(CONFLUENT_MESSAGE_META), meta);
      if (option != null) {
        options.add(option);
      }
    }
    options.addAll(toCustomOptions(scope, descriptor.getOptions()));
    ImmutableList.Builder<ExtendElement> extendElements =
        toExtendElements(inner, file, descriptor.getExtensionList());
    // NOTE: skip groups
    return new MessageElement(DEFAULT_LOCATION,
        name,
        "",
        nested.build(),
        options.build(),
        reserved.build(),
        fields.build(),
        oneofs.stream()
            .map(e -> toOneof(inner, e.getKey(), e.getValue(), oneofsOptions.get(e.getKey())))
            .filter(e -> !e.getFields().isEmpty())
            .collect(Collectors.toList()),
        extensions.build(),
        Collections.emptyList(),
        extendElements.build()
    );
  }

  private static OptionElement toOption(String name, Meta meta) {
    Map<String, Object> map = new LinkedHashMap<>();
    String doc = meta.getDoc();
    if (!doc.isEmpty()) {
      map.put(DOC_FIELD, doc);
    }
    Map<String, String> params = meta.getParamsMap();
    if (!params.isEmpty()) {
      List<Map<String, String>> keyValues = new ArrayList<>();
      for (Map.Entry<String, String> entry : params.entrySet()) {
        Map<String, String> keyValue = new LinkedHashMap<>();
        String key = entry.getKey();
        if (PRECISION_KEY.equals(key) || SCALE_KEY.equals(key)) {
          // For backward compatibility, we emit the value first
          keyValue.put(VALUE_FIELD, entry.getValue());
          keyValue.put(KEY_FIELD, key);
        } else {
          keyValue.put(KEY_FIELD, key);
          keyValue.put(VALUE_FIELD, entry.getValue());
        }
        keyValues.add(keyValue);
      }
      map.put(PARAMS_FIELD, keyValues);
    }
    List<String> tags = meta.getTagsList();
    if (!tags.isEmpty()) {
      map.put(TAGS_FIELD, tags);
    }
    List<MetaProto.Rule> rules = meta.getRulesList();
    if (!rules.isEmpty()) {
      List<Map<String, String>> ruleEntries = new ArrayList<>(rules.size());
      for (MetaProto.Rule rule : rules) {
        Map<String, String> entry = new LinkedHashMap<>();
        if (!rule.getName().isEmpty()) {
          entry.put(NAME_FIELD, rule.getName());
        }
        if (!rule.getDoc().isEmpty()) {
          entry.put(DOC_FIELD, rule.getDoc());
        }
        if (!rule.getExpr().isEmpty()) {
          entry.put(EXPR_FIELD, rule.getExpr());
        }
        if (!rule.getSql().isEmpty()) {
          entry.put(SQL_FIELD, rule.getSql());
        }
        if (!entry.isEmpty()) {
          ruleEntries.add(entry);
        }
      }
      if (!ruleEntries.isEmpty()) {
        map.put(RULES_FIELD, ruleEntries);
      }
    }
    return map.isEmpty() ? null : new OptionElement(name, Kind.MAP, map, true);
  }

  private static OneOfElement toOneof(VisibleNames.Scope scope, String name,
      ImmutableList.Builder<FieldElement> fields, OneofOptions oneofOptions) {
    log.trace("*** oneof name: {}", name);
    ImmutableList.Builder<OptionElement> options = ImmutableList.builder();
    if (oneofOptions.hasFeatures()) {
      FeatureSet featureSet = oneofOptions.getFeatures();
      options.add(toFeaturesOption(featureSet));
    }
    options.addAll(toCustomOptions(scope, oneofOptions));
    // NOTE: skip groups
    return new OneOfElement(name, "", fields.build(),
        Collections.emptyList(), options.build(), DEFAULT_LOCATION);
  }

  private static EnumElement toEnum(VisibleNames.Scope scope, EnumDescriptorProto ed) {
    String name = ed.getName();
    log.trace("*** enum name: {}", name);
    ImmutableList.Builder<EnumConstantElement> constants = ImmutableList.builder();
    for (EnumValueDescriptorProto ev : ed.getValueList()) {
      ImmutableList.Builder<OptionElement> options = ImmutableList.builder();
      if (ev.getOptions().hasDeprecated()) {
        OptionElement option = new OptionElement(
            DEPRECATED, Kind.BOOLEAN,
            ev.getOptions().getDeprecated(), false
        );
        options.add(option);
      }
      if (ev.getOptions().hasDebugRedact()) {
        OptionElement option = new OptionElement(
            DEBUG_REDACT, Kind.BOOLEAN,
            ev.getOptions().getDebugRedact(), false);
        options.add(option);
      }
      if (ev.getOptions().hasFeatures()) {
        FeatureSet featureSet = ev.getOptions().getFeatures();
        options.add(toFeaturesOption(featureSet));
      }
      if (ev.getOptions().hasFeatureSupport()) {
        FeatureSupport featureSupport = ev.getOptions().getFeatureSupport();
        options.add(toFeatureSupportOption(featureSupport));
      }
      if (ev.getOptions().hasExtension(MetaProto.enumValueMeta)) {
        Meta meta = ev.getOptions().getExtension(MetaProto.enumValueMeta);
        OptionElement option = toOption(scope.qualify(CONFLUENT_ENUM_VALUE_META), meta);
        if (option != null) {
          options.add(option);
        }
      }
      options.addAll(toCustomOptions(scope, ev.getOptions()));
      constants.add(new EnumConstantElement(
          DEFAULT_LOCATION,
          ev.getName(),
          ev.getNumber(),
          "",
          options.build()
      ));
    }
    ImmutableList.Builder<ReservedElement> reserved = ImmutableList.builder();
    for (EnumReservedRange range : ed.getReservedRangeList()) {
      ReservedElement reservedElem = toReserved(range);
      reserved.add(reservedElem);
    }
    for (String reservedName : ed.getReservedNameList()) {
      ReservedElement reservedElem = new ReservedElement(
          DEFAULT_LOCATION,
          "",
          Collections.singletonList(reservedName)
      );
      reserved.add(reservedElem);
    }
    ImmutableList.Builder<OptionElement> options = ImmutableList.builder();
    if (ed.getOptions().hasAllowAlias()) {
      OptionElement option = new OptionElement(
          ALLOW_ALIAS, Kind.BOOLEAN,
          ed.getOptions().getAllowAlias(), false
      );
      options.add(option);
    }
    if (ed.getOptions().hasDeprecated()) {
      OptionElement option = new OptionElement(
          DEPRECATED, Kind.BOOLEAN,
          ed.getOptions().getDeprecated(), false
      );
      options.add(option);
    }
    if (ed.getOptions().hasFeatures()) {
      FeatureSet featureSet = ed.getOptions().getFeatures();
      options.add(toFeaturesOption(featureSet));
    }
    if (ed.getOptions().hasExtension(MetaProto.enumMeta)) {
      Meta meta = ed.getOptions().getExtension(MetaProto.enumMeta);
      OptionElement option = toOption(scope.qualify(CONFLUENT_ENUM_META), meta);
      if (option != null) {
        options.add(option);
      }
    }
    options.addAll(toCustomOptions(scope, ed.getOptions()));
    return new EnumElement(DEFAULT_LOCATION, name, "",
        options.build(), constants.build(), reserved.build());
  }

  private static ReservedElement toReserved(ReservedRange range) {
    List<Object> values = new ArrayList<>();
    int start = range.getStart();
    int end = range.getEnd();
    // inclusive, exclusive
    values.add(start == end - 1 ? start : new IntRange(start, end - 1));
    return new ReservedElement(DEFAULT_LOCATION, "", values);
  }

  private static ReservedElement toReserved(EnumReservedRange range) {
    List<Object> values = new ArrayList<>();
    int start = range.getStart();
    int end = range.getEnd();
    // inclusive, inclusive
    values.add(start == end ? start : new IntRange(start, end));
    return new ReservedElement(DEFAULT_LOCATION, "", values);
  }

  private static ExtensionsElement toExtension(ExtensionRange range) {
    List<Object> values = new ArrayList<>();
    int start = range.getStart();
    int end = range.getEnd();
    // inclusive, exclusive
    values.add(start == end - 1 ? start : new IntRange(start, end - 1));
    ImmutableList.Builder<OptionElement> options = ImmutableList.builder();
    for (Declaration decl : range.getOptions().getDeclarationList()) {
      Map<String, Object> map = new LinkedHashMap<>();
      if (decl.hasNumber()) {
        map.put(NUMBER, toOptionValue(decl.getNumber(), true));
      }
      if (decl.hasFullName()) {
        map.put(FULL_NAME, toOptionValue(decl.getFullName(), true));
      }
      if (decl.hasType()) {
        map.put(DECL_TYPE, toOptionValue(decl.getType(), true));
      }
      if (decl.hasReserved()) {
        map.put(RESERVED, toOptionValue(decl.getReserved(), true));
      }
      if (decl.hasRepeated()) {
        map.put(REPEATED, toOptionValue(decl.getRepeated(), true));
      }
      OptionElement option = new OptionElement(
          DECLARATION, Kind.MAP, map, false
      );
      options.add(option);
    }
    if (range.getOptions().hasFeatures()) {
      FeatureSet featureSet = range.getOptions().getFeatures();
      options.add(toFeaturesOption(featureSet));
    }
    if (range.getOptions().hasVerification()) {
      OptionElement option = new OptionElement(
          VERIFICATION, Kind.BOOLEAN,
          range.getOptions().getVerification(), false
      );
      options.add(option);
    }
    return new ExtensionsElement(DEFAULT_LOCATION, "", values, options.build());
  }

  private static OptionElement toFeaturesOption(FeatureSet featureSet) {
    Map<String, Object> map = new LinkedHashMap<>();
    if (featureSet.hasFieldPresence()) {
      map.put(FIELD_PRESENCE, toOptionValue(featureSet.getFieldPresence(), true));
    }
    if (featureSet.hasEnumType()) {
      map.put(ENUM_TYPE, toOptionValue(featureSet.getEnumType(), true));
    }
    if (featureSet.hasRepeatedFieldEncoding()) {
      map.put(REPEATED_FIELD_ENCODING,
          toOptionValue(featureSet.getRepeatedFieldEncoding(), true));
    }
    if (featureSet.hasUtf8Validation()) {
      map.put(UTF8_VALIDATION, toOptionValue(featureSet.getUtf8Validation(), true));
    }
    if (featureSet.hasMessageEncoding()) {
      map.put(MESSAGE_ENCODING, toOptionValue(featureSet.getMessageEncoding(), true));
    }
    if (featureSet.hasJsonFormat()) {
      map.put(JSON_FORMAT, toOptionValue(featureSet.getJsonFormat(), true));
    }
    return new OptionElement(FEATURES, Kind.MAP, map, false);
  }

  private static OptionElement toFeatureSupportOption(FeatureSupport featureSupport) {
    Map<String, Object> map = new LinkedHashMap<>();
    if (featureSupport.hasEditionIntroduced()) {
      map.put(EDITION_INTRODUCED, toOptionValue(featureSupport.getEditionIntroduced(), true));
    }
    if (featureSupport.hasEditionDeprecated()) {
      map.put(EDITION_DEPRECATED, toOptionValue(featureSupport.getEditionDeprecated(), true));
    }
    if (featureSupport.hasDeprecationWarning()) {
      map.put(DEPRECATION_WARNING, toOptionValue(featureSupport.getDeprecationWarning(), true));
    }
    if (featureSupport.hasEditionRemoved()) {
      map.put(EDITION_REMOVED, toOptionValue(featureSupport.getEditionRemoved(), true));
    }
    if (featureSupport.hasRemovalError()) {
      map.put(REMOVAL_ERROR, toOptionValue(featureSupport.getRemovalError(), true));
    }
    return new OptionElement(FEATURE_SUPPORT, Kind.MAP, map, false);
  }

  private static ServiceElement toService(VisibleNames.Scope scope, ServiceDescriptorProto sd) {
    String name = sd.getName();
    log.trace("*** service name: {}", name);
    VisibleNames.Scope inner = scope.enter(name);
    ImmutableList.Builder<RpcElement> methods = ImmutableList.builder();
    for (MethodDescriptorProto method : sd.getMethodList()) {
      ImmutableList.Builder<OptionElement> options = ImmutableList.builder();
      if (method.getOptions().hasDeprecated()) {
        OptionElement option = new OptionElement(
            DEPRECATED, Kind.BOOLEAN,
            method.getOptions().getDeprecated(), false
        );
        options.add(option);
      }
      if (method.getOptions().hasIdempotencyLevel()) {
        OptionElement option = new OptionElement(
            IDEMPOTENCY_LEVEL, Kind.ENUM,
            method.getOptions().getIdempotencyLevel(), false
        );
        options.add(option);
      }
      if (method.getOptions().hasFeatures()) {
        FeatureSet featureSet = method.getOptions().getFeatures();
        options.add(toFeaturesOption(featureSet));
      }
      options.addAll(toCustomOptions(inner, method.getOptions()));
      methods.add(new RpcElement(
          DEFAULT_LOCATION,
          method.getName(),
          "",
          method.getInputType(),
          method.getOutputType(),
          method.getClientStreaming(),
          method.getServerStreaming(),
          options.build()
      ));
    }
    ImmutableList.Builder<OptionElement> options = ImmutableList.builder();
    if (sd.getOptions().hasDeprecated()) {
      OptionElement option = new OptionElement(
          DEPRECATED, Kind.BOOLEAN,
          sd.getOptions().getDeprecated(), false
      );
      options.add(option);
    }
    if (sd.getOptions().hasFeatures()) {
      FeatureSet featureSet = sd.getOptions().getFeatures();
      options.add(toFeaturesOption(featureSet));
    }
    options.addAll(toCustomOptions(scope, sd.getOptions()));
    return new ServiceElement(DEFAULT_LOCATION, name, "", methods.build(), options.build());
  }

  private static FieldElement toField(VisibleNames.Scope scope,
      FileDescriptorProto file, FieldDescriptorProto fd, boolean inOneof) {
    String name = fd.getName();
    log.trace("*** field name: {}", name);
    ImmutableList.Builder<OptionElement> options = ImmutableList.builder();
    if (fd.getOptions().hasCtype()) {
      OptionElement option = new OptionElement(CTYPE, Kind.ENUM, fd.getOptions().getCtype(), false);
      options.add(option);
    }
    if (fd.getOptions().hasPacked()) {
      OptionElement option =
          new OptionElement(PACKED, Kind.BOOLEAN, fd.getOptions().getPacked(), false);
      options.add(option);
    }
    if (fd.getOptions().hasJstype()) {
      OptionElement option =
          new OptionElement(JSTYPE, Kind.ENUM, fd.getOptions().getJstype(), false);
      options.add(option);
    }
    if (fd.getOptions().hasDeprecated()) {
      OptionElement option =
          new OptionElement(DEPRECATED, Kind.BOOLEAN, fd.getOptions().getDeprecated(), false);
      options.add(option);
    }
    if (fd.getOptions().hasDebugRedact()) {
      OptionElement option =
          new OptionElement(DEBUG_REDACT, Kind.BOOLEAN, fd.getOptions().getDebugRedact(), false);
      options.add(option);
    }
    if (fd.getOptions().hasRetention()) {
      OptionElement option =
          new OptionElement(RETENTION, Kind.ENUM, fd.getOptions().getRetention(), false);
      options.add(option);
    }
    if (!fd.getOptions().getTargetsList().isEmpty()) {
      List<OptionElement> targets = fd.getOptions().getTargetsList().stream()
          .map(target -> new OptionElement(TARGETS, Kind.ENUM, target, false))
          .collect(Collectors.toList());
      options.addAll(targets);
    }
    if (!fd.getOptions().getEditionDefaultsList().isEmpty()) {
      for (EditionDefault ed : fd.getOptions().getEditionDefaultsList()) {
        Map<String, Object> map = new LinkedHashMap<>();
        if (ed.hasEdition()) {
          map.put(EDITION, toOptionValue(ed.getEdition(), true));
        }
        if (ed.hasValue()) {
          map.put(VALUE, toOptionValue(ed.getValue(), true));
        }
        OptionElement option = new OptionElement(
            EDITION_DEFAULTS, Kind.MAP, map, false
        );
        options.add(option);
      }
    }
    if (fd.getOptions().hasFeatures()) {
      FeatureSet featureSet = fd.getOptions().getFeatures();
      options.add(toFeaturesOption(featureSet));
    }
    if (fd.getOptions().hasFeatureSupport()) {
      FeatureSupport featureSupport = fd.getOptions().getFeatureSupport();
      options.add(toFeatureSupportOption(featureSupport));
    }
    if (fd.getOptions().hasExtension(MetaProto.fieldMeta)) {
      Meta meta = fd.getOptions().getExtension(MetaProto.fieldMeta);
      OptionElement option = toOption(scope.qualify(CONFLUENT_FIELD_META), meta);
      if (option != null) {
        options.add(option);
      }
    }
    options.addAll(toCustomOptions(scope, fd.getOptions()));
    String jsonName = fd.hasJsonName() ? fd.getJsonName() : null;
    String defaultValue = !PROTO3.equals(file.getSyntax()) && fd.hasDefaultValue()
                          ? fd.getDefaultValue()
                          : null;
    return new FieldElement(DEFAULT_LOCATION,
        inOneof ? null : label(file, fd),
        dataType(fd),
        name,
        defaultValue,
        jsonName,
        fd.getNumber(),
        "",
        options.build()
    );
  }

  private static Field.Label label(FileDescriptorProto file, FieldDescriptorProto fd) {
    if (fd.getProto3Optional()) {
      return Field.Label.OPTIONAL;
    }
    boolean isProto3 = file.getSyntax().equals(PROTO3);
    switch (fd.getLabel()) {
      case LABEL_REQUIRED:
        return isProto3 ? null : Field.Label.REQUIRED;
      case LABEL_OPTIONAL:
        return isProto3 ? null : Field.Label.OPTIONAL;
      case LABEL_REPEATED:
        return Field.Label.REPEATED;
      default:
        throw new IllegalArgumentException("Unsupported label");
    }
  }

  private static String dataType(FieldDescriptorProto field) {
    if (field.hasTypeName()) {
      return field.getTypeName();
    } else {
      FieldDescriptorProto.Type type = field.getType();
      return FieldDescriptor.Type.valueOf(type).name().toLowerCase();
    }
  }

  public Descriptor toDescriptor() {
    if (schemaObj == null) {
      return null;
    }
    if (descriptor == null) {
      // Use double-checked locking to avoid unnecessary synchronization
      synchronized (this) {
        if (descriptor == null) {
          descriptor = toDescriptor(name());
        }
      }
    }
    return descriptor;
  }

  public Descriptor toDescriptor(String name) {
    return toDynamicSchema().getMessageDescriptor(name);
  }

  public DynamicMessage.Builder newMessageBuilder() {
    return newMessageBuilder(name());
  }

  public DynamicMessage.Builder newMessageBuilder(String name) {
    return toDynamicSchema().newMessageBuilder(name);
  }

  public EnumDescriptor getEnumDescriptor(String enumTypeName) {
    return toDynamicSchema().getEnumDescriptor(enumTypeName);
  }

  public Descriptors.EnumValueDescriptor getEnumValue(String enumTypeName, int enumNumber) {
    return toDynamicSchema().getEnumValue(enumTypeName, enumNumber);
  }

  private static MessageElement firstMessage(ProtoFileElement file) {
    for (TypeElement typeElement : file.getTypes()) {
      if (typeElement instanceof MessageElement) {
        return (MessageElement) typeElement;
      }
    }
    return null;
  }

  private static EnumElement firstEnum(ProtoFileElement file) {
    for (TypeElement typeElement : file.getTypes()) {
      if (typeElement instanceof EnumElement) {
        return (EnumElement) typeElement;
      }
    }
    return null;
  }

  public DynamicSchema toDynamicSchema() {
    return toDynamicSchema(DEFAULT_NAME);
  }

  public DynamicSchema toDynamicSchema(String name) {
    if (schemaObj == null) {
      return null;
    }
    if (dynamicSchema == null) {
      // Use double-checked locking to avoid unnecessary synchronization
      synchronized (this) {
        if (dynamicSchema == null) {
          Map<String, DynamicSchema> cache = new HashMap<>();
          Context ctx = new Context();
          ctx.collectTypeInfo(this, true);
          dynamicSchema = toDynamicSchema(ctx, name, schemaObj,
              dependenciesWithLogicalTypes(), cache);
        }
      }
    }
    return dynamicSchema;
  }

  private static DynamicSchema toDynamicSchema(Context ctx,
      String name, ProtoFileElement rootElem, Map<String, ProtoFileElement> dependencies,
      Map<String, DynamicSchema> cache
  ) {

    if (cache.containsKey(name)) {
      return cache.get(name);
    }

    if (log.isTraceEnabled()) {
      log.trace("*** toDynamicSchema: {}", ProtobufSchemaUtils.toString(rootElem));
    }
    DynamicSchema.Builder schema = DynamicSchema.newBuilder();
    try {
      Syntax syntax = rootElem.getSyntax();
      if (syntax != null) {
        schema.setSyntax(syntax.toString());
      }
      if (rootElem.getPackageName() != null) {
        schema.setPackage(rootElem.getPackageName());
      }
      for (TypeElement typeElem : rootElem.getTypes()) {
        try (Context.NamedScope namedScope = ctx.enterName(typeElem.getName())) {
          if (typeElem instanceof MessageElement) {
            MessageDefinition message = toDynamicMessage(ctx, syntax, (MessageElement) typeElem);
            schema.addMessageDefinition(message);
          } else if (typeElem instanceof EnumElement) {
            EnumDefinition enumer = toDynamicEnum((EnumElement) typeElem);
            schema.addEnumDefinition(enumer);
          }
        }
      }
      for (ServiceElement serviceElement : rootElem.getServices()) {
        ServiceDefinition service = toDynamicService(serviceElement);
        schema.addServiceDefinition(service);
      }
      for (ExtendElement extendElement : rootElem.getExtendDeclarations()) {
        for (FieldElement field : extendElement.getFields()) {
          Field.Label fieldLabel = field.getLabel();
          String label = fieldLabel != null ? fieldLabel.toString().toLowerCase() : null;

          FieldDefinition fd = toDynamicField(
              ctx, field, label, false, null, extendElement.getName());
          schema.addExtendDefinition(ctx, fd);
        }
      }
      for (String ref : rootElem.getImports()) {
        ProtoFileElement dep = dependencies.get(ref);
        if (dep != null) {
          final Context subctx = ctx.getSubcontext();
          subctx.setPackageName(dep.getPackageName(), true);
          schema.addDependency(ref);
          schema.addSchema(toDynamicSchema(subctx, ref, dep, dependencies, cache));
        }
      }
      for (String ref : rootElem.getPublicImports()) {
        ProtoFileElement dep = dependencies.get(ref);
        if (dep != null) {
          final Context subctx = ctx.getSubcontext();
          subctx.setPackageName(dep.getPackageName(), true);
          schema.addPublicDependency(ref);
          schema.addSchema(toDynamicSchema(subctx, ref, dep, dependencies, cache));
        }
      }
      Map<String, OptionElement> options = mergeOptions(rootElem.getOptions());
      OptionElement javaPackageName = options.get(JAVA_PACKAGE);
      if (javaPackageName != null) {
        schema.setJavaPackage(javaPackageName.getValue().toString());
      }
      OptionElement javaOuterClassname = options.get(JAVA_OUTER_CLASSNAME);
      if (javaOuterClassname != null) {
        schema.setJavaOuterClassname(javaOuterClassname.getValue().toString());
      }
      OptionElement javaMultipleFiles = options.get(JAVA_MULTIPLE_FILES);
      if (javaMultipleFiles != null) {
        schema.setJavaMultipleFiles(Boolean.parseBoolean(javaMultipleFiles.getValue().toString()));
      }
      OptionElement javaGenerateEqualsAndHash = options.get(JAVA_GENERATE_EQUALS_AND_HASH);
      if (javaGenerateEqualsAndHash != null) {
        schema.setJavaGenerateEqualsAndHash(
            Boolean.parseBoolean(javaGenerateEqualsAndHash.getValue().toString()));
      }
      OptionElement javaStringCheckUtf8 = options.get(JAVA_STRING_CHECK_UTF8);
      if (javaStringCheckUtf8 != null) {
        schema.setJavaStringCheckUtf8(
            Boolean.parseBoolean(javaStringCheckUtf8.getValue().toString()));
      }
      OptionElement optimizeFor = options.get(OPTIMIZE_FOR);
      if (optimizeFor != null) {
        schema.setOptimizeFor(OptimizeMode.valueOf(optimizeFor.getValue().toString()));
      }
      OptionElement goPackage = options.get(GO_PACKAGE);
      if (goPackage != null) {
        schema.setGoPackage(goPackage.getValue().toString());
      }
      OptionElement ccGenericServices = options.get(CC_GENERIC_SERVICES);
      if (ccGenericServices != null) {
        schema.setCcGenericServices(Boolean.parseBoolean(ccGenericServices.getValue().toString()));
      }
      OptionElement javaGenericServices = options.get(JAVA_GENERIC_SERVICES);
      if (javaGenericServices != null) {
        schema.setJavaGenericServices(
            Boolean.parseBoolean(javaGenericServices.getValue().toString()));
      }
      OptionElement pyGenericServices = options.get(PY_GENERIC_SERVICES);
      if (pyGenericServices != null) {
        schema.setPyGenericServices(Boolean.parseBoolean(pyGenericServices.getValue().toString()));
      }
      OptionElement isDeprecated = options.get(DEPRECATED);
      if (isDeprecated != null) {
        schema.setDeprecated(Boolean.parseBoolean(isDeprecated.getValue().toString()));
      }
      OptionElement ccEnableArenas = options.get(CC_ENABLE_ARENAS);
      if (ccEnableArenas != null) {
        schema.setCcEnableArenas(Boolean.parseBoolean(ccEnableArenas.getValue().toString()));
      }
      OptionElement objcClassPrefix = options.get(OBJC_CLASS_PREFIX);
      if (objcClassPrefix != null) {
        schema.setObjcClassPrefix(objcClassPrefix.getValue().toString());
      }
      OptionElement csharpNamespace = options.get(CSHARP_NAMESPACE);
      if (csharpNamespace != null) {
        schema.setCsharpNamespace(csharpNamespace.getValue().toString());
      }
      OptionElement swiftPrefix = options.get(SWIFT_PREFIX);
      if (swiftPrefix != null) {
        schema.setSwiftPrefix(swiftPrefix.getValue().toString());
      }
      OptionElement phpClassPrefix = options.get(PHP_CLASS_PREFIX);
      if (phpClassPrefix != null) {
        schema.setPhpClassPrefix(phpClassPrefix.getValue().toString());
      }
      OptionElement phpNamespace = options.get(PHP_NAMESPACE);
      if (phpNamespace != null) {
        schema.setPhpNamespace(phpNamespace.getValue().toString());
      }
      OptionElement phpMetadataNamespace = options.get(PHP_METADATA_NAMESPACE);
      if (phpMetadataNamespace != null) {
        schema.setPhpMetadataNamespace(phpMetadataNamespace.getValue().toString());
      }
      OptionElement rubyPackage = options.get(RUBY_PACKAGE);
      if (rubyPackage != null) {
        schema.setRubyPackage(rubyPackage.getValue().toString());
      }
      OptionElement option = options.get(FEATURES);
      if (option != null) {
        schema.setFeatures(toFeatures(option));
      }
      ProtobufMeta meta = findMeta(CONFLUENT_FILE_META, options);
      schema.setMeta(meta);
      schema.setName(name);
      DynamicSchema dynamicSchema = schema.build();
      cache.put(name, dynamicSchema);
      return dynamicSchema;
    } catch (Descriptors.DescriptorValidationException e) {
      throw new IllegalArgumentException(
          "Invalid protobuf schema definition: " + e.getMessage(), e);
    }
  }

  private static Map<String, OptionElement> mergeOptions(List<OptionElement> options) {
    // This method is mainly used to merge Confluent meta options
    // which may not be using the alternative aggregate syntax.
    return options.stream()
        .collect(Collectors.toMap(
            o -> o.getName().startsWith(".") ? o.getName().substring(1) : o.getName(),
            ProtobufSchema::transform,
            ProtobufSchema::merge));
  }

  @SuppressWarnings("unchecked")
  protected static OptionElement merge(OptionElement existing, OptionElement replacement) {
    replacement = transform(replacement);
    if (existing.getKind() == Kind.MAP && replacement.getKind() == Kind.MAP) {
      Map<String, ?> existingMap = (Map<String, ?>) existing.getValue();
      Map<String, ?> replacementMap = (Map<String, ?>) replacement.getValue();
      Map<String, Object> mergedMap = new LinkedHashMap<>(existingMap);
      for (Map.Entry<String, ?> entry : replacementMap.entrySet()) {
        // Merging should only be needed for repeated fields
        mergedMap.merge(entry.getKey(), entry.getValue(), (v1, v2) -> {
          Set<Object> set = new LinkedHashSet<>();
          if (v1 instanceof List) {
            set.addAll((List<Object>) v1);
          } else {
            set.add(v1);
          }
          if (v2 instanceof List) {
            set.addAll((List<Object>) v2);
          } else {
            set.add(v2);
          }
          return new ArrayList<>(set);
        });
      }
      return new OptionElement(
          replacement.getName(), Kind.MAP, mergedMap, replacement.isParenthesized());
    } else {
      // Discard existing option
      // This should only happen with custom options that are ignored
      return replacement;
    }
  }

  protected static OptionElement transform(OptionElement option) {
    if (option.getKind() == Kind.OPTION) {
      Map<String, ?> map = transformOptionMap(option);
      return new OptionElement(option.getName(), Kind.MAP, map, option.isParenthesized());
    } else {
      return option;
    }
  }

  private static Map<String, ?> transformOptionMap(OptionElement option) {
    if (option.getKind() != Kind.OPTION) {
      throw new IllegalArgumentException("Expected option of kind OPTION");
    }
    OptionElement value = (OptionElement) option.getValue();
    Object mapValue = value.getValue();
    Kind kind = value.getKind();
    if (kind == Kind.BOOLEAN || kind == Kind.ENUM || kind == Kind.NUMBER) {
      // Wire only creates OptionPrimitive for the above kinds
      mapValue = new OptionElement.OptionPrimitive(kind, mapValue);
    } else if (kind == Kind.OPTION) {
      // Recursively convert options of kind OPTION to maps
      mapValue = transformOptionMap(value);
    }
    return Collections.singletonMap(value.getName(), mapValue);
  }

  private static MessageDefinition toDynamicMessage(Context ctx,
      Syntax syntax,
      MessageElement messageElem
  ) {
    log.trace("*** message: {}", messageElem.getName());
    MessageDefinition.Builder message = MessageDefinition.newBuilder(messageElem.getName());
    for (TypeElement type : messageElem.getNestedTypes()) {
      try (Context.NamedScope namedScope = ctx.enterName(type.getName())) {
        if (type instanceof MessageElement) {
          message.addMessageDefinition(toDynamicMessage(ctx, syntax, (MessageElement) type));
        } else if (type instanceof EnumElement) {
          message.addEnumDefinition(toDynamicEnum((EnumElement) type));
        }
      }
    }
    Set<String> added = new HashSet<>();
    for (OneOfElement oneof : messageElem.getOneOfs()) {
      Map<String, OptionElement> options = mergeOptions(oneof.getOptions());
      OptionElement option = options.get(FEATURES);
      FeatureSet features = null;
      if (option != null) {
        features = toFeatures(option);
      }
      MessageDefinition.OneofBuilder oneofBuilder = message.addOneof(oneof.getName(), features);
      for (FieldElement field : oneof.getFields()) {
        FieldDefinition fd = toDynamicField(
            ctx, field, "optional", false, oneofBuilder.getIdx(), null);
        oneofBuilder.addField(fd);
        added.add(field.getName());
      }
    }
    // Process fields after messages so that any newly created map entry messages are at the end
    for (FieldElement field : messageElem.getFields()) {
      if (added.contains(field.getName())) {
        continue;
      }

      Field.Label fieldLabel = field.getLabel();
      String label = fieldLabel != null ? fieldLabel.toString().toLowerCase() : null;
      boolean isProto3Optional = "optional".equals(label) && syntax == Syntax.PROTO_3;

      String fieldType = field.getType();
      ProtoType protoType = ProtoType.get(fieldType);
      ProtoType keyType = protoType.getKeyType();
      ProtoType valueType = protoType.getValueType();
      // Map fields are only permitted in messages
      if (protoType.isMap() && keyType != null && valueType != null) {
        label = "repeated";
        fieldType = toMapEntry(field.getName());
        MessageDefinition.Builder mapMessage = MessageDefinition.newBuilder(fieldType);
        mapMessage.setMapEntry(true);
        mapMessage.addField(ctx, keyType.toString(), KEY_FIELD, 1);
        mapMessage.addField(ctx, valueType.toString(), VALUE_FIELD, 2);
        message.addMessageDefinition(mapMessage.build());
      }

      FieldDefinition fd;
      if (isProto3Optional) {
        // Add synthetic oneof after real oneofs
        MessageDefinition.OneofBuilder oneofBuilder = message.addOneof("_" + field.getName());
        fd = toDynamicField(ctx, field, fieldType, "optional", true, oneofBuilder.getIdx(), null);
        oneofBuilder.addField(fd);
      } else {
        fd = toDynamicField(ctx, field, fieldType, label, false, null, null);
        message.addField(fd);
      }
    }
    for (ReservedElement reserved : messageElem.getReserveds()) {
      for (Object elem : reserved.getValues()) {
        if (elem instanceof String) {
          message.addReservedName((String) elem);
        } else if (elem instanceof Integer) {
          int tag = (Integer) elem;
          message.addReservedRange(tag, tag + 1);
        } else if (elem instanceof IntRange) {
          IntRange range = (IntRange) elem;
          message.addReservedRange(range.getStart(), range.getEndInclusive() + 1);
        } else {
          throw new IllegalStateException("Unsupported reserved type: " + elem.getClass()
              .getName());
        }
      }
    }
    for (ExtensionsElement extension : messageElem.getExtensions()) {
      List<Declaration> decls = extension.getOptions().stream()
          .filter(o -> o.getName().equals(DECLARATION))
          .map(ProtobufSchema::toDeclaration)
          .collect(Collectors.toList());
      Map<String, OptionElement> options = mergeOptions(extension.getOptions());
      OptionElement option = options.get(FEATURES);
      FeatureSet features = null;
      if (option != null) {
        features = toFeatures(option);
      }
      option = options.get(VERIFICATION);
      VerificationState verification = null;
      if (option != null) {
        try {
          verification = VerificationState.valueOf(option.getValue().toString());
        } catch (IllegalArgumentException e) {
          // ignore
        }
      }
      for (Object elem : extension.getValues()) {
        if (elem instanceof Integer) {
          int tag = (Integer) elem;
          message.addExtensionRange(tag, tag + 1, decls, features, verification);
        } else if (elem instanceof IntRange) {
          IntRange range = (IntRange) elem;
          message.addExtensionRange(range.getStart(), range.getEndInclusive() + 1,
              decls, features, verification);
        } else {
          throw new IllegalStateException("Unsupported extensions type: " + elem.getClass()
              .getName());
        }
      }
    }
    for (ExtendElement extendElement : messageElem.getExtendDeclarations()) {
      for (FieldElement field : extendElement.getFields()) {
        Field.Label fieldLabel = field.getLabel();
        String label = fieldLabel != null ? fieldLabel.toString().toLowerCase() : null;

        FieldDefinition fd = toDynamicField(
            ctx, field, label, false, null, extendElement.getName());
        message.addExtendDefinition(fd);
      }
    }
    Map<String, OptionElement> options = mergeOptions(messageElem.getOptions());
    findOption(NO_STANDARD_DESCRIPTOR_ACCESSOR, options)
        .map(o -> Boolean.valueOf(o.getValue().toString()))
        .ifPresent(message::setNoStandardDescriptorAccessor);
    findOption(DEPRECATED, options)
        .map(o -> Boolean.valueOf(o.getValue().toString()))
        .ifPresent(message::setDeprecated);
    findOption(MAP_ENTRY, options)
        .map(o -> Boolean.valueOf(o.getValue().toString()))
        .ifPresent(message::setMapEntry);
    findOption(FEATURES, options)
        .map(ProtobufSchema::toFeatures)
        .ifPresent(message::setFeatures);
    ProtobufMeta meta = findMeta(CONFLUENT_MESSAGE_META, options);
    message.setMeta(meta);
    return message.build();
  }

  public static Declaration toDeclaration(OptionElement option) {
    if (option.getKind() != Kind.MAP) {
      throw new IllegalArgumentException("Expected option of kind MAP");
    }
    Map<String, ?> map = (Map<String, ?>) option.getValue();
    Declaration.Builder builder = Declaration.newBuilder();
    Object number = map.get(NUMBER);
    if (number != null) {
      builder.setNumber(((Number) toPrimitiveValue(number)).intValue());
    }
    Object fullName = map.get(FULL_NAME);
    if (fullName != null) {
      builder.setFullName((String) toPrimitiveValue(fullName));
    }
    Object type = map.get(DECL_TYPE);
    if (type != null) {
      builder.setType((String) toPrimitiveValue(type));
    }
    Object reserved = map.get(RESERVED);
    if (reserved != null) {
      builder.setReserved((boolean) toPrimitiveValue(reserved));
    }
    Object repeated = map.get(REPEATED);
    if (repeated != null) {
      builder.setRepeated((boolean) toPrimitiveValue(repeated));
    }
    return builder.build();
  }

  public static FeatureSet toFeatures(OptionElement option) {
    if (option.getKind() != Kind.MAP) {
      throw new IllegalArgumentException("Expected option of kind MAP");
    }
    Map<String, ?> map = (Map<String, ?>) option.getValue();
    FeatureSet.Builder builder = FeatureSet.newBuilder();
    Object fieldPresence = map.get(FIELD_PRESENCE);
    if (fieldPresence != null) {
      try {
        builder.setFieldPresence(FieldPresence.valueOf((String) toPrimitiveValue(fieldPresence)));
      } catch (IllegalArgumentException e) {
        builder.setFieldPresence(FieldPresence.FIELD_PRESENCE_UNKNOWN);
      }
    }
    Object enumType = map.get(ENUM_TYPE);
    if (enumType != null) {
      try {
        builder.setEnumType(EnumType.valueOf((String) toPrimitiveValue(enumType)));
      } catch (IllegalArgumentException e) {
        builder.setEnumType(EnumType.ENUM_TYPE_UNKNOWN);
      }
    }
    Object repeatedFieldEncoding = map.get(REPEATED_FIELD_ENCODING);
    if (repeatedFieldEncoding != null) {
      try {
        builder.setRepeatedFieldEncoding(
            RepeatedFieldEncoding.valueOf((String) toPrimitiveValue(repeatedFieldEncoding)));
      } catch (IllegalArgumentException e) {
        builder.setRepeatedFieldEncoding(RepeatedFieldEncoding.REPEATED_FIELD_ENCODING_UNKNOWN);
      }
    }
    Object utf8Validation = map.get(UTF8_VALIDATION);
    if (utf8Validation != null) {
      try {
        builder.setUtf8Validation(
            Utf8Validation.valueOf((String) toPrimitiveValue(utf8Validation)));
      } catch (IllegalArgumentException e) {
        builder.setUtf8Validation(Utf8Validation.UTF8_VALIDATION_UNKNOWN);
      }
    }
    Object messageEncoding = map.get(MESSAGE_ENCODING);
    if (messageEncoding != null) {
      try {
        builder.setMessageEncoding(
            MessageEncoding.valueOf((String) toPrimitiveValue(messageEncoding)));
      } catch (IllegalArgumentException e) {
        builder.setMessageEncoding(MessageEncoding.MESSAGE_ENCODING_UNKNOWN);
      }
    }
    Object jsonFormat = map.get(JSON_FORMAT);
    if (jsonFormat != null) {
      try {
        builder.setJsonFormat(
            JsonFormat.valueOf((String) toPrimitiveValue(jsonFormat)));
      } catch (IllegalArgumentException e) {
        builder.setJsonFormat(JsonFormat.JSON_FORMAT_UNKNOWN);
      }
    }
    return builder.build();
  }

  public static FeatureSupport toFeatureSupport(OptionElement option) {
    if (option.getKind() != Kind.MAP) {
      throw new IllegalArgumentException("Expected option of kind MAP");
    }
    Map<String, ?> map = (Map<String, ?>) option.getValue();
    FeatureSupport.Builder builder = FeatureSupport.newBuilder();
    Object editionIntroduced = map.get(EDITION_INTRODUCED);
    if (editionIntroduced != null) {
      try {
        builder.setEditionIntroduced(Edition.valueOf((String) toPrimitiveValue(editionIntroduced)));
      } catch (IllegalArgumentException e) {
        builder.setEditionIntroduced(Edition.EDITION_UNKNOWN);
      }
    }
    Object editionDeprecated = map.get(EDITION_DEPRECATED);
    if (editionDeprecated != null) {
      try {
        builder.setEditionDeprecated(Edition.valueOf((String) toPrimitiveValue(editionDeprecated)));
      } catch (IllegalArgumentException e) {
        builder.setEditionDeprecated(Edition.EDITION_UNKNOWN);
      }
    }
    Object deprecationWarning = map.get(DEPRECATION_WARNING);
    if (deprecationWarning != null) {
      builder.setDeprecationWarning((String) toPrimitiveValue(deprecationWarning));
    }
    Object editionRemoved = map.get(EDITION_REMOVED);
    if (editionRemoved != null) {
      try {
        builder.setEditionRemoved(Edition.valueOf((String) toPrimitiveValue(editionRemoved)));
      } catch (IllegalArgumentException e) {
        builder.setEditionRemoved(Edition.EDITION_UNKNOWN);
      }
    }
    Object removalError = map.get(REMOVAL_ERROR);
    if (removalError != null) {
      builder.setRemovalError((String) toPrimitiveValue(removalError));
    }
    return builder.build();
  }

  public static EditionDefault toEditionDefault(OptionElement option) {
    if (option.getKind() != Kind.MAP) {
      throw new IllegalArgumentException("Expected option of kind MAP");
    }
    Map<String, ?> map = (Map<String, ?>) option.getValue();
    EditionDefault.Builder builder = EditionDefault.newBuilder();
    Object edition = map.get(EDITION);
    if (edition != null) {
      String editionStr = (String) toPrimitiveValue(edition);
      try {
        builder.setEdition(Edition.valueOf(editionStr));
      } catch (IllegalArgumentException ex) {
        builder.setEdition(editionStr.equals("2023")
            ? Edition.EDITION_2023
            : Edition.EDITION_UNKNOWN);
      }
    }
    Object value = map.get(VALUE);
    if (value != null) {
      builder.setValue((String) toPrimitiveValue(value));
    }
    return builder.build();
  }

  public static Object toPrimitiveValue(Object value) {
    if (!(value instanceof OptionElement.OptionPrimitive)) {
      return value;
    }
    OptionElement.OptionPrimitive primitive = (OptionElement.OptionPrimitive) value;
    Object val = primitive.getValue();
    switch (primitive.getKind()) {
      case BOOLEAN:
        if (val instanceof Boolean) {
          return val;
        } else {
          return Boolean.valueOf(val.toString());
        }
      case NUMBER:
        if (val instanceof Number) {
          return val;
        } else {
          return NumberUtils.createNumber(val.toString());
        }
      default:
        return val.toString();
    }
  }

  public static FieldDefinition toDynamicField(
      Context ctx,
      FieldElement fieldElement,
      String label,
      boolean isProto3Optional,
      Integer oneofIndex,
      String extendee
  ) {
    return toDynamicField(ctx, fieldElement, fieldElement.getType(), label, isProto3Optional,
        oneofIndex, extendee);
  }

  public static FieldDefinition toDynamicField(
      Context ctx,
      FieldElement fieldElement,
      String type,
      String label,
      boolean isProto3Optional,
      Integer oneofIndex,
      String extendee
  ) {
    FieldDefinition.Builder field = FieldDefinition.newBuilder(
        ctx, fieldElement.getName(), fieldElement.getTag(), type);
    if (label != null) {
      field.setLabel(label);
    }
    if (isProto3Optional) {
      field.setProto3Optional(true);
    }
    if (extendee != null) {
      field.setExtendee(extendee);
    }
    if (oneofIndex != null) {
      field.setOneofIndex(oneofIndex);
    }
    String defaultVal = fieldElement.getDefaultValue();
    if (defaultVal != null) {
      field.setDefaultValue(defaultVal);
    }
    String jsonName = fieldElement.getJsonName();
    if (jsonName != null) {
      field.setJsonName(jsonName);
    }
    Map<String, OptionElement> options = mergeOptions(fieldElement.getOptions());
    findOption(CTYPE, options)
        .map(o -> CType.valueOf(o.getValue().toString()))
        .ifPresent(field::setCtype);
    findOption(PACKED, options)
        .map(o -> Boolean.valueOf(o.getValue().toString()))
        .ifPresent(field::setPacked);
    findOption(JSTYPE, options)
        .map(o -> JSType.valueOf(o.getValue().toString()))
        .ifPresent(field::setJstype);
    findOption(DEPRECATED, options)
        .map(o -> Boolean.valueOf(o.getValue().toString()))
        .ifPresent(field::setDeprecated);
    findOption(DEBUG_REDACT, options)
        .map(o -> Boolean.valueOf(o.getValue().toString()))
        .ifPresent(field::setDebugRedact);
    findOption(RETENTION, options)
        .map(o -> {
          try {
            return OptionRetention.valueOf(o.getValue().toString());
          } catch (IllegalArgumentException e) {
            return OptionRetention.RETENTION_UNKNOWN;
          }
        })
        .ifPresent(field::setRetention);
    List<OptionTargetType> targets = fieldElement.getOptions().stream()
        .filter(o -> o.getName().equals(TARGETS))
        .map(o -> OptionTargetType.valueOf(o.getValue().toString()))
        .collect(Collectors.toList());
    if (!targets.isEmpty()) {
      field.addTargets(targets);
    }
    List<EditionDefault> editionDefaults = fieldElement.getOptions().stream()
        .filter(o -> o.getName().equals(EDITION_DEFAULTS))
        .map(ProtobufSchema::toEditionDefault)
        .collect(Collectors.toList());
    if (!editionDefaults.isEmpty()) {
      field.addEditionDefaults(editionDefaults);
    }
    OptionElement features = options.get(FEATURES);
    if (features != null) {
      field.setFeatures(toFeatures(features));
    }
    OptionElement featureSupport = options.get(FEATURE_SUPPORT);
    if (featureSupport != null) {
      field.setFeatureSupport(toFeatureSupport(featureSupport));
    }
    ProtobufMeta meta = findMeta(CONFLUENT_FIELD_META, options);
    if (meta != null) {
      field.setMeta(meta);
    }
    return field.build();
  }

  public static Optional<OptionElement> findOption(
      String name, List<OptionElement> options) {
    return findOption(name, mergeOptions(options));
  }

  public static Optional<OptionElement> findOption(
      String name, Map<String, OptionElement> options) {
    return Optional.ofNullable(options.get(name));
  }

  public static ProtobufMeta findMeta(String name, List<OptionElement> options) {
    return findMeta(name, mergeOptions(options));
  }

  public static ProtobufMeta findMeta(String name, Map<String, OptionElement> options) {
    Optional<OptionElement> meta = findOption(name, options);
    if (!meta.isPresent()) {
      return null;
    }
    return new ProtobufMeta(
        findDoc(meta), findParams(meta), findTags(meta), findRules(meta));
  }

  public static String findDoc(Optional<OptionElement> meta) {
    return (String) findMetaField(meta, DOC_FIELD);
  }

  @SuppressWarnings("unchecked")
  public static Map<String, String> findParams(Optional<OptionElement> meta) {
    Object result = findMetaField(meta, PARAMS_FIELD);
    if (result == null) {
      return null;
    } else if (result instanceof Map) {
      Map<String, String> params = new LinkedHashMap<>();
      Map<String, String> keyValue = (Map<String, String>) result;
      String key = keyValue.get(KEY_FIELD);
      String value = keyValue.get(VALUE_FIELD);
      params.put(key, value);
      return params;
    } else if (result instanceof List) {
      List<Map<String, String>> keyValues = (List<Map<String, String>>) result;
      Map<String, String> params = new LinkedHashMap<>();
      for (Map<String, String> keyValue : keyValues) {
        String key = keyValue.get(KEY_FIELD);
        String value = keyValue.get(VALUE_FIELD);
        params.put(key, value);
      }
      return params;
    } else {
      throw new IllegalStateException("Unrecognized params type " + result.getClass().getName());
    }
  }

  public static List<String> findTags(Optional<OptionElement> meta) {
    Object result = findMetaField(meta, TAGS_FIELD);
    if (result instanceof List) {
      return (List<String>) result;
    } else {
      return result != null ? Collections.singletonList(result.toString()) : null;
    }
  }

  @SuppressWarnings("unchecked")
  public static List<Map<String, String>> findRules(Optional<OptionElement> meta) {
    Object result = findMetaField(meta, RULES_FIELD);
    if (result == null) {
      return null;
    } else if (result instanceof Map) {
      return Collections.singletonList((Map<String, String>) result);
    } else if (result instanceof List) {
      return (List<Map<String, String>>) result;
    } else {
      throw new IllegalStateException("Unrecognized rules type " + result.getClass().getName());
    }
  }

  @SuppressWarnings("unchecked")
  private static Object findMetaField(Optional<OptionElement> meta, String name) {
    OptionElement options = meta.get();
    switch (options.getKind()) {
      case OPTION:
        OptionElement option = (OptionElement) options.getValue();
        if (option.getName().equals(name)) {
          return option.getValue();
        } else {
          return null;
        }
      case MAP:
        Map<String, ?> map = (Map<String, ?>) options.getValue();
        return map.get(name);
      default:
        throw new IllegalStateException("Unexpected custom option kind " + options.getKind());
    }
  }

  private static EnumDefinition toDynamicEnum(EnumElement enumElem) {
    Map<String, OptionElement> enumOptions = mergeOptions(enumElem.getOptions());
    Boolean allowAlias = findOption(ALLOW_ALIAS, enumOptions)
        .map(o -> Boolean.valueOf(o.getValue().toString())).orElse(null);
    Boolean isDeprecated = findOption(DEPRECATED, enumOptions)
        .map(o -> Boolean.valueOf(o.getValue().toString())).orElse(null);
    FeatureSet features = findOption(FEATURES, enumOptions)
        .map(ProtobufSchema::toFeatures).orElse(null);
    EnumDefinition.Builder enumer =
        EnumDefinition.newBuilder(enumElem.getName(), allowAlias, isDeprecated, features);
    for (ReservedElement reserved : enumElem.getReserveds()) {
      for (Object elem : reserved.getValues()) {
        if (elem instanceof String) {
          enumer.addReservedName((String) elem);
        } else if (elem instanceof Integer) {
          int tag = (Integer) elem;
          enumer.addReservedRange(tag, tag);
        } else if (elem instanceof IntRange) {
          IntRange range = (IntRange) elem;
          enumer.addReservedRange(range.getStart(), range.getEndInclusive());
        } else {
          throw new IllegalStateException("Unsupported reserved type: " + elem.getClass()
              .getName());
        }
      }
    }
    for (EnumConstantElement constant : enumElem.getConstants()) {
      Map<String, OptionElement> constantOptions = mergeOptions(constant.getOptions());
      Boolean isConstDeprecated = findOption(DEPRECATED, constantOptions)
          .map(o -> Boolean.valueOf(o.getValue().toString())).orElse(null);
      Boolean isDebugRedact = findOption(DEBUG_REDACT, constantOptions)
          .map(o -> Boolean.valueOf(o.getValue().toString())).orElse(null);
      FeatureSet constFeatures = findOption(FEATURES, constantOptions)
          .map(ProtobufSchema::toFeatures).orElse(null);
      FeatureSupport constFeatureSupport = findOption(FEATURE_SUPPORT, constantOptions)
          .map(ProtobufSchema::toFeatureSupport).orElse(null);
      ProtobufMeta meta = findMeta(CONFLUENT_ENUM_VALUE_META, constantOptions);
      enumer.addValue(constant.getName(), constant.getTag(),
          meta, isConstDeprecated, isDebugRedact, constFeatures, constFeatureSupport);
    }
    ProtobufMeta meta = findMeta(CONFLUENT_ENUM_META, enumOptions);
    enumer.setMeta(meta);
    return enumer.build();
  }

  private static ServiceDefinition toDynamicService(ServiceElement serviceElement) {
    ServiceDefinition.Builder service =
        ServiceDefinition.newBuilder(serviceElement.getName());
    Map<String, OptionElement> serviceOptions = mergeOptions(serviceElement.getOptions());
    findOption(DEPRECATED, serviceOptions)
            .map(o -> Boolean.valueOf(o.getValue().toString()))
            .ifPresent(service::setDeprecated);
    findOption(FEATURES, serviceOptions)
        .map(ProtobufSchema::toFeatures)
        .ifPresent(service::setFeatures);
    for (RpcElement method : serviceElement.getRpcs()) {
      Map<String, OptionElement> methodOptions = mergeOptions(method.getOptions());
      Boolean isMethodDeprecated = findOption(DEPRECATED, methodOptions)
          .map(o -> Boolean.valueOf(o.getValue().toString())).orElse(null);
      IdempotencyLevel idempotencyLevel = findOption(IDEMPOTENCY_LEVEL, methodOptions)
          .map(o -> IdempotencyLevel.valueOf(o.getValue().toString())).orElse(null);
      FeatureSet features = findOption(FEATURES, methodOptions)
          .map(ProtobufSchema::toFeatures).orElse(null);
      service.addMethod(method.getName(), method.getRequestType(), method.getResponseType(),
          method.getRequestStreaming(), method.getResponseStreaming(),
          isMethodDeprecated, idempotencyLevel, features);
    }
    return service.build();
  }

  @Override
  public ProtoFileElement rawSchema() {
    return schemaObj;
  }

  @Override
  public boolean hasTopLevelField(String field) {
    return schemaObj != null && effectiveFile().getTypes()
            .stream()
            .map(ProtobufSchema::getFieldNames)
            .flatMap(Collection::stream)
            .anyMatch(property -> property.equals(field));
  }

  @Override
  public String schemaType() {
    return TYPE;
  }

  @Override
  public String name() {
    if (name != null) {
      return name;
    }
    String root = rootParam();
    if (root != null) {
      return checkedRoot(root);
    }
    ProtoFileElement leaf = resolvePublicImportWrapper();
    ProtoFileElement file = leaf != null ? leaf : schemaObj;
    TypeElement typeElement = firstMessage(file);
    if (typeElement == null) {
      typeElement = firstEnum(file);
    }
    if (typeElement != null) {
      String typeName = typeElement.getName();
      String packageName = file.getPackageName();
      return packageName != null && !packageName.isEmpty()
          ? packageName + '.' + typeName
          : typeName;
    }
    throw new IllegalArgumentException("Protobuf schema definition contains no type definitions");
  }

  // root, unless it names no message the schema can be rooted at.
  private String checkedRoot(String root) {
    ProtoFileElement leaf = resolvePublicImportWrapper();
    if (leaf != null && !definesMessage(leaf, root)) {
      throw new IllegalArgumentException("Protobuf schema root '" + root
          + "' is not a message in " + schemaObj.getPublicImports().get(0));
    }
    // A file's own root is one of its top-level messages, read by its records' first index.
    if (leaf == null && !declaresTopLevelMessage(schemaObj, root)) {
      throw new IllegalArgumentException("Protobuf schema root '" + root
          + "' is not a top-level message of the schema");
    }
    return root;
  }

  /**
   * For an empty file with exactly one {@code import public} and no private
   * imports other than {@code confluent/meta.proto} (for the root param),
   * returns the directly-imported {@link ProtoFileElement} provided
   * it has at least one local type. Returns null if the shape is malformed
   * (zero or multiple public imports, any other private imports, missing dep,
   * or the dep itself has no local types).
   *
   * <p>Resolution is depth-1 only: the empty wrapper must directly import a
   * non-empty file. Chains of empty wrappers are not supported.
   */
  private ProtoFileElement resolvePublicImportWrapper() {
    if (schemaObj == null) {
      return null;
    }
    if (!schemaObj.getTypes().isEmpty()) {
      return null;
    }
    if (!schemaObj.getImports().stream().allMatch(CFLT_META_LOCATION::equals)) {
      return null;
    }
    if (!schemaObj.getServices().isEmpty()) {
      return null;
    }
    if (!schemaObj.getExtendDeclarations().isEmpty()) {
      return null;
    }
    if (schemaObj.getPublicImports().size() != 1) {
      return null;
    }
    // Mirror descriptor resolution: well-known protos (timestamp, struct, etc.)
    // live in KNOWN_DEPENDENCIES, not user-provided `dependencies`. Two cheap
    // lookups avoid the HashMap allocation in `dependenciesWithLogicalTypes()`
    // — important since this method runs on the per-record serialize path.
    String depName = schemaObj.getPublicImports().get(0);
    ProtoFileElement leaf = dependencies.get(depName);
    if (leaf == null) {
      leaf = KNOWN_DEPENDENCIES.get(depName);
    }
    if (leaf == null || leaf.getTypes().isEmpty()) {
      return null;
    }
    return leaf;
  }

  /**
   * The message the file's root param names, the one its records carry, or null when it names
   * none. A name this schema was given is not one: it picks the message the schema denotes, not
   * how the file's records are read.
   */
  public String rootParam() {
    if (schemaObj == null) {
      return null;
    }
    ProtobufMeta meta = findMeta(CONFLUENT_FILE_META, schemaObj.getOptions());
    return meta != null && meta.getParams() != null ? meta.getParams().get(ROOT_KEY) : null;
  }

  /**
   * Whether this schema's records are read as any of its file's top-level messages rather than
   * as one: no root param names one, and the file, or the one a public-import wrapper re-exports,
   * declares several.
   */
  public boolean readsAsSeveralMessages() {
    if (schemaObj == null || rootParam() != null) {
      return false;
    }
    return effectiveFile().getTypes().stream()
        .filter(type -> type instanceof MessageElement).count() > 1;
  }

  private static boolean declaresTopLevelMessage(ProtoFileElement file, String fullName) {
    String packageName = file.getPackageName();
    String prefix = packageName != null && !packageName.isEmpty() ? packageName + "." : "";
    return file.getTypes().stream().anyMatch(type ->
        type instanceof MessageElement && fullName.equals(prefix + type.getName()));
  }

  // Whether the file defines a message, top-level or nested, with this full name.
  private static boolean definesMessage(ProtoFileElement file, String fullName) {
    String name = fullName;
    String packageName = file.getPackageName();
    if (packageName != null && !packageName.isEmpty()) {
      if (!name.startsWith(packageName + ".")) {
        return false;
      }
      name = name.substring(packageName.length() + 1);
    }
    List<TypeElement> types = file.getTypes();
    for (String part : name.split("\\.", -1)) {
      MessageElement found = null;
      for (TypeElement type : types) {
        if (type instanceof MessageElement && type.getName().equals(part)) {
          found = (MessageElement) type;
          break;
        }
      }
      if (found == null) {
        return false;
      }
      types = found.getNestedTypes();
    }
    return true;
  }

  /**
   * The {@link ProtoFileElement} whose types and package define this schema's
   * effective type space. For a normal schema this is {@link #schemaObj}. For
   * a resolvable empty public-import wrapper, this is the imported file.
   * Used to centralize the "look at the imported file's types instead of
   * mine" logic across {@link #toMessageIndexes}, {@link #toMessageName},
   * {@link #hasTopLevelField}, compatibility checks, etc.
   */
  public ProtoFileElement effectiveFile() {
    ProtoFileElement leaf = resolvePublicImportWrapper();
    return leaf != null ? leaf : schemaObj;
  }

  /**
   * Also equivalent are schemas that differ only in a leading dot on a custom option name. A
   * schema made from a descriptor has the dot where protoc needs it; earlier versions wrote none,
   * and their schemas must still be found. Not if the name without the dot is another extension,
   * one that an enclosing scope holds.
   */
  @Override
  public boolean equivalent(ParsedSchema schema) {
    if (ParsedSchema.super.equivalent(schema)) {
      return true;
    }
    if (schema == null || getClass() != schema.getClass()) {
      return false;
    }
    ProtobufSchema that = (ProtobufSchema) schema;
    if (schemaObj == null || that.schemaObj == null) {
      return false;
    }
    // Render the schemas again only if they can match: a lookup compares every version
    return Objects.equals(metadata, that.metadata)
        && Objects.equals(ruleSet, that.ruleSet)
        && sameButForOptionDots(canonicalString(), that.canonicalString())
        && ProtobufSchemaUtils.toLookupString(this)
            .equals(ProtobufSchemaUtils.toLookupString(that));
  }

  // Whether the texts are the same but for a dot after an opening parenthesis, as texts that
  // differ only in the leading dots of their custom option names are
  private static boolean sameButForOptionDots(String text, String other) {
    int i = 0;
    int j = 0;
    while (i < text.length() && j < other.length()) {
      char c = text.charAt(i);
      char d = other.charAt(j);
      if (c == d) {
        i++;
        j++;
      } else if (c == '.' && i > 0 && text.charAt(i - 1) == '(') {
        i++;
      } else if (d == '.' && j > 0 && other.charAt(j - 1) == '(') {
        j++;
      } else {
        return false;
      }
    }
    return i == text.length() && j == other.length();
  }

  /**
   * A primitive or external DDL root is stored as an empty file publicly importing the root's
   * file, which a schema made from the root's generated class also finds, as any message of that
   * file would. Not the reverse, so registering such a wrapper after a version holding the
   * imported file is a new version.
   */
  @Override
  public boolean canLookup(ParsedSchema prev, SchemaVersionFetcher fetcher) {
    if (ParsedSchema.super.canLookup(prev, fetcher)) {
      return true;
    }
    ProtobufSchema imported = prev instanceof ProtobufSchema
        ? ((ProtobufSchema) prev).importedFile(this) : null;
    if (imported == null) {
      return false;
    }
    if (ParsedSchema.super.canLookup(imported, fetcher)) {
      return true;
    }
    // The lookup may be normalized, while a built-in file is only ever in its raw form; but not
    // past a map entry message, whose removal would move the indexes a reader resolves.
    return !hasMapEntry(imported.schemaObj.getTypes())
        && ParsedSchema.super.canLookup(imported.normalize(), fetcher);
  }

  private static boolean hasMapEntry(List<TypeElement> types) {
    for (TypeElement type : types) {
      if (type instanceof MessageElement && (findOption(MAP_ENTRY, type.getOptions())
          .map(o -> Boolean.valueOf(o.getValue().toString())).orElse(false)
          || hasMapEntry(type.getNestedTypes()))) {
        return true;
      }
    }
    return false;
  }

  /**
   * For an empty public-import wrapper, the file it imports, with the wrapper's version, metadata
   * and rules, if the files it imports in turn have the text of those the lookup imports; else
   * null. Both were resolved in the subject's context, so they compare by content, not reference.
   */
  private ProtobufSchema importedFile(ProtobufSchema lookup) {
    ProtoFileElement imported = resolvePublicImportWrapper();
    if (imported == null || !importedTexts(imported, dependencies)
        .equals(importedTexts(lookup.schemaObj, lookup.dependencies))) {
      return null;
    }
    // The lookup's own references, so the base check's reference comparison passes: the texts
    // above stand in for it, and an import resolved on neither side compares as equal.
    return new ProtobufSchema(imported, version, null, lookup.references, dependencies,
        metadata, ruleSet, null, null, null);
  }

  // The text of each file a file imports, directly or not, by import name: the dependency of that
  // name, which descriptor resolution prefers, else the built-in file.
  private static Map<String, String> importedTexts(
      ProtoFileElement file, Map<String, ProtoFileElement> dependencies) {
    Map<String, String> texts = new HashMap<>();
    addImportedTexts(file, dependencies, texts);
    return texts;
  }

  private static void addImportedTexts(ProtoFileElement file,
      Map<String, ProtoFileElement> dependencies, Map<String, String> texts) {
    for (String name : Iterables.concat(file.getImports(), file.getPublicImports())) {
      if (texts.containsKey(name)) {
        continue;
      }
      ProtoFileElement dependency = dependencies.get(name);
      if (dependency == null) {
        dependency = KNOWN_DEPENDENCIES.get(name);
      }
      texts.put(name, dependency != null ? ProtobufSchemaUtils.toString(dependency) : null);
      if (dependency != null) {
        addImportedTexts(dependency, dependencies, texts);
      }
    }
  }

  @Override
  public String canonicalString() {
    if (schemaObj == null) {
      return null;
    }
    if (canonicalString == null) {
      // Use double-checked locking to avoid unnecessary synchronization
      synchronized (this) {
        if (canonicalString == null) {
          canonicalString = cached(CANONICAL_STRINGS, schemaObj);
        }
      }
    }
    return canonicalString;
  }

  @Override
  public String formattedString(String format) {
    if (format == null || format.trim().isEmpty()) {
      return canonicalString();
    }
    Format formatEnum = Format.get(format);
    if (formatEnum == null) {
      // Don't throw an exception for forward compatibility of formats
      log.warn("Unsupported format {}", format);
      return canonicalString();
    }
    switch (formatEnum) {
      case DEFAULT:
        return canonicalString();
      case IGNORE_EXTENSIONS:
        FormatContext ctx = new FormatContext(true, false);
        return ProtobufSchemaUtils.toFormattedString(ctx, this);
      case SERIALIZED:
        FileDescriptorProto file = toDynamicSchema().getFileDescriptorProto();
        return base64Encoder.encodeToString(file.toByteArray());
      default:
        // Don't throw an exception for forward compatibility of formats
        log.warn("Unsupported format {}", format);
        return canonicalString();
    }
  }

  @Override
  public Integer version() {
    return version;
  }

  @Override
  public List<SchemaReference> references() {
    return references;
  }

  public Map<String, String> resolvedReferences() {
    return dependencies.entrySet()
        .stream()
        .collect(Collectors.toMap(
                Map.Entry::getKey, e -> ProtobufSchemaUtils.toString(e.getValue())));
  }

  public Map<String, ProtoFileElement> dependencies() {
    return dependencies;
  }

  public Map<String, ProtoFileElement> dependenciesWithLogicalTypes() {
    Map<String, ProtoFileElement> deps = new HashMap<>(dependencies);
    for (Map.Entry<String, ProtoFileElement> entry : KNOWN_DEPENDENCIES.entrySet()) {
      if (!deps.containsKey(entry.getKey())) {
        deps.put(entry.getKey(), entry.getValue());
      }
    }
    return deps;
  }

  @Override
  public Metadata metadata() {
    return metadata;
  }

  @Override
  public RuleSet ruleSet() {
    return ruleSet;
  }

  @Override
  public ProtobufSchema normalize() {
    String normalized = ProtobufSchemaUtils.toNormalizedString(this);
    return new ProtobufSchema(
        toProtoFile(normalized),
        this.version,
        this.name,
        this.references.stream().sorted().distinct().collect(Collectors.toList()),
        this.dependencies,
        this.metadata,
        this.ruleSet,
        normalized,
        null,
        null
    );
  }

  @Override
  public void validate(boolean strict) {
    // Normalization will try to resolve types
    normalize();
    String root = rootParam();
    if (root != null) {
      // Rejects a root param naming no message the schema can be rooted at, whatever its name
      checkedRoot(root);
    }
    if (strict) {
      toDynamicSchema();
    }
  }

  @Override
  public List<String> isBackwardCompatible(ParsedSchema previousSchema) {
    if (!schemaType().equals(previousSchema.schemaType())) {
      return Lists.newArrayList("{errorType:\"DIFFERENT_SCHEMA_TYPE\", description:\""
              + "Incompatible because of different schema type\", additionalInfo:\"\"}");
    }
    final List<Difference> differences = SchemaDiff.compare(
        (ProtobufSchema) previousSchema, this
    );
    final List<Difference> incompatibleDiffs = differences.stream()
        .filter(diff -> !SchemaDiff.COMPATIBLE_CHANGES.contains(diff.getType()))
        .collect(Collectors.toList());
    boolean isCompatible = incompatibleDiffs.isEmpty();
    if (!isCompatible) {
      List<String> errorMessages = new ArrayList<>();
      for (Difference incompatibleDiff : incompatibleDiffs) {
        errorMessages.add(incompatibleDiff.toString());
      }
      return errorMessages;
    } else {
      return new ArrayList<>();
    }
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    ProtobufSchema that = (ProtobufSchema) o;
    // Can't use schemaObj as locations may differ
    return Objects.equals(version, that.version)
        && Objects.equals(references, that.references)
        && Objects.equals(canonicalString(), that.canonicalString())
        && Objects.equals(metadata, that.metadata)
        && Objects.equals(ruleSet, that.ruleSet);
  }

  @Override
  public int hashCode() {
    if (hashCode == NO_HASHCODE) {
      // Use double-checked locking to avoid unnecessary synchronization
      synchronized (this) {
        if (hashCode == NO_HASHCODE) {
          // Can't use schemaObj as locations may differ
          hashCode = Objects.hash(canonicalString(), references, version, metadata, ruleSet);
        }
      }
    }
    return hashCode;
  }

  @Override
  public String toString() {
    return canonicalString();
  }

  public GenericDescriptor toSpecificDescriptor(String originalPath) {
    String clsName = fullName(originalPath);
    if (clsName == null) {
      return null;
    }
    try {
      // resolve without initializing so no static initializer runs before the type check
      Class<?> cls = Class.forName(clsName, false, ProtobufSchema.class.getClassLoader());
      Method parseMethod = cls.getDeclaredMethod("getDescriptor");
      if (!Modifier.isStatic(parseMethod.getModifiers())
          || !GenericDescriptor.class.isAssignableFrom(parseMethod.getReturnType())) {
        throw new IllegalArgumentException("Class " + clsName
            + " is not a valid protobuf message class");
      }
      return (GenericDescriptor) parseMethod.invoke(null);
    } catch (ClassNotFoundException e) {
      throw new IllegalArgumentException("Class " + clsName + " could not be found.");
    } catch (NoSuchMethodException e) {
      throw new IllegalArgumentException("Class " + clsName
          + " is not a valid protobuf message class", e);
    } catch (IllegalAccessException | InvocationTargetException e) {
      throw new IllegalArgumentException("Not a valid protobuf builder");
    }
  }

  public String fullName() {
    return fullName(null);
  }

  public String fullName(String originalPath) {
    // A path names this file's own class; without one, as derive.type asks, an empty
    // public-import wrapper's class is its root's, in the imported file.
    ProtoFileElement file = originalPath == null ? effectiveFile() : schemaObj;
    Map<String, OptionElement> options = mergeOptions(file.getOptions());
    OptionElement javaPackageName = options.get(JAVA_PACKAGE);
    OptionElement javaOuterClassname = options.get(JAVA_OUTER_CLASSNAME);
    OptionElement javaMultipleFiles = options.get(JAVA_MULTIPLE_FILES);

    String outer = "";
    if (javaMultipleFiles == null
        || !Boolean.parseBoolean(javaMultipleFiles.getValue().toString())) {
      if (javaOuterClassname != null) {
        outer = javaOuterClassname.getValue().toString();
      } else if (originalPath != null) {
        Path path = Paths.get(originalPath).getFileName();
        if (path != null) {
          String fileName = path.toString();
          if (fileName.endsWith(".proto")) {
            fileName = fileName.substring(0, fileName.length() - ".proto".length());
          }
          outer = underscoresToCamelCase(fileName, true);
          if (hasConflictingClassName(file, outer)) {
            outer += "OuterClass";
          }
        }
      } else {
        // Can't determine full name w/o either java_outer_classname or java_multiple_files=true
        return null;
      }
    }
    String p = javaPackageName != null
        ? javaPackageName.getValue().toString()
        : file.getPackageName();
    StringBuilder inner = new StringBuilder();
    String typeName = name;
    if (typeName == null && !file.getTypes().isEmpty()) {
      typeName = name();
    }
    List<TypeElement> typeElems = toTypeElements(file, typeName);
    for (TypeElement typeElem : typeElems) {
      if (inner.length() > 0) {
        inner.append("$");
      }
      inner.append(typeElem.getName());
    }
    String d1 = (!outer.isEmpty() || inner.length() != 0 ? "." : "");
    String d2 = (!outer.isEmpty() && inner.length() != 0 ? "$" : "");
    return p + d1 + outer + d2 + inner;
  }

  private static boolean hasConflictingClassName(ProtoFileElement file, String className) {
    for (TypeElement type : file.getTypes()) {
      if (type.getName().equals(className)) {
        return true;
      }
      if (type instanceof MessageElement) {
        if (messageHasConflictingClassName(className, ((MessageElement) type))) {
          return true;
        }
      }
    }
    for (ServiceElement service : file.getServices()) {
      if (service.getName().equals(className)) {
        return true;
      }
    }
    return false;
  }

  private static boolean messageHasConflictingClassName(String className, MessageElement message) {
    for (TypeElement type : message.getNestedTypes()) {
      if (type.getName().equals(className)) {
        return true;
      }
      if (type instanceof MessageElement) {
        if (messageHasConflictingClassName(className, ((MessageElement) type))) {
          return true;
        }
      }
    }
    return false;
  }

  public MessageIndexes toMessageIndexes(String name) {
    return toMessageIndexes(name, false);
  }

  public MessageIndexes toMessageIndexes(String name, boolean normalize) {
    List<Integer> indexes = new ArrayList<>();
    ProtoFileElement file = effectiveFile();
    List<TypeElement> types = file.getTypes();
    // Walk only the name within the package, so that a message named like a package part
    // doesn't match before the message named. For an empty public-import wrapper, `file` is
    // the imported file.
    String pkg = file.getPackageName();
    if (pkg != null && !pkg.isEmpty() && name.startsWith(pkg + ".")) {
      name = name.substring(pkg.length() + 1);
    }
    String[] parts = name.split("\\.");
    for (String part : parts) {
      int i = 0;
      for (TypeElement type : types) {
        if (type instanceof MessageElement) {
          if (normalize) {
            boolean isMapEntry = findOption(MAP_ENTRY, type.getOptions())
                .map(o -> Boolean.valueOf(o.getValue().toString())).orElse(false);
            if (isMapEntry) {
              // Skip map entries if normalizing
              continue;
            }
          }
          if (type.getName().equals(part)) {
            indexes.add(i);
            types = type.getNestedTypes();
            break;
          }
          i++;
        }
      }
    }
    return new MessageIndexes(indexes);
  }

  public String toMessageName(MessageIndexes indexes) {
    StringBuilder sb = new StringBuilder();
    ProtoFileElement file = effectiveFile();
    List<TypeElement> types = file.getTypes();
    String packageName = file.getPackageName();
    boolean first = true;
    List<Integer> indexList = indexes.indexes();
    if (indexList.isEmpty()) {
      // Default to the first message
      indexList = MessageIndexes.DEFAULT_INDEX;
    }
    for (Integer index : indexList) {
      if (!first) {
        sb.append(".");
      } else {
        first = false;
      }
      MessageElement message = getMessageAtIndex(types, index);
      if (message == null) {
        throw new IllegalArgumentException("Invalid message indexes: " + indexes);
      }
      sb.append(message.getName());
      types = message.getNestedTypes();
    }
    String messageName = sb.toString();
    return packageName != null && !packageName.isEmpty()
        ? packageName + '.' + messageName
        : messageName;
  }

  private MessageElement getMessageAtIndex(List<TypeElement> types, int index) {
    int i = 0;
    for (TypeElement type : types) {
      if (type instanceof MessageElement) {
        if (index == i) {
          return (MessageElement) type;
        }
        i++;
      }
    }
    return null;
  }

  private static List<TypeElement> toTypeElements(ProtoFileElement file, String name) {
    List<TypeElement> typeElems = new ArrayList<>();
    if (name == null) {
      return Collections.emptyList();
    }
    String[] parts = name.split("\\.");
    List<TypeElement> types = file.getTypes();
    for (String part : parts) {
      for (TypeElement type : types) {
        if (type.getName().equals(part)) {
          typeElems.add(type);
          types = type.getNestedTypes();
          break;
        }
      }
    }
    return typeElems;
  }

  public static String toMapEntry(String s) {
    if (s.contains("_")) {
      s = LOWER_UNDERSCORE.to(UPPER_CAMEL, s);
    }
    return s + MAP_ENTRY_SUFFIX;
  }

  public static String toMapField(String s) {
    String[] parts = s.split("\\.");
    String lastPart = parts[parts.length - 1];
    if (lastPart.endsWith(MAP_ENTRY_SUFFIX)) {
      lastPart = lastPart.substring(0, lastPart.length() - MAP_ENTRY_SUFFIX.length());
      lastPart = UPPER_CAMEL.to(LOWER_UNDERSCORE, lastPart);
      parts[parts.length - 1] = lastPart;
    }
    return String.join(".", parts);
  }

  @Override
  public Object fromJson(JsonNode json) throws IOException {
    return ProtobufSchemaUtils.toObject(json, this);
  }

  @Override
  public JsonNode toJson(Object message) throws IOException {
    if (message instanceof JsonNode) {
      return (JsonNode) message;
    }
    return JacksonMapper.INSTANCE.readTree(ProtobufSchemaUtils.toJson((Message) message));
  }

  @Override
  public Object copyMessage(Object message) {
    // Protobuf messages are already immutable
    return message;
  }

  @Override
  public Object transformMessage(RuleContext ctx, FieldTransform transform, Object message)
      throws RuleException {
    try {
      Message msg = (Message) message;
      // Pass the schema-based descriptor which has the tags
      Descriptor desc = toDescriptor(msg.getDescriptorForType().getFullName());
      return toTransformedMessage(ctx, desc, msg, transform);
    } catch (RuntimeException e) {
      if (e.getCause() instanceof RuleException) {
        throw (RuleException) e.getCause();
      } else {
        throw e;
      }
    }
  }

  /**
   * Whether a field is the key of a map entry. Proto3 maps are repeated messages of a
   * synthesized entry type whose field 1 is the key.
   */
  private static boolean isMapKeyField(FieldDescriptor fd) {
    return fd.getContainingType().getOptions().getMapEntry() && fd.getNumber() == 1;
  }

  private static final String VARIANT_TYPE_NAME = "confluent.type.Variant";

  // Whether a field is the value of a map entry and holds a confluent.type.Variant.
  private static boolean isMapVariantValue(FieldDescriptor fd) {
    return fd.getContainingType().getOptions().getMapEntry()
        && fd.getNumber() == 2
        && fd.getJavaType() == FieldDescriptor.JavaType.MESSAGE
        && VARIANT_TYPE_NAME.equals(fd.getMessageType().getFullName());
  }

  private Object toTransformedMessage(
      RuleContext ctx, Descriptor desc, Object message, FieldTransform transform) {
    FieldContext fieldCtx = ctx.currentField();
    if (desc == null) {
      return message;
    }
    if (message instanceof List) {
      return ((List<?>) message).stream()
          .map(it -> toTransformedMessage(ctx, desc, it, transform))
          .collect(Collectors.toList());
    } else if (message instanceof Map) {
      return message;
    } else if (message instanceof Message && !isCelLeafMessage(desc)) {
      Message.Builder copy = ((Message) message).toBuilder();
      for (FieldDescriptor fd : copy.getDescriptorForType().getFields()) {
        if (isMapKeyField(fd)) {
          // A map field arrives as a list of entry messages, so the walk reaches the
          // entry's key as well as its value. A key is part of the map's identity rather
          // than a value to transform - rewriting it would move the entry - and the
          // validation walk never evaluates anything on it either.
          continue;
        }
        // Resolve by number, not by name: protobuf identifies a field by its number, and
        // renaming a field at the same number is a compatible change
        FieldDescriptor schemaFd = desc.findFieldByNumber(fd.getNumber());
        if (schemaFd == null) {
          // The schema does not declare this field, so it carries no tags and no
          // transform applies to it. Reading options off it would throw.
          continue;
        }
        Set<String> tags = getInlineTags(schemaFd);
        if (fieldCtx != null && isMapVariantValue(fd)) {
          // A variant map value takes the map field's tags, as an element of a repeated
          // variant field does, so the map's tag reaches its metadata and value.
          tags = new HashSet<>(tags);
          tags.addAll(fieldCtx.getTags());
        }
        try (FieldContext fc = ctx.enterField(
            message, schemaFd.getFullName(), schemaFd.getName(), getType(fd),
            // The producer's own field: the value below is read through it, so it is what
            // says how the value should be presented to a rule.
            tags, fd)
        ) {
          // Skip-on-null, as in the validation walk: a field with explicit presence that
          // is unset has no value to transform, and writing one back would materialize
          // it - an absent message would become present, carrying a transformed default.
          // hasPresence() covers oneof members, including the synthetic oneof of a proto3
          // optional field.
          if (fd.hasPresence() && !copy.hasField(fd)) {
            continue;
          }
          Object value = copy.getField(fd); // we can't use the schema-based fd
          Descriptor d = desc;
          if (schemaFd.getType() == Type.MESSAGE) {
            // Pass the schema-based descriptor which has the tags
            d = schemaFd.getMessageType();
          }
          Object newValue = toTransformedMessage(ctx, d, value, transform);
          if (ctx.rule().getKind() == RuleKind.CONDITION) {
            if (Boolean.FALSE.equals(newValue)) {
              throw new RuntimeException(new RuleConditionException(ctx.rule()));
            }
          } else {
            setTransformedField(ctx, copy, fd, newValue);
          }
        }
      }
      return copy.build();
    } else {
      if (fieldCtx != null) {
        try {
          Set<String> ruleTags = ctx.rule().getTags();
          if (ruleTags.isEmpty()) {
            return fieldTransform(ctx, message, transform, fieldCtx);
          } else {
            if (!RuleContext.disjoint(fieldCtx.getTags(), ruleTags)) {
              return fieldTransform(ctx, message, transform, fieldCtx);
            }
          }
        } catch (RuleException e) {
          throw new RuntimeException(e);
        }
      }
      return message;
    }
  }

  /**
   * Writes a CEL_FIELD result back into {@code fd}.
   *
   * <p>For a value-type field the executor hands back whatever the rule produced, and only a few
   * of those can be stored in a message-typed field. A {@link BigDecimal} or {@link Instant} — the
   * same shapes the Avro field setter takes — is rebuilt into the message. A message that is
   * already of the right type passes through, which is what an identity rule ({@code value})
   * produces, since the binding presents the field as its own message. A null clears the field:
   * protobuf has no null to store and {@code setField} rejects it.
   *
   * <p>Anything else is a rule authoring error, and is reported as one. Passing it to
   * {@code setField} raises a bare {@code ClassCastException} (or a {@code NullPointerException}
   * for null) naming neither the rule nor the field, which is what a broad untagged masking or
   * redaction rule reaching one of these fields would otherwise produce.
   */
  private static void setTransformedField(
      RuleContext ctx, Message.Builder parent, FieldDescriptor fd, Object value) {
    if (fd.getJavaType() != FieldDescriptor.JavaType.MESSAGE
        || !isCelLeafMessage(fd.getMessageType())) {
      parent.setField(fd, value);
      return;
    }
    Descriptor desc = fd.getMessageType();
    if (value == null) {
      parent.clearField(fd);
      return;
    }
    if (fd.isRepeated() && value instanceof List) {
      // The walk maps over a repeated field, so each element reached the rule on its own and
      // comes back needing the same rebuild.
      List<?> in = (List<?>) value;
      List<Object> out = new ArrayList<>(in.size());
      for (Object element : in) {
        out.add(rebuildValueType(ctx, parent, fd, desc, element));
      }
      parent.setField(fd, out);
      return;
    }
    parent.setField(fd, rebuildValueType(ctx, parent, fd, desc, value));
  }

  /** Turns one CEL_FIELD result into the value type's message, or reports why it cannot. */
  private static Object rebuildValueType(RuleContext ctx, Message.Builder parent,
      FieldDescriptor fd, Descriptor desc, Object value) {
    if (value == null) {
      throw valueTypeError(ctx, fd, "null", "a decimal or timestamp");
    }
    if (value instanceof Message
        && desc.getFullName().equals(((Message) value).getDescriptorForType().getFullName())) {
      // Already the right message, which is what an identity rule produces: the binding
      // presents one of these fields as its own message.
      return value;
    }
    if (DECIMAL_TYPE_NAME.equals(desc.getFullName())) {
      if (!(value instanceof BigDecimal)) {
        throw valueTypeError(ctx, fd, value.getClass().getName(), "a decimal");
      }
      BigDecimal dec = (BigDecimal) value;
      // Same mapping as DecimalUtils.fromBigDecimal: precision and scale describe the value
      // itself, not a declared column width — the reverse conversion reads precision into a
      // MathContext. A builder from the parent is used rather than the generated Decimal so
      // that a message parsed dynamically from a registered schema is written back in kind.
      Message.Builder b = parent.newBuilderForField(fd);
      b.setField(desc.findFieldByName("value"),
          ByteString.copyFrom(dec.unscaledValue().toByteArray()));
      b.setField(desc.findFieldByName("precision"), dec.precision());
      b.setField(desc.findFieldByName("scale"), dec.scale());
      return b.build();
    }
    if (!(value instanceof Instant)) {
      throw valueTypeError(ctx, fd, value.getClass().getName(), "a timestamp");
    }
    Instant instant = (Instant) value;
    Message.Builder b = parent.newBuilderForField(fd);
    b.setField(desc.findFieldByName("seconds"), instant.getEpochSecond());
    b.setField(desc.findFieldByName("nanos"), instant.getNano());
    return b.build();
  }

  /**
   * Wrapped in a RuntimeException because the transform walk cannot declare a checked exception;
   * {@link #transformMessage} unwraps a RuleException cause and rethrows it, as the condition
   * path already does.
   */
  private static RuntimeException valueTypeError(
      RuleContext ctx, FieldDescriptor fd, String actual, String expected) {
    return new RuntimeException(new RuleException(ctx.rule(),
        "Rule returned " + actual + " for field '" + fd.getFullName()
            + "', which is a " + fd.getMessageType().getFullName() + "; expected " + expected));
  }

  private static Object fieldTransform(RuleContext ctx, Object message, FieldTransform transform,
      FieldContext fieldCtx) throws RuleException {
    if (message instanceof ByteString) {
      message = ((ByteString)message).toByteArray();
    }
    Object result = transform.transform(ctx, fieldCtx, message);
    if (result instanceof byte[]) {
      result = ByteString.copyFrom((byte[]) result);
    }
    return result;
  }

  /**
   * Walk {@code message} against this schema's descriptor and evaluate every
   * inline {@code Meta.rules} CHECK constraint encountered, collecting all
   * failures into the returned list. Read-only — does not modify the message.
   *
   * <p>Two kinds of rules are evaluated:
   * <ul>
   *   <li><b>Message-level</b> ({@code Meta.message_meta.rules}) — the rule's
   *       CEL receives the message itself as {@code this}. Evaluated once
   *       per message node visited.</li>
   *   <li><b>Field-level</b> ({@code Meta.field_meta.rules}) — the rule's
   *       CEL receives the field value as {@code this}. Honors the
   *       column-level skip-on-null contract: skipped when the field is
   *       absent (oneof unset, {@code optional} scalar unset, or message
   *       field unset).</li>
   * </ul>
   *
   * <p>Failures (rules evaluating to {@code false} OR runtime CEL errors)
   * are appended to the returned list with their dotted-path location
   * (e.g. {@code addr.zip}, {@code tags[3]}). The walk continues after
   * each failure so callers see the full set rather than only the first.
   *
   * @throws org.apache.kafka.common.errors.SerializationException if the
   *     message cannot be read through this schema at all, which no rule
   *     result can express — the walk reads it through the registered
   *     descriptor so that rules see the schema's field names.
   */
  @Override
  public List<ValidationRuleError> validateMessage(
      ValidationRuleExecutor executor, Object message) {
    return validateMessage(executor, message, false);
  }

  @Override
  public List<ValidationRuleError> validateMessage(
      ValidationRuleExecutor executor, Object message, boolean failFast) {
    List<ValidationRuleError> violations = new ArrayList<>();
    if (executor == null || !(message instanceof Message)) {
      return violations;
    }
    Message msg = (Message) message;
    // Use the schema-side descriptor (carries the Meta extensions) — the
    // runtime descriptor on `msg` may not have them.
    Descriptor desc = toDescriptor(msg.getDescriptorForType().getFullName());
    if (desc == null) {
      return violations;
    }
    // The walk is driven by the caller's message throughout: it decides which fields exist,
    // which are absent, and what the values are. A rule that binds `this` to a message needs
    // one more thing, though — a view of that message in the schema's terms, since a rule's
    // CEL environment is built from the schema and `this.renamed` cannot read a field the
    // caller's class calls something else. Protobuf pairs fields by number on the wire, so
    // re-reading the message through the registered descriptor produces exactly that view.
    //
    // Whether that is needed is decided once per runtime descriptor (see needsSchemaView)
    // rather than per record. A generated class describing the same fields as the registered
    // schema skips it entirely, even though the two descriptors are distinct objects. A class
    // that has fallen behind the schema does not: under use.latest.version the schema may
    // declare a field the class has never heard of, and a rule that binds `this` can read the
    // schema's default for it, so those producers re-read every record. That cost is the
    // price of evaluating rules in the schema's terms, not an accident.
    Message schemaMsg = null;
    if (needsSchemaView(desc, msg.getDescriptorForType())) {
      try {
        schemaMsg = DynamicMessage.parseFrom(desc, msg.toByteString());
      } catch (InvalidProtocolBufferException e) {
        // The bytes the producer is about to write cannot be read through the registered
        // schema, so a consumer reading with that schema could not read them either — a
        // bytes field carrying non-UTF-8 data against a schema that declares a string, for
        // instance, which is a compatible change. Fail in the channel the caller already
        // handles rather than returning silently, and name the type so it is searchable.
        throw new SerializationException(
            "Could not read message " + desc.getFullName()
                + " through the registered schema", e);
      }
    }
    toValidatedMessage(desc, msg, schemaMsg, "", executor, failFast, violations);
    return violations;
  }

  /**
   * Whether validating a message whose runtime descriptor is {@code runtimeDesc} has to
   * re-read it through {@code desc} — true when the two disagree about any field a rule
   * could observe: its name, its type, or whether it is repeated, at any depth.
   *
   * <p>Presence deliberately does not count. Whether an unset field is absent is decided by
   * the producer's field on the producer's message, which the walk reads directly, so a
   * schema that only moved a field into or out of a oneof needs no re-read.
   *
   * <p>A field the schema declares and the caller's class does not <em>does</em> count, which
   * means a class running behind the registered schema — the {@code use.latest.version} case
   * — re-reads every record. Only an exact match skips the re-read. Narrowing that to the
   * rules that could actually observe the added field is possible but not simple: a rule
   * binding {@code this} at any ancestor can traverse into the field, and a field-level rule
   * on a message-valued field binds {@code this} to a type that need not declare rules of its
   * own, so a per-descriptor test for message-level rules would be wrong in both directions.
   *
   * <p>Memoized per runtime descriptor: both descriptors are stable for the lifetime of a
   * serializer, so this is one map lookup per record rather than a tree comparison.
   */
  private boolean needsSchemaView(Descriptor desc, Descriptor runtimeDesc) {
    if (desc == runtimeDesc) {
      return false;
    }
    return schemaViewNeeded.computeIfAbsent(runtimeDesc,
        rd -> !presentsSameValues(desc, rd, new HashSet<>()));
  }

  /**
   * Whether {@code desc} and {@code runtimeDesc} present every field they share — paired by
   * number, which is how protobuf identifies a field — under the same name, type and label,
   * recursively through message-valued fields.
   *
   * <p>A field the registered schema declares and the caller's does not counts as a
   * difference: adding a field is a compatible change, and a message-level rule may reference
   * the added field expecting the schema's default for it, which only a message read through
   * the schema can supply. Fields only the caller declares are ignored — no rule can name
   * them, and the walk skips them.
   *
   * <p>{@code visited} holds the descriptor pairs already compared, so a self-referential
   * message type terminates.
   */
  private static boolean presentsSameValues(
      Descriptor desc, Descriptor runtimeDesc, Set<String> visited) {
    if (!visited.add(desc.getFullName() + '\0' + runtimeDesc.getFullName())) {
      // Already compared on another path, or cycling back to it. Either way this pair
      // contributes no new disagreement.
      return true;
    }
    for (FieldDescriptor schemaFd : desc.getFields()) {
      if (runtimeDesc.findFieldByNumber(schemaFd.getNumber()) == null) {
        return false;
      }
    }
    for (FieldDescriptor runtimeFd : runtimeDesc.getFields()) {
      FieldDescriptor schemaFd = desc.findFieldByNumber(runtimeFd.getNumber());
      if (schemaFd == null) {
        continue;
      }
      if (!schemaFd.getName().equals(runtimeFd.getName())
          || schemaFd.getType() != runtimeFd.getType()
          || schemaFd.isRepeated() != runtimeFd.isRepeated()) {
        return false;
      }
      if (schemaFd.getType() == Type.MESSAGE
          && !presentsSameValues(schemaFd.getMessageType(), runtimeFd.getMessageType(),
              visited)) {
        return false;
      }
    }
    return true;
  }

  /**
   * Mirrors {@link #toTransformedMessage}'s value-driven dispatch shape.
   * Each call receives a {@code (descriptor, value)} pair — the registered
   * schema's descriptor and the caller's value — plus {@code schemaValue},
   * the same value read through that descriptor, or {@code null} when the
   * two descriptors present it identically and the caller's value already
   * reads as the schema does. The caller's value drives the walk; the
   * schema's view is used only where a rule binds {@code this} to a
   * message. Dispatch is on the value type:
   * <ul>
   *   <li>{@code List} — repeated field or proto3 map (which arrives as a
   *       {@code List<MapEntry>}); recurse on each element with the same
   *       descriptor and an indexed path.</li>
   *   <li>{@code Map} — Java {@code Map} adapters; nothing to walk
   *       (proto3 maps go through the {@code List} branch above).</li>
   *   <li>{@code Message} — evaluate message-level rules with
   *       {@code this = msg}; iterate fields, evaluate field-level rules,
   *       then recurse on each field's value (handles nested messages,
   *       repeated, and map descent uniformly via the value-type
   *       dispatch).</li>
   *   <li>otherwise — primitive leaf; field-level rules were already
   *       evaluated by the parent {@code Message} case.</li>
   * </ul>
   */
  private static void toValidatedMessage(
      Descriptor desc, Object value, Object schemaValue, String path,
      ValidationRuleExecutor executor, boolean failFast, List<ValidationRuleError> out) {
    if (desc == null) {
      return;
    }
    if (value instanceof List) {
      List<?> schemaElements = schemaValue instanceof List ? (List<?>) schemaValue : null;
      int i = 0;
      for (Object element : (List<?>) value) {
        // Both lists came from the same bytes, so they line up; the guard is for safety.
        Object schemaElement =
            schemaElements != null && i < schemaElements.size() ? schemaElements.get(i) : null;
        toValidatedMessage(desc, element, schemaElement, path + "[" + i + "]", executor,
            failFast, out);
        if (failFast && !out.isEmpty()) {
          return;
        }
        i++;
      }
    } else if (value instanceof Map) {
      // Proto3 maps arrive as List<MapEntry>, hitting the List branch
      // above. Java Map only appears for some adapters; no walk needed.
      return;
    } else if (value instanceof Message) {
      Message msg = (Message) value;
      // The same message in the registered schema's terms, when the two descriptors present
      // fields differently; null when they agree and `msg` already reads as the schema does.
      Message schemaMsg = schemaValue instanceof Message ? (Message) schemaValue : null;
      // Message-level rules: this = msg, type hint = desc. `this` is a message, so it has to
      // read as the schema names it.
      if (desc.getOptions().hasExtension(MetaProto.messageMeta)) {
        Meta meta = desc.getOptions().getExtension(MetaProto.messageMeta);
        Object thisValue = schemaMsg != null ? schemaMsg : msg;
        for (MetaProto.Rule rule : meta.getRulesList()) {
          evaluateOne(rule, desc, thisValue, path, executor, out);
          if (failFast && !out.isEmpty()) {
            return;
          }
        }
      }
      // Iterate the caller's own fields — same shape as toTransformedMessage's field loop —
      // and pair each to the registered schema by number, which is how protobuf identifies a
      // field. Fields the schema does not declare are skipped, so the walk visits the
      // intersection, which is the set the transform walk visits too.
      for (FieldDescriptor fd : msg.getDescriptorForType().getFields()) {
        FieldDescriptor schemaFd = desc.findFieldByNumber(fd.getNumber());
        if (schemaFd == null) {
          continue;
        }
        // Skip-on-null per proto3 presence: hasPresence() returns true for
        // any field that tracks presence (oneof, optional scalar, singular
        // message field). Non-optional plain scalars in proto3 don't track
        // presence — their typed-default value is passed through.
        // Repeated/map fields are never null in proto3; the collection
        // itself is bound to `this` (per the design's "empty == null"
        // convention for collection IS NULL).
        //
        // Both halves are read from the caller's message: whether an unset field counts as
        // absent is decided by the class that wrote it, not by the registered schema, and the
        // two can disagree — moving a field into or out of a oneof is a compatible change.
        if (fd.hasPresence() && !msg.hasField(fd)) {
          continue;
        }
        Object fieldValue = msg.getField(fd);
        // The path names the field as the registered schema does, which is what a rule
        // refers to; the value is still read through the caller's field.
        String childPath = path.isEmpty()
            ? schemaFd.getName()
            : path + "." + schemaFd.getName();
        // Where a schema view exists, every value comes from it, not just message-valued
        // ones: the two descriptors can disagree about representation as well as naming.
        // bytes and string are interchangeable at the same number — a compatible change —
        // and a rule authored as `this == 'hello'` cannot match a ByteString. The same goes
        // for a renamed enum value. Reading the field is cheap next to the re-read that
        // already happened, so there is nothing to gain from narrowing this further.
        Object schemaFieldValue = schemaMsg == null ? null : schemaMsg.getField(schemaFd);
        // Field-level rules: this = the field value as the schema presents it. Hint is the
        // field's own message descriptor for nested messages, and the field itself for
        // everything else — the declared type is what an executor needs to present the
        // value faithfully, and Java's boxes lose it: a uint64 and an int64 both arrive
        // as Long. Both come from the schema's field, since that is where the value being
        // bound comes from.
        if (schemaFd.getOptions().hasExtension(MetaProto.fieldMeta)) {
          Meta meta = schemaFd.getOptions().getExtension(MetaProto.fieldMeta);
          Object hint = (schemaFd.getJavaType() == FieldDescriptor.JavaType.MESSAGE)
              ? schemaFd.getMessageType()
              : schemaFd;
          Object thisValue = schemaFieldValue != null ? schemaFieldValue : fieldValue;
          for (MetaProto.Rule rule : meta.getRulesList()) {
            evaluateOne(rule, hint, thisValue, childPath, executor, out);
            if (failFast && !out.isEmpty()) {
              return;
            }
          }
        }
        // Recurse — the value-type dispatch handles repeated (List),
        // proto3 maps (List<MapEntry>), and singular nested messages
        // uniformly. For non-message fields the recursion lands at the
        // leaf branch and returns immediately.
        Descriptor childDesc = (schemaFd.getType() == Type.MESSAGE)
            ? schemaFd.getMessageType()
            : desc;
        toValidatedMessage(childDesc, fieldValue, schemaFieldValue, childPath, executor,
            failFast, out);
        if (failFast && !out.isEmpty()) {
          return;
        }
      }
    }
    // else: primitive leaf — no rules at this level.
  }

  private static void evaluateOne(
      MetaProto.Rule rule, Object schema, Object value,
      String fieldPath, ValidationRuleExecutor executor,
      List<ValidationRuleError> out) {
    ValidationRule validationRule =
        new ValidationRule(rule.getName(), rule.getDoc(), rule.getExpr(), rule.getSql());
    try {
      Object result = executor.execute(validationRule, schema, value);
      if (result instanceof Boolean) {
        if (Boolean.FALSE.equals(result)) {
          out.add(new ValidationRuleError(validationRule, fieldPath, null, null));
        }
      } else if (result instanceof String) {
        String msg = (String) result;
        if (!msg.isEmpty()) {
          out.add(new ValidationRuleError(validationRule, fieldPath, msg, null));
        }
      } else {
        throw new SerializationException(
            "Validation rule '" + validationRule.getName() + "' resolved to an unexpected type: "
                + (result == null ? "null" : result.getClass().getName()));
      }
    } catch (RuleException e) {
      out.add(new ValidationRuleError(validationRule, fieldPath, null, e));
    }
  }

  /**
   * Protobuf message types a CEL rule treats as a single value rather than a record. Avro
   * carries the same concepts as logical types on a primitive, so the field is a leaf there
   * and a CEL_FIELD rule reaches it; in protobuf they are messages, and without this the
   * walk descends into their internals and transforms {@code value}/{@code scale} /
   * {@code seconds}/{@code nanos} one at a time instead.
   */
  private static final String DECIMAL_TYPE_NAME = "confluent.type.Decimal";
  private static final String TIMESTAMP_TYPE_NAME = "google.protobuf.Timestamp";

  /**
   * Whether {@code desc} is one of the message types bound to CEL as a single value.
   */
  private static boolean isCelLeafMessage(Descriptor desc) {
    if (desc == null) {
      return false;
    }
    String name = desc.getFullName();
    return DECIMAL_TYPE_NAME.equals(name) || TIMESTAMP_TYPE_NAME.equals(name);
  }

  private RuleContext.Type getType(FieldDescriptor field) {
    if (field.isMapField()) {
      return RuleContext.Type.MAP;
    }
    switch (field.getType()) {
      case MESSAGE:
        // Report the same primitive type the Avro counterpart does, so that CEL_FIELD
        // applies to the field and a rule written against one format ports to the other.
        if (isCelLeafMessage(field.getMessageType())) {
          return DECIMAL_TYPE_NAME.equals(field.getMessageType().getFullName())
              ? RuleContext.Type.BYTES
              : RuleContext.Type.LONG;
        }
        return RuleContext.Type.RECORD;
      case ENUM:
        return RuleContext.Type.ENUM;
      case STRING:
        return RuleContext.Type.STRING;
      case BYTES:
        return RuleContext.Type.BYTES;
      case INT32:
      case SINT32:
      case UINT32:
      case FIXED32:
      case SFIXED32:
        return RuleContext.Type.INT;
      case INT64:
      case SINT64:
      case UINT64:
      case FIXED64:
      case SFIXED64:
        return RuleContext.Type.LONG;
      case FLOAT:
        return RuleContext.Type.FLOAT;
      case DOUBLE:
        return RuleContext.Type.DOUBLE;
      case BOOL:
        return RuleContext.Type.BOOLEAN;
      default:
        return RuleContext.Type.NULL;
    }
  }

  @Override
  public Set<String> inlineTags() {
    Set<String> tags = new LinkedHashSet<>();
    if (schemaObj == null) {
      return tags;
    }
    ProtobufMeta meta = findMeta(CONFLUENT_FILE_META, schemaObj.getOptions());
    if (meta != null && meta.getTags() != null) {
      tags.addAll(meta.getTags());
    }
    for (TypeElement type : schemaObj.getTypes()) {
      if (type instanceof MessageElement) {
        getInlineTagsRecursively(tags, (MessageElement) type);
      } else if (type instanceof EnumElement) {
        getInlineTagsRecursively(tags, (EnumElement) type);
      }
    }
    return tags;
  }

  private void getInlineTagsRecursively(Set<String> tags, MessageElement messageElem) {
    ProtobufMeta meta = findMeta(CONFLUENT_MESSAGE_META, messageElem.getOptions());
    if (meta != null && meta.getTags() != null) {
      tags.addAll(meta.getTags());
    }
    for (FieldElement field : messageElem.getFields()) {
      ProtobufMeta fieldMeta = findMeta(CONFLUENT_FIELD_META, field.getOptions());
      if (fieldMeta != null && fieldMeta.getTags() != null) {
        tags.addAll(fieldMeta.getTags());
      }
    }
    for (TypeElement type : messageElem.getNestedTypes()) {
      if (type instanceof MessageElement) {
        getInlineTagsRecursively(tags, (MessageElement) type);
      } else if (type instanceof EnumElement) {
        getInlineTagsRecursively(tags, (EnumElement) type);
      }
    }
    for (OneOfElement oneOfElement: messageElem.getOneOfs()) {
      for (FieldElement oneOfField : oneOfElement.getFields()) {
        ProtobufMeta fieldMeta = findMeta(CONFLUENT_FIELD_META, oneOfField.getOptions());
        if (fieldMeta != null && fieldMeta.getTags() != null) {
          tags.addAll(fieldMeta.getTags());
        }
      }
    }
  }

  private void getInlineTagsRecursively(Set<String> tags, EnumElement enumElem) {
    ProtobufMeta meta = findMeta(CONFLUENT_ENUM_META, enumElem.getOptions());
    if (meta != null && meta.getTags() != null) {
      tags.addAll(meta.getTags());
    }
    for (EnumConstantElement constant : enumElem.getConstants()) {
      ProtobufMeta constantMeta = findMeta(CONFLUENT_ENUM_VALUE_META, constant.getOptions());
      if (constantMeta != null && constantMeta.getTags() != null) {
        tags.addAll(constantMeta.getTags());
      }
    }
  }

  @Override
  public Map<SchemaEntity, Set<String>> inlineTaggedEntities() {
    Map<SchemaEntity, Set<String>> tags = new LinkedHashMap<>();
    ProtoFileElement schema = rawSchema();
    if (schema == null) {
      return tags;
    }
    getInlineTaggedEntitiesRecursively(tags, schema.getTypes(), "", new HashSet<>());
    return tags;
  }

  private void getInlineTaggedEntitiesRecursively(Map<SchemaEntity, Set<String>> tags,
      List<TypeElement> types, String scope, Set<String> visited) {
    for (TypeElement type : types) {
      if (type instanceof MessageElement) {
        getInlineTaggedEntitiesRecursively(tags, (MessageElement) type, scope, visited);
      }
    }
  }

  private void getInlineTaggedEntitiesRecursively(Map<SchemaEntity, Set<String>> tags,
      MessageElement message, String scope, Set<String> visited) {
    String scopedName = scope + message.getName();
    if (visited.contains(scopedName)) {
      return;
    } else {
      visited.add(scopedName);
    }
    Set<String> recordTags = getInlineTags(CONFLUENT_MESSAGE_META, message.getOptions());
    if (!recordTags.isEmpty()) {
      tags.put(new SchemaEntity(scopedName, SR_RECORD), recordTags);
    }
    for (OneOfElement oneOf : message.getOneOfs()) {
      for (FieldElement field : oneOf.getFields()) {
        Set<String> fieldTags = getInlineTags(CONFLUENT_FIELD_META, field.getOptions());
        if (!fieldTags.isEmpty()) {
          tags.put(new SchemaEntity(
              scopedName + "." + field.getName(), SR_FIELD), fieldTags);
        }
      }
    }
    for (FieldElement field : message.getFields()) {
      Set<String> fieldTags = getInlineTags(CONFLUENT_FIELD_META, field.getOptions());
      if (!fieldTags.isEmpty()) {
        tags.put(new SchemaEntity(scopedName + "." + field.getName(), SR_FIELD), fieldTags);
      }
    }
    getInlineTaggedEntitiesRecursively(tags, message.getNestedTypes(), scopedName + ".", visited);
  }


  private Set<String> getInlineTags(FieldDescriptor fd) {
    if (fd.getOptions().hasExtension(MetaProto.fieldMeta)) {
      Meta meta = fd.getOptions().getExtension(MetaProto.fieldMeta);
      return new LinkedHashSet<>(meta.getTagsList());
    }
    return Collections.emptySet();
  }

  private Set<String> getInlineTags(String optionName, List<OptionElement> options) {
    ProtobufMeta meta = ProtobufSchema.findMeta(optionName, options);
    if (meta != null) {
      if (meta.getTags() != null) {
        return new LinkedHashSet<>(meta.getTags());
      }
    }
    return Collections.emptySet();
  }

  private void modifySchemaTags(ProtoFileElement original, JsonNode node,
                                Map<SchemaEntity, Set<String>> tagsToAddMap,
                                Map<SchemaEntity, Set<String>> tagsToRemoveMap,
                                boolean addBeforeRemove) {
    Set<SchemaEntity> entityToModify = new LinkedHashSet<>(tagsToAddMap.keySet());
    entityToModify.addAll(tagsToRemoveMap.keySet());
    Map<Object, OptionElement> optionCache = new HashMap<>();
    VisibleNames names = VisibleNames.of(original, dependenciesWithLogicalTypes(), false);

    for (SchemaEntity entity : entityToModify) {
      String[] identifiers = entity.getNormalizedPath().split("\\.");
      List<OptionElement> allOptions = new LinkedList<>();
      Map<String, OptionElement> mergedOptions;
      String metaName;
      JsonNode entityNode;
      Object matchingElement;

      if (SR_RECORD == entity.getEntityType()) {
        metaName = CONFLUENT_MESSAGE_META;
        matchingElement = findMatchingElement(original, identifiers, false);
        MessageElement messageElement = (MessageElement) matchingElement;
        entityNode = findMatchingNode(node, identifiers, false);
        OptionElement cachedOptionElement = optionCache.get(matchingElement);
        if (cachedOptionElement != null) {
          allOptions.add(cachedOptionElement);
        } else {
          allOptions.addAll(messageElement.getOptions());
        }
      } else {
        metaName = CONFLUENT_FIELD_META;
        matchingElement = findMatchingElement(original, identifiers, true);
        FieldElement fieldElement = (FieldElement) matchingElement;
        entityNode = findMatchingNode(node, identifiers, true);
        OptionElement cachedOptionElement = optionCache.get(matchingElement);
        if (cachedOptionElement != null) {
          allOptions.add(cachedOptionElement);
        } else {
          allOptions.addAll(fieldElement.getOptions());
        }
      }

      String writtenName = metaOptionName(metaName, allOptions, names,
          enclosingScope(original.getPackageName(), identifiers));
      Set<String> tagsToAdd = tagsToAddMap.get(entity);
      Set<String> tagsToRemove = tagsToRemoveMap.get(entity);

      if (addBeforeRemove) {
        // Add tags to allOptions before merging so they are folded in by mergeOptions()
        if (tagsToAdd != null && !tagsToAdd.isEmpty()) {
          OptionElement newOption = new OptionElement(metaName, Kind.OPTION,
              new OptionElement(TAGS_FIELD, Kind.LIST, new ArrayList<>(tagsToAdd), false), true);
          allOptions.add(newOption);
        }
        mergedOptions = mergeOptions(allOptions);
        removeTags(mergedOptions, metaName, tagsToRemove);
      } else {
        // Merge existing options first, remove, then add directly into the merged result
        // via addTags() since mergeOptions() has already been called
        mergedOptions = mergeOptions(allOptions);
        removeTags(mergedOptions, metaName, tagsToRemove);
        if (tagsToAdd != null && !tagsToAdd.isEmpty()) {
          addTags(mergedOptions, metaName, tagsToAdd);
        }
      }
      OptionElement metaOption = mergedOptions.get(metaName);
      if (metaOption != null && !metaOption.getName().equals(writtenName)) {
        mergedOptions.put(metaName, new OptionElement(writtenName,
            metaOption.getKind(), metaOption.getValue(), metaOption.isParenthesized()));
      }
      optionCache.put(matchingElement, mergedOptions.get(metaName));
      ((ObjectNode) entityNode).replace("options", jsonMapper.valueToTree(mergedOptions.values()));
    }
  }

  // The scope a message's options are looked up from, or those of a field of a message: the
  // names of the path before the last, in the file's package
  private static String enclosingScope(String packageName, String[] identifiers) {
    StringBuilder scope = new StringBuilder(packageName == null ? "" : packageName);
    for (int i = 0; i < identifiers.length - 1; i++) {
      if (scope.length() > 0) {
        scope.append('.');
      }
      scope.append(identifiers[i]);
    }
    return scope.toString();
  }

  // The name to write an element's Confluent meta option by: as the element has it, with the
  // leading dot if it is written both ways; or for a new one, with the dot if protoc needs it
  private static String metaOptionName(
      String metaName, List<OptionElement> options, VisibleNames names, String scope) {
    boolean present = false;
    for (OptionElement option : options) {
      if (option.isParenthesized()) {
        if (option.getName().equals("." + metaName)) {
          return option.getName();
        }
        present |= option.getName().equals(metaName);
      }
    }
    return present ? metaName : names.qualify(scope, metaName);
  }

  @SuppressWarnings("unchecked")
  private void removeTags(Map<String, OptionElement> mergedOptions,
                          String metaName, Set<String> tagsToRemove) {
    if (tagsToRemove == null || tagsToRemove.isEmpty()) {
      return;
    }
    OptionElement metaOptionElement = mergedOptions.get(metaName);
    if (metaOptionElement != null) {
      LinkedHashMap<String, Object> metaMap =
          new LinkedHashMap<>((Map<String, Object>) metaOptionElement.getValue());
      Object tagsObj = metaMap.get(TAGS_FIELD);
      if (tagsObj != null) {
        List<Object> allTags;
        if (tagsObj instanceof List) {
          allTags = (List<Object>) tagsObj;
        } else {
          allTags = Collections.singletonList(tagsObj);
        }
        List<Object> remainingTags = allTags.stream()
            .filter(tag -> !tagsToRemove.contains(tag))
            .collect(Collectors.toCollection(ArrayList::new));

        if (remainingTags.isEmpty()) {
          metaMap.remove(TAGS_FIELD);
        } else {
          metaMap.put(TAGS_FIELD, remainingTags);
        }

        if (metaMap.isEmpty()) {
          mergedOptions.remove(metaName);
        } else {
          mergedOptions.put(metaName, new OptionElement(metaName, Kind.MAP, metaMap, true));
        }
      }
    }
  }

  @SuppressWarnings("unchecked")
  private void addTags(Map<String, OptionElement> mergedOptions,
                       String metaName, Set<String> tagsToAdd) {
    OptionElement metaOptionElement = mergedOptions.get(metaName);
    if (metaOptionElement != null) {
      LinkedHashMap<String, Object> metaMap =
          new LinkedHashMap<>((Map<String, Object>) metaOptionElement.getValue());
      Object tagsObj = metaMap.get(TAGS_FIELD);
      List<Object> allTags;
      if (tagsObj instanceof List) {
        allTags = new ArrayList<>((List<Object>) tagsObj);
      } else if (tagsObj != null) {
        allTags = new ArrayList<>(Collections.singletonList(tagsObj));
      } else {
        allTags = new ArrayList<>();
      }
      for (String tag : tagsToAdd) {
        if (!allTags.contains(tag)) {
          allTags.add(tag);
        }
      }
      metaMap.put(TAGS_FIELD, allTags);
      mergedOptions.put(metaName, new OptionElement(metaName, Kind.MAP, metaMap, true));
    } else {
      LinkedHashMap<String, Object> metaMap = new LinkedHashMap<>();
      metaMap.put(TAGS_FIELD, new ArrayList<>(tagsToAdd));
      mergedOptions.put(metaName, new OptionElement(metaName, Kind.MAP, metaMap, true));
    }
  }

  // Adapted from java_helpers.cc in protobuf
  public static String underscoresToCamelCase(String input, boolean capitalizeNextLetter) {
    StringBuilder result = new StringBuilder();
    for (int i = 0; i < input.length(); i++) {
      char c = input.charAt(i);
      if ('a' <= c && c <= 'z') {
        if (capitalizeNextLetter) {
          result.append(Character.toUpperCase(c));
        } else {
          result.append(c);
        }
        capitalizeNextLetter = false;
      } else if ('A' <= c && c <= 'Z') {
        if (i == 0 && !capitalizeNextLetter) {
          // Force first letter to lower-case unless explicitly told to
          // capitalize it.
          result.append(Character.toLowerCase(c));
        } else {
          // Capital letters after the first are left as-is.
          result.append(c);
        }
        capitalizeNextLetter = false;
      } else if ('0' <= c && c <= '9') {
        result.append(c);
        capitalizeNextLetter = true;
      } else {
        capitalizeNextLetter = true;
      }
    }
    return result.toString();
  }

  private static List<String> getFieldNames(TypeElement typeElement) {
    if (typeElement instanceof MessageElement) {
      return ((MessageElement) typeElement).getFields()
              .stream()
              .map(FieldElement::getName)
              .collect(Collectors.toList());
    }
    return Collections.emptyList();
  }

  public enum Format {
    DEFAULT("default"),
    IGNORE_EXTENSIONS("ignore_extensions"),
    SERIALIZED("serialized");

    private static final EnumHashBiMap<Format, String> lookup =
        EnumHashBiMap.create(Format.class);

    static {
      for (Format type : Format.values()) {
        lookup.put(type, type.symbol());
      }
    }

    private final String symbol;

    Format(String symbol) {
      this.symbol = symbol;
    }

    public String symbol() {
      return symbol;
    }

    public static Format get(String symbol) {
      return lookup.inverse().get(symbol.toLowerCase(Locale.ROOT));
    }

    public static Set<String> symbols() {
      return lookup.inverse().keySet();
    }

    @Override
    public String toString() {
      return symbol();
    }
  }

  public static class ProtobufMeta {
    private final String doc;
    private final Map<String, String> params;
    private final List<String> tags;
    private final List<Map<String, String>> rules;

    public ProtobufMeta(String doc, Map<String, String> params, List<String> tags) {
      this(doc, params, tags, null);
    }

    public ProtobufMeta(
        String doc,
        Map<String, String> params,
        List<String> tags,
        List<Map<String, String>> rules) {
      this.doc = doc;
      this.params = params;
      this.tags = tags;
      this.rules = rules;
    }

    public String getDoc() {
      return doc;
    }

    public Map<String, String> getParams() {
      return params;
    }

    public List<String> getTags() {
      return tags;
    }

    public List<Map<String, String>> getRules() {
      return rules;
    }

    public boolean isEmpty() {
      return doc == null
          && (params == null || params.isEmpty())
          && (tags == null || tags.isEmpty())
          && (rules == null || rules.isEmpty());
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      ProtobufMeta metadata = (ProtobufMeta) o;
      return Objects.equals(doc, metadata.doc)
          && Objects.equals(params, metadata.params)
          && Objects.equals(tags, metadata.tags)
          && Objects.equals(rules, metadata.rules);
    }

    @Override
    public int hashCode() {
      return Objects.hash(doc, params, tags, rules);
    }
  }
}
