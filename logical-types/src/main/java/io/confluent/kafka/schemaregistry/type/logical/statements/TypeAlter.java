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

package io.confluent.kafka.schemaregistry.type.logical.statements;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.MissingNode;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.EnumDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.OneofDescriptor;
import io.confluent.kafka.schemaregistry.CompatibilityLevel;
import io.confluent.kafka.schemaregistry.CompatibilityPolicy;
import io.confluent.kafka.schemaregistry.ParsedSchema;
import io.confluent.kafka.schemaregistry.SimpleParsedSchemaHolder;
import io.confluent.kafka.schemaregistry.client.SchemaMetadata;
import io.confluent.kafka.schemaregistry.client.rest.entities.Config;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaReference;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.RegisterSchemaRequest;
import io.confluent.kafka.schemaregistry.json.JsonSchema;
import io.confluent.kafka.schemaregistry.protobuf.ProtobufSchema;
import io.confluent.kafka.schemaregistry.type.logical.LogicalType;
import io.confluent.kafka.schemaregistry.type.logical.LogicalTypeConversion;
import io.confluent.kafka.schemaregistry.type.logical.Rule;
import io.confluent.kafka.schemaregistry.type.logical.Schema;
import io.confluent.kafka.schemaregistry.type.logical.Schema.EnumValue;
import io.confluent.kafka.schemaregistry.type.logical.Schema.Field;
import io.confluent.kafka.schemaregistry.type.logical.Schema.UnionBranch;
import io.confluent.kafka.schemaregistry.type.logical.SchemaType;
import io.confluent.kafka.schemaregistry.type.logical.avro.LogicalTypeToAvroConverter;
import io.confluent.kafka.schemaregistry.type.logical.json.JsonToLogicalTypeConverter;
import io.confluent.kafka.schemaregistry.type.logical.protobuf.CommonConstants;
import io.confluent.kafka.schemaregistry.type.logical.protobuf.LogicalTypeToProtoConverter;
import io.confluent.kafka.schemaregistry.type.logical.protobuf.ProtoToLogicalTypeConverter;
import io.confluent.kafka.schemaregistry.utils.JacksonMapper;
import io.confluent.kafka.schemaregistry.type.logical.provenance.ProvenanceReport;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Applies the actions of an ALTER TYPE to the most recent version of a type, soft-deleted or not,
 * as a logical type, and gives the result for the caller to register as a new version.
 *
 * <p>An edit must not change what the existing data means: a renamed Avro field keeps its old
 * name as an alias, and every Protobuf field keeps its number, so a drop does not renumber the
 * fields after it.
 */
public final class TypeAlter {

  /** The WITH property that names a type's format. */
  public static final String FORMAT = "format";
  /** The WITH property that sets the compatibility policy of a type's subject. */
  public static final String COMPATIBILITY_POLICY = "compatibility.policy";
  private static final Set<String> POLICIES = Set.of("LOGICAL", "STRICT", "LENIENT");
  // Protobuf keeps these field numbers for its own use, and refuses a schema that has one.
  private static final int RESERVED_FIRST = 19_000;
  private static final int RESERVED_LAST = 19_999;
  private static final int MAX_NUMBER = 536_870_911;
  // The words of a JSON schema that say nothing of what a value is.
  private static final Set<String> SAYS_NOTHING = Set.of("$ref", "title", "description",
      "$comment", "default", "examples", "deprecated", "readOnly", "writeOnly",
      "contentMediaType", "contentEncoding", "connect.index", "logical.ref");
  private static final String KEY_SUFFIX = "-key";
  private static final String VALUE_SUFFIX = "-value";

  /** What a tool knows of the type it alters that this package doesn't. */
  public static final class Options {

    private boolean columns;
    private Function<String, String> noReferences;
    private Consumer<LogicalType> check = lt -> { };

    /**
     * Whether the type is a topic's own, whose attributes are columns: their names compare
     * whatever their case, and its key and value types share their constraints' names.
     */
    public Options columns(boolean columns) {
      this.columns = columns;
      return this;
    }

    /**
     * Asked with the name of each type the altered type would refer to: the refusal if it may
     * not refer to that type, or null if it may. Not set, it may refer to any.
     */
    public Options noReferences(Function<String, String> noReferences) {
      this.noReferences = noReferences;
      return this;
    }

    /** The tool's own last check of the edited type, which refuses by throwing. */
    public Options check(Consumer<LogicalType> check) {
      this.check = Objects.requireNonNull(check, "check");
      return this;
    }
  }

  /** The new version a CREATE TYPE or ALTER TYPE makes, for the caller to register. */
  public static final class Result {

    private final SchemaType format;
    private final SchemaMetadata base;
    private final int version;
    private final LogicalType edited;
    private final String policy;

    Result(SchemaType format, SchemaMetadata base, int version, LogicalType edited,
        String policy) {
      this.format = format;
      this.base = base;
      this.version = version;
      this.edited = edited;
      this.policy = policy;
    }

    public SchemaType format() {
      return format;
    }

    /**
     * The version edited: the most recent one, soft-deleted or not. Of a created type, the last
     * version it had when it was dropped, or null if it is new.
     */
    public SchemaMetadata base() {
      return base;
    }

    /**
     * The number the new version takes; another by then means the type changed meanwhile. The
     * request from {@link #request()} carries it, so that the registry refuses it then.
     */
    public int version() {
      return version;
    }

    /**
     * The new version, or null if the statement makes none: it changes only the subject's
     * settings, or leaves the type as it is stored.
     */
    public LogicalType edited() {
      return edited;
    }

    /**
     * The compatibility policy to give the subject, or null to leave it: the statement's, or
     * for a created type whose statement names none, the caller's.
     */
    public String policy() {
      return policy;
    }

    /**
     * The request that registers the new version, as logical types DDL, with its version, so
     * that the registry refuses it if another version was registered meanwhile; null if the
     * statement makes no new version.
     */
    public RegisterSchemaRequest request() {
      if (edited == null) {
        return null;
      }
      RegisterSchemaRequest request = Formats.request(format, edited);
      request.setVersion(version);
      return request;
    }
  }

  private final TypeLookup lookup;
  private final List<AlterAction> actions;
  private final String subject;

  private SchemaType format;
  private LogicalType original;
  private Schema root;
  private final Map<String, Schema> namedTypes = new LinkedHashMap<>();
  // The named types of the type text parsed last, those it refers to among them.
  private Map<String, Schema> parsedTypes = Map.of();
  private Map<String, String> parsedImports = Map.of();
  private final Map<String, KnownTypes> referredTypes = new HashMap<>();
  private final Map<String, TypeReferences.Referred> referredRead = new HashMap<>();
  private final Set<String> externalTypes = new LinkedHashSet<>();
  // The names of the types other types declare, in the version a statement starts from.
  private final Set<String> declaredElsewhere = new HashSet<>();
  private final Map<String, String> externalImports = new LinkedHashMap<>();
  private final List<SchemaReference> references = new ArrayList<>();
  private final Map<String, String> resolved = new LinkedHashMap<>();
  // The types the statement names: theirs to move to another version.
  private final Set<String> stated = new HashSet<>();
  // Where the $refs of the JSON schema edited go, by the names the type is read by.
  private Map<String, Set<String>> placesStored = Map.of();
  // The Protobuf field numbers of every version.
  private final TreeSet<Integer> usedNumbers = new TreeSet<>();
  // The root message of the version being edited, and of every version, for the numbers
  // nested messages have used.
  private Message current;
  // The attributes this statement drops, by their names before and in it, which it may not give
  // another attribute.
  private final Set<String> dropped = new HashSet<>();
  // The attributes within others the statement has dropped, each by its path.
  private final Set<List<String>> droppedWithin = new LinkedHashSet<>();
  // The attributes within others an action gave a type in place of another subject's, whose
  // attributes it does not read, by path; the value names that type.
  private final Map<List<String>, String> opaqueWithin = new LinkedHashMap<>();
  // And those it has added, or a type given anew brought, by the name each was added under.
  private final Set<List<String>> addedWithin = new HashSet<>();
  private final Map<List<String>, String> addedAs = new HashMap<>();
  // The ROWs within an attribute a drop left with none, each by its path.
  private final Set<List<String>> emptied = new HashSet<>();
  // While a Protobuf type is marked: the path of the attribute the action adds, whose members
  // keep the numbers said for them, as those of an attribute of the type itself do.
  private List<String> adding;
  // The name each attribute within another that the statement renamed has in the version
  // edited, by the path it has now.
  private final Map<List<String>, String> previousWithin = new HashMap<>();
  // On a Protobuf field the statement renamed, while it is numbered: the name it is stored by.
  // No statement can say a property of this name, and none is written with it.
  private static final String STORED_NAME = "\u0001stored.name";
  // On a Protobuf member the version edited has not, while it is numbered: made by the
  // statement before the action, whose number this statement gave it and is kept, or made by the
  // action, which takes the next number free. Neither is written.
  private static final String MADE_BEFORE = "\u0001made.before";
  private static final String MADE_NOW = "\u0001made.now";
  // On an Avro field renamed within another, until its default is read: the name it had.
  private static final String RENAMED_FROM = "\u0001renamed.from";
  // The names of the previous version of attributes this statement renames, by their new names.
  private final Map<String, String> previousNames = new HashMap<>();
  // The attributes this statement adds, by their names in it.
  private final Set<String> added = new HashSet<>();
  // The version the statement edits.
  private SchemaMetadata editing;
  // Whether the Avro names are pinned as the type stands: no action since has given it a type
  // that could have a name of its own.
  private boolean avroNamesPinned;
  // The type an action gives anew, whose names are no more the type's; null outside such
  // an action.
  private Schema replacing;
  // Whether a name the type had for a definition is now a document's: the reference that
  // had the definition may be of no more use, though no name is.
  private boolean renamed;
  // The version edited as a Protobuf type, its names pinned, before any action.
  private Schema editedPinned;
  // Whether an action within an attribute said a type by name, to be of its latest version.
  private boolean said;
  private final List<Message> versions = new ArrayList<>();
  // The compatibility policy a SET WITH gives the subject, or null to leave it.
  private String policy;
  // The references moved from a soft-deleted version to the latest live one of their types.
  private final List<ColumnIds.Move> moved = new ArrayList<>();

  private final Consumer<LogicalType> check;
  // Whether this is a topic's own type, whose attributes are columns of case-insensitive names.
  private final boolean columns;
  // The refusal of a type the altered one would refer to, if it may refer to none; or null.
  private final Function<String, String> noReferences;

  private TypeAlter(TypeLookup lookup, String subject, List<AlterAction> actions,
      Options options) {
    this.lookup = lookup;
    this.actions = actions;
    this.subject = subject;
    this.check = options.check;
    this.columns = options.columns;
    this.noReferences = options.noReferences;
  }

  // For a type created again over its dropped versions: no statement alters it.
  private TypeAlter(TypeLookup lookup, String subject) {
    this(lookup, subject, null, new Options());
  }

  /**
   * The new version the actions make of a type, checked as far as it can be without the
   * registry: the caller sets the policy, if the result has one, and registers the edited type
   * as the result's version.
   */
  public static Result alter(TypeLookup lookup, String subject, List<AlterAction> actions,
      Options options) {
    return new TypeAlter(lookup, subject, actions, options).run();
  }

  /**
   * The version a new version of a subject gets: one more than any, soft-deleted or not, as
   * the registry numbers them. Read before the version a statement edits, it makes the
   * registration fail if another statement registered one meanwhile.
   */
  static int nextVersion(TypeLookup lookup, String subject) {
    return lookup.versions(subject, true).stream().mapToInt(Integer::intValue).max()
        .orElse(0) + 1;
  }

  /** Removes a property by its name, ignoring case, returning its value or the fallback. */
  static String removeIgnoreCase(Map<String, String> props, String key,
      String otherwise) {
    for (String k : new ArrayList<>(props.keySet())) {
      if (k.equalsIgnoreCase(key)) {
        return props.remove(k);
      }
    }
    return otherwise;
  }

  /**
   * Takes the compatibility policy out of a WITH, upper-cased, or returns null if it has none.
   */
  static String removePolicy(Map<String, String> with) {
    String policy = removeIgnoreCase(with, COMPATIBILITY_POLICY, null);
    if (policy == null) {
      return null;
    }
    String upper = policy.toUpperCase(Locale.ROOT);
    if (!POLICIES.contains(upper)) {
      throw new TypeRefusedException("Unknown " + COMPATIBILITY_POLICY + " '" + policy
          + "': it is LOGICAL, STRICT or LENIENT");
    }
    return upper;
  }

  /**
   * Refuses a Protobuf type created again over its dropped versions if the last of them has
   * what a statement's type cannot carry, or is several messages, as an ALTER of it is
   * refused: the new version would lose it, and stored values could be read wrongly.
   */
  static void refuseUncarriedAfterDrop(TypeLookup lookup, String subject, SchemaMetadata md) {
    new TypeAlter(lookup, subject).refuseUncarried(md, "created again");
    // Whatever the subject's compatibility level, which may be none.
    if (ProtoToLogicalTypeConverter.isMultiMessageRoot(
        lookup.logicalType(subject, md).getRootSchema())) {
      throw new TypeRefusedException("Type " + subject + " cannot be created again: it is "
          + "several Protobuf messages, and would be registered as one, leaving the records "
          + "of the others unreadable. Register its new version as a Protobuf schema");
    }
  }

  /**
   * A Protobuf type created again over its dropped versions, numbered as an ALTER of the last of
   * them would number it: an attribute keeps the number of its namesake, at every level, and any
   * other is numbered above every number used, so none reads another's data.
   */
  static LogicalType numberedAfterDrop(TypeLookup lookup, String subject, SchemaMetadata md,
                      LogicalType lt) {
    return new TypeAlter(lookup, subject).numberAfterDrop(md, lt);
  }

  private LogicalType numberAfterDrop(SchemaMetadata md, LogicalType lt) {
    LogicalType last = lookup.logicalType(subject, md);
    final Schema old = targetOf(last);
    format = SchemaType.PROTOBUF;
    original = lt;
    root = lt.getRootSchema();
    namedTypes.putAll(lt.getNamedTypes());
    if (target().getType() != Schema.Type.STRUCT || old.getType() != Schema.Type.STRUCT) {
      return lt;
    }
    recordUsedNumbers();
    declaredElsewhere.addAll(last.getExternalTypes());
    declaredElsewhere.addAll(lt.getExternalTypes());
    Messages at = new Messages(Message.of(old, last.getNamedTypes()), versions);
    setStruct(renumbered(target(), old, at, null, null).getFields());
    // And the name and package its last version's root message had, which a record written
    // by it is read by: under another it is no record of the type.
    boolean named = last.getName() != null && lt.getName() != null;
    return new LogicalType(named ? last.getName() : lt.getName(),
        named ? last.getNamespace() : lt.getNamespace(), root, namedTypes,
        lt.getExternalTypes(), lt.getExternalImports(), lt.getReferences(),
        lt.getResolvedReferences(), lt.getDefaultValues());
  }

  /**
   * An Avro type created again over its dropped versions, with a null default for each nullable
   * field it adds to the last of them, as an ALTER of it gives one: Avro reads their data by it.
   */
  static LogicalType defaultedAfterDrop(TypeLookup lookup, String subject, SchemaMetadata md,
                       LogicalType lt) {
    return new TypeAlter(lookup, subject).defaultAfterDrop(md, lt);
  }

  private LogicalType defaultAfterDrop(SchemaMetadata md, LogicalType lt) {
    Schema old = targetOf(lookup.logicalType(subject, md));
    root = lt.getRootSchema();
    namedTypes.putAll(lt.getNamedTypes());
    setTarget(withDefaults(old, target(), null));
    return new LogicalType(lt.getName(), lt.getNamespace(), root, namedTypes,
        lt.getExternalTypes(), lt.getExternalImports(), lt.getReferences(),
        lt.getResolvedReferences(), lt.getDefaultValues());
  }

  /**
   * Refuses an Avro or JSON type created again over its dropped versions whose attributes Schema
   * Registry's provenance pairs with the last of them otherwise than an ALTER of it would, as if
   * it kept every attribute of the same name and added the others.
   */
  static void refuseOtherColumnsAfterDrop(TypeLookup lookup, String subject,
      SchemaType format, SchemaMetadata md, LogicalType lt) {
    TypeAlter editor = new TypeAlter(lookup, subject);
    editor.format = format;
    editor.refuseOtherColumns(md, lt, md.getVersion() + 1);
  }

  /**
   * Drops an alias that is now another attribute's name, unless it is the attribute's own in the
   * version edited: it would make both attributes the one it names, as in a swap through a third
   * name, or swap them back and forth.
   */
  private void dropStaleAliases() {
    Schema target = target();
    if (format != SchemaType.AVRO || target.getType() != Schema.Type.STRUCT) {
      return;
    }
    Set<String> names = target.getFields().stream().map(Field::getName)
        .collect(Collectors.toSet());
    // And the names the others are stored under, which this statement may have changed.
    target.getFields().stream().map(Field::getName).filter(n -> !added.contains(n))
        .map(this::previousName).forEach(names::add);
    // The type's own struct as the version edited has it.
    Schema stored = original.getRootSchema();
    if (stored.getType() == Schema.Type.NAMED_TYPE_REF) {
      stored = original.getNamedTypes().getOrDefault(stored.getQualifiedName(), stored);
    }
    List<Field> fields = new ArrayList<>();
    boolean dropped = false;
    for (Field field : target.getFields()) {
      // And within it, in every ROW: an alias the version edited has, not one said now.
      Field had = added.contains(field.getName()) || stored.getType() != Schema.Type.STRUCT
          ? null : stored.getField(previousName(field.getName()));
      Schema inner = withoutStaleAliases(field.getSchema(), had == null ? null : had.getSchema(),
          List.of(field.getName()));
      Field f = inner == field.getSchema() ? field
          : copy(field, field.getName(), inner, field.getParams());
      dropped = dropped || f != field;
      List<String> kept = keptAliases(f, added.contains(f.getName()) ? f.getName()
          : previousName(f.getName()), names, had == null ? Set.of()
          : new HashSet<>(had.getAliases()), takenBeside(target.getFields(), field, this.dropped,
            stored, had), Formats.segment(f.getName()));
      if (kept.size() == f.getAliases().size()) {
        fields.add(f);
        continue;
      }
      Map<String, Object> params = new LinkedHashMap<>(f.getParams());
      if (kept.isEmpty()) {
        params.remove(Schema.AVRO_ALIASES);
      } else {
        params.put(Schema.AVRO_ALIASES, String.join(",", kept));
      }
      fields.add(copy(f, f.getName(), f.getSchema(), params));
      dropped = true;
    }
    if (dropped) {
      setStruct(fields);
    }
  }

  private LogicalType edited() {
    return new LogicalType(original.getName(), original.getNamespace(), root, namedTypes,
        externalTypes, externalImports, references, resolved, Map.of());
  }

  private Result run() {
    // Read first, so that a version registered after the one edited is caught.
    List<Integer> versions = lookup.versions(subject, true);
    int version = versions.stream().mapToInt(Integer::intValue).max().orElse(0) + 1;
    SchemaMetadata md = lookup.latest(subject);
    if (md == null) {
      throw new TypeRefusedException("Unknown type " + subject);
    }
    // A new version continues the most recent one, soft-deleted or not, as provenance pairs it.
    boolean softDeleted = md.getVersion() < version - 1;
    if (softDeleted) {
      md = mostRecent(version - 1);
    }
    editing = md;
    format = Formats.ofSchemaType(md.getSchemaType());
    original = lookup.logicalType(subject, md);
    // A param of the package's own, which a stored version may carry, is not read from it.
    root = withoutInternalParams(original.getRootSchema());
    original.getNamedTypes().forEach((n, s) -> namedTypes.put(n, withoutInternalParams(s)));
    externalTypes.addAll(original.getExternalTypes());
    declaredElsewhere.addAll(original.getExternalTypes());
    externalImports.putAll(original.getExternalImports());
    references.addAll(original.getReferences());
    resolved.putAll(original.getResolvedReferences());
    if (format == SchemaType.PROTOBUF) {
      pinProtobufNames(md);
      recordProtobufNumbers();
      current = Message.of(target(), namedTypes);
      editedPinned = target();
      // A move takes no number: every version's numbers are read only for a statement
      // that may take one.
      if (!actions.stream().allMatch(a -> a instanceof AlterAction.MoveAttribute)) {
        recordUsedNumbers();
      }
    }

    List<String> order = attributeNames();
    List<String> orderWithin = attributesWithin();
    boolean changesSchema = false;
    boolean moved = false;
    boolean movedWithin = false;
    for (AlterAction action : actions) {
      if (!(action instanceof AlterAction.MoveAttribute)) {
        changesSchema |= apply(action);
      } else if (action.within().isEmpty()) {
        moved |= apply(action);
      } else {
        movedWithin |= apply(action);
      }
    }
    // Moves that leave the attributes in the order they were in change nothing.
    changesSchema |= moved && !order.equals(attributeNames());
    changesSchema |= movedWithin && !orderWithin.equals(attributesWithin());
    // A struct of no attributes is no schema in any format; judged on what the actions leave.
    if (target().getType() == Schema.Type.STRUCT && target().getFields().isEmpty()) {
      throw new TypeRefusedException("Type " + subject + " would have no attributes; drop the "
          + (columns ? "topic" : "type") + " instead");
    }
    refuseEmptied();

    LogicalType edited = null;
    if (changesSchema) {
      if (format == SchemaType.PROTOBUF) {
        refuseUncarried(md, "altered");
      }
      dropStaleAliases();
      recompileRules();
      if (format == SchemaType.JSON) {
        refuseReadAsOne(md);
        restoreDirectRefs();
      }
      dropUnusedReferences();
      moveDeletedReferences();
      refuseOlderReferences(lookup, subject, original.getReferences(), references, policy,
          "Type " + subject + " cannot be changed so", "drop");
      if (format == SchemaType.JSON) {
        refuseNewOverlaps(null, null);
      }
      edited = edited();
      ParsedSchema stored = lookup.parse(md);
      ParsedSchema written;
      try {
        written = ColumnIds.nativeOf(subject, format, edited, refused());
      } catch (TypeRefusedException e) {
        // No schema can be made of a name that is two types or two versions: say that.
        TypeReferences.requireOneOfEach(lookup, subject, references, refused());
        refuseWrappedOneof(stored);
        throw e;
      }
      if (writesWhatIsStored(md, stored, written)) {
        edited = null;
      } else {
        TypeReferences.requireOneOfEach(lookup, subject, references, refused());
        if (format == SchemaType.PROTOBUF) {
          refuseWrittenOtherwise(stored, written, "altered");
          refuseTakenNames(stored, written);
        }
        if (format == SchemaType.JSON) {
          refuseWrittenOtherwise(stored, written, "altered");
          // And by the definitions of the documents referred to, as the two schemas have
          // them: each at the version its reference is to.
          refuseNewOverlaps(stored, written);
          if (written instanceof JsonSchema) {
            refuseReadAsOne((JsonSchema) written, "changed so");
          }
        }
        refuseOtherColumns(md, edited, version);
        refuseIncompatible(lookup, subject, format, md, softDeleted, versions, edited, policy,
            refused(), v -> "version " + v + " of type " + subject);
        check.accept(edited);
      }
    }
    return new Result(format, md, version, edited, policy);
  }

  // Whether the statement leaves the version edited as it is stored: the same schema, the same
  // references, and each property the writer sets. Such a statement makes no version, however
  // its actions came to it: a type said as it is read, or an attribute added and dropped.
  private static boolean writesWhatIsStored(SchemaMetadata md, ParsedSchema stored,
      ParsedSchema written) {
    if (!written.canonicalString().equals(stored.canonicalString())
        && !declaresTheSameInAnotherOrder(stored, written)
        || !new HashSet<>(written.references()).equals(new HashSet<>(stored.references()))) {
      return false;
    }
    Map<String, String> had = md.getMetadata() == null ? null : md.getMetadata().getProperties();
    Map<String, String> sets = written.metadata() == null ? null
        : written.metadata().getProperties();
    return sets == null || sets.isEmpty()
        || had != null && had.entrySet().containsAll(sets.entrySet());
  }

  // The file that declares the options metadata is written in: a writer before this one
  // imported it only for the file's own option, and a type stored so is the same type.
  private static final String META_IMPORT = "import \"confluent/meta.proto\";";

  // A Protobuf message's nested messages and enums are written in the order of the attributes
  // they are of, and a oneof is read after the fields beside it: the two files may so declare
  // the same types in another order. The same lines, and the same messages by their names.
  private static boolean declaresTheSameInAnotherOrder(ParsedSchema stored,
      ParsedSchema written) {
    if (!(stored instanceof ProtobufSchema) || !(written instanceof ProtobufSchema)
        || !sortedLines(stored).equals(sortedLines(written))) {
      return false;
    }
    try {
      Descriptor was = ((ProtobufSchema) stored).toDescriptor();
      Descriptor now = ((ProtobufSchema) written).toDescriptor();
      return was != null && now != null
          && unordered(was.getFile().toProto()).equals(unordered(now.getFile().toProto()));
    } catch (RuntimeException e) {
      return false;
    }
  }

  private static List<String> sortedLines(ParsedSchema schema) {
    return schema.canonicalString().lines()
        .filter(line -> !line.isBlank() && !line.equals(META_IMPORT))
        .sorted().collect(Collectors.toList());
  }

  private static FileDescriptorProto unordered(FileDescriptorProto file) {
    // The files imported are told by the lines.
    FileDescriptorProto.Builder builder = file.toBuilder().clearMessageType()
        .clearDependency().clearPublicDependency().clearWeakDependency();
    file.getMessageTypeList().forEach(message -> builder.addMessageType(unordered(message)));
    return builder.build();
  }

  // A message with the types it declares, at every level, in the order of their names.
  private static DescriptorProto unordered(DescriptorProto message) {
    DescriptorProto.Builder builder = message.toBuilder().clearNestedType().clearEnumType();
    message.getNestedTypeList().stream().map(TypeAlter::unordered)
        .sorted(Comparator.comparing(DescriptorProto::getName))
        .forEach(builder::addNestedType);
    message.getEnumTypeList().stream()
        .sorted(Comparator.comparing(EnumDescriptorProto::getName))
        .forEach(builder::addEnumType);
    return builder.build();
  }

  // A new version is written from the logical type, which carries neither what only a proto2
  // file has, such as required fields and defaults, nor the numbers and names a message or
  // enum reserves, nor which of its encodings an integer has. The first would be lost, the
  // second free for a new field to take, and the third changed, so stored values read wrongly.
  private void refuseUncarried(SchemaMetadata md, String done) {
    ParsedSchema schema = lookup.parse(md);
    if (!(schema instanceof ProtobufSchema)) {
      return;
    }
    FileDescriptorProto file = ((ProtobufSchema) schema).toDescriptor().getFile().toProto();
    String lost = !"proto3".equals(file.getSyntax())
        ? "it is not a proto3 file, and would be registered as one, without its required "
          + "fields and defaults"
        : reserves(file.getMessageTypeList(), file.getEnumTypeList())
          ? "it reserves field numbers or names, which would be dropped, and a new field "
            + "could then take one"
        : reencoded(file.getMessageTypeList());
    if (lost != null) {
      throw new TypeRefusedException("Type " + subject + " cannot be " + done + ": " + lost
          + ". Register its new version as a Protobuf schema");
    }
  }

  // Four kinds of field are written otherwise than the file declares them. A map is written
  // as a repeated field of an entry message: the same bytes, and another kind of field to
  // the registry and to generated code. A google.protobuf wrapper is written as the scalar
  // it wraps, which is other bytes. An entry's key and value are numbered as the writer
  // numbers them. And a oneof wrapped in a message of its own is written as a oneof of the
  // message that has the field. A version that still has such a field is refused.
  private void refuseWrittenOtherwise(ParsedSchema stored, ParsedSchema written, String done) {
    if (format == SchemaType.JSON) {
      refuseEntriesWrittenAsObject(stored, written, done);
      return;
    }
    if (!(stored instanceof ProtobufSchema) || !(written instanceof ProtobufSchema)) {
      return;
    }
    Descriptor was;
    Descriptor now;
    try {
      was = ((ProtobufSchema) stored).toDescriptor();
      now = ((ProtobufSchema) written).toDescriptor();
    } catch (RuntimeException e) {
      // A file that is no valid Protobuf is refused as that (refuseTakenNames).
      return;
    }
    if (was == null || now == null) {
      return;
    }
    Set<String> seen = new HashSet<>();
    // The root's fields are the attributes, which a statement tells what becomes of; a type
    // created again has no statement to tell it.
    String field = writtenOtherwise(was, now, seen, root == null ? null : unionsKept());
    // And the messages beside the root that no field of it comes to, which are written by
    // their names.
    for (Descriptor peer : was.getFile().getMessageTypes()) {
      if (field == null) {
        field = writtenOtherwise(peer, now.getFile().findMessageTypeByName(peer.getName()),
            seen, null);
      }
    }
    if (field != null) {
      throw new TypeRefusedException("Type " + subject + " cannot be " + done + ": field "
          + field + ". Drop the attribute, or register its new version as a Protobuf schema");
    }
  }

  static void refuseWrittenOtherwiseAfterDrop(TypeLookup lookup, String subject,
      SchemaType format, SchemaMetadata md, LogicalType lt) {
    TypeAlter alter = new TypeAlter(lookup, subject);
    alter.format = format;
    alter.refuseWrittenOtherwise(lookup.parse(md), ColumnIds.nativeOf(subject, format, lt,
        "Type " + subject + " cannot be created again so"), "created again");
  }

  // A JSON map keyed by strings is written as an object, and is read from an array of key
  // and value entries too, as Connect writes one whose key may be null. One stored so would
  // be written as an object, which its stored values are not: a version that still has it
  // is refused.
  private void refuseEntriesWrittenAsObject(ParsedSchema stored, ParsedSchema written,
      String done) {
    LogicalType was;
    LogicalType now;
    try {
      was = LogicalTypeConversion.toLogicalType(stored);
      now = LogicalTypeConversion.toLogicalType(written);
    } catch (RuntimeException e) {
      // A schema that cannot be read is refused as that.
      return;
    }
    String in = new EntriesWalk(was, now).find(was.getRootSchema(), now.getRootSchema(), null);
    if (in != null) {
      // A type that is no row has no attribute to tell, or to drop.
      throw new TypeRefusedException("Type " + subject + " cannot be " + done + ": "
          + (in.isEmpty() ? "it is, or holds," : in + " has") + " a map stored as an array "
          + "of key and value entries, which would be written as an object, so its stored "
          + "values would be read wrongly. "
          + (in.isEmpty() ? "Register" : "Drop the attribute, or register")
          + " its new version as a JSON schema");
    }
  }

  // Finds the first such map that the type written in its place still has as a map, and
  // tells the attribute it is in. A named type is come to from the attributes that are of
  // it: one that none is of any more is written as no value is, and is not judged. Nor is
  // a type referred to, which no statement on this one writes.
  private static final class EntriesWalk {
    private final LogicalType stored;
    private final Map<String, Schema> wasNamed;
    private final Map<String, Schema> nowNamed;
    private final Set<String> seen = new HashSet<>();

    EntriesWalk(LogicalType was, LogicalType now) {
      this.stored = was;
      this.wasNamed = was.getNamedTypes();
      this.nowNamed = now.getNamedTypes();
    }

    // A map of other keys is stored as entries and written as them: only one keyed by
    // strings is written otherwise.
    private static boolean keyedByStrings(Schema key) {
      return key.getType() == Schema.Type.VARCHAR || key.getType() == Schema.Type.CHAR;
    }

    // One given another kind of type is written anew.
    String find(Schema was, Schema now, String in) {
      if (was != null && was.getType() == Schema.Type.NAMED_TYPE_REF) {
        String name = was.getQualifiedName();
        if (stored.isExternal(name)) {
          return null;
        }
        was = wasNamed.get(name);
        now = now != null && now.getType() == Schema.Type.NAMED_TYPE_REF
            ? nowNamed.get(now.getQualifiedName()) : now;
        // A type that names itself is come to again while it is walked.
        if (!seen.add(name + " " + System.identityHashCode(now))) {
          return null;
        }
      } else if (now != null && now.getType() == Schema.Type.NAMED_TYPE_REF) {
        now = nowNamed.get(now.getQualifiedName());
      }
      if (was == null || now == null || was.getType() != now.getType()) {
        return null;
      }
      String found = null;
      switch (was.getType()) {
        case STRUCT:
          for (Field f : was.getFields()) {
            Field kept = now.getField(f.getName());
            if (found == null && kept != null) {
              found = find(f.getSchema(), kept.getSchema(),
                  in != null ? in : "attribute " + Formats.segment(f.getName()));
            }
          }
          return found;
        case UNION:
          for (UnionBranch b : was.getBranches()) {
            UnionBranch kept = branch(now, b.getName());
            if (found == null && kept != null) {
              found = find(b.getSchema(), kept.getSchema(), in);
            }
          }
          return found;
        case ARRAY:
          return find(was.getElementType(), now.getElementType(), in);
        case MULTISET:
          if (isEntries(was.getElementNativeNames()) && keyedByStrings(was.getElementType())
              && !isEntries(now.getElementNativeNames())) {
            return in != null ? in : "";
          }
          return find(was.getElementType(), now.getElementType(), in);
        case MAP:
          if (isEntries(was.getKeyNativeNames()) && keyedByStrings(was.getKeyType())
              && !isEntries(now.getKeyNativeNames())) {
            return in != null ? in : "";
          }
          found = find(was.getKeyType(), now.getKeyType(), in);
          return found != null ? found : find(was.getValueType(), now.getValueType(), in);
        default:
          return null;
      }
    }
  }

  // The steps the JSON reader records to the key of a map read from an array of entries.
  private static boolean isEntries(List<String> steps) {
    return steps != null && steps.size() == 2 && steps.get(0) == null
        && "key".equals(steps.get(1));
  }

  // The first such field of a message, at any depth, that the message written in its place
  // still has a field of the number of, and what would become of it. The fields of the two
  // are paired by number and their messages in turn, whatever those are named and whichever
  // file declares them: an entry another file declares is written as one of this file's.
  private static String writtenOtherwise(Descriptor was, Descriptor now, Set<String> seen,
      Set<String> unions) {
    if (was == null || now == null
        || !seen.add(was.getFullName() + " " + now.getFullName())) {
      return null;
    }
    for (FieldDescriptor field : was.getFields()) {
      // A oneof wrapped in a message is read as a union, which is written as a oneof of
      // the message itself: the field is no more, and its stored values with it.
      // Told by the attribute that continues the field, where a statement says which
      // that is: it is a union still. Else by what the message written has.
      if (wrapsUnion(field) && (unions != null ? unions.contains(field.getName())
          : writtenAsOneof(field, now))) {
        return field.getName() + " of message " + was.getName() + " is a oneof wrapped in a "
            + "message, which would be written as a oneof of the message itself, so its "
            + "stored values would be read as none";
      }
      FieldDescriptor kept = now.findFieldByNumber(field.getNumber());
      if (kept == null) {
        continue;
      }
      String of = field.getName() + " of message " + was.getName();
      if (field.isMapField()) {
        return of + " is a Protobuf map, which would be written as a repeated field of an "
            + "entry message, another kind of field";
      }
      if (field.getJavaType() != FieldDescriptor.JavaType.MESSAGE) {
        continue;
      }
      // A message that wraps a value is read as the value and written as it: the writer
      // wraps a collection, a union, and an element that may be null, and no other value.
      // A member of a oneof is told with its oneof, which is the attribute.
      OneofDescriptor in = field.getRealContainingOneof();
      String told = of + (in != null ? ", a member of its oneof " + in.getName() + "," : "");
      if (wrapsValue(field)) {
        return told
            + " is a message that wraps a value, which would be written as the value "
            + "itself and not as that message, so its stored values would be read wrongly";
      }
      // As is a wrapper whose value is not its field 1, or not its only field: the writer
      // writes the value as field 1 of a message of nothing else.
      if (wrapsOtherwise(field)) {
        return told + " is a message that wraps a value otherwise than as its field 1 and "
            + "its only field, which it would be written as, so its stored values would be "
            + "read wrongly";
      }
      // And one that wraps a oneof with more beside it, which is written as the oneof alone.
      if (wrapsMore(field)) {
        return told + " is a message that wraps a oneof and has more beside it, which it "
            + "would be written without, so what is stored there would be read no more";
      }
      // A message of the name of one of the format's own that is not that one is read as
      // that one, and written as it.
      String own = LogicalTypeToProtoConverter.readAsAnother(field.getMessageType());
      if (own != null) {
        return of + " is a " + field.getMessageType().getFullName() + " that is not the one "
            + own + " declares, which it would be written as, so its stored values would be "
            + "read wrongly";
      }
      // A message another file declares, which the field now refers to, is not written.
      Descriptor to = kept.getJavaType() == FieldDescriptor.JavaType.MESSAGE
          ? kept.getMessageType() : null;
      if (to != null && to.getFile() != now.getFile()) {
        continue;
      }
      String entry = ProtoToLogicalTypeConverter.entryFieldRenumbered(field);
      if (entry != null) {
        return entry + ", so its stored entries would be read wrongly";
      }
      if (ProtoToLogicalTypeConverter.isScalarWrapper(field.getMessageType())) {
        return of + " is a " + field.getMessageType().getFullName() + ", which would be "
            + "written as the value it wraps and not as that message, so its stored values "
            + "would be read wrongly";
      }
      String nested = writtenOtherwise(field.getMessageType(), to, seen, null);
      if (nested != null) {
        return nested;
      }
    }
    return null;
  }

  // Where no schema can be made at all, as where a member of a wrapped oneof has the number
  // of a field of the message: told as the wrapped oneof it is, while the type has its
  // union, and not as the numbers the writer gives.
  private void refuseWrappedOneof(ParsedSchema stored) {
    refuseWrappedOneof(stored, "Drop the attribute");
  }

  private void refuseWrappedOneof(ParsedSchema stored, String advice) {
    Descriptor was;
    try {
      was = stored instanceof ProtobufSchema ? ((ProtobufSchema) stored).toDescriptor() : null;
    } catch (RuntimeException e) {
      return;
    }
    if (was == null) {
      return;
    }
    Set<String> unions = unionsKept();
    for (FieldDescriptor field : was.getFields()) {
      if (wrapsUnion(field) && unions.contains(field.getName())) {
        throw new TypeRefusedException("Type " + subject + " cannot be altered: field "
            + field.getName() + " of message " + was.getName() + " is a oneof wrapped in "
            + "a message, which would be written as a oneof of the message itself, so its "
            + "stored values would be read as none. " + advice + ", or register its "
            + "new version as a Protobuf schema");
      }
    }
  }

  // As an action that writes the type before the statement is done is refused: what the
  // statement does to the attribute after it is not yet done.
  private void refuseWrappedOneof() {
    if (format == SchemaType.PROTOBUF && editing != null) {
      refuseWrappedOneof(lookup.parse(editing), "Drop the attribute, or give it another "
          + "kind of type, before an attribute is renamed: in this statement or one before "
          + "it");
    }
  }

  // The fields of the version edited that are unions as the statement leaves the type: by
  // the names their attributes are stored under, whatever the statement names them.
  private Set<String> unionsKept() {
    Set<String> unions = new HashSet<>();
    Schema target = target();
    if (target.getType() == Schema.Type.STRUCT) {
      for (Field f : target.getFields()) {
        if (f.getSchema().getType() == Schema.Type.UNION && !added.contains(f.getName())) {
          unions.add(previousName(f.getName()));
        }
      }
    }
    return unions;
  }

  // A field that holds a oneof wrapped in a message: not a member of a oneof, which is how
  // the writer itself writes a union that is a member of a union.
  private static boolean wrapsUnion(FieldDescriptor field) {
    return field.getRealContainingOneof() == null
        && ProtoToLogicalTypeConverter.wrapsUnion(field);
  }

  // A field of a message that wraps one value, as none the writer writes: a value that is
  // no collection in a field that is none, or an element that is never null.
  private static boolean wrapsValue(FieldDescriptor field) {
    if (!ProtoToLogicalTypeConverter.isFlinkWrapped(field)) {
      return false;
    }
    FieldDescriptor value = field.getMessageType().findFieldByName(
        CommonConstants.FLINK_WRAPPER_FIELD_NAME);
    if (value == null || value.isRepeated() || value.getRealContainingOneof() != null) {
      return false;
    }
    return !field.isRepeated() || !value.hasPresence();
  }

  private static boolean wrapsMore(FieldDescriptor field) {
    if (!ProtoToLogicalTypeConverter.isFlinkWrapped(field)) {
      return false;
    }
    Descriptor wrapper = field.getMessageType();
    return wrapper.findFieldByName(CommonConstants.FLINK_WRAPPER_FIELD_NAME) == null
        && wrapper.getRealOneofs().stream().anyMatch(oneof -> oneof.getName().equals(
            CommonConstants.FLINK_WRAPPER_FIELD_NAME)
            && oneof.getFieldCount() != wrapper.getFields().size());
  }

  private static boolean wrapsOtherwise(FieldDescriptor field) {
    if (!ProtoToLogicalTypeConverter.isFlinkWrapped(field)) {
      return false;
    }
    Descriptor wrapper = field.getMessageType();
    FieldDescriptor value = wrapper.findFieldByName(CommonConstants.FLINK_WRAPPER_FIELD_NAME);
    return value != null && value.getRealContainingOneof() == null
        && (value.getNumber() != 1 || wrapper.getFields().size() != 1);
  }

  // Whether the message written has, as a oneof of its own, the oneof a field's message
  // wraps: one of the field's name, or one a member of which is a member of that one, by
  // its name and number, as the attribute may be given another name. Not a oneof the
  // message stored has itself, whose members may be named and numbered as the wrapper's:
  // one of its name, or one every member of which is a member of it.
  private static boolean writtenAsOneof(FieldDescriptor field, Descriptor now) {
    List<FieldDescriptor> wrapped = field.getMessageType().getFields();
    List<OneofDescriptor> had = field.getContainingType().getRealOneofs();
    return now.getRealOneofs().stream().anyMatch(oneof -> oneof.getName().equals(
        field.getName()) || had.stream().noneMatch(stored -> stored.getName().equals(
            oneof.getName()) || within(oneof, stored))
        && oneof.getFields().stream().anyMatch(member -> wrapped.stream()
            .anyMatch(w -> w.getNumber() == member.getNumber()
                && (member.getName().equals(w.getName())
                  || member.getName().endsWith("_" + w.getName())))));
  }

  // Whether every member of a oneof is one of another's, by its name and number.
  private static boolean within(OneofDescriptor oneof, OneofDescriptor other) {
    return oneof.getFields().stream().allMatch(member -> other.getFields().stream()
        .anyMatch(o -> o.getNumber() == member.getNumber()
            && o.getName().equals(member.getName())));
  }

  // The first field whose integer encoding the logical type does not carry, or null.
  private static String reencoded(List<DescriptorProto> messages) {
    for (DescriptorProto m : messages) {
      for (FieldDescriptorProto f : m.getFieldList()) {
        String as;
        switch (f.getType()) {
          case TYPE_SINT32:
          case TYPE_SFIXED32:
            as = "int32";
            break;
          case TYPE_FIXED32:
          case TYPE_SINT64:
          case TYPE_FIXED64:
          case TYPE_SFIXED64:
            as = "int64";
            break;
          default:
            continue;
        }
        return "field " + f.getName() + " of message " + m.getName() + " is a "
            + f.getType().name().substring("TYPE_".length()).toLowerCase(Locale.ROOT)
            + ", which would be written as " + as + ", so its stored values would be read "
            + "wrongly";
      }
      String nested = reencoded(m.getNestedTypeList());
      if (nested != null) {
        return nested;
      }
    }
    return null;
  }

  private static boolean reserves(List<DescriptorProto> messages,
      List<EnumDescriptorProto> enums) {
    for (EnumDescriptorProto e : enums) {
      if (e.getReservedRangeCount() > 0 || e.getReservedNameCount() > 0) {
        return true;
      }
    }
    for (DescriptorProto m : messages) {
      if (m.getReservedRangeCount() > 0 || m.getReservedNameCount() > 0
          || reserves(m.getNestedTypeList(), m.getEnumTypeList())) {
        return true;
      }
    }
    return false;
  }

  /**
   * Refuses a new version referring to an older version of a type than {@code was}, those of the
   * version it follows, did: one only a soft-deleted version had. The way out names what to
   * {@code drop}. Under a logical policy, which the statement's {@code policy} or the subject's
   * may set, the registry checks soft-deleted versions itself.
   */
  static void refuseOlderReferences(TypeLookup lookup, String subject,
      List<SchemaReference> was, List<SchemaReference> now, String policy, String refused,
      String drop) {
    List<ColumnIds.Move> back = ColumnIds.moves(was, now).stream()
        .filter(m -> m.to() < m.from()).collect(Collectors.toList());
    if (back.isEmpty() || CompatibilityPolicy.isLogical(CompatibilityPolicy.forName(policy != null
        ? policy : lookup.config(subject).getCompatibilityPolicy()))) {
      return;
    }
    throw new TypeRefusedException(refused + ": " + back.stream()
        .map(m -> "its reference to type " + m.subject() + " would move back from version "
            + m.from() + " to version " + m.to() + ", the latest live one, because version "
            + m.from() + " is soft-deleted")
        .collect(Collectors.joining(", and ")) + "; a version cannot refer to an earlier "
        + "version of a type than the one it follows" + wayOut(back, drop));
  }

  /**
   * Refuses a new version where the subject's level and policy would refuse it after a dropped
   * version, {@code md}, and at a transitive level after the dropped versions before it: the
   * registry checks dropped versions only under a logical policy. A refusal starts with
   * {@code refused} and names a version as {@code which} does.
   */
  static void refuseIncompatible(TypeLookup lookup, String subject, SchemaType format,
      SchemaMetadata md, LogicalType lt, String policy, String refused,
      IntFunction<String> which) {
    refuseIncompatible(lookup, subject, format, md, true, null, lt, policy, refused, which);
  }

  // With dropped false, md is live, and the registry checks it itself. The subject's versions,
  // soft-deleted too, are read if not given.
  private static void refuseIncompatible(TypeLookup lookup, String subject, SchemaType format,
      SchemaMetadata md, boolean dropped, List<Integer> versions, LogicalType lt, String policy,
      String refused, IntFunction<String> which) {
    // With no version dropped, the registry checks all there is to check.
    List<Integer> before = dropped ? null : droppedBefore(lookup, subject, versions, md);
    if (before != null && before.isEmpty()) {
      return;
    }
    Config config = lookup.config(subject);
    CompatibilityLevel level = CompatibilityLevel.forName(config.getCompatibilityLevel());
    CompatibilityPolicy applied = CompatibilityPolicy.forName(policy != null ? policy
        : config.getCompatibilityPolicy());
    boolean transitive = level == CompatibilityLevel.BACKWARD_TRANSITIVE
        || level == CompatibilityLevel.FORWARD_TRANSITIVE
        || level == CompatibilityLevel.FULL_TRANSITIVE;
    if (level == null || level == CompatibilityLevel.NONE
        || CompatibilityPolicy.isLogical(applied) || !dropped && !transitive) {
      return;
    }
    // The most recent first, as the one the new version follows.
    List<SchemaMetadata> against = new ArrayList<>();
    if (dropped) {
      against.add(md);
    }
    if (transitive) {
      (before != null ? before : droppedBefore(lookup, subject, versions, md))
          .forEach(v -> against.add(lookup.version(subject, v)));
    }
    ParsedSchema schema = ColumnIds.nativeOf(subject, format, lt, refused);
    if (Boolean.TRUE.equals(config.isNormalize())) {
      schema = schema.normalize();
    }
    for (SchemaMetadata version : against) {
      List<String> errors = schema.isCompatible(level, applied,
          List.of(new SimpleParsedSchemaHolder(lookup.parse(version))));
      if (!errors.isEmpty()) {
        throw new TypeRefusedException(refused + ": it is incompatible with "
            + which.apply(version.getVersion()) + ", whose records it reads, at " + level
            + " compatibility: " + String.join("; ", errors));
      }
    }
  }

  // The soft-deleted versions before one, the most recent first.
  private static List<Integer> droppedBefore(TypeLookup lookup, String subject,
      List<Integer> versions, SchemaMetadata md) {
    List<Integer> live = lookup.versions(subject, false);
    return (versions != null ? versions : lookup.versions(subject, true)).stream()
        .filter(v -> v < md.getVersion() && !live.contains(v))
        .sorted(Comparator.reverseOrder()).collect(Collectors.toList());
  }

  private boolean apply(AlterAction action) {
    replacing = null;
    if (!(action instanceof AlterAction.SetWith)) {
      refuseSeveralMessages();
    }
    // Pinned again only after an action that may bring a type with a name of its own.
    final boolean pinned = avroNamesPinned;
    if (!leavesNamesPinned(action) || !action.within().isEmpty()) {
      avroNamesPinned = false;
    }
    if (!action.within().isEmpty()) {
      return applyWithin(action);
    }
    if (action instanceof AlterAction.AddAttribute) {
      AlterAction.AddAttribute a = (AlterAction.AddAttribute) action;
      Field field = parsedField(a.name(), a.field(), Formats.segment(a.name()));
      // A type no format names brings no name: those pinned are all there are.
      avroNamesPinned = pinned && isUnnamedLeaf(field.getSchema());
      List<Field> fields = new ArrayList<>(struct().getFields());
      int same = named(fields, a.name());
      if (same >= 0) {
        throw new TypeRefusedException("Type " + subject + " already has attribute "
            + Formats.segment(fields.get(same).getName()));
      }
      refuseDroppedName(a.name());
      if (format == SchemaType.PROTOBUF) {
        refuseUnionNumbers(field, Formats.segment(field.getName()));
      }
      Formats.refuseUnwritable(format, field, knownTypes(field.getSchema()));
      Map<String, Object> params = new LinkedHashMap<>(field.getParams());
      Counter numbers = format == SchemaType.PROTOBUF ? counter(fields) : null;
      if (format == SchemaType.PROTOBUF) {
        params.put(Schema.PROTOBUF_FIELD_NUMBER,
            String.valueOf(numberGiven(field, fields, numbers)));
      }
      // A nullable attribute without a default reads as null for existing data.
      boolean nullDefault = !field.hasDefaultValue() && field.getSchema().isNullable();
      Schema schema = format == SchemaType.PROTOBUF
          ? numberBranches(field.getSchema(), numbers) : field.getSchema();
      int at = a.position() == null ? fields.size() : place(fields, a.position());
      Field created = new Field(field.getName(), schema, fields.size(),
          nullDefault ? null : field.getDefaultValue(),
          nullDefault || field.hasDefaultValue(), field.getDoc(), field.getTags(), params,
          namedRules(field));
      if (a.position() != null) {
        List<Field> placed = new ArrayList<>(fields);
        placed.add(at, created);
        refuseUnionBeforePlain(placed, Formats.segment(field.getName()), a.position());
      }
      fields.add(created);
      added.add(field.getName());
      setStruct(fields);
      if (at < fields.size() - 1) {
        // Avro names the types under the attributes in their order, and keeps the order:
        // each keeps the name it has with the new attribute last, which then takes its place.
        fields = format == SchemaType.AVRO ? pinAvroNames()
            : new ArrayList<>(struct().getFields());
        fields.add(at, fields.remove(find(fields, field.getName())));
        setStruct(fields);
      }
      return true;
    } else if (action instanceof AlterAction.DropAttribute) {
      AlterAction.DropAttribute a = (AlterAction.DropAttribute) action;
      List<Field> fields = new ArrayList<>(struct().getFields());
      int i = named(fields, a.name());
      if (i < 0) {
        if (a.ifExists()) {
          return false;
        }
        throw new TypeRefusedException("Type " + subject + " has no attribute "
            + Formats.segment(a.name()));
      }
      for (Rule r : struct().getRules()) {
        if (Constraints.columns(r.getSql()).contains(fields.get(i).getName())) {
          throw new TypeRefusedException("Attribute " + Formats.segment(a.name())
              + " is used by constraint "
              + (r.getName() != null ? r.getName() : "CHECK (" + r.getSql() + ")")
              + "; drop the constraint first");
        }
      }
      String name = fields.remove(i).getName();
      String previous = previousName(name);
      added.remove(name);
      dropped.add(name);
      dropped.add(previous);
      // Given to another attribute earlier in the statement, as in RENAME a TO b, ADD a: in
      // whatever case, where a statement names columns so.
      int given = named(fields, previous);
      if (given >= 0) {
        refuseDroppedName(fields.get(given).getName());
      }
      setStruct(fields);
      return true;
    } else if (action instanceof AlterAction.MoveAttribute) {
      AlterAction.MoveAttribute a = (AlterAction.MoveAttribute) action;
      List<Field> fields = new ArrayList<>(struct().getFields());
      int i = named(fields, a.name());
      if (i < 0) {
        throw new TypeRefusedException("Type " + subject + " has no attribute "
            + Formats.segment(a.name()));
      }
      Field moved = fields.remove(i);
      String after = a.position().after();
      if (after != null && named(List.of(moved), after) >= 0) {
        throw new TypeRefusedException("Attribute " + Formats.segment(moved.getName())
            + " cannot go after itself");
      }
      int at = place(fields, a.position());
      // Where it already is, the type is as it was.
      if (at == i) {
        return false;
      }
      // As for an attribute added at a position: the names are those of the order there is.
      if (format == SchemaType.AVRO) {
        fields = pinAvroNames();
        moved = fields.remove(i);
      }
      fields.add(at, moved);
      refuseUnionBeforePlain(fields, Formats.segment(moved.getName()), a.position());
      setStruct(fields);
      return true;
    } else if (action instanceof AlterAction.RenameAttribute) {
      AlterAction.RenameAttribute a = (AlterAction.RenameAttribute) action;
      if (format == SchemaType.JSON) {
        throw new TypeRefusedException("Attributes of JSON type " + subject + " cannot be renamed, "
            + "since JSON Schema has no alias that keeps the attribute's data");
      }
      List<Field> fields = new ArrayList<>(struct().getFields());
      int i = named(fields, a.from());
      if (i < 0) {
        throw new TypeRefusedException("Type " + subject + " has no attribute "
            + Formats.segment(a.from()));
      }
      // Renamed to the name it has, an attribute is as it was.
      if (fields.get(i).getName().equals(a.to())) {
        return false;
      }
      // A column may take its own name in another case, as no other's.
      int taken = named(fields, a.to());
      if (taken >= 0 && taken != i) {
        throw new TypeRefusedException("Type " + subject + " already has attribute "
            + Formats.segment(fields.get(taken).getName()));
      }
      refuseDroppedName(a.to());
      Field f = fields.get(i);
      // A macro variable of the new name would take the attribute's place in its body.
      List<Rule> using = new ArrayList<>(f.getRules());
      using.addAll(struct().getRules());
      for (Rule r : using) {
        if (Constraints.columns(r.getSql()).contains(f.getName())
            && Constraints.variables(r.getSql()).contains(a.to())) {
          throw new TypeRefusedException("Attribute " + Formats.segment(a.from())
              + " cannot be renamed to " + Formats.segment(a.to()) + ": constraint "
              + (r.getName() != null ? r.getName()
              : "CHECK (" + r.getSql() + ")") + " uses " + a.to()
              + " as an iteration variable");
        }
      }
      Map<String, Object> params = new LinkedHashMap<>(f.getParams());
      if (format == SchemaType.AVRO) {
        // The name it is stored under, which its data was written with: not one this
        // statement gave it, nor that of an attribute the statement adds.
        List<String> aliases = new ArrayList<>(f.getAliases());
        if (previousName(f.getName()).equals(f.getName()) && !added.contains(f.getName())
            && !aliases.contains(f.getName())) {
          aliases.add(f.getName());
          params.put(Schema.AVRO_ALIASES, String.join(",", aliases));
        }
      }
      // The native names of the attribute's types follow its name; pin them to the old one,
      // unless the statement added it, so that they were never stored.
      Schema type = f.getSchema();
      try {
        if (!added.contains(f.getName())) {
          params.putAll(Formats.typeNameParams(format, edited(), subject, f.getName()));
          type = withBranchParams(f.getSchema(),
              Formats.branchTypeNameParams(format, edited(), subject, f.getName()));
        }
      } catch (TypeRefusedException e) {
        refuseWrappedOneof();
        throw e;
      } catch (RuntimeException e) {
        // Told as the wrapped oneof it is, where that is why no schema can be made.
        refuseWrappedOneof();
        throw new TypeRefusedException(refused() + ": no " + format
            + " schema can be made of it: " + e.getMessage(), e);
      }
      // CHECKs refer to the attribute by name, so they follow the rename.
      List<Rule> own = new ArrayList<>();
      for (Rule r : f.getRules()) {
        own.add(renamed(r, f.getName(), a.to()));
      }
      previousNames.put(a.to(), previousName(f.getName()));
      previousNames.remove(f.getName());
      renamedWithin(List.of(f.getName()), List.of(a.to()));
      if (added.remove(f.getName())) {
        added.add(a.to());
      }
      fields.set(i, Constraints.withRules(copy(f, a.to(), type, params), own));
      List<Rule> tableRules = new ArrayList<>();
      for (Rule r : struct().getRules()) {
        tableRules.add(renamed(r, f.getName(), a.to()));
      }
      setStruct(fields);
      setStructRules(tableRules);
      return true;
    } else if (action instanceof AlterAction.AlterAttributeType) {
      AlterAction.AlterAttributeType a = (AlterAction.AlterAttributeType) action;
      List<Field> fields = new ArrayList<>(struct().getFields());
      int i = named(fields, a.name());
      if (i < 0) {
        throw new TypeRefusedException("Type " + subject + " has no attribute "
            + Formats.segment(a.name()));
      }
      Field f = fields.get(i);
      replacing = f.getSchema();
      Schema type = parse(aliases -> TypeScripts.typeScript(a.type(), aliases))
          .getRootSchema();
      refuseInternalParams(type, Formats.segment(f.getName()));
      refuseDroppedWithin(f.getName(), type);
      final Schema given = type;
      refuseOpaque(f.getSchema(), given, List.of(f.getName()),
          p -> typeAt(given, p, 1, this::namedNow));
      droppedBy(f.getSchema(), type, List.of(f.getName()));
      broughtBy(f.getSchema(), type, List.of(f.getName()));
      for (Map.Entry<List<String>, String> renamed : previousWithin.entrySet()) {
        if (renamed.getKey().get(0).equals(f.getName()) && !renamedBack(renamed)) {
          throw renamedWithinRefused(renamed, List.of(f.getName()));
        }
      }
      // Numbered as the version edited has it, as one within another is: a statement is read
      // as the change it makes, whatever its steps.
      Schema stored = format == SchemaType.PROTOBUF && !added.contains(f.getName())
          ? storedAttribute(previousName(f.getName())) : null;
      if (format == SchemaType.PROTOBUF) {
        type = marked(type, f.getSchema(), stored, List.of(f.getName()), null, null);
      }
      return retype(fields, i, type, true, stored, false);
    } else if (action instanceof AlterAction.SetDataType) {
      AlterAction.SetDataType a = (AlterAction.SetDataType) action;
      Schema target = target();
      if (target.getType() == Schema.Type.STRUCT) {
        throw new TypeRefusedException("Type " + subject
            + " is a struct; use ALTER ATTRIBUTE to change its attributes");
      }
      replacing = target;
      Schema type = parse(aliases -> TypeScripts.typeScript(a.type(), aliases))
          .getRootSchema();
      refuseInternalParams(type, null);
      Formats.refuseUnwritable(format, type, knownTypes(type), null);
      // An enum keeps its nullability, comment and properties, as with ADD VALUE.
      if (target.getType() == Schema.Type.ENUM && type.getType() == Schema.Type.ENUM) {
        type = copyMetadata(target, Schema.createEnum(type.getEnumValues()))
            .setParams(target.getParams());
      }
      // A member keeps its aliases and pinned names, as within a type given an attribute.
      if (keepsNames(target, type)) {
        type = withNestedNames(type, target, null);
      }
      if (format == SchemaType.AVRO) {
        type = withDefaults(target, type, null);
      }
      setTarget(type);
      return true;
    } else if (action instanceof AlterAction.AddValue) {
      AlterAction.AddValue a = (AlterAction.AddValue) action;
      Schema target = target();
      if (target.getType() != Schema.Type.ENUM) {
        throw new TypeRefusedException("Type " + subject + " is not an enum");
      }
      List<EnumValue> values = new ArrayList<>(target.getEnumValues());
      if (values.stream().anyMatch(v -> v.getSymbol().equals(a.symbol()))) {
        throw new TypeRefusedException("Enum " + subject + " already has value " + a.symbol());
      }
      int at = values.size();
      String anchor = a.before() != null ? a.before() : a.after();
      if (anchor != null) {
        at = -1;
        for (int i = 0; i < values.size(); i++) {
          if (values.get(i).getSymbol().equals(anchor)) {
            at = a.before() != null ? i : i + 1;
          }
        }
        if (at < 0) {
          throw new TypeRefusedException("Enum " + subject + " has no value " + anchor);
        }
      }
      values.add(at, new EnumValue(a.symbol()));
      setTarget(copyMetadata(target, Schema.createEnum(values)).setParams(target.getParams()));
      return true;
    } else if (action instanceof AlterAction.AddConstraint) {
      AlterAction.Check check = ((AlterAction.AddConstraint) action).check();
      Schema struct = struct();
      String name = constraintName(check, Constraints.base(subject), struct);
      List<Rule> rules = new ArrayList<>(struct.getRules());
      // Compiled again with the rest once all the actions are applied.
      rules.add(new Rule(name, check.message(), "true", check.sql()));
      setStructRules(rules);
      return true;
    } else if (action instanceof AlterAction.DropConstraint) {
      AlterAction.DropConstraint a = (AlterAction.DropConstraint) action;
      return dropConstraint(a.name(), a.ifExists());
    } else if (action instanceof AlterAction.AddAttributeCheck) {
      AlterAction.AddAttributeCheck a = (AlterAction.AddAttributeCheck) action;
      Field f = field(a.name());
      String name = constraintName(a.check(), Constraints.base(subject) + "_" + f.getName(),
          struct());
      List<Rule> rules = new ArrayList<>(f.getRules());
      rules.add(new Rule(name, a.check().message(), "true", a.check().sql()));
      setField(Constraints.withRules(f, rules));
      return true;
    } else if (action instanceof AlterAction.SetAttributeComment) {
      AlterAction.SetAttributeComment a = (AlterAction.SetAttributeComment) action;
      Field f = field(a.name());
      setField(new Field(f.getName(), f.getSchema(), f.getPosition(), f.getDefaultValue(),
          f.hasDefaultValue(), f.hasDerivedDefault(), a.comment(), f.getTags(), f.getParams(),
          f.getRules()));
      return true;
    } else if (action instanceof AlterAction.SetAttributeTags) {
      AlterAction.SetAttributeTags a = (AlterAction.SetAttributeTags) action;
      Field f = field(a.name());
      setField(new Field(f.getName(), f.getSchema(), f.getPosition(), f.getDefaultValue(),
          f.hasDefaultValue(), f.hasDerivedDefault(), f.getDoc(),
          a.tags().isEmpty() ? null : a.tags(), f.getParams(), f.getRules()));
      return true;
    } else if (action instanceof AlterAction.SetAttributeWith) {
      AlterAction.SetAttributeWith a = (AlterAction.SetAttributeWith) action;
      Field f = field(a.name());
      Map<String, Object> params = new LinkedHashMap<>(f.getParams());
      refuseNativeParams(a.with(), params, "attribute", f.getName());
      Formats.refuseReservedParams(format, "attribute " + Formats.segment(f.getName()),
          a.with().keySet());
      params.putAll(a.with());
      setField(copy(f, f.getName(), f.getSchema(), params));
      return true;
    } else if (action instanceof AlterAction.SetComment) {
      Schema copy = structOrEnumCopy();
      setTarget(copy.setDoc(((AlterAction.SetComment) action).comment()));
      return true;
    } else if (action instanceof AlterAction.SetTags) {
      List<String> tags = ((AlterAction.SetTags) action).tags();
      // The logical types DDL has no TAGS for an enum.
      if (!tags.isEmpty() && target().getType() == Schema.Type.ENUM) {
        throw new TypeRefusedException("Type " + subject + " is an enum, which cannot have tags");
      }
      Schema copy = structOrEnumCopy();
      setTarget(copy.setTags(tags.isEmpty() ? List.of() : tags));
      return true;
    } else {
      Map<String, String> with = new LinkedHashMap<>(((AlterAction.SetWith) action).with());
      String newFormat = removeIgnoreCase(with, FORMAT, null);
      if (newFormat != null && Formats.of(newFormat) != format) {
        throw new TypeRefusedException("The format of type " + subject + " cannot change");
      }
      String stated = removePolicy(with);
      if (stated != null) {
        policy = stated;
      }
      if (with.isEmpty()) {
        return false;
      }
      refuseSeveralMessages();
      Schema target = target();
      if (target.getType() != Schema.Type.STRUCT && target.getType() != Schema.Type.ENUM) {
        throw new TypeRefusedException("WITH properties " + with.keySet()
            + " are only allowed on a struct or enum type");
      }
      Map<String, Object> params = new LinkedHashMap<>(target.getParams());
      refuseNativeParams(with, params, "type", null);
      Formats.refuseReservedParams(format, "type " + subject, with.keySet());
      params.putAll(with);
      Schema copy = target.getType() == Schema.Type.STRUCT
          ? Schema.createStruct(target.getFields()) : Schema.createEnum(target.getEnumValues());
      setTarget(copyMetadata(target, copy).setParams(params));
      return true;
    }
  }

  // Gives an attribute of the type a type: one the statement said, or the one it has with what
  // an action changed within it. said: a type named in it is said again, to be of its latest
  // version.
  // numberedAs: the type whose Protobuf numbers it keeps; within: given for an action within it,
  // so numbered as the version edited has the attribute, and as nothing if it has it not.
  private boolean retype(List<Field> fields, int i, Schema type, boolean said,
      Schema numberedAs, boolean within) {
    Field f = fields.get(i);
    Formats.refuseUnwritable(format, type, knownTypes(type),
        Formats.segment(f.getName()));
    Map<String, Object> params = f.getParams();
    // A type of the same kind keeps the native names pinned on it; another kind gets new.
    if (keepsNames(f.getSchema(), type)) {
      type = withNestedNames(type, f.getSchema(), Formats.segment(f.getName()));
    } else {
      params = new LinkedHashMap<>(params);
      params.keySet().removeIf(Schema::isTypeNameParam);
    }
    if (format == SchemaType.AVRO) {
      type = withDefaults(f.getSchema(), type, Formats.segment(f.getName()));
    }
    // The type it has already: nothing changes, and no version is made of it. One that
    // names a referenced type is said again to refer to that type's latest version.
    Set<String> named = new HashSet<>();
    LogicalType.collectNamedRefs(type, named);
    if ((named.isEmpty() || !said) && type.equals(f.getSchema())
        && params.equals(f.getParams())) {
      return false;
    }
    if (format == SchemaType.PROTOBUF) {
      Messages root = new Messages(current, versions);
      Messages column = within && numberedAs == null ? Messages.none()
          : numberIn(f.getParams()) > 0 ? root.field(numberIn(f.getParams()))
          : root.field(previousName(f.getName()));
      type = type.getType() == Schema.Type.UNION
          ? renumbered(type, numberedAs, root, counter(fields), Formats.segment(f.getName()))
          : renumbered(type, numberedAs, column, null, Formats.segment(f.getName()));
      // A union has no number of its own, only its branches; what replaces it gets a
      // new one, rather than the lowest free one, a branch's; one the statement made a union
      // takes back the number the version edited has for it.
      if (type.getType() != Schema.Type.UNION
          && f.getSchema().getType() == Schema.Type.UNION) {
        int stored = numberedAs != null && numberedAs.getType() != Schema.Type.UNION
            ? root.number(previousName(f.getName())) : 0;
        params = new LinkedHashMap<>(params);
        params.put(Schema.PROTOBUF_FIELD_NUMBER,
            String.valueOf(stored > 0 ? stored : counter(fields).take()));
      }
    }
    // A null default does not apply once the attribute is NOT NULL.
    if (!type.isNullable() && f.hasDefaultValue() && f.getDefaultValue() == null) {
      fields.set(i, new Field(f.getName(), type, f.getPosition(), null, false, false,
          f.getDoc(), f.getTags(), params, f.getRules()));
    } else if (format == SchemaType.AVRO && f.getDefaultValue() != null) {
      fields.set(i, new Field(f.getName(), type, f.getPosition(),
          AvroDefaults.converted(Formats.segment(f.getName()), f.getSchema(), type,
            f.getDefaultValue()),
          f.hasDefaultValue(), f.hasDerivedDefault(), f.getDoc(), f.getTags(), params,
          f.getRules()));
    } else {
      fields.set(i, copy(f, f.getName(), type, params));
    }
    setStruct(fields);
    return true;
  }

  // The one attribute a text gives: its type and clauses.
  private Field parsedField(String name, String text, String path) {
    // The text is one attribute's: none follows it after a comma, and after a parenthesis
    // that closes it no clause of a struct, nor a statement of another type.
    Schema one = !TypeScripts.isOneField(name, text) ? null
        : parse(aliases -> TypeScripts.fieldScript(name, text, aliases)).getRootSchema();
    if (one == null || one.getFields().size() != 1 || !one.getParams().isEmpty()
        || one.getDoc() != null || !one.getTags().isEmpty() || !one.getRules().isEmpty()) {
      throw new TypeRefusedException("Attribute " + path
          + " is given more than one "
          + "type and its clauses, or clauses out of their order (the type, DEFAULT, "
          + "CHECK, COMMENT, TAGS, WITH): " + text);
    }
    refuseInternalParams(one.getFields().get(0), path);
    return one.getFields().get(0);
  }

  /**
   * An action on an attribute within another: of a ROW attribute, of the elements of an ARRAY
   * or MULTISET, of the keys or values of a MAP, at any depth. The action is made in the ROW
   * the path leads to, by the rules an attribute of the type itself has, and the attribute of
   * the type that holds it is given the type that makes, as a statement giving it would.
   */
  private boolean applyWithin(AlterAction action) {
    List<String> within = action.within();
    if (format == SchemaType.AVRO && action instanceof AlterAction.AddAttribute
        && ((AlterAction.AddAttribute) action).position() != null) {
      // As at the top: added last, the Avro names pinned, then moved, so that it takes no
      // name another record has.
      AlterAction.AddAttribute a = (AlterAction.AddAttribute) action;
      applyWithin(new AlterAction.AddAttribute(within, a.name(), a.field(), null));
      // After itself, it is after an attribute the ROW has not, as where it is not split.
      if (a.name().equals(a.position().after())) {
        throw new TypeRefusedException("Type " + subject + " has no attribute "
            + Formats.joined(told(within), a.name()));
      }
      applyWithin(new AlterAction.MoveAttribute(within, a.name(), a.position()));
      return true;
    }
    if (format == SchemaType.AVRO && action instanceof AlterAction.MoveAttribute) {
      pinAvroNames();
    }
    List<Field> fields = new ArrayList<>(struct().getFields());
    int i = named(fields, within.get(0));
    if (i < 0) {
      throw new TypeRefusedException("Type " + subject + " has no attribute "
          + Formats.segment(within.get(0)));
    }
    Field f = fields.get(i);
    said = false;
    List<String> at = new ArrayList<>();
    at.add(f.getName());
    Schema type = alteredWithin(f.getSchema(), within, 1, at, Formats.segment(f.getName()),
        action, null);
    if (type == null) {
      return false;
    }
    // The attribute the action names, by the names the type has and a collection's part by its
    // marker: what CHECKs read it by. at leads to the ROW the action is in.
    List<String> path = pathOf(at, nameOf(action));
    // A CHECK of the type, or of the attribute that holds it, that reads it: a drop is refused
    // while one does, and a rename rewrites them.
    List<Rule> own = f.getRules();
    if (action instanceof AlterAction.DropAttribute
        || action instanceof AlterAction.RenameAttribute) {
      List<Rule> using = new ArrayList<>(struct().getRules());
      using.addAll(f.getRules());
      refuseUnfollowed(using, path, path);
    }
    if (action instanceof AlterAction.DropAttribute) {
      List<Rule> using = new ArrayList<>(struct().getRules());
      using.addAll(f.getRules());
      refuseUsed(using, path, path);
    } else if (action instanceof AlterAction.RenameAttribute) {
      String to = ((AlterAction.RenameAttribute) action).to();
      own = renamedPath(f.getRules(), path, to);
      setStructRules(renamedPath(struct().getRules(), path, to));
      fields = new ArrayList<>(struct().getFields());
    }
    fields.set(i, Constraints.withRules(f, own));
    if (format != SchemaType.PROTOBUF) {
      return retype(fields, i, type, said, f.getSchema(), true);
    }
    // Numbered as the version edited has the attribute: what this statement made is known by
    // that, a member of the type text it gives anew by the type before the action.
    Schema numberedAs = added.contains(f.getName()) ? null
        : storedAttribute(previousName(f.getName()));
    List<String> renamedTo = null;
    if (action instanceof AlterAction.RenameAttribute) {
      renamedTo = new ArrayList<>(path);
      renamedTo.set(renamedTo.size() - 1, ((AlterAction.RenameAttribute) action).to());
    }
    adding = action instanceof AlterAction.AddAttribute ? path : null;
    type = marked(type, f.getSchema(), numberedAs, List.of(f.getName()), renamedTo,
        renamedTo == null ? null : ((AlterAction.RenameAttribute) action).from());
    adding = null;
    return retype(fields, i, type, said, numberedAs, true);
  }

  // The name an attribute action gives the attribute it is on, as it is before the action.
  private static String nameOf(AlterAction action) {
    if (action instanceof AlterAction.AddAttribute) {
      return ((AlterAction.AddAttribute) action).name();
    } else if (action instanceof AlterAction.DropAttribute) {
      return ((AlterAction.DropAttribute) action).name();
    } else if (action instanceof AlterAction.RenameAttribute) {
      return ((AlterAction.RenameAttribute) action).from();
    } else if (action instanceof AlterAction.MoveAttribute) {
      return ((AlterAction.MoveAttribute) action).name();
    }
    return ((AlterAction.AlterAttributeType) action).name();
  }

  // The type the version edited gives an attribute of the type itself, its Protobuf names
  // pinned as they are read; null if none.
  private Schema storedAttribute(String name) {
    Field f = editedPinned.getType() == Schema.Type.STRUCT ? editedPinned.getField(name)
        : null;
    return f == null ? null : f.getSchema();
  }

  // A drop or a rename within a column is refused while a CHECK reads what holds it through an
  // expression whose attributes a path is not followed into: what it reads is not known. path:
  // the attribute's, from the attribute the rules are of.
  private static void refuseUnfollowed(List<Rule> rules, List<String> path, List<String> told) {
    for (Rule r : rules) {
      for (List<Set<String>> read : Constraints.unfollowed(r.getSql())) {
        if (Constraints.below(path, read)) {
          throw new TypeRefusedException("Attribute " + told(told) + " is used by constraint "
              + (r.getName() != null ? r.getName() : "CHECK (" + r.getSql() + ")")
              + ", which reads attribute " + told(path.subList(0, read.size()))
              + " through an expression a path is not followed into; drop the constraint first");
        }
      }
    }
  }

  // A drop is refused while a CHECK reads the attribute at a path, by names and the markers of
  // collection parts; told: the attribute's whole path.
  private static void refuseUsed(List<Rule> rules, List<String> path, List<String> told) {
    for (Rule r : rules) {
      if (Constraints.uses(r.getSql(), path)) {
        throw new TypeRefusedException("Attribute " + told(told) + " is used by constraint "
            + (r.getName() != null ? r.getName() : "CHECK (" + r.getSql() + ")")
            + "; drop the constraint first");
      }
    }
  }

  private static List<Rule> renamedPath(List<Rule> rules, List<String> path, String to) {
    List<Rule> out = new ArrayList<>();
    for (Rule r : rules) {
      out.add(new Rule(r.getName(), r.getDoc(), r.getExpr(),
          Constraints.renamePath(r.getSql(), path, to)));
    }
    return out;
  }

  // A type said for an attribute within which one is renamed: it would say that one anew.
  // renamed: the renamed attribute's path, to the name it is stored under.
  private static TypeRefusedException renamedWithinRefused(
      Map.Entry<List<String>, String> renamed, List<String> self) {
    List<String> path = renamed.getKey();
    List<String> was = new ArrayList<>(path);
    was.set(was.size() - 1, renamed.getValue());
    return new TypeRefusedException("Attribute " + told(was) + " is renamed to "
        + Formats.segment(path.get(path.size() - 1)) + " by this statement, so attribute "
        + told(self) + " cannot be given a type in it: the type would say the attribute anew; "
        + "use two statements");
  }

  private static boolean renamedBack(Map.Entry<List<String>, String> renamed) {
    List<String> path = renamed.getKey();
    return path.get(path.size() - 1).equals(renamed.getValue());
  }

  // A path with each collection part by its word, as a path names it.
  private static List<String> words(List<String> path) {
    return path.stream().map(p -> Constraints.ELEMENTS.equals(p) ? AlterAction.ELEMENT
        : Constraints.KEYS.equals(p) ? AlterAction.KEY
        : Constraints.VALUES.equals(p) ? AlterAction.VALUE : p).collect(Collectors.toList());
  }

  // A path as refusals tell it: each name quoted where it needs to be, a member named as a
  // collection's part among them; a collection's part by its word.
  private static String told(List<String> path) {
    StringBuilder told = new StringBuilder(Formats.segment(path.get(0)));
    for (String part : path.subList(1, path.size())) {
      told.append('.').append(Constraints.ELEMENTS.equals(part) ? AlterAction.ELEMENT
          : Constraints.KEYS.equals(part) ? AlterAction.KEY
          : Constraints.VALUES.equals(part) ? AlterAction.VALUE : Formats.member(part));
    }
    return told.toString();
  }

  /**
   * A Protobuf type given anew within the statement, its members marked as the version edited
   * has them or not. One it has is numbered as it is there, by the name it is stored under; one
   * it has not was made by the statement before the action, keeping a number this statement gave
   * it, or is made by the action. before: the type before the action; stored: as the version
   * edited has it, null where it has it not.
   */
  private Schema marked(Schema now, Schema before, Schema stored, List<String> at,
      List<String> renamedTo, String renamedFrom) {
    final Schema made;
    switch (now.getType()) {
      case STRUCT: {
        List<Field> fields = new ArrayList<>();
        for (Field f : now.getFields()) {
          List<String> path = pathOf(at, f.getName());
          String storedName = previousWithin.getOrDefault(path, f.getName());
          Field was = addedWithin.contains(path) || stored == null
              || stored.getType() != Schema.Type.STRUCT ? null : stored.getField(storedName);
          // A oneof the statement made a field is a field new to the message.
          if (was != null && was.getSchema().getType() == Schema.Type.UNION
              && f.getSchema().getType() != Schema.Type.UNION) {
            was = null;
          }
          Field prior = before == null || before.getType() != Schema.Type.STRUCT ? null
              : before.getField(path.equals(renamedTo) ? renamedFrom : f.getName());
          Map<String, Object> params = new LinkedHashMap<>(f.getParams());
          // A field that was a union before the action has no number of its own to keep.
          boolean fromUnion = prior != null && f.getSchema().getType() != Schema.Type.UNION
              && prior.getSchema().getType() == Schema.Type.UNION;
          if (was == null) {
            params.put(!fromUnion && (prior != null || withinAdded(path)) ? MADE_BEFORE
                : MADE_NOW, Boolean.TRUE.toString());
            if (prior != null && !fromUnion && f.getSchema().getType() != Schema.Type.UNION) {
              keptNumber("Attribute " + told(path), params, prior.getParams());
            }
          } else if (!storedName.equals(f.getName())) {
            // Numbered as the field it is stored as, whose name it no longer has.
            params.put(STORED_NAME, storedName);
          }
          fields.add(copy(f, f.getName(), marked(f.getSchema(),
              prior == null ? null : prior.getSchema(), was == null ? null : was.getSchema(),
              path, renamedTo, renamedFrom), params));
        }
        made = Schema.createStruct(fields);
        break;
      }
      case UNION: {
        List<UnionBranch> branches = new ArrayList<>();
        for (UnionBranch b : now.getBranches()) {
          UnionBranch was = stored == null || stored.getType() != Schema.Type.UNION ? null
              : branch(stored, b.getName());
          UnionBranch prior = before == null || before.getType() != Schema.Type.UNION ? null
              : branch(before, b.getName());
          Map<String, Object> params = new LinkedHashMap<>(b.getParams());
          if (was == null) {
            params.put(prior != null || withinAdded(pathOf(at, b.getName())) ? MADE_BEFORE
                : MADE_NOW, Boolean.TRUE.toString());
            if (prior != null) {
              keptNumber("Branch " + Formats.segment(b.getName()) + " of " + holding(told(at)),
                  params, prior.getParams());
            }
          }
          branches.add(new UnionBranch(b.getName(), marked(b.getSchema(),
              prior == null ? null : prior.getSchema(), was == null ? null : was.getSchema(),
              pathOf(at, b.getName()), renamedTo, renamedFrom), b.getDoc(), params));
        }
        made = Schema.createUnion(branches);
        break;
      }
      case ARRAY:
      case MULTISET: {
        Schema element = marked(now.getElementType(),
            ofKind(before, now) ? before.getElementType() : null,
            ofKind(stored, now) ? stored.getElementType() : null,
            pathOf(at, Constraints.ELEMENTS), renamedTo, renamedFrom);
        made = now.getType() == Schema.Type.ARRAY ? Schema.createArray(element)
            : Schema.createMultiset(element);
        break;
      }
      case MAP:
        made = Schema.createMap(
            marked(now.getKeyType(), ofKind(before, now) ? before.getKeyType() : null,
              ofKind(stored, now) ? stored.getKeyType() : null,
              pathOf(at, Constraints.KEYS), renamedTo, renamedFrom),
            marked(now.getValueType(), ofKind(before, now) ? before.getValueType() : null,
              ofKind(stored, now) ? stored.getValueType() : null,
              pathOf(at, Constraints.VALUES), renamedTo, renamedFrom));
        break;
      default:
        return now;
    }
    return copyMetadata(now, made).setParams(now.getParams());
  }

  // A member an earlier action of the statement made keeps the number it gave it: one said
  // anew is that one, or refused.
  private static void keptNumber(String member, Map<String, Object> params,
      Map<String, Object> prior) {
    int had = numberIn(prior);
    if (had <= 0) {
      return;
    }
    if (params.containsKey(Schema.PROTOBUF_FIELD_NUMBER) && numberIn(params) != had) {
      throw new TypeRefusedException(member + " cannot be given the Protobuf field number "
          + numberIn(params) + ": this statement numbered it " + had + "; give it none");
    }
    params.put(Schema.PROTOBUF_FIELD_NUMBER, String.valueOf(had));
  }

  // Whether a path is below the attribute the action adds.
  private boolean withinAdded(List<String> path) {
    return adding != null && path.size() > adding.size() && startsWith(path, adding);
  }

  private static boolean ofKind(Schema was, Schema now) {
    return was != null && was.getType() == now.getType();
  }

  // Whether the attribute at a path is one the statement made, or is within one.
  private boolean madeWithin(List<String> path) {
    if (added.contains(path.get(0))) {
      return true;
    }
    for (int k = 2; k <= path.size(); k++) {
      if (addedWithin.contains(path.subList(0, k))) {
        return true;
      }
    }
    return false;
  }

  // A named type by the name the statement would say it by: a JSON type's Ref<n> by the
  // reference it is imported by.
  private String importedAs(String type) {
    String uri = externalImports.get(type);
    return uri == null ? type : uri.contains("#") ? uri.substring(0, uri.indexOf('#')) : uri;
  }

  // A named type by the type to alter for it: the subject that declares it, among the
  // references or theirs, by its context too where that is not the default one.
  private String typeToAlter(String type) {
    String imported = importedAs(type);
    String declaring = declaring(imported, subject, references, new HashSet<>());
    return declaring != null ? declaring : imported;
  }

  // The subject that declares a type among a referrer's references, or theirs in turn, nearest
  // first: a reference of the type's name before one whose schema declares it. Null if none.
  private String declaring(String type, String referrer, List<SchemaReference> refs,
      Set<String> seen) {
    List<SchemaReference> byName = new ArrayList<>();
    refs.stream().filter(r -> r.getName().equals(type)).forEach(byName::add);
    refs.stream().filter(r -> !r.getName().equals(type)).forEach(byName::add);
    for (SchemaReference r : byName) {
      if (r.getName().equals(type)
          || TypeReferences.declaredTypes(lookup, referrer, r).contains(type)) {
        return TypeReferences.referenced(referrer, r.getSubject());
      }
    }
    for (SchemaReference r : byName) {
      String below = TypeReferences.referenced(referrer, r.getSubject());
      SchemaMetadata md = seen.add(below + "@" + r.getVersion())
          ? lookup.version(below, r.getVersion()) : null;
      String found = md == null || md.getReferences() == null ? null
          : declaring(type, below, md.getReferences(), seen);
      if (found != null) {
        return found;
      }
    }
    return null;
  }

  // The attributes within the type's own, each by its path, in the order they have.
  private List<String> attributesWithin() {
    List<String> paths = new ArrayList<>();
    Schema target = target();
    if (target.getType() == Schema.Type.STRUCT) {
      for (Field f : target.getFields()) {
        attributesWithin(f.getSchema(), Formats.segment(f.getName()), paths);
      }
    }
    return paths;
  }

  private static void attributesWithin(Schema type, String path, List<String> paths) {
    switch (type.getType()) {
      case STRUCT:
        for (Field f : type.getFields()) {
          String at = Formats.joined(path, f.getName());
          paths.add(at);
          attributesWithin(f.getSchema(), at, paths);
        }
        break;
      case UNION:
        for (UnionBranch b : type.getBranches()) {
          attributesWithin(b.getSchema(), Formats.joined(path, b.getName()), paths);
        }
        break;
      case ARRAY:
      case MULTISET:
        attributesWithin(type.getElementType(), path + "." + AlterAction.ELEMENT, paths);
        break;
      case MAP:
        attributesWithin(type.getKeyType(), path + "." + AlterAction.KEY, paths);
        attributesWithin(type.getValueType(), path + "." + AlterAction.VALUE, paths);
        break;
      default:
        break;
    }
  }

  // The type with the action made in the ROW the rest of the path leads to; null if the
  // action leaves it as it is. at: the path so far, by the names the type has; plural: the
  // part of a collection the type is (elements, keys, values), null for an attribute's.
  private Schema alteredWithin(Schema type, List<String> parts, int k, List<String> at,
      String path, AlterAction action, String plural) {
    String part = k < parts.size() ? parts.get(k) : null;
    // What the refusals call the type: an attribute, or the part of the collection it is.
    String holder = plural == null ? null : path.substring(0, path.lastIndexOf('.'));
    String what = plural == null ? "Attribute " + path + " of type " + subject + " is"
        : "The " + plural + " of attribute " + holder + " of type " + subject + " are";
    final Schema made;
    switch (type.getType()) {
      case STRUCT: {
        if (part == null) {
          return alteredRow(type, at, path, action, plural);
        }
        List<Field> fields = new ArrayList<>(type.getFields());
        int i = find(fields, part);
        if (i < 0) {
          throw new TypeRefusedException("Type " + subject + " has no attribute "
              + Formats.joined(path, part));
        }
        Field f = fields.get(i);
        final int depth = at.size();
        at.add(f.getName());
        Schema inner = alteredWithin(f.getSchema(), parts, k + 1, at,
            Formats.joined(path, f.getName()), action, null);
        if (inner == null) {
          return null;
        }
        // Its own CHECKs read the attribute by the path from it; at leads to the ROW the action
        // is in, a collection's part by its marker.
        List<String> whole = pathOf(at, nameOf(action));
        List<String> from = whole.subList(depth, whole.size());
        List<Rule> rules = f.getRules();
        if (action instanceof AlterAction.DropAttribute
            || action instanceof AlterAction.RenameAttribute) {
          refuseUnfollowed(rules, from, whole);
        }
        if (action instanceof AlterAction.DropAttribute) {
          refuseUsed(rules, from, whole);
        } else if (action instanceof AlterAction.RenameAttribute) {
          rules = renamedPath(rules, from, ((AlterAction.RenameAttribute) action).to());
        }
        fields.set(i, Constraints.withRules(copy(f, f.getName(), inner, f.getParams()), rules));
        made = Schema.createStruct(fields);
        break;
      }
      case ARRAY:
      case MULTISET: {
        if (part == null && AlterAction.ELEMENT.equals(nameOf(action))) {
          throw noAttribute("elements", path);
        }
        if (!AlterAction.ELEMENT.equals(part)) {
          throw new TypeRefusedException(what + " "
              + (type.getType() == Schema.Type.ARRAY ? "an ARRAY" : "a MULTISET")
              + ": an attribute of its elements is named after " + path + "."
              + AlterAction.ELEMENT);
        }
        at.add(Constraints.ELEMENTS);
        Schema element = alteredWithin(type.getElementType(), parts, k + 1, at,
            path + "." + part, action, "elements");
        if (element == null) {
          return null;
        }
        made = type.getType() == Schema.Type.ARRAY ? Schema.createArray(element)
            : Schema.createMultiset(element);
        break;
      }
      case MAP: {
        if (part == null && (AlterAction.KEY.equals(nameOf(action))
            || AlterAction.VALUE.equals(nameOf(action)))) {
          throw noAttribute(AlterAction.KEY.equals(nameOf(action)) ? "keys" : "values", path);
        }
        boolean key = AlterAction.KEY.equals(part);
        if (!key && !AlterAction.VALUE.equals(part)) {
          throw new TypeRefusedException(what
              + " a MAP: an attribute of its keys is named after " + path + "."
              + AlterAction.KEY + ", and one of its values after " + path + "."
              + AlterAction.VALUE);
        }
        at.add(key ? Constraints.KEYS : Constraints.VALUES);
        Schema inner = alteredWithin(key ? type.getKeyType() : type.getValueType(), parts,
            k + 1, at, path + "." + part, action, key ? "keys" : "values");
        if (inner == null) {
          return null;
        }
        made = key ? Schema.createMap(inner, type.getValueType())
            : Schema.createMap(type.getKeyType(), inner);
        break;
      }
      case UNION:
        throw new TypeRefusedException(what + (plural == null ? " a UNION" : " UNIONs")
            + ", which a path does not go through; give " + (plural == null
              ? "the attribute its type again" : "attribute " + holder + " its type again"));
      case NAMED_TYPE_REF:
        throw new TypeRefusedException(what
            + " of type " + typeToAlter(type.getQualifiedName())
            + (externalTypes.contains(type.getQualifiedName())
              || !namedTypes.containsKey(type.getQualifiedName())
              ? ", whose attributes are altered as that type's"
              : ", which the type declares by a name and may have elsewhere: a path does "
                + "not go into it"));
      default:
        throw new TypeRefusedException(what + (plural == null
            ? " not a ROW, so it has no attributes" : " not ROWs, so they have no attributes"));
    }
    return copyMetadata(type, made).setParams(type.getParams());
  }

  // A collection's elements, keys or values, which an action names as if an attribute.
  private TypeRefusedException noAttribute(String plural, String path) {
    return new TypeRefusedException("The " + plural + " of attribute " + path + " of type "
        + subject + " are no attribute: give attribute " + path + " its type again");
  }

  // A ROW with an action made among its attributes, as one is among the type's; null if it
  // leaves the ROW as it is.
  private Schema alteredRow(Schema row, List<String> at, String path,
      AlterAction action, String plural) {
    List<Field> fields = new ArrayList<>(row.getFields());
    List<Rule> rules = row.getRules();
    if (action instanceof AlterAction.AddAttribute) {
      AlterAction.AddAttribute a = (AlterAction.AddAttribute) action;
      String told = Formats.joined(path, a.name());
      Field field = parsedField(a.name(), a.field(), told);
      // As a member new to a type given anew: the next number its message has free.
      if (format == SchemaType.PROTOBUF
          && field.getParams().containsKey(Schema.PROTOBUF_FIELD_NUMBER)) {
        throw new TypeRefusedException("Attribute " + told + " cannot be given a Protobuf "
            + "field number: an attribute added within another takes the next number its "
            + "message has free; give it none");
      }
      if (format == SchemaType.PROTOBUF) {
        refuseUnionNumbers(field, told);
      }
      if (find(fields, a.name()) >= 0) {
        throw new TypeRefusedException("Type " + subject + " already has attribute " + told);
      }
      refuseWithinOpaque(pathOf(at, a.name()), columnNow(at));
      if (givenBack(pathOf(at, a.name()))) {
        throw new TypeRefusedException("Attribute " + told + " is dropped by this statement, "
            + "so its name cannot be given to another attribute in it; use two statements");
      }
      int to = a.position() == null ? fields.size() : placeWithin(fields, a.position(), path);
      fields.add(to, field);
      addedWithin.add(pathOf(at, a.name()));
      addedAs.put(pathOf(at, a.name()), a.name());
      if (a.position() != null) {
        refuseUnionBeforePlain(fields, told, a.position());
      }
    } else if (action instanceof AlterAction.DropAttribute) {
      AlterAction.DropAttribute a = (AlterAction.DropAttribute) action;
      int i = find(fields, a.name());
      if (i < 0) {
        if (a.ifExists()) {
          return null;
        }
        throw new TypeRefusedException("Type " + subject + " has no attribute "
            + Formats.joined(path, a.name()));
      }
      for (Rule r : row.getRules()) {
        if (Constraints.columns(r.getSql()).contains(a.name())) {
          throw new TypeRefusedException("Attribute " + Formats.joined(path, a.name())
              + " is used by constraint "
              + (r.getName() != null ? r.getName() : "CHECK (" + r.getSql() + ")")
              + "; drop the constraint first");
        }
      }
      fields.remove(i);
      List<String> gone = pathOf(at, a.name());
      // By the name it is stored under too, which another attribute is not given in the
      // statement, nor has been: as for an attribute of the type itself.
      boolean made = addedWithin.remove(gone);
      final String storedName = made ? addedAs.getOrDefault(gone, a.name())
          : previousWithin.getOrDefault(gone, a.name());
      addedAs.remove(gone);
      previousWithin.remove(gone);
      forgetWithin(gone);
      if (made) {
        // What an earlier action gave it in place of another subject's type goes with it.
        opaqueWithin.keySet().removeIf(o -> startsWith(o, gone));
      }
      droppedWithin.add(gone);
      if (!storedName.equals(a.name())) {
        droppedWithin.add(pathOf(at, storedName));
        if (find(fields, storedName) >= 0) {
          throw new TypeRefusedException("Attribute " + Formats.joined(path, storedName)
              + " is dropped by this statement, so its name cannot be given to another "
              + "attribute in it; use two statements");
        }
      }
      // Judged on what the statement leaves, as the type's own attributes are.
      if (fields.isEmpty()) {
        emptied.add(new ArrayList<>(at));
      }
    } else if (action instanceof AlterAction.MoveAttribute) {
      AlterAction.MoveAttribute a = (AlterAction.MoveAttribute) action;
      int i = find(fields, a.name());
      if (i < 0) {
        throw new TypeRefusedException("Type " + subject + " has no attribute "
            + Formats.joined(path, a.name()));
      }
      Field moved = fields.remove(i);
      if (moved.getName().equals(a.position().after())) {
        throw new TypeRefusedException("Attribute " + Formats.joined(path, moved.getName())
            + " cannot go after itself");
      }
      int to = placeWithin(fields, a.position(), path);
      if (to == i) {
        return null;
      }
      fields.add(to, moved);
      refuseUnionBeforePlain(fields, Formats.joined(path, moved.getName()), a.position());
    } else if (action instanceof AlterAction.AlterAttributeType) {
      AlterAction.AlterAttributeType a = (AlterAction.AlterAttributeType) action;
      int i = find(fields, a.name());
      if (i < 0) {
        throw new TypeRefusedException("Type " + subject + " has no attribute "
            + Formats.joined(path, a.name()));
      }
      Field f = fields.get(i);
      Schema type = parse(aliases -> TypeScripts.typeScript(a.type(), aliases))
          .getRootSchema();
      refuseInternalParams(type, Formats.joined(path, f.getName()));
      // A type it names is said again, to be of its latest version.
      Set<String> named = new HashSet<>();
      LogicalType.collectNamedRefs(type, named);
      if (named.isEmpty() && type.equals(f.getSchema())) {
        return null;
      }
      // Within it, a name the statement dropped is not given again, nor one renamed said anew.
      List<String> self = pathOf(at, f.getName());
      for (List<String> gone : droppedWithin) {
        // Below what changed kind, every name is new: none is given back.
        Schema column = struct().getField(self.get(0)).getSchema();
        if (gone.size() > self.size() && startsWith(gone, self) && isAt(type, gone, self.size())
            && !kindChanged(gone, p -> p.size() < self.size()
              ? typeAt(column, p, 1, this::namedNow)
              : typeAt(type, p, self.size(), this::namedNow))) {
          throw droppedRefused(gone, typeAt(type, parentOf(gone), self.size(), this::namedNow));
        }
      }
      for (Map.Entry<List<String>, String> renamed : previousWithin.entrySet()) {
        if (renamed.getKey().size() > self.size() && startsWith(renamed.getKey(), self)
            && !renamedBack(renamed)) {
          throw renamedWithinRefused(renamed, self);
        }
      }
      Schema holding = struct().getField(self.get(0)).getSchema();
      refuseOpaque(f.getSchema(), type, self, p -> p.size() < self.size()
          ? typeAt(holding, p, 1, this::namedNow) : typeAt(type, p, self.size(), this::namedNow));
      droppedBy(f.getSchema(), type, self);
      broughtBy(f.getSchema(), type, self);
      said = said || !named.isEmpty();
      // As the type's own attribute given a type: names of another kind are not kept, a UNION
      // has no number, and an Avro default is read as the new type reads it.
      Map<String, Object> params = f.getParams();
      if (!keepsNames(f.getSchema(), type) || type.getType() == Schema.Type.UNION) {
        params = new LinkedHashMap<>(params);
        if (!keepsNames(f.getSchema(), type)) {
          params.keySet().removeIf(Schema::isTypeNameParam);
        }
        if (type.getType() == Schema.Type.UNION) {
          params.remove(Schema.PROTOBUF_FIELD_NUMBER);
        }
      }
      String told = Formats.joined(path, f.getName());
      if (!type.isNullable() && f.hasDefaultValue() && f.getDefaultValue() == null) {
        fields.set(i, new Field(f.getName(), type, f.getPosition(), null, false, false,
            f.getDoc(), f.getTags(), params, f.getRules()));
      } else if (format == SchemaType.AVRO && f.getDefaultValue() != null) {
        fields.set(i, new Field(f.getName(), type, f.getPosition(),
            AvroDefaults.converted(told, f.getSchema(), type, f.getDefaultValue()),
            f.hasDefaultValue(), f.hasDerivedDefault(), f.getDoc(), f.getTags(), params,
            f.getRules()));
      } else {
        fields.set(i, copy(f, f.getName(), type, params));
      }
    } else if (action instanceof AlterAction.RenameAttribute) {
      AlterAction.RenameAttribute a = (AlterAction.RenameAttribute) action;
      if (format == SchemaType.JSON) {
        throw new TypeRefusedException("Attribute " + Formats.joined(path, a.from())
            + " of JSON type " + subject + " cannot be renamed, since JSON Schema has no alias "
            + "that keeps the attribute's data");
      }
      int i = find(fields, a.from());
      if (i < 0) {
        throw new TypeRefusedException("Type " + subject + " has no attribute "
            + Formats.joined(path, a.from()));
      }
      if (a.from().equals(a.to())) {
        return null;
      }
      String told = Formats.joined(path, a.to());
      if (find(fields, a.to()) >= 0) {
        throw new TypeRefusedException("Type " + subject + " already has attribute " + told);
      }
      List<String> now = pathOf(at, a.to());
      refuseWithinOpaque(now, columnNow(at));
      if (givenBack(now)) {
        throw new TypeRefusedException("Attribute " + told + " is dropped by this statement, "
            + "so its name cannot be given to another attribute in it; use two statements");
      }
      Field f = fields.get(i);
      List<Rule> using = new ArrayList<>(f.getRules());
      using.addAll(rules);
      for (Rule r : using) {
        if (Constraints.columns(r.getSql()).contains(f.getName())
            && Constraints.variables(r.getSql()).contains(a.to())) {
          throw new TypeRefusedException("Attribute " + Formats.joined(path, a.from())
              + " cannot be renamed to " + Formats.segment(a.to()) + ": constraint "
              + (r.getName() != null ? r.getName() : "CHECK (" + r.getSql() + ")")
              + " uses " + a.to() + " as an iteration variable");
        }
      }
      List<String> was = pathOf(at, f.getName());
      // The name it is stored under, which its data was written with: not one this
      // statement gave it, nor that of an attribute the statement adds, nor of one within.
      String stored = previousWithin.getOrDefault(was, f.getName());
      boolean made = madeWithin(was);
      Map<String, Object> params = new LinkedHashMap<>(f.getParams());
      if (format == SchemaType.AVRO && stored.equals(f.getName()) && !made
          && !f.getAliases().contains(f.getName())) {
        List<String> aliases = new ArrayList<>(f.getAliases());
        aliases.add(f.getName());
        params.put(Schema.AVRO_ALIASES, String.join(",", aliases));
      }
      // The native names of the attribute's types follow its name; pin them to the old one,
      // where the type was stored with it.
      Schema type = f.getSchema();
      if (!isUnnamedLeaf(type) && !made) {
        try {
          if (format == SchemaType.AVRO) {
            Map<String, Object> names = LogicalTypeToAvroConverter.typeNameParams(edited(),
                LogicalTypeConversion.rowName(subject), words(at), f.getName());
            if (names == null) {
              throw new TypeRefusedException("Attribute " + Formats.joined(path, a.from())
                  + " cannot be renamed: the names its type has in the Avro schema could not "
                  + "be told, and would not be kept");
            }
            params.putAll(names);
          } else {
            // A message names the types of its fields by itself, whatever it is within.
            LogicalType alone = new LogicalType(original.getName(), original.getNamespace(),
                row, namedTypes, externalTypes, externalImports, references, resolved,
                Map.of());
            params.putAll(Formats.typeNameParams(format, alone, subject, f.getName()));
            type = withBranchParams(type,
                Formats.branchTypeNameParams(format, alone, subject, f.getName()));
          }
        } catch (TypeRefusedException e) {
          throw e;
        } catch (RuntimeException e) {
          throw new TypeRefusedException(refused() + ": no " + format
              + " schema can be made of it: " + e.getMessage(), e);
        }
      }
      // CHECKs refer to the attribute by name, so they follow the rename.
      List<Rule> own = new ArrayList<>();
      for (Rule r : f.getRules()) {
        own.add(renamed(r, f.getName(), a.to()));
      }
      List<Rule> ofRow = new ArrayList<>();
      for (Rule r : rules) {
        ofRow.add(renamed(r, f.getName(), a.to()));
      }
      rules = ofRow;
      if (format == SchemaType.AVRO) {
        params.put(RENAMED_FROM, f.getName());
      }
      renamedWithin(was, now);
      if (!addedWithin.contains(now)) {
        previousWithin.put(now, stored);
      }
      fields.set(i, Constraints.withRules(copy(f, a.to(), type, params), own));
    } else {
      throw new TypeRefusedException("Attribute " + path + " of type " + subject
          + " has attributes added, dropped, renamed, moved and given a type; what else is "
          + "said of one within it is said by giving attribute " + path + " its type again");
    }
    // Stale Avro aliases go once the statement's actions are made, not those it gives.
    if (format == SchemaType.PROTOBUF) {
      fields = plainThenUnions(fields);
    }
    List<Field> positioned = new ArrayList<>(fields.size());
    for (int i = 0; i < fields.size(); i++) {
      Field f = fields.get(i);
      positioned.add(new Field(f.getName(), f.getSchema(), i, f.getDefaultValue(),
          f.hasDefaultValue(), f.hasDerivedDefault(), f.getDoc(), f.getTags(), f.getParams(),
          f.getRules()));
    }
    return copyMetadata(row, Schema.createStruct(positioned)).setParams(row.getParams())
        .setRules(rules);
  }

  /**
   * The aliases an attribute keeps. One that is its own name goes. One that is another
   * attribute's name in the ROW, or the name another is stored under, would make both the one
   * it names: where the version edited has it, it is stale and goes; where the statement gives
   * it, it is refused. One that is the name it is stored under stays, as a rename writes it.
   */
  // taken: the aliases the others beside it have, and the names the statement dropped there,
  // which one it gives may not be either: Avro would read that attribute's data by it too.
  private static List<String> keptAliases(Field f, String storedName, Set<String> names,
      Set<String> had, Set<String> taken, String told) {
    List<String> kept = new ArrayList<>();
    for (String alias : f.getAliases()) {
      if (alias.equals(f.getName()) || names.contains(alias) && !alias.equals(storedName)
          && had.contains(alias)) {
        continue;
      }
      if (names.contains(alias) && !alias.equals(storedName)) {
        throw new TypeRefusedException("Attribute " + told + " cannot have the alias " + alias
            + ": it names another attribute beside it, whose data Avro would read as this "
            + "one's; give it another alias, or none");
      }
      if (taken.contains(alias) && !alias.equals(storedName) && !had.contains(alias)) {
        throw new TypeRefusedException("Attribute " + told + " cannot have the alias " + alias
            + ": another attribute beside it has that name or alias, or had it before this "
            + "statement, and Avro would read its data as this one's; give it another alias, "
            + "or none");
      }
      kept.add(alias);
    }
    return kept;
  }

  // The aliases of the others beside an attribute, and those the others had in the version
  // edited, with the names dropped there. own: the field it is stored as, null if none.
  private static Set<String> takenBeside(List<Field> fields, Field f, Set<String> dropped,
      Schema stored, Field own) {
    Set<String> taken = new HashSet<>(dropped);
    for (Field other : fields) {
      if (other != f) {
        taken.addAll(other.getAliases());
      }
    }
    if (stored != null && stored.getType() == Schema.Type.STRUCT) {
      for (Field other : stored.getFields()) {
        if (own == null || !other.getName().equals(own.getName())) {
          taken.addAll(other.getAliases());
        }
      }
    }
    return taken;
  }

  // A ROW's attributes without an alias that is now another's name in it, as the type's own
  // lose one: it would make both attributes the one it names. Only an alias the ROW has in the
  // version edited goes, stored, null where it has not the ROW: not one the statement gives.
  private List<Field> withoutStaleAliases(List<Field> fields, List<String> at, Schema stored) {
    Set<String> droppedHere = new HashSet<>();
    // Of the ROW as stored: a union's branches a kind change removed are no attributes beside.
    for (List<String> gone : stored == null || stored.getType() != Schema.Type.STRUCT
        ? Set.<List<String>>of() : droppedWithin) {
      if (gone.size() == at.size() + 1 && startsWith(gone, at)
          && stored.getField(gone.get(gone.size() - 1)) != null) {
        droppedHere.add(gone.get(gone.size() - 1));
      }
    }
    Set<String> names = new HashSet<>();
    for (Field f : fields) {
      names.add(f.getName());
      List<String> path = pathOf(at, f.getName());
      if (!addedWithin.contains(path)) {
        names.add(previousWithin.getOrDefault(path, f.getName()));
      }
    }
    List<Field> out = new ArrayList<>();
    for (Field f : fields) {
      List<String> path = pathOf(at, f.getName());
      String storedName = previousWithin.getOrDefault(path, f.getName());
      // One the statement added has no history of the one it replaces.
      Field was = stored == null || addedWithin.contains(path) ? null
          : stored.getField(storedName);
      List<String> kept = keptAliases(f, storedName, names,
          was == null ? Set.of() : new HashSet<>(was.getAliases()),
          takenBeside(fields, f, droppedHere, stored, was), told(path));
      if (kept.size() == f.getAliases().size()) {
        out.add(f);
        continue;
      }
      Map<String, Object> params = new LinkedHashMap<>(f.getParams());
      if (kept.isEmpty()) {
        params.remove(Schema.AVRO_ALIASES);
      } else {
        params.put(Schema.AVRO_ALIASES, String.join(",", kept));
      }
      out.add(copy(f, f.getName(), f.getSchema(), params));
    }
    return out;
  }

  // A type without an alias in any ROW within it that is now another's name there; the type
  // itself where none is.
  // stored: the type as the version edited has it; null where it has it not.
  private Schema withoutStaleAliases(Schema type, Schema stored, List<String> at) {
    final Schema made;
    Schema was = stored != null && stored.getType() == type.getType() ? stored : null;
    switch (type.getType()) {
      case STRUCT: {
        List<Field> fields = new ArrayList<>();
        for (Field f : withoutStaleAliases(type.getFields(), at, was)) {
          List<String> path = pathOf(at, f.getName());
          Field had = was == null || addedWithin.contains(path) ? null
              : was.getField(previousWithin.getOrDefault(path, f.getName()));
          Schema inner = withoutStaleAliases(f.getSchema(), had == null ? null : had.getSchema(),
              path);
          fields.add(inner == f.getSchema() ? f : copy(f, f.getName(), inner, f.getParams()));
        }
        if (fields.equals(type.getFields())) {
          return type;
        }
        made = Schema.createStruct(fields);
        break;
      }
      case UNION: {
        // A branch's ROW is judged as any: its members' aliases among themselves.
        List<UnionBranch> branches = new ArrayList<>();
        for (UnionBranch b : type.getBranches()) {
          UnionBranch had = was == null ? null : branch(was, b.getName());
          Schema inner = withoutStaleAliases(b.getSchema(), had == null ? null : had.getSchema(),
              pathOf(at, b.getName()));
          branches.add(inner == b.getSchema() ? b
              : new UnionBranch(b.getName(), inner, b.getDoc(), b.getParams()));
        }
        if (branches.equals(type.getBranches())) {
          return type;
        }
        made = Schema.createUnion(branches);
        break;
      }
      case ARRAY:
      case MULTISET: {
        Schema element = withoutStaleAliases(type.getElementType(),
            was == null ? null : was.getElementType(), pathOf(at, Constraints.ELEMENTS));
        if (element == type.getElementType()) {
          return type;
        }
        made = type.getType() == Schema.Type.ARRAY ? Schema.createArray(element)
            : Schema.createMultiset(element);
        break;
      }
      case MAP: {
        Schema key = withoutStaleAliases(type.getKeyType(), was == null ? null : was.getKeyType(),
            pathOf(at, Constraints.KEYS));
        Schema value = withoutStaleAliases(type.getValueType(),
            was == null ? null : was.getValueType(), pathOf(at, Constraints.VALUES));
        if (key == type.getKeyType() && value == type.getValueType()) {
          return type;
        }
        made = Schema.createMap(key, value);
        break;
      }
      default:
        return type;
    }
    return copyMetadata(type, made).setParams(type.getParams());
  }

  // What the statement has said of the attributes at and below a path follows the path's
  // new name.
  private void renamedWithin(List<String> was, List<String> now) {
    for (Set<List<String>> paths : List.of(addedWithin, droppedWithin, emptied)) {
      for (List<String> path : new ArrayList<>(paths)) {
        if (startsWith(path, was)) {
          paths.remove(path);
          paths.add(under(now, path, was.size()));
        }
      }
    }
    for (Map<List<String>, String> names : List.of(previousWithin, addedAs, opaqueWithin)) {
      for (List<String> path : new ArrayList<>(names.keySet())) {
        if (startsWith(path, was)) {
          names.put(under(now, path, was.size()), names.remove(path));
        }
      }
    }
  }

  // What the statement said of the attributes within one it drops.
  private void forgetWithin(List<String> gone) {
    addedWithin.removeIf(p -> p.size() > gone.size() && startsWith(p, gone));
    previousWithin.keySet().removeIf(p -> p.size() > gone.size() && startsWith(p, gone));
    addedAs.keySet().removeIf(p -> p.size() > gone.size() && startsWith(p, gone));
  }

  // A ROW within an attribute that a drop left with no attributes, and that still has none.
  private void refuseEmptied() {
    for (List<String> path : emptied) {
      Schema target = target();
      Field f = target.getType() == Schema.Type.STRUCT ? target.getField(path.get(0)) : null;
      Schema row = f == null ? null : typeAt(f.getSchema(), path, 1);
      if (row == null || row.getType() != Schema.Type.STRUCT || !row.getFields().isEmpty()) {
        continue;
      }
      String last = path.get(path.size() - 1);
      String plural = path.size() == 1 ? null : Constraints.ELEMENTS.equals(last) ? "elements"
          : Constraints.KEYS.equals(last) ? "keys" : Constraints.VALUES.equals(last) ? "values"
          : null;
      Schema holder = plural == null ? null
          : typeAt(f.getSchema(), path.subList(0, path.size() - 1), 1);
      if (holder != null && holder.getType() != Schema.Type.STRUCT) {
        String of = told(path.subList(0, path.size() - 1));
        throw new TypeRefusedException("The " + plural + " of attribute " + of + " of type "
            + subject + " would have no attributes; give attribute " + of + " another type");
      }
      throw new TypeRefusedException("Attribute " + told(path) + " of type " + subject
          + " would have no attributes; drop it, or give it another type");
    }
  }

  // The type at a path within a type, from its k-th name; null if it has none there.
  private static Schema typeAt(Schema type, List<String> path, int k) {
    return typeAt(type, path, k, n -> null);
  }

  // As above, through a union's branches and the named types a type refers to.
  private static Schema typeAt(Schema type, List<String> path, int k,
      Function<String, Schema> named) {
    Schema at = type == null ? null : resolved(type, named);
    // A type another declares, as a JSON reference's, is told by its reference where it ends.
    if (at == null || at.getType() == Schema.Type.NAMED_TYPE_REF) {
      return k == path.size() ? type : null;
    }
    if (k == path.size()) {
      return at;
    }
    String part = path.get(k);
    switch (at.getType()) {
      case STRUCT: {
        Field f = at.getField(part);
        return f == null ? null : typeAt(f.getSchema(), path, k + 1, named);
      }
      case UNION: {
        UnionBranch b = branch(at, part);
        return b == null ? null : typeAt(b.getSchema(), path, k + 1, named);
      }
      case ARRAY:
      case MULTISET:
        return Constraints.ELEMENTS.equals(part)
            ? typeAt(at.getElementType(), path, k + 1, named) : null;
      case MAP:
        return Constraints.KEYS.equals(part) ? typeAt(at.getKeyType(), path, k + 1, named)
            : Constraints.VALUES.equals(part) ? typeAt(at.getValueType(), path, k + 1, named)
            : null;
      default:
        return null;
    }
  }

  // A type through the named types it refers to, the type's own, as the statement has them
  // now or as the version edited had them; the type itself where none is known, as for one
  // another subject declares.
  private Schema resolvedNow(Schema type) {
    return resolved(type, this::namedNow);
  }

  private static Schema resolved(Schema type, Function<String, Schema> named) {
    Schema at = type;
    for (int i = 0; at != null && at.getType() == Schema.Type.NAMED_TYPE_REF && i < 100; i++) {
      Schema next = named.apply(at.getQualifiedName());
      if (next == null) {
        return at;
      }
      at = next;
    }
    return at;
  }

  private Schema namedNow(String name) {
    return namedTypes.containsKey(name) ? namedTypes.get(name) : parsedTypes.get(name);
  }

  private Schema namedStored(String name) {
    return original.getNamedTypes().get(name);
  }

  // The named types a walk of a type has gone into, each once: one may refer to itself.
  private final Set<String> entered = new HashSet<>();

  // Whether a walk may go into a type: not into a named type it is already in. Left by left().
  private boolean enter(Schema type) {
    return type.getType() != Schema.Type.NAMED_TYPE_REF || entered.add(type.getQualifiedName());
  }

  private void left(Schema type) {
    if (type.getType() == Schema.Type.NAMED_TYPE_REF) {
      entered.remove(type.getQualifiedName());
    }
  }

  // Every attribute within a type, which a type of another kind drops.
  private void droppedAll(Schema type, List<String> at) {
    if (!enter(type)) {
      return;
    }
    try {
      droppedAllIn(resolvedNow(type), at);
    } finally {
      left(type);
    }
  }

  private void droppedAllIn(Schema was, List<String> at) {
    switch (was.getType()) {
      case NAMED_TYPE_REF:
        opaqueWithin.put(at, was.getQualifiedName());
        break;
      case UNION:
        was.getBranches().forEach(b -> droppedWithin.add(pathOf(at, b.getName())));
        break;
      case STRUCT:
        for (Field f : was.getFields()) {
          List<String> path = pathOf(at, f.getName());
          droppedWithin.add(path);
          String storedName = previousWithin.get(path);
          if (storedName != null) {
            droppedWithin.add(pathOf(at, storedName));
          }
        }
        break;
      case ARRAY:
      case MULTISET:
        droppedAll(was.getElementType(), pathOf(at, Constraints.ELEMENTS));
        break;
      case MAP:
        droppedAll(was.getKeyType(), pathOf(at, Constraints.KEYS));
        droppedAll(was.getValueType(), pathOf(at, Constraints.VALUES));
        break;
      default:
        break;
    }
  }

  // The attributes within one a type given anew brings to a ROW it had, which it adds: no
  // alias nor pinned name of a name they were never stored under.
  private void broughtBy(Schema before, Schema after, List<String> at) {
    if (!enter(before)) {
      return;
    }
    try {
      broughtByIn(resolvedNow(before), resolvedNow(after), at);
    } finally {
      left(before);
    }
  }

  private void broughtByIn(Schema was, Schema now, List<String> at) {
    if (was.getType() != now.getType()) {
      return;
    }
    switch (now.getType()) {
      case STRUCT:
        for (Field f : now.getFields()) {
          List<String> path = pathOf(at, f.getName());
          Field had = was.getField(f.getName());
          if (had == null) {
            addedWithin.add(path);
            addedAs.put(path, f.getName());
          } else {
            broughtBy(had.getSchema(), f.getSchema(), path);
          }
        }
        break;
      case ARRAY:
      case MULTISET:
        broughtBy(was.getElementType(), now.getElementType(), pathOf(at, Constraints.ELEMENTS));
        break;
      case MAP:
        broughtBy(was.getKeyType(), now.getKeyType(), pathOf(at, Constraints.KEYS));
        broughtBy(was.getValueType(), now.getValueType(), pathOf(at, Constraints.VALUES));
        break;
      default:
        break;
    }
  }

  // The attributes within one a type given anew leaves out, which it drops: their names are
  // not given again in the statement.
  private void droppedBy(Schema before, Schema after, List<String> at) {
    if (!enter(before)) {
      return;
    }
    try {
      droppedByIn(resolvedNow(before), resolvedNow(after), at);
    } finally {
      left(before);
    }
  }

  private void droppedByIn(Schema was, Schema now, List<String> at) {
    if (was.getType() != now.getType()) {
      // A type of another kind has none of them.
      droppedAllIn(was, at);
      return;
    }
    switch (was.getType()) {
      case NAMED_TYPE_REF:
        if (!was.getQualifiedName().equals(now.getQualifiedName())) {
          opaqueWithin.put(at, was.getQualifiedName());
        }
        break;
      case STRUCT:
        for (Field f : was.getFields()) {
          List<String> path = pathOf(at, f.getName());
          Field kept = now.getField(f.getName());
          if (kept == null) {
            droppedWithin.add(path);
            String storedName = previousWithin.get(path);
            if (storedName != null) {
              droppedWithin.add(pathOf(at, storedName));
            }
          } else {
            droppedBy(f.getSchema(), kept.getSchema(), path);
          }
        }
        break;
      case UNION:
        // A branch is a member as a field is: not given back in the statement.
        for (UnionBranch b : was.getBranches()) {
          UnionBranch kept = branch(now, b.getName());
          if (kept == null) {
            droppedWithin.add(pathOf(at, b.getName()));
          } else {
            droppedBy(b.getSchema(), kept.getSchema(), pathOf(at, b.getName()));
          }
        }
        break;
      case ARRAY:
      case MULTISET:
        droppedBy(was.getElementType(), now.getElementType(), pathOf(at, Constraints.ELEMENTS));
        break;
      case MAP:
        droppedBy(was.getKeyType(), now.getKeyType(), pathOf(at, Constraints.KEYS));
        droppedBy(was.getValueType(), now.getValueType(), pathOf(at, Constraints.VALUES));
        break;
      default:
        break;
    }
  }

  private static boolean startsWith(List<String> path, List<String> start) {
    return path.size() >= start.size() && path.subList(0, start.size()).equals(start);
  }

  private static List<String> under(List<String> start, List<String> path, int from) {
    List<String> out = new ArrayList<>(start);
    out.addAll(path.subList(from, path.size()));
    return out;
  }

  private static List<String> pathOf(List<String> at, String name) {
    List<String> path = new ArrayList<>(at);
    path.add(name);
    return path;
  }

  private int placeWithin(List<Field> others, AlterAction.Position position, String path) {
    if (position.after() == null) {
      return 0;
    }
    int i = find(others, position.after());
    if (i < 0) {
      throw new TypeRefusedException("Type " + subject + " has no attribute "
          + Formats.joined(path, position.after()));
    }
    return i + 1;
  }

  // An attribute within another that the statement dropped is not in a type the statement
  // then gives that one: read as one change, it would be the attribute it was. Below what
  // changed kind every name is new, and is given.
  private void refuseDroppedWithin(String name, Schema type) {
    for (List<String> path : droppedWithin) {
      if (path.get(0).equals(name) && isAt(type, path, 1)
          && !kindChanged(path, p -> typeAt(type, p, 1, this::namedNow))) {
        throw droppedRefused(path, typeAt(type, parentOf(path), 1, this::namedNow));
      }
    }
  }

  // Another subject's type is not read for its attributes. Within one an earlier action gave a
  // type in its place, a name new to it may be one that type had, given back; and a type of
  // another subject given where the statement dropped a name, or another such type, may have
  // it. Below what changed kind every name is new. now: the type given at a path.
  private void refuseOpaque(Schema before, Schema after, List<String> at,
      Function<List<String>, Schema> now) {
    if (opaqueWithin.isEmpty() && droppedWithin.isEmpty() || !enter(after)) {
      return;
    }
    try {
      Schema was = before == null ? null : resolvedNow(before);
      Schema is = resolvedNow(after);
      if (is.getType() == Schema.Type.NAMED_TYPE_REF) {
        if ((was == null || !is.equals(was)) && !kindChanged(pathOf(at, ""), now)) {
          String why = opaque()
              .filter(o -> startsWith(o.getKey(), at) || startsWith(at, o.getKey()))
              .map(o -> "changes attribute " + told(o.getKey()) + " from type "
                + typeToAlter(o.getValue()))
              .findFirst().orElse(droppedWithin.stream()
                .filter(p -> p.size() > at.size() && startsWith(p, at) && !madeWithin(p)
                  && storedAt(p) != null)
                .map(p -> "drops attribute " + told(p)).findFirst().orElse(null));
          if (why != null) {
            throw new TypeRefusedException("Attribute " + told(at) + " cannot be given type "
                + typeToAlter(is.getQualifiedName()) + " in this statement, which " + why
                + ": that type is not read for the names it has; use two statements");
          }
        }
        return;
      }
      boolean same = was != null && was.getType() == is.getType();
      switch (is.getType()) {
        case STRUCT:
          for (Field f : is.getFields()) {
            List<String> path = pathOf(at, f.getName());
            Field had = same ? was.getField(f.getName()) : null;
            if (had == null) {
              refuseWithinOpaque(path, now);
            }
            refuseOpaque(had == null ? null : had.getSchema(), f.getSchema(), path, now);
          }
          break;
        case UNION:
          for (UnionBranch b : is.getBranches()) {
            List<String> path = pathOf(at, b.getName());
            UnionBranch had = same ? branch(was, b.getName()) : null;
            if (had == null) {
              refuseWithinOpaque(path, now);
            }
            refuseOpaque(had == null ? null : had.getSchema(), b.getSchema(), path, now);
          }
          break;
        case ARRAY:
        case MULTISET:
          refuseOpaque(same ? was.getElementType() : null, is.getElementType(),
              pathOf(at, Constraints.ELEMENTS), now);
          break;
        case MAP:
          refuseOpaque(same ? was.getKeyType() : null, is.getKeyType(),
              pathOf(at, Constraints.KEYS), now);
          refuseOpaque(same ? was.getValueType() : null, is.getValueType(),
              pathOf(at, Constraints.VALUES), now);
          break;
        default:
          break;
      }
    } finally {
      left(after);
    }
  }

  // The places within the type's own attributes an action gave a type in place of another
  // subject's: not within an attribute the statement added, which is new throughout.
  private Stream<Map.Entry<List<String>, String>> opaque() {
    return opaqueWithin.entrySet().stream().filter(o -> !madeWithin(o.getKey()));
  }

  // A name given within an attribute an earlier action gave a type in place of another
  // subject's, where nothing holding it changed kind.
  private void refuseWithinOpaque(List<String> path, Function<List<String>, Schema> now) {
    for (Map.Entry<List<String>, String> o : opaque().collect(Collectors.toList())) {
      if (o.getKey().size() < path.size() && startsWith(path, o.getKey())
          && !kindChanged(path, now)) {
        throw new TypeRefusedException("Attribute " + told(path) + " cannot be given in this "
            + "statement, which changes attribute " + told(o.getKey()) + " from type "
            + typeToAlter(o.getValue()) + ": that type is not read for the names it had; use "
            + "two statements");
      }
    }
  }

  // A name the statement dropped given back: an attribute's, or a union's branch's, as the
  // version edited has it. holder: what holds it in the type given, where that has none.
  private TypeRefusedException droppedRefused(List<String> path, Schema holder) {
    String name = path.get(path.size() - 1);
    Schema was = storedAt(parentOf(path));
    Schema of = was != null ? was : holder;
    boolean branch = of != null && of.getType() == Schema.Type.UNION;
    return new TypeRefusedException((branch ? "Branch " + Formats.segment(name) + " of "
        + holding(told(parentOf(path))) : "Attribute " + told(path))
        + " is dropped by this statement, so its name cannot be given to another "
        + (branch ? "branch" : "attribute") + " in it; use two statements");
  }

  private static List<String> parentOf(List<String> path) {
    return path.subList(0, path.size() - 1);
  }

  // Whether anything holding a dropped name, from the column down, is of another kind than the
  // version edited has there, as a kind change makes it: the names below are new, not the
  // stored ones given back. now: the type given at a path.
  private boolean kindChanged(List<String> gone, Function<List<String>, Schema> now) {
    List<String> parent = parentOf(gone);
    for (int k = 1; k <= parent.size(); k++) {
      Schema stored = storedAt(parent.subList(0, k));
      Schema given = now.apply(parent.subList(0, k));
      // A holder the statement made has no stored kind to change from.
      if (given == null || stored != null && otherKind(stored, given)) {
        return true;
      }
    }
    return false;
  }

  // Whether two types are of other kinds. Another subject's type, which is not read, is a ROW
  // or an enum, or in JSON a union: of another kind only than a type that is none of those.
  private boolean otherKind(Schema stored, Schema given) {
    boolean storedRef = stored.getType() == Schema.Type.NAMED_TYPE_REF;
    boolean givenRef = given.getType() == Schema.Type.NAMED_TYPE_REF;
    if (storedRef || givenRef) {
      Schema.Type known = storedRef ? given.getType() : stored.getType();
      return known != Schema.Type.NAMED_TYPE_REF && known != Schema.Type.STRUCT
          && known != Schema.Type.ENUM
          && (known != Schema.Type.UNION || format != SchemaType.JSON);
    }
    return stored.getType() != given.getType();
  }

  // A name the statement dropped from the ROW at a path, given back to it: refused where the
  // ROW, and all that holds it, is of the kind the version edited has.
  private boolean givenBack(List<String> path) {
    return droppedWithin.contains(path) && !kindChanged(path, columnNow(path));
  }

  // The type at a path within the column a path starts in, as the statement has it now.
  private Function<List<String>, Schema> columnNow(List<String> path) {
    Schema column = struct().getField(path.get(0)).getSchema();
    return p -> typeAt(column, p, 1, this::namedNow);
  }

  // The type at a path as the version edited has it, by the names it is stored under; null
  // where it has none.
  private Schema storedAt(List<String> path) {
    if (added.contains(path.get(0))) {
      return null;
    }
    Schema storedTarget = targetOf(original);
    Field column = storedTarget.getType() == Schema.Type.STRUCT
        ? storedTarget.getField(previousName(path.get(0))) : null;
    if (column == null) {
      return null;
    }
    List<String> stored = new ArrayList<>(List.of(column.getName()));
    for (int k = 2; k <= path.size(); k++) {
      if (madeWithin(path.subList(0, k))) {
        return null;
      }
      stored.add(previousWithin.getOrDefault(path.subList(0, k), path.get(k - 1)));
    }
    return typeAt(withoutInternalParams(column.getSchema()), stored, 1, this::namedStored);
  }

  private boolean isAt(Schema given, List<String> path, int k) {
    if (k == path.size()) {
      return true;
    }
    Schema type = resolvedNow(given);
    switch (type.getType()) {
      case STRUCT: {
        Field f = type.getField(path.get(k));
        return f != null && isAt(f.getSchema(), path, k + 1);
      }
      case UNION: {
        UnionBranch b = branch(type, path.get(k));
        return b != null && isAt(b.getSchema(), path, k + 1);
      }
      // A path ends in a member of a ROW, never in a collection's part.
      case ARRAY:
      case MULTISET:
        return k < path.size() - 1 && Constraints.ELEMENTS.equals(path.get(k))
            && isAt(type.getElementType(), path, k + 1);
      case MAP:
        return k < path.size() - 1
            && (Constraints.KEYS.equals(path.get(k)) || Constraints.VALUES.equals(path.get(k)))
            && isAt(Constraints.KEYS.equals(path.get(k)) ? type.getKeyType()
              : type.getValueType(), path, k + 1);
      default:
        return false;
    }
  }


  // The most recent version, soft-deleted or not.
  private SchemaMetadata mostRecent(int version) {
    SchemaMetadata md = lookup.version(subject, version);
    if (md == null) {
      throw new TypeRefusedException("Could not read type " + subject + ": it has no version "
          + version);
    }
    return md;
  }

  /**
   * Moves a reference to a version soft-deleted since, which the registry refuses in a new
   * schema, to the latest live version of its type, as naming the type in a statement would,
   * whether or not the version edited is soft-deleted.
   */
  private void moveDeletedReferences() {
    for (int i = 0; i < references.size(); i++) {
      SchemaReference ref = references.get(i);
      if (isLive(ref)) {
        continue;
      }
      SchemaMetadata live = lookup.latest(TypeReferences.referenced(subject, ref.getSubject()));
      if (live == null) {
        throw new TypeRefusedException("Type " + subject + " refers to type " + ref.getSubject()
            + ", which has no live version; create it again, or drop the attributes of it");
      }
      references.set(i, new SchemaReference(ref.getName(), ref.getSubject(),
          live.getVersion()));
      moved.add(new ColumnIds.Move(ref.getName(), ref.getSubject(), ref.getVersion(),
          live.getVersion(), ref.getName()));
    }
    if (!moved.isEmpty()) {
      resolved.clear();
      resolved.putAll(TypeReferences.resolve(lookup, subject, references));
    }
  }

  // How a refusal starts, with the references moved from soft-deleted versions.
  private String refused() {
    String refused = "Type " + subject + " cannot be "
        + (actions == null ? "created again" : "changed") + " so";
    return moved.isEmpty() ? refused : refused + ", with " + moved.stream()
        .map(TypeAlter::described).collect(Collectors.joining(" and "));
  }

  private static String described(ColumnIds.Move move) {
    return "its reference to type " + move.subject() + " moved "
        + (move.to() < move.from() ? "back " : "") + "to version " + move.to()
        + ", the latest live one, because version " + move.from() + " is soft-deleted";
  }

  private boolean isLive(SchemaReference ref) {
    return lookup.versions(TypeReferences.referenced(subject, ref.getSubject()), false)
        .contains(ref.getVersion());
  }

  /**
   * Refuses a new Avro or JSON version whose attributes Schema Registry's provenance pairs with
   * the version edited otherwise than the statement means, or not at all: one kept or renamed
   * keeps its column, and one new to the statement takes a new one.
   */
  private void refuseOtherColumns(SchemaMetadata base, LogicalType edited, int version) {
    ColumnIds.Ids ids = format == SchemaType.PROTOBUF ? null
        : ColumnIds.compute(lookup, subject, base, format, edited, version, refused());
    if (ids == null) {
      return;
    }
    ColumnIds.Version next = ids.next();
    Map<List<Integer>, ColumnIds.Move> uses = new HashMap<>();
    Map<List<Integer>, List<Integer>> continued = ColumnIds.continued(ids,
        name -> added.contains(name) ? null : previousName(name),
        path -> madeWithin(path) ? null
            : previousWithin.getOrDefault(path, path.get(path.size() - 1)), uses);
    Map<Integer, ProvenanceReport.Member> before = ids.base().byId();
    String at = " of version " + base.getVersion() + " of type " + subject;
    Set<List<Integer>> kept = new HashSet<>();
    for (ProvenanceReport.Member m : next.members().values()) {
      List<Integer> was = continued.get(m.getPath());
      ProvenanceReport.Member own = was == null ? null : ids.base().members().get(was);
      List<Integer> parent = parent(m.getPath(), next.members());
      List<Integer> use = use(m.getPath(), uses);
      if (use != null) {
        // Below a moved reference, as its type's versions pair it.
        own = before.get(ids.followed().get(m.getPath()));
      } else if (own != null && (!own.getKind().equals(m.getKind())
          || parent != null && !kept.contains(parent))) {
        // Of another kind, or below a new place, it is new.
        own = null;
      } else if (own != null) {
        kept.add(m.getPath());
      }
      ProvenanceReport.Member pairs = before.get(m.getId());
      if (own != null ? m.getId() == own.getId() : pairs == null) {
        continue;
      }
      if (use != null) {
        // Blamed on the deepest type below the use that changed, as a nested one moved.
        String type = next.deepest(m.getPath(), use.size(), ids.changed().keySet());
        throw new TypeRefusedException(movedRefusal(ids, type == null ? uses.get(use)
            : ids.changed().get(type), type, m, pairs, own, at));
      }
      String name = next.name(m.getPath());
      String why = pairs != null ? "would read another attribute's values, those of "
          + ids.base().told(pairs.getPath()) + at
          : "would not read its own values, those of " + ids.base().told(own.getPath()) + at;
      String other = previousName(name);
      if (pairs != null && m.getPath().size() > 1) {
        swapBackRefused(next.at(m.getPath()), ids.base().at(pairs.getPath()), why);
      }
      if (pairs != null && m.getPath().size() == 1 && !other.equals(name)
          && ids.base().name(pairs.getPath()).equals(name)
          && previousName(other).equals(name)) {
        // Aliases carried from an earlier swap of the two read a swap back as no rename.
        String temp = name + "_tmp";
        for (int n = 2; find(struct().getFields(), temp) >= 0 || dropped.contains(temp)
            || hasName(targetOf(original), temp); n++) {
          temp = name + "_tmp" + n;
        }
        String one = Formats.segment(name);
        String two = Formats.segment(other);
        String third = Formats.segment(temp);
        throw new TypeRefusedException("Attribute " + one + " " + why + ": the aliases of "
            + one + " and " + two + " already swap their names, so they cannot be "
            + "swapped back in one statement; swap them in three: RENAME ATTRIBUTE "
            + one + " TO " + third + ", then RENAME ATTRIBUTE " + two + " TO " + one
            + ", then RENAME ATTRIBUTE " + third + " TO " + two);
      }
      throw new TypeRefusedException("Attribute " + next.told(m.getPath()) + " " + why);
    }
  }

  /**
   * A swap back within another refused, as one of the type's own attributes is: the aliases of
   * the two swap their names already, so the statement that swaps them back reads each as the
   * other; three statements do it. Nothing where the refusal is no such swap.
   */
  private void swapBackRefused(List<String> path, List<String> pairs, String why) {
    String name = path.get(path.size() - 1);
    if (addedWithin.contains(path) || !pairs.get(pairs.size() - 1).equals(name)) {
      return;
    }
    String other = previousWithin.getOrDefault(path, name);
    List<String> parent = path.subList(0, path.size() - 1);
    List<String> otherPath = pathOf(parent, other);
    if (other.equals(name) || !name.equals(previousWithin.get(otherPath))) {
      return;
    }
    // Told only where its statements run: the ROW holding them is where it was stored.
    if (added.contains(parent.get(0)) || !previousName(parent.get(0)).equals(parent.get(0))) {
      return;
    }
    for (int k = 2; k <= parent.size(); k++) {
      if (previousWithin.containsKey(parent.subList(0, k)) || madeWithin(parent.subList(0, k))) {
        return;
      }
    }
    Schema target = target();
    Field column = target.getType() == Schema.Type.STRUCT ? target.getField(path.get(0)) : null;
    Schema row = column == null ? null : typeAt(column.getSchema(), parent, 1);
    Schema storedTarget = targetOf(original);
    Field storedColumn = storedTarget.getType() == Schema.Type.STRUCT
        ? storedTarget.getField(path.get(0)) : null;
    Schema storedRow = storedColumn == null ? null : typeAt(storedColumn.getSchema(), parent, 1);
    String temp = name + "_tmp";
    for (int n = 2; hasName(row, temp) || hasName(storedRow, temp)
        || droppedWithin.contains(pathOf(parent, temp)); n++) {
      temp = name + "_tmp" + n;
    }
    String one = told(path);
    String two = told(otherPath);
    throw new TypeRefusedException("Attribute " + one + " " + why + ": the aliases of attribute "
        + one + " and attribute " + two + " already swap their names, so they cannot be swapped "
        + "back in one "
        + "statement; swap them in three: RENAME ATTRIBUTE " + one + " TO "
        + Formats.segment(temp) + ", then RENAME ATTRIBUTE " + two + " TO "
        + Formats.member(name) + ", then RENAME ATTRIBUTE " + told(pathOf(parent, temp))
        + " TO " + Formats.member(other));
  }

  private static boolean hasName(Schema row, String name) {
    return row != null && row.getType() == Schema.Type.STRUCT && row.getField(name) != null;
  }

  /**
   * The refusal of a place below a use of {@code type}, whose reference's move pairs it otherwise
   * than the type's versions do; each attribute is named in that type too, to tell them apart.
   */
  private String movedRefusal(ColumnIds.Ids ids, ColumnIds.Move move, String type,
                  ProvenanceReport.Member m, ProvenanceReport.Member pairs,
                  ProvenanceReport.Member own, String at) {
    Set<String> names = new HashSet<>(List.of(move.name(), move.was(), move.subject()));
    Set<String> defined = TypeReferences.definedNames(lookup, subject,
        new SchemaReference(move.name(), move.subject(), move.to()));
    if (defined != null) {
      names.addAll(defined);
    }
    String typeName = type == null ? move.subject() : imported(ids.next(), type);
    // A type the move changed below its own is named without versions.
    boolean versioned = names.contains(typeName);
    if (!versioned) {
      names = Set.of(typeName);
    }
    String shown = versioned ? move.subject() : typeName;
    String as = as(ids.next().nameIn(m.getPath(), namedAs(ids.next(), names)),
        versioned ? move.to() : 0, shown);
    String name = ids.next().name(m.getPath()) + as + (as.isEmpty() ? "" : ",");
    Set<String> was = namedAs(ids.base(), names);
    int from = versioned ? move.from() : 0;
    String why;
    if (pairs == null) {
      why = "would not read its own values, those of " + ids.base().name(own.getPath()) + at
          + as(ids.base().nameIn(own.getPath(), was), from, shown);
    } else {
      why = (own != null ? "would read the values of " : "would read another attribute's "
          + "values, those of ") + ids.base().name(pairs.getPath()) + at
          + as(ids.base().nameIn(pairs.getPath(), was), from, shown)
          + (own != null ? ", rather than its own, those of " + ids.base().name(own.getPath())
          : "");
    }
    String pairing = ": Schema Registry's provenance would pair its attributes otherwise than "
        + "versions " + Math.min(move.from(), move.to()) + " to "
        + Math.max(move.from(), move.to()) + " of " + move.subject() + " do, so attribute "
        + name + " " + why;
    if (!moved.contains(move)) {
      String refer = actions == null ? " cannot be created again referring to version "
          : " cannot refer to version ";
      return "Type " + subject + refer + move.to() + " of type " + move.subject() + pairing;
    }
    return "Type " + subject + " cannot be changed so, with " + described(move) + pairing
        + wayOut(List.of(move), "drop");
  }

  // Moved for a soft-deleted version, the way out is to give up the type, or its change.
  static String wayOut(List<ColumnIds.Move> moves, String drop) {
    StringBuilder out = new StringBuilder();
    for (ColumnIds.Move move : moves) {
      out.append("; ").append(drop).append(" the attributes of type ").append(move.subject());
      if (move.to() < move.from()) {
        out.append(", or register a new version of it carrying the changes of ")
            .append(move.from() == move.to() + 1 ? "version " + move.from()
              : "versions " + (move.to() + 1) + " to " + move.from());
      }
    }
    return out.toString();
  }

  // A named type by the reference it is imported by, as a JSON type's Ref<n>, or its own name.
  private static String imported(ColumnIds.Version v, String type) {
    String uri = v.type().getExternalImports().get(type);
    return uri == null ? type : uri.contains("#") ? uri.substring(0, uri.indexOf('#')) : uri;
  }

  // The names a version's named types go by that are one of names or imported by one.
  private static Set<String> namedAs(ColumnIds.Version v, Set<String> names) {
    Set<String> named = new HashSet<>(names);
    v.type().getNamedTypes().keySet().stream().filter(t -> names.contains(imported(v, t)))
        .forEach(named::add);
    return named;
  }

  // ", a of version 1 of com.acme.pair", a place's name as in a type at a version (0: unknown).
  private static String as(String name, int version, String type) {
    return name == null ? "" : ", " + name + " of " + (version > 0 ? "version " + version
        + " of " : "type ") + type;
  }

  // The use of a moved reference's type a place is below, or null for none.
  private static List<Integer> use(List<Integer> path, Map<List<Integer>, ?> uses) {
    for (int n = path.size() - 1; n >= 0; n--) {
      if (uses.containsKey(path.subList(0, n))) {
        return path.subList(0, n);
      }
    }
    return null;
  }

  // The nearest member above a place, or null for a top-level one.
  private static List<Integer> parent(List<Integer> path,
                      Map<List<Integer>, ProvenanceReport.Member> members) {
    for (int n = path.size() - 1; n > 0; n--) {
      if (members.containsKey(path.subList(0, n))) {
        return path.subList(0, n);
      }
    }
    return null;
  }

  // An attribute's name in the version edited, before this statement renamed it.
  private String previousName(String name) {
    return previousNames.getOrDefault(name, name);
  }

  // Read as one change, a name dropped and given again would make the new attribute the old one,
  // so its data would carry over (Avro, JSON) or the version could not read it (Avro aliases).
  private void refuseDroppedName(String name) {
    // In whatever case, where a statement names columns so: told by the name it was dropped as.
    String was = dropped.contains(name) ? name : !columns ? null
        : dropped.stream().filter(name::equalsIgnoreCase).findFirst().orElse(null);
    if (was != null) {
      throw new TypeRefusedException("Attribute " + Formats.segment(was)
          + " is dropped by this statement, so its name cannot be given to another attribute in "
          + "it" + (was.equals(name) ? "" : ", as " + Formats.segment(name))
          + "; use two statements");
    }
  }

  /**
   * A JSON type read back names a referenced type {@code Ref<n>}, imported by the reference's
   * name.
   * Naming it by that name again writes a direct $ref, as CREATE TYPE does, rather than a $defs
   * entry that is itself a $ref, which the registry's compatibility check does not follow.
   */
  private void restoreDirectRefs() {
    Map<String, String> renames = new LinkedHashMap<>();
    externalImports.forEach((name, to) -> {
      // A document named with a # and no more after its name is the document.
      String uri = to.endsWith("#") ? to.substring(0, to.length() - 1) : to;
      // Not to a name the logical types DDL cannot write, which stays imported.
      if (TypeReferences.nameable(uri)
          && references.stream().anyMatch(r -> r.getName().equals(uri))) {
        renames.put(name, uri);
      }
    });
    if (renames.isEmpty()) {
      return;
    }
    // A reference named as the type as read calls another it refers to, which stays so
    // called: the two would be one, and written as one.
    for (String name : renames.values()) {
      String called = externalImports.get(name);
      if (called == null || renames.containsKey(name)) {
        continue;
      }
      throw new TypeRefusedException("Type " + subject + " cannot be altered: it refers to "
          + "a type named " + name + ", which is what " + toldAs(called)
          + ". The two are read as one, and the one would be written as the other. Register "
          + "its new version as a JSON schema");
    }
    root = renameRefs(root, renames);
    Map<String, Schema> renamed = new LinkedHashMap<>();
    namedTypes.forEach((name, body) ->
        renamed.put(renames.getOrDefault(name, name), renameRefs(body, renames)));
    namedTypes.clear();
    namedTypes.putAll(renamed);
    Set<String> external = new LinkedHashSet<>();
    externalTypes.forEach(name -> external.add(renames.getOrDefault(name, name)));
    externalTypes.clear();
    externalTypes.addAll(external);
    externalImports.keySet().removeAll(renames.keySet());
  }

  /** A copy of a type with its references to named types renamed; the type itself if none. */
  private static Schema renameRefs(Schema type, Map<String, String> renames) {
    Schema copy;
    switch (type.getType()) {
      case NAMED_TYPE_REF:
        String name = renames.get(type.getQualifiedName());
        if (name == null) {
          return type;
        }
        copy = Schema.createNamedTypeRef(name);
        break;
      case STRUCT:
        List<Field> fields = new ArrayList<>();
        boolean changed = false;
        for (Field f : type.getFields()) {
          Schema s = renameRefs(f.getSchema(), renames);
          changed |= s != f.getSchema();
          fields.add(s == f.getSchema() ? f : copy(f, f.getName(), s, f.getParams()));
        }
        if (!changed) {
          return type;
        }
        copy = Schema.createStruct(fields);
        break;
      case UNION:
        List<UnionBranch> branches = new ArrayList<>();
        boolean branchChanged = false;
        for (UnionBranch b : type.getBranches()) {
          Schema s = renameRefs(b.getSchema(), renames);
          branchChanged |= s != b.getSchema();
          branches.add(s == b.getSchema() ? b
              : new UnionBranch(b.getName(), s, b.getDoc(), b.getParams()));
        }
        if (!branchChanged) {
          return type;
        }
        copy = Schema.createUnion(branches);
        break;
      case ARRAY:
      case MULTISET:
        Schema element = renameRefs(type.getElementType(), renames);
        if (element == type.getElementType()) {
          return type;
        }
        copy = type.getType() == Schema.Type.ARRAY
            ? Schema.createArray(element) : Schema.createMultiset(element);
        break;
      case MAP:
        Schema key = renameRefs(type.getKeyType(), renames);
        Schema value = renameRefs(type.getValueType(), renames);
        if (key == type.getKeyType() && value == type.getValueType()) {
          return type;
        }
        copy = Schema.createMap(key, value);
        break;
      default:
        return type;
    }
    return copyMetadata(type, copy).setParams(type.getParams());
  }

  /**
   * Drops the referenced types the edited type no longer uses, with their references, so that
   * the new version does not keep those types from being deleted.
   */
  private void dropUnusedReferences() {
    Set<String> reachable = new LinkedHashSet<>();
    List<Schema> work = new ArrayList<>(List.of(root));
    // A JSON type's own definitions are written whether an attribute is of them or not,
    // with the types they name.
    if (format == SchemaType.JSON) {
      namedTypes.forEach((name, type) -> {
        if (!externalTypes.contains(name)) {
          work.add(type);
        }
      });
    }
    while (!work.isEmpty()) {
      Set<String> refs = new LinkedHashSet<>();
      LogicalType.collectNamedRefs(work.remove(work.size() - 1), refs);
      for (String name : refs) {
        if (reachable.add(name) && namedTypes.containsKey(name)) {
          work.add(namedTypes.get(name));
        }
      }
    }
    Set<String> unused = new LinkedHashSet<>(externalTypes);
    unused.removeAll(reachable);
    // A JSON type read back names a referenced type Ref<n>, imported by the reference's name.
    Set<String> used = new LinkedHashSet<>(reachable);
    for (String name : reachable) {
      String uri = externalImports.get(name);
      if (uri != null) {
        used.add(uri.contains("#") ? uri.substring(0, uri.indexOf('#')) : uri);
      }
    }
    // A JSON document is of use as well while an attribute is of one of its definitions,
    // which the type has by the definition's own name: unless that name is a reference's,
    // whose document it then is.
    Set<String> documents = new HashSet<>();
    references.forEach(r -> documents.add(r.getName()));
    Set<String> definitions = new HashSet<>(reachable);
    definitions.retainAll(externalTypes);
    definitions.removeAll(documents);
    // Nor is it what the type as read calls a type or a part of one, which is no name of
    // a definition.
    definitions.removeAll(externalImports.keySet());
    // A JSON reference may be of no use though no name is: one only a definition was of
    // that no attribute was of, which the type as read has not and is written no more.
    // One the statement leaves no attribute of is dropped with it. One no attribute was
    // of is dropped too, unless taken away it would leave a name another type or version.
    Set<String> freed = new HashSet<>(unused);
    unused.forEach(name -> {
      // The document of what the name was for: of a definition, the one its $ref was to.
      String uri = externalImports.get(name);
      Set<String> places = uri != null ? Set.of(uri) : placesOf(name);
      places.stream().filter(place -> place.indexOf('#') != 0)
          .forEach(place -> freed.add(place.contains("#")
              ? place.substring(0, place.indexOf('#')) : place));
    });
    Predicate<SchemaReference> unnamed = ref -> !used.contains(ref.getName())
        && definitionsOf(ref).stream().noneMatch(definitions::contains);
    List<SchemaReference> idle = format != SchemaType.JSON ? List.of() : references.stream()
        .filter(ref -> unnamed.test(ref) && !freed.contains(ref.getName()))
        .collect(Collectors.toList());
    Set<SchemaReference> pinned = binding(idle, used, definitions, unnamed);
    if (unused.isEmpty() && !renamed && pinned.size() == idle.size()) {
      return;
    }
    externalTypes.removeAll(unused);
    namedTypes.keySet().removeAll(unused);
    externalImports.keySet().removeAll(unused);
    List<SchemaReference> before = new ArrayList<>(references);
    // A reference whose defined name cannot be told is kept.
    references.removeIf(ref -> {
      Set<String> names = TypeReferences.definedNames(lookup, subject, ref);
      return names != null && names.stream().noneMatch(used::contains)
          && definitionsOf(ref).stream().noneMatch(definitions::contains)
          && !pinned.contains(ref);
    });
    if (format == SchemaType.JSON) {
      refuseMovedWithDropped(before, used);
    }
    resolved.clear();
    resolved.putAll(TypeReferences.resolve(lookup, subject, references));
  }

  // A type an attribute is of may be read through a reference that goes with the statement,
  // and without it be another version, or none: the attribute, which the statement does
  // not name, would be of another type. One the statement names is its own to move.
  private void refuseMovedWithDropped(List<SchemaReference> before, Set<String> used) {
    if (before.size() == references.size()) {
      return;
    }
    Map<String, SchemaMetadata> versions = new HashMap<>();
    Map<String, String> was = TypeReferences.firstMet(lookup, subject, before, versions);
    Map<String, String> now = TypeReferences.firstMet(lookup, subject, references, versions);
    Set<String> own = new HashSet<>(stated);
    references.stream().filter(ref -> !original.getReferences().contains(ref))
        .forEach(ref -> own.add(ref.getName()));
    // With the documents of the definitions in use, which no name of the type's says. A
    // definition of the type's own is no type it refers to, whatever its name, and a name
    // the statement gives a type is that type's and no longer the definition's.
    Set<String> read = new LinkedHashSet<>();
    for (String name : used) {
      if (own.contains(name) || namedTypes.containsKey(name) && !externalTypes.contains(name)) {
        continue;
      }
      read.add(name);
      placesOf(name).stream().filter(p -> p.indexOf('#') > 0)
          .forEach(p -> read.add(p.substring(0, p.indexOf('#'))));
    }
    for (String name : read) {
      String old = was.get(name);
      if (old != null && !own.contains(name) && !old.equals(now.get(name))) {
        throw new TypeRefusedException(refused() + ": it would no longer refer to version "
            + old.substring(old.lastIndexOf('@') + 1) + " of type " + name + ", which it has "
            + "through a type it would refer to no more; name the type again to move it to "
            + "its latest version");
      }
    }
  }

  // Where the schema edited has a definition read by this name. A name the type as read
  // makes for what it refers to, and a reference's own, are made anew at each reading
  // and are no definition's.
  private Set<String> placesOf(String name) {
    boolean made = externalImports.containsKey(name)
        || original.getExternalImports().containsKey(name)
        || original.getReferences().stream().anyMatch(ref -> ref.getName().equals(name))
        || references.stream().anyMatch(ref -> ref.getName().equals(name));
    return made ? Set.of() : placesStored.getOrDefault(name, Set.of());
  }

  // Of the references no attribute was of, those that taken away would leave a name
  // another type or version: a name an attribute is of, the document of a definition one
  // is of, or a name below a reference the version edited has and the statement keeps.
  // What the statement adds or moves is its own. The first met binds a name, so each is
  // tried without those that go, and again once another has gone.
  private Set<SchemaReference> binding(List<SchemaReference> idle, Set<String> used,
      Set<String> definitions, Predicate<SchemaReference> unnamed) {
    if (idle.isEmpty()) {
      return new HashSet<>();
    }
    Map<String, SchemaMetadata> versions = new HashMap<>();
    List<SchemaReference> kept = references.stream()
        .filter(ref -> idle.contains(ref) || !unnamed.test(ref)).collect(Collectors.toList());
    Set<String> stored = new HashSet<>();
    original.getReferences().forEach(ref -> stored.add(ref.getName()));
    Set<String> names = new HashSet<>(used);
    Set<String> own = new HashSet<>(stated);
    for (SchemaReference ref : kept) {
      if (idle.contains(ref)) {
        continue;
      }
      if (stored.contains(ref.getName())) {
        names.addAll(TypeReferences.below(lookup, subject, ref, versions));
      }
      if (definitionsOf(ref).stream().anyMatch(definitions::contains)) {
        names.add(ref.getName());
      }
      if (!original.getReferences().contains(ref)) {
        own.add(ref.getName());
      }
    }
    names.removeAll(own);
    Map<String, String> bound = TypeReferences.firstMet(lookup, subject, kept, versions);
    boolean gone = true;
    while (gone) {
      gone = false;
      for (SchemaReference ref : idle) {
        List<SchemaReference> without = new ArrayList<>(kept);
        if (!without.remove(ref)) {
          continue;
        }
        Map<String, String> now = TypeReferences.firstMet(lookup, subject, without, versions);
        if (names.stream().allMatch(name -> Objects.equals(bound.get(name), now.get(name)))) {
          kept = without;
          gone = true;
        }
      }
    }
    return idle.stream().filter(kept::contains).collect(Collectors.toSet());
  }

  // The names of the definitions a JSON document a reference is to has at its root: one
  // further in it is no name a type has for it.
  private Set<String> definitionsOf(SchemaReference ref) {
    Set<String> names = new HashSet<>();
    String text = format == SchemaType.JSON ? resolved.get(ref.getName()) : null;
    if (text == null) {
      return names;
    }
    try {
      JsonNode document = JacksonMapper.INSTANCE.readTree(text);
      for (String word : List.of("$defs", "definitions")) {
        document.path(word).fieldNames().forEachRemaining(names::add);
      }
    } catch (IOException e) {
      // One that is no JSON has none.
      names.clear();
    }
    return names;
  }

  // A type that may not refer to others, as a topic's own, is refused in the tool's words; any
  // other type can, in a context or not.
  private LogicalType parseWithReferences(TypeReferences.ScriptBuilder builder,
      Map<String, String> names) {
    if (noReferences != null) {
      LogicalType plain = TypeScripts.parse(builder.build(Map.of()));
      if (plain.getExternalTypes().isEmpty()) {
        return plain;
      }
      for (String type : plain.getExternalTypes()) {
        String refusal = noReferences.apply(type);
        if (refusal != null) {
          throw new TypeRefusedException(refusal);
        }
      }
    }
    return TypeReferences.parse(lookup, format, builder, subject, names);
  }

  /**
   * Parses a script, resolving the types it refers to and adding them to this type's. A type it
   * names moves to its latest version, which every attribute of that type takes, since a schema
   * refers to one version of a subject.
   */
  // The types a name in a type text just parsed may be of: the type's own and the text's.
  private KnownTypes knownTypes(Schema judged) {
    KnownTypes known = KnownTypes.of(namedTypes);
    parsedTypes.forEach(known::put);
    // Only a JSON type is judged by what the types it refers to are, and only one with a
    // union and a name in it: they are read for no other.
    if (format == SchemaType.JSON && Formats.namesInAUnion(judged)) {
      Map<String, String> imports = new HashMap<>(externalImports);
      imports.putAll(parsedImports);
      // As the references have them, whatever the type holds under their names.
      known.adopt(referred(references, imports), externalTypes::contains);
    }
    return known;
  }

  // The types references are of, read once for a statement.
  private KnownTypes referred(List<SchemaReference> to, Map<String, String> imports) {
    return referredTypes.computeIfAbsent(to + " " + new TreeMap<>(imports),
        k -> TypeReferences.referredTypes(lookup, subject, to, imports, referredRead));
  }

  // A reference moved to another version of its type gives the union branches of that type
  // its attributes there: a union whose branches a value could not be both of, and could
  // then, is refused; the rows stored under one branch would be read as the other's.
  private void refuseNewOverlaps(ParsedSchema stored, ParsedSchema written) {
    Map<String, Integer> versions = new HashMap<>();
    original.getReferences().forEach(r -> versions.put(
        TypeReferences.referenced(subject, r.getSubject()), r.getVersion()));
    List<Schema> types = new ArrayList<>(List.of(root));
    namedTypes.forEach((name, type) -> {
      if (!externalTypes.contains(name)) {
        types.add(type);
      }
    });
    // Told as the references that move: "type t from version 1 to version 2".
    String moved = references.stream().filter(r -> !r.getVersion().equals(versions.getOrDefault(
        TypeReferences.referenced(subject, r.getSubject()), r.getVersion())))
        .map(r -> "type " + r.getSubject() + " from version " + versions.get(
            TypeReferences.referenced(subject, r.getSubject())) + " to version "
            + r.getVersion()).collect(Collectors.joining(" and "));
    if (moved.isEmpty() || types.stream().noneMatch(Formats::namesInAUnion)) {
      return;
    }
    KnownTypes before = KnownTypes.of(original.getNamedTypes());
    before.adopt(referred(original.getReferences(), original.getExternalImports()),
        original.getExternalTypes()::contains);
    withDefinitions(before, definitionsRead(stored));
    Map<String, Schema> after = definitionsRead(written);
    for (Schema type : types) {
      // What a type with no union, or no name, is told by is the same before and after.
      if (!Formats.namesInAUnion(type)) {
        continue;
      }
      String[] found = Formats.newlyOverlapping(type, before,
          withDefinitions(knownTypes(type), after), null);
      if (found != null) {
        throw Formats.newlyOverlapping(refused(), "its reference would move, " + moved,
            found);
      }
    }
  }

  // A definition of a document referred to is no type of that document as it is read by
  // itself, nor of this type as the registry gives it: it is what the schema read with its
  // references has under the definition's name. Known so where it is not known otherwise,
  // and as a type referred to: what it says of a null is the document's, and is written.
  private static KnownTypes withDefinitions(KnownTypes known, Map<String, Schema> read) {
    read.forEach((name, type) -> {
      if (known.get(name) == null) {
        known.putReferred(name, type, known);
      }
    });
    return known;
  }

  // The named types of a schema as it is read with its references; none of none.
  private static Map<String, Schema> definitionsRead(ParsedSchema schema) {
    try {
      return schema == null ? Map.of() : LogicalTypeConversion.toLogicalType(schema)
          .getNamedTypes();
    } catch (RuntimeException e) {
      // A schema that cannot be read is refused as that.
      return Map.of();
    }
  }

  // The names the type's attributes are of, and those of the named types they are of in
  // turn: but for the type an action is giving anew, which the statement frees them of.
  private Set<String> namesInUse() {
    Set<String> used = new LinkedHashSet<>();
    Schema target = target();
    if (target != replacing && target.getType() == Schema.Type.STRUCT) {
      for (Field f : target.getFields()) {
        if (f.getSchema() != replacing) {
          LogicalType.collectNamedRefs(f.getSchema(), used);
        }
      }
    } else if (target != replacing) {
      LogicalType.collectNamedRefs(target, used);
    }
    // As are those of a JSON type's own definitions, which are written whether an
    // attribute is of them or not.
    if (format == SchemaType.JSON) {
      namedTypes.forEach((name, type) -> {
        if (type != target && !externalTypes.contains(name)) {
          LogicalType.collectNamedRefs(type, used);
        }
      });
    }
    List<String> todo = new ArrayList<>(used);
    while (!todo.isEmpty()) {
      Schema named = namedTypes.get(todo.remove(todo.size() - 1));
      Set<String> more = new LinkedHashSet<>();
      if (named != null) {
        LogicalType.collectNamedRefs(named, more);
      }
      more.stream().filter(used::add).forEach(todo::add);
    }
    return used;
  }

  // A JSON name is one type's, and a definition is read by its name alone, whichever
  // document it is of. A schema written by hand may have $refs of its own to two places
  // that are read by one name: the two are read as one, and a statement would write the
  // one as the other. Told by where the loader has each $ref go. What a document referred
  // to refers to is not this type's to write.
  private void refuseReadAsOne(SchemaMetadata md) {
    ParsedSchema stored = lookup.parse(md);
    if (stored instanceof JsonSchema) {
      refuseIdOfADocument((JsonSchema) stored);
      placesStored = refuseReadAsOne((JsonSchema) stored, "altered");
      refuseNameThatSaysMore(((JsonSchema) stored).toJsonNode());
    }
  }

  private Map<String, Set<String>> refuseReadAsOne(JsonSchema schema, String done) {
    Map<String, Set<String>> places;
    try {
      places = places(schema);
    } catch (BesideARef e) {
      throw new TypeRefusedException("Type " + subject + " cannot be " + done + ": it refers "
          + "to " + e.place + ", which is beside the $ref of " + e.ref + " and would be "
          + "written no more. Register its new version as a JSON schema");
    }
    if (places == null) {
      return Map.of();
    }
    for (Map.Entry<String, Set<String>> named : places.entrySet()) {
      if (named.getValue().size() > 1) {
        Iterator<String> two = named.getValue().iterator();
        throw new TypeRefusedException("Type " + subject + " cannot be " + done + ": it refers "
            + "to " + two.next() + " and to " + two.next() + ", which are both read by the "
            + "name " + named.getKey() + ". The two are read as one, and the one would be "
            + "written as the other. Register its new version as a JSON schema");
      }
    }
    return places;
  }

  // Where the $refs of a schema's own go, and where each name was first read from, by the
  // names the type as read has: each place as the document it is in has it, under $defs
  // or definitions. Null where the schema is not read.
  private static Map<String, Set<String>> places(JsonSchema schema) {
    Map<String, Set<String>> read;
    try {
      read = JsonToLogicalTypeConverter.placesReferredTo(schema);
    } catch (RuntimeException e) {
      return null;
    }
    Map<String, JsonNode> documents = new HashMap<>();
    Map<String, Set<String>> places = new LinkedHashMap<>();
    for (Map.Entry<String, Set<String>> named : read.entrySet()) {
      for (String place : named.getValue()) {
        int hash = place.indexOf('#');
        String in = hash < 0 ? place : place.substring(0, hash);
        String part = hash < 0 ? "" : place.substring(hash + 1);
        JsonNode document = documents.computeIfAbsent(in, name -> document(schema, name));
        part = defined(document, part);
        if (in.isEmpty()) {
          refuseBesideARef(document, part);
        }
        places.computeIfAbsent(named.getKey(), name -> new LinkedHashSet<>())
            .add(part.isEmpty() ? (in.isEmpty() ? "#" : in) : in + "#" + part);
      }
    }
    return places;
  }

  // A place of the schema's own under a schema that is a $ref and read as that alone, in
  // an older draft or as a name for what it refers to: what is beside such a $ref is not
  // written again, and a $ref to it would be to nothing.
  private static void refuseBesideARef(JsonNode document, String part) {
    for (int at = part.indexOf('/', 1); at > 0; at = part.indexOf('/', at + 1)) {
      JsonNode above = definition(document, "#" + part.substring(0, at));
      if (above.path("$ref").isTextual() && (!later(document) || entry(above))) {
        throw new BesideARef("#" + part, "#" + part.substring(0, at));
      }
    }
  }

  private static final class BesideARef extends RuntimeException {
    final String place;
    final String ref;

    BesideARef(String place, String ref) {
      super(null, null, false, false);
      this.place = place;
      this.ref = ref;
    }
  }

  // The schema itself, or a document it refers to by the name it has for it.
  private static JsonNode document(JsonSchema schema, String name) {
    String text = name.isEmpty() ? null : schema.resolvedReferences().get(name);
    try {
      return name.isEmpty() ? schema.toJsonNode() : text == null ? MissingNode.getInstance()
          : JacksonMapper.INSTANCE.readTree(text);
    } catch (IOException e) {
      return MissingNode.getInstance();
    }
  }

  // A schema whose own name is the name it has for a document it refers to: the loader has
  // a $ref by that name go to either, by the order it comes to them.
  private void refuseIdOfADocument(JsonSchema schema) {
    JsonNode root = schema.toJsonNode();
    // By the word the schema's draft has for its name: id in draft-04, $id since.
    String word = root.path("$schema").asText("").contains("draft-04") ? "id" : "$id";
    String id = root.path(word).isTextual() ? root.path(word).asText() : "";
    if (schema.resolvedReferences().containsKey(
        id.endsWith("#") ? id.substring(0, id.length() - 1) : id)) {
      throw new TypeRefusedException("Type " + subject + " cannot be altered: its " + word
          + ", " + id + ", is the name it has for a schema it refers to as well, and what a "
          + "$ref by that name is to cannot be told. Register its new version as a JSON "
          + "schema");
    }
  }

  // A name the type has for what it refers to is written as that name alone. In a later
  // draft what a schema says beside its $ref is read: a statement would write it no more.
  private void refuseNameThatSaysMore(JsonNode root) {
    if (!later(root)) {
      return;
    }
    for (String word : List.of("$defs", "definitions")) {
      for (Iterator<Map.Entry<String, JsonNode>> all = root.path(word).fields();
          all.hasNext(); ) {
        Map.Entry<String, JsonNode> definition = all.next();
        if (!entry(definition.getValue())) {
          continue;
        }
        for (Iterator<String> said = definition.getValue().fieldNames(); said.hasNext(); ) {
          String more = said.next();
          if (!SAYS_NOTHING.contains(more) && !more.startsWith("x-")) {
            throw new TypeRefusedException("Type " + subject + " cannot be altered: its "
                + "definition " + definition.getKey() + " is a name for "
                + definition.getValue().path("$ref").asText() + " that says more of a value "
                + "beside it (" + more + "), which would be written no more. Register its "
                + "new version as a JSON schema");
          }
        }
      }
    }
  }

  private static boolean entry(JsonNode definition) {
    return definition.path("logical.ref").asBoolean() && definition.path("$ref").isTextual();
  }

  // A schema as it is read by itself, or null: one that cannot be read is refused as that.
  private static LogicalType readAlone(ParsedSchema schema) {
    try {
      return LogicalTypeConversion.toLogicalType(schema);
    } catch (RuntimeException e) {
      return null;
    }
  }

  private static boolean later(JsonNode root) {
    String draft = root.path("$schema").asText("");
    return draft.contains("2019-09") || draft.contains("2020-12");
  }

  // A place under $defs as it is in a document that has it under definitions, and the
  // other way: the loader reads the one word for the other.
  private static String defined(JsonNode document, String part) {
    for (String[] words : new String[][] {{"/$defs/", "/definitions/"},
        {"/definitions/", "/$defs/"}}) {
      if (document != null && part.startsWith(words[0])
          && definition(document, "#" + part).isMissingNode()
          && !definition(document, "#" + words[1] + part.substring(words[0].length()))
              .isMissingNode()) {
        return words[1] + part.substring(words[0].length());
      }
    }
    return part;
  }

  // What the type as read gives a name of its making to, as a refusal tells it: a document
  // whole, with or without a # after its name, or a part of one.
  private static String toldAs(String to) {
    int hash = to.indexOf('#');
    if (to.equals("#")) {
      return "the schema is called where it refers to itself whole: #";
    }
    return (hash < 0 || hash == to.length() - 1 ? "a type is called that it refers to whole: "
        : "a part of a schema is called that it refers to: ") + to;
  }

  // What a $ref to a part of the schema itself is to, or nothing where it is to none.
  private static JsonNode definition(JsonNode schema, String ref) {
    try {
      return schema.at(JsonPointer.compile(ref.substring(ref.indexOf('#') + 1)));
    } catch (IllegalArgumentException e) {
      return MissingNode.getInstance();
    }
  }

  private LogicalType parse(TypeReferences.ScriptBuilder builder) {
    // A JSON type's reference to a type it already refers to keeps its name, which its $refs use.
    Map<String, String> names = new HashMap<>();
    if (format == SchemaType.JSON) {
      for (SchemaReference r : references) {
        names.put(TypeReferences.referenced(subject, r.getSubject()), r.getName());
      }
    } else if (!references.isEmpty()) {
      // A type the statement has dropped is no longer referred to: its names for the types
      // it refers to are not this type's.
      dropUnusedReferences();
    }
    LogicalType lt = parseWithReferences(builder, names);
    lt.getReferences().forEach(r -> stated.add(r.getName()));
    parsedTypes = lt.getNamedTypes();
    parsedImports = lt.getExternalImports();
    // The names the type has a use for other than as its references': a definition of its
    // own or of a type it refers to. And what the type as read calls a type it refers to,
    // in use or not: the name is that type's until the statement is done.
    Set<String> defined = namesInUse();
    defined.addAll(externalImports.keySet());
    references.forEach(r -> defined.remove(r.getName()));
    Set<String> named = new HashSet<>(externalTypes);
    references.forEach(r -> named.remove(r.getName()));
    externalTypes.addAll(lt.getExternalTypes());
    boolean moved = false;
    // A hand-written schema may name a reference otherwise than its subject, as Avro by its
    // record's full name; it moves under that name. JSON also needs the name its $ref uses.
    for (SchemaReference ref : lt.getReferences()) {
      boolean found = false;
      for (int i = 0; i < references.size(); i++) {
        SchemaReference r = references.get(i);
        // The same type however its subject is spelt: a stored reference's subject without
        // a context is in this type's context.
        if (!TypeReferences.referenced(subject, r.getSubject())
            .equals(TypeReferences.referenced(subject, ref.getSubject()))) {
          continue;
        }
        if (!r.getVersion().equals(ref.getVersion())) {
          references.set(i, new SchemaReference(r.getName(), r.getSubject(),
              ref.getVersion()));
          moved = true;
        }
        found |= format != SchemaType.JSON || r.getName().equals(ref.getName());
      }
      // A JSON name is one type's: a definition of a type referred to that the type has
      // under a name, and a type of that name, would both be written as the one.
      // And one that is what the type as read calls another type is that type's there,
      // though a reference of the type has the name as well.
      boolean called = externalImports.containsKey(ref.getName())
          && !ref.getName().equals(externalImports.get(ref.getName()));
      if (format == SchemaType.JSON && (called || !found && defined.contains(ref.getName()))) {
        throw new TypeRefusedException(refused() + ": it has a type named " + ref.getName()
            + " already, " + (externalImports.containsKey(ref.getName())
              ? "as it calls a type it refers to" : named.contains(ref.getName())
              ? "a definition of a type it refers to" : "a definition of its own")
            + ", and would have type " + ref.getSubject() + " by that name as well");
      }
      // A name the type had for a definition, and has no more a use for as that, is the
      // new reference's: the reference the definition was of may be of no use.
      renamed |= !found && format == SchemaType.JSON && named.contains(ref.getName());
      if (!found) {
        // One the statement dropped and names again is the reference it was, by the name it
        // had: a file another tool wrote imports it by that name.
        SchemaReference had = format == SchemaType.JSON ? null
            : original.getReferences().stream()
                .filter(r -> TypeReferences.referenced(subject, r.getSubject())
                    .equals(TypeReferences.referenced(subject, ref.getSubject())))
                .findFirst().orElse(null);
        references.add(had == null ? ref
            : new SchemaReference(had.getName(), had.getSubject(), ref.getVersion()));
      }
    }
    // Read anew from the references: a type the statement names otherwise than its reference
    // is would else be held twice, under both names.
    if (moved || !lt.getReferences().isEmpty()) {
      resolved.clear();
      resolved.putAll(TypeReferences.resolve(lookup, subject, references));
    }
    if (format != SchemaType.JSON && !lt.getReferences().isEmpty()) {
      nameReferencesAsBelow();
    }
    return lt;
  }

  // An Avro or Protobuf reference takes the name the types this one refers to give its
  // subject, whichever was named first: by two names, a Protobuf file is imported twice.
  private void nameReferencesAsBelow() {
    Map<String, String> below = TypeReferences.namesBelow(lookup, subject, references);
    boolean renamed = false;
    for (int i = 0; i < references.size(); i++) {
      SchemaReference r = references.get(i);
      String name = below.get(TypeReferences.referenced(subject, r.getSubject()));
      if (name != null && !name.equals(r.getName())
          && !TypeReferences.isNameOf(subject, name)) {
        references.set(i, new SchemaReference(name, r.getSubject(), r.getVersion()));
        renamed = true;
      }
    }
    if (renamed) {
      List<SchemaReference> once = new ArrayList<>(new LinkedHashSet<>(references));
      references.clear();
      references.addAll(once);
      resolved.clear();
      resolved.putAll(TypeReferences.resolve(lookup, subject, references));
    }
  }

  private Field field(String name) {
    List<Field> fields = struct().getFields();
    int i = named(fields, name);
    if (i < 0) {
      throw new TypeRefusedException("Type " + subject + " has no attribute "
          + Formats.segment(name));
    }
    return fields.get(i);
  }

  private void setField(Field field) {
    List<Field> fields = new ArrayList<>(struct().getFields());
    fields.set(find(fields, field.getName()), field);
    setStruct(fields);
  }

  private void setStructRules(List<Rule> rules) {
    Schema struct = struct();
    setTarget(copyMetadata(struct, Schema.createStruct(struct.getFields()))
        .setParams(struct.getParams()).setRules(rules));
  }

  private Schema structOrEnumCopy() {
    Schema target = target();
    if (target.getType() != Schema.Type.STRUCT && target.getType() != Schema.Type.ENUM) {
      throw new TypeRefusedException("Only a struct or enum type has a comment or tags; "
          + subject + " is neither");
    }
    Schema copy = target.getType() == Schema.Type.STRUCT
        ? Schema.createStruct(target.getFields()) : Schema.createEnum(target.getEnumValues());
    return copyMetadata(target, copy).setParams(target.getParams());
  }

  /**
   * An added attribute's constraints, named as CREATE TYPE names them; a name the type already
   * has is refused.
   */
  private List<Rule> namedRules(Field field) {
    Set<String> used = constraintNames(struct());
    for (Rule r : field.getRules()) {
      if (r.getName() != null && !used.add(r.getName().toLowerCase(Locale.ROOT))) {
        throw new TypeRefusedException("Constraint " + r.getName() + " already exists");
      }
    }
    List<Rule> rules = new ArrayList<>();
    for (Rule r : field.getRules()) {
      rules.add(r.getName() != null ? r : new Rule(Constraints.newName(
          Constraints.base(subject) + "_" + field.getName(), used), r.getDoc(), r.getExpr(),
          r.getSql()));
    }
    return rules;
  }

  /** The given name, unless taken, or one made from the prefix as PostgreSQL makes it. */
  private String constraintName(AlterAction.Check check, String prefix, Schema struct) {
    Set<String> used = constraintNames(struct);
    if (check.name() == null) {
      return Constraints.newName(prefix, used);
    }
    if (used.contains(check.name().toLowerCase(Locale.ROOT))) {
      throw new TypeRefusedException("Constraint " + check.name() + " already exists");
    }
    return check.name();
  }

  // The constraint names taken: a topic's own key and value types share one name space, as in
  // the CREATE TOPIC that made them.
  private Set<String> constraintNames(Schema struct) {
    Set<String> names = Constraints.names(struct);
    String other = !columns ? null
        : subject.endsWith(VALUE_SUFFIX)
          ? subject.substring(0, subject.length() - VALUE_SUFFIX.length()) + KEY_SUFFIX
        : subject.endsWith(KEY_SUFFIX)
          ? subject.substring(0, subject.length() - KEY_SUFFIX.length()) + VALUE_SUFFIX
        : null;
    SchemaMetadata md = other == null ? null : lookup.latest(other);
    if (md != null) {
      Schema otherRoot = targetOf(lookup.logicalType(other, md));
      if (otherRoot != null && otherRoot.getType() == Schema.Type.STRUCT) {
        names.addAll(Constraints.names(otherRoot));
      }
    }
    return names;
  }

  private boolean dropConstraint(String name, boolean ifExists) {
    Schema struct = struct();
    List<Rule> tableRules = new ArrayList<>(struct.getRules());
    if (tableRules.removeIf(r -> name.equalsIgnoreCase(r.getName()))) {
      setStructRules(tableRules);
      return true;
    }
    for (Field f : struct.getFields()) {
      List<Rule> rules = new ArrayList<>(f.getRules());
      if (rules.removeIf(r -> name.equalsIgnoreCase(r.getName()))) {
        setField(Constraints.withRules(f, rules));
        return true;
      }
    }
    if (ifExists) {
      return false;
    }
    throw new TypeRefusedException("Type " + subject + " has no constraint " + name);
  }

  private static Rule renamed(Rule rule, String from, String to) {
    return new Rule(rule.getName(), rule.getDoc(), rule.getExpr(),
        Constraints.rename(rule.getSql(), from, to));
  }

  /** Compiles every CHECK of a struct type against its attributes as they now are. */
  private void recompileRules() {
    Schema target = target();
    if (target.getType() != Schema.Type.STRUCT) {
      return;
    }
    List<Field> fields = new ArrayList<>();
    for (Field f : target.getFields()) {
      List<Rule> rules = new ArrayList<>();
      for (Rule r : f.getRules()) {
        rules.add(Constraints.compileColumn(r, f, namedTypes));
      }
      fields.add(Constraints.withRules(f, rules));
    }
    List<Rule> tableRules = new ArrayList<>();
    for (Rule r : target.getRules()) {
      tableRules.add(Constraints.compileTable(r, fields, namedTypes));
    }
    setStruct(fields);
    setStructRules(tableRules);
  }

  /** The type's own definition: the root, or the named type it refers to. */
  private Schema target() {
    if (root.getType() == Schema.Type.NAMED_TYPE_REF) {
      Schema named = namedTypes.get(root.getQualifiedName());
      if (named != null) {
        return named;
      }
    }
    return root;
  }

  private void setTarget(Schema schema) {
    if (root.getType() == Schema.Type.NAMED_TYPE_REF
        && namedTypes.containsKey(root.getQualifiedName())) {
      namedTypes.put(root.getQualifiedName(), schema);
    } else {
      root = schema;
    }
  }

  // A Protobuf type of several messages, read as all of them, has no one definition to change:
  // edited as a struct, it would be written back as one message, leaving the others unreadable.
  private void refuseSeveralMessages() {
    if (format == SchemaType.PROTOBUF && ProtoToLogicalTypeConverter.isMultiMessageRoot(root)) {
      throw new TypeRefusedException("Type " + subject + " is several Protobuf messages, with no "
          + "one definition to alter");
    }
  }

  // The attributes in their order; none for a type that is no struct.
  private List<String> attributeNames() {
    Schema target = target();
    return target.getType() != Schema.Type.STRUCT ? List.of()
        : target.getFields().stream().map(Field::getName).collect(Collectors.toList());
  }

  private Schema struct() {
    Schema target = target();
    if (target.getType() != Schema.Type.STRUCT) {
      throw new TypeRefusedException("Type " + subject + (target.getType() == Schema.Type.ENUM
          ? " is an enum, which has values and no attributes; use ADD VALUE"
          : " is not a struct; use SET DATA TYPE"));
    }
    return target;
  }

  private void setStruct(List<Field> given) {
    List<Field> fields = format == SchemaType.PROTOBUF ? plainThenUnions(given) : given;
    List<Field> positioned = new ArrayList<>(fields.size());
    for (int i = 0; i < fields.size(); i++) {
      Field f = fields.get(i);
      positioned.add(new Field(f.getName(), f.getSchema(), i, f.getDefaultValue(),
          f.hasDefaultValue(), f.hasDerivedDefault(), f.getDoc(), f.getTags(), f.getParams(),
          f.getRules()));
    }
    Schema struct = struct();
    setTarget(copyMetadata(struct, Schema.createStruct(positioned)).setParams(struct.getParams()));
  }

  // A Protobuf message's unions are declared after its other fields, and read so: the
  // attributes are kept in that order, each kind in the order it has.
  private static List<Field> plainThenUnions(List<Field> fields) {
    List<Field> ordered = new ArrayList<>(fields.size());
    for (Field f : fields) {
      if (f.getSchema().getType() != Schema.Type.UNION) {
        ordered.add(f);
      }
    }
    for (Field f : fields) {
      if (f.getSchema().getType() == Schema.Type.UNION) {
        ordered.add(f);
      }
    }
    return ordered;
  }

  // A position that would put a union before an attribute that is not one cannot be kept.
  private void refuseUnionBeforePlain(List<Field> fields, String told,
      AlterAction.Position position) {
    if (format != SchemaType.PROTOBUF || plainThenUnions(fields).equals(fields)) {
      return;
    }
    throw new TypeRefusedException("Attribute " + told + " cannot be placed "
        + (position.after() == null ? "first" : "after " + Formats.segment(position.after()))
        + " in PROTOBUF "
        + "type " + subject + ": a Protobuf message declares its unions after its other "
        + "fields, so a union follows every attribute that is not a union");
  }

  /**
   * Pins the name of every message and enum the version declares for one field, at every level,
   * that the writer would name otherwise, as it would one Flink named ({@code addr_Row} for
   * {@code AddrRow}): the registry takes a type of another name for another type, and refuses
   * the version that loses the first. And the field name of every union member: which name the
   * writer gives one turns on the fields before it, in an order the version is not read in.
   */
  private void pinProtobufNames(SchemaMetadata md) {
    ParsedSchema schema = lookup.parse(md);
    if (!(schema instanceof ProtobufSchema)) {
      return;
    }
    pinNames(ProtoToLogicalTypeConverter.toLogicalType((ProtobufSchema) schema, true));
  }

  // Pins on the type being edited the names another reading of it records, where it has none.
  private void pinNames(LogicalType named) {
    root = pinned(root, named.getRootSchema());
    for (Map.Entry<String, Schema> type : new ArrayList<>(namedTypes.entrySet())) {
      Schema other = named.getNamedTypes().get(type.getKey());
      if (other != null) {
        namedTypes.put(type.getKey(), pinned(type.getValue(), other));
      }
    }
  }

  /**
   * Pins the names the Avro types under the attributes have as they stand, wherever the writer
   * would not derive them again: read back from the schema it writes of the type now, as the
   * next statement would read it. In another order no attribute then takes another's name.
   * Returns the attributes.
   */
  private List<Field> pinAvroNames() {
    if (!avroNamesPinned) {
      ParsedSchema written = ColumnIds.nativeOf(subject, format, withoutChecks(), refused());
      try {
        pinNames(LogicalTypeConversion.toLogicalType(written));
      } catch (RuntimeException e) {
        throw new TypeRefusedException(refused() + ": " + e.getMessage(), e);
      }
      avroNamesPinned = true;
    }
    return new ArrayList<>(struct().getFields());
  }

  // Whether an action gives no attribute a type: a move, a drop, a comment, tags or a CHECK.
  // An attribute it adds is told in its own place.
  private static boolean leavesNamesPinned(AlterAction action) {
    return action instanceof AlterAction.MoveAttribute
        || action instanceof AlterAction.DropAttribute
        || action instanceof AlterAction.SetComment
        || action instanceof AlterAction.SetTags
        || action instanceof AlterAction.SetAttributeComment
        || action instanceof AlterAction.SetAttributeTags
        || action instanceof AlterAction.AddConstraint
        || action instanceof AlterAction.DropConstraint
        || action instanceof AlterAction.AddAttributeCheck;
  }

  // A type whose ROWs a drop left empty, until the statement fills them, each hold an attribute
  // of no name of its own, so that it can be written: none names an Avro type.
  private static Schema withPlaceholders(Schema type) {
    final Schema made;
    switch (type.getType()) {
      case STRUCT: {
        List<Field> fields = new ArrayList<>();
        for (Field f : type.getFields()) {
          fields.add(copy(f, f.getName(), withPlaceholders(f.getSchema()), f.getParams()));
        }
        if (fields.isEmpty()) {
          fields.add(new Field("placeholder", Schema.create(Schema.Type.INT), 0));
        }
        made = Schema.createStruct(fields);
        break;
      }
      case ARRAY:
        made = Schema.createArray(withPlaceholders(type.getElementType()));
        break;
      case MULTISET:
        made = Schema.createMultiset(withPlaceholders(type.getElementType()));
        break;
      case MAP:
        made = Schema.createMap(withPlaceholders(type.getKeyType()),
            withPlaceholders(type.getValueType()));
        break;
      default:
        return type;
    }
    return copyMetadata(type, made).setParams(type.getParams());
  }

  // The type as it stands with no CHECK on its struct or attributes: one may only hold of the
  // attributes the statement leaves, and no name depends on it.
  private LogicalType withoutChecks() {
    Schema struct = struct();
    List<Field> fields = new ArrayList<>();
    for (Field f : struct.getFields()) {
      Field written = emptied.isEmpty() ? f
          : copy(f, f.getName(), withPlaceholders(f.getSchema()), f.getParams());
      fields.add(Constraints.withRules(written, List.of()));
    }
    Schema bare = copyMetadata(struct, Schema.createStruct(fields))
        .setParams(struct.getParams()).setRules(List.of());
    Map<String, Schema> types = new LinkedHashMap<>(namedTypes);
    boolean named = struct != root;
    if (named) {
      types.put(root.getQualifiedName(), bare);
    }
    return new LogicalType(original.getName(), original.getNamespace(), named ? root : bare,
        types, externalTypes, externalImports, references, resolved, Map.of());
  }

  /**
   * Refuses a version that renames a message or enum the fields of the version before had
   * because its name is taken: an attribute, a oneof member and the types a message declares
   * share its names, and the writer gives a type whose name is taken another. The registry
   * would take it for another type. A file that is no valid Protobuf is refused here too,
   * where the registry would only say so. The names of the version edited are pinned, so
   * this is left for an attribute given another kind, whose types are named anew.
   */
  private void refuseTakenNames(ParsedSchema stored, ParsedSchema written) {
    if (!(stored instanceof ProtobufSchema)) {
      return;
    }
    Descriptor now;
    try {
      now = ((ProtobufSchema) written).toDescriptor();
    } catch (RuntimeException e) {
      throw new TypeRefusedException(refused() + ": no valid " + format
          + " schema can be made of it: " + e.getMessage(), e);
    }
    Descriptor was = ((ProtobufSchema) stored).toDescriptor();
    if (was != null && now != null) {
      refuseTakenNames(was, now);
    }
  }

  // By their numbers, which a field keeps: the types declared in the two messages for a field
  // of both, and so on down.
  private void refuseTakenNames(Descriptor was, Descriptor now) {
    for (FieldDescriptor old : was.getFields()) {
      FieldDescriptor kept = now.findFieldByNumber(old.getNumber());
      if (kept == null || kept.getType() != old.getType()) {
        continue;
      }
      String before;
      String after;
      if (old.getType() == FieldDescriptor.Type.MESSAGE
          && old.getMessageType().getContainingType() == was
          && kept.getMessageType().getContainingType() == now) {
        before = old.getMessageType().getName();
        after = kept.getMessageType().getName();
        refuseTakenNames(old.getMessageType(), kept.getMessageType());
      } else if (old.getType() == FieldDescriptor.Type.ENUM
          && old.getEnumType().getContainingType() == was
          && kept.getEnumType().getContainingType() == now) {
        before = old.getEnumType().getName();
        after = kept.getEnumType().getName();
      } else {
        continue;
      }
      // A oneof's name is one of the message's too.
      if (!before.equals(after) && (now.findFieldByName(before) != null
          || now.findNestedTypeByName(before) != null
          || now.findEnumTypeByName(before) != null
          || now.getOneofs().stream().anyMatch(oneof -> oneof.getName().equals(before)))) {
        throw new TypeRefusedException(refused() + ": " + before + ", the type of "
            + old.getName() + " in Protobuf message " + was.getName() + ", would be renamed "
            + after + ", as another member or type of the message would have its name");
      }
    }
  }

  // A type with the protobuf.name params another reading of it has, where it has none itself;
  // where the two differ in shape, as it is.
  private static Schema pinned(Schema type, Schema named) {
    if (named == null || type.getType() != named.getType()) {
      return type;
    }
    Schema result;
    switch (type.getType()) {
      case STRUCT: {
        List<Field> fields = new ArrayList<>();
        for (Field f : type.getFields()) {
          Field other = named.getField(f.getName());
          fields.add(other == null ? f : copy(f, f.getName(),
              pinned(f.getSchema(), other.getSchema()),
              withName(f.getParams(), other.getParams())));
        }
        result = Schema.createStruct(fields);
        break;
      }
      case UNION: {
        List<UnionBranch> branches = new ArrayList<>();
        for (UnionBranch b : type.getBranches()) {
          UnionBranch other = branch(named, b.getName());
          branches.add(other == null ? b : new UnionBranch(b.getName(),
              pinned(b.getSchema(), other.getSchema()), b.getDoc(),
              withName(b.getParams(), other.getParams())));
        }
        result = Schema.createUnion(branches);
        break;
      }
      case ARRAY:
        result = Schema.createArray(pinned(type.getElementType(), named.getElementType()));
        break;
      case MULTISET:
        result = Schema.createMultiset(pinned(type.getElementType(), named.getElementType()));
        break;
      case MAP:
        result = Schema.createMap(pinned(type.getKeyType(), named.getKeyType()),
            pinned(type.getValueType(), named.getValueType()));
        break;
      default:
        return type;
    }
    return copyMetadata(type, result).setParams(type.getParams());
  }

  private static Map<String, Object> withName(Map<String, Object> params,
      Map<String, Object> named) {
    Map<String, Object> out = null;
    for (Map.Entry<String, Object> name : named.entrySet()) {
      if (Schema.isTypeNameParam(name.getKey()) && !params.containsKey(name.getKey())) {
        out = out != null ? out : new LinkedHashMap<>(params);
        out.put(name.getKey(), name.getValue());
      }
    }
    return out != null ? out : params;
  }

  /**
   * Records every top-level field's Protobuf number, so that the writer, which otherwise numbers
   * fields by position, keeps them through drops and additions.
   */
  private void recordProtobufNumbers() {
    Schema target = target();
    if (target.getType() != Schema.Type.STRUCT) {
      return;
    }
    Map<Object, Integer> implied = ProtoToLogicalTypeConverter.impliedFieldNumbers(target);
    List<Field> fields = new ArrayList<>();
    for (Field f : target.getFields()) {
      Map<String, Object> params = new LinkedHashMap<>(f.getParams());
      Schema type = f.getSchema();
      if (type.getType() == Schema.Type.UNION) {
        type = numberBranches(type, implied);
      } else {
        int n = number(f.getFieldNumber(), f, implied);
        if (n > 0) {
          params.put(Schema.PROTOBUF_FIELD_NUMBER, String.valueOf(n));
        }
      }
      fields.add(copy(f, f.getName(), type, params));
    }
    setStruct(fields);
  }

  private void recordUsedNumbers() {
    for (int version : lookup.versions(subject, true)) {
      SchemaMetadata md = lookup.version(subject, version);
      // A version registered in another format, by another client, numbers nothing.
      if (md == null || Formats.ofSchemaType(md.getSchemaType()) != SchemaType.PROTOBUF) {
        continue;
      }
      LogicalType lt = lookup.logicalType(subject, md);
      Message message = Message.of(targetOf(lt), lt.getNamedTypes());
      versions.add(message);
      if (message != null) {
        message.numbers().stream().filter(n -> n > 0).forEach(usedNumbers::add);
      }
    }
  }

  // A type's root, or the named type it refers to.
  private static Schema targetOf(LogicalType lt) {
    Schema root = lt.getRootSchema();
    if (root.getType() == Schema.Type.NAMED_TYPE_REF) {
      Schema named = lt.getNamedTypes().get(root.getQualifiedName());
      if (named != null) {
        return named;
      }
    }
    return root;
  }

  // A recorded Protobuf number, or the one the writer gives a member that records none; 0 if
  // neither is known.
  private static int number(Integer recorded, Object member, Map<?, Integer> implied) {
    Integer n = recorded != null ? recorded : implied.get(member);
    return n != null ? n : 0;
  }

  /** A Protobuf field or oneof member of a message, with its number and its type. */
  private static final class Member {

    private final String name;
    private final int number;
    private final Schema type;

    Member(String name, int number, Schema type) {
      this.name = name;
      this.number = number;
      this.type = type;
    }

    String name() {
      return name;
    }

    int number() {
      return number;
    }

    Schema type() {
      return type;
    }

    @Override
    public boolean equals(Object o) {
      if (!(o instanceof Member)) {
        return false;
      }
      Member other = (Member) o;
      return Objects.equals(name, other.name)
          && Objects.equals(number, other.number)
          && Objects.equals(type, other.type);
    }

    @Override
    public int hashCode() {
      return Objects.hash(name, number, type);
    }
  }

  /**
   * A Protobuf message as a version's logical type describes it: the fields of a struct and the
   * members of its unions' oneofs, with the named types of that version to follow them by.
   */
  private static final class Message {

    private final List<Member> members;
    private final Map<String, Schema> namedTypes;
    // The numbers of the fields that hold a oneof wrapped in a message, which the union
    // read of each has, and of that oneof's members: no member's of this message, and no
    // new attribute's once the field is dropped.
    private final Set<Integer> wrappers;

    Message(List<Member> members, Map<String, Schema> namedTypes) {
      this(members, namedTypes, Set.of());
    }

    Message(List<Member> members, Map<String, Schema> namedTypes, Set<Integer> wrappers) {
      this.members = members;
      this.namedTypes = namedTypes;
      this.wrappers = wrappers;
    }

    List<Member> members() {
      return members;
    }

    // Every number the message has used: its members' and its wrappers'.
    Set<Integer> numbers() {
      Set<Integer> numbers = new HashSet<>(wrappers);
      members.forEach(member -> numbers.add(member.number()));
      return numbers;
    }

    Map<String, Schema> namedTypes() {
      return namedTypes;
    }

    @Override
    public boolean equals(Object o) {
      if (!(o instanceof Message)) {
        return false;
      }
      Message other = (Message) o;
      return Objects.equals(members, other.members)
          && Objects.equals(namedTypes, other.namedTypes)
          && Objects.equals(wrappers, other.wrappers);
    }

    @Override
    public int hashCode() {
      return Objects.hash(members, namedTypes, wrappers);
    }


    // A struct's message; null for any other type.
    static Message of(Schema type, Map<String, Schema> namedTypes) {
      if (type == null || type.getType() != Schema.Type.STRUCT) {
        return null;
      }
      Map<Object, Integer> implied = ProtoToLogicalTypeConverter.impliedFieldNumbers(type);
      List<Member> members = new ArrayList<>();
      Set<Integer> wrappers = new HashSet<>();
      for (Field f : type.getFields()) {
        if (f.getSchema().getType() == Schema.Type.UNION && numberIn(f.getParams()) > 0) {
          // A oneof wrapped in a message: its members are the wrapper's, numbered there,
          // and none of this message's to be found by a name or a number. Their numbers
          // are withheld with the field's, so that no new member is taken for one of them.
          wrappers.add(numberIn(f.getParams()));
          for (UnionBranch b : f.getSchema().getBranches()) {
            wrappers.add(number(b.getFieldNumber(), b, implied));
          }
        } else if (f.getSchema().getType() == Schema.Type.UNION) {
          for (UnionBranch b : f.getSchema().getBranches()) {
            members.add(new Member(memberName(b),
                number(b.getFieldNumber(), b, implied), b.getSchema()));
          }
        } else {
          members.add(new Member(f.getName(), number(f.getFieldNumber(), f, implied),
              f.getSchema()));
        }
      }
      return new Message(members, namedTypes, wrappers);
    }

    Member find(String name) {
      return members.stream().filter(m -> m.name().equals(name)).findFirst().orElse(null);
    }

    Member find(int number) {
      return number <= 0 ? null
          : members.stream().filter(m -> m.number() == number).findFirst().orElse(null);
    }

    /**
     * The message a member of this one holds: through the messages the writer wraps arrays
     * in, a struct's, a union's own wrapper, whose oneof is its only content, or the entries
     * of a map or multiset; null for none.
     */
    Message message(Schema type) {
      type = elementOf(type);
      if (type == null) {
        return null;
      }
      switch (type.getType()) {
        case STRUCT:
          return of(type, namedTypes);
        case UNION:
          return of(entry(new Field(VALUE, type, 0)), namedTypes);
        case MAP: {
          // No logical type records the number of a key or value that is no union, once the
          // other's branches record theirs: the writer gives it the lowest one they leave
          // free.
          Message entry = of(entry(new Field("key", type.getKeyType(), 0),
              new Field(VALUE, type.getValueType(), 1)), namedTypes);
          Set<Integer> taken = entry.members().stream().map(Member::number)
              .collect(Collectors.toSet());
          List<Member> members = new ArrayList<>();
          int free = 1;
          for (Member m : entry.members()) {
            if (m.number() > 0) {
              members.add(m);
              continue;
            }
            while (taken.contains(free)) {
              free++;
            }
            taken.add(free);
            members.add(new Member(m.name(), free, m.type()));
          }
          return new Message(members, namedTypes);
        }
        case MULTISET: {
          // No logical type records the count's number: the writer gives it the lowest
          // one the key's members leave free.
          Message key = of(entry(new Field("key", type.getElementType(), 0)), namedTypes);
          Set<Integer> taken = key.members().stream().map(Member::number)
              .collect(Collectors.toSet());
          int count = 1;
          while (taken.contains(count)) {
            count++;
          }
          List<Member> members = new ArrayList<>(key.members());
          members.add(new Member(VALUE, count, Schema.create(Schema.Type.INT)));
          return new Message(members, namedTypes);
        }
        default:
          return null;
      }
    }

    // The enum a member of this one holds, through any arrays; null for none.
    Schema enumOf(Schema type) {
      type = elementOf(type);
      return type != null && type.getType() == Schema.Type.ENUM ? type : null;
    }

    // A type through its arrays and the named types it refers to.
    private Schema elementOf(Schema type) {
      while (type != null && (type.getType() == Schema.Type.ARRAY
          || type.getType() == Schema.Type.NAMED_TYPE_REF)) {
        type = type.getType() == Schema.Type.ARRAY ? type.getElementType()
            : namedTypes.get(type.getQualifiedName());
      }
      return type;
    }

    private static Schema entry(Field... fields) {
      return Schema.createStruct(List.of(fields));
    }
  }

  /**
   * The messages at one place in a type: in the version being edited, and in every version.
   * A field is followed through the messages the writer wraps arrays in, to the message of its
   * row, of its union's oneof, or of its map's or multiset's entries. In other versions it is
   * followed by the number it has in the edited one, so that a renamed attribute leads to its
   * own messages.
   */
  private static final class Messages {

    private final Message current;
    private final List<Message> all;
    private final List<Schema> enums;

    Messages(Message current, List<Message> all, List<Schema> enums) {
      this.current = current;
      this.all = all;
      this.enums = enums;
    }

    Message current() {
      return current;
    }

    List<Message> all() {
      return all;
    }

    List<Schema> enums() {
      return enums;
    }

    @Override
    public boolean equals(Object o) {
      if (!(o instanceof Messages)) {
        return false;
      }
      Messages other = (Messages) o;
      return Objects.equals(current, other.current)
          && Objects.equals(all, other.all)
          && Objects.equals(enums, other.enums);
    }

    @Override
    public int hashCode() {
      return Objects.hash(current, all, enums);
    }


    Messages(Message current, List<Message> all) {
      this(current, all, List.of());
    }

    // For a member the version edited has not: no number of any version is its own.
    static Messages none() {
      return new Messages(null, List.of(), List.of());
    }

    Messages field(String name) {
      return field(current == null ? null : current.find(name), name);
    }

    // By number, for an attribute an earlier action of the statement may have renamed.
    Messages field(int number) {
      return field(current == null ? null : current.find(number), null);
    }

    private Messages field(Member member, String name) {
      List<Message> messages = new ArrayList<>();
      // The edited version's enum first, so that its numbers win.
      List<Schema> enums = new ArrayList<>();
      addEnum(enums, current, member);
      for (Message m : all) {
        Member same = m == null ? null : member != null && member.number() > 0
            ? m.find(member.number()) : name != null ? m.find(name) : null;
        addEnum(enums, m, same);
        messages.add(same == null ? null : m.message(same.type()));
      }
      return new Messages(member == null ? null : current.message(member.type()), messages,
          enums);
    }

    private static void addEnum(List<Schema> enums, Message message, Member member) {
      Schema e = member == null ? null : message.enumOf(member.type());
      if (e != null) {
        enums.add(e);
      }
    }

    // The number a field or branch has in the version being edited, or 0.
    int number(String name) {
      Member m = current == null ? null : current.find(name);
      return m == null ? 0 : m.number();
    }

    // The highest number any version used, so that a new field is numbered above it.
    int maxUsed() {
      int max = 0;
      for (Message m : all) {
        if (m != null) {
          for (int number : m.numbers()) {
            max = Math.max(max, number);
          }
        }
      }
      return max;
    }

    // The numbers for the message's new fields: above every one a version used, and where
    // none is left there, the lowest that none used.
    Counter counter() {
      Set<Integer> taken = new HashSet<>();
      for (Message m : all) {
        if (m != null) {
          taken.addAll(m.numbers());
        }
      }
      return new Counter(maxUsed() + 1, taken);
    }
  }

  // The field a map's entry holds its value in.
  private static final String VALUE = "value";

  // In Protobuf a row or an enum is a message or an enum of the file that declares it,
  // numbered as that file has it. One another type declares and one of the type's own are
  // two, as those of two other types are: an attribute of the one is not given the other,
  // which the registry's check refuses, and which no number of the type's own would read.
  private void refuseAnotherMessage(Schema type, Schema old, String path) {
    if (old == null || !isDeclared(old) || !isDeclared(type)) {
      return;
    }
    String was = elsewhere(old);
    String now = elsewhere(type);
    if (Objects.equals(was, now)) {
      return;
    }
    throw new TypeRefusedException("Attribute " + holder(path) + " cannot be given "
        + (now == null ? "a type of its own" : "the type " + now
          + (was == null ? ", which another type declares" : ""))
        + ": it is of " + (was == null ? "a type of its own"
          : "type " + was + ", which another type declares")
        + ". In Protobuf the two are different messages, each numbered as the type that "
        + "declares it has it, so what is stored of the attribute would not be read. "
        + (actions == null ? "Give it the type it had, or another name"
          : "Drop the attribute and add it again")
        + ", or register the type's new version as a Protobuf schema");
  }

  // A row, an enum, or a name for one: what a Protobuf file declares a type for.
  private static boolean isDeclared(Schema type) {
    return type.getType() == Schema.Type.STRUCT || type.getType() == Schema.Type.ENUM
        || type.getType() == Schema.Type.NAMED_TYPE_REF;
  }

  // The name of the type another type declares that a type is, or null for any other.
  private String elsewhere(Schema type) {
    return type.getType() == Schema.Type.NAMED_TYPE_REF
        && (declaredElsewhere.contains(type.getQualifiedName())
          || externalTypes.contains(type.getQualifiedName())) ? type.getQualifiedName() : null;
  }

  /**
   * A type given anew, with the Protobuf numbers that the fields and oneof branches it shares by
   * name have in the version being edited, at every level; the others are numbered above every
   * number their message has used, so that none reads a dropped field's data. A oneof's branches
   * belong to the message holding it, numbered by {@code next}: the enclosing row's counter, or
   * for a oneof in a wrapper message, null for one of its own.
   */
  private Schema renumbered(Schema type, Schema old, Messages at, Counter next,
      String path) {
    refuseAnotherMessage(type, old, path);
    Schema result;
    switch (type.getType()) {
      case STRUCT: {
        Counter inner = at.counter();
        // A number the statement gave a member the version edited has not stays its own.
        for (Field f : type.getFields()) {
          if (f.getParams().containsKey(MADE_BEFORE)) {
            inner.reserve(numberIn(f.getParams()));
          }
          if (f.getSchema().getType() == Schema.Type.UNION) {
            f.getSchema().getBranches().stream()
                .filter(b -> b.getParams().containsKey(MADE_BEFORE))
                .forEach(b -> inner.reserve(numberIn(b.getParams())));
            Object storedAs = f.getParams().get(STORED_NAME);
            Field had = f.getParams().containsKey(MADE_BEFORE)
                || f.getParams().containsKey(MADE_NOW) || old == null
                || old.getType() != Schema.Type.STRUCT ? null
                : old.getField(storedAs != null ? (String) storedAs : f.getName());
            reserveKept(inner, f.getSchema(), had == null ? null : had.getSchema());
          }
        }
        List<Field> fields = new ArrayList<>();
        for (Field f : type.getFields()) {
          // A field the statement renamed is the one stored under the name it had.
          Map<String, Object> params = new LinkedHashMap<>(f.getParams());
          Object renamedFrom = params.remove(STORED_NAME);
          boolean before = params.remove(MADE_BEFORE) != null;
          boolean made = before | params.remove(MADE_NOW) != null;
          String stored = renamedFrom != null ? (String) renamedFrom : f.getName();
          Field was = made || old == null || old.getType() != Schema.Type.STRUCT ? null
              : old.getField(stored);
          Schema wasType = was != null ? was.getSchema() : null;
          String member = Formats.joined(path, f.getName());
          // A union attribute is a oneof of this row; others are messages of their own.
          Schema s = f.getSchema().getType() == Schema.Type.UNION
              ? renumbered(f.getSchema(), wasType, at, inner, member)
              : renumbered(f.getSchema(), wasType, made ? Messages.none() : at.field(stored),
                null, member);
          if (s.getType() != Schema.Type.UNION && !(before && numberIn(params) > 0)) {
            int n = made ? 0 : at.number(stored);
            refuseOtherNumber("Attribute " + member, params, n);
            params.put(Schema.PROTOBUF_FIELD_NUMBER,
                String.valueOf(n > 0 ? n : inner.take()));
          }
          fields.add(copy(f, f.getName(), s, params));
        }
        result = Schema.createStruct(fields);
        break;
      }
      case UNION: {
        Counter counter = next != null ? next : at.counter();
        if (next == null) {
          type.getBranches().stream().filter(b -> b.getParams().containsKey(MADE_BEFORE))
              .forEach(b -> counter.reserve(numberIn(b.getParams())));
          reserveKept(counter, type, old);
        }
        List<UnionBranch> branches = new ArrayList<>();
        for (UnionBranch b : type.getBranches()) {
          Map<String, Object> params = new LinkedHashMap<>(b.getParams());
          boolean before = params.remove(MADE_BEFORE) != null;
          boolean made = before | params.remove(MADE_NOW) != null;
          // A branch's member may be named <oneof>_<branch>, so it is found by the
          // number its namesake had, or else by its namesake's native name: the reader
          // records numbers only where they are not sequential.
          UnionBranch was = made || old == null || old.getType() != Schema.Type.UNION ? null
              : branch(old, b.getName());
          int n = was == null ? 0 : numberIn(was.getParams()) > 0
              ? numberIn(was.getParams()) : at.number(memberName(was));
          if (!(before && numberIn(params) > 0)) {
            refuseOtherNumber("Branch " + b.getName()
                + (path != null ? " of " + holding(path) : ""), params, n);
            params.put(Schema.PROTOBUF_FIELD_NUMBER,
                String.valueOf(n > 0 ? n : counter.take()));
          }
          branches.add(new UnionBranch(b.getName(),
              renumbered(b.getSchema(), was != null ? was.getSchema() : null,
                made ? Messages.none() : at.field(n), null, Formats.joined(path, b.getName())),
              b.getDoc(), params));
        }
        result = Schema.createUnion(branches);
        break;
      }
      case ARRAY:
        result = Schema.createArray(renumbered(type.getElementType(),
            old != null && old.getType() == Schema.Type.ARRAY ? old.getElementType() : null,
            at, null, partOf(path, AlterAction.ELEMENT)));
        break;
      case MULTISET: {
        // Entries of the element, as the key, and its count.
        boolean wasMultiset = old != null && old.getType() == Schema.Type.MULTISET;
        result = Schema.createMultiset(renumbered(type.getElementType(),
            wasMultiset ? old.getElementType() : null,
            keysAt(at, type.getElementType(), old), null,
            partOf(path, AlterAction.ELEMENT)));
        if (wasMultiset) {
          Message now = entryOf(result);
          refuseMovedEntryField("multiset's count", last(at.current()), last(now));
          if (!isUnion(old.getElementType()) && !isUnion(type.getElementType())) {
            refuseMovedEntryField("multiset's element", first(at.current()), first(now));
          }
        }
        break;
      }
      case MAP: {
        boolean wasMap = old != null && old.getType() == Schema.Type.MAP;
        // A key and a value that are unions are oneofs of the one entry message, numbered
        // by one counter.
        Counter entry = at.counter();
        // A number the statement gave a member of either the version edited has not stays its own.
        for (Schema part : List.of(type.getKeyType(), type.getValueType())) {
          if (isUnion(part)) {
            part.getBranches().stream().filter(b -> b.getParams().containsKey(MADE_BEFORE))
                .forEach(b -> entry.reserve(numberIn(b.getParams())));
          }
        }
        reserveKept(entry, type.getKeyType(), wasMap ? old.getKeyType() : null);
        reserveKept(entry, type.getValueType(), wasMap ? old.getValueType() : null);
        result = Schema.createMap(
            renumbered(type.getKeyType(), wasMap ? old.getKeyType() : null,
              keysAt(at, type.getKeyType(), old),
              isUnion(type.getKeyType()) ? entry : null, partOf(path, AlterAction.KEY)),
            renumbered(type.getValueType(), wasMap ? old.getValueType() : null,
              entryPart(at, type.getValueType(), VALUE),
              isUnion(type.getValueType()) ? entry : null, partOf(path, AlterAction.VALUE)));
        if (wasMap) {
          Message now = entryOf(result);
          if (!isUnion(old.getKeyType()) && !isUnion(type.getKeyType())) {
            refuseMovedEntryField("map's key", first(at.current()), first(now));
          }
          if (!isUnion(old.getValueType()) && !isUnion(type.getValueType())) {
            refuseMovedEntryField("map's value", last(at.current()), last(now));
          }
        }
        break;
      }
      case ENUM: {
        // A value keeps the number it had in any version, the edited one first; a new
        // one is numbered above every number used, so that none reads a dropped value.
        Map<String, Integer> numbers = new LinkedHashMap<>();
        int unused = 0;
        for (Schema e : at.enums()) {
          Map<EnumValue, Integer> implied =
              ProtoToLogicalTypeConverter.impliedEnumNumbers(e);
          for (EnumValue v : e.getEnumValues()) {
            Integer n = v.getEnumNumber() != null ? v.getEnumNumber() : implied.get(v);
            if (n != null) {
              numbers.putIfAbsent(v.getSymbol(), n);
              unused = Math.max(unused, n + 1);
            }
          }
        }
        // A number given is refused where it would read stored values otherwise: one a value
        // had is kept, and one a value had is no other's.
        Map<Integer, String> symbols = new HashMap<>();
        numbers.forEach((symbol, n) -> symbols.putIfAbsent(n, symbol));
        // A number given is no other value's to be given, nor a new value's to take.
        Map<Integer, String> givenTo = new HashMap<>();
        for (EnumValue v : type.getEnumValues()) {
          Object given = v.getParams().get(Schema.PROTOBUF_ENUM_NUMBER);
          if (given != null) {
            String same = givenTo.putIfAbsent(Integer.parseInt(given.toString()),
                v.getSymbol());
            if (same != null) {
              throw new TypeRefusedException("Values " + same + " and " + v.getSymbol()
                  + " cannot both be numbered " + given + ": they would be one value in "
                  + "the data");
            }
          }
        }
        List<EnumValue> values = new ArrayList<>();
        for (EnumValue v : type.getEnumValues()) {
          Map<String, Object> params = new LinkedHashMap<>(v.getParams());
          Integer had = numbers.get(v.getSymbol());
          Object given = params.get(Schema.PROTOBUF_ENUM_NUMBER);
          if (given != null) {
            int n = Integer.parseInt(given.toString());
            String other = symbols.get(n);
            if (had != null && had != n || had == null && other != null) {
              throw new TypeRefusedException("Value " + v.getSymbol() + " cannot be numbered "
                  + n + ": " + (had != null ? "it is numbered " + had
                  : "that is the number of value " + other) + " in the data written so far");
            }
          } else {
            while (had == null && givenTo.containsKey(unused)) {
              unused++;
            }
            params.put(Schema.PROTOBUF_ENUM_NUMBER,
                String.valueOf(had != null ? had : unused++));
          }
          values.add(new EnumValue(v.getSymbol(), v.getDoc(), params));
        }
        // Protobuf takes an enum only with its first value numbered 0.
        if (!values.isEmpty() && enumNumber(values.get(0)) != 0) {
          String zero = values.stream().filter(v -> enumNumber(v) == 0)
              .map(EnumValue::getSymbol).findFirst().orElse(null);
          String was = symbols.get(0);
          throw new TypeRefusedException("A Protobuf enum's first value is the one numbered "
              + "0: " + (zero != null ? "list " + zero + " first"
              : was != null ? was + ", which is numbered 0 in the data written so far, "
                + "cannot be dropped"
              : values.get(0).getSymbol() + " is numbered " + enumNumber(values.get(0))));
        }
        result = Schema.createEnum(values);
        break;
      }
      default:
        return type;
    }
    return copyMetadata(type, result).setParams(type.getParams());
  }

  // The entry message of a map or multiset, numbered as the writer will number it.
  private Message entryOf(Schema mapOrMultiset) {
    return new Message(List.of(), namedTypes).message(mapOrMultiset);
  }

  private static boolean isUnion(Schema type) {
    return type.getType() == Schema.Type.UNION;
  }

  // An entry's key, when it is no union, is its first member; its value or count, its last.
  private static Member first(Message entry) {
    return entry == null || entry.members().isEmpty() ? null : entry.members().get(0);
  }

  private static Member last(Message entry) {
    return entry == null || entry.members().isEmpty() ? null
        : entry.members().get(entry.members().size() - 1);
  }

  // No logical type records the number of an entry's key, value or count that is no union:
  // the writer gives it the lowest one the branches of a union beside it leave free. So a
  // change that frees a lower number would move it, and its stored data would not be read.
  private static void refuseMovedEntryField(String what, Member was, Member now) {
    if (was != null && now != null && was.number() > 0 && now.number() != was.number()) {
      throw new TypeRefusedException("A " + what + " would move from Protobuf field number "
          + was.number() + " to " + now.number() + ", and what is stored under "
          + was.number() + " would not be read: it takes the lowest number the branches of the "
          + "union beside it leave free, so a branch numbered below it cannot be dropped");
    }
  }

  private static int enumNumber(EnumValue value) {
    return Integer.parseInt(value.getParams().get(Schema.PROTOBUF_ENUM_NUMBER).toString());
  }

  // A union part of an entry is a oneof of the entry itself, its members numbered among its own.
  private static Messages entryPart(Messages entry, Schema part, String name) {
    return part.getType() == Schema.Type.UNION ? entry : entry.field(name);
  }

  // The messages of an entry's key: where an array was, those of its elements, which the data
  // holds where the key now is.
  private static Messages keysAt(Messages at, Schema key, Schema old) {
    return old != null && old.getType() == Schema.Type.ARRAY && key.getType() != Schema.Type.UNION
        ? at : entryPart(at, key, "key");
  }

  // The name of a branch's oneof member, which the reader keeps as its native name.
  private static String memberName(UnionBranch b) {
    Object pinned = b.getParams().get(Schema.PROTOBUF_FIELD_NAME);
    if (pinned != null) {
      return pinned.toString();
    }
    List<String> nativeNames = b.getNativeNames();
    return nativeNames != null && !nativeNames.isEmpty() ? nativeNames.get(0) : b.getName();
  }

  private static UnionBranch branch(Schema union, String name) {
    for (UnionBranch b : union.getBranches()) {
      if (b.getName().equals(name)) {
        return b;
      }
    }
    return null;
  }

  /**
   * A type given anew, in Avro, with the defaults Avro reads earlier data by. A nullable field
   * it adds to a struct that was already there gets a null default, as an added attribute
   * does. A field it keeps without giving it a default keeps the one it had, read under its
   * new type, as an attribute whose type changes does. Fields match by name, union branches
   * by branch name.
   */
  private static Schema withDefaults(Schema old, Schema type, String path) {
    if (old == null || old.getType() != type.getType()) {
      return type;
    }
    Schema result;
    switch (type.getType()) {
      case STRUCT: {
        List<Field> fields = new ArrayList<>();
        for (Field field : type.getFields()) {
          // A field renamed is the one of the name it had.
          Object from = field.getParams().get(RENAMED_FROM);
          Field f = field;
          if (from != null) {
            Map<String, Object> params = new LinkedHashMap<>(field.getParams());
            params.remove(RENAMED_FROM);
            f = copy(field, field.getName(), field.getSchema(), params);
          }
          Field was = old.getField(from != null ? (String) from : f.getName());
          if (was != null) {
            String member = Formats.joined(path, f.getName());
            fields.add(defaulted(f, was,
                withDefaults(was.getSchema(), f.getSchema(), member), member));
          } else if (!f.hasDefaultValue() && f.getSchema().isNullable()) {
            fields.add(new Field(f.getName(), f.getSchema(), f.getPosition(), null,
                true, f.getDoc(), f.getTags(), f.getParams(), f.getRules()));
          } else {
            fields.add(f);
          }
        }
        result = Schema.createStruct(fields);
        break;
      }
      case UNION: {
        List<UnionBranch> branches = new ArrayList<>();
        for (UnionBranch b : type.getBranches()) {
          UnionBranch was = branch(old, b.getName());
          branches.add(was == null ? b : new UnionBranch(b.getName(),
              withDefaults(was.getSchema(), b.getSchema(),
                path == null ? null : Formats.joined(path, b.getName())), b.getDoc(),
              b.getParams()));
        }
        result = Schema.createUnion(branches);
        break;
      }
      case ARRAY:
        result = Schema.createArray(
            withDefaults(old.getElementType(), type.getElementType(), path));
        break;
      case MULTISET:
        result = Schema.createMultiset(
            withDefaults(old.getElementType(), type.getElementType(), path));
        break;
      case MAP:
        result = Schema.createMap(withDefaults(old.getKeyType(), type.getKeyType(), path),
            withDefaults(old.getValueType(), type.getValueType(), path));
        break;
      default:
        return type;
    }
    return copyMetadata(type, result).setParams(type.getParams());
  }

  private static Schema numberBranches(Schema union, Map<Object, Integer> implied) {
    List<UnionBranch> branches = new ArrayList<>();
    for (UnionBranch b : union.getBranches()) {
      Map<String, Object> params = new LinkedHashMap<>(b.getParams());
      int n = number(b.getFieldNumber(), b, implied);
      if (n > 0) {
        params.put(Schema.PROTOBUF_FIELD_NUMBER, String.valueOf(n));
      }
      branches.add(new UnionBranch(b.getName(), b.getSchema(), b.getDoc(), params));
    }
    return copyMetadata(union, Schema.createUnion(branches)).setParams(union.getParams());
  }

  /**
   * Numbers the branches of a union added as a oneof, as {@code next} counts.
   */
  private static Schema numberBranches(Schema type, Counter next) {
    if (type.getType() != Schema.Type.UNION) {
      return type;
    }
    List<UnionBranch> branches = new ArrayList<>();
    for (UnionBranch b : type.getBranches()) {
      Map<String, Object> params = new LinkedHashMap<>(b.getParams());
      params.put(Schema.PROTOBUF_FIELD_NUMBER, String.valueOf(next.take()));
      branches.add(new UnionBranch(b.getName(), b.getSchema(), b.getDoc(), params));
    }
    return copyMetadata(type, Schema.createUnion(branches)).setParams(type.getParams());
  }

  // The number a new attribute says, where no field has it and none of a version had; the
  // next free one where it says none, as for a union, whose members are numbered.
  private int numberGiven(Field field, List<Field> fields, Counter numbers) {
    int given = numberIn(field.getParams());
    if (given <= 0 || field.getSchema().getType() == Schema.Type.UNION) {
      return numbers.take();
    }
    String has = null;
    for (Field f : fields) {
      // A union is no field: its members are.
      if (f.getSchema().getType() != Schema.Type.UNION && numberIn(f.getParams()) == given) {
        has = "attribute " + Formats.segment(f.getName()) + " has it";
      }
      if (f.getSchema().getType() == Schema.Type.UNION) {
        for (UnionBranch b : f.getSchema().getBranches()) {
          if (numberIn(b.getParams()) == given) {
            has = "branch " + b.getName() + " of attribute " + Formats.segment(f.getName())
                + " has it";
          }
        }
      }
    }
    if (has == null && (usedNumbers.contains(given) || unreserved(given) != given)) {
      has = usedNumbers.contains(given) ? "an attribute of an earlier version had it"
          : "Protobuf keeps it for itself";
    }
    if (has != null) {
      throw new TypeRefusedException("Attribute " + Formats.segment(field.getName())
          + " cannot have the "
          + "Protobuf field number " + given + ": " + has + "; give it another, or none");
    }
    return given;
  }

  // A member of a type given anew keeps the number it has, and one new to it takes the
  // next its message has free: another number said for it is refused, not left out.
  private static void refuseOtherNumber(String member, Map<String, Object> params,
      int has) {
    if (!params.containsKey(Schema.PROTOBUF_FIELD_NUMBER) || numberIn(params) == has) {
      return;
    }
    throw new TypeRefusedException(member
        + " cannot be given the Protobuf field number " + numberIn(params) + ": "
        + (has > 0 ? "it has " + has : "a member new to a type given anew takes the next "
          + "number its message has free") + "; give it none");
  }

  // A new union's members are numbered as the type's new fields are: a number said for
  // one is refused, not left out. One said for the union itself is refused with every
  // attribute's, at any depth.
  private static void refuseUnionNumbers(Field field, String path) {
    if (field.getSchema().getType() != Schema.Type.UNION) {
      return;
    }
    for (UnionBranch b : field.getSchema().getBranches()) {
      if (b.getParams().containsKey(Schema.PROTOBUF_FIELD_NUMBER)) {
        throw new TypeRefusedException("Branch " + b.getName() + " of attribute " + path
            + " cannot be given a Protobuf field number: the members of "
            + "a new UNION are numbered as the type's new fields are; give it none");
      }
    }
  }

  // The attribute a path names, or that holds the collection part it ends in: a part is the
  // word unquoted, a member so named is quoted.
  private static String holder(String path) {
    String at = path;
    while (at.endsWith("." + AlterAction.ELEMENT) || at.endsWith("." + AlterAction.KEY)
        || at.endsWith("." + AlterAction.VALUE)) {
      at = at.substring(0, at.lastIndexOf('.'));
    }
    return at;
  }

  // What a path names, as a member's holder: an attribute, or the elements, keys or values of
  // a collection the path ends in, "the elements of attribute lu".
  private static String holding(String path) {
    for (String[] part : new String[][] {{AlterAction.ELEMENT, "elements"},
        {AlterAction.KEY, "keys"}, {AlterAction.VALUE, "values"}}) {
      if (path.endsWith("." + part[0])) {
        return "the " + part[1] + " of " + holding(path.substring(0, path.lastIndexOf('.')));
      }
    }
    return "attribute " + path;
  }

  // A collection's part as a path names it, below the attribute of a path; null for none.
  private static String partOf(String path, String part) {
    return path == null ? null : path + "." + part;
  }

  // A collection's part as a path names it, of the type's own where path is null.
  private static String partWithin(String path, String part) {
    return path == null ? part : path + "." + part;
  }

  // The numbers a union's branches keep from the type it is numbered as, which may be one this
  // statement gave: no new member takes them.
  private static void reserveKept(Counter counter, Schema union, Schema old) {
    if (old == null || !isUnion(union) || !isUnion(old)) {
      return;
    }
    for (UnionBranch b : union.getBranches()) {
      UnionBranch was = b.getParams().containsKey(MADE_BEFORE)
          || b.getParams().containsKey(MADE_NOW) ? null : branch(old, b.getName());
      if (was != null) {
        counter.reserve(numberIn(was.getParams()));
      }
    }
  }

  // The numbers for the type's new fields, with every one a field or a branch has, and
  // every one a version had.
  private Counter counter(List<Field> fields) {
    Set<Integer> taken = new HashSet<>(usedNumbers);
    for (Field f : fields) {
      taken.add(numberIn(f.getParams()));
      if (f.getSchema().getType() == Schema.Type.UNION) {
        f.getSchema().getBranches().forEach(b -> taken.add(numberIn(b.getParams())));
      }
    }
    int max = 0;
    for (int number : taken) {
      max = Math.max(max, number);
    }
    return new Counter(max + 1, taken);
  }

  // The numbers of a message's new fields: above every one used, so that a new field never
  // takes the data of a dropped one, and where none is left there, the lowest never used.
  private static final class Counter {
    private final Set<Integer> taken;
    private int next;
    private boolean below;

    Counter(int next, Set<Integer> taken) {
      this.next = next;
      this.taken = taken;
    }

    // A number a member keeps, which no new one takes.
    void reserve(int number) {
      if (number > 0) {
        taken.add(number);
      }
    }

    int take() {
      int number = unreserved(next);
      while (!below && taken.contains(number)) {
        number = unreserved(number + 1);
      }
      if (below || number > MAX_NUMBER) {
        number = below ? number : 1;
        below = true;
        while (taken.contains(number)) {
          number = unreserved(number + 1);
        }
      }
      next = number + 1;
      return number;
    }
  }

  // The number given, or the first after those Protobuf keeps for itself.
  private static int unreserved(int number) {
    return number >= RESERVED_FIRST && number <= RESERVED_LAST ? RESERVED_LAST + 1 : number;
  }

  private static int numberIn(Map<String, Object> params) {
    Object n = params.get(Schema.PROTOBUF_FIELD_NUMBER);
    return n == null ? 0 : Integer.parseInt(n.toString());
  }

  // An avro. or protobuf. property, such as a field number, an alias or a pinned type name,
  // is how the format reads existing data, which this package keeps. One as it is may be given.
  // name: the attribute's; null for the type's own.
  private void refuseNativeParams(Map<String, String> with, Map<String, Object> params,
      String kind, String name) {
    for (Map.Entry<String, String> e : with.entrySet()) {
      refuseInternal(e.getKey());
      Object was = params.get(e.getKey());
      if (Schema.isFormatNativeParam(e.getKey())
          && (was == null || !sameValue(e.getKey(), was.toString(), e.getValue(), name))) {
        throw new TypeRefusedException("Property " + e.getKey() + " of " + kind + " "
            + (name != null ? Formats.segment(name) : subject) + " cannot be set: it is how the "
            + format + " format reads the " + kind + "'s existing data");
      }
    }
  }

  // Whether a property says what it has: an Avro alias list the same names in any order, the
  // attribute's own name, which a rename may leave among them, not counted.
  private static boolean sameValue(String key, String was, String now, String own) {
    if (!key.equals(Schema.AVRO_ALIASES)) {
      return was.equals(now);
    }
    Set<String> had = new HashSet<>(Arrays.asList(was.split(",")));
    Set<String> given = new HashSet<>(Arrays.asList(now.split(",")));
    had.remove(own);
    given.remove(own);
    return had.equals(given);
  }

  // A property of the package's own, marking what a statement does while it is made, by its
  // first character: no statement says one, nor is one read from a stored version.
  private static boolean isInternal(String key) {
    return key.startsWith("\u0001");
  }

  private static void refuseInternal(String key) {
    if (key.isEmpty()) {
      throw new TypeRefusedException("A property cannot have an empty key");
    }
    if (isInternal(key)) {
      throw new TypeRefusedException("Property " + key.replace("\u0001", "\\u0001")
          + " cannot be set: it is no format's, and kept for the statement's own use");
    }
  }

  /**
   * Refuses a type a statement says that has a property of this package's own at any depth (a
   * key starting with U+0001, which marks what a statement does while it is made), or an Avro
   * alias that is empty or holds a space. Clients that parse a type text themselves, as for a
   * topic's columns, call it before registering the type.
   */
  public static void refuseInternalParams(Schema type) {
    refuseInternalParams(type, null);
  }

  // path: the attribute the type is of, by its path; null for the type's own.
  private static void refuseInternalParams(Schema type, String path) {
    type.getParams().keySet().forEach(TypeAlter::refuseInternal);
    switch (type.getType()) {
      case STRUCT:
        for (Field f : type.getFields()) {
          refuseInternalParams(f, Formats.joined(path, f.getName()));
        }
        break;
      case UNION:
        for (UnionBranch b : type.getBranches()) {
          b.getParams().keySet().forEach(TypeAlter::refuseInternal);
          refuseInternalParams(b.getSchema(), Formats.joined(path, b.getName()));
        }
        break;
      case ARRAY:
      case MULTISET:
        refuseInternalParams(type.getElementType(), partOf(path, AlterAction.ELEMENT));
        break;
      case MAP:
        refuseInternalParams(type.getKeyType(), partOf(path, AlterAction.KEY));
        refuseInternalParams(type.getValueType(), partOf(path, AlterAction.VALUE));
        break;
      case ENUM:
        type.getEnumValues().forEach(v -> v.getParams().keySet()
            .forEach(TypeAlter::refuseInternal));
        break;
      default:
        break;
    }
  }

  // An attribute a statement says, by its path, and its type.
  private static void refuseInternalParams(Field f, String path) {
    f.getParams().keySet().forEach(TypeAlter::refuseInternal);
    Object aliases = f.getParams().get(Schema.AVRO_ALIASES);
    if (aliases != null && Arrays.stream(aliases.toString().split(",", -1))
        .anyMatch(a -> a.isEmpty() || a.chars().anyMatch(Character::isWhitespace))) {
      throw new TypeRefusedException("Property " + Schema.AVRO_ALIASES + " of attribute "
          + path + " cannot be '" + aliases + "': its aliases are names, separated by commas "
          + "with no space");
    }
    refuseInternalParams(f.getSchema(), path);
  }

  // A type read from a stored version without any property of the package's own on its
  // attributes and members, where one would be read.
  private static Schema withoutInternalParams(Schema type) {
    final Schema made;
    switch (type.getType()) {
      case STRUCT: {
        List<Field> fields = new ArrayList<>();
        for (Field f : type.getFields()) {
          fields.add(copy(f, f.getName(), withoutInternalParams(f.getSchema()),
              withoutInternal(f.getParams())));
        }
        made = Schema.createStruct(fields);
        break;
      }
      case UNION: {
        List<UnionBranch> branches = new ArrayList<>();
        for (UnionBranch b : type.getBranches()) {
          branches.add(new UnionBranch(b.getName(), withoutInternalParams(b.getSchema()),
              b.getDoc(), withoutInternal(b.getParams())));
        }
        made = Schema.createUnion(branches);
        break;
      }
      case ARRAY:
        made = Schema.createArray(withoutInternalParams(type.getElementType()));
        break;
      case MULTISET:
        made = Schema.createMultiset(withoutInternalParams(type.getElementType()));
        break;
      case MAP:
        made = Schema.createMap(withoutInternalParams(type.getKeyType()),
            withoutInternalParams(type.getValueType()));
        break;
      default:
        return type;
    }
    // Read only on attributes and members, where it is stripped; the type itself as it was.
    return made.equals(type) ? type : copyMetadata(type, made).setParams(type.getParams());
  }

  private static Map<String, Object> withoutInternal(Map<String, Object> params) {
    if (params.keySet().stream().noneMatch(TypeAlter::isInternal)) {
      return params;
    }
    Map<String, Object> kept = new LinkedHashMap<>(params);
    kept.keySet().removeIf(TypeAlter::isInternal);
    return kept;
  }

  // The index an attribute takes among the others at a position.
  private int place(List<Field> others, AlterAction.Position position) {
    if (position.after() == null) {
      return 0;
    }
    int i = named(others, position.after());
    if (i < 0) {
      throw new TypeRefusedException("Type " + subject + " has no attribute "
          + Formats.segment(position.after()));
    }
    return i + 1;
  }

  // The attribute a statement names; a column is named as the database names it, in any case.
  private int named(List<Field> fields, String name) {
    int i = find(fields, name);
    for (int j = 0; i < 0 && columns && j < fields.size(); j++) {
      if (fields.get(j).getName().equalsIgnoreCase(name)) {
        i = j;
      }
    }
    return i;
  }

  private static int find(List<Field> fields, String name) {
    for (int i = 0; i < fields.size(); i++) {
      if (fields.get(i).getName().equals(name)) {
        return i;
      }
    }
    return -1;
  }

  // A field of a struct given anew, of the type given, with the default the field it
  // continues had, read as Avro reads it under the new type, unless it is given one of its own.
  private static Field defaulted(Field f, Field was, Schema type, String path) {
    if (f.hasDefaultValue() || !was.hasDefaultValue()) {
      return copy(f, f.getName(), type, f.getParams());
    }
    if (was.getDefaultValue() == null) {
      // A null default does not apply once the field is NOT NULL.
      return type.isNullable() ? new Field(f.getName(), type, f.getPosition(), null, true,
          was.hasDerivedDefault(), f.getDoc(), f.getTags(), f.getParams(), f.getRules())
          : copy(f, f.getName(), type, f.getParams());
    }
    return new Field(f.getName(), type, f.getPosition(),
        AvroDefaults.converted(path, was.getSchema(), type, was.getDefaultValue()),
        true, was.hasDerivedDefault(), f.getDoc(), f.getTags(), f.getParams(), f.getRules());
  }

  // A union with the given params added to its branches, by branch name.
  private static Schema withBranchParams(Schema type, Map<String, Map<String, Object>> params) {
    if (type.getType() != Schema.Type.UNION || params.isEmpty()) {
      return type;
    }
    List<UnionBranch> branches = new ArrayList<>();
    for (UnionBranch b : type.getBranches()) {
      Map<String, Object> merged = new LinkedHashMap<>(b.getParams());
      merged.putAll(params.getOrDefault(b.getName(), Map.of()));
      branches.add(new UnionBranch(b.getName(), b.getSchema(), b.getDoc(), merged));
    }
    return copyMetadata(type, Schema.createUnion(branches));
  }

  // A replacing type keeps, at every level below it, the native names pinned on the members it
  // keeps, one of the name and the kind it was, whatever name the replacement pins on it: the
  // type is the one it was, which another name would not be.
  // path: the attribute the type is of, by its path; null for the type's own.
  private Schema withNestedNames(Schema type, Schema old, String path) {
    if (old == null || type.getType() != old.getType()) {
      return type;
    }
    Schema result;
    switch (type.getType()) {
      case STRUCT: {
        List<Field> fields = new ArrayList<>();
        for (Field f : type.getFields()) {
          Field was = old.getField(f.getName());
          String at = Formats.joined(path, f.getName());
          final Field kept = was == null || !keepsNames(was.getSchema(), f.getSchema()) ? f
              : copy(f, f.getName(), withNestedNames(f.getSchema(), was.getSchema(), at),
                  withTypeNames(f.getParams(), was.getParams()));
          // Its aliases are how Avro reads its data, which another list would not: as a
          // property of an attribute of the type's own, they are not changed, only said again.
          // Its own name among them goes once the statement is made.
          Set<String> had = new HashSet<>(was == null ? List.of() : was.getAliases());
          had.remove(f.getName());
          Set<String> given = new HashSet<>(f.getAliases());
          given.remove(f.getName());
          if (format == SchemaType.AVRO && was != null && !given.isEmpty() && !given.equals(had)) {
            throw new TypeRefusedException("Property " + Schema.AVRO_ALIASES + " of attribute "
                + at + " cannot be set: it is how the AVRO format reads the attribute's "
                + "existing data");
          }
          // So it keeps them as it had them, said again or not.
          fields.add(was == null || was.getAliases().isEmpty() ? kept
              : copy(kept, kept.getName(), kept.getSchema(),
                  withAliasesOf(kept.getParams(), was.getParams())));
        }
        result = Schema.createStruct(fields);
        break;
      }
      case UNION: {
        List<UnionBranch> branches = new ArrayList<>();
        for (UnionBranch b : type.getBranches()) {
          UnionBranch was = branch(old, b.getName());
          // A member is the field it was whatever its type becomes: its field name stays.
          branches.add(was == null ? b : !keepsNames(was.getSchema(), b.getSchema(), true)
              ? new UnionBranch(b.getName(), b.getSchema(), b.getDoc(),
                  withFieldName(b.getParams(), was.getParams()))
              : new UnionBranch(b.getName(), withNestedNames(b.getSchema(), was.getSchema(),
                  Formats.joined(path, b.getName())),
                  b.getDoc(), withTypeNames(b.getParams(), was.getParams())));
        }
        result = Schema.createUnion(branches);
        break;
      }
      case ARRAY:
        result = Schema.createArray(
            withNestedNames(type.getElementType(), old.getElementType(),
              partWithin(path, AlterAction.ELEMENT)));
        break;
      case MULTISET:
        result = Schema.createMultiset(
            withNestedNames(type.getElementType(), old.getElementType(),
              partWithin(path, AlterAction.ELEMENT)));
        break;
      case MAP:
        result = Schema.createMap(
            withNestedNames(type.getKeyType(), old.getKeyType(), partWithin(path, AlterAction.KEY)),
            withNestedNames(type.getValueType(), old.getValueType(),
              partWithin(path, AlterAction.VALUE)));
        break;
      default:
        return type;
    }
    return copyMetadata(type, result).setParams(type.getParams());
  }

  private static Map<String, Object> withAliasesOf(Map<String, Object> params,
      Map<String, Object> was) {
    Map<String, Object> out = new LinkedHashMap<>(params);
    out.put(Schema.AVRO_ALIASES, was.get(Schema.AVRO_ALIASES));
    return out;
  }

  private static Map<String, Object> withFieldName(Map<String, Object> params,
      Map<String, Object> was) {
    Object name = was.get(Schema.PROTOBUF_FIELD_NAME);
    if (name == null || name.equals(params.get(Schema.PROTOBUF_FIELD_NAME))) {
      return params;
    }
    Map<String, Object> out = new LinkedHashMap<>(params);
    out.put(Schema.PROTOBUF_FIELD_NAME, name);
    return out;
  }

  // Params with the native names another member had, in place of any they give.
  private static Map<String, Object> withTypeNames(Map<String, Object> params,
      Map<String, Object> was) {
    Map<String, Object> out = null;
    for (Map.Entry<String, Object> name : was.entrySet()) {
      if (Schema.isTypeNameParam(name.getKey())
          && !name.getValue().equals(params.get(name.getKey()))) {
        out = out != null ? out : new LinkedHashMap<>(params);
        out.put(name.getKey(), name.getValue());
      }
    }
    return out != null ? out : params;
  }

  // The same type, down through collections; a struct's or union's members may differ, and so
  // may a leaf no format names, as a widened number.
  private static boolean sameKind(Schema a, Schema b) {
    if (a.getType() != b.getType()) {
      return isUnnamedLeaf(a) && isUnnamedLeaf(b);
    }
    switch (a.getType()) {
      case ARRAY:
      case MULTISET:
        return sameKind(a.getElementType(), b.getElementType());
      case MAP:
        return sameKind(a.getKeyType(), b.getKeyType())
            && sameKind(a.getValueType(), b.getValueType());
      default:
        return true;
    }
  }

  // Whether a member keeps the native names pinned on it: its type is of the same kind, and
  // in Protobuf the writer generates the same sort of type for it. There a collection that
  // may be null is wrapped, one that may not is its entries or elements, and a nullable
  // element is wrapped; in Avro it is the same type with a null beside it.
  private boolean keepsNames(Schema a, Schema b) {
    return keepsNames(a, b, false);
  }

  // asBranch: a union's member may be null whatever is said of it, and is wrapped so.
  private boolean keepsNames(Schema a, Schema b, boolean asBranch) {
    if (!sameKind(a, b)) {
      return false;
    }
    if (format != SchemaType.PROTOBUF) {
      return true;
    }
    boolean wrapped = asBranch || a.isNullable() == b.isNullable();
    switch (a.getType()) {
      case ARRAY:
        return wrapped && a.getElementType().isNullable() == b.getElementType().isNullable();
      case MAP:
      case MULTISET:
        return wrapped;
      default:
        return true;
    }
  }

  // A type that is no collection, struct or union, and has no native name: an enum has one,
  // and so has a fixed-length binary, an Avro fixed.
  private static boolean isUnnamedLeaf(Schema schema) {
    switch (schema.getType()) {
      case STRUCT:
      case ENUM:
      case UNION:
      case MAP:
      case ARRAY:
      case MULTISET:
      case BINARY:
      case NAMED_TYPE_REF:
        return false;
      default:
        return true;
    }
  }

  private static Field copy(Field f, String name, Schema schema, Map<String, Object> params) {
    return new Field(name, schema, f.getPosition(), f.getDefaultValue(), f.hasDefaultValue(),
        f.hasDerivedDefault(), f.getDoc(), f.getTags(), params, f.getRules());
  }

  private static Schema copyMetadata(Schema from, Schema to) {
    to.setNullable(from.isNullable());
    to.setDoc(from.getDoc());
    to.setTags(from.getTags());
    to.setRules(from.getRules());
    return to;
  }
}
