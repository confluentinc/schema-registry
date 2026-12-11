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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.Descriptors.Descriptor;
import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.rest.entities.ProvenanceField;
import io.confluent.kafka.schemaregistry.client.rest.entities.ProvenanceVersion;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaReference;
import io.confluent.kafka.schemaregistry.protobuf.ProtobufSchema;
import io.confluent.kafka.schemaregistry.type.logical.LogicalTypeToDdlConverter;
import io.confluent.kafka.schemaregistry.type.logical.Schema;
import io.confluent.kafka.schemaregistry.type.logical.SchemaType;
import io.confluent.kafka.schemaregistry.type.logical.statements.AlterAction.AddAttribute;
import io.confluent.kafka.schemaregistry.type.logical.statements.AlterAction.AlterAttributeType;
import io.confluent.kafka.schemaregistry.type.logical.statements.AlterAction.DropAttribute;
import io.confluent.kafka.schemaregistry.type.logical.statements.AlterAction.MoveAttribute;
import io.confluent.kafka.schemaregistry.type.logical.statements.AlterAction.Position;
import io.confluent.kafka.schemaregistry.type.logical.statements.AlterAction.RenameAttribute;
import io.confluent.kafka.schemaregistry.type.logical.statements.TypeScripts.BodyKind;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** An action that names an attribute within another: of a ROW, an element, a key or a value. */
class TypeAlterNestedPathTest {

  private static final String BODY = "(id INT NOT NULL, r ROW(a INT, b INT), "
      + "l ARRAY<ROW(x INT, y INT)>, m MAP<STRING, ROW(p INT, q INT)>, "
      + "d ROW(s ROW(v INT, w INT), t INT))";
  private static final List<String> R = List.of("r");
  private static final List<String> L = List.of("l", AlterAction.ELEMENT);
  private static final List<String> M = List.of("m", AlterAction.VALUE);

  private final TestRegistry registry = new TestRegistry();

  private void create(String subject, SchemaType format, String body) {
    registry.create(subject, format, BodyKind.STRUCT, body);
  }

  private int version(String subject) {
    return registry.latest(subject).getVersion();
  }

  // The type at a path of the latest version: an attribute's, an element's, a key's, a value's.
  private Schema at(String subject, String... path) {
    Schema type = registry.logicalType(subject, registry.latest(subject)).getRootSchema();
    for (String part : path) {
      switch (type.getType()) {
        case ARRAY:
        case MULTISET:
          type = type.getElementType();
          break;
        case MAP:
          type = part.equals(AlterAction.KEY) ? type.getKeyType() : type.getValueType();
          break;
        default:
          type = type.getField(part).getSchema();
      }
    }
    return type;
  }

  private List<String> names(String subject, String... path) {
    return at(subject, path).getFields().stream().map(Schema.Field::getName)
        .collect(Collectors.toList());
  }

  // The provenance id of what is at a path of the latest version.
  private int pid(String subject, String... path) throws Exception {
    return pid(subject, false, path);
  }

  // Or of the first, by the path the latest has it at: a JSON reference is read as written.
  private int pid(String subject, boolean first, String... path) throws Exception {
    Schema type = registry.logicalType(subject, registry.latest(subject)).getRootSchema();
    List<Integer> steps = new ArrayList<>();
    for (String part : path) {
      switch (type.getType()) {
        case ARRAY:
        case MULTISET:
          steps.add(0);
          type = type.getElementType();
          break;
        case MAP:
          steps.add(part.equals(AlterAction.KEY) ? 0 : 1);
          type = part.equals(AlterAction.KEY) ? type.getKeyType() : type.getValueType();
          break;
        case UNION: {
          int b = type.getBranches().stream().map(Schema.UnionBranch::getName)
              .collect(Collectors.toList()).indexOf(part);
          steps.add(b);
          type = type.getBranches().get(b).getSchema();
          break;
        }
        default:
          steps.add(type.getFields().indexOf(type.getField(part)));
          type = type.getField(part).getSchema();
      }
    }
    List<ProvenanceVersion> versions = registry.client
        .getProvenanceByVersion(subject, "1", "latest", true).getVersions();
    for (ProvenanceField f : versions.get(first ? 0 : versions.size() - 1).getFields()) {
      if (f.getPath().equals(steps)) {
        return f.getPid();
      }
    }
    throw new AssertionError("No provenance id at " + String.join(".", path));
  }

  // The fields of the first message of a name the type declares, with their numbers.
  private String numbers(String subject, String message) {
    return nested(((ProtobufSchema) registry.schema(subject)).toDescriptor(), message)
        .getFields().stream().map(f -> f.getName() + "=" + f.getNumber())
        .collect(Collectors.joining(" "));
  }

  private static Descriptor nested(Descriptor message, String name) {
    for (Descriptor inner : message.getNestedTypes()) {
      Descriptor found = inner.getName().equals(name) ? inner : nested(inner, name);
      if (found != null) {
        return found;
      }
    }
    return null;
  }

  @ParameterizedTest
  @EnumSource(SchemaType.class)
  void anAttributeOfARowIsAddedMovedRetypedAndDropped(SchemaType format) throws Exception {
    create("np", format, BODY);
    int a = pid("np", "r", "a");
    int b = pid("np", "r", "b");

    registry.alter("np", new AddAttribute(R, "c", "INT", Position.after("a")));
    assertThat(names("np", "r")).containsExactly("a", "c", "b");
    assertThat(version("np")).isEqualTo(2);

    registry.alter("np", new MoveAttribute(R, "b", Position.first()));
    assertThat(names("np", "r")).containsExactly("b", "a", "c");

    registry.alter("np", new AlterAttributeType(R, "a", "BIGINT"));
    assertThat(at("np", "r", "a").getType()).isEqualTo(Schema.Type.BIGINT);
    assertThat(version("np")).isEqualTo(4);
    // Each is the attribute it was.
    assertThat(pid("np", "r", "a")).isEqualTo(a);
    assertThat(pid("np", "r", "b")).isEqualTo(b);

    registry.alter("np", new DropAttribute(R, "b", false));
    assertThat(names("np", "r")).containsExactly("a", "c");
    // One of the name added after is another attribute, and in Protobuf of another number.
    registry.alter("np", new AddAttribute(R, "b", "INT", null));
    assertThat(names("np", "r")).containsExactly("a", "c", "b");
    assertThat(pid("np", "r", "b")).isNotEqualTo(b);
    assertThat(pid("np", "r", "a")).isEqualTo(a);
    if (format == SchemaType.PROTOBUF) {
      assertThat(numbers("np", "RRow")).isEqualTo("a=1 c=3 b=4");
    }
    // The attributes beside it are as they were.
    assertThat(names("np")).containsExactly("id", "r", "l", "m", "d");
  }

  @ParameterizedTest
  @EnumSource(SchemaType.class)
  void anAttributeOfAnElementAValueAndARowInARowIsAltered(SchemaType format) throws Exception {
    create("nc", format, BODY);
    int x = pid("nc", "l", AlterAction.ELEMENT, "x");
    int p = pid("nc", "m", AlterAction.VALUE, "p");
    int w = pid("nc", "d", "s", "w");

    registry.alter("nc", new AddAttribute(L, "z", "INT", Position.first()),
        new AlterAttributeType(L, "x", "BIGINT"));
    assertThat(names("nc", "l", AlterAction.ELEMENT)).containsExactly("z", "x", "y");
    assertThat(at("nc", "l", AlterAction.ELEMENT, "x").getType()).isEqualTo(Schema.Type.BIGINT);
    assertThat(pid("nc", "l", AlterAction.ELEMENT, "x")).isEqualTo(x);
    // A statement's actions are one version.
    assertThat(version("nc")).isEqualTo(2);

    registry.alter("nc", new DropAttribute(M, "q", false),
        new AlterAttributeType(M, "p", "BIGINT"));
    assertThat(names("nc", "m", AlterAction.VALUE)).containsExactly("p");
    assertThat(pid("nc", "m", AlterAction.VALUE, "p")).isEqualTo(p);

    registry.alter("nc", new MoveAttribute(List.of("d", "s"), "w", Position.first()),
        new AddAttribute(List.of("d"), "u", "STRING", Position.after("s")),
        new AddAttribute("top", "INT"));
    assertThat(names("nc", "d", "s")).containsExactly("w", "v");
    assertThat(names("nc", "d")).containsExactly("s", "u", "t");
    assertThat(names("nc")).containsExactly("id", "r", "l", "m", "d", "top");
    assertThat(pid("nc", "d", "s", "w")).isEqualTo(w);
    assertThat(version("nc")).isEqualTo(4);
  }

  @ParameterizedTest
  @EnumSource(SchemaType.class)
  void anActionThatLeavesTheTypeAsItIsMakesNoVersion(SchemaType format) {
    create("nn", format, BODY);
    registry.alter("nn", new MoveAttribute(R, "a", Position.first()));
    registry.alter("nn", new MoveAttribute(R, "b", Position.after("a")));
    registry.alter("nn", new AlterAttributeType(R, "a", "INT"));
    registry.alter("nn", new DropAttribute(R, "none", true));
    registry.alter("nn", new AlterAttributeType(L, "x", "INT"));
    assertThat(version("nn")).isEqualTo(1);
  }

  @ParameterizedTest
  @EnumSource(SchemaType.class)
  void aPathThatLeadsToNoRowIsRefused(SchemaType format) {
    create("other", format, "(o INT)");
    create("nr", format, BODY.replace("d ROW", "ref other, d ROW"));
    assertThatThrownBy(() -> registry.alter("nr",
        new AddAttribute(List.of("none"), "c", "INT", null)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Type nr has no attribute none");
    assertThatThrownBy(() -> registry.alter("nr", new DropAttribute(R, "none", false)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Type nr has no attribute r.none");
    assertThatThrownBy(() -> registry.alter("nr",
        new AddAttribute(List.of("d", "none"), "c", "INT", null)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Type nr has no attribute d.none");
    assertThatThrownBy(() -> registry.alter("nr",
        new AddAttribute(List.of("id"), "c", "INT", null)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Attribute id of type nr is not a ROW, so it has no attributes");
    assertThatThrownBy(() -> registry.alter("nr",
        new AddAttribute(List.of("d", "t"), "c", "INT", null)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Attribute d.t of type nr is not a ROW, so it has no attributes");
    // A collection's attributes are those of its elements, or of its keys or values.
    assertThatThrownBy(() -> registry.alter("nr",
        new AddAttribute(List.of("l"), "c", "INT", null)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Attribute l of type nr is an ARRAY: an attribute of its elements is "
            + "named after l.element");
    assertThatThrownBy(() -> registry.alter("nr", new DropAttribute(List.of("m"), "p", false)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Attribute m of type nr is a MAP: an attribute of its keys is named "
            + "after m.key, and one of its values after m.value");
    assertThatThrownBy(() -> registry.alter("nr",
        new AddAttribute(List.of("m", AlterAction.KEY), "c", "INT", null)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("The keys of attribute m of type nr are not ROWs, so they have no "
            + "attributes");
    // Another type's attributes are altered as that type's.
    assertThatThrownBy(() -> registry.alter("nr",
        new AddAttribute(List.of("ref"), "c", "INT", null)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Attribute ref of type nr is of type other, whose attributes are altered "
            + "as that type's");
    assertThat(version("nr")).isEqualTo(1);
  }

  @ParameterizedTest
  @EnumSource(SchemaType.class)
  void aPathDoesNotGoThroughAUnion(SchemaType format) {
    create("nu", format, "(id INT NOT NULL, u UNION(a ROW(x INT), b STRING))");
    assertThatThrownBy(() -> registry.alter("nu",
        new AddAttribute(List.of("u", "a"), "c", "INT", null)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Attribute u of type nu is a UNION, which a path does not go through; "
            + "give the attribute its type again");
  }

  @ParameterizedTest
  @EnumSource(SchemaType.class)
  void theRulesOfATypesAttributesHoldWithinARow(SchemaType format) {
    create("nl", format, BODY);
    assertThatThrownBy(() -> registry.alter("nl", new AddAttribute(R, "a", "INT", null)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Type nl already has attribute r.a");
    assertThatThrownBy(() -> registry.alter("nl",
        new AddAttribute(R, "c", "INT", Position.after("none"))))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Type nl has no attribute r.none");
    assertThatThrownBy(() -> registry.alter("nl", new MoveAttribute(R, "a", Position.after("a"))))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Attribute r.a cannot go after itself");
    // A name dropped and given again in one statement would be read as the attribute it was.
    assertThatThrownBy(() -> registry.alter("nl", new DropAttribute(R, "b", false),
        new AddAttribute(R, "b", "STRING", null)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Attribute r.b is dropped by this statement, so its name cannot be given "
            + "to another attribute in it; use two statements");
    // One of that name elsewhere is another attribute's.
    registry.alter("nl", new DropAttribute(R, "b", false),
        new AddAttribute(List.of("d"), "b", "STRING", null), new AddAttribute("b", "INT"));
    assertThat(names("nl", "r")).containsExactly("a");
    assertThat(names("nl", "d")).containsExactly("s", "t", "b");
  }

  @Test
  void aUnionOfAProtobufRowStaysAfterItsOtherAttributes() {
    create("npu", SchemaType.PROTOBUF,
        "(id INT NOT NULL, r ROW(a INT, b INT, u UNION(x INT, y STRING)))");
    assertThatThrownBy(() -> registry.alter("npu", new MoveAttribute(R, "u", Position.first())))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageContaining("Attribute r.u cannot be placed first in PROTOBUF type npu");
    registry.alter("npu", new AddAttribute(R, "c", "INT", null));
    assertThat(names("npu", "r")).containsExactly("a", "b", "c", "u");
  }

  @ParameterizedTest
  @EnumSource(value = SchemaType.class, names = {"PROTOBUF", "JSON"})
  void aDefaultIsRefusedWithinARowAsInTheType(SchemaType format) {
    create("ndf", format, BODY);
    assertThatThrownBy(() -> registry.alter("ndf",
        new AddAttribute(R, "c", "INT DEFAULT 1", null)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageContaining("Attribute r.c has a DEFAULT");
  }

  @ParameterizedTest
  @EnumSource(value = SchemaType.class, names = {"AVRO", "PROTOBUF"})
  void anAttributeWithinARowIsRenamedAndIsTheAttributeItWas(SchemaType format) throws Exception {
    create("nrn", format, BODY);
    int a = pid("nrn", "r", "a");
    int b = pid("nrn", "r", "b");
    int x = pid("nrn", "l", AlterAction.ELEMENT, "x");
    int p = pid("nrn", "m", AlterAction.VALUE, "p");

    registry.alter("nrn", new RenameAttribute(R, "a", "z"));
    assertThat(names("nrn", "r")).containsExactly("z", "b");
    assertThat(pid("nrn", "r", "z")).isEqualTo(a);
    assertThat(version("nrn")).isEqualTo(2);
    if (format == SchemaType.AVRO) {
      assertThat(at("nrn", "r").getField("z").getAliases()).containsExactly("a");
    } else {
      assertThat(numbers("nrn", "RRow")).isEqualTo("z=1 b=2");
    }

    // With more of the same ROW in one statement: each is the attribute it was, or new.
    registry.alter("nrn", new RenameAttribute(R, "b", "y"),
        new AddAttribute(R, "c", "INT", Position.after("y")),
        new MoveAttribute(R, "y", Position.first()),
        new AlterAttributeType(R, "y", "BIGINT"));
    assertThat(names("nrn", "r")).containsExactly("y", "z", "c");
    assertThat(pid("nrn", "r", "y")).isEqualTo(b);
    assertThat(pid("nrn", "r", "z")).isEqualTo(a);
    assertThat(version("nrn")).isEqualTo(3);
    if (format == SchemaType.PROTOBUF) {
      assertThat(numbers("nrn", "RRow")).isEqualTo("z=1 y=2 c=3");
    }

    registry.alter("nrn", new RenameAttribute(L, "x", "x2"), new RenameAttribute(M, "p", "p2"));
    assertThat(names("nrn", "l", AlterAction.ELEMENT)).containsExactly("x2", "y");
    assertThat(names("nrn", "m", AlterAction.VALUE)).containsExactly("p2", "q");
    assertThat(pid("nrn", "l", AlterAction.ELEMENT, "x2")).isEqualTo(x);
    assertThat(pid("nrn", "m", AlterAction.VALUE, "p2")).isEqualTo(p);

    // The name it had is another attribute's once one is added of it.
    registry.alter("nrn", new AddAttribute(R, "a", "INT", null));
    assertThat(pid("nrn", "r", "a")).isNotEqualTo(a);
    assertThat(pid("nrn", "r", "z")).isEqualTo(a);
    if (format == SchemaType.AVRO) {
      assertThat(at("nrn", "r").getField("z").getAliases()).isEmpty();
    } else {
      assertThat(numbers("nrn", "RRow")).isEqualTo("z=1 y=2 c=3 a=4");
    }
    // To the name it has, it is as it was.
    registry.alter("nrn", new RenameAttribute(R, "z", "z"));
    assertThat(version("nrn")).isEqualTo(5);
  }

  @ParameterizedTest
  @EnumSource(value = SchemaType.class, names = {"AVRO", "PROTOBUF"})
  void aRowWithinARowIsRenamedWithTheNamesItsTypesHave(SchemaType format) throws Exception {
    create("nrr", format, BODY);
    int s = pid("nrr", "d", "s");
    int v = pid("nrr", "d", "s", "v");
    String before = registry.schema("nrr").canonicalString();
    registry.alter("nrr", new RenameAttribute(List.of("d"), "s", "q"));
    assertThat(names("nrr", "d")).containsExactly("q", "t");
    assertThat(pid("nrr", "d", "q")).isEqualTo(s);
    assertThat(pid("nrr", "d", "q", "v")).isEqualTo(v);
    // The record or message of the ROW keeps the name it is stored by.
    String after = registry.schema("nrr").canonicalString();
    if (format == SchemaType.AVRO) {
      assertThat(before).contains("\"name\":\"nrr_d_s\"");
      assertThat(after).contains("\"name\":\"nrr_d_s\"");
    } else {
      assertThat(before).contains("message SRow");
      assertThat(after).contains("message SRow");
      assertThat(numbers("nrr", "DRow")).isEqualTo("q=1 t=2");
    }
    // And an attribute within it is still named by its path.
    registry.alter("nrr", new RenameAttribute(List.of("d", "q"), "v", "v2"));
    assertThat(pid("nrr", "d", "q", "v2")).isEqualTo(v);
  }

  @Test
  void anAttributeWithinARowOfAJsonTypeIsNotRenamed() {
    create("nrj", SchemaType.JSON, BODY);
    assertThatThrownBy(() -> registry.alter("nrj", new RenameAttribute(R, "a", "z")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Attribute r.a of JSON type nrj cannot be renamed, since JSON Schema has no "
            + "alias that keeps the attribute's data");
  }

  @ParameterizedTest
  @EnumSource(value = SchemaType.class, names = {"AVRO", "PROTOBUF"})
  void aRenameWithinARowIsRefusedAsOneOfTheTypesIs(SchemaType format) {
    create("nrf", format, BODY);
    assertThatThrownBy(() -> registry.alter("nrf", new RenameAttribute(R, "none", "z")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Type nrf has no attribute r.none");
    assertThatThrownBy(() -> registry.alter("nrf", new RenameAttribute(R, "a", "b")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Type nrf already has attribute r.b");
    assertThatThrownBy(() -> registry.alter("nrf", new DropAttribute(R, "b", false),
        new RenameAttribute(R, "a", "b")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Attribute r.b is dropped by this statement, so its name cannot be given "
            + "to another attribute in it; use two statements");
    // A type said for the attribute that holds it would say the renamed one anew.
    assertThatThrownBy(() -> registry.alter("nrf", new RenameAttribute(R, "a", "z"),
        new AlterAttributeType("r", "ROW(z INT, b INT)")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Attribute r.a is renamed to z by this statement, so attribute r cannot be "
            + "given a type in it: the type would say the attribute anew; use two statements");
    assertThat(version("nrf")).isEqualTo(1);
    // The attribute that holds it renamed too, in either order.
    registry.alter("nrf", new RenameAttribute(R, "a", "z"), new RenameAttribute("r", "r2"),
        new RenameAttribute(List.of("r2"), "b", "y"));
    assertThat(names("nrf", "r2")).containsExactly("z", "y");
  }

  private String ddl(String subject) {
    return LogicalTypeToDdlConverter.toDdl(
        registry.logicalType(subject, registry.latest(subject)), true);
  }

  // A Protobuf text without the metadata options, one space between its words.
  private String text(String subject) {
    String t = registry.schema(subject).canonicalString();
    return !t.startsWith("syntax") ? t
        : t.replaceAll("(?s) \\[\\(confluent\\.field_meta\\) = \\{\\s*params: \\[.*?\\]\\s*\\}\\]", "")
          .replaceAll("\\s+", " ");
  }

  private static final String TWO = "(id INT NOT NULL, r ROW(a INT, b INT), "
      + "d ROW(s ROW(v INT, w INT), t INT), t INT)";
  private static final List<String> D = List.of("d");
  private static final List<String> DS = List.of("d", "s");

  // A name renamed away and dropped is not given to another attribute in the statement, by the
  // name it is stored under either: as for the type's own attributes.
  @ParameterizedTest
  @EnumSource(value = SchemaType.class, names = {"AVRO", "PROTOBUF"})
  void aNameRenamedAwayAndDroppedIsNotGivenAgainInTheStatement(SchemaType format) {
    create("ndg", format, TWO);
    assertThatThrownBy(() -> registry.alter("ndg", new RenameAttribute("t", "u"),
        new DropAttribute("u", false), new AddAttribute("t", "BIGINT")))
        .hasMessageContaining("is dropped by this statement");
    assertThatThrownBy(() -> registry.alter("ndg", new RenameAttribute(R, "a", "z"),
        new DropAttribute(R, "z", false), new AddAttribute(R, "a", "BIGINT", null)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Attribute r.a is dropped by this statement, so its name cannot be given to "
            + "another attribute in it; use two statements");
    assertThatThrownBy(() -> registry.alter("ndg", new RenameAttribute(R, "a", "y"),
        new AddAttribute(R, "a", "INT", null), new DropAttribute(R, "y", false)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Attribute r.a is dropped by this statement, so its name cannot be given to "
            + "another attribute in it; use two statements");
    assertThat(version("ndg")).isEqualTo(1);
  }

  // A ROW given a type in the statement that dropped or renamed an attribute within it does
  // not give the name again, nor say the renamed one anew; nor does an attribute added within
  // give one a type the statement gave the ROW left out.
  @ParameterizedTest
  @EnumSource(SchemaType.class)
  void aRowGivenATypeDoesNotGiveANameDroppedWithinItAgain(SchemaType format) {
    create("ngt", format, TWO);
    assertThatThrownBy(() -> registry.alter("ngt", new DropAttribute(DS, "v", false),
        new AlterAttributeType(D, "s", "ROW(v BIGINT, w INT)")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Attribute d.s.v is dropped by this statement, so its name cannot be given "
            + "to another attribute in it; use two statements");
    assertThatThrownBy(() -> registry.alter("ngt",
        new AlterAttributeType("r", "ROW(a INT)"), new AddAttribute(R, "b", "INT", null)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Attribute r.b is dropped by this statement, so its name cannot be given "
            + "to another attribute in it; use two statements");
    if (format != SchemaType.JSON) {
      assertThatThrownBy(() -> registry.alter("ngt", new RenameAttribute(DS, "v", "v2"),
          new AlterAttributeType(D, "s", "ROW(v2 INT, w INT)")))
          .isInstanceOf(TypeRefusedException.class)
          .hasMessage("Attribute d.s.v is renamed to v2 by this statement, so attribute d.s cannot "
              + "be given a type in it: the type would say the attribute anew; use two statements");
    }
    assertThat(version("ngt")).isEqualTo(1);
  }

  // A Protobuf number is not said for an attribute added within another: it takes the next
  // number its message has free, as a member new to a type given anew does.
  @Test
  void aNumberIsNotSaidForAnAttributeAddedWithin() {
    create("nnum", SchemaType.PROTOBUF, TWO);
    for (String number : List.of("7", "2")) {
      assertThatThrownBy(() -> registry.alter("nnum", new AddAttribute(R, "c",
          "INT WITH ('protobuf.field.number' = '" + number + "')", null)))
          .isInstanceOf(TypeRefusedException.class)
          .hasMessage("Attribute r.c cannot be given a Protobuf field number: an attribute "
              + "added within another takes the next number its message has free; give it "
              + "none");
    }
    assertThatThrownBy(() -> registry.alter("nnum", new AddAttribute(R, "u",
        "UNION(p INT WITH ('protobuf.field.number' = '9'), q STRING)", null)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Branch p of attribute r.u cannot be given a Protobuf field number: the "
            + "members of a new UNION are numbered as the type's new fields are; give it none");
    assertThat(version("nnum")).isEqualTo(1);
    // Numbers said within a ROW added, a message of its own, are its own: as at the top.
    registry.alter("nnum",
        new AddAttribute(R, "c", "ROW(x INT WITH ('protobuf.field.number' = '9'), y INT)", null));
    assertThat(text("nnum")).contains("int32 x = 9;");
    // Numbers said in an attribute added at the top stay through an action within it.
    registry.alter("nnum",
        new AddAttribute("n", "ROW(x INT WITH ('protobuf.field.number' = '5'), y INT)"),
        new AddAttribute(List.of("n"), "z", "INT", null));
    assertThat(text("nnum")).contains("int32 x = 5;");
    assertThat(names("nnum", "n")).containsExactly("x", "y", "z");
  }

  // RENAME a TO z, ADD a: z is the attribute a was and a is new, as in the type itself.
  @ParameterizedTest
  @EnumSource(value = SchemaType.class, names = {"AVRO", "PROTOBUF"})
  void aRenameThenAnAddOfTheOldNameWithin(SchemaType format) throws Exception {
    create("nra", format, BODY);
    int a = pid("nra", "r", "a");
    int x = pid("nra", "l", AlterAction.ELEMENT, "x");
    registry.alter("nra", new RenameAttribute(R, "a", "z"), new AddAttribute(R, "a", "INT", null),
        new RenameAttribute(L, "x", "x2"), new AddAttribute(L, "x", "STRING", null));
    assertThat(names("nra", "r")).containsExactly("z", "b", "a");
    assertThat(pid("nra", "r", "z")).isEqualTo(a);
    assertThat(pid("nra", "r", "a")).isNotEqualTo(a);
    assertThat(pid("nra", "l", AlterAction.ELEMENT, "x2")).isEqualTo(x);
    if (format == SchemaType.PROTOBUF) {
      assertThat(numbers("nra", "RRow")).isEqualTo("z=1 b=2 a=3");
    } else {
      assertThat(at("nra", "r").getField("a").getAliases()).isEmpty();
      assertThat(at("nra", "r").getField("z").getAliases()).containsExactly("a");
    }
  }

  // An attribute added under a name a dropped or renamed one had is new: an enum is its own.
  @Test
  void anEnumAddedUnderANameOneHadIsItsOwn() {
    create("nen", SchemaType.PROTOBUF,
        "(id INT NOT NULL, d ROW(e ENUM('A', 'B'), f ENUM('A', 'B'), t INT))");
    registry.alter("nen", new DropAttribute(D, "e", false));
    registry.alter("nen", new AddAttribute(D, "e", "ENUM('X', 'Y')", null));
    registry.alter("nen", new RenameAttribute(D, "f", "g"));
    registry.alter("nen", new AddAttribute(D, "f", "ENUM('X', 'Y')", null));
    assertThat(version("nen")).isEqualTo(5);
  }

  // Several actions within one Protobuf ROW in a statement take numbers that do not clash: a
  // UNION added, then another attribute or branch; a retype that adds a member, then an action
  // within the column.
  @Test
  void actionsWithinOneProtobufRowTakeNumbersThatDoNotClash() {
    String body = "(id INT NOT NULL, r ROW(a INT, u UNION(x INT, y STRING)), t INT)";
    create("nun", SchemaType.PROTOBUF, body);
    registry.alter("nun", new AddAttribute(R, "w", "UNION(m INT, n STRING)", null),
        new AddAttribute(R, "c", "INT", null));
    create("nub", SchemaType.PROTOBUF, body);
    registry.alter("nub", new AddAttribute(R, "w", "UNION(m INT, n STRING)", null),
        new AlterAttributeType(R, "u", "UNION(x INT, y STRING, z BIGINT)"));
    create("nrt", SchemaType.PROTOBUF, TWO);
    registry.alter("nrt", new AlterAttributeType("r", "ROW(a INT, b INT, k INT)"),
        new AddAttribute(R, "z", "INT", null));
    assertThat(numbers("nrt", "RRow")).isEqualTo("a=1 b=2 k=3 z=4");
    registry.alter("nrt", new AlterAttributeType(D, "s", "ROW(v INT, w INT, k INT)"),
        new AddAttribute(DS, "c", "INT", null), new MoveAttribute(DS, "c", Position.first()));
    assertThat(names("nrt", "d", "s")).containsExactly("c", "v", "w", "k");
    assertThat(numbers("nrt", "SRow")).isEqualTo("v=1 w=2 k=3 c=4");
  }

  // A UNION, or a ROW holding one, renamed twice in a statement, and two that swap names.
  @Test
  void aUnionWithinARowIsRenamedTwiceOrSwapped() throws Exception {
    create("nur", SchemaType.PROTOBUF, "(id INT NOT NULL, r ROW(k INT, "
        + "s ROW(j INT, u UNION(x INT, y STRING)), u UNION(x INT, y STRING), "
        + "v UNION(x BIGINT, y BYTES)))");
    int u = pid("nur", "r", "u");
    int v = pid("nur", "r", "v");
    registry.alter("nur", new RenameAttribute(R, "u", "u2"), new RenameAttribute(R, "u2", "u3"),
        new RenameAttribute(R, "s", "s2"), new RenameAttribute(R, "s2", "s3"));
    assertThat(pid("nur", "r", "u3")).isEqualTo(u);
    registry.alter("nur", new RenameAttribute(R, "u3", "t"), new RenameAttribute(R, "v", "u3"),
        new RenameAttribute(R, "t", "v"));
    assertThat(pid("nur", "r", "v")).isEqualTo(u);
    assertThat(pid("nur", "r", "u3")).isEqualTo(v);
  }

  // An attribute within a ROW given a UNION type where the ROW's numbers are recorded; and an
  // Avro attribute within one given a type its default is read as.
  @Test
  void anAttributeWithinIsGivenAnotherKindOfType() {
    create("nk", SchemaType.PROTOBUF, "(id INT NOT NULL, r ROW(a INT, b INT, c INT))");
    // Leaves numbers 1 and 3, no longer sequential, so the reader records them.
    registry.alter("nk", new DropAttribute(R, "b", false));
    registry.alter("nk", new AlterAttributeType(R, "a", "UNION(p INT, q STRING)"));
    assertThat(at("nk", "r", "a").getType()).isEqualTo(Schema.Type.UNION);
    create("nkd", SchemaType.AVRO,
        "(id INT NOT NULL, r ROW(i DOUBLE DEFAULT 5.0, n INT DEFAULT 5, b INT), "
            + "i DOUBLE DEFAULT 5.0)");
    assertThatThrownBy(() -> registry.alter("nkd", new AlterAttributeType("i", "STRING")))
        .hasMessage("The default 5.0 of attribute i cannot be read as VARCHAR, as Avro reads a "
            + "DOUBLE written before the change");
    assertThatThrownBy(() -> registry.alter("nkd", new AlterAttributeType(R, "i", "STRING")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("The default 5.0 of attribute r.i cannot be read as VARCHAR, as Avro reads a "
            + "DOUBLE written before the change");
    registry.alter("nkd", new AlterAttributeType(R, "n", "BIGINT"));
    assertThat(ddl("nkd")).contains("n BIGINT DEFAULT 5");
  }

  // A CHECK of the type or of an attribute that uses one within another by its path follows
  // its rename, and blocks its drop saying so.
  @ParameterizedTest
  @EnumSource(SchemaType.class)
  void aCheckUsingAnAttributeWithinFollowsItsRenameAndBlocksItsDrop(SchemaType format) {
    create("nck", format, "(id INT NOT NULL, r ROW(a INT, b INT) CHECK (r.a < r.b), "
        + "d ROW(s ROW(v INT, w INT), t INT), CONSTRAINT c1 CHECK (d.s.v > 0))");
    assertThatThrownBy(() -> registry.alter("nck", new DropAttribute(DS, "v", false)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Attribute d.s.v is used by constraint c1; drop the constraint first");
    assertThatThrownBy(() -> registry.alter("nck", new DropAttribute(R, "a", false)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageContaining("Attribute r.a is used by constraint");
    if (format == SchemaType.JSON) {
      return;
    }
    registry.alter("nck", new RenameAttribute(DS, "v", "v2"));
    assertThat(ddl("nck")).contains("CHECK (d.s.v2 > 0)");
    // A swap: the CHECK still compares what it compared.
    registry.alter("nck", new RenameAttribute(R, "a", "t"), new RenameAttribute(R, "b", "a"),
        new RenameAttribute(R, "t", "b"));
    assertThat(ddl("nck")).contains("CHECK (r.b < r.a)");
  }

  // Refusals within another say why.
  @ParameterizedTest
  @EnumSource(SchemaType.class)
  void refusalsWithinSayWhy(SchemaType format) {
    create("nwy", format, BODY.replace("m MAP<STRING", "m MAP<INT"));
    assertThatThrownBy(() -> registry.alter("nwy", new DropAttribute(R, "a", false),
        new DropAttribute(R, "b", false)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Attribute r of type nwy would have no attributes; drop it, or give it "
            + "another type");
    assertThatThrownBy(() -> registry.alter("nwy",
        new AlterAttributeType(List.of("l"), AlterAction.ELEMENT, "ROW(x INT)")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("The elements of attribute l of type nwy are no attribute: give attribute l "
            + "its type again");
    assertThatThrownBy(() -> registry.alter("nwy",
        new DropAttribute(List.of("m"), AlterAction.VALUE, false)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("The values of attribute m of type nwy are no attribute: give attribute m its "
            + "type again");
    assertThatThrownBy(() -> registry.alter("nwy",
        new AddAttribute(List.of("m", AlterAction.KEY), "c", "INT", null)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("The keys of attribute m of type nwy are not ROWs, so they have no "
            + "attributes");
    assertThat(version("nwy")).isEqualTo(1);
  }

  // No alias, nor pinned type name, of a name the type was never stored with.
  @Test
  void noAliasNorTypeNameOfANameNeverStored() {
    create("nns", SchemaType.AVRO, TWO);
    registry.alter("nns", new AddAttribute("n", "ROW(x INT, y INT, q ROW(z INT))"),
        new RenameAttribute(List.of("n"), "x", "x2"),
        new RenameAttribute(List.of("n"), "q", "q2"),
        new AddAttribute(R, "c", "ROW(z INT)", null), new RenameAttribute(R, "c", "c2"));
    assertThat(ddl("nns")).doesNotContain("avro.aliases").doesNotContain("avro.name");
  }

  // A CHECK reading an attribute within through a macro's variable follows its rename and blocks
  // its drop, as one reading it by its path does.
  @ParameterizedTest
  @EnumSource(SchemaType.class)
  void aCheckThroughAMacroVariableFollowsARenameWithin(SchemaType format) {
    create("nmc", format, "(id INT NOT NULL, l ARRAY<ROW(a INT, b INT)> "
        + "CHECK (EVERY(l, e, e.a < e.b)), CONSTRAINT c2 CHECK (ANY(l, f, f.b > 10)))");
    assertThatThrownBy(() -> registry.alter("nmc", new DropAttribute(L2, "b", false)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageContaining("Attribute l.element.b is used by constraint");
    if (format == SchemaType.JSON) {
      return;
    }
    registry.alter("nmc", new RenameAttribute(L2, "a", "t"), new RenameAttribute(L2, "b", "a"),
        new RenameAttribute(L2, "t", "b"));
    assertThat(ddl("nmc")).contains("EVERY(l, e, e.b < e.a)").contains("ANY(l, f, f.a > 10)");
  }

  private static final List<String> L2 = List.of("l", AlterAction.ELEMENT);

  // An attribute named as a collection's part is an attribute in a CHECK's path.
  @ParameterizedTest
  @EnumSource(SchemaType.class)
  void aCheckOfAnAttributeNamedValueReadsIt(SchemaType format) {
    create("nvl", format, "(id INT NOT NULL, r ROW(value INT, other INT) CHECK (r.value > 0))");
    assertThatThrownBy(() -> registry.alter("nvl", new DropAttribute(R, "value", false)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageContaining("Attribute r.`value` is used by constraint");
    if (format == SchemaType.JSON) {
      return;
    }
    registry.alter("nvl", new RenameAttribute(R, "value", "t"),
        new RenameAttribute(R, "other", "value"), new RenameAttribute(R, "t", "other"));
    assertThat(ddl("nvl")).contains("CHECK (r.other > 0)");
  }

  // A member a type given anew brings back, renamed in the statement, is new: no alias of the
  // name of the one dropped before.
  @Test
  void aMemberATypeGivenAnewBringsIsNew() throws Exception {
    create("nmb", SchemaType.AVRO, "(id INT NOT NULL, r ROW(a INT, b INT, k INT))");
    int k = pid("nmb", "r", "k");
    registry.alter("nmb", new DropAttribute(R, "k", false));
    registry.alter("nmb", new AlterAttributeType("r", "ROW(a INT, b INT, k INT)"),
        new RenameAttribute(R, "k", "k2"));
    assertThat(at("nmb", "r").getField("k2").getAliases()).isEmpty();
    assertThat(pid("nmb", "r", "k2")).isNotEqualTo(k);
  }

  // An alias that is now another attribute's name within a ROW goes, as the type's own do.
  @Test
  void anAliasThatIsAnotherAttributesNameWithinGoes() {
    create("nsa", SchemaType.AVRO, BODY);
    registry.alter("nsa", new RenameAttribute(L, "x", "z"), new AddAttribute(L, "x", "INT", null));
    registry.alter("nsa", new AddAttribute("top", "INT"));
    assertThat(at("nsa", "l", AlterAction.ELEMENT).getField("z").getAliases()).isEmpty();
  }

  // Aliases a statement says within a ROW stay, to be judged: a swap by them is refused.
  @Test
  void anAliasSaidWithinIsKeptToBeJudged() {
    create("nas", SchemaType.AVRO, "(id INT NOT NULL, e ROW(x INT, y INT))");
    assertThatThrownBy(() -> registry.alter("nas", new AlterAttributeType("e",
        "ROW(x INT WITH ('avro.aliases' = 'y'), y INT WITH ('avro.aliases' = 'x'))")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Property avro.aliases of attribute e.x cannot be set: it is how the AVRO "
            + "format reads the attribute's existing data");
  }

  // A Protobuf UNION within a ROW given a plain type, then another action in the column.
  @Test
  void aUnionWithinGivenAPlainTypeThenAnotherAction() {
    create("nup", SchemaType.PROTOBUF, "(id INT NOT NULL, r ROW(a INT, u UNION(x INT, y STRING), "
        + "b INT))");
    // A oneof is after the message's plain fields.
    registry.alter("nup", new AlterAttributeType(R, "u", "INT"),
        new AddAttribute(R, "c", "INT", null));
    assertThat(names("nup", "r")).containsExactly("a", "b", "u", "c");
    create("nuq", SchemaType.PROTOBUF, "(id INT NOT NULL, r ROW(a INT, u UNION(x INT, y STRING), "
        + "b INT))");
    registry.alter("nuq", new AlterAttributeType("r", "ROW(a INT, u INT, b INT)"),
        new AddAttribute(R, "c", "INT", null));
    assertThat(names("nuq", "r")).containsExactly("a", "u", "b", "c");
  }

  // A rename within and back registers nothing, and a renamed attribute keeps the default it had.
  @ParameterizedTest
  @EnumSource(value = SchemaType.class, names = {"AVRO", "PROTOBUF"})
  void aRenameWithinAndBackRegistersNothing(SchemaType format) {
    create("nrb", format, BODY);
    boolean had = at("nrb", "r").getField("a").hasDefaultValue();
    registry.alter("nrb", new RenameAttribute(R, "a", "x"), new RenameAttribute(R, "x", "a"));
    assertThat(version("nrb")).isEqualTo(1);
    registry.alter("nrb", new RenameAttribute(R, "a", "z"));
    assertThat(at("nrb", "r").getField("z").hasDefaultValue()).isEqualTo(had);
  }

  // Added, renamed away, dropped and added again in one statement: refused, as in the type.
  @ParameterizedTest
  @EnumSource(value = SchemaType.class, names = {"AVRO", "PROTOBUF"})
  void aNameAddedRenamedAwayAndDroppedIsNotAddedAgain(SchemaType format) {
    create("nar", format, BODY);
    assertThatThrownBy(() -> registry.alter("nar", new AddAttribute(R, "c", "INT", null),
        new RenameAttribute(R, "c", "d"), new DropAttribute(R, "d", false),
        new AddAttribute(R, "c", "INT", null)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Attribute r.c is dropped by this statement, so its name cannot be given to "
            + "another attribute in it; use two statements");
  }

  // Refusals tell paths whole: a DEFAULT within a collection's rows; a constraint of a holder
  // within; a referred Protobuf type by its subject.
  @Test
  void refusalsTellPathsWhole() throws Exception {
    create("nph", SchemaType.JSON, BODY);
    assertThatThrownBy(() -> registry.alter("nph",
        new AddAttribute(L, "d", "INT DEFAULT 5", null)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageContaining("Attribute l.element.d has a DEFAULT");
    create("nhc", SchemaType.AVRO,
        "(id INT NOT NULL, d ROW(s2 ROW(v INT, w INT) CHECK (s2.w < s2.v), t INT))");
    assertThatThrownBy(() -> registry.alter("nhc", new DropAttribute(List.of("d", "s2"), "v",
        false)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageContaining("Attribute d.s2.v is used by constraint");
    registry.client.register("pmoney", new ProtobufSchema("syntax = \"proto3\";\n"
        + "package pk;\nmessage Money {\n  int32 u = 1;\n}\n"));
    create("npr", SchemaType.PROTOBUF, "(id INT NOT NULL, price pmoney)");
    assertThatThrownBy(() -> registry.alter("npr",
        new AddAttribute(List.of("price"), "x", "INT", null)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Attribute price of type npr is of type pmoney, whose attributes are altered "
            + "as that type's");
  }

  // A column added and renamed in one statement is named as the new name names it.
  @ParameterizedTest
  @EnumSource(value = SchemaType.class, names = {"AVRO", "PROTOBUF"})
  void aColumnAddedAndRenamedPinsNoName(SchemaType format) {
    create("ncr", format, TWO);
    registry.alter("ncr", new AddAttribute("n", "ROW(a INT)"), new RenameAttribute("n", "n2"));
    assertThat(ddl("ncr")).doesNotContain("avro.name").doesNotContain("protobuf.name");
  }
  // An Avro MULTISET of ROWs is written as entries of the element and its count: a path through
  // its elements finds the element's record.
  @Test
  void anAttributeWithinTheElementsOfAnAvroMultisetIsRenamed() {
    create("nms", SchemaType.AVRO, "(id INT NOT NULL, ms MULTISET<ROW(q ROW(x INT), t INT)>)");
    registry.alter("nms", new RenameAttribute(List.of("ms", AlterAction.ELEMENT), "q", "q2"));
    assertThat(names("nms", "ms", AlterAction.ELEMENT)).containsExactly("q2", "t");
  }

  // A CHECK reading an attribute through a bracketed reference follows its rename.
  @ParameterizedTest
  @EnumSource(SchemaType.class)
  void aCheckThroughABracketedReferenceFollowsARenameWithin(SchemaType format) {
    create("nbr", format, "(id INT NOT NULL, r ROW(a INT, b INT) CHECK ((r).a > 0))");
    assertThatThrownBy(() -> registry.alter("nbr", new DropAttribute(R, "a", false)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageContaining("Attribute r.a is used by constraint");
    if (format == SchemaType.JSON) {
      return;
    }
    registry.alter("nbr", new RenameAttribute(R, "a", "z"));
    assertThat(ddl("nbr")).contains("CHECK ((r).z > 0)");
  }

  // A CHECK of an attribute within another, renamed within, is written as it now reads.
  @ParameterizedTest
  @EnumSource(value = SchemaType.class, names = {"AVRO", "PROTOBUF"})
  void aCheckWithinIsWrittenAsItReadsAfterARename(SchemaType format) {
    create("ncw", format, "(id INT NOT NULL, d ROW(s2 ROW(v INT, w INT) CHECK (s2.v > 0), "
        + "t INT))");
    registry.alter("ncw", new RenameAttribute(List.of("d", "s2"), "v", "v2"));
    assertThat(registry.schema("ncw").canonicalString()).contains("this.v2 > 0")
        .doesNotContain("this.v > 0");
  }

  // An Avro record added within another at a position takes no name a record there has.
  @Test
  void aRowAddedWithinAtAPositionTakesNoRecordsName() {
    create("nan", SchemaType.AVRO, "(id INT NOT NULL, r ROW(a_b ROW(x STRING), c INT))");
    String name = record("nan", "r", "a_b");
    registry.alter("nan", new AddAttribute(R, "a", "ROW(b ROW(y INT))", Position.first()));
    assertThat(record("nan", "r", "a_b")).isEqualTo(name);
    create("nam", SchemaType.AVRO, "(id INT NOT NULL, r ROW(a_b ROW(x STRING), c INT))");
    name = record("nam", "r", "a_b");
    registry.alter("nam", new AddAttribute(R, "a", "ROW(b ROW(y INT))", null),
        new MoveAttribute(R, "a", Position.first()));
    assertThat(record("nam", "r", "a_b")).isEqualTo(name);
  }

  // The Avro record name of what is at a path of fields.
  private String record(String subject, String... path) {
    org.apache.avro.Schema at = (org.apache.avro.Schema) registry.schema(subject).rawSchema();
    for (String part : path) {
      at = at.getField(part).schema();
      if (at.getType() == org.apache.avro.Schema.Type.UNION) {
        at = at.getTypes().get(1);
      }
    }
    return at.getFullName();
  }

  // An attribute renamed within and then dropped is renamed no more.
  @ParameterizedTest
  @EnumSource(value = SchemaType.class, names = {"AVRO", "PROTOBUF"})
  void anAttributeRenamedWithinAndDroppedIsNoLongerRenamed(SchemaType format) {
    create("nrd", format, BODY);
    registry.alter("nrd", new RenameAttribute(R, "a", "z"), new DropAttribute(R, "z", false),
        new AlterAttributeType("r", "ROW(b INT)"));
    assertThat(names("nrd", "r")).containsExactly("b");
  }
  // A CHECK reading a column through an expression a path is not followed into blocks a drop
  // or a rename within the column: what it reads is not known.
  @ParameterizedTest
  @EnumSource(value = SchemaType.class, names = {"AVRO", "PROTOBUF"})
  void aCheckThroughAComputedRowBlocksADropOrRenameWithin(SchemaType format) {
    create("ncr", format, "(id INT NOT NULL, r ROW(a INT, b INT), l ARRAY<ROW(a INT)>, "
        + "CONSTRAINT c CHECK ((COALESCE(r, r)).a < r.b), "
        + "CONSTRAINT d CHECK (EVERY(COALESCE(l, l), e, e.a > 0)))");
    for (AlterAction action : List.of(new DropAttribute(R, "b", false),
        new RenameAttribute(R, "a", "z"))) {
      assertThatThrownBy(() -> registry.alter("ncr", action))
          .isInstanceOf(TypeRefusedException.class)
          .hasMessageEndingWith("is used by constraint c, which reads attribute r through an "
              + "expression "
              + "a path is not followed into; drop the constraint first");
    }
    assertThatThrownBy(() -> registry.alter("ncr", new RenameAttribute(L, "a", "z")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Attribute l.element.a is used by constraint d, which reads attribute l "
            + "through an "
            + "expression a path is not followed into; drop the constraint first");
    registry.alter("ncr", new AddAttribute(R, "x", "INT", null));
    assertThat(names("ncr", "r")).containsExactly("a", "b", "x");
  }

  // A ROW a drop leaves empty within an attribute is judged on what the statement leaves.
  @ParameterizedTest
  @EnumSource(value = SchemaType.class, names = {"AVRO", "PROTOBUF"})
  void aRowEmptiedWithinIsJudgedAtTheEnd(SchemaType format) {
    create("nem", format, "(id INT NOT NULL, r ROW(a INT), l ARRAY<ROW(x INT)>, t INT)");
    registry.alter("nem", new DropAttribute(R, "a", false), new AddAttribute(R, "b", "INT", null));
    assertThat(names("nem", "r")).containsExactly("b");
    registry.alter("nem", new DropAttribute(R, "b", false), new DropAttribute("r", false));
    assertThatThrownBy(() -> registry.alter("nem", new DropAttribute(L, "x", false),
        new RenameAttribute("l", "l2")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("The elements of attribute l2 of type nem would have no attributes; give "
            + "attribute l2 another type");
  }

  // A ROW given another kind of type drops what was within it; a dropped name is not found in
  // a collection's elements by a name that is no part of it.
  @ParameterizedTest
  @EnumSource(value = SchemaType.class, names = {"AVRO", "PROTOBUF"})
  void aKindChangedDropsWhatWasWithin(SchemaType format) {
    create("nkc", format, "(id INT NOT NULL, r ROW(a INT, b INT))");
    assertThatThrownBy(() -> registry.alter("nkc", new AlterAttributeType("r", "INT"),
        new AlterAttributeType("r", "ROW(a INT, b INT)")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Attribute r.a is dropped by this statement, so its name cannot be given to "
            + "another attribute in it; use two statements");
    registry.alter("nkc", new DropAttribute(R, "a", false),
        new AlterAttributeType("r", "ARRAY<ROW(b INT)>"));
    assertThat(at("nkc", "r").getType()).isEqualTo(Schema.Type.ARRAY);
  }

  // A referred Protobuf type that is not the first its file declares is named by its subject.
  @Test
  void aReferredTypeIsNamedByItsSubjectWhereverItsFileDeclaresIt() throws Exception {
    String lib = "syntax = \"proto3\";\npackage pk3;\nmessage First {\n  int32 u = 1;\n}\n"
        + "message Other {\n  int32 v = 1;\n}\n";
    registry.client.register("pm3", new ProtobufSchema(lib));
    registry.client.register("npo", new ProtobufSchema("syntax = \"proto3\";\nimport \"pm3\";\n"
        + "message R {\n  int32 id = 1;\n  pk3.Other o = 2;\n}\n",
        List.of(new SchemaReference("pm3", "pm3", 1)), Map.of("pm3", lib), null, null));
    assertThatThrownBy(() -> registry.alter("npo", new AddAttribute(List.of("o"), "x", "INT",
        null)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Attribute o of type npo is of type pm3, whose attributes are altered as "
            + "that type's");
  }

  // An attribute added within after itself is after one the ROW has not, in every format.
  @ParameterizedTest
  @EnumSource(value = SchemaType.class, names = {"AVRO", "PROTOBUF"})
  void anAttributeAddedWithinAfterItselfIsAfterNone(SchemaType format) {
    create("naf", format, BODY);
    assertThatThrownBy(() -> registry.alter("naf",
        new AddAttribute(R, "c", "INT", Position.after("c"))))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Type naf has no attribute r.c");
  }
  // Such a CHECK blocks only what is below what it reads through the expression: not another
  // attribute of the column, nor the attribute it reads, whose references are followed.
  @ParameterizedTest
  @EnumSource(value = SchemaType.class, names = {"AVRO", "PROTOBUF"})
  void aCheckThroughAComputedRowBlocksOnlyWhatItMayRead(SchemaType format) {
    create("ncb", format, "(id INT NOT NULL, r ROW(s ROW(a INT, b INT), z INT, flag INT, "
        + "tags ARRAY<INT>), q ROW(a INT, b INT), "
        + "CONSTRAINT c CHECK ((COALESCE(r.s, r.s)).a > 0), "
        + "CONSTRAINT d CHECK ((CASE WHEN r.flag > 0 THEN q ELSE q END).a > 0), "
        + "CONSTRAINT e CHECK (EVERY(COALESCE(r.tags, r.tags), x, x > 0)))");
    registry.alter("ncb", new DropAttribute(R, "z", false));
    registry.alter("ncb", new RenameAttribute(R, "flag", "f2"),
        new RenameAttribute(R, "tags", "tg"));
    assertThat(ddl("ncb")).contains("WHEN r.f2 > 0").contains("COALESCE(r.tg, r.tg)");
    assertThatThrownBy(() -> registry.alter("ncb",
        new RenameAttribute(List.of("r", "s"), "a", "a2")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Attribute r.s.a is used by constraint c, which reads attribute r.s through an "
            + "expression a path is not followed into; drop the constraint first");
    assertThatThrownBy(() -> registry.alter("ncb", new DropAttribute(List.of("q"), "b", false)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageContaining("constraint d, which reads attribute q through an expression");
  }

  // A ROW a drop leaves empty for a while is filled again after a move or a positional add.
  @ParameterizedTest
  @EnumSource(SchemaType.class)
  void aRowEmptiedForAWhileIsFilledAfterAMove(SchemaType format) {
    create("nfm", format, "(id INT NOT NULL, r ROW(s ROW(a INT), x INT, y INT), t INT, "
        + "l ARRAY<ROW(a INT)>)");
    registry.alter("nfm", new DropAttribute(List.of("r", "s"), "a", false),
        new MoveAttribute(R, "x", Position.first()),
        new AddAttribute(List.of("r", "s"), "b", "INT", null));
    assertThat(names("nfm", "r", "s")).containsExactly("b");
    registry.alter("nfm", new DropAttribute(L, "a", false),
        new AddAttribute("u", "INT", Position.first()), new AddAttribute(L, "b", "INT", null));
    assertThat(names("nfm", "l", AlterAction.ELEMENT)).containsExactly("b");
    assertThatThrownBy(() -> registry.alter("nfm",
        new DropAttribute(List.of("r", "s"), "b", false),
        new MoveAttribute("t", Position.first())))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Attribute r.s of type nfm would have no attributes; drop it, or give it "
            + "another type");
  }

  // A referred Avro type is named by the subject that declares it, not one that holds it from
  // a reference of its own.
  @Test
  void aReferredAvroTypeIsNamedByTheSubjectThatDeclaresIt() throws Exception {
    String leaf = "{\"type\":\"record\",\"name\":\"Leaf\",\"namespace\":\"ns\","
        + "\"fields\":[{\"name\":\"x\",\"type\":\"int\"}]}";
    String mid = "{\"type\":\"record\",\"name\":\"Mid\",\"namespace\":\"ns\","
        + "\"fields\":[{\"name\":\"lf\",\"type\":\"ns.Leaf\"}]}";
    registry.client.register("leaf", new AvroSchema(leaf));
    registry.client.register("mid", new AvroSchema(mid,
        List.of(new SchemaReference("leafref", "leaf", 1)), Map.of("leafref", leaf), null));
    String top = "{\"type\":\"record\",\"name\":\"Top\",\"namespace\":\"ns\",\"fields\":["
        + "{\"name\":\"id\",\"type\":\"int\"},{\"name\":\"m\",\"type\":\"ns.Mid\"},"
        + "{\"name\":\"lf\",\"type\":\"ns.Leaf\"}]}";
    // The resolved schemas in the order Avro reads them: the leaf before what refers to it.
    Map<String, String> resolved = new LinkedHashMap<>();
    resolved.put("leafref", leaf);
    resolved.put("midref", mid);
    registry.client.register("ntop", new AvroSchema(top,
        List.of(new SchemaReference("midref", "mid", 1),
          new SchemaReference("leafref", "leaf", 1)), resolved, null));
    assertThatThrownBy(() -> registry.alter("ntop", new AddAttribute(List.of("lf"), "c", "INT",
        null)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Attribute lf of type ntop is of type leaf, whose attributes are altered as "
            + "that type's");
  }

  // An attribute added within after itself is refused as a duplicate first, where it is one.
  @Test
  void anAttributeAddedWithinAfterItselfIsADuplicateFirst() {
    create("nad", SchemaType.AVRO, BODY);
    assertThatThrownBy(() -> registry.alter("nad",
        new AddAttribute(R, "a", "INT", Position.after("a"))))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Type nad already has attribute r.a");
  }

  // A dropped member named as a collection's part is no part of a collection given after.
  @ParameterizedTest
  @EnumSource(value = SchemaType.class, names = {"AVRO", "PROTOBUF"})
  void aDroppedMemberNamedAsAPartIsNoPart(SchemaType format) {
    create("ndp", format, "(id INT NOT NULL, w ROW(element INT, z INT), "
        + "q ROW(key STRING, value INT))");
    registry.alter("ndp", new DropAttribute(List.of("w"), "element", false),
        new AlterAttributeType("w", "ARRAY<ROW(z INT)>"));
    registry.alter("ndp", new AlterAttributeType("q", "MAP<STRING, INT>"),
        new AlterAttributeType("q", "MAP<STRING, BIGINT>"));
    assertThat(at("ndp", "q").getType()).isEqualTo(Schema.Type.MAP);
  }
  // Aliases a statement says within a ROW are judged whatever else it does in that ROW after.
  @Test
  void anAliasSwapSaidWithinIsJudgedWhateverFollows() {
    List<AlterAction> thens = List.of(new AddAttribute(List.of("d", "e"), "z", "INT", null),
        new MoveAttribute(List.of("d", "e"), "y", Position.first()));
    for (AlterAction then : thens) {
      String s = "nsw" + thens.indexOf(then);
      create(s, SchemaType.AVRO, "(id INT NOT NULL, d ROW(e ROW(x INT, y INT), t INT))");
      assertThatThrownBy(() -> registry.alter(s, new AlterAttributeType(List.of("d"), "e",
          "ROW(x INT WITH ('avro.aliases' = 'y'), y INT WITH ('avro.aliases' = 'x'))"), then))
          .isInstanceOf(TypeRefusedException.class)
          .hasMessageMatching("Property avro.aliases of attribute d\\.e\\.[xy] cannot be set: "
              + ".*");
    }
  }

  // A number a statement gave a member of a MAP's union key stays its own when the MAP is given
  // a type again, and no new member takes it.
  @Test
  void aMapsUnionKeyKeepsTheNumbersTheStatementGave() {
    create("nmk", SchemaType.PROTOBUF, "(id INT NOT NULL, r ROW(m MAP<UNION(k INT), STRING>))");
    registry.alter("nmk",
        new AlterAttributeType(R, "m", "MAP<UNION(k INT, k2 STRING), STRING>"),
        new AlterAttributeType(R, "m", "MAP<UNION(k INT, k2 STRING WITH "
            + "('protobuf.field.number' = '3'), k3 BIGINT), STRING>"));
    assertThat(version("nmk")).isEqualTo(2);
  }
  // A bracketed reference in such a CHECK is read whole: it blocks only what is below it.
  @Test
  void aBracketedReferenceInAComputedRowBlocksOnlyBelowIt() {
    create("nbw", SchemaType.AVRO, "(id INT NOT NULL, r ROW(s ROW(a INT, b INT), z INT), "
        + "CONSTRAINT c CHECK ((COALESCE((r).s, (r).s)).a > 0))");
    registry.alter("nbw", new DropAttribute(R, "z", false));
    assertThatThrownBy(() -> registry.alter("nbw",
        new DropAttribute(List.of("r", "s"), "b", false)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageContaining("constraint c, which reads attribute r.s through an expression");
  }

  // A referred type a reference has from its own reference is named by the subject declaring it.
  @Test
  void aTypeReferredThroughAReferenceIsNamedByItsSubject() throws Exception {
    String leaf = "{\"type\":\"record\",\"name\":\"Leaf\",\"namespace\":\"ns\","
        + "\"fields\":[{\"name\":\"x\",\"type\":\"int\"}]}";
    String mid = "{\"type\":\"record\",\"name\":\"Mid\",\"namespace\":\"ns\","
        + "\"fields\":[{\"name\":\"lf\",\"type\":\"ns.Leaf\"}]}";
    registry.client.register("tleaf", new AvroSchema(leaf));
    registry.client.register("tmid", new AvroSchema(mid,
        List.of(new SchemaReference("leafref", "tleaf", 1)), Map.of("leafref", leaf), null));
    String top = "{\"type\":\"record\",\"name\":\"Top\",\"namespace\":\"ns\",\"fields\":["
        + "{\"name\":\"id\",\"type\":\"int\"},{\"name\":\"m\",\"type\":\"ns.Mid\"},"
        + "{\"name\":\"lf\",\"type\":\"ns.Leaf\"}]}";
    Map<String, String> resolved = new LinkedHashMap<>();
    resolved.put("leafref", leaf);
    resolved.put("midref", mid);
    registry.client.register("ttop", new AvroSchema(top,
        List.of(new SchemaReference("midref", "tmid", 1)), resolved, null));
    assertThatThrownBy(() -> registry.alter("ttop", new AddAttribute(List.of("lf"), "c", "INT",
        null)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Attribute lf of type ttop is of type tleaf, whose attributes are altered as "
            + "that type's");
  }
  // An alias a statement gives that names another attribute beside it, then or by the end of
  // the statement, is refused, at the top as within.
  @Test
  void anAliasGivenThatNamesAnotherAttributeIsRefused() {
    create("nan2", SchemaType.AVRO, BODY);
    assertThatThrownBy(() -> registry.alter("nan2",
        new AddAttribute(R, "y", "INT WITH ('avro.aliases' = 'q')", null),
        new AddAttribute(R, "q", "INT", null)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Attribute r.y cannot have the alias q: it names another attribute beside "
            + "it, whose data Avro would read as this one's; give it another alias, or none");
    assertThatThrownBy(() -> registry.alter("nan2",
        new AddAttribute(R, "y", "INT WITH ('avro.aliases' = 'a')", null)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageStartingWith("Attribute r.y cannot have the alias a:");
    assertThatThrownBy(() -> registry.alter("nan2",
        new AddAttribute("y", "INT WITH ('avro.aliases' = 'r')")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageStartingWith("Attribute y cannot have the alias r:");
    assertThat(version("nan2")).isEqualTo(1);
  }

  // A union given a type twice in one statement keeps the numbers the first gave its branches,
  // and no new branch takes one: at the top as within.
  @Test
  void aUnionGivenATypeTwiceKeepsTheNumbersTheFirstGave() {
    create("nut", SchemaType.PROTOBUF, "(id INT NOT NULL, mv MAP<STRING, UNION(vi INT, "
        + "vs STRING)>, lu ARRAY<UNION(p INT, q STRING)>, r ROW(a INT, u UNION(x INT, y STRING)))");
    registry.alter("nut",
        new AlterAttributeType("mv", "MAP<STRING, UNION(vi INT, vs STRING, vb BOOLEAN)>"),
        new AlterAttributeType("mv", "MAP<STRING, UNION(vi INT, vs STRING, vb BOOLEAN, "
            + "vd DOUBLE)>"),
        new AlterAttributeType("lu", "ARRAY<UNION(p INT, q STRING, b BOOLEAN)>"),
        new AlterAttributeType("lu", "ARRAY<UNION(p INT, q STRING, b BOOLEAN, d DOUBLE)>"),
        new AlterAttributeType("r", "ROW(a INT, u UNION(x INT, y STRING, b BOOLEAN))"),
        new AlterAttributeType("r", "ROW(a INT, u UNION(x INT, y STRING, b BOOLEAN, "
            + "d DOUBLE))"));
    assertThat(version("nut")).isEqualTo(2);
  }

  // A ROW read only in a CASE condition of such a CHECK is free: its references are followed.
  @Test
  void aCaseConditionDoesNotBlockWhatIsBelowIt() {
    create("ncc", SchemaType.AVRO, "(id INT NOT NULL, s ROW(t ROW(a INT, b INT), z INT), "
        + "q ROW(a INT, b INT), "
        + "CONSTRAINT k CHECK ((CASE WHEN s.t IS NOT NULL THEN q ELSE q END).b > 0))");
    registry.alter("ncc", new DropAttribute(List.of("s", "t"), "b", false));
    assertThatThrownBy(() -> registry.alter("ncc", new DropAttribute(List.of("q"), "a", false)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageContaining("constraint k, which reads attribute q through an expression");
  }

  // Under a renamed holder, a new Avro record whose name a renamed one has is refused: the
  // writer cannot tell which of the two is stored, and a stored record keeps its name.
  @Test
  void aRecordAddedUnderARenamedHolderClashingIsRefused() throws Exception {
    create("nrh", SchemaType.AVRO, "(id INT NOT NULL, r ROW(x INT, s ROW(a INT)))");
    registry.alter("nrh", new RenameAttribute("r", "r2"),
        new RenameAttribute(List.of("r2"), "s", "s2"));
    assertThatThrownBy(() -> registry.alter("nrh",
        new AddAttribute(List.of("r2"), "s", "ROW(z INT)", null)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageContaining("Avro type name 'nrh_r_s' is used for two different types");
    assertThat(record("nrh", "r2", "s2")).isEqualTo("nrh_r_s");
  }

  // A record two attributes share keeps its name under a renamed holder: a change to one of them
  // is refused, not made by renaming the other's stored record.
  @Test
  void aSharedStoredRecordIsNotRenamed() throws Exception {
    create("nsr", SchemaType.AVRO, "(id INT NOT NULL, r ROW(s ROW(a INT)), r_s ROW(a INT))");
    registry.alter("nsr", new RenameAttribute("r", "r2"));
    registry.alter("nsr", new RenameAttribute("r_s", "q"));
    assertThatThrownBy(() -> registry.alter("nsr",
        new AddAttribute(List.of("q"), "c", "INT", null)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageContaining("is used for two different types");
    assertThat(record("nsr", "r2", "s")).isEqualTo("nsr_r_s");
  }

  // A member named as a collection's part is a member: in a path refusals tell, and where it
  // is dropped before its holder is given a collection type.
  @ParameterizedTest
  @EnumSource(value = SchemaType.class, names = {"AVRO", "PROTOBUF"})
  void aMemberNamedAsAPartIsAMember(SchemaType format) {
    create("nme", format, "(id INT NOT NULL, r ROW(element ROW(x INT, y INT), z INT))");
    assertThatThrownBy(() -> registry.alter("nme",
        new DropAttribute(List.of("r", "element"), "nope", false)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Type nme has no attribute r.`element`.nope");
    registry.alter("nme", new DropAttribute(List.of("r", "element"), "x", false),
        new AlterAttributeType("r", "ARRAY<ROW(x INT)>"));
    assertThat(at("nme", "r").getType()).isEqualTo(Schema.Type.ARRAY);
  }

  // A referred type in a context of its own is named by that context too.
  @Test
  void aReferredTypeInAContextIsNamedByIt() {
    registry.create(":.c2:ot", "ot", SchemaType.AVRO, BodyKind.STRUCT, "(x INT)");
    registry.create(":.c2:tt", "tt", SchemaType.AVRO, BodyKind.STRUCT, "(z INT, o ot)");
    assertThatThrownBy(() -> registry.alter(":.c2:tt", new AddAttribute(List.of("o"), "y",
        "INT", null)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Attribute o of type :.c2:tt is of type :.c2:ot, whose attributes are "
            + "altered as that type's");
  }
  // A Protobuf MAP's union key and value are oneofs of its entry message: a branch added, which
  // makes their numbers recorded, keeps the provenance ids of those there.
  @Test
  void aMapOfUnionsGivenABranchKeepsItsMembers() throws Exception {
    create("nmu", SchemaType.PROTOBUF, "(id INT NOT NULL, "
        + "mu MAP<UNION(ki INT, ks STRING), UNION(vi INT, vs STRING)>, "
        + "mv MAP<STRING, UNION(a INT, b STRING, c BOOLEAN)>)");
    String k = AlterAction.KEY;
    String v = AlterAction.VALUE;
    List<Integer> was = List.of(pid("nmu", "mu", k, "ki"), pid("nmu", "mu", k, "ks"),
        pid("nmu", "mu", v, "vi"), pid("nmu", "mu", v, "vs"), pid("nmu", "mv", v, "a"),
        pid("nmu", "mv", v, "c"));
    registry.alter("nmu", new AlterAttributeType("mu",
        "MAP<UNION(ki INT, ks STRING, kb BOOLEAN), UNION(vi INT, vs STRING)>"),
        new AlterAttributeType("mv", "MAP<STRING, UNION(a INT, c BOOLEAN)>"));
    assertThat(List.of(pid("nmu", "mu", k, "ki"), pid("nmu", "mu", k, "ks"),
        pid("nmu", "mu", v, "vi"), pid("nmu", "mu", v, "vs"), pid("nmu", "mv", v, "a"),
        pid("nmu", "mv", v, "c"))).isEqualTo(was);
  }
  // An alias given to an attribute added in the place of a renamed one is judged as given: it
  // has no history of the one it replaces.
  @Test
  void anAliasGivenToAnAttributeAddedInARenamedOnesPlaceIsJudged() {
    create("nap", SchemaType.AVRO,
        "(id INT NOT NULL, r ROW(a INT WITH ('avro.aliases' = 'x'), c INT))");
    assertThatThrownBy(() -> registry.alter("nap", new RenameAttribute(R, "a", "z"),
        new AddAttribute(R, "a", "INT WITH ('avro.aliases' = 'x')", null),
        new AddAttribute(R, "x", "INT", null)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageStartingWith("Attribute r.a cannot have the alias x:");
  }

  // A union's branch dropped is not given back in the statement, by whatever route, as a ROW's
  // attribute is not.
  @ParameterizedTest
  @EnumSource(value = SchemaType.class, names = {"AVRO", "PROTOBUF"})
  void aUnionBranchDroppedIsNotGivenBack(SchemaType format) {
    create("nub", format, "(id INT NOT NULL, u UNION(x INT, y STRING), "
        + "r ROW(a INT, v UNION(x INT, y STRING)))");
    String branch = " is dropped by this statement, so its name cannot be given to another "
        + "branch in it; use two statements";
    assertThatThrownBy(() -> registry.alter("nub", new AlterAttributeType("u", "UNION(x INT)"),
        new AlterAttributeType("u", "UNION(x INT, y STRING)")))
        .isInstanceOf(TypeRefusedException.class).hasMessage("Branch y of attribute u" + branch);
    assertThatThrownBy(() -> registry.alter("nub", new AlterAttributeType("u", "INT"),
        new AlterAttributeType("u", "UNION(x INT, y STRING)")))
        .isInstanceOf(TypeRefusedException.class).hasMessage("Branch x of attribute u" + branch);
    assertThatThrownBy(() -> registry.alter("nub", new AlterAttributeType(R, "v", "UNION(x INT)"),
        new AlterAttributeType(R, "v", "UNION(x INT, y STRING)")))
        .isInstanceOf(TypeRefusedException.class).hasMessage("Branch y of attribute r.v" + branch);
    assertThat(version("nub")).isEqualTo(1);
  }

  // A Protobuf number refused within a collection given anew is told by the collection's part.
  @Test
  void aNumberRefusedWithinACollectionIsToldByThePart() {
    create("nnp", SchemaType.PROTOBUF, "(id INT NOT NULL, l ARRAY<ROW(x INT, y INT)>)");
    assertThatThrownBy(() -> registry.alter("nnp", new AlterAttributeType("l",
        "ARRAY<ROW(x INT, y INT WITH ('protobuf.field.number' = '1'))>")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageStartingWith("Attribute l.element.y cannot be given the Protobuf field "
            + "number 1");
  }

  // Two attributes within a ROW swapped back in one statement are refused with the three
  // statements that do it, as the type's own are.
  @Test
  void aSwapBackWithinSaysHowToDoIt() {
    create("nsb", SchemaType.AVRO, "(id INT NOT NULL, r ROW(x INT, y INT))");
    AlterAction[] swap = {new RenameAttribute(R, "x", "t"), new RenameAttribute(R, "y", "x"),
        new RenameAttribute(R, "t", "y")};
    registry.alter("nsb", swap);
    assertThatThrownBy(() -> registry.alter("nsb", swap))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageEndingWith("the aliases of attribute r.x and attribute r.y already swap their "
            + "names, so they "
            + "cannot be swapped back in one statement; swap them in three: RENAME ATTRIBUTE "
            + "r.x TO x_tmp, then RENAME ATTRIBUTE r.y TO x, then RENAME ATTRIBUTE r.x_tmp TO y");
  }
  // A kind change and then a type that keeps the names the change made gives none back.
  @ParameterizedTest
  @EnumSource(value = SchemaType.class, names = {"AVRO", "PROTOBUF"})
  void aKindChangeThenATypeKeepingItsNames(SchemaType format) {
    create("nkk", format, "(id INT NOT NULL, u UNION(x INT, y STRING))");
    registry.alter("nkk", new AlterAttributeType("u", "ROW(x INT, y STRING)"),
        new AlterAttributeType("u", "ROW(x INT, y STRING, z INT)"));
    assertThat(names("nkk", "u")).containsExactly("x", "y", "z");
  }

  // A property of the package's own is no statement's to set.
  @Test
  void aPropertyOfThePackagesOwnIsRefused() {
    create("nip", SchemaType.PROTOBUF, "(id INT NOT NULL, r ROW(a INT, b INT))");
    assertThatThrownBy(() -> registry.alter("nip", new AlterAttributeType("r",
        "ROW(a INT WITH ('\u0001made.before' = 'true', 'protobuf.field.number' = '99'), b INT)")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Property \\u0001made.before cannot be set: it is no format's, and kept for "
            + "the statement's own use");
  }

  // An alias given that another attribute beside it has, or that names one the statement drops
  // there, is refused; one written is read without the spaces around it.
  @Test
  void anAliasTakenOrDroppedBesideIsRefused() {
    create("nat", SchemaType.AVRO, "(id INT NOT NULL, r ROW(x INT, b INT), s ROW(a INT, b INT))");
    registry.alter("nat", new RenameAttribute(R, "x", "a"));
    assertThatThrownBy(() -> registry.alter("nat",
        new AddAttribute(R, "n", "INT WITH ('avro.aliases' = 'x')", null)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageStartingWith("Attribute r.n cannot have the alias x: another attribute beside "
            + "it has that name or alias");
    assertThatThrownBy(() -> registry.alter("nat", new AlterAttributeType("s",
        "ROW(a INT WITH ('avro.aliases' = 'b'))")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageStartingWith("Property avro.aliases of attribute s.a cannot be set");
    assertThatThrownBy(() -> registry.alter("nat",
        new AddAttribute(R, "y", "INT WITH ('avro.aliases' = 'p, q')", null)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Property avro.aliases of attribute r.y cannot be 'p, q': its aliases are "
            + "names, separated by commas with no space");
  }

  // The advice for a swap back within is told only where its statements run.
  @Test
  void aSwapBackWithinARenamedHolderGivesNoAdvice() {
    create("nsh", SchemaType.AVRO, "(id INT NOT NULL, r ROW(x INT, y INT))");
    registry.alter("nsh", new RenameAttribute(R, "x", "t"), new RenameAttribute(R, "y", "x"),
        new RenameAttribute(R, "t", "y"));
    List<String> q = List.of("q");
    assertThatThrownBy(() -> registry.alter("nsh", new RenameAttribute("r", "q"),
        new RenameAttribute(q, "x", "t"), new RenameAttribute(q, "y", "x"),
        new RenameAttribute(q, "t", "y")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageNotContaining("swap them in three");
  }

  // A branch of a union in a collection is told as the collection's part's.
  @Test
  void aBranchInACollectionIsToldByThePart() {
    create("nbp", SchemaType.PROTOBUF, "(id INT NOT NULL, lu ARRAY<UNION(a INT, b STRING)>)");
    assertThatThrownBy(() -> registry.alter("nbp", new AlterAttributeType("lu",
        "ARRAY<UNION(a INT WITH ('protobuf.field.number' = '2'), b STRING)>")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageStartingWith("Branch a of the elements of attribute lu cannot be given the "
            + "Protobuf field number 2");
  }
  // A property of the package's own is refused in a type created too, and so over its dropped
  // versions, where it would be read.
  @Test
  void aPropertyOfThePackagesOwnIsRefusedInATypeCreated() {
    assertThatThrownBy(() -> create("nic", SchemaType.PROTOBUF,
        "(a INT WITH ('\u0001made.before' = 'true', 'protobuf.field.number' = '2'))"))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageStartingWith("Property \\u0001made.before cannot be set");
  }

  // A kind change and back in one statement gives the stored names back: refused, so that no
  // member is numbered anew.
  @Test
  void aKindChangeAndBackIsRefused() {
    create("nkb", SchemaType.PROTOBUF, "(id INT NOT NULL, u UNION(x INT, y STRING))");
    assertThatThrownBy(() -> registry.alter("nkb",
        new AlterAttributeType("u", "ROW(x INT, y STRING)"),
        new AlterAttributeType("u", "UNION(x INT, y STRING)")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageContaining("is dropped by this statement");
  }

  // An alias given that an attribute had in the version edited, dropped or keeping another, is
  // refused: Avro would read that attribute's data by it.
  @Test
  void anAliasStoredBesideIsRefused() {
    create("nas2", SchemaType.AVRO, "(id INT NOT NULL, r ROW(x INT, b INT), s ROW(x INT, c INT))");
    registry.alter("nas2", new RenameAttribute(R, "x", "a"),
        new RenameAttribute(List.of("s"), "x", "a"));
    assertThatThrownBy(() -> registry.alter("nas2", new DropAttribute(R, "a", false),
        new AddAttribute(R, "n", "INT WITH ('avro.aliases' = 'x')", null)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageStartingWith("Attribute r.n cannot have the alias x:");
    // A member it keeps takes no aliases from a type given anew, as one of the type's own.
    assertThatThrownBy(() -> registry.alter("nas2", new AlterAttributeType("s",
        "ROW(a INT, c INT WITH ('avro.aliases' = 'x'))")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageStartingWith("Property avro.aliases of attribute s.c cannot be set");
  }

  // A ROW given anew keeps the aliases the members it keeps had.
  @Test
  void aRowGivenAnewKeepsItsMembersAliases() {
    create("nka", SchemaType.AVRO, "(id INT NOT NULL, r ROW(x INT, c INT))");
    registry.alter("nka", new RenameAttribute(R, "x", "a"));
    registry.alter("nka", new AlterAttributeType("r", "ROW(a INT, c INT, d INT)"));
    assertThat(at("nka", "r").getField("a").getAliases()).containsExactly("x");
  }

  // An alias that names a union's branch a kind change removed names no attribute beside.
  @Test
  void anAliasOfABranchAKindChangeRemovedIsKept() {
    create("nab", SchemaType.AVRO, "(id INT NOT NULL, u UNION(x INT, y STRING))");
    registry.alter("nab",
        new AlterAttributeType("u", "ROW(x INT, z STRING WITH ('avro.aliases' = 'y'))"));
    assertThat(at("nab", "u").getField("z").getAliases()).containsExactly("y");
  }

  // Such a CHECK through a macro's variable blocks only what is below what it reads there.
  @Test
  void aCheckThroughAVariableBlocksOnlyBelowWhatItReads() {
    create("ncv", SchemaType.AVRO, "(id INT NOT NULL, l ARRAY<ROW(s ROW(a INT, b INT), z INT)>, "
        + "CONSTRAINT c CHECK (EVERY(l, e, (COALESCE(e.s, e.s)).a > 0)))");
    registry.alter("ncv", new DropAttribute(L, "z", false));
    assertThatThrownBy(() -> registry.alter("ncv",
        new DropAttribute(List.of("l", AlterAction.ELEMENT, "s"), "b", false)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageContaining("which reads attribute l.element.s through an expression");
  }

  // A union's branch ROW is judged as any: an alias in it naming a member beside is refused.
  @Test
  void anAliasInAUnionsBranchIsJudged() {
    create("nau", SchemaType.AVRO, "(id INT NOT NULL, a INT)");
    assertThatThrownBy(() -> registry.alter("nau", new AddAttribute("u",
        "UNION(p ROW(x INT WITH ('avro.aliases' = 'y'), y INT), q STRING)")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageStartingWith("Attribute u.p.x cannot have the alias y:");
  }
  // A ROW made a UNION and a ROW again in one statement gives its members back: refused, as
  // two statements make them new.
  @ParameterizedTest
  @EnumSource(value = SchemaType.class, names = {"AVRO", "PROTOBUF"})
  void aRowMadeAUnionAndBackIsRefused(SchemaType format) {
    create("nru", format, "(id INT NOT NULL, d ROW(t ROW(b INT, c INT), z INT))");
    assertThatThrownBy(() -> registry.alter("nru",
        new AlterAttributeType(D, "t", "UNION(b INT, c INT)"),
        new AlterAttributeType(D, "t", "ROW(b INT, c INT)")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageStartingWith("Attribute d.t.b is dropped by this statement");
  }
  // A kind change and back below a union's branch is refused, as one below a ROW is.
  @Test
  void aKindChangeAndBackBelowABranchIsRefused() {
    create("nkr", SchemaType.PROTOBUF,
        "(id INT NOT NULL, u UNION(a UNION(p INT, q STRING), b INT))");
    assertThatThrownBy(() -> registry.alter("nkr",
        new AlterAttributeType("u", "UNION(a ROW(p INT, q STRING), b INT)"),
        new AlterAttributeType("u", "UNION(a UNION(p INT, q STRING), b INT)")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageContaining("is dropped by this statement");
  }

  // A kind change above the ROW that holds a name, as ARRAY to MULTISET, then a type keeping
  // the names it made, gives none back.
  @ParameterizedTest
  @EnumSource(value = SchemaType.class, names = {"AVRO", "JSON"})
  void aKindChangeAboveTheRowThenATypeKeepingItsNames(SchemaType format) {
    create("nka2", format, "(id INT NOT NULL, l ARRAY<ROW(a INT, b INT)>)");
    registry.alter("nka2", new AlterAttributeType("l", "MULTISET<ROW(a INT, b INT)>"),
        new AlterAttributeType("l", "MULTISET<ROW(a INT, b INT, c INT)>"));
    assertThat(names("nka2", "l", AlterAction.ELEMENT)).containsExactly("a", "b", "c");
  }

  // A name a kind change removed is given back under the new kind by ADD or RENAME, as by a type.
  @Test
  void aNameIsGivenBackUnderTheNewKindByAddOrRename() {
    create("nnk", SchemaType.PROTOBUF,
        "(id INT NOT NULL, u ROW(v UNION(a INT, b STRING)))");
    registry.alter("nnk", new AlterAttributeType(List.of("u"), "v", "ROW(a INT)"),
        new AddAttribute(List.of("u", "v"), "b", "STRING", null));
    assertThat(names("nnk", "u", "v")).containsExactly("a", "b");
  }

  // Below what changes kind every name is new: one dropped there is given, a branch now.
  @Test
  void aNameDroppedIsGivenUnderAChangedKind() {
    create("ndw", SchemaType.AVRO, "(id INT NOT NULL, r ROW(s ROW(a INT, b INT)))");
    registry.alter("ndw", new DropAttribute(List.of("r", "s"), "b", false),
        new AlterAttributeType(R, "s", "UNION(a INT, b BOOLEAN)"));
    assertThat(at("ndw", "r", "s").getType()).isEqualTo(Schema.Type.UNION);
  }

  // An alias that names a union's branch the statement made names no attribute beside.
  @Test
  void anAliasOfABranchTheStatementMadeIsKept() {
    create("nam2", SchemaType.AVRO, "(id INT NOT NULL, r ROW(x INT))");
    registry.alter("nam2", new AlterAttributeType("r", "UNION(c INT, d STRING)"),
        new AlterAttributeType("r", "ROW(e INT WITH ('avro.aliases' = 'c'))"));
    assertThat(at("nam2", "r").getField("e").getAliases()).containsExactly("c");
  }

  // An alias holds no space anywhere, and a refused one is told by its attribute's path.
  @Test
  void anAliasWithASpaceIsToldByItsPath() {
    create("nsp", SchemaType.AVRO, "(id INT NOT NULL, r ROW(a INT, s ROW(a INT)))");
    assertThatThrownBy(() -> registry.alter("nsp",
        new AddAttribute(R, "y", "INT WITH ('avro.aliases' = 'p q')", null)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageStartingWith("Property avro.aliases of attribute r.y cannot be 'p q'");
    assertThatThrownBy(() -> registry.alter("nsp", new AlterAttributeType("r",
        "ROW(a INT, s ROW(a INT WITH ('avro.aliases' = ' q')))")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageStartingWith("Property avro.aliases of attribute r.s.a cannot be ' q'");
  }

  // A type given anew keeps a member's stored aliases; another list for them is refused.
  @Test
  void aTypeGivenAnewDoesNotReplaceStoredAliases() {
    create("nra", SchemaType.AVRO, "(id INT NOT NULL, r ROW(x INT, c INT))");
    registry.alter("nra", new RenameAttribute(R, "x", "a"));
    assertThatThrownBy(() -> registry.alter("nra", new AlterAttributeType("r",
        "ROW(a INT WITH ('avro.aliases' = 'v'), c INT)")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Property avro.aliases of attribute r.a cannot be set: it is how the AVRO "
            + "format reads the attribute's existing data");
    registry.alter("nra", new AlterAttributeType("r",
        "ROW(a INT WITH ('avro.aliases' = 'x'), c INT, d INT)"));
    assertThat(at("nra", "r").getField("a").getAliases()).containsExactly("x");
  }
  // A kind change and back on an attribute of a named type is refused, as on one of its own.
  @Test
  void aKindChangeAndBackOfANamedTypeIsRefused() {
    create("njl", SchemaType.JSON, "(a INT, b INT)");
    create("njt", SchemaType.JSON, "(id INT NOT NULL, r njl)");
    assertThatThrownBy(() -> registry.alter("njt",
        new AlterAttributeType("r", "ROW(a INT, b INT)"),
        new AlterAttributeType("r", "UNION(a INT, b STRING)"),
        new AlterAttributeType("r", "ROW(a INT, b INT)")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageContaining("cannot be given in this statement, which changes attribute r "
            + "from type njl");
  }
  // Another subject's type is not read for its attributes: within one an earlier action gave a
  // type in its place no name is given, by any route, nor is such a type given where a name
  // was dropped; each alone is a change.
  @Test
  void aReferredTypesMembersAreNotGivenBack() throws Exception {
    create("njr", SchemaType.JSON, "(a INT, b STRING)");
    create("njs", SchemaType.JSON, "(id INT NOT NULL, r njr, q ROW(a INT, b STRING))");
    assertThatThrownBy(() -> registry.alter("njs",
        new AlterAttributeType("r", "UNION(a INT, b STRING)"),
        new AlterAttributeType("r", "ROW(a INT, b STRING)")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Attribute r.a cannot be given in this statement, which changes attribute r "
            + "from type njr: that type is not read for the names it had; use two statements");
    assertThatThrownBy(() -> registry.alter("njs", new DropAttribute(List.of("q"), "a", false),
        new AlterAttributeType("q", "njr")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Attribute q cannot be given type njr in this statement, which drops "
            + "attribute q.a: that type is not read for the names it has; use two statements");
    assertThatThrownBy(() -> registry.alter("njs",
        new AlterAttributeType("r", "ROW(a INT, b STRING)"),
        new AddAttribute(List.of("r"), "z", "INT", null)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageContaining("Attribute r.z cannot be given in this statement");
    registry.alter("njs", new AlterAttributeType("r", "ROW(a INT, b STRING, z INT)"));
    assertThat(pid("njs", "r", "a")).isEqualTo(pid("njs", true, "r", "a"));
  }

  // A referred type's own names are its own: one written out as it is keeps every id, whatever
  // the referring type calls its references.
  @Test
  void aReferredTypeWrittenOutKeepsItsIds() throws Exception {
    create("nwt1", SchemaType.JSON, "(s ROW(a INT, b STRING))");
    create("nwu", SchemaType.JSON, "(x INT, y STRING)");
    create("nwt2", SchemaType.JSON, "(q nwt1, k INT)");
    create("nwp", SchemaType.JSON, "(id INT NOT NULL, v nwu, r nwt2, c INT)");
    registry.alter("nwp", new AlterAttributeType("r",
        "ROW(q ROW(s ROW(a INT, b STRING)), k INT)"));
    assertThat(pid("nwp", "r", "q", "s", "a")).isEqualTo(pid("nwp", true, "r", "q", "s", "a"));
  }

  // A name dropped from a ROW the statement made is not given back in it.
  @Test
  void aNameDroppedFromARowMadeIsNotGivenBack() {
    create("nmr", SchemaType.AVRO, "(id INT NOT NULL, r ROW(a INT))");
    assertThatThrownBy(() -> registry.alter("nmr", new AddAttribute("z", "ROW(p INT, q INT)"),
        new DropAttribute(List.of("z"), "q", false),
        new AddAttribute(List.of("z"), "q", "STRING", null)))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Attribute z.q is dropped by this statement, so its name cannot be given to "
            + "another attribute in it; use two statements");
  }

  // A Protobuf column made a UNION and given its kind back in one statement keeps its number,
  // as one within a ROW does: a statement is the change it makes.
  @Test
  void aColumnGivenItsKindBackKeepsItsNumber() throws Exception {
    create("nnb", SchemaType.PROTOBUF, "(id INT NOT NULL, c INT, x ROW(m MULTISET<INT>))");
    int c = pid("nnb", "c");
    registry.alter("nnb", new AlterAttributeType("c", "UNION(a INT, b INT)"),
        new AlterAttributeType("c", "INT"));
    assertThat(pid("nnb", "c")).isEqualTo(c);
    assertThat(((ProtobufSchema) registry.schema("nnb")).toDescriptor().findFieldByName("c")
        .getNumber()).isEqualTo(2);
    // A multiset the statement made from a ROW is given a type again in it.
    create("nnm", SchemaType.PROTOBUF, "(id INT NOT NULL, x ROW(a INT, b INT, c INT))");
    registry.alter("nnm", new AlterAttributeType("x", "MULTISET<INT>"),
        new AlterAttributeType("x", "MULTISET<BIGINT>"));
    assertThat(at("nnm", "x").getType()).isEqualTo(Schema.Type.MULTISET);
  }

  // A stored alias list said again in another order is kept as written; at the top as within.
  @Test
  void anAliasListSaidInAnotherOrderIsKept() {
    create("nao", SchemaType.AVRO, "(id INT NOT NULL, r ROW(x INT, c INT), y INT)");
    registry.alter("nao", new RenameAttribute(R, "x", "x2"), new RenameAttribute("y", "y2"));
    registry.alter("nao", new RenameAttribute(R, "x2", "a"), new RenameAttribute("y2", "b"));
    int v = version("nao");
    registry.alter("nao", new AlterAttributeType("r",
        "ROW(a INT WITH ('avro.aliases' = 'x2,x'), c INT)"));
    assertThat(version("nao")).isEqualTo(v);
    registry.alter("nao", new AlterAction.SetAttributeWith("b",
        Map.of("avro.aliases", "y2,y")));
    assertThat(version("nao")).isEqualTo(v);
  }

  // A top-level UNION given a type twice in one statement keeps the numbers the first gave the
  // branches it added, as two statements and one within a ROW do.
  @Test
  void aTopLevelUnionRetypedTwiceKeepsTheFirstNumbers() {
    String type = "(id INT NOT NULL, n INT, u UNION(x INT, y STRING))";
    create("ntu", SchemaType.PROTOBUF, type);
    registry.alter("ntu", new AlterAttributeType("u", "UNION(x INT, y STRING, z BOOLEAN)"),
        new AlterAttributeType("u", "UNION(x INT, y STRING, z BOOLEAN, q DOUBLE)"));
    create("ntu2", SchemaType.PROTOBUF, type);
    registry.alter("ntu2", new AlterAttributeType("u", "UNION(x INT, y STRING, z BOOLEAN)"));
    registry.alter("ntu2",
        new AlterAttributeType("u", "UNION(x INT, y STRING, z BOOLEAN, q DOUBLE)"));
    assertThat(((ProtobufSchema) registry.schema("ntu")).toDescriptor().getFields().stream()
        .map(f -> f.getName() + "=" + f.getNumber()).collect(Collectors.toList()))
        .isEqualTo(((ProtobufSchema) registry.schema("ntu2")).toDescriptor().getFields()
          .stream().map(f -> f.getName() + "=" + f.getNumber()).collect(Collectors.toList()));
  }

  // A column of another kind of collection keeps its number, so its rows are numbered above
  // those stored at the same place: a plain reader reads none of their values.
  @Test
  void aCollectionOfAnotherKindNumbersItsRowsAboveTheStoredOnes() {
    create("ncm", SchemaType.PROTOBUF, "(id INT NOT NULL, la ARRAY<ROW(a INT, b INT)>)");
    registry.alter("ncm", new DropAttribute(List.of("la", AlterAction.ELEMENT), "a", false));
    registry.alter("ncm", new AlterAttributeType("la", "MULTISET<ROW(b INT, c INT)>"));
    Descriptor la = ((ProtobufSchema) registry.schema("ncm")).toDescriptor()
        .findFieldByName("la").getMessageType();
    Descriptor key = la.findFieldByName("value").getMessageType().findFieldByName("key")
        .getMessageType();
    assertThat(key.findFieldByName("b").getNumber()).isGreaterThan(2);
    assertThat(key.findFieldByName("c").getNumber()).isGreaterThan(2);
    // A map's keys made a multiset's elements: new, at the top as within a ROW.
    create("ncm2", SchemaType.PROTOBUF, "(id INT NOT NULL, mk MAP<ROW(a INT, b INT), INT>)");
    registry.alter("ncm2", new AlterAttributeType("mk", "MULTISET<ROW(b INT, c INT)>"));
    Descriptor keys = ((ProtobufSchema) registry.schema("ncm2")).toDescriptor()
        .findFieldByName("mk").getMessageType().findFieldByName("value").getMessageType()
        .findFieldByName("key").getMessageType();
    assertThat(keys.findFieldByName("b").getNumber()).isGreaterThan(2);
    assertThat(keys.findFieldByName("c").getNumber()).isGreaterThan(2);
  }

  // SET DATA TYPE keeps a member's aliases as a type given an attribute does: said again or
  // left out, never changed.
  @Test
  void setDataTypeKeepsAMembersAliases() {
    registry.create("nsd", SchemaType.AVRO, BodyKind.OTHER,
        "ARRAY<ROW(a INT WITH ('avro.aliases' = 'x,y'), b INT)>");
    int v = version("nsd");
    registry.alter("nsd", new AlterAction.SetDataType("ARRAY<ROW(a INT, b INT)>"));
    registry.alter("nsd", new AlterAction.SetDataType(
        "ARRAY<ROW(a INT WITH ('avro.aliases' = 'y,x'), b INT)>"));
    assertThat(version("nsd")).isEqualTo(v);
    assertThatThrownBy(() -> registry.alter("nsd", new AlterAction.SetDataType(
        "ARRAY<ROW(a INT WITH ('avro.aliases' = 'q'), b INT)>")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Property avro.aliases of attribute element.a cannot be set: it is how the "
            + "AVRO format reads the attribute's existing data");
    assertThatThrownBy(() -> registry.alter("nsd", new AlterAction.SetDataType(
        "ARRAY<ROW(a INT, b INT WITH ('avro.aliases' = 'q'))>")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageContaining("avro.aliases of attribute element.b cannot be set");
    registry.alter("nsd", new AlterAction.SetDataType("ARRAY<ROW(a INT, b INT, c INT)>"));
    assertThat(at("nsd", AlterAction.ELEMENT).getField("a").getAliases())
        .containsExactly("x", "y");
  }

  // An alias list said again with the attribute's own name, which a rename and back left among
  // them, says what it has.
  @Test
  void anAliasListWithItsOwnNameSaysWhatItHas() {
    create("non", SchemaType.AVRO, "(id INT NOT NULL, c INT WITH ('avro.aliases' = 'p,q'))");
    registry.alter("non", new RenameAttribute("c", "d"), new RenameAttribute("d", "c"));
    int v = version("non");
    registry.alter("non", new AlterAction.SetAttributeWith("c",
        Map.of("avro.aliases", "p,q")));
    registry.alter("non", new AlterAction.SetAttributeWith("c",
        Map.of("avro.aliases", "q,p,c")));
    assertThat(version("non")).isEqualTo(v);
  }

  // A member an earlier action of the statement made keeps the number it gave it: one said
  // anew is that one or refused, at the top as within a ROW.
  @Test
  void aMemberMadeKeepsItsNumber() {
    String fields = "(id INT NOT NULL, r ROW(a INT, b INT), u UNION(x INT, y STRING))";
    create("nkn", SchemaType.PROTOBUF, fields);
    assertThatThrownBy(() -> registry.alter("nkn", new AddAttribute(R, "z", "INT", null),
        new DropAttribute(R, "b", false),
        new AlterAttributeType("r", "ROW(a INT, z INT WITH ('protobuf.field.number' = '2'))")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("Attribute r.z cannot be given the Protobuf field number 2: this statement "
            + "numbered it 3; give it none");
    assertThatThrownBy(() -> registry.alter("nkn",
        new AlterAttributeType("u", "UNION(x INT, z BOOLEAN)"),
        new AlterAttributeType("u", "UNION(x INT, z BOOLEAN WITH "
          + "('protobuf.field.number' = '4'))")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageStartingWith("Branch z of attribute u cannot be given the Protobuf field "
            + "number 4: this statement numbered it");
    // A number said within an added ROW stays when the ROW is given a type again.
    registry.alter("nkn", new AddAttribute(R, "n",
        "ROW(n1 INT WITH ('protobuf.field.number' = '9'), n2 INT)", null),
        new AlterAttributeType("r", "ROW(a INT, b INT, n ROW(n1 BIGINT, n2 INT))"));
    assertThat(((ProtobufSchema) registry.schema("nkn")).toDescriptor().findFieldByName("r")
        .getMessageType().findFieldByName("n").getMessageType().findFieldByName("n1")
        .getNumber()).isEqualTo(9);
  }

  // A top-level UNION given a type twice around another action is numbered as in separate
  // statements, and one the statement added too.
  @Test
  void aTopLevelUnionRetypedAroundAnAddKeepsItsNumbers() {
    String type = "(id INT NOT NULL, n INT, u UNION(x INT, y STRING))";
    create("nua", SchemaType.PROTOBUF, type);
    registry.alter("nua", new AlterAttributeType("u", "UNION(x INT, y STRING, z BOOLEAN)"),
        new AddAttribute("c2", "INT"),
        new AlterAttributeType("u", "UNION(x INT, y STRING, z BOOLEAN, q DOUBLE)"),
        new AddAttribute("u2", "UNION(i INT, j INT)"),
        new AlterAttributeType("u2", "UNION(i INT, j INT, k INT)"));
    create("nua2", SchemaType.PROTOBUF, type);
    registry.alter("nua2", new AlterAttributeType("u", "UNION(x INT, y STRING, z BOOLEAN)"));
    registry.alter("nua2", new AddAttribute("c2", "INT"));
    registry.alter("nua2",
        new AlterAttributeType("u", "UNION(x INT, y STRING, z BOOLEAN, q DOUBLE)"));
    registry.alter("nua2", new AddAttribute("u2", "UNION(i INT, j INT)"));
    registry.alter("nua2", new AlterAttributeType("u2", "UNION(i INT, j INT, k INT)"));
    assertThat(((ProtobufSchema) registry.schema("nua")).toDescriptor().getFields().stream()
        .map(f -> f.getName() + "=" + f.getNumber()).collect(Collectors.toList()))
        .isEqualTo(((ProtobufSchema) registry.schema("nua2")).toDescriptor().getFields()
          .stream().map(f -> f.getName() + "=" + f.getNumber()).collect(Collectors.toList()));
  }

  // What an action gave a type in place of another subject's is followed through a rename:
  // the attribute renamed keeps it, and one added under the old name is new.
  @Test
  void aReferredTypeReplacedIsFollowedThroughARename() {
    create("nrt", SchemaType.AVRO, "(a INT, b STRING)");
    create("nrp", SchemaType.AVRO, "(id INT NOT NULL, r nrt, c INT)");
    assertThatThrownBy(() -> registry.alter("nrp",
        new AlterAttributeType("r", "UNION(a INT, b STRING)"), new RenameAttribute("r", "r2"),
        new AlterAttributeType("r2", "nrt")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageContaining("which changes attribute r2 from type nrt");
    int v = version("nrp");
    registry.alter("nrp", new AlterAttributeType("r", "INT"), new RenameAttribute("r", "r2"),
        new AddAttribute("r", "ROW(x INT)"), new AddAttribute(R, "y", "INT", null));
    assertThat(version("nrp")).isEqualTo(v + 1);
  }

  // A referred type given below what an action changed from another is refused, and a referred
  // union is no ROW: a type given back as a union is refused as a ROW would be.
  @Test
  void aReferredTypeGivenBelowOrAsAUnionIsRefused() {
    create("nbt1", SchemaType.JSON, "(a INT, b STRING)");
    create("nbt2", SchemaType.JSON, "(s nbt1, k INT)");
    create("nbp", SchemaType.JSON, "(id INT NOT NULL, q nbt2, c INT)");
    for (String first : List.of("ROW(s ROW(b STRING), k INT)",
        "ROW(s UNION(a INT, b STRING), k INT)")) {
      assertThatThrownBy(() -> registry.alter("nbp", new AlterAttributeType("q", first),
          new AlterAttributeType("q", "ROW(s nbt1, k INT)")))
          .isInstanceOf(TypeRefusedException.class)
          .hasMessage("Attribute q.s cannot be given type nbt1 in this statement, which changes "
              + "attribute q from type nbt2: that type is not read for the names it has; use "
              + "two statements");
    }
    registry.create("nbu", SchemaType.JSON, BodyKind.OTHER, "UNION(a INT, b STRING)");
    create("nbv", SchemaType.JSON, "(id INT NOT NULL, v nbu)");
    assertThatThrownBy(() -> registry.alter("nbv",
        new AlterAttributeType("v", "ROW(a INT, b STRING)"),
        new AlterAttributeType("v", "UNION(a INT, b STRING)")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageContaining("which changes attribute v from type nbu");
    // A collection is of another kind than any referred type: every name below it is new.
    int v = version("nbp");
    registry.alter("nbp", new AlterAttributeType("q", "ARRAY<ROW(a INT)>"),
        new AddAttribute(List.of("q", AlterAction.ELEMENT), "z", "INT", null));
    assertThat(version("nbp")).isEqualTo(v + 1);
  }

  // No property of the package's own is created on an enum's value or in a named type.
  @Test
  void aPropertyOfThePackagesOwnIsRefusedOnValuesAndNamedTypes() {
    assertThatThrownBy(() -> registry.create("nie", SchemaType.AVRO, BodyKind.STRUCT,
        "(id INT NOT NULL, e ENUM('A' WITH ('\u0001made.before' = 'true')))"))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageStartingWith("Property \\u0001made.before cannot be set");
    assertThatThrownBy(() -> registry.create("Nie", SchemaType.AVRO, BodyKind.STRUCT,
        "(a INT WITH ('\u0001made.before' = 'true'), next Nie)"))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageStartingWith("Property \\u0001made.before cannot be set");
  }

  // A field that was a union before the action, made in the statement or stored, is new to
  // the message: a number said for it is refused, at the top as within a ROW.
  @Test
  void aFieldThatWasAUnionTakesNoNumberSaid() {
    create("nfu", SchemaType.PROTOBUF,
        "(id INT NOT NULL, r ROW(a INT, b INT), w ROW(u UNION(x INT, y STRING), k INT))");
    assertThatThrownBy(() -> registry.alter("nfu",
        new AddAttribute(R, "z", "UNION(i INT, j STRING)", null),
        new DropAttribute(R, "b", false),
        new AlterAttributeType("r", "ROW(a INT, z INT WITH ('protobuf.field.number' = '2'))")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageStartingWith("Attribute r.z cannot be given the Protobuf field number 2");
    assertThatThrownBy(() -> registry.alter("nfu", new AlterAttributeType("w",
        "ROW(u INT WITH ('protobuf.field.number' = '1'), k INT)")))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessageStartingWith("Attribute w.u cannot be given the Protobuf field number 1");
  }

  // A column the statement added keeps the numbers said within it when given a type again.
  @Test
  void aColumnAddedKeepsItsNumbersWhenGivenATypeAgain() {
    create("nca", SchemaType.PROTOBUF, "(id INT NOT NULL, c INT)");
    registry.alter("nca", new AddAttribute("d", "ROW(p INT WITH ('protobuf.field.number' = '5'))"),
        new AlterAttributeType("d", "ROW(p INT WITH ('protobuf.field.number' = '5'), s INT)"));
    assertThat(((ProtobufSchema) registry.schema("nca")).toDescriptor().findFieldByName("d")
        .getMessageType().findFieldByName("p").getNumber()).isEqualTo(5);
    create("nca2", SchemaType.PROTOBUF, "(id INT NOT NULL, c INT)");
    registry.alter("nca2", new AddAttribute("d", "ROW(p INT WITH ('protobuf.field.number' = '5'))"),
        new AlterAttributeType("d", "ROW(p INT, s INT)"));
    assertThat(((ProtobufSchema) registry.schema("nca2")).toDescriptor().findFieldByName("d")
        .getMessageType().findFieldByName("p").getNumber()).isEqualTo(5);
  }

  // Only JSON names a union: in Avro and Protobuf a referred type made a union is of another
  // kind, and a union branch given then is new.
  @ParameterizedTest
  @EnumSource(value = SchemaType.class, names = {"AVRO", "PROTOBUF", "JSON"})
  void aReferredTypeMadeAUnionIsAnotherKindWhereNoUnionIsNamed(SchemaType format) {
    String s = "nru" + format.name().toLowerCase();
    create(s + "t", format, "(a INT, b STRING)");
    create(s, format, "(id INT NOT NULL, r " + s + "t, c INT)");
    Runnable alter = () -> registry.alter(s, new AlterAttributeType("r", "UNION(a INT, b STRING)"),
        new AlterAttributeType("r", "UNION(a INT, b STRING, z BOOLEAN)"));
    if (format == SchemaType.JSON) {
      assertThatThrownBy(alter::run).isInstanceOf(TypeRefusedException.class)
          .hasMessageContaining("use two statements");
    } else {
      int v = version(s);
      alter.run();
      assertThat(version(s)).isEqualTo(v + 1);
    }
  }

  // An attribute the statement added is new throughout: a referred type given it, or a name
  // given within it after one, is no name given back, at the top as within a ROW.
  @Test
  void anAttributeAddedTakesAReferredTypeAndNamesWithin() {
    create("naat", SchemaType.JSON, "(a INT)");
    List<List<AlterAction>> statements = List.of(
        List.of(new AddAttribute("d", "ROW(a INT, b STRING)"), new DropAttribute(List.of("d"),
            "b", false), new AlterAttributeType("d", "naat")),
        List.of(new AddAttribute("d", "ROW(a INT, b STRING)"),
            new AlterAttributeType("d", "ROW(a INT)"), new AlterAttributeType("d", "naat")),
        List.of(new AddAttribute(List.of("q"), "n", "ROW(a INT, b STRING)", null),
            new DropAttribute(List.of("q", "n"), "b", false),
            new AlterAttributeType(List.of("q"), "n", "naat")),
        List.of(new AddAttribute(List.of("q"), "n", "naat", null),
            new AlterAttributeType(List.of("q"), "n", "ROW(a INT, b STRING)"),
            new AddAttribute(List.of("q", "n"), "z", "INT", null)));
    for (List<AlterAction> actions : statements) {
      String s = "naa" + statements.indexOf(actions);
      create(s, SchemaType.JSON, "(id INT NOT NULL, c INT, q ROW(k INT))");
      int v = version(s);
      registry.alter(s, actions.toArray(new AlterAction[0]));
      assertThat(version(s)).isEqualTo(v + 1);
    }
  }

  // A column the statement added is numbered as one within a ROW is: none of the version edited
  // is its own, so it may be given a referred message in place of its own and back.
  @Test
  void aColumnAddedTakesAReferredMessageAndItsOwn() {
    create("npt", SchemaType.PROTOBUF, "(a INT, b STRING)");
    create("npp", SchemaType.PROTOBUF, "(id INT NOT NULL, c INT)");
    int v = version("npp");
    registry.alter("npp", new AddAttribute("n", "npt"),
        new AlterAttributeType("n", "ROW(a INT, b STRING)"));
    registry.alter("npp", new AddAttribute("m", "ROW(a INT)"), new AlterAttributeType("m", "npt"));
    assertThat(version("npp")).isEqualTo(v + 2);
  }

  // An attribute added and dropped in the statement leaves nothing a referred type given its
  // holder could give back. (Protobuf refuses a stored message given another's anyway.)
  @ParameterizedTest
  @EnumSource(value = SchemaType.class, names = {"AVRO", "JSON"})
  void anAttributeAddedAndDroppedLeavesNothingToGiveBack(SchemaType format) {
    String s = "nad" + format.name().toLowerCase();
    create(s + "t", format, "(a INT)");
    create(s, format, "(id INT NOT NULL, q ROW(k INT))");
    int v = version(s);
    registry.alter(s, new AddAttribute(List.of("q"), "n", s + "t", null),
        new AlterAttributeType(List.of("q"), "n", "ROW(a INT)"),
        new DropAttribute(List.of("q"), "n", false), new AlterAttributeType("q", s + "t"));
    assertThat(version(s)).isEqualTo(v + 1);
  }

  // A property has a key.
  @Test
  void aPropertyWithAnEmptyKeyIsRefused() {
    create("nek", SchemaType.AVRO, "(id INT NOT NULL, c INT)");
    assertThatThrownBy(() -> registry.alter("nek",
        new AlterAction.SetAttributeWith("c", Map.of("", "x"))))
        .isInstanceOf(TypeRefusedException.class)
        .hasMessage("A property cannot have an empty key");
  }
}
