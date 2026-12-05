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
import io.confluent.kafka.schemaregistry.client.rest.entities.ProvenanceField;
import io.confluent.kafka.schemaregistry.client.rest.entities.ProvenanceVersion;
import io.confluent.kafka.schemaregistry.protobuf.ProtobufSchema;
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
import java.util.List;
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
        default:
          steps.add(type.getFields().indexOf(type.getField(part)));
          type = type.getField(part).getSchema();
      }
    }
    List<ProvenanceVersion> versions = registry.client
        .getProvenanceByVersion(subject, "1", "latest", true).getVersions();
    for (ProvenanceField f : versions.get(versions.size() - 1).getFields()) {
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
        .hasMessage("Attribute m.key of type nr is not a ROW, so it has no attributes");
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
        .hasMessage("Attributes of JSON type nrj cannot be renamed, since JSON Schema has no "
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
        .hasMessage("Attribute r.z is renamed by this statement, so r cannot be given a type "
            + "in it: the type would say the attribute anew; use two statements");
    assertThat(version("nrf")).isEqualTo(1);
    // The attribute that holds it renamed too, in either order.
    registry.alter("nrf", new RenameAttribute(R, "a", "z"), new RenameAttribute("r", "r2"),
        new RenameAttribute(List.of("r2"), "b", "y"));
    assertThat(names("nrf", "r2")).containsExactly("z", "y");
  }
}
