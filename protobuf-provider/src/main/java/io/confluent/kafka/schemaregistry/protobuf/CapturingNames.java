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

package io.confluent.kafka.schemaregistry.protobuf;

import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.EnumDescriptorProto;
import com.google.protobuf.DescriptorProtos.EnumValueDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.MethodDescriptorProto;
import com.google.protobuf.DescriptorProtos.OneofDescriptorProto;
import com.google.protobuf.DescriptorProtos.ServiceDescriptorProto;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.squareup.wire.schema.internal.parser.EnumConstantElement;
import com.squareup.wire.schema.internal.parser.EnumElement;
import com.squareup.wire.schema.internal.parser.ExtendElement;
import com.squareup.wire.schema.internal.parser.FieldElement;
import com.squareup.wire.schema.internal.parser.GroupElement;
import com.squareup.wire.schema.internal.parser.MessageElement;
import com.squareup.wire.schema.internal.parser.OneOfElement;
import com.squareup.wire.schema.internal.parser.ProtoFileElement;
import com.squareup.wire.schema.internal.parser.RpcElement;
import com.squareup.wire.schema.internal.parser.ServiceElement;
import com.squareup.wire.schema.internal.parser.TypeElement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

/**
 * The names that can capture a custom option name in a file. protoc looks up an option name
 * written without a leading dot from the innermost scope outwards, and stops at the first scope
 * that holds a name equal to its first part. A name that may be so captured is written with the
 * dot. Which scopes enclose the option is not considered, so the dot may be written where protoc
 * does not need it, but not left out where it does.
 */
final class CapturingNames {

  // Names by their last part. Those of scopes (package, message, enum, service) capture an
  // option name of several parts; any name captures an option name of one part.
  private static final class Names {
    private final Set<String> scopes = new HashSet<>();
    private final Set<String> all = new HashSet<>();

    void scope(String name) {
      scopes.add(name);
      all.add(name);
    }

    void other(String name) {
      all.add(name);
    }
  }

  private final Supplier<Names> loader;
  private Names names;

  private CapturingNames(Supplier<Names> loader) {
    this.loader = loader;
  }

  static CapturingNames of(FileDescriptor file) {
    return new CapturingNames(() -> {
      Names names = new Names();
      addFile(names, file.toProto());
      // protoc sees the files a file imports, and those they import publicly
      Set<FileDescriptor> imports = Collections.newSetFromMap(new IdentityHashMap<>());
      for (FileDescriptor dependency : file.getDependencies()) {
        addWithPublicImports(dependency, imports);
      }
      for (FileDescriptor imported : imports) {
        FileDescriptorProto proto = imported.toProto();
        addImport(names, file.getPackage(), proto.getPackage(), () -> addTopLevel(names, proto));
      }
      return names;
    });
  }

  /**
   * For a file whose imports are not known: only its own names are considered.
   */
  static CapturingNames of(FileDescriptorProto file) {
    return new CapturingNames(() -> {
      Names names = new Names();
      addFile(names, file);
      return names;
    });
  }

  static CapturingNames of(ProtoFileElement file, Map<String, ProtoFileElement> dependencies) {
    return new CapturingNames(() -> {
      Names names = new Names();
      addElement(names, file);
      List<ProtoFileElement> imports = new ArrayList<>();
      Set<String> seen = new HashSet<>();
      List<String> direct = new ArrayList<>(file.getImports());
      direct.addAll(file.getPublicImports());
      direct.addAll(file.getWeakImports());
      for (String name : direct) {
        addWithPublicImports(name, dependencies, seen, imports);
      }
      for (ProtoFileElement imported : imports) {
        addImport(names, packageOf(file), packageOf(imported),
            () -> addTopLevelElements(names, imported));
      }
      return names;
    });
  }

  private static void addWithPublicImports(FileDescriptor file, Set<FileDescriptor> imports) {
    if (imports.add(file)) {
      for (FileDescriptor dependency : file.getPublicDependencies()) {
        addWithPublicImports(dependency, imports);
      }
    }
  }

  private static void addWithPublicImports(String name, Map<String, ProtoFileElement> dependencies,
      Set<String> seen, List<ProtoFileElement> imports) {
    ProtoFileElement file = dependencies.get(name);
    if (file != null && seen.add(name)) {
      imports.add(file);
      for (String publicImport : file.getPublicImports()) {
        addWithPublicImports(publicImport, dependencies, seen, imports);
      }
    }
  }

  /**
   * Returns the full name of an option's extension as it is written in the file: with a leading
   * dot if a scope of the file may capture it.
   */
  String qualify(String fullName) {
    if (fullName.startsWith(".")) {
      return fullName;
    }
    if (names == null) {
      names = loader.get();
    }
    int dot = fullName.indexOf('.');
    boolean captured = dot < 0
        ? names.all.contains(fullName)
        : names.scopes.contains(fullName.substring(0, dot));
    return captured ? "." + fullName : fullName;
  }

  private static String packageOf(ProtoFileElement file) {
    return file.getPackageName() == null ? "" : file.getPackageName();
  }

  // A part of the file's package is found in the package before it. Names declared in the
  // package are found from inside it, but not from a file with no package, whose own scope is
  // the outermost.
  private static void addPackage(Names names, String packageName, Runnable topLevel) {
    if (packageName.isEmpty()) {
      return;
    }
    String[] parts = packageName.split("\\.");
    for (int i = 1; i < parts.length; i++) {
      names.scope(parts[i]);
    }
    topLevel.run();
  }

  // An imported file adds names to the packages that enclose the file: the next part of its
  // own package, or what it declares if its package is one of them
  private static void addImport(
      Names names, String packageName, String importedPackage, Runnable topLevel) {
    if (packageName.isEmpty() || importedPackage.isEmpty()) {
      return;
    }
    String[] parts = packageName.split("\\.");
    String[] imported = importedPackage.split("\\.");
    int shared = 0;
    while (shared < parts.length && shared < imported.length
        && parts[shared].equals(imported[shared])) {
      shared++;
    }
    if (shared == 0) {
      return;
    }
    if (imported.length > shared) {
      names.scope(imported[shared]);
    } else {
      topLevel.run();
    }
  }

  private static void addFile(Names names, FileDescriptorProto file) {
    addPackage(names, file.getPackage(), () -> addTopLevel(names, file));
    for (DescriptorProto message : file.getMessageTypeList()) {
      addNested(names, message);
    }
    for (ServiceDescriptorProto service : file.getServiceList()) {
      for (MethodDescriptorProto method : service.getMethodList()) {
        names.other(method.getName());
      }
    }
  }

  private static void addTopLevel(Names names, FileDescriptorProto file) {
    for (DescriptorProto message : file.getMessageTypeList()) {
      names.scope(message.getName());
    }
    for (EnumDescriptorProto enumType : file.getEnumTypeList()) {
      addEnum(names, enumType);
    }
    for (ServiceDescriptorProto service : file.getServiceList()) {
      names.scope(service.getName());
    }
    for (FieldDescriptorProto extension : file.getExtensionList()) {
      names.other(extension.getName());
    }
  }

  // The names declared in a message. A group or a map field is a nested message here.
  private static void addNested(Names names, DescriptorProto message) {
    for (DescriptorProto nested : message.getNestedTypeList()) {
      names.scope(nested.getName());
      addNested(names, nested);
    }
    for (EnumDescriptorProto nested : message.getEnumTypeList()) {
      addEnum(names, nested);
    }
    for (FieldDescriptorProto field : message.getFieldList()) {
      names.other(field.getName());
    }
    for (OneofDescriptorProto oneof : message.getOneofDeclList()) {
      names.other(oneof.getName());
    }
    for (FieldDescriptorProto extension : message.getExtensionList()) {
      names.other(extension.getName());
    }
  }

  // An enum's values are names of the scope the enum is in
  private static void addEnum(Names names, EnumDescriptorProto enumType) {
    names.scope(enumType.getName());
    for (EnumValueDescriptorProto value : enumType.getValueList()) {
      names.other(value.getName());
    }
  }

  private static void addElement(Names names, ProtoFileElement file) {
    addPackage(names, packageOf(file), () -> addTopLevelElements(names, file));
    for (TypeElement type : file.getTypes()) {
      if (type instanceof MessageElement) {
        addNestedElements(names, (MessageElement) type);
      }
    }
    for (ServiceElement service : file.getServices()) {
      for (RpcElement rpc : service.getRpcs()) {
        names.other(rpc.getName());
      }
    }
  }

  private static void addTopLevelElements(Names names, ProtoFileElement file) {
    addTypes(names, file.getTypes());
    for (ServiceElement service : file.getServices()) {
      names.scope(service.getName());
    }
    addExtensions(names, file.getExtendDeclarations());
  }

  private static void addTypes(Names names, List<TypeElement> types) {
    for (TypeElement type : types) {
      names.scope(type.getName());
      if (type instanceof EnumElement) {
        // An enum's values are names of the scope the enum is in
        for (EnumConstantElement constant : ((EnumElement) type).getConstants()) {
          names.other(constant.getName());
        }
      }
    }
  }

  // The names declared in a message
  private static void addNestedElements(Names names, MessageElement message) {
    addTypes(names, message.getNestedTypes());
    Set<String> mapEntries = new HashSet<>();
    for (TypeElement nested : message.getNestedTypes()) {
      if (nested instanceof MessageElement) {
        addNestedElements(names, (MessageElement) nested);
        if (ProtobufSchema.findOption("map_entry", nested.getOptions())
            .map(o -> Boolean.valueOf(o.getValue().toString())).orElse(false)) {
          mapEntries.add(nested.getName());
        }
      }
    }
    for (FieldElement field : message.getFields()) {
      names.other(field.getName());
      // For a map field protoc declares a message for its entries, named after the field;
      // also for an entry message spelled out, once normalized text writes the field as a map
      String type = field.getType();
      if (type.startsWith("map<")
          || mapEntries.contains(type.substring(type.lastIndexOf('.') + 1))) {
        names.scope(mapEntryName(field.getName()));
      }
    }
    addGroups(names, message.getGroups());
    for (OneOfElement oneof : message.getOneOfs()) {
      names.other(oneof.getName());
      for (FieldElement field : oneof.getFields()) {
        names.other(field.getName());
      }
      addGroups(names, oneof.getGroups());
    }
    addExtensions(names, message.getExtendDeclarations());
  }

  // As protoc names it: the parts of the field's name between underscores, each capitalized
  private static String mapEntryName(String fieldName) {
    StringBuilder name = new StringBuilder();
    boolean capitalize = true;
    for (int i = 0; i < fieldName.length(); i++) {
      char c = fieldName.charAt(i);
      if (c == '_') {
        capitalize = true;
      } else {
        name.append(capitalize && c >= 'a' && c <= 'z' ? (char) (c - 'a' + 'A') : c);
        capitalize = false;
      }
    }
    return name.append(ProtobufSchema.MAP_ENTRY_SUFFIX).toString();
  }

  // A group declares a message of its name, which holds its fields and the entry messages of
  // its map fields, and a field of that name in lower case
  private static void addGroups(Names names, List<GroupElement> groups) {
    for (GroupElement group : groups) {
      names.scope(group.getName());
      names.other(group.getName().toLowerCase(Locale.ROOT));
      for (FieldElement field : group.getFields()) {
        names.other(field.getName());
        if (field.getType().startsWith("map<")) {
          names.scope(mapEntryName(field.getName()));
        }
      }
    }
  }

  private static void addExtensions(Names names, List<ExtendElement> extend) {
    for (ExtendElement element : extend) {
      for (FieldElement field : element.getFields()) {
        names.other(field.getName());
      }
    }
  }
}
