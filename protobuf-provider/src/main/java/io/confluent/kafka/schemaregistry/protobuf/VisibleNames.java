/*
 * Copyright 2026 Confluent Inc.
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

import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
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
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

/**
 * The names protoc sees from one file: its own, those of the files it imports, and those of
 * their public imports. protoc looks up a custom option name written without a leading dot from
 * the innermost scope outwards, so the name needs the dot when an enclosing scope holds a name
 * that captures its first part.
 */
final class VisibleNames {

  // Keyed by identity and weakly, so a file many others import is listed once. The values are
  // strings only, so they pin neither a descriptor nor its class loader.
  private static final LoadingCache<FileDescriptor, Set<String>> SCOPES = cache(Kind.SCOPES);
  private static final LoadingCache<FileDescriptor, Set<String>> ALL = cache(Kind.ALL);
  private static final LoadingCache<FileDescriptor, Set<String>> EXTENSIONS =
      cache(Kind.EXTENSIONS);

  // The names of a file to list: its scopes (package, message, enum, service), all of its
  // names, or its extensions.
  private enum Kind {
    SCOPES, ALL, EXTENSIONS
  }

  private interface FileNames {
    Set<String> names(Kind kind);
  }

  private static LoadingCache<FileDescriptor, Set<String>> cache(Kind kind) {
    return CacheBuilder.newBuilder()
        .weakKeys()
        .build(CacheLoader.from((FileDescriptor file) -> names(file.toProto(), kind)));
  }

  private final Supplier<List<FileNames>> loader;
  private List<FileNames> files;
  // By scope and first part of a name, the enclosing scope that captures it, or "" if none
  private final Map<String, String> capturing = new HashMap<>();

  private VisibleNames(Supplier<List<FileNames>> loader) {
    this.loader = loader;
  }

  static VisibleNames of(FileDescriptor file) {
    return new VisibleNames(() -> {
      Set<FileDescriptor> visible = Collections.newSetFromMap(new IdentityHashMap<>());
      visible.add(file);
      for (FileDescriptor dependency : file.getDependencies()) {
        addWithPublicImports(dependency, visible);
      }
      List<FileNames> files = new ArrayList<>(visible.size());
      for (FileDescriptor fd : visible) {
        files.add(kind -> {
          switch (kind) {
            case SCOPES:
              return SCOPES.getUnchecked(fd);
            case ALL:
              return ALL.getUnchecked(fd);
            default:
              return EXTENSIONS.getUnchecked(fd);
          }
        });
      }
      return files;
    });
  }

  /**
   * For a file whose imports are not known: only its own names are seen.
   */
  static VisibleNames of(FileDescriptorProto file) {
    return new VisibleNames(() -> Collections.singletonList(lazy(kind -> names(file, kind))));
  }

  /**
   * For a schema given as text.
   *
   * @param normalized whether the names are for the schema's normalized text, in which a map
   *     entry message it spells out is written as a map field
   */
  static VisibleNames of(
      ProtoFileElement file, Map<String, ProtoFileElement> dependencies, boolean normalized) {
    return new VisibleNames(() -> {
      List<ProtoFileElement> visible = new ArrayList<>();
      visible.add(file);
      Set<String> seen = new HashSet<>();
      List<String> imports = new ArrayList<>(file.getImports());
      imports.addAll(file.getPublicImports());
      imports.addAll(file.getWeakImports());
      for (String name : imports) {
        addWithPublicImports(name, dependencies, seen, visible);
      }
      List<FileNames> files = new ArrayList<>(visible.size());
      for (ProtoFileElement element : visible) {
        // Only the schema's own file is written again: the files it imports stay as they are
        boolean mapFields = normalized && element == file;
        files.add(lazy(kind -> elementNames(element, kind, mapFields)));
      }
      return files;
    });
  }

  private static void addWithPublicImports(FileDescriptor file, Set<FileDescriptor> visible) {
    if (visible.add(file)) {
      for (FileDescriptor dependency : file.getPublicDependencies()) {
        addWithPublicImports(dependency, visible);
      }
    }
  }

  private static void addWithPublicImports(String name, Map<String, ProtoFileElement> dependencies,
      Set<String> seen, List<ProtoFileElement> visible) {
    ProtoFileElement file = dependencies.get(name);
    if (file != null && seen.add(name)) {
      visible.add(file);
      for (String publicImport : file.getPublicImports()) {
        addWithPublicImports(publicImport, dependencies, seen, visible);
      }
    }
  }

  // Lists the names of a kind when they are first asked for
  private static FileNames lazy(FileNames names) {
    Map<Kind, Set<String>> listed = new EnumMap<>(Kind.class);
    return kind -> listed.computeIfAbsent(kind, names::names);
  }

  /**
   * The scope with the given full name: a package, or a message or service in one. An empty
   * name is the scope of a file with no package.
   */
  Scope scope(String name) {
    return new Scope(name == null ? "" : name);
  }

  /**
   * Returns the full name of an option's extension as it is written for an element declared in
   * the given scope: with a leading dot if protoc would otherwise look it up somewhere else.
   */
  String qualify(String scope, String fullName) {
    return capturingScope(scope, fullName).isEmpty() ? fullName : "." + fullName;
  }

  /**
   * Returns whether a name written without a leading dot, for an element declared in the given
   * scope, is another extension than the one of that full name: one of an enclosing scope.
   */
  boolean isOtherExtension(String scope, String name) {
    String enclosing = capturingScope(scope, name);
    return !enclosing.isEmpty() && isVisible(enclosing + "." + name, Kind.EXTENSIONS);
  }

  // The innermost enclosing scope in which protoc finds the first part of the name and so
  // stops looking, or "" if it reaches the outermost scope
  private String capturingScope(String scope, String name) {
    if (scope.isEmpty() || name.startsWith(".")) {
      return "";
    }
    int dot = name.indexOf('.');
    // Past its first part, a name is only looked up in a scope; alone, it is any name found
    boolean compound = dot >= 0;
    String first = compound ? name.substring(0, dot) : name;
    return capturing.computeIfAbsent(scope + (compound ? "\n" : "\t") + first, k -> {
      String enclosing = scope;
      while (true) {
        if (isVisible(enclosing + "." + first, compound ? Kind.SCOPES : Kind.ALL)) {
          return enclosing;
        }
        int last = enclosing.lastIndexOf('.');
        if (last < 0) {
          return "";
        }
        enclosing = enclosing.substring(0, last);
      }
    });
  }

  private boolean isVisible(String name, Kind kind) {
    if (files == null) {
      files = loader.get();
    }
    for (FileNames file : files) {
      if (file.names(kind).contains(name)) {
        return true;
      }
    }
    return false;
  }

  /**
   * A scope of the file: the options of an element declared in it are looked up from here.
   */
  final class Scope {
    private final String name;

    private Scope(String name) {
      this.name = name;
    }

    Scope enter(String child) {
      return new Scope(join(name, child));
    }

    String qualify(String fullName) {
      return VisibleNames.this.qualify(name, fullName);
    }
  }

  private static String join(String scope, String name) {
    return scope.isEmpty() ? name : scope + "." + name;
  }

  private static void addPackage(Set<String> names, String packageName) {
    for (int dot = packageName.indexOf('.'); dot >= 0; dot = packageName.indexOf('.', dot + 1)) {
      names.add(packageName.substring(0, dot));
    }
    if (!packageName.isEmpty()) {
      names.add(packageName);
    }
  }

  private static Set<String> names(FileDescriptorProto file, Kind kind) {
    Set<String> names = new HashSet<>();
    String packageName = file.getPackage();
    if (kind != Kind.EXTENSIONS) {
      addPackage(names, packageName);
    }
    for (DescriptorProto message : file.getMessageTypeList()) {
      addMessage(names, packageName, message, kind);
    }
    for (EnumDescriptorProto enumType : file.getEnumTypeList()) {
      addEnum(names, packageName, enumType, kind);
    }
    for (ServiceDescriptorProto service : file.getServiceList()) {
      String name = join(packageName, service.getName());
      if (kind != Kind.EXTENSIONS) {
        names.add(name);
      }
      if (kind == Kind.ALL) {
        for (MethodDescriptorProto method : service.getMethodList()) {
          names.add(join(name, method.getName()));
        }
      }
    }
    if (kind != Kind.SCOPES) {
      for (FieldDescriptorProto extension : file.getExtensionList()) {
        names.add(join(packageName, extension.getName()));
      }
    }
    return names;
  }

  private static void addMessage(
      Set<String> names, String scope, DescriptorProto message, Kind kind) {
    String name = join(scope, message.getName());
    if (kind != Kind.EXTENSIONS) {
      names.add(name);
    }
    for (DescriptorProto nested : message.getNestedTypeList()) {
      addMessage(names, name, nested, kind);
    }
    for (EnumDescriptorProto nested : message.getEnumTypeList()) {
      addEnum(names, name, nested, kind);
    }
    if (kind == Kind.ALL) {
      for (FieldDescriptorProto field : message.getFieldList()) {
        names.add(join(name, field.getName()));
      }
      for (OneofDescriptorProto oneof : message.getOneofDeclList()) {
        names.add(join(name, oneof.getName()));
      }
    }
    if (kind != Kind.SCOPES) {
      for (FieldDescriptorProto extension : message.getExtensionList()) {
        names.add(join(name, extension.getName()));
      }
    }
  }

  private static void addEnum(
      Set<String> names, String scope, EnumDescriptorProto enumType, Kind kind) {
    if (kind != Kind.EXTENSIONS) {
      names.add(join(scope, enumType.getName()));
    }
    if (kind == Kind.ALL) {
      // An enum's values are names of the scope the enum is in
      for (EnumValueDescriptorProto value : enumType.getValueList()) {
        names.add(join(scope, value.getName()));
      }
    }
  }

  private static Set<String> elementNames(ProtoFileElement file, Kind kind, boolean mapFields) {
    Set<String> names = new HashSet<>();
    String packageName = file.getPackageName() == null ? "" : file.getPackageName();
    if (kind != Kind.EXTENSIONS) {
      addPackage(names, packageName);
    }
    addTypes(names, packageName, file.getTypes(), kind, mapFields);
    for (ServiceElement service : file.getServices()) {
      String name = join(packageName, service.getName());
      if (kind != Kind.EXTENSIONS) {
        names.add(name);
      }
      if (kind == Kind.ALL) {
        for (RpcElement rpc : service.getRpcs()) {
          names.add(join(name, rpc.getName()));
        }
      }
    }
    if (kind != Kind.SCOPES) {
      addExtensions(names, packageName, file.getExtendDeclarations());
    }
    return names;
  }

  private static void addTypes(
      Set<String> names, String scope, List<TypeElement> types, Kind kind, boolean mapFields) {
    for (TypeElement type : types) {
      String name = join(scope, type.getName());
      if (kind != Kind.EXTENSIONS) {
        names.add(name);
      }
      if (type instanceof MessageElement) {
        MessageElement message = (MessageElement) type;
        addTypes(names, name, message.getNestedTypes(), kind, mapFields);
        if (kind != Kind.EXTENSIONS) {
          addMapEntries(names, name, message, mapFields);
        }
        addGroups(names, name, message.getGroups(), kind);
        for (OneOfElement oneof : message.getOneOfs()) {
          addGroups(names, name, oneof.getGroups(), kind);
        }
        if (kind == Kind.ALL) {
          for (FieldElement field : message.getFields()) {
            names.add(join(name, field.getName()));
          }
          for (OneOfElement oneof : message.getOneOfs()) {
            names.add(join(name, oneof.getName()));
            for (FieldElement field : oneof.getFields()) {
              names.add(join(name, field.getName()));
            }
          }
        }
        if (kind != Kind.SCOPES) {
          addExtensions(names, name, message.getExtendDeclarations());
        }
      } else if (kind == Kind.ALL && type instanceof EnumElement) {
        // An enum's values are names of the scope the enum is in
        for (EnumConstantElement constant : ((EnumElement) type).getConstants()) {
          names.add(join(scope, constant.getName()));
        }
      }
    }
  }

  // For a map field, protoc declares in the field's message a message for its entries, named
  // after the field. An entry message the schema spells out, under any name, becomes such a
  // field only in normalized text: elsewhere the message it declares is the one there is.
  private static void addMapEntries(
      Set<String> names, String scope, MessageElement message, boolean mapFields) {
    Set<String> entries = new HashSet<>();
    if (mapFields) {
      for (TypeElement nested : message.getNestedTypes()) {
        if (ProtobufSchema.findOption("map_entry", nested.getOptions())
            .map(o -> Boolean.valueOf(o.getValue().toString())).orElse(false)) {
          entries.add(nested.getName());
        }
      }
    }
    for (FieldElement field : message.getFields()) {
      String type = field.getType();
      if (type.startsWith("map<") || entries.contains(type.substring(type.lastIndexOf('.') + 1))) {
        names.add(join(scope, mapEntryName(field.getName())));
      }
    }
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

  // A group, also one in a oneof, declares in its message both a message of its name, which
  // holds the group's fields, and a field of that name in lower case
  private static void addGroups(
      Set<String> names, String scope, List<GroupElement> groups, Kind kind) {
    for (GroupElement group : groups) {
      String name = join(scope, group.getName());
      if (kind != Kind.EXTENSIONS) {
        names.add(name);
      }
      if (kind == Kind.ALL) {
        names.add(join(scope, group.getName().toLowerCase(Locale.ROOT)));
        for (FieldElement field : group.getFields()) {
          names.add(join(name, field.getName()));
        }
      }
    }
  }

  private static void addExtensions(Set<String> names, String scope, List<ExtendElement> extend) {
    for (ExtendElement element : extend) {
      for (FieldElement field : element.getFields()) {
        names.add(join(scope, field.getName()));
      }
    }
  }
}
