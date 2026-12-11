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
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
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
  private static final LoadingCache<FileDescriptor, Set<String>> SCOPES =
      CacheBuilder.newBuilder()
          .weakKeys()
          .build(CacheLoader.from((FileDescriptor file) -> names(file.toProto(), false)));
  private static final LoadingCache<FileDescriptor, Set<String>> ALL =
      CacheBuilder.newBuilder()
          .weakKeys()
          .build(CacheLoader.from((FileDescriptor file) -> names(file.toProto(), true)));

  // The names of one file: those that are scopes (package, message, enum, service), and all.
  private interface FileNames {
    Set<String> scopes();

    Set<String> all();
  }

  private final Supplier<List<FileNames>> loader;
  private List<FileNames> files;
  private final Map<String, Boolean> decisions = new HashMap<>();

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
        files.add(new FileNames() {
          @Override
          public Set<String> scopes() {
            return SCOPES.getUnchecked(fd);
          }

          @Override
          public Set<String> all() {
            return ALL.getUnchecked(fd);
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
    return new VisibleNames(() -> Collections.singletonList(
        lazy(() -> names(file, false), () -> names(file, true))));
  }

  static VisibleNames of(ProtoFileElement file, Map<String, ProtoFileElement> dependencies) {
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
        files.add(lazy(() -> elementNames(element, false), () -> elementNames(element, true)));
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

  private static FileNames lazy(Supplier<Set<String>> scopes, Supplier<Set<String>> all) {
    return new FileNames() {
      private Set<String> scopeNames;
      private Set<String> allNames;

      @Override
      public Set<String> scopes() {
        if (scopeNames == null) {
          scopeNames = scopes.get();
        }
        return scopeNames;
      }

      @Override
      public Set<String> all() {
        if (allNames == null) {
          allNames = all.get();
        }
        return allNames;
      }
    };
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
    return needsLeadingDot(scope, fullName) ? "." + fullName : fullName;
  }

  private boolean needsLeadingDot(String scope, String fullName) {
    if (scope.isEmpty() || fullName.startsWith(".")) {
      return false;
    }
    int dot = fullName.indexOf('.');
    // Past its first part, a name is only looked up in a scope; alone, it is any name found
    boolean compound = dot >= 0;
    String first = compound ? fullName.substring(0, dot) : fullName;
    return decisions.computeIfAbsent(scope + (compound ? "\n" : "\t") + first, k -> {
      String enclosing = scope;
      while (true) {
        if (isVisible(enclosing + "." + first, compound)) {
          return true;
        }
        int last = enclosing.lastIndexOf('.');
        if (last < 0) {
          return false;
        }
        enclosing = enclosing.substring(0, last);
      }
    });
  }

  private boolean isVisible(String name, boolean scopesOnly) {
    if (files == null) {
      files = loader.get();
    }
    for (FileNames file : files) {
      if ((scopesOnly ? file.scopes() : file.all()).contains(name)) {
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

  private static Set<String> names(FileDescriptorProto file, boolean all) {
    Set<String> names = new HashSet<>();
    String packageName = file.getPackage();
    addPackage(names, packageName);
    for (DescriptorProto message : file.getMessageTypeList()) {
      addMessage(names, packageName, message, all);
    }
    for (EnumDescriptorProto enumType : file.getEnumTypeList()) {
      addEnum(names, packageName, enumType, all);
    }
    for (ServiceDescriptorProto service : file.getServiceList()) {
      String name = join(packageName, service.getName());
      names.add(name);
      if (all) {
        for (MethodDescriptorProto method : service.getMethodList()) {
          names.add(join(name, method.getName()));
        }
      }
    }
    if (all) {
      for (FieldDescriptorProto extension : file.getExtensionList()) {
        names.add(join(packageName, extension.getName()));
      }
    }
    return names;
  }

  private static void addMessage(
      Set<String> names, String scope, DescriptorProto message, boolean all) {
    String name = join(scope, message.getName());
    names.add(name);
    for (DescriptorProto nested : message.getNestedTypeList()) {
      addMessage(names, name, nested, all);
    }
    for (EnumDescriptorProto nested : message.getEnumTypeList()) {
      addEnum(names, name, nested, all);
    }
    if (all) {
      for (FieldDescriptorProto field : message.getFieldList()) {
        names.add(join(name, field.getName()));
      }
      for (OneofDescriptorProto oneof : message.getOneofDeclList()) {
        names.add(join(name, oneof.getName()));
      }
      for (FieldDescriptorProto extension : message.getExtensionList()) {
        names.add(join(name, extension.getName()));
      }
    }
  }

  private static void addEnum(
      Set<String> names, String scope, EnumDescriptorProto enumType, boolean all) {
    names.add(join(scope, enumType.getName()));
    if (all) {
      // An enum's values are names of the scope the enum is in
      for (EnumValueDescriptorProto value : enumType.getValueList()) {
        names.add(join(scope, value.getName()));
      }
    }
  }

  private static Set<String> elementNames(ProtoFileElement file, boolean all) {
    Set<String> names = new HashSet<>();
    String packageName = file.getPackageName() == null ? "" : file.getPackageName();
    addPackage(names, packageName);
    addTypes(names, packageName, file.getTypes(), all);
    for (ServiceElement service : file.getServices()) {
      String name = join(packageName, service.getName());
      names.add(name);
      if (all) {
        for (RpcElement rpc : service.getRpcs()) {
          names.add(join(name, rpc.getName()));
        }
      }
    }
    if (all) {
      addExtensions(names, packageName, file.getExtendDeclarations());
    }
    return names;
  }

  private static void addTypes(
      Set<String> names, String scope, List<TypeElement> types, boolean all) {
    for (TypeElement type : types) {
      String name = join(scope, type.getName());
      names.add(name);
      if (type instanceof MessageElement) {
        MessageElement message = (MessageElement) type;
        addTypes(names, name, message.getNestedTypes(), all);
        // A group declares a message of its name as well as a field
        for (GroupElement group : message.getGroups()) {
          names.add(join(name, group.getName()));
        }
        if (all) {
          for (FieldElement field : message.getFields()) {
            names.add(join(name, field.getName()));
          }
          for (OneOfElement oneof : message.getOneOfs()) {
            names.add(join(name, oneof.getName()));
            for (FieldElement field : oneof.getFields()) {
              names.add(join(name, field.getName()));
            }
          }
          addExtensions(names, name, message.getExtendDeclarations());
        }
      } else if (all && type instanceof EnumElement) {
        // An enum's values are names of the scope the enum is in
        for (EnumConstantElement constant : ((EnumElement) type).getConstants()) {
          names.add(join(scope, constant.getName()));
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
