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

package io.confluent.kafka.schemaregistry;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.confluent.kafka.schemaregistry.storage.AbstractSchemaRegistry;
import io.confluent.kafka.schemaregistry.storage.KafkaSchemaRegistry;
import io.confluent.kafka.schemaregistry.storage.SchemaRegistry;
import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * Keeps the split of the server into modules as it is meant to be: the backend and REST resources
 * modules name no Jersey or Jetty type, nor rest-utils' Application, which loads the Jetty server;
 * the registry's types can be reflected over without Jetty; and core holds no class of the other
 * modules' packages, which a merge from an older branch could put there.
 */
public class SplitModuleBoundaryTest {

  private static final String PACKAGE = "src/main/java/io/confluent/kafka/schemaregistry";

  private static final Path CORE = Paths.get(PACKAGE);

  private static final Path BACKEND = Paths.get("..", "backend", PACKAGE);

  private static final Path RESOURCES = Paths.get("..", "rest-resources", PACKAGE);

  private static final Pattern SERVER_TYPE =
      Pattern.compile("org\\.eclipse\\.jetty\\.|org\\.glassfish\\.");

  private static final Pattern FORBIDDEN = Pattern.compile(
      "org\\.glassfish\\.|io\\.confluent\\.rest\\.Application\\b|io\\.confluent\\.rest\\.\\*"
          + "|org\\.eclipse\\.jetty\\.");

  // What core keeps in the packages it shares with the backend module.
  private static final Set<String> CORE_IN_SHARED_PACKAGES = Set.of(
      "rest/CustomHandlers.java", "rest/JsonErrorHandler.java", "rest/Main.java",
      "rest/MutableRequest.java", "rest/RequestHeaderHandler.java",
      "rest/SchemaRegistryMain.java", "rest/SchemaRegistryRestApplication.java",
      "rest/exceptions/JettyEofExceptionMapper.java",
      "rest/exceptions/JettyEofExceptionWriterInterceptor.java");

  private static final Set<String> SHARED_PACKAGES = Set.of("rest", "rest/exceptions");

  @Test
  public void theBackendAndResourcesNameNoJerseyNoJettyAndNoServer()
      throws IOException {
    assertTrue(Files.isDirectory(BACKEND), "run from the core module: " + BACKEND);
    List<String> found = new ArrayList<>();
    List<Path> backend = javaFiles(BACKEND);
    for (Path file : backend) {
      check(BACKEND, file, found);
    }
    List<Path> resources = javaFiles(RESOURCES);
    for (Path file : resources) {
      check(RESOURCES, file, found);
    }
    assertEquals(List.of(), found);
    assertTrue(backend.size() > 130 && resources.size() > 15,
        "files checked: " + backend.size() + " and " + resources.size());
  }

  // A signature that names a Jetty type fails reflection where Jetty is absent, as under Quarkus.
  @Test
  public void theRegistrysTypesNameNoServerTypeInTheirSignatures() {
    List<String> found = new ArrayList<>();
    for (Class<?> type : List.of(SchemaRegistry.class, AbstractSchemaRegistry.class,
        KafkaSchemaRegistry.class)) {
      for (Method method : type.getDeclaredMethods()) {
        if (SERVER_TYPE.matcher(method.toGenericString()).find()) {
          found.add(method.toGenericString());
        }
      }
      for (Field field : type.getDeclaredFields()) {
        if (SERVER_TYPE.matcher(field.toGenericString()).find()) {
          found.add(field.toGenericString());
        }
      }
    }
    assertEquals(List.of(), found);
  }

  @Test
  public void coreHoldsNoClassOfTheOtherModulesPackages() throws IOException {
    Set<String> backendPackages = Stream.concat(
        javaFiles(BACKEND).stream().map(f -> packageOf(relative(BACKEND, f))),
        javaFiles(RESOURCES).stream().map(f -> packageOf(relative(RESOURCES, f))))
        .collect(Collectors.toSet());
    List<String> misplaced = javaFiles(CORE).stream()
        .map(f -> relative(CORE, f))
        .filter(name -> backendPackages.contains(packageOf(name)))
        .filter(name -> !SHARED_PACKAGES.contains(packageOf(name))
            || !CORE_IN_SHARED_PACKAGES.contains(name))
        .collect(Collectors.toList());
    assertEquals(List.of(), misplaced,
        "move these to the backend or REST resources module, or list them here");
  }

  private static void check(Path root, Path file, List<String> found) throws IOException {
    String name = relative(root, file);
    List<String> lines = Files.readAllLines(file);
    for (int i = 0; i < lines.size(); i++) {
      String line = lines.get(i);
      if (FORBIDDEN.matcher(line).find()) {
        found.add(name + ":" + (i + 1) + ": " + line.trim());
      }
    }
  }

  private static List<Path> javaFiles(Path root) throws IOException {
    try (Stream<Path> files = Files.walk(root)) {
      return files.filter(f -> f.toString().endsWith(".java")).sorted()
          .collect(Collectors.toList());
    }
  }

  private static String relative(Path root, Path file) {
    return root.relativize(file).toString().replace('\\', '/');
  }

  private static String packageOf(String name) {
    int slash = name.lastIndexOf('/');
    return slash < 0 ? "" : name.substring(0, slash);
  }
}
