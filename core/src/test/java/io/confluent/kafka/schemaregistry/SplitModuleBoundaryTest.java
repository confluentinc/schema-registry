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

package io.confluent.kafka.schemaregistry;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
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
 * Keeps the split of the server into modules as it is meant to be: the backend module, and the
 * REST resources still in core, name no Jersey type, not rest-utils' Application, which loads the
 * Jetty server, and no Jetty type but the deprecated custom-handler methods' Handler; and core
 * holds no class of the backend's packages, which a merge from an older branch could put there.
 */
public class SplitModuleBoundaryTest {

  private static final String PACKAGE = "src/main/java/io/confluent/kafka/schemaregistry";

  private static final Path CORE = Paths.get(PACKAGE);

  private static final Path BACKEND = Paths.get("..", "backend", PACKAGE);

  // In core until they move to the REST resources module.
  private static final List<String> RESOURCE_PACKAGES = List.of("rest/resources/", "rest/filters/");

  private static final Set<String> HANDLER_ALLOWED =
      Set.of("storage/SchemaRegistry.java", "storage/AbstractSchemaRegistry.java");

  private static final Pattern FORBIDDEN = Pattern.compile(
      "org\\.glassfish\\.|io\\.confluent\\.rest\\.Application\\b|io\\.confluent\\.rest\\.\\*"
          + "|org\\.eclipse\\.jetty\\.");

  private static final String HANDLER = "org.eclipse.jetty.server.Handler;";

  // What core keeps in the packages it shares with the backend module.
  private static final Set<String> CORE_IN_SHARED_PACKAGES = Set.of(
      "rest/CustomHandlers.java", "rest/JsonErrorHandler.java", "rest/Main.java",
      "rest/MutableRequest.java", "rest/RequestHeaderHandler.java",
      "rest/SchemaRegistryMain.java", "rest/SchemaRegistryRestApplication.java",
      "rest/exceptions/JettyEofExceptionMapper.java",
      "rest/exceptions/JettyEofExceptionWriterInterceptor.java");

  private static final Set<String> SHARED_PACKAGES = Set.of("rest", "rest/exceptions");

  @Test
  public void theBackendAndResourcesNameNoJerseyNoServerAndNoJettyButTheHandler()
      throws IOException {
    assertTrue(Files.isDirectory(BACKEND), "run from the core module: " + BACKEND);
    List<String> found = new ArrayList<>();
    List<Path> backend = javaFiles(BACKEND);
    for (Path file : backend) {
      check(BACKEND, file, found);
    }
    List<Path> resources = javaFiles(CORE).stream()
        .filter(f -> RESOURCE_PACKAGES.stream().anyMatch(relative(CORE, f)::startsWith))
        .collect(Collectors.toList());
    for (Path file : resources) {
      check(CORE, file, found);
    }
    assertEquals(List.of(), found);
    assertTrue(backend.size() > 130 && resources.size() > 15,
        "files checked: " + backend.size() + " and " + resources.size());
  }

  @Test
  public void coreHoldsNoClassOfTheBackendsPackages() throws IOException {
    Set<String> backendPackages = javaFiles(BACKEND).stream()
        .map(f -> packageOf(relative(BACKEND, f)))
        .collect(Collectors.toSet());
    List<String> misplaced = javaFiles(CORE).stream()
        .map(f -> relative(CORE, f))
        .filter(name -> backendPackages.contains(packageOf(name)))
        .filter(name -> !SHARED_PACKAGES.contains(packageOf(name))
            || !CORE_IN_SHARED_PACKAGES.contains(name))
        .collect(Collectors.toList());
    assertEquals(List.of(), misplaced, "move these to the backend module, or list them here");
  }

  private static void check(Path root, Path file, List<String> found) throws IOException {
    String name = relative(root, file);
    List<String> lines = Files.readAllLines(file);
    for (int i = 0; i < lines.size(); i++) {
      String line = lines.get(i);
      boolean handler = HANDLER_ALLOWED.contains(name) && line.trim().endsWith(HANDLER);
      if (FORBIDDEN.matcher(line).find() && !handler) {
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
