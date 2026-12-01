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
 * The classes that are to move to the backend and REST resources modules name no Jersey type, not
 * rest-utils' Application, which loads the Jetty server, and no Jetty type but the deprecated
 * custom-handler methods' Handler.
 */
public class SplitModuleBoundaryTest {

  private static final Path SOURCES = Paths.get("src/main/java/io/confluent/kafka/schemaregistry");

  private static final List<String> MOVING_PACKAGES = List.of("storage/", "leaderelector/",
      "id/", "exceptions/", "metrics/", "utils/", "rest/handlers/", "rest/extensions/",
      "rest/resources/", "rest/filters/", "rest/exceptions/");

  private static final Set<String> MOVING_FILES =
      Set.of("rest/SchemaRegistryConfig.java", "rest/VersionId.java");

  private static final Set<String> STAYING_FILES = Set.of(
      "rest/exceptions/JettyEofExceptionMapper.java",
      "rest/exceptions/JettyEofExceptionWriterInterceptor.java");

  private static final Set<String> HANDLER_ALLOWED =
      Set.of("storage/SchemaRegistry.java", "storage/AbstractSchemaRegistry.java");

  private static final Pattern FORBIDDEN = Pattern.compile(
      "org\\.glassfish\\.|io\\.confluent\\.rest\\.Application\\b|io\\.confluent\\.rest\\.\\*"
          + "|org\\.eclipse\\.jetty\\.");

  private static final String HANDLER = "org.eclipse.jetty.server.Handler;";

  @Test
  public void theMovingClassesNameNoJerseyNoServerAndNoJettyButTheHandler() throws IOException {
    assertTrue(Files.isDirectory(SOURCES), "run from the core module: " + SOURCES);
    List<String> found = new ArrayList<>();
    List<Path> moving = moving();
    for (Path file : moving) {
      String name = relative(file);
      List<String> lines = Files.readAllLines(file);
      for (int i = 0; i < lines.size(); i++) {
        String line = lines.get(i);
        boolean handler = HANDLER_ALLOWED.contains(name) && line.trim().endsWith(HANDLER);
        if (FORBIDDEN.matcher(line).find() && !handler) {
          found.add(name + ":" + (i + 1) + ": " + line.trim());
        }
      }
    }
    assertEquals(List.of(), found);
    assertTrue(moving.size() > 150, "files checked: " + moving.size());
  }

  private static List<Path> moving() throws IOException {
    try (Stream<Path> files = Files.walk(SOURCES)) {
      return files.filter(f -> f.toString().endsWith(".java"))
          .filter(f -> isMoving(relative(f)))
          .sorted()
          .collect(Collectors.toList());
    }
  }

  private static boolean isMoving(String name) {
    if (STAYING_FILES.contains(name)) {
      return false;
    }
    return MOVING_FILES.contains(name) || MOVING_PACKAGES.stream().anyMatch(name::startsWith);
  }

  private static String relative(Path file) {
    return SOURCES.relativize(file).toString().replace('\\', '/');
  }
}
