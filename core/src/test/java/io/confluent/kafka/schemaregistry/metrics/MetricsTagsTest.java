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

package io.confluent.kafka.schemaregistry.metrics;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.confluent.rest.Application;
import java.util.List;
import org.apache.kafka.common.config.ConfigException;
import org.junit.jupiter.api.Test;

// The registry's own parsing of metrics.tags gives what rest-utils' gives, failures included.
public class MetricsTagsTest {

  @Test
  public void tagsAreParsedAsRestUtilsParsesThem() {
    for (List<String> entries : List.of(List.<String>of(), List.of("a:b"),
        List.of(" a : b ", "c:d"), List.of("a:"), List.of(":b"), List.of("a:b", "a:c"))) {
      assertEquals(Application.parseListToMap(entries), MetricsContainer.parseTags(entries),
          entries.toString());
    }
  }

  @Test
  public void aTagThatIsNoPairIsRefusedAsRestUtilsRefusesIt() {
    for (List<String> entries : List.of(List.of("a"), List.of("a:b:c"), List.of(""))) {
      ConfigException expected = assertThrows(ConfigException.class,
          () -> Application.parseListToMap(entries));
      ConfigException actual = assertThrows(ConfigException.class,
          () -> MetricsContainer.parseTags(entries));
      assertEquals(expected.getMessage(), actual.getMessage(), entries.toString());
    }
  }
}
