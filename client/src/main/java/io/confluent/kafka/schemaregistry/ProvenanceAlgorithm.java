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

import java.util.Locale;

/**
 * Whether a subject's columns are tracked by provenance. Once enabled, it stays enabled: a
 * subject's history may hold renames that only provenance pairs.
 */
public enum ProvenanceAlgorithm {
  DISABLED,
  /**
   * Under a logical policy, fields are paired by provenance check id, and deleting, renaming and
   * reordering fields is allowed.
   */
  ENABLED;

  public final String name;

  ProvenanceAlgorithm() {
    this.name = name();
  }

  /**
   * Whether {@code algorithm} is {@link #ENABLED}; false for null.
   */
  public static boolean isEnabled(ProvenanceAlgorithm algorithm) {
    return algorithm == ENABLED;
  }

  /**
   * The value named {@code name}, in any case, or null for null or an unknown name.
   */
  public static ProvenanceAlgorithm forName(String name) {
    if (name == null) {
      return null;
    }
    String upper = name.toUpperCase(Locale.ROOT);
    for (ProvenanceAlgorithm algorithm : values()) {
      if (algorithm.name.equals(upper)) {
        return algorithm;
      }
    }
    return null;
  }
}
