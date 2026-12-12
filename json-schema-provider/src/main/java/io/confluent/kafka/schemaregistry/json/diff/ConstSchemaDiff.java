/*
 * Copyright 2024 Confluent Inc.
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

package io.confluent.kafka.schemaregistry.json.diff;

import static io.confluent.kafka.schemaregistry.json.diff.Difference.Type.ENUM_ARRAY_CHANGED;

import java.util.Objects;
import org.everit.json.schema.ConstSchema;

class ConstSchemaDiff {
  static void compare(
      final Context ctx, final ConstSchema original, final ConstSchema update
  ) {
    if (!Objects.equals(original.getPermittedValue(), update.getPermittedValue())) {
      ctx.addDifference("const", ENUM_ARRAY_CHANGED);
    }
  }
}
