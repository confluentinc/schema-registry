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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import org.junit.Test;

public class CompatibilityPolicyTest {

  @Test
  public void forNameReadsEveryPolicyCaseInsensitively() {
    for (CompatibilityPolicy policy : CompatibilityPolicy.values()) {
      assertEquals(policy, CompatibilityPolicy.forName(policy.name.toLowerCase()));
    }
    assertNull(CompatibilityPolicy.forName("LOGICAL_V2"));
    assertNull(CompatibilityPolicy.forName(null));
  }

  @Test
  public void onlyLogicalAndLogicalV3AreLogical() {
    assertTrue(CompatibilityPolicy.isLogical(CompatibilityPolicy.LOGICAL));
    assertTrue(CompatibilityPolicy.isLogical(CompatibilityPolicy.LOGICAL_V3));
    assertFalse(CompatibilityPolicy.isLogical(CompatibilityPolicy.STRICT));
    assertFalse(CompatibilityPolicy.isLogical(CompatibilityPolicy.LENIENT));
    assertFalse(CompatibilityPolicy.isLogical(null));
  }
}
