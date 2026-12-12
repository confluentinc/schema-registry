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

package io.confluent.kafka.schemaregistry.json.jackson;

import static org.junit.Assert.assertEquals;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.github.erosb.jsonsKema.IJsonString;
import com.github.erosb.jsonsKema.IJsonValue;
import com.github.erosb.jsonsKema.JsonArray;
import com.github.erosb.jsonsKema.JsonBoolean;
import com.github.erosb.jsonsKema.JsonNull;
import com.github.erosb.jsonsKema.JsonNumber;
import com.github.erosb.jsonsKema.JsonObject;
import com.github.erosb.jsonsKema.JsonString;
import com.github.erosb.jsonsKema.SourceLocation;
import com.github.erosb.jsonsKema.UnknownSource;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.Test;

public class JsonSkemaValueSerializerTest {

  private static final ObjectMapper mapper = Jackson.newObjectMapper();

  private static JsonObject object(Object... keysAndValues) {
    Map<IJsonString, IJsonValue> properties = new LinkedHashMap<>();
    for (int i = 0; i < keysAndValues.length; i += 2) {
      properties.put(new JsonString((String) keysAndValues[i]), (IJsonValue) keysAndValues[i + 1]);
    }
    return new JsonObject(properties);
  }

  @Test
  public void testScalarsAtRoot() throws Exception {
    assertEquals("\"s\"", mapper.writeValueAsString(new JsonString("s")));
    assertEquals("5", mapper.writeValueAsString(new JsonNumber(5)));
    assertEquals("true", mapper.writeValueAsString(new JsonBoolean(true)));
    assertEquals("null", mapper.writeValueAsString(new JsonNull()));
    assertEquals(mapper.readTree("\"s\""), mapper.convertValue(new JsonString("s"), JsonNode.class));
  }

  @Test
  public void testOtherImplementations() throws Exception {
    // Not the library's JsonString class, only its interface
    IJsonString custom = new IJsonString() {
      @Override
      public String getValue() {
        return "x";
      }

      @Override
      public SourceLocation getLocation() {
        return UnknownSource.INSTANCE;
      }
    };
    assertEquals("{\"k\":\"x\",\"a\":[\"x\"]}", mapper.writeValueAsString(
        object("k", custom, "a", new JsonArray(Arrays.asList(custom)))));
  }

  @Test
  public void testNullsAlwaysWritten() throws Exception {
    ObjectMapper noNullMapValues = Jackson.newObjectMapper()
        .disable(SerializationFeature.WRITE_NULL_MAP_VALUES);
    assertEquals("{\"n\":null,\"a\":[null]}", noNullMapValues.writeValueAsString(
        object("n", new JsonNull(), "a", new JsonArray(Arrays.asList(new JsonNull())))));
  }

  @Test
  public void testNumberTypes() throws Exception {
    assertEquals("{\"int\":1,\"short\":7,\"byte\":8,\"long\":5000000000,"
        + "\"bigint\":123456789012345678901234567890,\"decimal\":1.10,\"huge\":1E+400,"
        + "\"double\":2.5,\"float\":1.5,\"other\":5000000000}",
        mapper.writeValueAsString(object(
            "int", new JsonNumber(1),
            "short", new JsonNumber((short) 7),
            "byte", new JsonNumber((byte) 8),
            "long", new JsonNumber(5000000000L),
            "bigint", new JsonNumber(new BigInteger("123456789012345678901234567890")),
            "decimal", new JsonNumber(new BigDecimal("1.10")),
            "huge", new JsonNumber(new BigDecimal("1E+400")),
            "double", new JsonNumber(2.5),
            "float", new JsonNumber(1.5f),
            // A Number type with no branch of its own must not be cut to an int
            "other", new JsonNumber(new AtomicLong(5000000000L)))));
  }

  @Test
  public void testRoundTrip() throws Exception {
    JsonNode node = mapper.readTree("{\"a\":[1,2.5,\"s\",null,true,{\"b\":[]},[[{}]]],"
        + "\"n\":null,\"big\":123456789012345678901234567890,\"l\":5000000000,\"\":{}}");
    JsonObject object = mapper.convertValue(node, JsonObject.class);
    assertEquals(node, mapper.convertValue(object, JsonNode.class));
    assertEquals(node.toString(), mapper.writeValueAsString(object));
  }

  @Test
  public void testDefaultTyping() throws Exception {
    ObjectMapper typed = Jackson.newObjectMapper();
    typed.activateDefaultTyping(
        typed.getPolymorphicTypeValidator(), ObjectMapper.DefaultTyping.EVERYTHING);
    assertEquals("[\"com.github.erosb.jsonsKema.JsonObject\",{\"k\":\"v\",\"a\":[1]}]",
        typed.writeValueAsString(
            object("k", new JsonString("v"), "a", new JsonArray(Arrays.asList(new JsonNumber(1))))));
    assertEquals("[\"com.github.erosb.jsonsKema.JsonArray\",[1,{\"k\":null}]]",
        typed.writeValueAsString(new JsonArray(
            Arrays.asList(new JsonNumber(1), object("k", new JsonNull())))));
  }
}
