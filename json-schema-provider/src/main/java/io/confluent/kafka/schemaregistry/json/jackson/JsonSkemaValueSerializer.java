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

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.type.WritableTypeId;
import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.jsonFormatVisitors.JsonFormatVisitorWrapper;
import com.fasterxml.jackson.databind.jsontype.TypeSerializer;
import com.fasterxml.jackson.databind.ser.std.StdSerializer;
import com.github.erosb.jsonsKema.IJsonArray;
import com.github.erosb.jsonsKema.IJsonBoolean;
import com.github.erosb.jsonsKema.IJsonNumber;
import com.github.erosb.jsonsKema.IJsonObject;
import com.github.erosb.jsonsKema.IJsonString;
import com.github.erosb.jsonsKema.IJsonValue;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Map;

/**
 * Serializes any json-sKema value. It is registered for {@link IJsonValue} and dispatches on the
 * value interfaces, so scalars at the root and other implementations are covered too.
 */
public class JsonSkemaValueSerializer extends StdSerializer<IJsonValue> {
  private static final long serialVersionUID = 1L;

  public static final JsonSkemaValueSerializer instance = new JsonSkemaValueSerializer();

  public JsonSkemaValueSerializer() {
    super(IJsonValue.class);
  }

  @Override
  public boolean isEmpty(SerializerProvider provider, IJsonValue value) {
    if (value instanceof IJsonObject) {
      return ((IJsonObject) value).getProperties().isEmpty();
    } else if (value instanceof IJsonArray) {
      return ((IJsonArray) value).length() == 0;
    }
    return value == null;
  }

  @Override
  public void serialize(IJsonValue value, JsonGenerator g, SerializerProvider provider)
      throws IOException {
    if (value instanceof IJsonObject) {
      g.writeStartObject(value);
      serializeContents(value, g, provider);
      g.writeEndObject();
    } else if (value instanceof IJsonArray) {
      g.writeStartArray(value);
      serializeContents(value, g, provider);
      g.writeEndArray();
    } else {
      serializeContents(value, g, provider);
    }
  }

  @Override
  public void serializeWithType(
      IJsonValue value, JsonGenerator g, SerializerProvider provider, TypeSerializer typeSer
  ) throws IOException {
    g.setCurrentValue(value);
    WritableTypeId typeIdDef = typeSer.writeTypePrefix(g, typeSer.typeId(value, shape(value)));
    serializeContents(value, g, provider);
    typeSer.writeTypeSuffix(g, typeIdDef);
  }

  @Override
  public void acceptJsonFormatVisitor(JsonFormatVisitorWrapper visitor, JavaType typeHint)
      throws JsonMappingException {
    visitor.expectAnyFormat(typeHint);
  }

  private static JsonToken shape(IJsonValue value) {
    if (value instanceof IJsonObject) {
      return JsonToken.START_OBJECT;
    } else if (value instanceof IJsonArray) {
      return JsonToken.START_ARRAY;
    } else if (value instanceof IJsonString) {
      return JsonToken.VALUE_STRING;
    } else if (value instanceof IJsonBoolean) {
      return ((IJsonBoolean) value).getValue() ? JsonToken.VALUE_TRUE : JsonToken.VALUE_FALSE;
    } else if (value instanceof IJsonNumber) {
      return JsonToken.VALUE_NUMBER_FLOAT;
    } else {
      return JsonToken.VALUE_NULL;
    }
  }

  // Writes the properties of an object or the elements of an array, or else the scalar itself
  private void serializeContents(IJsonValue value, JsonGenerator g, SerializerProvider provider)
      throws IOException {
    if (value instanceof IJsonObject) {
      for (Map.Entry<IJsonString, IJsonValue> entry
          : ((IJsonObject) value).getProperties().entrySet()) {
        g.writeFieldName(entry.getKey().getValue());
        serialize(entry.getValue(), g, provider);
      }
    } else if (value instanceof IJsonArray) {
      for (IJsonValue element : ((IJsonArray) value).getElements()) {
        serialize(element, g, provider);
      }
    } else if (value instanceof IJsonString) {
      g.writeString(((IJsonString) value).getValue());
    } else if (value instanceof IJsonBoolean) {
      g.writeBoolean(((IJsonBoolean) value).getValue());
    } else if (value instanceof IJsonNumber) {
      writeNumber(((IJsonNumber) value).getValue(), g);
    } else {
      // A null is always written: dropping it would change what the data means
      g.writeNull();
    }
  }

  private static void writeNumber(Number num, JsonGenerator g) throws IOException {
    if (num instanceof Integer || num instanceof Short || num instanceof Byte) {
      g.writeNumber(num.intValue());
    } else if (num instanceof Long) {
      g.writeNumber(num.longValue());
    } else if (num instanceof BigInteger) {
      g.writeNumber((BigInteger) num);
    } else if (num instanceof BigDecimal) {
      g.writeNumber((BigDecimal) num);
    } else if (num instanceof Double) {
      g.writeNumber(num.doubleValue());
    } else if (num instanceof Float) {
      g.writeNumber(num.floatValue());
    } else {
      // Any other Number type is written from its decimal string, never truncated to an int
      BigDecimal decimal;
      try {
        decimal = new BigDecimal(num.toString());
      } catch (NumberFormatException e) {
        g.writeNumber(num.doubleValue());
        return;
      }
      g.writeNumber(decimal);
    }
  }
}
