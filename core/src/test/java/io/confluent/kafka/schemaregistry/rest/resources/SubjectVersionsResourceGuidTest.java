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

package io.confluent.kafka.schemaregistry.rest.resources;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.confluent.kafka.schemaregistry.client.rest.entities.Schema;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.RegisterSchemaRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.RegisterSchemaResponse;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.TagSchemaRequest;
import io.confluent.kafka.schemaregistry.exceptions.SchemaRegistryStoreException;
import io.confluent.kafka.schemaregistry.rest.SchemaRegistryConfig;
import io.confluent.kafka.schemaregistry.rest.handlers.UpdateRequestHandler;
import io.confluent.kafka.schemaregistry.storage.SchemaRegistry;
import io.confluent.kafka.schemaregistry.utils.QualifiedSubject;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.core.HttpHeaders;
import java.util.Collections;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/**
 * A register result without a body must not carry a guid it cannot back up (#4859): the
 * resource reads the stored version, or leaves the guid out.
 */
class SubjectVersionsResourceGuidTest {

  private static final String SUBJECT = "widgets-value";
  private static final String AVRO_SCHEMA_STRING =
      "{\"type\":\"record\",\"name\":\"Widget\","
          + "\"fields\":[{\"name\":\"id\",\"type\":\"int\"}]}";
  private static final String EMPTY_MD5_GUID = "d41d8cd9-8f00-b204-e980-0998ecf8427e";

  private SchemaRegistry schemaRegistry;
  private SubjectVersionsResource resource;

  @BeforeEach
  void setUp() {
    schemaRegistry = mock(SchemaRegistry.class);
    when(schemaRegistry.tenant()).thenReturn(QualifiedSubject.DEFAULT_TENANT);
    when(schemaRegistry.config()).thenReturn(mock(SchemaRegistryConfig.class));
    when(schemaRegistry.getCompositeUpdateRequestHandler())
        .thenReturn(mock(UpdateRequestHandler.class));
    resource = new SubjectVersionsResource(schemaRegistry);
  }

  @Test
  void bodylessResultIsReplacedByStoredVersion() throws Exception {
    Schema stored = new Schema(SUBJECT, 1, 7, null, "AVRO", Collections.emptyList(), null, null,
        AVRO_SCHEMA_STRING);
    when(schemaRegistry.registerOrForward(eq(SUBJECT), any(), anyBoolean(), anyBoolean(), any()))
        .thenReturn(new Schema(SUBJECT, 1, 7));
    when(schemaRegistry.get(SUBJECT, 1, true)).thenReturn(stored);

    RegisterSchemaResponse response = register();

    assertEquals(7, response.getId());
    assertEquals(AVRO_SCHEMA_STRING, response.getSchema());
    assertEquals(stored.getGuid(), response.getGuid());
  }

  @Test
  void bodylessResultWithNoStoredBodyHasNoGuid() throws Exception {
    // As a forward to an older leader could return: no body, but a guid hashed from nothing
    Schema forwarded = new Schema(SUBJECT, 1, 7);
    forwarded.setGuid(EMPTY_MD5_GUID);
    when(schemaRegistry.registerOrForward(eq(SUBJECT), any(), anyBoolean(), anyBoolean(), any()))
        .thenReturn(forwarded);
    when(schemaRegistry.get(SUBJECT, 1, true)).thenReturn(new Schema(SUBJECT, 1, 7));

    RegisterSchemaResponse response = register();

    assertEquals(7, response.getId());
    assertNull(response.getSchema());
    assertNull(response.getGuid());
  }

  @Test
  void storedVersionWithOtherIdIsNotUsed() throws Exception {
    when(schemaRegistry.registerOrForward(eq(SUBJECT), any(), anyBoolean(), anyBoolean(), any()))
        .thenReturn(new Schema(SUBJECT, 1, 7));
    when(schemaRegistry.get(SUBJECT, 1, true)).thenReturn(new Schema(SUBJECT, 1, 8, null,
        "AVRO", Collections.emptyList(), null, null, AVRO_SCHEMA_STRING));

    RegisterSchemaResponse response = register();

    assertEquals(7, response.getId());
    assertNull(response.getSchema());
    assertNull(response.getGuid());
  }

  @Test
  void resultWithBodyIsReturnedAsIs() throws Exception {
    Schema result = new Schema(SUBJECT, 1, 7, null, "AVRO", Collections.emptyList(), null, null,
        AVRO_SCHEMA_STRING);
    when(schemaRegistry.registerOrForward(eq(SUBJECT), any(), anyBoolean(), anyBoolean(), any()))
        .thenReturn(result);

    RegisterSchemaResponse response = register();

    assertEquals(AVRO_SCHEMA_STRING, response.getSchema());
    assertEquals(result.getGuid(), response.getGuid());
    verify(schemaRegistry, never()).get(anyString(), anyInt(), anyBoolean());
  }

  @Test
  void failedStoredVersionReadStillReturnsResult() throws Exception {
    when(schemaRegistry.registerOrForward(eq(SUBJECT), any(), anyBoolean(), anyBoolean(), any()))
        .thenReturn(new Schema(SUBJECT, 1, 7));
    when(schemaRegistry.get(SUBJECT, 1, true))
        .thenThrow(new SchemaRegistryStoreException("store timeout"));

    RegisterSchemaResponse response = register();

    assertEquals(7, response.getId());
    assertNull(response.getGuid());
  }

  @Test
  void failedStoredVersionReadStillReturnsModifyTagsResult() throws Exception {
    Schema current = new Schema(SUBJECT, 1, 7, null, "AVRO", Collections.emptyList(), null, null,
        AVRO_SCHEMA_STRING);
    when(schemaRegistry.getUsingContexts(SUBJECT, 1, false)).thenReturn(current);
    when(schemaRegistry.modifySchemaTagsOrForward(eq(SUBJECT), eq(current), any(), any()))
        .thenReturn(new Schema(SUBJECT, 2, 8));
    when(schemaRegistry.get(SUBJECT, 2, true))
        .thenThrow(new SchemaRegistryStoreException("store timeout"));

    AsyncResponse asyncResponse = mock(AsyncResponse.class);
    resource.modifyTags(
        asyncResponse, mock(HttpHeaders.class), SUBJECT, "1", new TagSchemaRequest());
    RegisterSchemaResponse response = captureResponse(asyncResponse);

    assertEquals(8, response.getId());
    assertNull(response.getGuid());
  }

  @Test
  void emptyBodyIsNotFormatted() throws Exception {
    // A forwarded empty body with the MD5("") guid must not be rendered and keep that guid
    Schema forwarded = new Schema(SUBJECT, 1, 7, EMPTY_MD5_GUID, "AVRO",
        Collections.emptyList(), null, null, "");
    when(schemaRegistry.registerOrForward(eq(SUBJECT), any(), anyBoolean(), anyBoolean(), any()))
        .thenReturn(forwarded);

    RegisterSchemaResponse response = register("resolved");

    assertEquals(7, response.getId());
    assertNull(response.getGuid());
    verify(schemaRegistry, never()).parseSchema(any(), anyBoolean(), anyBoolean());
  }

  private RegisterSchemaResponse register() {
    return register("");
  }

  private RegisterSchemaResponse register(String format) {
    AsyncResponse asyncResponse = mock(AsyncResponse.class);
    RegisterSchemaRequest request = new RegisterSchemaRequest();
    request.setSchema(AVRO_SCHEMA_STRING);
    // normalize=true skips the config lookup the mock does not answer
    resource.register(
        asyncResponse, mock(HttpHeaders.class), SUBJECT, true, format, false, request);
    return captureResponse(asyncResponse);
  }

  private static RegisterSchemaResponse captureResponse(AsyncResponse asyncResponse) {
    ArgumentCaptor<RegisterSchemaResponse> captor =
        ArgumentCaptor.forClass(RegisterSchemaResponse.class);
    verify(asyncResponse).resume(captor.capture());
    return captor.getValue();
  }
}
