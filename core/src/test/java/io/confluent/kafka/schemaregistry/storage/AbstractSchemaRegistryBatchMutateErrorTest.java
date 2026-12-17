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

package io.confluent.kafka.schemaregistry.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;

import com.google.common.collect.ImmutableList;
import io.confluent.kafka.schemaregistry.ClusterTestHarness;
import io.confluent.kafka.schemaregistry.client.rest.entities.ErrorMessage;
import io.confluent.kafka.schemaregistry.client.rest.entities.LifecyclePolicy;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationBatchRequest;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationBatchResponse;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationCreateOp;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.AssociationOpRequest;
import io.confluent.kafka.schemaregistry.rest.exceptions.Errors;
import io.confluent.kafka.schemaregistry.utils.TestUtils;
import io.confluent.rest.exceptions.RestException;
import io.confluent.rest.exceptions.RestServerErrorException;
import org.junit.jupiter.api.Test;

/**
 * Error codes of batch-mutate item results when applying an item throws.
 */
public class AbstractSchemaRegistryBatchMutateErrorTest extends ClusterTestHarness {

  private static final String SUBJECT = "batch-topic-value";

  public AbstractSchemaRegistryBatchMutateErrorTest() {
    super(1, true);
  }

  @Test
  public void testRestExceptionsFromHookKeepTheirErrorCode() throws Exception {
    // Errors.invalidSubjectException is a RestConstraintViolationException, which is not a
    // RestException, so both families are checked
    assertKeepsErrorCode(
        Errors.invalidSubjectException(SUBJECT), Errors.INVALID_SUBJECT_ERROR_CODE);
    assertKeepsErrorCode(new RestException("forbidden", 403, 40301), 40301);
  }

  @Test
  public void testRestExceptionFromPutAssociationKeepsItsErrorCode() throws Exception {
    // A registered version lets the create get past validation to putAssociation
    restApp.restClient.registerSchema(TestUtils.getRandomCanonicalAvroString(1).get(0), SUBJECT);
    KafkaSchemaRegistry registry = spy((KafkaSchemaRegistry) restApp.schemaRegistry());
    RuntimeException thrown = Errors.invalidSubjectException(SUBJECT);
    doThrow(thrown).when(registry).putAssociation(any());

    ErrorMessage error = mutateSingleItem(registry);

    assertEquals(Errors.INVALID_SUBJECT_ERROR_CODE, error.getErrorCode());
    assertEquals(thrown.getMessage(), error.getMessage());
  }

  @Test
  public void testReadOnlySubjectIsOperationNotPermitted() throws Exception {
    restApp.restClient.setMode("READONLY", SUBJECT, true);

    ErrorMessage error = mutateSingleItem((KafkaSchemaRegistry) restApp.schemaRegistry());

    assertEquals(Errors.OPERATION_NOT_PERMITTED_ERROR_CODE, error.getErrorCode());
    assertEquals("Subject " + SUBJECT + " in context . is in read-only mode", error.getMessage());
  }

  @Test
  public void testOtherRuntimeExceptionFromHookIsServerError() throws Exception {
    KafkaSchemaRegistry registry = spy((KafkaSchemaRegistry) restApp.schemaRegistry());
    doThrow(new IllegalStateException("boom"))
        .when(registry).syncBeforeAssociationWrite(anyString());

    ErrorMessage error = mutateSingleItem(registry);

    assertEquals(RestServerErrorException.DEFAULT_ERROR_CODE, error.getErrorCode());
  }

  private void assertKeepsErrorCode(RuntimeException thrown, int errorCode) throws Exception {
    KafkaSchemaRegistry registry = spy((KafkaSchemaRegistry) restApp.schemaRegistry());
    doThrow(thrown).when(registry).syncBeforeAssociationWrite(anyString());

    ErrorMessage error = mutateSingleItem(registry);

    assertEquals(errorCode, error.getErrorCode());
    assertEquals(thrown.getMessage(), error.getMessage());
  }

  private static ErrorMessage mutateSingleItem(KafkaSchemaRegistry registry) throws Exception {
    AssociationBatchRequest request = new AssociationBatchRequest(ImmutableList.of(
        new AssociationOpRequest("batch-topic", "default", "batch-123", "topic",
            ImmutableList.of(new AssociationCreateOp(
                SUBJECT, "value", LifecyclePolicy.WEAK, false, null, null)))));

    AssociationBatchResponse response = registry.mutateAssociations(null, false, request);

    assertEquals(1, response.getResults().size());
    assertNull(response.getResults().get(0).getResult());
    return response.getResults().get(0).getError();
  }
}
