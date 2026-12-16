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

package io.confluent.kafka.schemaregistry.encryption.aws;

import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.security.GeneralSecurityException;
import org.junit.Test;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.exception.ApiCallTimeoutException;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.kms.KmsClient;
import software.amazon.awssdk.services.kms.model.DecryptRequest;
import software.amazon.awssdk.services.kms.model.EncryptRequest;

public class AwsKmsAeadTest {

  private static final String KEY_ARN = "arn:aws:kms:us-west-2:123456789012:key/a";

  @Test
  public void timeoutIsAGeneralSecurityException() {
    ApiCallTimeoutException timeout = ApiCallTimeoutException.create(1000);
    KmsClient kms = mock(KmsClient.class);
    when(kms.encrypt(any(EncryptRequest.class))).thenThrow(timeout);

    GeneralSecurityException e = assertThrows(GeneralSecurityException.class,
        () -> new AwsKmsAead(kms, KEY_ARN).encrypt(new byte[] {1}, null));
    assertSame(timeout, e.getCause());
  }

  @Test
  public void connectionFailureIsAGeneralSecurityException() {
    SdkClientException refused = SdkClientException.create("Connection refused");
    KmsClient kms = mock(KmsClient.class);
    when(kms.decrypt(any(DecryptRequest.class))).thenThrow(refused);

    GeneralSecurityException e = assertThrows(GeneralSecurityException.class,
        () -> new AwsKmsAead(kms, KEY_ARN).decrypt(new byte[] {1}, null));
    assertSame(refused, e.getCause());
  }

  @Test
  public void wrappedAccessDeniedStaysAccessDenied() {
    // e.g. a denied STS AssumeRole, which the SDK reports inside an SdkClientException
    AwsServiceException denied = AwsServiceException.builder().statusCode(403).build();
    KmsClient kms = mock(KmsClient.class);
    when(kms.encrypt(any(EncryptRequest.class))).thenThrow(
        SdkClientException.create("Unable to load credentials", denied));

    GeneralSecurityException e = assertThrows(GeneralSecurityException.class,
        () -> new AwsKmsAead(kms, KEY_ARN).encrypt(new byte[] {1}, null));
    assertTrue(new AwsKmsDriver().isAccessDenied(e));
  }
}
