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

import static io.confluent.kafka.schemaregistry.encryption.tink.KmsTimeouts.KMS_CONNECT_TIMEOUT_MS;
import static io.confluent.kafka.schemaregistry.encryption.tink.KmsTimeouts.KMS_OPERATION_TIMEOUT_MS;
import static io.confluent.kafka.schemaregistry.encryption.tink.KmsTimeouts.KMS_REQUEST_TIMEOUT_MS;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;

import com.google.crypto.tink.Aead;
import io.confluent.kafka.schemaregistry.encryption.tink.KmsTimeouts;
import java.lang.reflect.Field;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import org.junit.Test;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.kms.KmsClient;
import software.amazon.awssdk.services.kms.KmsClientBuilder;

public class AwsKmsClientTimeoutsTest {

  private static KmsClient build(KmsTimeouts timeouts) {
    KmsClientBuilder builder = KmsClient.builder()
        .credentialsProvider(AnonymousCredentialsProvider.create())
        .region(Region.US_WEST_2);
    AwsKmsClient.applyTimeouts(builder, timeouts);
    return builder.build();
  }

  @Test
  public void noTimeoutsLeavesSdkDefaults() {
    try (KmsClient client = build(KmsTimeouts.NONE)) {
      assertEquals(Optional.empty(),
          client.serviceClientConfiguration().overrideConfiguration().apiCallAttemptTimeout());
      assertEquals(Optional.empty(),
          client.serviceClientConfiguration().overrideConfiguration().apiCallTimeout());
    }
  }

  @Test
  public void attemptTimeoutIsConnectPlusRequest() {
    Map<String, Object> configs = new HashMap<>();
    configs.put(KMS_CONNECT_TIMEOUT_MS, "1000");
    configs.put(KMS_REQUEST_TIMEOUT_MS, "4000");
    try (KmsClient client = build(KmsTimeouts.fromConfigs(configs))) {
      assertEquals(Optional.of(Duration.ofMillis(5000)),
          client.serviceClientConfiguration().overrideConfiguration().apiCallAttemptTimeout());
      assertEquals(Optional.empty(),
          client.serviceClientConfiguration().overrideConfiguration().apiCallTimeout());
    }
  }

  @Test
  public void absentConnectTimeoutIsCostedAtTheSdkDefault() {
    assertEquals(Duration.ofSeconds(2), AwsKmsClient.DEFAULT_CONNECT_TIMEOUT);
    try (KmsClient client = build(KmsTimeouts.fromConfigs(
        Collections.singletonMap(KMS_REQUEST_TIMEOUT_MS, "4000")))) {
      assertEquals(Optional.of(Duration.ofMillis(4000).plus(AwsKmsClient.DEFAULT_CONNECT_TIMEOUT)),
          client.serviceClientConfiguration().overrideConfiguration().apiCallAttemptTimeout());
    }
  }

  @Test
  public void operationTimeoutBoundsTheWholeCall() {
    Map<String, Object> configs = new HashMap<>();
    configs.put(KMS_CONNECT_TIMEOUT_MS, "2000");
    configs.put(KMS_REQUEST_TIMEOUT_MS, "4000");
    configs.put(KMS_OPERATION_TIMEOUT_MS, "12000");
    try (KmsClient client = build(KmsTimeouts.fromConfigs(configs))) {
      assertEquals(Optional.of(Duration.ofMillis(6000)),
          client.serviceClientConfiguration().overrideConfiguration().apiCallAttemptTimeout());
      assertEquals(Optional.of(Duration.ofMillis(12000)),
          client.serviceClientConfiguration().overrideConfiguration().apiCallTimeout());
    }
  }

  private static final String KEY_ARN = "arn:aws:kms:us-west-2:123456789012:key/";

  private static KmsClient sdkClientOf(Aead aead) throws Exception {
    Field field = AwsKmsAead.class.getDeclaredField("kmsClient");
    field.setAccessible(true);
    return (KmsClient) field.get(aead);
  }

  private static long sdkSchedulerThreads() {
    return Thread.getAllStackTraces().keySet().stream()
        .filter(t -> t.getName().startsWith("sdk-ScheduledExecutor"))
        .count();
  }

  @Test
  public void getAeadReusesOneSdkClientPerRegion() throws Exception {
    AwsKmsClient client = new AwsKmsClient();
    client.withCredentialsProvider(AnonymousCredentialsProvider.create());
    KmsClient west = sdkClientOf(client.getAead(AwsKmsClient.PREFIX + KEY_ARN + "a"));
    assertSame(west, sdkClientOf(client.getAead(AwsKmsClient.PREFIX + KEY_ARN + "b")));
    assertNotSame(west, sdkClientOf(client.getAead(
        AwsKmsClient.PREFIX + "arn:aws:kms:us-east-1:123456789012:key/a")));
  }

  @Test
  public void closingAClientKeepsTheSharedScheduler() {
    try (KmsClient client = build(KmsTimeouts.fromConfigs(
        Collections.singletonMap(KMS_REQUEST_TIMEOUT_MS, "4000")))) {
      assertEquals(Optional.of(Duration.ofMillis(4000).plus(AwsKmsClient.DEFAULT_CONNECT_TIMEOUT)),
          client.serviceClientConfiguration().overrideConfiguration().apiCallAttemptTimeout());
    }
    // The SDK must treat the scheduler as ours: closing one client must not stop it.
    assertFalse(AwsKmsClient.TIMEOUT_SCHEDULER.isShutdown());
  }

  /**
   * Calls with timeouts against a closed local port. Each SDK client used to start its own timer
   * threads, which outlived the call because these clients are never closed.
   */
  @Test
  public void callsWithTimeoutsStartNoThreadsPerClient() throws Exception {
    int port;
    try (ServerSocket socket = new ServerSocket(0)) {
      port = socket.getLocalPort();
    }
    Map<String, Object> configs = new HashMap<>();
    configs.put(KMS_CONNECT_TIMEOUT_MS, "1000");
    configs.put(KMS_REQUEST_TIMEOUT_MS, "1000");
    configs.put(KMS_OPERATION_TIMEOUT_MS, "5000");
    String endpointProperty = "aws.endpointUrlKms";
    String previous = System.getProperty(endpointProperty);
    System.setProperty(endpointProperty, "http://127.0.0.1:" + port);
    try {
      long before = sdkSchedulerThreads();
      for (int i = 0; i < 3; i++) {
        AwsKmsClient client = new AwsKmsClient();
        client.withCredentialsProvider(AnonymousCredentialsProvider.create());
        client.withTimeouts(KmsTimeouts.fromConfigs(configs));
        Aead aead = client.getAead(AwsKmsClient.PREFIX + KEY_ARN + "a");
        assertThrows(Exception.class, () -> aead.encrypt(new byte[] {1}, null));
      }
      assertEquals(before, sdkSchedulerThreads());
    } finally {
      if (previous == null) {
        System.clearProperty(endpointProperty);
      } else {
        System.setProperty(endpointProperty, previous);
      }
    }
  }
}
