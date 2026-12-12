/*
 * Copyright 2021 Confluent Inc.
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

package io.confluent.kafka.schemaregistry.rest.filters;

import static io.confluent.kafka.schemaregistry.utils.QualifiedSubject.DEFAULT_TENANT;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.confluent.kafka.schemaregistry.storage.SchemaRegistry;
import java.net.URI;
import java.util.Collections;
import jakarta.ws.rs.core.MultivaluedHashMap;
import jakarta.ws.rs.core.MultivaluedMap;
import jakarta.ws.rs.core.UriBuilder;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

public class ContextFilterTest {

  ContextFilter contextFilter;

  @Before
  public void setUp() throws Exception {
    SchemaRegistry schemaRegistry = mock(SchemaRegistry.class);
    when(schemaRegistry.tenant()).thenReturn(DEFAULT_TENANT);
    contextFilter = new ContextFilter(schemaRegistry);
  }

  @Test
  public void testContextsRoot() {
    String path = "/contexts/";
    Assert.assertEquals(
        "URI most not change",
        "/contexts/",
        contextFilter.modifyUri(UriBuilder.fromPath(path), path, new MultivaluedHashMap<>()).getPath()
    );
  }

  @Test
  public void testSpecificContext() {
    String path = "/contexts/.foo/";
    Assert.assertEquals(
        "Context must be delimited",
        "/contexts/:.foo:/",
        contextFilter.modifyUri(UriBuilder.fromPath(path), path, new MultivaluedHashMap<>()).getPath()
    );
  }

  @Test
  public void testSubjectPartOfUri() {
    String path = "/contexts/.test-ctx/subjects/test-subject/versions";
    Assert.assertEquals(
        "Subject must be prefixed",
        "/subjects/:.test-ctx:test-subject/versions/",
        contextFilter.modifyUri(UriBuilder.fromPath(path), path, new MultivaluedHashMap<>()).getPath()
    );
  }

  @Test
  public void testSubjectPartOfUriDefaultContext() {
    String path = "/contexts/:.:/subjects/test-subject/versions";
    Assert.assertEquals(
        "Subject must be prefixed",
        "/subjects/test-subject/versions/",
        contextFilter.modifyUri(UriBuilder.fromPath(path), path, new MultivaluedHashMap<>()).getPath()
    );
  }

  @Test
  public void testNoSubjectDefaultContext() {
    String path = "/contexts/:.:/subjects";
    Assert.assertEquals(
        "Subject must be prefixed",
        "/subjects/",
        contextFilter.modifyUri(UriBuilder.fromPath(path), path, new MultivaluedHashMap<>()).getPath()
    );
  }

  @Test
  public void testMissingLeadingDotInContext() {
    String path = "/contexts/test-ctx/subjects/test-subject/versions";
    Assert.assertEquals(
        "Subject must be prefixed",
        "/subjects/:.test-ctx:test-subject/versions/",
        contextFilter.modifyUri(UriBuilder.fromPath(path), path, new MultivaluedHashMap<>()).getPath()
    );
  }

  @Test
  public void testUriEndsWithSubject() {
    String path = "/contexts/.test-ctx/subjects/test-subject/";
    Assert.assertEquals(
        "Subject must be prefixed",
        "/subjects/:.test-ctx:test-subject/",
        contextFilter.modifyUri(UriBuilder.fromPath(path), path, new MultivaluedHashMap<>()).getPath()
    );
  }

  @Test
  public void testUriWithIds() {
    String path = "/contexts/.test-ctx/schemas/ids/1/";
    URI uri = contextFilter.modifyUri(UriBuilder.fromPath(path), path, new MultivaluedHashMap<>());
    Assert.assertEquals(
        "URI must not change",
        "/schemas/ids/1/",
        uri.getPath()
    );
    Assert.assertEquals(
        "Query param must change",
        "subject=:.test-ctx:",
        uri.getQuery()
    );
  }

  @Test
  public void testWildcardContextUnmodified() {
    String path = "/contexts/:.:/schemas/";
    UriBuilder uriBuilder = UriBuilder.fromPath(path);
    uriBuilder.queryParam("subjectPrefix", ":*:");
    MultivaluedMap<String, String> queryParams = new MultivaluedHashMap<>();
    queryParams.put("subjectPrefix", Collections.singletonList(":*:"));
    URI uri = contextFilter.modifyUri(uriBuilder, path, queryParams);
    Assert.assertEquals(
        "URI must not change",
        "/schemas/",
        uri.getPath()
    );
    Assert.assertEquals(
        "Query param must not change",
        "subjectPrefix=:*:",
        uri.getQuery()
    );
  }

  @Test
  public void testContextAlreadyExists() {
    String path = "/contexts/.test-ctx/subjects/:.test-ctx:test-subject/versions";
    Assert.assertEquals(
        "Subject must be prefixed",
        "/subjects/:.test-ctx:test-subject/versions/",
        contextFilter.modifyUri(UriBuilder.fromPath(path), path, new MultivaluedHashMap<>()).getPath()
    );
  }

  @Test
  public void testUriWithEncodedContext() {
    String path = "/contexts/.test-ctx/subjects/%3A.test-ctx%3Atest-subject/versions";
    Assert.assertEquals(
        "Subject must be prefixed",
        "/subjects/%3A.test-ctx%3Atest-subject/versions/",
        contextFilter.modifyUri(UriBuilder.fromPath(path), path, new MultivaluedHashMap<>()).getRawPath()
    );
  }

  @Test
  public void testUriWithEncodedSlash() {
    String path = "/contexts/.test-ctx/subjects/slash%2Fin%2Fmiddle/";
    Assert.assertEquals(
        "Subject must be prefixed",
        "/subjects/:.test-ctx:slash%2Fin%2Fmiddle/",
        contextFilter.modifyUri(UriBuilder.fromPath(path), path, new MultivaluedHashMap<>()).getRawPath()
    );
  }

  @Test
  public void testConfigUriWithSubject() {
    String path = "/contexts/.test-ctx/config/test-subject";
    Assert.assertEquals(
        "Subject must be prefixed",
        "/config/:.test-ctx:test-subject/",
        contextFilter.modifyUri(UriBuilder.fromPath(path), path, new MultivaluedHashMap<>()).getPath()
    );
  }

  @Test
  public void testConfigUriWithoutSubject() {
    String path = "/contexts/.test-ctx/config";
    Assert.assertEquals(
        "Wildcard must be prefixed",
        "/config/:.test-ctx:/",
        contextFilter.modifyUri(UriBuilder.fromPath(path), path, new MultivaluedHashMap<>()).getPath()
    );
  }

  @Test
  public void testUriWithoutModification() {
    String path = "/chc/live";
    Assert.assertEquals(
        "URI must not change",
        "/chc/live/",
        contextFilter.modifyUri(UriBuilder.fromPath(path), path, new MultivaluedHashMap<>()).getPath()
    );
  }

  @Test
  public void testModeUriWithSubject() {
    String path = "/contexts/.test-ctx/mode/test-subject";
    Assert.assertEquals(
        "Subject must be prefixed",
        "/mode/:.test-ctx:test-subject/",
        contextFilter.modifyUri(UriBuilder.fromPath(path), path, new MultivaluedHashMap<>()).getPath()
    );
  }

  @Test
  public void testModeUriWithoutSubject() {
    String path = "/contexts/.test-ctx/mode";
    Assert.assertEquals(
        "Mode must be prefixed",
        "/mode/:.test-ctx:/",
        contextFilter.modifyUri(UriBuilder.fromPath(path), path, new MultivaluedHashMap<>()).getPath()
    );
  }

  @Test
  public void testModeUriWithoutSubjectDefaultContext() {
    String path = "/contexts/:.:/mode";
    Assert.assertEquals(
        "Mode must not be prefixed",
        "/mode/",
        contextFilter.modifyUri(UriBuilder.fromPath(path), path, new MultivaluedHashMap<>()).getPath()
    );
  }

  @Test
  public void testKekPartOfUri() {
    String path = "/contexts/.test-ctx/dek-registry/v1/keks/test-kek";
    Assert.assertEquals(
        "Kek must not be prefixed",
        "/dek-registry/v1/keks/test-kek/",
        contextFilter.modifyUri(UriBuilder.fromPath(path), path, new MultivaluedHashMap<>()).getPath()
    );
  }

  @Test
  public void testDekPartOfUri() {
    String path = "/contexts/.test-ctx/dek-registry/v1/keks/test-kek/deks/test-subject";
    Assert.assertEquals(
        "Dek must be prefixed",
        "/dek-registry/v1/keks/test-kek/deks/:.test-ctx:test-subject/",
        contextFilter.modifyUri(UriBuilder.fromPath(path), path, new MultivaluedHashMap<>()).getPath()
    );
  }

  @Test
  public void testConfigNotRoot() {
    String path = "/other/config/test";
    Assert.assertEquals(
        "Non-root config must be unmodified",
        "/other/config/test/",
        contextFilter.modifyUri(UriBuilder.fromPath(path), path, new MultivaluedHashMap<>()).getPath()
    );
  }

  @Test
  public void testInvalidContext() {
    String path = "/contexts/foo:bar/subjects";
    Assert.assertThrows(
        "Invalid context must be rejected",
        IllegalArgumentException.class,
        () -> contextFilter.modifyUri(UriBuilder.fromPath(path), path, new MultivaluedHashMap<>()).getPath()
    );
  }

  @Test
  public void testSubjectNamedFoo() {
    String path = "/subjects/foo/versions";
    Assert.assertEquals(
        "Subject must be preserved",
        "/subjects/foo/versions/",
        contextFilter.modifyUri(UriBuilder.fromPath(path), path, new MultivaluedHashMap<>()).getPath()
    );
    path = "/contexts/.ctx/subjects/foo/versions";
    Assert.assertEquals(
        "Subject must be preserved",
        "/subjects/:.ctx:foo/versions/",
        contextFilter.modifyUri(UriBuilder.fromPath(path), path, new MultivaluedHashMap<>()).getPath()
    );
  }

  @Test
  public void testSubjectNamedSubjects() {
    String path = "/subjects/subjects/versions";
    Assert.assertEquals(
        "Subject must be preserved",
        "/subjects/subjects/versions/",
        contextFilter.modifyUri(UriBuilder.fromPath(path), path, new MultivaluedHashMap<>()).getPath()
    );
    path = "/contexts/.ctx/subjects/subjects/versions";
    Assert.assertEquals(
        "Subject must be preserved",
        "/subjects/:.ctx:subjects/versions/",
        contextFilter.modifyUri(UriBuilder.fromPath(path), path, new MultivaluedHashMap<>()).getPath()
    );
  }

  @Test
  public void testSubjectNamedContexts() {
    String path = "/subjects/contexts/versions";
    Assert.assertEquals(
        "Subject must be preserved",
        "/subjects/contexts/versions/",
        contextFilter.modifyUri(UriBuilder.fromPath(path), path, new MultivaluedHashMap<>()).getPath()
    );
    path = "/contexts/.ctx/subjects/contexts/versions";
    Assert.assertEquals(
        "Subject must be preserved",
        "/subjects/:.ctx:contexts/versions/",
        contextFilter.modifyUri(UriBuilder.fromPath(path), path, new MultivaluedHashMap<>()).getPath()
    );
  }

  @Test
  public void testAssociationsContextQueryParam() {
    String path = "/contexts/.ctx/associations";
    URI uri = contextFilter.modifyUri(UriBuilder.fromPath(path), "POST", path, new MultivaluedHashMap<>());
    Assert.assertEquals(
        "URI must not change",
        "/associations/",
        uri.getPath()
    );
    Assert.assertEquals(
        "Context must change",
        "context=:.ctx:",
        uri.getQuery()
    );
  }

  @Test
  public void testPutAssociationsContextQueryParam() {
    String path = "/contexts/.ctx/associations/resources/myresource";
    URI uri = contextFilter.modifyUri(UriBuilder.fromPath(path), "PUT", path, new MultivaluedHashMap<>());
    Assert.assertEquals(
        "URI must not change",
        "/associations/resources/myresource/",
        uri.getPath()
    );
    Assert.assertEquals(
        "Context must change",
        "context=:.ctx:",
        uri.getQuery()
    );
  }

  @Test
  public void testPatchAssociationsContextQueryParam() {
    String path = "/contexts/.ctx/associations/resources/myresource";
    URI uri = contextFilter.modifyUri(UriBuilder.fromPath(path), "PATCH", path, new MultivaluedHashMap<>());
    Assert.assertEquals(
        "URI must not change",
        "/associations/resources/myresource/",
        uri.getPath()
    );
    Assert.assertEquals(
        "Context must change",
        "context=:.ctx:",
        uri.getQuery()
    );
  }

  @Test
  public void testAlreadyQualifiedContextIsIdempotent() {
    // The context "mytenant-:.myCtx:" should be parsed to extract ".myCtx" and re-normalized.
    SchemaRegistry schemaRegistry = mock(SchemaRegistry.class);
    when(schemaRegistry.tenant()).thenReturn("mytenant");
    ContextFilter tenantContextFilter = new ContextFilter(schemaRegistry);

    String path = "/contexts/mytenant_:.myCtx:/";
    Assert.assertEquals(
        "Already qualified context must be normalized without error",
        "/contexts/:.myCtx:/",
        tenantContextFilter.modifyUri(UriBuilder.fromPath(path), path, new MultivaluedHashMap<>()).getPath()
    );
  }

  @Test
  public void testAlreadyQualifiedContextWithSubjects() {
    // Simulate forwarded request with subjects path
    SchemaRegistry schemaRegistry = mock(SchemaRegistry.class);
    when(schemaRegistry.tenant()).thenReturn("mytenant");
    ContextFilter tenantContextFilter = new ContextFilter(schemaRegistry);

    String path = "/contexts/mytenant_:.myCtx:/subjects/mytenant_:.myCtx:mySubject/versions";
    Assert.assertEquals(
        "Already qualified context and subject must be handled correctly",
        "/subjects/:.myCtx:mytenant_:.myCtx:mySubject/versions/",
        tenantContextFilter.modifyUri(UriBuilder.fromPath(path), path, new MultivaluedHashMap<>()).getPath()
    );
  }

  @Test
  public void testAlreadyQualifiedContextWithConfig() {
    // Simulate forwarded request for config endpoint
    SchemaRegistry schemaRegistry = mock(SchemaRegistry.class);
    when(schemaRegistry.tenant()).thenReturn("mytenant");
    ContextFilter tenantContextFilter = new ContextFilter(schemaRegistry);

    String path = "/contexts/mytenant_:.myCtx:/config";
    Assert.assertEquals(
        "Already qualified context for config must be normalized",
        "/config/:.myCtx:/",
        tenantContextFilter.modifyUri(UriBuilder.fromPath(path), path, new MultivaluedHashMap<>()).getPath()
    );
  }
}
