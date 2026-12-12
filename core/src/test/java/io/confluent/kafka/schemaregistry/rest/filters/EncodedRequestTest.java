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

package io.confluent.kafka.schemaregistry.rest.filters;

import static io.confluent.kafka.schemaregistry.utils.QualifiedSubject.DEFAULT_TENANT;
import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.confluent.kafka.schemaregistry.client.rest.entities.Config;
import io.confluent.kafka.schemaregistry.storage.SchemaRegistry;
import jakarta.ws.rs.core.UriInfo;
import java.net.URI;
import java.util.HashMap;
import java.util.List;
import org.glassfish.jersey.internal.MapPropertiesDelegate;
import org.glassfish.jersey.server.ContainerRequest;
import org.junit.Test;

/** The filters read a request as Jersey's {@code UriInfo} gives it, without asking it to. */
public class EncodedRequestTest {

  private static final String ROOT = "http://localhost:8081/";

  private static ContainerRequest request(String base, String uri) {
    return new ContainerRequest(URI.create(base), URI.create(uri), "GET", null,
        new MapPropertiesDelegate(), null);
  }

  private static void assertAsJersey(ContainerRequest request) {
    UriInfo uriInfo = request.getUriInfo();
    String uri = request.getRequestUri().toString();
    assertEquals(uri, uriInfo.getPath(false), EncodedRequest.path(request));
    assertEquals(uri, new HashMap<>(uriInfo.getQueryParameters(false)),
        new HashMap<>(EncodedRequest.queryParameters(request)));
  }

  @Test
  public void testPathAndQueryAreAsJerseyGivesThem() {
    for (String uri : List.of(
        "",
        "subjects",
        "subjects/",
        "contexts/.ctx/subjects/a%2Fb/versions?deleted=true",
        "contexts/.ctx/schemas/ids/1?subject=x%3Ay&subjectPrefix=a&subjectPrefix=b%20c",
        "/contexts/.ctx/subjects",
        "subjects/caf%C3%A9+au%20lait/versions/latest",
        "subjects?flag&=noname&a=1=2&sub%6Aect=z&&x=&subject=%3A.ctx%3Afoo&a+b=c+d",
        "schemas/ids/1?",
        "subjects?&")) {
      assertAsJersey(request(ROOT, ROOT + uri));
    }
    assertAsJersey(request("http://localhost:8081/api/",
        "http://localhost:8081/api/contexts/.ctx/subjects?subjectPrefix=a"));
  }

  @Test
  public void testAFilterSeesWhatTheOneBeforeItSet() {
    ContainerRequest request = request(ROOT, ROOT + "contexts/.ctx/subjects/foo");
    request.setRequestUri(URI.create(ROOT + "subjects/:.ctx:foo?subject=a%2Fb"));
    assertAsJersey(request);
    assertEquals("subjects/:.ctx:foo", EncodedRequest.path(request));
    assertEquals(List.of("a%2Fb"), EncodedRequest.queryParameters(request).get("subject"));
  }

  @Test
  public void testTheFiltersRewriteAJerseyRequest() throws Exception {
    SchemaRegistry schemaRegistry = mock(SchemaRegistry.class);
    when(schemaRegistry.tenant()).thenReturn(DEFAULT_TENANT);
    Config config = new Config();
    config.setAlias("mySubject");
    when(schemaRegistry.getConfig(":.ctx:myAlias")).thenReturn(config);

    ContainerRequest request = request(ROOT,
        ROOT + "contexts/.ctx/subjects/myAlias/versions?deleted=true");
    new ContextFilter(schemaRegistry).filter(request);
    assertEquals(ROOT + "subjects/:.ctx:myAlias/versions/?deleted=true",
        request.getRequestUri().toString());
    new AliasFilter(schemaRegistry).filter(request);
    assertEquals(ROOT + "subjects/:.ctx:mySubject/versions/?deleted=true",
        request.getRequestUri().toString());

    request = request(ROOT, ROOT + "contexts/.ctx/schemas/ids/1?subject=foo");
    new ContextFilter(schemaRegistry).filter(request);
    assertEquals(ROOT + "schemas/ids/1/?subject=%3A.ctx%3Afoo",
        request.getRequestUri().toString());
  }
}
