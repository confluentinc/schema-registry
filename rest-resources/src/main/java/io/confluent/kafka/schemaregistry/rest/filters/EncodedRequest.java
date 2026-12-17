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

import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.core.MultivaluedHashMap;
import jakarta.ws.rs.core.MultivaluedMap;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;

/**
 * A request's path and query parameters, still encoded, read from its request URI. They are
 * what {@code UriInfo.getPath(false)} and {@code getQueryParameters(false)} give under Jersey;
 * not every JAX-RS server supports those two (Quarkus REST refuses them).
 */
final class EncodedRequest {

  private EncodedRequest() {
  }

  /** The path relative to the base URI, with no leading slash. */
  static String path(ContainerRequestContext request) {
    String path = request.getUriInfo().getRequestUri().getRawPath();
    URI baseUri = request.getUriInfo().getBaseUri();
    String base = baseUri == null || baseUri.getRawPath() == null ? "" : baseUri.getRawPath();
    String relative = path.startsWith(base) ? path.substring(base.length()) : path;
    // A base URI ends with a slash under Jersey; where it doesn't, the slash is the separator.
    return !base.endsWith("/") && relative.startsWith("/") ? relative.substring(1) : relative;
  }

  /** The query parameters, their names decoded and their values not. */
  static MultivaluedMap<String, String> queryParameters(ContainerRequestContext request) {
    MultivaluedMap<String, String> parameters = new MultivaluedHashMap<>();
    String query = request.getUriInfo().getRequestUri().getRawQuery();
    if (query == null || query.isEmpty()) {
      return parameters;
    }
    for (String pair : query.split("&")) {
      int equals = pair.indexOf('=');
      // A pair with no name is ignored, and one with no value has an empty one.
      if (pair.isEmpty() || equals == 0) {
        continue;
      }
      String name = equals < 0 ? pair : pair.substring(0, equals);
      String value = equals < 0 ? "" : pair.substring(equals + 1);
      parameters.add(URLDecoder.decode(name, StandardCharsets.UTF_8), value);
    }
    return parameters;
  }
}
