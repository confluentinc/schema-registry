/*
 * Copyright 2019 Confluent Inc.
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

import io.confluent.kafka.schemaregistry.client.rest.Versions;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaRegistryServerVersion;
import io.confluent.kafka.schemaregistry.client.rest.entities.ServerClusterId;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaRegistryDeployment;
import io.confluent.kafka.schemaregistry.storage.SchemaRegistry;
import io.confluent.kafka.schemaregistry.utils.AppInfoParser;
import io.confluent.kafka.schemaregistry.utils.Props;
import io.confluent.rest.annotations.PerformanceMetric;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import io.swagger.v3.oas.annotations.tags.Tags;
import jakarta.inject.Inject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;

@Path("/v1/metadata")
@Produces({Versions.SCHEMA_REGISTRY_V1_JSON_WEIGHTED,
           Versions.SCHEMA_REGISTRY_DEFAULT_JSON_WEIGHTED,
           Versions.JSON_WEIGHTED})
@Consumes({Versions.SCHEMA_REGISTRY_V1_JSON,
           Versions.SCHEMA_REGISTRY_DEFAULT_JSON,
           Versions.JSON, Versions.GENERIC_REQUEST})
public class ServerMetadataResource {

  public static final String apiTag = "Server Metadata (v1)";
  private static final Logger log = LoggerFactory.getLogger(ServerMetadataResource.class);
  private final SchemaRegistry schemaRegistry;

  @Inject
  public ServerMetadataResource(SchemaRegistry schemaRegistry) {
    this.schemaRegistry = schemaRegistry;
  }

  @GET
  @Path("/id")
  @DocumentedName("getClusterId")
  @Operation(summary = "Get the server metadata", responses = {
      @ApiResponse(responseCode = "500",
                       description = "Error code 50001 -- Error in the backend data store\n")
  })
  @Tags(@Tag(name = apiTag))
  @PerformanceMetric("metadata.id")
  public ServerClusterId getClusterId() {
    String kafkaClusterId = schemaRegistry.getKafkaClusterId();
    String schemaRegistryClusterId = schemaRegistry.getGroupId();
    return ServerClusterId.of(kafkaClusterId, schemaRegistryClusterId);
  }

  @GET
  @Path("/version")
  @DocumentedName("getSchemaRegistryServerVersion")
  @Operation(summary = "Get Schema Registry server version", responses = {
      @ApiResponse(responseCode = "500",
                      description = "Error code 50001 -- Error in the backend data store\n")
  })
  @Tags(@Tag(name = apiTag))
  @PerformanceMetric("metadata.version")
  public SchemaRegistryServerVersion getSchemaRegistryVersion() {
    return new SchemaRegistryServerVersion(AppInfoParser.getVersion(), AppInfoParser.getCommitId());
  }

  @GET
  @Path("/deployment")
  @DocumentedName("getSchemaRegistryServerDeployment")
  @Operation(summary = "Get Schema Registry deployment", responses = {
      @ApiResponse(responseCode = "500",
          description = "Error code 50001 -- Error in the backend data store\n")
  })
  @Tags(@Tag(name = apiTag))
  @PerformanceMetric("metadata.deployment")
  public SchemaRegistryDeployment getSchemaRegistryDeployment() {
    return Props.getSchemaRegistryDeployment(this.schemaRegistry.properties());
  }
}
