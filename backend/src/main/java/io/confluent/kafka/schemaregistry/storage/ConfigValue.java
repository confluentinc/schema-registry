/*
 * Copyright 2018 Confluent Inc.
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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonInclude.Include;
import com.fasterxml.jackson.annotation.JsonProperty;

import io.confluent.kafka.schemaregistry.CompatibilityLevel;
import io.confluent.kafka.schemaregistry.CompatibilityPolicy;
import io.confluent.kafka.schemaregistry.ProvenanceAlgorithm;
import io.confluent.kafka.schemaregistry.client.rest.entities.Config;
import io.confluent.kafka.schemaregistry.client.rest.entities.requests.ConfigUpdateRequest;
import java.util.Objects;
import java.util.Optional;

@JsonInclude(Include.NON_EMPTY)
@JsonIgnoreProperties(ignoreUnknown = true)
public class ConfigValue extends SubjectValue {

  private String alias;
  private String aliasForDeks;
  private Boolean normalize;
  private Boolean validateFields;
  private Boolean validateNewSchemas;
  private Boolean validateRules;
  private CompatibilityLevel compatibilityLevel;
  private CompatibilityPolicy compatibilityPolicy;
  private String compatibilityGroup;
  private ProvenanceAlgorithm provenanceAlgorithm;
  private Metadata defaultMetadata;
  private Metadata overrideMetadata;
  private RuleSet defaultRuleSet;
  private RuleSet overrideRuleSet;

  @JsonCreator
  public ConfigValue(@JsonProperty("subject") String subject,
                     @JsonProperty("alias") String alias,
                     @JsonProperty("aliasForDeks") String aliasForDeks,
                     @JsonProperty("normalize") Boolean normalize,
                     @JsonProperty("validateFields") Boolean validateFields,
                     @JsonProperty("validateNewSchemas") Boolean validateNewSchemas,
                     @JsonProperty("validateRules") Boolean validateRules,
                     @JsonProperty("compatibilityLevel") CompatibilityLevel compatibilityLevel,
                     @JsonProperty("compatibilityPolicy") CompatibilityPolicy compatibilityPolicy,
                     @JsonProperty("compatibilityGroup") String compatibilityGroup,
                     @JsonProperty("provenanceAlgorithm") ProvenanceAlgorithm provenanceAlgorithm,
                     @JsonProperty("defaultMetadata") Metadata defaultMetadata,
                     @JsonProperty("overrideMetadata") Metadata overrideMetadata,
                     @JsonProperty("defaultRuleSet") RuleSet defaultRuleSet,
                     @JsonProperty("overrideRuleSet") RuleSet overrideRuleSet) {
    super(subject);
    this.alias = alias;
    this.aliasForDeks = aliasForDeks;
    this.normalize = normalize;
    this.validateFields = validateFields;
    this.validateNewSchemas = validateNewSchemas;
    this.validateRules = validateRules;
    this.compatibilityLevel = compatibilityLevel;
    this.compatibilityPolicy = compatibilityPolicy;
    this.compatibilityGroup = compatibilityGroup;
    this.provenanceAlgorithm = provenanceAlgorithm;
    this.defaultMetadata = defaultMetadata;
    this.overrideMetadata = overrideMetadata;
    this.defaultRuleSet = defaultRuleSet;
    this.overrideRuleSet = overrideRuleSet;
  }

  public ConfigValue(String subject,
                     String alias,
                     String aliasForDeks,
                     Boolean normalize,
                     Boolean validateFields,
                     Boolean validateNewSchemas,
                     Boolean validateRules,
                     CompatibilityLevel compatibilityLevel,
                     CompatibilityPolicy compatibilityPolicy,
                     String compatibilityGroup,
                     Metadata defaultMetadata,
                     Metadata overrideMetadata,
                     RuleSet defaultRuleSet,
                     RuleSet overrideRuleSet) {
    this(subject, alias, aliasForDeks, normalize, validateFields, validateNewSchemas,
        validateRules, compatibilityLevel, compatibilityPolicy, compatibilityGroup, null,
        defaultMetadata, overrideMetadata, defaultRuleSet, overrideRuleSet);
  }

  public ConfigValue(String subject, Config configEntity) {
    super(subject);
    this.alias = configEntity.getAlias();
    this.aliasForDeks = configEntity.getAliasForDeks();
    this.normalize = configEntity.isNormalize();
    this.validateFields = configEntity.isValidateFields();
    this.validateNewSchemas = configEntity.isValidateNewSchemas();
    this.validateRules = configEntity.isValidateRules();
    this.compatibilityLevel = CompatibilityLevel.forName(configEntity.getCompatibilityLevel());
    this.compatibilityPolicy = CompatibilityPolicy.forName(configEntity.getCompatibilityPolicy());
    this.compatibilityGroup = configEntity.getCompatibilityGroup();
    this.provenanceAlgorithm = provenanceAlgorithmNamed(configEntity.getProvenanceAlgorithm());
    io.confluent.kafka.schemaregistry.client.rest.entities.Metadata defaultMetadata =
        configEntity.getDefaultMetadata();
    this.defaultMetadata = defaultMetadata != null ? new Metadata(defaultMetadata) : null;
    io.confluent.kafka.schemaregistry.client.rest.entities.Metadata overrideMetadata =
        configEntity.getOverrideMetadata();
    this.overrideMetadata = overrideMetadata != null ? new Metadata(overrideMetadata) : null;
    io.confluent.kafka.schemaregistry.client.rest.entities.RuleSet defaultRuleSet =
        configEntity.getDefaultRuleSet();
    this.defaultRuleSet = defaultRuleSet != null ? new RuleSet(defaultRuleSet) : null;
    io.confluent.kafka.schemaregistry.client.rest.entities.RuleSet overrideRuleSet =
        configEntity.getOverrideRuleSet();
    this.overrideRuleSet = overrideRuleSet != null ? new RuleSet(overrideRuleSet) : null;
  }

  public ConfigValue(String subject, Config configEntity, RuleSetHandler ruleSetHandler) {
    super(subject);
    this.alias = configEntity.getAlias();
    this.aliasForDeks = configEntity.getAliasForDeks();
    this.normalize = configEntity.isNormalize();
    this.validateFields = configEntity.isValidateFields();
    this.validateNewSchemas = configEntity.isValidateNewSchemas();
    this.validateRules = configEntity.isValidateRules();
    this.compatibilityLevel = CompatibilityLevel.forName(configEntity.getCompatibilityLevel());
    this.compatibilityPolicy = CompatibilityPolicy.forName(configEntity.getCompatibilityPolicy());
    this.compatibilityGroup = configEntity.getCompatibilityGroup();
    this.provenanceAlgorithm = provenanceAlgorithmNamed(configEntity.getProvenanceAlgorithm());
    io.confluent.kafka.schemaregistry.client.rest.entities.Metadata defaultMetadata =
        configEntity.getDefaultMetadata();
    this.defaultMetadata = defaultMetadata != null ? new Metadata(defaultMetadata) : null;
    io.confluent.kafka.schemaregistry.client.rest.entities.Metadata overrideMetadata =
        configEntity.getOverrideMetadata();
    this.overrideMetadata = overrideMetadata != null ? new Metadata(overrideMetadata) : null;
    this.defaultRuleSet = ruleSetHandler.transform(configEntity.getDefaultRuleSet());
    this.overrideRuleSet = ruleSetHandler.transform(configEntity.getOverrideRuleSet());
  }

  public ConfigValue(String subject, CompatibilityLevel compatibilityLevel) {
    super(subject);
    this.compatibilityLevel = compatibilityLevel;
  }

  @JsonProperty("alias")
  public String getAlias() {
    return alias;
  }

  @JsonProperty("alias")
  public void setAlias(String alias) {
    this.alias = alias;
  }

  @JsonProperty("aliasForDeks")
  public String getAliasForDeks() {
    return aliasForDeks;
  }

  @JsonProperty("aliasForDeks")
  public void setAliasForDeks(String aliasForDeks) {
    this.aliasForDeks = aliasForDeks;
  }

  @JsonProperty("normalize")
  public Boolean isNormalize() {
    return normalize;
  }

  @JsonProperty("normalize")
  public void setNormalize(Boolean normalize) {
    this.normalize = normalize;
  }

  @JsonProperty("validateFields")
  public Boolean isValidateFields() {
    return validateFields;
  }

  @JsonProperty("validateFields")
  public void setValidateFields(Boolean validateFields) {
    this.validateFields = validateFields;
  }

  @JsonProperty("validateNewSchemas")
  public Boolean isValidateNewSchemas() {
    return validateNewSchemas;
  }

  @JsonProperty("validateNewSchemas")
  public void setValidateNewSchemas(Boolean validateNewSchemas) {
    this.validateNewSchemas = validateNewSchemas;
  }

  @JsonProperty("validateRules")
  public Boolean isValidateRules() {
    return validateRules;
  }

  @JsonProperty("validateRules")
  public void setValidateRules(Boolean validateRules) {
    this.validateRules = validateRules;
  }

  @JsonProperty("compatibilityLevel")
  public CompatibilityLevel getCompatibilityLevel() {
    return compatibilityLevel;
  }

  @JsonProperty("compatibilityLevel")
  public void setCompatibilityLevel(CompatibilityLevel compatibilityLevel) {
    this.compatibilityLevel = compatibilityLevel;
  }

  @JsonProperty("compatibilityPolicy")
  public CompatibilityPolicy getCompatibilityPolicy() {
    return this.compatibilityPolicy;
  }

  @JsonProperty("compatibilityPolicy")
  public void setCompatibilityPolicy(CompatibilityPolicy compatibilityPolicy) {
    this.compatibilityPolicy = compatibilityPolicy;
  }

  @JsonProperty("compatibilityGroup")
  public String getCompatibilityGroup() {
    return this.compatibilityGroup;
  }

  @JsonProperty("compatibilityGroup")
  public void setCompatibilityGroup(String compatibilityGroup) {
    this.compatibilityGroup = compatibilityGroup;
  }

  @JsonProperty("provenanceAlgorithm")
  public ProvenanceAlgorithm getProvenanceAlgorithm() {
    return this.provenanceAlgorithm;
  }

  @JsonProperty("provenanceAlgorithm")
  public void setProvenanceAlgorithm(ProvenanceAlgorithm provenanceAlgorithm) {
    this.provenanceAlgorithm = provenanceAlgorithm;
  }

  @JsonProperty("defaultMetadata")
  public Metadata getDefaultMetadata() {
    return this.defaultMetadata;
  }

  @JsonProperty("defaultMetadata")
  public void setDefaultMetadata(Metadata defaultMetadata) {
    this.defaultMetadata = defaultMetadata;
  }

  @JsonProperty("overrideMetadata")
  public Metadata getOverrideMetadata() {
    return this.overrideMetadata;
  }

  @JsonProperty("overrideMetadata")
  public void setOverrideMetadata(Metadata overrideMetadata) {
    this.overrideMetadata = overrideMetadata;
  }

  @JsonProperty("defaultRuleSet")
  public RuleSet getDefaultRuleSet() {
    return this.defaultRuleSet;
  }

  @JsonProperty("defaultRuleSet")
  public void setDefaultRuleSet(RuleSet defaultRuleSet) {
    this.defaultRuleSet = defaultRuleSet;
  }

  @JsonProperty("overrideRuleSet")
  public RuleSet getOverrideRuleSet() {
    return this.overrideRuleSet;
  }

  @JsonProperty("overrideRuleSet")
  public void setOverrideRuleSet(RuleSet overrideRuleSet) {
    this.overrideRuleSet = overrideRuleSet;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    if (!super.equals(o)) {
      return false;
    }
    ConfigValue that = (ConfigValue) o;
    return Objects.equals(alias, that.alias)
        && Objects.equals(aliasForDeks, that.aliasForDeks)
        && Objects.equals(normalize, that.normalize)
        && Objects.equals(validateFields, that.validateFields)
        && Objects.equals(validateNewSchemas, that.validateNewSchemas)
        && Objects.equals(validateRules, that.validateRules)
        && compatibilityLevel == that.compatibilityLevel
        && Objects.equals(compatibilityPolicy, that.compatibilityPolicy)
        && Objects.equals(compatibilityGroup, that.compatibilityGroup)
        && provenanceAlgorithm == that.provenanceAlgorithm
        && Objects.equals(defaultMetadata, that.defaultMetadata)
        && Objects.equals(overrideMetadata, that.overrideMetadata)
        && Objects.equals(defaultRuleSet, that.defaultRuleSet)
        && Objects.equals(overrideRuleSet, that.overrideRuleSet);
  }

  @Override
  public int hashCode() {
    return Objects.hash(super.hashCode(), alias, aliasForDeks, normalize,
            validateFields, validateNewSchemas, validateRules,
            compatibilityLevel, compatibilityPolicy, compatibilityGroup,
            provenanceAlgorithm, defaultMetadata, overrideMetadata, defaultRuleSet,
            overrideRuleSet);
  }

  @Override
  public String toString() {
    return "ConfigValue{"
        + "alias='" + alias + '\''
        + ", aliasForDeks=" + aliasForDeks
        + ", normalize=" + normalize
        + ", validateFields=" + validateFields
        + ", validateNewSchemas=" + validateNewSchemas
        + ", validateRules=" + validateRules
        + ", compatibilityLevel=" + compatibilityLevel
        + ", compatibilityPolicy='" + compatibilityPolicy + '\''
        + ", compatibilityGroup='" + compatibilityGroup + '\''
        + ", provenanceAlgorithm=" + provenanceAlgorithm
        + ", defaultMetadata=" + defaultMetadata
        + ", overrideMetadata=" + overrideMetadata
        + ", defaultRuleSet=" + defaultRuleSet
        + ", overrideRuleSet=" + overrideRuleSet
        + '}';
  }

  @Override
  public ConfigKey toKey() {
    return new ConfigKey(getSubject());
  }

  public Config toConfigEntity() {
    return new Config(
        alias,
        aliasForDeks,
        normalize,
        validateFields,
        validateNewSchemas,
        validateRules,
        compatibilityLevel != null ? compatibilityLevel.name : null,
        compatibilityPolicy != null ? compatibilityPolicy.name : null,
        compatibilityGroup,
        provenanceAlgorithm != null ? provenanceAlgorithm.name : null,
        defaultMetadata != null ? defaultMetadata.toMetadataEntity() : null,
        overrideMetadata != null ? overrideMetadata.toMetadataEntity() : null,
        defaultRuleSet != null ? defaultRuleSet.toRuleSetEntity() : null,
        overrideRuleSet != null ? overrideRuleSet.toRuleSetEntity() : null
    );
  }

  // Null for null, which clears the field; an unknown name must not clear it, as null would.
  private static ProvenanceAlgorithm provenanceAlgorithmNamed(String name) {
    ProvenanceAlgorithm algorithm = ProvenanceAlgorithm.forName(name);
    if (name != null && algorithm == null) {
      throw new IllegalArgumentException("Invalid provenanceAlgorithm '" + name + "'");
    }
    return algorithm;
  }

  public static ConfigValue update(
      String subject, ConfigValue oldConfig,
      ConfigUpdateRequest newConfig, RuleSetHandler ruleSetHandler
  ) {
    if (oldConfig == null) {
      return new ConfigValue(subject, new Config(newConfig), ruleSetHandler);
    } else if (newConfig == null) {
      return oldConfig;
    } else {
      Optional<io.confluent.kafka.schemaregistry.client.rest.entities.Metadata> optDefaultMd =
          newConfig.getOptionalDefaultMetadata();
      Optional<io.confluent.kafka.schemaregistry.client.rest.entities.Metadata> optOverrideMd =
          newConfig.getOptionalOverrideMetadata();
      Optional<io.confluent.kafka.schemaregistry.client.rest.entities.RuleSet> optDefaultRs =
          newConfig.getOptionalDefaultRuleSet();
      Optional<io.confluent.kafka.schemaregistry.client.rest.entities.RuleSet> optOverrideRs =
          newConfig.getOptionalOverrideRuleSet();
      Metadata defaultMetadata = optDefaultMd != null
          ? (optDefaultMd.isPresent() ? new Metadata(optDefaultMd.get()) : null)
          : oldConfig.getDefaultMetadata();
      Metadata overrideMetadata = optOverrideMd != null
          ? (optOverrideMd.isPresent() ? new Metadata(optOverrideMd.get()) : null)
          : oldConfig.getOverrideMetadata();
      RuleSet defaultRuleSet = optDefaultRs != null
          ? (optDefaultRs.isPresent() ? ruleSetHandler.transform(optDefaultRs.get()) : null)
          : oldConfig.getDefaultRuleSet();
      RuleSet overrideRuleSet = optOverrideRs != null
          ? (optOverrideRs.isPresent() ? ruleSetHandler.transform(optOverrideRs.get()) : null)
          : oldConfig.getOverrideRuleSet();
      return new ConfigValue(
          subject,
          newConfig.getOptionalAlias() != null
              ? newConfig.getAlias() : oldConfig.getAlias(),
          newConfig.getOptionalAliasForDeks() != null
              ? newConfig.getAliasForDeks() : oldConfig.getAliasForDeks(),
          newConfig.isOptionalNormalize() != null
              ? newConfig.isNormalize() : oldConfig.isNormalize(),
          newConfig.isOptionalValidateFields() != null
              ? newConfig.isValidateFields() : oldConfig.isValidateFields(),
          newConfig.isOptionalValidateNewSchemas() != null
              ? newConfig.isValidateNewSchemas() : oldConfig.isValidateNewSchemas(),
          newConfig.isOptionalValidateRules() != null
              ? newConfig.isValidateRules() : oldConfig.isValidateRules(),
          newConfig.getOptionalCompatibilityLevel() != null
              ? CompatibilityLevel.forName(newConfig.getCompatibilityLevel())
              : oldConfig.getCompatibilityLevel(),
          newConfig.getOptionalCompatibilityPolicy() != null
              ? CompatibilityPolicy.forName(newConfig.getCompatibilityPolicy())
              : oldConfig.getCompatibilityPolicy(),
          newConfig.getOptionalCompatibilityGroup() != null
              ? newConfig.getCompatibilityGroup() : oldConfig.getCompatibilityGroup(),
          newConfig.getOptionalProvenanceAlgorithm() != null
              ? provenanceAlgorithmNamed(newConfig.getProvenanceAlgorithm())
              : oldConfig.getProvenanceAlgorithm(),
          defaultMetadata,
          overrideMetadata,
          defaultRuleSet,
          overrideRuleSet
      );
    }
  }
}
