/*
 *
 *
 *   ******************************************************************************
 *
 *    Copyright (c) 2023-24 Harman International
 *
 *
 *
 *    Licensed under the Apache License, Version 2.0 (the "License");
 *
 *    you may not use this file except in compliance with the License.
 *
 *    You may obtain a copy of the License at
 *
 *
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 *
 *    Unless required by applicable law or agreed to in writing, software
 *
 *    distributed under the License is distributed on an "AS IS" BASIS,
 *
 *    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *
 *    See the License for the specific language governing permissions and
 *
 *    limitations under the License.
 *
 *
 *
 *    SPDX-License-Identifier: Apache-2.0
 *
 *    *******************************************************************************
 *
 *
 */

package org.eclipse.ecsp.sql.migration;

import org.apache.commons.lang3.StringUtils;
import org.eclipse.ecsp.sql.dao.constants.MigrationConstants;
import org.eclipse.ecsp.sql.migration.MigrationDataSourceResolver.DatabaseTarget;
import org.eclipse.ecsp.sql.migration.MigrationException.MigrationErrorCode;
import org.eclipse.ecsp.sql.multitenancy.TenantDatabaseProperties;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;

/**
 * Configuration checks that always fail startup, whatever the {@code startup-mode} is.
 */
@Component
@ConditionalOnLiquibaseEnabled
public class MigrationConfigurationValidator {

    private static final Pattern CURRENT_SCHEMA_PARAMETER =
            Pattern.compile("[?&]currentSchema=", Pattern.CASE_INSENSITIVE);

    private final SqlDaoLiquibaseProperties properties;
    private final MigrationDataSourceResolver resolver;
    private final Environment environment;

    /**
     * Creates the validator.
     *
     * @param properties the Liquibase migration properties
     * @param resolver the migration datasource resolver
     * @param environment the Spring environment
     */
    public MigrationConfigurationValidator(SqlDaoLiquibaseProperties properties, MigrationDataSourceResolver resolver,
            Environment environment) {
        this.properties = properties;
        this.resolver = resolver;
        this.environment = environment;
    }

    /**
     * Validates the global configuration, every tenant, and every database.
     *
     * @param tenants the tenants by identifier
     * @throws MigrationException with {@link MigrationErrorCode#INVALID_CONFIGURATION} listing every problem
     */
    public void validate(Map<String, TenantDatabaseProperties> tenants) {
        List<String> errors = new ArrayList<>(validateGlobal());
        new TreeMap<>(tenants).forEach((tenantId, tenant) -> errors.addAll(validateTenant(tenantId, tenant)));
        errors.addAll(validateDatabases(tenants));
        if (!errors.isEmpty()) {
            throw new MigrationException("Invalid Liquibase migration configuration:" + System.lineSeparator()
                    + " - " + String.join(System.lineSeparator() + " - ", errors), null,
                    MigrationErrorCode.INVALID_CONFIGURATION);
        }
    }

    /**
     * Validates one tenant. Used at startup and for each runtime onboarding.
     *
     * @param tenantId the tenant identifier
     * @param tenant the tenant properties
     * @return the problems found, empty when valid
     */
    public List<String> validateTenant(String tenantId, TenantDatabaseProperties tenant) {
        List<String> errors = new ArrayList<>();
        String prefix = "tenants.profile." + tenantId + ": ";
        if (tenant.getSchema() != null && tenant.getJdbcUrl() != null
                && CURRENT_SCHEMA_PARAMETER.matcher(tenant.getJdbcUrl()).find()) {
            errors.add(prefix + "jdbc-url must not carry currentSchema when schema is set, because PgJDBC lets URL "
                    + "parameters override the search path that sql-dao sets");
        }
        return errors;
    }

    private List<String> validateGlobal() {
        List<String> errors = new ArrayList<>();
        if (StringUtils.isBlank(this.properties.getChangeLog())) {
            errors.add("sqldao.liquibase.change-log is required when sqldao.liquibase.enabled=true");
        }
        if (Boolean.TRUE.equals(
                this.environment.getProperty(MigrationConstants.DEFER_DATASOURCE_INITIALIZATION, Boolean.class))) {
            errors.add(MigrationConstants.DEFER_DATASOURCE_INITIALIZATION + "=true is not supported: it makes "
                    + "Hibernate initialize before the Liquibase migrations");
        }
        if (this.properties.getParallelism() < 1) {
            errors.add("sqldao.liquibase.parallelism must be at least 1 but is " + this.properties.getParallelism());
        }
        if (this.properties.getRetry().getMaxAttempts() < 1) {
            errors.add("sqldao.liquibase.retry.max-attempts must be at least 1 but is "
                    + this.properties.getRetry().getMaxAttempts());
        }
        if (this.properties.getRetry().getDelayMs() < 0) {
            errors.add("sqldao.liquibase.retry.delay-ms must not be negative but is "
                    + this.properties.getRetry().getDelayMs());
        }
        errors.addAll(validateAdminAliases());
        return errors;
    }

    private List<String> validateAdminAliases() {
        List<String> errors = new ArrayList<>();
        Map<String, String> aliasByDatabase = new HashMap<>();
        new TreeMap<>(this.properties.getAdmin()).forEach((alias, admin) -> {
            if (StringUtils.isBlank(admin.getJdbcUrl())) {
                errors.add("sqldao.liquibase.admin." + alias + ".jdbc-url is required");
                return;
            }
            String database = MigrationDataSourceResolver.normalizeJdbcUrl(admin.getJdbcUrl());
            String other = aliasByDatabase.putIfAbsent(database, alias);
            if (other != null) {
                errors.add("sqldao.liquibase.admin." + other + " and sqldao.liquibase.admin." + alias
                        + " point to the same database");
            }
        });
        return errors;
    }

    private List<String> validateDatabases(Map<String, TenantDatabaseProperties> tenants) {
        List<String> errors = new ArrayList<>();
        if (StringUtils.isBlank(this.properties.getPublicChangeLog())) {
            return errors;
        }
        for (DatabaseTarget target : this.resolver.distinctDatabases(tenants)) {
            if (target.adminAlias() == null) {
                errors.add("sqldao.liquibase.public-change-log is set, but no admin alias resolves for database "
                        + target.key() + " (tenants " + target.tenantIds() + "); Phase 1 never runs on a tenant pool");
            }
        }
        return errors;
    }
}
