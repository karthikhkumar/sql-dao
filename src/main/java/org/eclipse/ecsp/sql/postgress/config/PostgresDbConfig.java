/*
 *
 *
 * ******************************************************************************
 *
 * Copyright (c) 2023-24 Harman International
 *
 *
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 *
 * you may not use this file except in compliance with the License.
 *
 * You may obtain a copy of the License at
 *
 *
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 *
 * Unless required by applicable law or agreed to in writing, software
 *
 * distributed under the License is distributed on an "AS IS" BASIS,
 *
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *
 * See the License for the specific language governing permissions and
 *
 * limitations under the License.
 *
 *
 *
 * SPDX-License-Identifier: Apache-2.0
 *
 * *******************************************************************************
 *
 *
 */

package org.eclipse.ecsp.sql.postgress.config;

import com.codahale.metrics.MetricRegistry;
import com.codahale.metrics.health.HealthCheckRegistry;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.HikariPoolMXBean;
import jakarta.annotation.PreDestroy;
import org.apache.commons.lang3.StringUtils;
import org.eclipse.ecsp.sql.authentication.CredentialsProvider;
import org.eclipse.ecsp.sql.authentication.DefaultPostgresDbCredentialsProvider;
import org.eclipse.ecsp.sql.dao.constants.HealthConstants;
import org.eclipse.ecsp.sql.dao.constants.MultitenantConstants;
import org.eclipse.ecsp.sql.dao.constants.PostgresDbConstants;
import org.eclipse.ecsp.sql.dao.utils.SqlDaoUtils;
import org.eclipse.ecsp.sql.exception.SqlDaoException;
import org.eclipse.ecsp.sql.multitenancy.DatabaseProperties;
import org.eclipse.ecsp.sql.multitenancy.TenantContext;
import org.eclipse.ecsp.sql.multitenancy.TenantDatabaseProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.DependsOn;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import jakarta.annotation.Nullable;
import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import static org.eclipse.ecsp.sql.dao.constants.PostgresDbConstants.ONE_WAY_TLS_AUTH_MECHANISM;
import static org.postgresql.PGProperty.SSL;
import static org.postgresql.PGProperty.SSL_MODE;
import static org.postgresql.PGProperty.SSL_RESPONSE_TIMEOUT;
import static org.postgresql.PGProperty.SSL_ROOT_CERT;

/**
 * Configuration class for managing PostgresDB connections using HikariCP.
 *
 * <p>
 * This class provides the following functionalities:
 * <ul>
 * <li>Configures a HikariCP connection pool for PostgresDB.</li>
 * <li>Supports retry mechanisms for connection and datasource creation.</li>
 * <li>Validates PostgresDB connection properties.</li>
 * <li>Manages lifecycle events such as initialization and cleanup of connections and
 * datasource.</li>
 * <li>Supports one-way TLS authentication for secure communication with PostgresDB.</li>
 * <li>Integrates with Spring for dependency injection and bean management.</li>
 * <li>Exports health and metrics information for monitoring.</li>
 * <li>Refreshes credentials if enabled.</li>
 * </ul>
 *
 * <p>
 * This class ensures graceful shutdown of connections and the datasource during application
 * termination.
 *
 * <p>
 * Dependencies:
 * <ul>
 * <li>HikariCP for connection pooling</li>
 * <li>Dropwizard Metrics for health and metrics monitoring</li>
 * <li>Spring Framework for dependency injection</li>
 * </ul>
 *
 * <p>
 * Note: Ensure that all required PostgresDB properties are correctly configured in the environment.
 *
 * @author kaushalaroraharman
 * @version 1.1
 * @since 2025-04-15
 */
@Configuration("postgresDbConfig")
@EnableScheduling
public class PostgresDbConfig {

    /** Flag to enable or disable multi-tenancy */
    @Value("${" + MultitenantConstants.MULTITENANCY_ENABLED + ":false}")
    private boolean isMultitenancyEnabled;

    /** The Constant LOGGER. */
    private static final Logger LOGGER = LoggerFactory.getLogger(PostgresDbConfig.class);

    /** Holder for tenantId -> DataSource. */
    private final Map<String, DataSource> targetDataSources = new ConcurrentHashMap<>();

    /** Holder for tenantId -> CredentialsProvider. */
    private final Map<String, CredentialsProvider> credsProviderMap = new ConcurrentHashMap<>();

    /** Contains a map of tenant IDs to their database properties. */
    @Autowired
    @Qualifier("tenantConfigMap")
    private Map<String, TenantDatabaseProperties> tenantConfigMap;

    /** The ctx. */
    @Autowired
    private ApplicationContext ctx;

    /** Utility class for SQL DAO. */
    @Autowired
    private SqlDaoUtils utils;

    /**
     * Method for initializing and constructing target DataSources. If multitenancy is disabled,
     * only the default, i.e. single DataSource is initialized. Else, tenantId
     * specific DataSource is initialized.
     *
     * @return Map of tenant IDs to their corresponding DataSource objects
     */
    @Bean("targetDataSources")
    @DependsOn("credentialsProvider")
    public Map<String, DataSource> constructTargetDataSources() {
        // Initialize TenantContext with multitenancy flag
        TenantContext.initialize(isMultitenancyEnabled);
        if (!isMultitenancyEnabled) {
            LOGGER.info("Multitenancy is disabled. Initializing default tenant DataSource.");
            try {
                DataSource defaultDataSource =
                        initDataSource(MultitenantConstants.DEFAULT_TENANT_ID,
                                tenantConfigMap.get(MultitenantConstants.DEFAULT_TENANT_ID));
                targetDataSources.put(MultitenantConstants.DEFAULT_TENANT_ID, defaultDataSource);
                LOGGER.info("Configured default DataSource for tenant: {}",
                        MultitenantConstants.DEFAULT_TENANT_ID);
            } catch (Exception e) {
                LOGGER.error("Error initializing default DataSource for tenant: {}, exception: {} ",
                        MultitenantConstants.DEFAULT_TENANT_ID, e);
            }
            return targetDataSources;
        }
        LOGGER.info("Initializing DataSources for {} tenant(s).", tenantConfigMap != null ? tenantConfigMap.size() : 0);
        initializeDataSourcesForTenants();
        LOGGER.info("Initialization of target DataSources is complete.");
        return targetDataSources;
    }

    /**
     * Initializes DataSources for each tenant based on the tenant configurations.
     */
    private void initializeDataSourcesForTenants() {
        int threadCount = tenantConfigMap != null ? tenantConfigMap.size() : 1;
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        List<CompletableFuture<Void>> futures = new ArrayList<>();

        for (String tenantId : tenantConfigMap.keySet()) {
            futures.add(CompletableFuture.runAsync(() -> {
                try {
                    DataSource tenantDataSource = initDataSource(tenantId,
                            tenantConfigMap.get(tenantId));
                    targetDataSources.put(tenantId, tenantDataSource);
                    LOGGER.info("Configured DataSource for tenant: {}", tenantId);
                } catch (Exception e) {
                    LOGGER.error("Error initializing DataSource for tenant: {}, exception: {} ",
                            tenantId, e);
                }
            }, executor));
        }
        // Wait for all tasks to complete
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
        executor.shutdown();
    }

    /**
     * Get {@link CredentialsProvider}.
     *
     * @return Map of tenant IDs to their corresponding CredentialsProvider instances
     */
    @Bean("credentialsProvider")
    public Map<String, CredentialsProvider> getCredentialsProvider() {
        if (!isMultitenancyEnabled) {
            LOGGER.info("Multitenancy is disabled. Initializing default tenant CredentialsProvider.");
            try {
                credsProviderMap.put(MultitenantConstants.DEFAULT_TENANT_ID,
                        (CredentialsProvider) utils.getClassInstance(
                                tenantConfigMap.get(MultitenantConstants.DEFAULT_TENANT_ID)
                                        .getCredentialProviderBeanName()));
                LOGGER.info("Successfully loaded credentials provider for default tenant: {}",
                        MultitenantConstants.DEFAULT_TENANT_ID);
            } catch (Exception e) {
                LOGGER.error("Error loading credentials provider for default tenant: {}, exception: {} ",
                        MultitenantConstants.DEFAULT_TENANT_ID, e);
            }
            return credsProviderMap;
        }
        for (String tenantId : tenantConfigMap.keySet()) {
            DatabaseProperties tenantDbProperties = tenantConfigMap.get(tenantId);
            try {
                credsProviderMap.put(tenantId,
                        (CredentialsProvider) utils.getClassInstance(tenantDbProperties.getCredentialProviderBeanName()));
                LOGGER.info("Successfully loaded credentials provider for tenant: {}", tenantId);
            } catch (Exception e) {
                LOGGER.error("Error loading credentials provider for tenant: {}, exception: {}", 
                        tenantId, e.getMessage(), e);
            }
        }
        return credsProviderMap;
    }

    /**
     * Refresh the PostgresDB credentials from a source and create pooled connections. <br>
     * Scheduled to run at a fixed delay interval. <br>
     * Retries for a specified number of times if the connection is not obtained. <br>
     *
     * @throws SQLException - if there is an exception in connecting to the database.
     * @throws InterruptedException - if the connection is interrupted.
     */
    @Scheduled(fixedDelayString = "${" + PostgresDbConstants.POSTGRES_REFRESH_CHECK_INTERVAL
            + ":86400000}")
    public void postgresCredsRefreshJob() throws SQLException, InterruptedException {
        if (!isMultitenancyEnabled) {
            LOGGER.info("Executing credentials refresh job for default tenant.");
            executeCredsRefreshForTenant(MultitenantConstants.DEFAULT_TENANT_ID,
                    tenantConfigMap.get(MultitenantConstants.DEFAULT_TENANT_ID));
            return;
        }
        for (String tenantId : tenantConfigMap.keySet()) {
            DatabaseProperties tenantDbProperties = tenantConfigMap.get(tenantId);
            LOGGER.info("Executing credentials refresh job for tenant: {}.", tenantId);
            executeCredsRefreshForTenant(tenantId, tenantDbProperties);
        }
    }

    private void executeCredsRefreshForTenant(String tenantId, DatabaseProperties props) {
        CredentialsProvider credentialsProvider = credsProviderMap.get(tenantId);
        if (!props.isPostgresCredRefreshEnabled()) {
            LOGGER.info("Postgres credentials refresh is disabled. Skipping the scheduled job.");
            return;
        }
        LOGGER.info("Starting Postgres refresh Job...");
        credentialsProvider.refreshCredentials();
        LOGGER.info("Completed Postgres refresh Job for tenant ID: {}.", tenantId);

        applyProviderCredentials(props, credentialsProvider);

        LOGGER.debug("Cleaning up existing connections for tenant ID: {}.", tenantId);
        cleanupConnections(targetDataSources.get(tenantId));
        LOGGER.info("Creating connection with refreshed credentials...");
        try (Connection connection = createConnections(tenantId, props)) {
            if (!connection.isValid(1)) {
                throw new SqlDaoException("Connection validation failed after credentials refresh for tenant: " + tenantId);
            }
            LOGGER.info(
                    "Connection verified with refreshed credentials for tenant ID: {}.",
                    tenantId);
        } catch (Exception exception) {
            try {
                this.retryConnectionCreation(tenantId, props);
            } catch (InterruptedException | SQLException e) {
                LOGGER.error(
                        "Exception occurred while retrying connection creation for tenant ID: {} "
                                + "when refreshing credentials. Error is: {}",
                        tenantId, e);
            }
        }
    }

    /**
     * Retry connection creation.
     *
     * @throws InterruptedException the interrupted exception
     * @throws SQLException the SQL exception
     */
    private void retryConnectionCreation(String tenantId, DatabaseProperties dbProperties)
            throws InterruptedException, SQLException {
        int connectionRetryCount = dbProperties.getConnectionRetryCount();
        int connectionRetryDelay = dbProperties.getConnectionRetryDelay();
        do {
            try {
                Thread.sleep(connectionRetryDelay);
                LOGGER.info("Retrying the connection creation for tenant ID: {}. Attempts left: {}",
                        tenantId, connectionRetryCount);
                connectionRetryCount--;
                dbProperties.setConnectionRetryCount(connectionRetryCount);
                try (Connection connection = createConnections(tenantId, dbProperties)) {
                    if (connection.isValid(1)) {
                        LOGGER.info("Connection validated successfully for tenant ID: {}. Retry successful.", tenantId);
                        return;
                    }
                    LOGGER.warn("Connection validation failed for tenant ID: {}. Retrying...", tenantId);
                }
            } catch (Exception e) {
                if (connectionRetryCount == 0) {
                    LOGGER.error("All retry attempts are exhausted for connection creation with exception ", e);
                    throw new SqlDaoException("All retry attempts are exhausted for connection creation");
                }
                LOGGER.error("Exception occurred in retrying the connection creation", e);
            }
        } while (connectionRetryCount > 0);
    }
    /**
     * Creates the connections.
     *
     * @return the connection
     */
    private Connection createConnections(String tenantId, DatabaseProperties dbProperties) {
        HikariDataSource hds = (HikariDataSource) targetDataSources.get(tenantId);
        hds.setUsername(dbProperties.getUserName());
        hds.setPassword(dbProperties.getPassword());
        Connection conn = null;
        try {
            conn = hds.getConnection();
            LOGGER.info("Connection created successfully for tenantId: {}", tenantId);
        } catch (Exception exception) {
            throw new SqlDaoException("Exception occurred in creating the connection for tenantId: " + tenantId, exception);
        } finally {
            LOGGER.info("Printing connection details for tenant ID: {}.", tenantId);
            this.printConnections(hds.getHikariPoolMXBean());
        }
        return conn;
    }

    /**
     * Prints the connections.
     *
     * @param hikariPoolMxBean the hikari pool mx bean
     */
    private void printConnections(HikariPoolMXBean hikariPoolMxBean) {
        LOGGER.debug("Total connections {}", hikariPoolMxBean.getTotalConnections());
        LOGGER.debug("Active connections {}", hikariPoolMxBean.getActiveConnections());
        LOGGER.debug("Idle connections {}", hikariPoolMxBean.getIdleConnections());
    }

    /**
     * This method will create datasource and connection using the provided parameters.
     *
     * @param tenantId The unique identifier for the tenant
     * @param dbProperties Database properties configuration for the tenant
     * @return DataSource instance configured for the specified tenant
     * @throws InterruptedException if the thread is interrupted while waiting
     * @throws SQLException if a database access error occurs
     */
    public DataSource initDataSource(String tenantId, DatabaseProperties dbProperties)
            throws InterruptedException, SQLException {
        CredentialsProvider credsProvider = credsProviderMap.get(tenantId);
        LOGGER.info("Initializing datasource for tenant: {}", tenantId);
        try {
            applyProviderCredentials(dbProperties, credsProvider);
            validate(dbProperties);
            return createAndGetDataSource(dbProperties);
        } catch (Exception exception) {
            LOGGER.error("Error occurred while creating the datasource: {} for tenantId: {}",
                    exception, tenantId);
            int dataSourceRetryCount = dbProperties.getDataSourceRetryCount();
            DataSource dataSource = targetDataSources.get(tenantId);
            while (dataSourceRetryCount > 0 && dataSource == null) {
                applyProviderCredentials(dbProperties, credsProvider);
                try {
                    --dataSourceRetryCount;
                    LOGGER.info("Retrying datasource creation for tenant: {}, attempts left: {}",
                            tenantId, dataSourceRetryCount);
                    dataSource = createAndGetDataSource(dbProperties);
                    return dataSource;
                } catch (Exception ex) {
                    if (dataSourceRetryCount == 0) {
                        LOGGER.error("Failed to create the datasource for tenant: {}", tenantId, ex);
                        throw new SqlDaoException("Retry Attempts exhausted for creating the datasource", ex);
                    }
                    LOGGER.error( "Error occurred in creating the datasource for tenant: {}, exception is: {}",
                            tenantId, ex);
                    Thread.sleep(dbProperties.getDataSourceRetryDelay());
                }
            }
        }
        try (Connection connection = targetDataSources.get(tenantId).getConnection()) {
            LOGGER.info("Datasource and connection created successfully for tenantId: {}", tenantId);
        } catch (Exception exception) {
            LOGGER.error( "Exception occurred while creating connection for tenantId: {}, exception is: {}",
                    tenantId, exception);
            this.retryConnectionCreation(tenantId, dbProperties);
        }
        return null;
    }

    /**
     * Copies the credentials of the provider into the datasource properties. In multitenancy mode the shared
     * {@link DefaultPostgresDbCredentialsProvider} only holds the global {@code postgres.username} and
     * {@code postgres.password}, so the tenant's own {@code user-name} and {@code password} take precedence and the
     * global values are used only when the tenant leaves them blank. Any other provider, and the single-tenant mode,
     * always supply the credentials.
     */
    private void applyProviderCredentials(DatabaseProperties dbProperties, CredentialsProvider credsProvider) {
        if (isMultitenancyEnabled && credsProvider instanceof DefaultPostgresDbCredentialsProvider) {
            dbProperties.setUserName(
                    StringUtils.defaultIfBlank(dbProperties.getUserName(), credsProvider.getUserName()));
            dbProperties.setPassword(
                    StringUtils.defaultIfBlank(dbProperties.getPassword(), credsProvider.getPassword()));
            return;
        }
        dbProperties.setUserName(credsProvider.getUserName());
        dbProperties.setPassword(credsProvider.getPassword());
    }

    /**
     * Cleanup connections and datasource.
     */
    @PreDestroy
    private void destroy() {
        LOGGER.info("Destroying Postgres connections and dataSources...");
        for (Map.Entry<String, DataSource> entry : targetDataSources.entrySet()) {
            cleanupConnections(entry.getValue());
            cleanupDataSource(entry.getValue());
        }
    }

    /**
     * Validate Postgres configurations.
     */
    private void validate(DatabaseProperties dbProperties) {

        List<String> inValidConfAttributes = new ArrayList<>();

        if (StringUtils.isEmpty(dbProperties.getJdbcUrl())) {
            inValidConfAttributes.add(PostgresDbConstants.POSTGRES_JDBC_URL);
        }
        if (StringUtils.isEmpty(dbProperties.getUserName())) {
            inValidConfAttributes.add(PostgresDbConstants.POSTGRES_USERNAME);
        }
        if (StringUtils.isEmpty(dbProperties.getPassword())) {
            inValidConfAttributes.add(PostgresDbConstants.POSTGRES_PASSWORD);
        }
        if (StringUtils.isEmpty(dbProperties.getDriverClassName())) {
            inValidConfAttributes.add(PostgresDbConstants.POSTGRES_DRIVER_CLASS_NAME);
        }
        if (dbProperties.getSchema() != null && StringUtils.isBlank(dbProperties.getSchema())) {
            inValidConfAttributes.add("schema");
        }
        if (dbProperties.getMaxPoolSize() == 0) {
            inValidConfAttributes.add(PostgresDbConstants.POSTGRES_MAX_POOL_SIZE);
        }
        if (!inValidConfAttributes.isEmpty()) {
            throw new IllegalArgumentException(
                    "Missing or Invalid PostgresDB connection properties: "
                            + inValidConfAttributes.toString());
        }
    }

    /**
     * Creates the and get data source.
     *
     * @return the data source
     */
    public DataSource createAndGetDataSource(DatabaseProperties dbProperties) {

        HikariConfig config = new HikariConfig();

        config.setJdbcUrl(dbProperties.getJdbcUrl());
        // validate() already ensures schema, if set, is non-blank
        if (dbProperties.getSchema() != null) {
            config.setSchema(dbProperties.getSchema());
        }
        config.setUsername(dbProperties.getUserName());
        config.setPassword(dbProperties.getPassword());
        config.setDriverClassName(dbProperties.getDriverClassName());
        config.setMaximumPoolSize(dbProperties.getMaxPoolSize());
        config.setMinimumIdle(dbProperties.getMinPoolSize());
        config.setIdleTimeout(dbProperties.getMaxIdleTime());
        config.setPoolName(dbProperties.getPoolName());
        config.setConnectionTimeout(dbProperties.getConnectionTimeoutMs());
        config.setKeepaliveTime(dbProperties.getKeepAliveTime());
        config.addHealthCheckProperty(HealthConstants.POSTGRES_EXPECTED_99_PI_MS,
                dbProperties.getExpected99thPercentileMsValue());
        config.addDataSourceProperty(PostgresDbConstants.POSTGRES_DS_CACHE_PREPARED_STATEMENTS,
                dbProperties.getCachePrepStmts());
        config.addDataSourceProperty(PostgresDbConstants.POSTGRES_DS_PREPARED_STATEMENT_CACHE_SIZE,
                dbProperties.getPrepStmtCacheSize());
        config.addDataSourceProperty(
                PostgresDbConstants.POSTGRES_DS_PREPARED_STATEMENT_CACHE_SQL_LIMIT,
                dbProperties.getPrepStmtCacheSqlLimit());
        config.setHealthCheckRegistry(new HealthCheckRegistry());
        config.setMetricRegistry(new MetricRegistry());

        if (dbProperties.getAuthMechanism().equalsIgnoreCase(ONE_WAY_TLS_AUTH_MECHANISM)) {
            LOGGER.debug("One way ssl communication is enabled with postgres");
            config.addDataSourceProperty(SSL.getName(), Boolean.TRUE);
            config.addDataSourceProperty(SSL_MODE.getName(), dbProperties.getSslMode());
            config.addDataSourceProperty(SSL_RESPONSE_TIMEOUT.getName(),
                    dbProperties.getSslResponseTimeout());
            config.addDataSourceProperty(SSL_ROOT_CERT.getName(), dbProperties.getRootCrtPath());
            LOGGER.debug(
                    "Parameters passed are sslmode: {} , sslResponseTimeout: {} ,"
                            + "sslRootCrtPath: {} ",
                    dbProperties.getSslMode(), dbProperties.getSslResponseTimeout(),
                    dbProperties.getRootCrtPath());
        }
        return new HikariDataSource(config);
    }

    /**
     * Cleanup data source.
     */
    public void cleanupDataSource(DataSource dataSource) {
        if (dataSource instanceof HikariDataSource hikariDataSource) {
            LOGGER.info("Closing data source...");
            hikariDataSource.close();
        }
    }

    /**
     * Cleanup connections.
     */
    private void cleanupConnections(DataSource dataSource) {
        LOGGER.info("Closing the connections");
        HikariDataSource hikariDataSource = (HikariDataSource) dataSource;
        HikariPoolMXBean hikariPoolMxBean = hikariDataSource.getHikariPoolMXBean();
        hikariPoolMxBean.softEvictConnections();
        try {
            Connection conn = hikariDataSource.getConnection();
            hikariDataSource.evictConnection(conn);
            dataSource.getConnection().close();
            conn.close();
            LOGGER.info("connection closed successfully");
        } catch (Exception exception) {
            LOGGER.error("Exception occurred while closing the connection", exception);
        }
        this.printConnections(hikariPoolMxBean);
    }

        /**
     * Adds or updates a credentials provider for a specific tenant.
     * 
     * @param tenantId The unique identifier for the tenant
     * @param credentialProviderBeanName The bean name of the credentials provider to instantiate
     * @return The created CredentialsProvider instance
     */
    public CredentialsProvider addOrUpdateCredentialsProvider(String tenantId, String credentialProviderBeanName) {
        LOGGER.info("Adding/updating credentials provider for tenant: {}", tenantId);
        try {
            CredentialsProvider credentialsProvider = 
                (CredentialsProvider) utils.getClassInstance(credentialProviderBeanName);
            credsProviderMap.put(tenantId, credentialsProvider);
            LOGGER.info("Successfully added/updated credentials provider for tenant: {}", tenantId);
            return credentialsProvider;
        } catch (Exception e) {
            LOGGER.error("Failed to add credentials provider for tenant: {}", tenantId, e);
            throw new SqlDaoException("Failed to add credentials provider for tenant: " + tenantId, e);
        }
    }

    /**
     * Removes a credentials provider for a specific tenant.
     * 
     * @param tenantId The unique identifier for the tenant
     */
    public void removeCredentialsProvider(String tenantId) {
        LOGGER.info("Removing credentials provider for tenant: {}", tenantId);
        credsProviderMap.remove(tenantId);
        LOGGER.info("Successfully removed credentials provider for tenant: {}", tenantId);
    }

    /**
     * Returns the credentials provider currently registered for a tenant.
     *
     * @param tenantId The unique identifier for the tenant
     * @return the registered provider, or empty
     */
    public Optional<CredentialsProvider> findCredentialsProvider(String tenantId) {
        return Optional.ofNullable(credsProviderMap.get(tenantId));
    }

    /**
     * Restores a tenant's previous credentials provider after a failed onboarding, so that the scheduled
     * credentials refresh never applies the new credentials to the previous pool.
     *
     * @param tenantId The unique identifier for the tenant
     * @param previous The previous provider, or {@code null} to remove the tenant's provider
     */
    public void restoreCredentialsProvider(String tenantId, @Nullable CredentialsProvider previous) {
        if (previous == null) {
            credsProviderMap.remove(tenantId);
        } else {
            credsProviderMap.put(tenantId, previous);
        }
        LOGGER.info("Restored previous credentials provider for tenant: {}", tenantId);
    }
}
