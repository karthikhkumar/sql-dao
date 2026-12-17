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

package org.eclipse.ecsp.sql.postgress.config;

import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.HikariPoolMXBean;
import org.eclipse.ecsp.sql.authentication.CredentialsProvider;
import org.eclipse.ecsp.sql.authentication.DefaultPostgresDbCredentialsProvider;
import org.eclipse.ecsp.sql.exception.SqlDaoException;
import org.eclipse.ecsp.sql.multitenancy.TenantDatabaseProperties;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.context.ApplicationContext;
import org.springframework.test.util.ReflectionTestUtils;
import javax.sql.DataSource;
import java.sql.Connection;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Test class for {@link PostgresDbConfig}.
 *
 */
class PostgresConfigJunitTest {

    /** The ctx. */
    @Mock
    ApplicationContext ctx;

    /** The postgres db config. */
    @InjectMocks
    PostgresDbConfig postgresDbConfig;

    /** The connection. */
    @Mock
    Connection connection;

    /** The data source. */
    @Mock
    DataSource dataSource;

    @Mock
    Map<Object, Object> targetDataSources;

    @Mock
    Map<String, CredentialsProvider> credentialsProviderMap;

    /** The default postgres db credentials provider. */
    DefaultPostgresDbCredentialsProvider defaultPostgresDbCredentialsProvider;

    /** The Constant THREE. */
    public static final int THREE = 3;
    
    /** The Constant THIRTY_THREE. */
    public static final int THIRTY_THREE = 30;

    private static final String TENANT_ID = "tenant3";

    /** Global postgres.username and postgres.password held by the default credentials provider. */
    private static final String GLOBAL_CREDENTIAL = "postgresql";

    /**
     * Initializes Mockito-managed test fields.
     */
    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
    }

    /**
     * Test failure datasource creation.
     */
    @Test
    void testFailureDatasourceCreation() {
        defaultPostgresDbCredentialsProvider = new DefaultPostgresDbCredentialsProvider();
        ReflectionTestUtils.setField(postgresDbConfig, "credsProviderMap", credentialsProviderMap);
        ReflectionTestUtils.setField(defaultPostgresDbCredentialsProvider, "userName", "testUser");
        ReflectionTestUtils.setField(defaultPostgresDbCredentialsProvider, "password", "testPassword");
        // Create a dummy TenantDatabaseProperties for the test
        TenantDatabaseProperties dbProps = new TenantDatabaseProperties();
        dbProps.setDataSourceRetryCount(THREE);
        dbProps.setDataSourceRetryDelay(THIRTY_THREE);
        dbProps.setConnectionRetryCount(THREE);
        dbProps.setConnectionRetryDelay(THIRTY_THREE);
        dbProps.setCredentialProviderBeanName(
            defaultPostgresDbCredentialsProvider.getClass().getName());
        when(credentialsProviderMap.get(anyString())).thenReturn(defaultPostgresDbCredentialsProvider);
        Exception e = assertThrows(SqlDaoException.class, () -> postgresDbConfig.initDataSource("default", dbProps));
        assertTrue(e.getMessage().contains("Retry Attempts exhausted for creating the datasource"));
    }

    /**
     * Validates that a blank schema is rejected during config validation while still allowing null/omitted schema.
     */
    @Test
    void testValidateRejectsBlankSchemaWhenProvided() {
        TenantDatabaseProperties dbProps = new TenantDatabaseProperties();
        dbProps.setJdbcUrl("jdbc:postgresql://localhost:5432/testdb");
        dbProps.setUserName("testUser");
        dbProps.setPassword("testPassword");
        dbProps.setDriverClassName("org.postgresql.Driver");
        dbProps.setMaxPoolSize(5);
        dbProps.setSchema("   ");

        IllegalArgumentException exception = assertThrows(IllegalArgumentException.class,
                () -> ReflectionTestUtils.invokeMethod(postgresDbConfig, "validate", dbProps));

        assertTrue(exception.getMessage().contains("schema"));
    }

    /**
     * With the default credentials provider, a tenant's own credentials win in multitenancy mode and the global
     * ones are only a fallback, while single-tenant mode keeps using the global ones.
     */
    @ParameterizedTest
    @CsvSource(value = {
        "true, postgres, Postgres222, postgres, Postgres222",
        "true, NULL, NULL, postgresql, postgresql",
        "false, postgres, Postgres222, postgresql, postgresql"
    }, nullValues = "NULL")
    void testInitDataSourceCredentialsWithDefaultProvider(boolean multitenancyEnabled, String tenantUserName,
            String tenantPassword, String expectedUserName, String expectedPassword) throws Exception {
        useDefaultProviderWithGlobalCredentials(multitenancyEnabled);
        PostgresDbConfig config = spy(postgresDbConfig);
        doReturn(dataSource).when(config).createAndGetDataSource(any());
        TenantDatabaseProperties dbProps = tenantProperties(tenantUserName, tenantPassword);

        assertSame(dataSource, config.initDataSource(TENANT_ID, dbProps));

        assertEquals(expectedUserName, dbProps.getUserName());
        assertEquals(expectedPassword, dbProps.getPassword());
    }

    /**
     * The scheduled credentials refresh must not replace a tenant's own credentials with the global ones.
     */
    @Test
    void testCredsRefreshKeepsTenantCredentialsWithDefaultProvider() throws Exception {
        useDefaultProviderWithGlobalCredentials(true);
        TenantDatabaseProperties dbProps = tenantProperties("postgres", "Postgres222");
        dbProps.setPostgresCredRefreshEnabled(true);
        ReflectionTestUtils.setField(postgresDbConfig, "tenantConfigMap", Map.of(TENANT_ID, dbProps));
        HikariDataSource tenantPool = mock(HikariDataSource.class);
        when(tenantPool.getHikariPoolMXBean()).thenReturn(mock(HikariPoolMXBean.class));
        when(tenantPool.getConnection()).thenReturn(connection);
        when(connection.isValid(1)).thenReturn(true);
        @SuppressWarnings("unchecked")
        Map<String, DataSource> pools =
                (Map<String, DataSource>) ReflectionTestUtils.getField(postgresDbConfig, "targetDataSources");
        pools.put(TENANT_ID, tenantPool);

        postgresDbConfig.postgresCredsRefreshJob();

        verify(tenantPool).setUsername("postgres");
        verify(tenantPool).setPassword("Postgres222");
    }

    private void useDefaultProviderWithGlobalCredentials(boolean multitenancyEnabled) {
        defaultPostgresDbCredentialsProvider = new DefaultPostgresDbCredentialsProvider();
        ReflectionTestUtils.setField(defaultPostgresDbCredentialsProvider, "userName", GLOBAL_CREDENTIAL);
        ReflectionTestUtils.setField(defaultPostgresDbCredentialsProvider, "password", GLOBAL_CREDENTIAL);
        ReflectionTestUtils.setField(postgresDbConfig, "isMultitenancyEnabled", multitenancyEnabled);
        ReflectionTestUtils.setField(postgresDbConfig, "credsProviderMap", credentialsProviderMap);
        when(credentialsProviderMap.get(anyString())).thenReturn(defaultPostgresDbCredentialsProvider);
    }

    private static TenantDatabaseProperties tenantProperties(String userName, String password) {
        TenantDatabaseProperties dbProps = new TenantDatabaseProperties();
        dbProps.setJdbcUrl("jdbc:postgresql://localhost:5432/" + TENANT_ID);
        dbProps.setUserName(userName);
        dbProps.setPassword(password);
        return dbProps;
    }

}
