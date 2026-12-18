/* Copyright 2026 Alfa Financial Software
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.alfasoftware.morf.jdbc.postgresql;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.containsString;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Optional;

import org.alfasoftware.morf.jdbc.RuntimeSqlException;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

/**
 * Tests the catalogue checks and failure classification {@link PostgreSQLDialect} provides for deferred indexes. The
 * queries themselves run against a real PostgreSQL in the integration tests.
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
public class TestPostgreSQLDeferredIndexSupport {

  private final Connection connection = mock(Connection.class);
  private final PreparedStatement statement = mock(PreparedStatement.class);
  private final ResultSet resultSet = mock(ResultSet.class);


  /**
   * Every query returns the mocked result set.
   */
  @Before
  public void setUp() throws SQLException {
    when(connection.prepareStatement(anyString())).thenReturn(statement);
    when(statement.executeQuery()).thenReturn(resultSet);
  }


  /**
   * A valid index is reported valid; the query matches the index, its table and the configured schema.
   */
  @Test
  public void testIsIndexValid() throws SQLException {
    // given
    when(resultSet.next()).thenReturn(true);
    when(resultSet.getBoolean(1)).thenReturn(true);

    // when
    Optional<Boolean> valid = new PostgreSQLDialect("testschema").isIndexValid(connection, "Customer", "Customer_1");

    // then
    assertEquals(Optional.of(true), valid);
    assertThat(preparedSql(), allOf(containsString("pg_index"), containsString("indexrelid"), containsString("indrelid"), containsString("pg_namespace")));
    verify(statement).setString(1, "Customer_1");
    verify(statement).setString(2, "Customer");
    verify(statement).setString(3, "testschema");
  }


  /**
   * An index a failed concurrent build left behind is reported invalid.
   */
  @Test
  public void testIsIndexValidInvalid() throws SQLException {
    // given
    when(resultSet.next()).thenReturn(true);
    when(resultSet.getBoolean(1)).thenReturn(false);

    // when
    Optional<Boolean> valid = new PostgreSQLDialect("testschema").isIndexValid(connection, "Customer", "Customer_1");

    // then
    assertEquals(Optional.of(false), valid);
  }


  /**
   * A missing index is reported absent.
   */
  @Test
  public void testIsIndexValidAbsent() throws SQLException {
    // given
    when(resultSet.next()).thenReturn(false);

    // when
    Optional<Boolean> valid = new PostgreSQLDialect("testschema").isIndexValid(connection, "Customer", "Customer_1");

    // then
    assertEquals(Optional.empty(), valid);
  }


  /**
   * Without a configured schema, the index is looked for in the current schema.
   */
  @Test
  public void testIsIndexValidWithoutSchema() throws SQLException {
    // given
    when(resultSet.next()).thenReturn(false);

    // when
    new PostgreSQLDialect(null).isIndexValid(connection, "Customer", "Customer_1");

    // then
    assertThat(preparedSql(), containsString("current_schema()"));
  }


  /**
   * A database error is not hidden.
   */
  @Test
  public void testIsIndexValidError() throws SQLException {
    // given
    when(statement.executeQuery()).thenThrow(new SQLException("connection lost", "08006"));
    PostgreSQLDialect dialect = new PostgreSQLDialect("testschema");

    // when / then
    assertThrows(RuntimeSqlException.class, () -> dialect.isIndexValid(connection, "Customer", "Customer_1"));
  }


  /**
   * A build of the index running in another session is reported; the query reads the progress of index builds.
   */
  @Test
  public void testIsIndexBuildInProgress() throws SQLException {
    // given
    when(resultSet.next()).thenReturn(true);

    // when
    Optional<Boolean> inProgress = new PostgreSQLDialect("testschema").isIndexBuildInProgress(connection, "Customer", "Customer_1");

    // then
    assertEquals(Optional.of(true), inProgress);
    assertThat(preparedSql(), allOf(containsString("pg_stat_progress_create_index"), containsString("index_relid")));
    verify(statement).setString(1, "Customer_1");
    verify(statement).setString(2, "Customer");
    verify(statement).setString(3, "testschema");
  }


  /**
   * No build of the index running is reported as such.
   */
  @Test
  public void testIsIndexBuildNotInProgress() throws SQLException {
    // given
    when(resultSet.next()).thenReturn(false);

    // when
    Optional<Boolean> inProgress = new PostgreSQLDialect("testschema").isIndexBuildInProgress(connection, "Customer", "Customer_1");

    // then
    assertEquals(Optional.of(false), inProgress);
  }


  /**
   * Before PostgreSQL 12 the progress view does not exist, so whether a build is running cannot be told.
   */
  @Test
  public void testIsIndexBuildInProgressUnknown() throws SQLException {
    // given
    when(statement.executeQuery()).thenThrow(new SQLException("relation \"pg_stat_progress_create_index\" does not exist", "42P01"));

    // when
    Optional<Boolean> inProgress = new PostgreSQLDialect("testschema").isIndexBuildInProgress(connection, "Customer", "Customer_1");

    // then
    assertEquals(Optional.empty(), inProgress);
  }


  /**
   * Duplicate keys and a missing column cannot be fixed by retrying; other failures can.
   */
  @Test
  public void testNonRetryableFailures() {
    // given
    PostgreSQLDialect dialect = new PostgreSQLDialect("testschema");

    // when / then
    assertTrue(dialect.isNonRetryableIndexBuildFailure(new SQLException("could not create unique index", "23505")));
    assertTrue(dialect.isNonRetryableIndexBuildFailure(new SQLException("column does not exist", "42703")));
    assertFalse(dialect.isNonRetryableIndexBuildFailure(new SQLException("canceling statement due to lock timeout", "55P03")));
    assertFalse(dialect.isNonRetryableIndexBuildFailure(new SQLException("no state")));
  }


  /**
   * An index name already in use means another build got there first.
   */
  @Test
  public void testIndexAlreadyExistsFailure() {
    // given
    PostgreSQLDialect dialect = new PostgreSQLDialect("testschema");

    // when / then
    assertTrue(dialect.isIndexAlreadyExistsFailure(new SQLException("relation \"customer_1\" already exists", "42P07")));
    assertFalse(dialect.isIndexAlreadyExistsFailure(new SQLException("could not create unique index", "23505")));
  }


  /**
   * @return the SQL the dialect prepared.
   */
  private String preparedSql() throws SQLException {
    ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
    verify(connection).prepareStatement(sql.capture());
    return sql.getValue();
  }
}
