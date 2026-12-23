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

package org.alfasoftware.morf.jdbc.oracle;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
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

import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

/**
 * Tests the catalogue checks and failure classification {@link OracleDialect} provides for deferred indexes.
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
public class TestOracleDeferredIndexSupport {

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
   * With a schema configured, the index is looked up in ALL_INDEXES by owner, table and name.
   */
  @Test
  public void testIsIndexValidWithSchema() throws SQLException {
    // given
    when(resultSet.next()).thenReturn(true);
    when(resultSet.getString(1)).thenReturn("VALID");

    // when
    Optional<Boolean> valid = new OracleDialect("testschema").isIndexValid(connection, "Customer", "Customer_1");

    // then
    assertEquals(Optional.of(true), valid);
    assertThat(preparedSql(), containsString("ALL_INDEXES"));
    verify(statement).setString(1, "TESTSCHEMA");
    verify(statement).setString(2, "CUSTOMER");
    verify(statement).setString(3, "CUSTOMER_1");
  }


  /**
   * Without a schema, the index is looked up in USER_INDEXES by table and name.
   */
  @Test
  public void testIsIndexValidWithoutSchema() throws SQLException {
    // given
    when(resultSet.next()).thenReturn(true);
    when(resultSet.getString(1)).thenReturn("VALID");

    // when
    Optional<Boolean> valid = new OracleDialect(null).isIndexValid(connection, "Customer", "Customer_1");

    // then
    assertEquals(Optional.of(true), valid);
    assertThat(preparedSql(), containsString("USER_INDEXES"));
    verify(statement).setString(1, "CUSTOMER");
    verify(statement).setString(2, "CUSTOMER_1");
  }


  /**
   * An unusable index is reported invalid.
   */
  @Test
  public void testIsIndexValidUnusable() throws SQLException {
    // given
    when(resultSet.next()).thenReturn(true);
    when(resultSet.getString(1)).thenReturn("UNUSABLE");

    // when
    Optional<Boolean> valid = new OracleDialect("testschema").isIndexValid(connection, "Customer", "Customer_1");

    // then
    assertEquals(Optional.of(false), valid);
  }


  /**
   * An index whose online build has not finished, or was interrupted and not cleaned up yet, is not valid.
   */
  @Test
  public void testIsIndexValidBuildInProgress() throws SQLException {
    // given
    when(resultSet.next()).thenReturn(true);
    when(resultSet.getString(1)).thenReturn("INPROGRS");

    // when
    Optional<Boolean> valid = new OracleDialect("testschema").isIndexValid(connection, "Customer", "Customer_1");

    // then
    assertEquals(Optional.of(false), valid);
  }


  /**
   * A partitioned index reports N/A, as its partitions carry the status; it is taken as valid.
   */
  @Test
  public void testIsIndexValidPartitioned() throws SQLException {
    // given
    when(resultSet.next()).thenReturn(true);
    when(resultSet.getString(1)).thenReturn("N/A");

    // when
    Optional<Boolean> valid = new OracleDialect("testschema").isIndexValid(connection, "Customer", "Customer_1");

    // then
    assertEquals(Optional.of(true), valid);
  }


  /**
   * An online build that has not finished shows as INPROGRS: another session is building the index.
   */
  @Test
  public void testIsIndexBuildInProgress() throws SQLException {
    // given
    when(resultSet.next()).thenReturn(true);
    when(resultSet.getString(1)).thenReturn("INPROGRS");

    // when
    Optional<Boolean> inProgress = new OracleDialect("testschema").isIndexBuildInProgress(connection, "Customer", "Customer_1");

    // then
    assertEquals(Optional.of(true), inProgress);
    assertThat(preparedSql(), containsString("ALL_INDEXES"));
    verify(statement).setString(1, "TESTSCHEMA");
    verify(statement).setString(2, "CUSTOMER");
    verify(statement).setString(3, "CUSTOMER_1");
  }


  /**
   * An unusable index is not being built.
   */
  @Test
  public void testIsIndexBuildInProgressUnusable() throws SQLException {
    // given
    when(resultSet.next()).thenReturn(true);
    when(resultSet.getString(1)).thenReturn("UNUSABLE");

    // when
    Optional<Boolean> inProgress = new OracleDialect("testschema").isIndexBuildInProgress(connection, "Customer", "Customer_1");

    // then
    assertEquals(Optional.of(false), inProgress);
  }


  /**
   * A missing index is not being built.
   */
  @Test
  public void testIsIndexBuildInProgressAbsent() throws SQLException {
    // given
    when(resultSet.next()).thenReturn(false);

    // when
    Optional<Boolean> inProgress = new OracleDialect("testschema").isIndexBuildInProgress(connection, "Customer", "Customer_1");

    // then
    assertEquals(Optional.of(false), inProgress);
  }


  /**
   * A missing index is reported absent.
   */
  @Test
  public void testIsIndexValidAbsent() throws SQLException {
    // given
    when(resultSet.next()).thenReturn(false);

    // when
    Optional<Boolean> valid = new OracleDialect("testschema").isIndexValid(connection, "Customer", "Customer_1");

    // then
    assertEquals(Optional.empty(), valid);
  }


  /**
   * Duplicate keys for a unique index cannot be fixed by retrying.
   */
  @Test
  public void testDuplicateKeysNotRetried() {
    // given
    SQLException failure = new SQLException("ORA-01452: cannot CREATE UNIQUE INDEX; duplicate keys found", "72000", 1452);

    // when
    boolean nonRetryable = new OracleDialect("testschema").isNonRetryableIndexBuildFailure(failure);

    // then
    assertTrue(nonRetryable);
  }


  /**
   * A missing column cannot be fixed by retrying.
   */
  @Test
  public void testInvalidColumnNotRetried() {
    // given
    SQLException failure = new SQLException("ORA-00904: \"EMAIL\": invalid identifier", "42000", 904);

    // when
    boolean nonRetryable = new OracleDialect("testschema").isNonRetryableIndexBuildFailure(failure);

    // then
    assertTrue(nonRetryable);
  }


  /**
   * Duplicate keys reported by a parallel build inside ORA-12801 cannot be fixed by retrying either.
   */
  @Test
  public void testDuplicateKeysFromParallelBuildNotRetried() {
    // given
    SQLException failure = new SQLException("ORA-12801: error signaled in parallel query server P000\nORA-01452: cannot CREATE UNIQUE INDEX; duplicate keys found", "72000", 12801);

    // when
    boolean nonRetryable = new OracleDialect("testschema").isNonRetryableIndexBuildFailure(failure);

    // then
    assertTrue(nonRetryable);
  }


  /**
   * A busy resource can be retried.
   */
  @Test
  public void testResourceBusyRetried() {
    // given
    SQLException failure = new SQLException("ORA-00054: resource busy", "61000", 54);

    // when
    boolean nonRetryable = new OracleDialect("testschema").isNonRetryableIndexBuildFailure(failure);

    // then
    assertFalse(nonRetryable);
  }


  /**
   * A name already used by an object means the name is taken.
   */
  @Test
  public void testNameUsedIsAlreadyExists() {
    // given
    SQLException failure = new SQLException("ORA-00955: name is already used by an existing object", "42000", 955);

    // when
    boolean alreadyExists = new OracleDialect("testschema").isIndexAlreadyExistsFailure(failure);

    // then
    assertTrue(alreadyExists);
  }


  /**
   * Duplicate keys are not a name already in use.
   */
  @Test
  public void testDuplicateKeysIsNotAlreadyExists() {
    // given
    SQLException failure = new SQLException("ORA-01452: cannot CREATE UNIQUE INDEX; duplicate keys found", "72000", 1452);

    // when
    boolean alreadyExists = new OracleDialect("testschema").isIndexAlreadyExistsFailure(failure);

    // then
    assertFalse(alreadyExists);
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
