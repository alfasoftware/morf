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
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Optional;

import org.alfasoftware.morf.jdbc.IndexBuildProgress;
import org.alfasoftware.morf.jdbc.IndexBuildProgress.BlockingSession;
import org.alfasoftware.morf.jdbc.RuntimeSqlException;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;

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
   * Only builds in the current database count: object ids are only unique within a database.
   */
  @Test
  public void testIsIndexBuildInProgressInCurrentDatabase() throws SQLException {
    // given
    when(resultSet.next()).thenReturn(false);

    // when
    new PostgreSQLDialect("testschema").isIndexBuildInProgress(connection, "Customer", "Customer_1");

    // then
    assertThat(preparedSql(), containsString("p.datid = (SELECT oid FROM pg_database WHERE datname = current_database())"));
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
   * The progress of a running build gives its phase, session, blocks, how long it has run and whether the current user
   * may cancel it; the query matches the index, its table and the configured schema in the current database.
   */
  @Test
  public void testIndexBuildProgress() throws SQLException {
    // given
    PreparedStatement blockersStatement = givenNoBlockingSessions();
    when(resultSet.next()).thenReturn(true);
    when(resultSet.getInt(1)).thenReturn(1234);
    when(resultSet.getString(2)).thenReturn("building index: scanning table");
    when(resultSet.getLong(3)).thenReturn(500L);
    when(resultSet.getLong(4)).thenReturn(2000L);
    when(resultSet.getDouble(5)).thenReturn(150.4);
    when(resultSet.getBoolean(6)).thenReturn(true);

    // when
    Optional<IndexBuildProgress> progress = new PostgreSQLDialect("testschema").indexBuildProgress(connection, "Customer", "Customer_1");

    // then
    assertEquals("building index: scanning table", progress.get().getPhase());
    assertEquals(Optional.of("1234"), progress.get().getSessionId());
    assertEquals(Optional.of(Duration.ofSeconds(150)), progress.get().getElapsed());
    assertEquals(500L, progress.get().getBlocksDone());
    assertEquals(2000L, progress.get().getBlocksTotal());
    assertTrue(progress.get().isCancellable());
    assertFalse(progress.get().isWaiting());
    verify(blockersStatement).setInt(1, 1234);
    String sql = preparedSql("pg_stat_progress_create_index");
    assertThat(sql, allOf(containsString("pg_stat_activity"), containsString("pg_has_role(a.usesysid, 'USAGE')"),
      containsString("pg_has_role('pg_signal_backend', 'USAGE')"), containsString("NOT r.rolsuper OR"),
      containsString("p.datid = (SELECT oid FROM pg_database WHERE datname = current_database())")));
    verify(statement).setString(1, "Customer_1");
    verify(statement).setString(2, "Customer");
    verify(statement).setString(3, "testschema");
  }


  /**
   * A build waiting for other sessions names them, with their state, transaction age and application.
   */
  @Test
  public void testIndexBuildProgressWaiting() throws SQLException {
    // given
    PreparedStatement blockersStatement = mock(PreparedStatement.class);
    ResultSet blockers = mock(ResultSet.class);
    when(connection.prepareStatement(contains("pg_blocking_pids"))).thenReturn(blockersStatement);
    when(blockersStatement.executeQuery()).thenReturn(blockers);
    when(blockers.next()).thenReturn(true, false);
    when(blockers.getInt(1)).thenReturn(5678);
    when(blockers.getString(2)).thenReturn("idle in transaction");
    when(blockers.getDouble(3)).thenReturn(7380.0);
    when(blockers.getString(4)).thenReturn("psql");
    when(resultSet.next()).thenReturn(true);
    when(resultSet.getInt(1)).thenReturn(1234);
    when(resultSet.getString(2)).thenReturn("waiting for old snapshots");

    // when
    IndexBuildProgress progress = new PostgreSQLDialect("testschema").indexBuildProgress(connection, "Customer", "Customer_1").get();

    // then
    assertTrue(progress.isWaiting());
    List<BlockingSession> sessions = progress.getBlockingSessions();
    assertEquals(1, sessions.size());
    assertEquals("5678", sessions.get(0).getSessionId());
    assertEquals(Optional.of("idle in transaction"), sessions.get(0).getState());
    assertEquals(Optional.of(Duration.ofSeconds(7380)), sessions.get(0).getTransactionAge());
    assertEquals(Optional.of("psql"), sessions.get(0).getApplicationName());
  }


  /**
   * Values the current user may not see are unknown, not zero.
   */
  @Test
  public void testIndexBuildProgressHiddenValues() throws SQLException {
    // given
    givenNoBlockingSessions();
    when(resultSet.next()).thenReturn(true);
    when(resultSet.getString(2)).thenReturn("building index");
    when(resultSet.wasNull()).thenReturn(true);

    // when
    IndexBuildProgress progress = new PostgreSQLDialect("testschema").indexBuildProgress(connection, "Customer", "Customer_1").get();

    // then
    assertEquals(Optional.empty(), progress.getElapsed());
  }


  /**
   * No build of the index running gives no progress.
   */
  @Test
  public void testIndexBuildProgressNone() throws SQLException {
    // given
    when(resultSet.next()).thenReturn(false);

    // when
    Optional<IndexBuildProgress> progress = new PostgreSQLDialect("testschema").indexBuildProgress(connection, "Customer", "Customer_1");

    // then
    assertEquals(Optional.empty(), progress);
  }


  /**
   * Before PostgreSQL 12 the progress view does not exist, so no progress can be told.
   */
  @Test
  public void testIndexBuildProgressUnknown() throws SQLException {
    // given
    when(statement.executeQuery()).thenThrow(new SQLException("relation \"pg_stat_progress_create_index\" does not exist", "42P01"));

    // when
    Optional<IndexBuildProgress> progress = new PostgreSQLDialect("testschema").indexBuildProgress(connection, "Customer", "Customer_1");

    // then
    assertEquals(Optional.empty(), progress);
  }


  /**
   * Any other error reading the progress is thrown.
   */
  @Test
  public void testIndexBuildProgressError() throws SQLException {
    // given
    when(statement.executeQuery()).thenThrow(new SQLException("connection lost", "08006"));
    PostgreSQLDialect dialect = new PostgreSQLDialect("testschema");

    // when / then
    assertThrows(RuntimeSqlException.class, () -> dialect.indexBuildProgress(connection, "Customer", "Customer_1"));
  }


  /**
   * Cancelling a build cancels the session building the index on the table in the configured schema of the current
   * database, with the names as literals so that the statement can run as part of an upgrade script.
   */
  @Test
  public void testCancelStatements() {
    // when
    Collection<String> statements = new PostgreSQLDialect("testschema").deferredIndexBuildCancelStatements("Customer", "Customer_1");

    // then
    assertEquals(1, statements.size());
    assertThat(statements.iterator().next(), allOf(
      containsString("SELECT pg_cancel_backend(p.pid) FROM pg_stat_progress_create_index p"),
      containsString("p.datid = (SELECT oid FROM pg_database WHERE datname = current_database())"),
      containsString("lower(ic.relname) = lower('Customer_1')"),
      containsString("lower(tc.relname) = lower('Customer')"),
      containsString("lower(n.nspname) = lower('testschema')")));
  }


  /**
   * Without a configured schema, the build of the index in the current schema is cancelled.
   */
  @Test
  public void testCancelStatementsWithoutSchema() {
    // when
    Collection<String> statements = new PostgreSQLDialect(null).deferredIndexBuildCancelStatements("Customer", "Customer_1");

    // then
    assertThat(statements.iterator().next(), containsString("n.nspname = current_schema()"));
  }


  /**
   * The session settings switch off the statement timeout and set the lock timeout, after reading the settings they
   * replace; the statements returned put those back.
   */
  @Test
  public void testSessionSettings() throws SQLException {
    // given
    Statement sessionStatement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(sessionStatement);
    when(sessionStatement.executeQuery(anyString())).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true);
    when(resultSet.getString(1)).thenReturn("5s");
    when(resultSet.getString(2)).thenReturn("0");

    // when
    List<String> restore = new PostgreSQLDialect("testschema").applyDeferredIndexSessionSettings(connection, Duration.ofSeconds(10));

    // then
    InOrder order = inOrder(sessionStatement);
    order.verify(sessionStatement).executeQuery("SELECT current_setting('statement_timeout'), current_setting('lock_timeout'),"
        + " current_setting('transaction_timeout', true)");
    order.verify(sessionStatement).execute("SET statement_timeout = 0");
    order.verify(sessionStatement).execute("SET lock_timeout = 10000");
    verify(sessionStatement, never()).execute("SET transaction_timeout = 0");
    assertEquals(List.of("SET statement_timeout = '5s'", "SET lock_timeout = '0'"), restore);
  }


  /**
   * From PostgreSQL 17, the transaction timeout is switched off too, as it also applies to the transactions of a
   * concurrent build, and put back afterwards.
   */
  @Test
  public void testSessionSettingsWithTransactionTimeout() throws SQLException {
    // given
    Statement sessionStatement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(sessionStatement);
    when(sessionStatement.executeQuery(anyString())).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true);
    when(resultSet.getString(1)).thenReturn("0");
    when(resultSet.getString(2)).thenReturn("0");
    when(resultSet.getString(3)).thenReturn("15min");

    // when
    List<String> restore = new PostgreSQLDialect("testschema").applyDeferredIndexSessionSettings(connection, Duration.ZERO);

    // then
    verify(sessionStatement).execute("SET transaction_timeout = 0");
    assertEquals(List.of("SET statement_timeout = '0'", "SET lock_timeout = '0'", "SET transaction_timeout = '15min'"), restore);
  }


  /**
   * No lock timeout is set as zero, which PostgreSQL takes as no limit.
   */
  @Test
  public void testSessionSettingsWithoutLockTimeout() throws SQLException {
    // given
    Statement sessionStatement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(sessionStatement);
    when(sessionStatement.executeQuery(anyString())).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true);
    when(resultSet.getString(1)).thenReturn("0");
    when(resultSet.getString(2)).thenReturn("1min");

    // when
    new PostgreSQLDialect("testschema").applyDeferredIndexSessionSettings(connection, Duration.ZERO);

    // then
    verify(sessionStatement).execute("SET lock_timeout = 0");
  }


  /**
   * A session whose settings cannot be changed is an error.
   */
  @Test
  public void testSessionSettingsError() throws SQLException {
    // given
    when(connection.createStatement()).thenThrow(new SQLException("connection lost", "08006"));
    PostgreSQLDialect dialect = new PostgreSQLDialect("testschema");

    // when / then
    assertThrows(RuntimeSqlException.class, () -> dialect.applyDeferredIndexSessionSettings(connection, Duration.ZERO));
  }


  /**
   * A change that fails after others succeeded puts those back before the error is thrown, as the caller gets nothing to
   * restore them with: the connection must not go back to its pool with its statement timeout switched off.
   */
  @Test
  public void testSessionSettingsPutBackWhenAChangeFails() throws SQLException {
    // given
    Statement sessionStatement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(sessionStatement);
    when(sessionStatement.executeQuery(anyString())).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true);
    when(resultSet.getString(1)).thenReturn("5s");
    when(resultSet.getString(2)).thenReturn("0");
    when(resultSet.getString(3)).thenReturn("15min");
    when(sessionStatement.execute("SET lock_timeout = 10000")).thenThrow(new SQLException("invalid value for parameter", "22023"));
    PostgreSQLDialect dialect = new PostgreSQLDialect("testschema");

    // when
    assertThrows(RuntimeSqlException.class, () -> dialect.applyDeferredIndexSessionSettings(connection, Duration.ofSeconds(10)));

    // then
    InOrder order = inOrder(sessionStatement);
    order.verify(sessionStatement).execute("SET statement_timeout = 0");
    order.verify(sessionStatement).execute("SET lock_timeout = 10000");
    order.verify(sessionStatement).execute("SET statement_timeout = '5s'");
    verify(sessionStatement, never()).execute("SET lock_timeout = '0'");
    verify(sessionStatement, never()).execute("SET transaction_timeout = 0");
  }


  /**
   * A setting that cannot be put back after a failed change is added to the error, which is the one thrown.
   */
  @Test
  public void testSessionSettingsPutBackFailureAddedToError() throws SQLException {
    // given
    Statement sessionStatement = mock(Statement.class);
    when(connection.createStatement()).thenReturn(sessionStatement);
    when(sessionStatement.executeQuery(anyString())).thenReturn(resultSet);
    when(resultSet.next()).thenReturn(true);
    when(resultSet.getString(1)).thenReturn("5s");
    when(resultSet.getString(2)).thenReturn("0");
    SQLException changeFailure = new SQLException("invalid value for parameter", "22023");
    SQLException putBackFailure = new SQLException("connection lost", "08006");
    when(sessionStatement.execute("SET lock_timeout = 10000")).thenThrow(changeFailure);
    when(sessionStatement.execute("SET statement_timeout = '5s'")).thenThrow(putBackFailure);
    PostgreSQLDialect dialect = new PostgreSQLDialect("testschema");

    // when
    RuntimeSqlException error = assertThrows(RuntimeSqlException.class, () -> dialect.applyDeferredIndexSessionSettings(connection, Duration.ofSeconds(10)));

    // then
    assertEquals(changeFailure, error.getCause());
    assertEquals(List.of(putBackFailure), List.of(changeFailure.getSuppressed()));
  }


  /**
   * A build cancelled by another session, or chosen as a deadlock victim, is reported as cancelled.
   */
  @Test
  public void testCancelledBuild() {
    // given
    PostgreSQLDialect dialect = new PostgreSQLDialect("testschema");

    // when
    boolean cancelled = dialect.isIndexBuildCancelled(new SQLException("canceling statement due to user request", "57014"));

    // then
    assertTrue(cancelled);
    assertTrue(dialect.isIndexBuildCancelled(new SQLException("deadlock detected", "40P01")));
    assertFalse(dialect.isIndexBuildCancelled(new SQLException("could not create unique index", "23505")));
  }


  /**
   * Duplicate keys for a unique index cannot be fixed by retrying.
   */
  @Test
  public void testDuplicateKeysNotRetried() {
    // given
    SQLException failure = new SQLException("could not create unique index", "23505");

    // when
    boolean nonRetryable = new PostgreSQLDialect("testschema").isNonRetryableIndexBuildFailure(failure);

    // then
    assertTrue(nonRetryable);
  }


  /**
   * A missing column cannot be fixed by retrying.
   */
  @Test
  public void testMissingColumnNotRetried() {
    // given
    SQLException failure = new SQLException("column does not exist", "42703");

    // when
    boolean nonRetryable = new PostgreSQLDialect("testschema").isNonRetryableIndexBuildFailure(failure);

    // then
    assertTrue(nonRetryable);
  }


  /**
   * Building as a user that does not own the table cannot be fixed by retrying.
   */
  @Test
  public void testNotTableOwnerNotRetried() {
    // given
    SQLException failure = new SQLException("must be owner of table customer", "42501");

    // when
    boolean nonRetryable = new PostgreSQLDialect("testschema").isNonRetryableIndexBuildFailure(failure);

    // then
    assertTrue(nonRetryable);
  }


  /**
   * A row too large for the index cannot be fixed by retrying.
   */
  @Test
  public void testIndexRowTooLargeNotRetried() {
    // given
    SQLException failure = new SQLException("index row size 3000 exceeds btree version 4 maximum 2704", "54000");

    // when
    boolean nonRetryable = new PostgreSQLDialect("testschema").isNonRetryableIndexBuildFailure(failure);

    // then
    assertTrue(nonRetryable);
  }


  /**
   * A lock timeout can be retried.
   */
  @Test
  public void testLockTimeoutRetried() {
    // given
    SQLException failure = new SQLException("canceling statement due to lock timeout", "55P03");

    // when
    boolean nonRetryable = new PostgreSQLDialect("testschema").isNonRetryableIndexBuildFailure(failure);

    // then
    assertFalse(nonRetryable);
  }


  /**
   * A failure without an SQL state can be retried.
   */
  @Test
  public void testFailureWithoutStateRetried() {
    // given
    SQLException failure = new SQLException("no state");

    // when
    boolean nonRetryable = new PostgreSQLDialect("testschema").isNonRetryableIndexBuildFailure(failure);

    // then
    assertFalse(nonRetryable);
  }


  /**
   * An index name already in use means the name is taken.
   */
  @Test
  public void testNameTakenIsAlreadyExists() {
    // given
    SQLException failure = new SQLException("relation \"customer_1\" already exists", "42P07");

    // when
    boolean alreadyExists = new PostgreSQLDialect("testschema").isIndexAlreadyExistsFailure(failure);

    // then
    assertTrue(alreadyExists);
  }


  /**
   * Duplicate keys are not a name already in use.
   */
  @Test
  public void testDuplicateKeysIsNotAlreadyExists() {
    // given
    SQLException failure = new SQLException("could not create unique index", "23505");

    // when
    boolean alreadyExists = new PostgreSQLDialect("testschema").isIndexAlreadyExistsFailure(failure);

    // then
    assertFalse(alreadyExists);
  }


  /**
   * The blockers query returns no rows.
   *
   * @return the statement of the blockers query.
   */
  private PreparedStatement givenNoBlockingSessions() throws SQLException {
    PreparedStatement blockersStatement = mock(PreparedStatement.class);
    when(connection.prepareStatement(contains("pg_blocking_pids"))).thenReturn(blockersStatement);
    when(blockersStatement.executeQuery()).thenReturn(mock(ResultSet.class));
    return blockersStatement;
  }


  /**
   * @param marker text only the wanted SQL contains.
   * @return the SQL the dialect prepared that contains the marker.
   */
  private String preparedSql(String marker) throws SQLException {
    ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
    verify(connection, atLeastOnce()).prepareStatement(sql.capture());
    return sql.getAllValues().stream().filter(value -> value.contains(marker)).findFirst().orElseThrow();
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
