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

package org.alfasoftware.morf.upgrade.deferredindexes;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Optional;

import javax.sql.DataSource;

import org.alfasoftware.morf.jdbc.RuntimeSqlException;
import org.alfasoftware.morf.jdbc.SqlDialect;
import org.alfasoftware.morf.metadata.Index;
import org.alfasoftware.morf.metadata.Table;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;

/**
 * Tests for {@link DeferredIndexBuilder}.
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
public class TestDeferredIndexBuilder {

  private final DataSource dataSource = mock(DataSource.class);
  private final Connection connection = mock(Connection.class);
  private final Statement statement = mock(Statement.class);
  private final SqlDialect dialect = mock(SqlDialect.class);
  private final DeferredIndexesDAO dao = mock(DeferredIndexesDAO.class);
  private final DeferredIndexBuilder builder = new DeferredIndexBuilder(dataSource, dialect, dao, 3);


  /**
   * Connections come from the data source; the dialect builds with CREATE and drops with DROP.
   */
  @Before
  public void setUp() throws SQLException {
    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.createStatement()).thenReturn(statement);
    when(dialect.deferredIndexDeploymentStatements(any(Table.class), any(Index.class))).thenReturn(List.of("CREATE"));
    when(dialect.deferredIndexDropStatements(any(Table.class), any(Index.class))).thenReturn(List.of("DROP"));
  }


  /**
   * An index that is no longer outstanding needs nothing, not even a connection.
   */
  @Test
  public void testRowGone() {
    // given
    when(dao.find("Customer", "Customer_1")).thenReturn(Optional.empty());

    // when
    DeferredIndexBuildOutcome outcome = builder.build("Customer", "Customer_1");

    // then
    assertEquals(DeferredIndexBuildOutcome.NOT_PENDING, outcome);
    verifyNoInteractions(dataSource);
  }


  /**
   * A parked index is not built until it is un-parked.
   */
  @Test
  public void testRowParked() {
    // given
    givenRow(DeferredIndexStatus.PARKED, 3);

    // when
    DeferredIndexBuildOutcome outcome = builder.build("Customer", "Customer_1");

    // then
    assertEquals(DeferredIndexBuildOutcome.NOT_PENDING, outcome);
    verifyNoInteractions(dataSource);
  }


  /**
   * An index already in the database (built by a run that did not get to delete its row, or by hand) is not built
   * again: its row is deleted.
   */
  @Test
  public void testAlreadyValid() throws SQLException {
    // given
    givenRow(DeferredIndexStatus.PENDING, 0);
    when(dialect.isIndexValid(connection, "Customer", "Customer_1")).thenReturn(Optional.of(true));

    // when
    DeferredIndexBuildOutcome outcome = builder.build("Customer", "Customer_1");

    // then
    assertEquals(DeferredIndexBuildOutcome.ALREADY_BUILT, outcome);
    verify(statement, never()).execute(anyString());
    verify(dao).delete("Customer", "Customer_1");
  }


  /**
   * An absent index is built, then its row is deleted.
   */
  @Test
  public void testAbsentBuilt() throws SQLException {
    // given
    givenRow(DeferredIndexStatus.PENDING, 0);
    when(dialect.isIndexValid(connection, "Customer", "Customer_1")).thenReturn(Optional.empty());

    // when
    DeferredIndexBuildOutcome outcome = builder.build("Customer", "Customer_1");

    // then
    assertEquals(DeferredIndexBuildOutcome.BUILT, outcome);
    InOrder order = inOrder(statement, dao);
    order.verify(statement).execute("CREATE");
    order.verify(dao).delete("Customer", "Customer_1");
    verify(statement, never()).execute("DROP");
    verify(connection).close();
  }


  /**
   * The index the dialect builds has the name, uniqueness and columns of the row, on the row's table.
   */
  @Test
  public void testBuildsIndexOfRow() {
    // given
    when(dao.find("Customer", "Customer_1")).thenReturn(Optional.of(
      new DeferredIndex(1L, "Customer", "Customer_1", true, List.of("surname", "postcode"), DeferredIndexStatus.PENDING, 0, 0L, null, null)));
    when(dialect.isIndexValid(connection, "Customer", "Customer_1")).thenReturn(Optional.empty());

    // when
    builder.build("Customer", "Customer_1");

    // then
    ArgumentCaptor<Table> table = ArgumentCaptor.forClass(Table.class);
    ArgumentCaptor<Index> index = ArgumentCaptor.forClass(Index.class);
    verify(dialect).deferredIndexDeploymentStatements(table.capture(), index.capture());
    assertEquals("Customer", table.getValue().getName());
    assertEquals("Customer_1", index.getValue().getName());
    assertEquals(true, index.getValue().isUnique());
    assertEquals(List.of("surname", "postcode"), index.getValue().columnNames());
  }


  /**
   * An invalid index another session is building is left alone, and no attempt is counted.
   */
  @Test
  public void testInvalidWhileAnotherBuildRuns() throws SQLException {
    // given
    givenRow(DeferredIndexStatus.PENDING, 0);
    when(dialect.isIndexValid(connection, "Customer", "Customer_1")).thenReturn(Optional.of(false));
    when(dialect.isIndexBuildInProgress(connection, "Customer", "Customer_1")).thenReturn(Optional.of(true));

    // when
    DeferredIndexBuildOutcome outcome = builder.build("Customer", "Customer_1");

    // then
    assertEquals(DeferredIndexBuildOutcome.BUSY, outcome);
    verify(statement, never()).execute(anyString());
    verify(dao, never()).recordFailure(anyString(), anyString(), any(DeferredIndexStatus.class), anyString());
    verify(dao, never()).delete(anyString(), anyString());
  }


  /**
   * An invalid index left by a failed build is dropped and built again.
   */
  @Test
  public void testInvalidRebuilt() throws SQLException {
    // given
    givenRow(DeferredIndexStatus.PENDING, 1);
    when(dialect.isIndexValid(connection, "Customer", "Customer_1")).thenReturn(Optional.of(false));
    when(dialect.isIndexBuildInProgress(connection, "Customer", "Customer_1")).thenReturn(Optional.of(false));

    // when
    DeferredIndexBuildOutcome outcome = builder.build("Customer", "Customer_1");

    // then
    assertEquals(DeferredIndexBuildOutcome.BUILT, outcome);
    InOrder order = inOrder(statement, dao);
    order.verify(statement).execute("DROP");
    order.verify(statement).execute("CREATE");
    order.verify(dao).delete("Customer", "Customer_1");
  }


  /**
   * A build that finds the index name taken lost a race with another build: it is busy, not failed.
   */
  @Test
  public void testAlreadyExistsIsBusy() throws SQLException {
    // given
    givenRow(DeferredIndexStatus.PENDING, 0);
    when(dialect.isIndexValid(connection, "Customer", "Customer_1")).thenReturn(Optional.empty(), Optional.of(false));
    SQLException failure = new SQLException("already exists", "42P07");
    when(statement.execute("CREATE")).thenThrow(failure);
    when(dialect.isIndexAlreadyExistsFailure(failure)).thenReturn(true);

    // when
    DeferredIndexBuildOutcome outcome = builder.build("Customer", "Customer_1");

    // then
    assertEquals(DeferredIndexBuildOutcome.BUSY, outcome);
    verify(dao, never()).recordFailure(anyString(), anyString(), any(DeferredIndexStatus.class), anyString());
    verify(statement, never()).execute("DROP");
  }


  /**
   * A name taken by something other than an index on the table, such as an index on another table, is not another
   * build: it is a failure, retried until the index is parked, so that it does not report BUSY on every run.
   */
  @Test
  public void testNameTakenElsewhereIsFailure() throws SQLException {
    // given
    givenRow(DeferredIndexStatus.PENDING, 0);
    when(dialect.isIndexValid(connection, "Customer", "Customer_1")).thenReturn(Optional.empty());
    SQLException failure = new SQLException("relation \"customer_1\" already exists", "42P07");
    when(statement.execute("CREATE")).thenThrow(failure);
    when(dialect.isIndexAlreadyExistsFailure(failure)).thenReturn(true);

    // when
    DeferredIndexBuildOutcome outcome = builder.build("Customer", "Customer_1");

    // then
    assertEquals(DeferredIndexBuildOutcome.FAILED, outcome);
    verify(dao).recordFailure("Customer", "Customer_1", DeferredIndexStatus.PENDING, "relation \"customer_1\" already exists");
    verify(statement, never()).execute("DROP");
  }


  /**
   * A name taken while the database cannot be read afterwards is still treated as another build, as nothing shows
   * otherwise.
   */
  @Test
  public void testAlreadyExistsUncheckableIsBusy() throws SQLException {
    // given
    givenRow(DeferredIndexStatus.PENDING, 0);
    when(dialect.isIndexValid(connection, "Customer", "Customer_1"))
      .thenReturn(Optional.empty())
      .thenThrow(new RuntimeSqlException(new SQLException("connection lost", "08006")));
    SQLException failure = new SQLException("already exists", "42P07");
    when(statement.execute("CREATE")).thenThrow(failure);
    when(dialect.isIndexAlreadyExistsFailure(failure)).thenReturn(true);

    // when
    DeferredIndexBuildOutcome outcome = builder.build("Customer", "Customer_1");

    // then
    assertEquals(DeferredIndexBuildOutcome.BUSY, outcome);
    verify(dao, never()).recordFailure(anyString(), anyString(), any(DeferredIndexStatus.class), anyString());
  }


  /**
   * A build that reports a failure after the index became valid, for example when a statement after the CREATE fails
   * or the connection is lost as the build finishes, keeps the index: its row is deleted, as for a successful build.
   */
  @Test
  public void testFailureAfterIndexBuiltKeepsIndex() throws SQLException {
    // given
    givenRow(DeferredIndexStatus.PENDING, 0);
    when(dialect.isIndexValid(connection, "Customer", "Customer_1")).thenReturn(Optional.empty(), Optional.of(true));
    when(statement.execute("CREATE")).thenThrow(new SQLException("An I/O error occurred while sending to the backend", "08006"));

    // when
    DeferredIndexBuildOutcome outcome = builder.build("Customer", "Customer_1");

    // then
    assertEquals(DeferredIndexBuildOutcome.BUILT, outcome);
    verify(statement, never()).execute("DROP");
    verify(dao).delete("Customer", "Customer_1");
    verify(dao, never()).recordFailure(anyString(), anyString(), any(DeferredIndexStatus.class), anyString());
  }


  /**
   * A failed build is counted, its leftover is dropped at once, and the index stays pending for a retry.
   */
  @Test
  public void testFailureRetried() throws SQLException {
    // given
    givenRow(DeferredIndexStatus.PENDING, 0);
    when(dialect.isIndexValid(connection, "Customer", "Customer_1")).thenReturn(Optional.empty(), Optional.of(false));
    when(statement.execute("CREATE")).thenThrow(new SQLException("lock timeout", "55P03"));

    // when
    DeferredIndexBuildOutcome outcome = builder.build("Customer", "Customer_1");

    // then
    assertEquals(DeferredIndexBuildOutcome.FAILED, outcome);
    verify(statement).execute("DROP");
    verify(dao).recordFailure("Customer", "Customer_1", DeferredIndexStatus.PENDING, "lock timeout");
    verify(dao, never()).delete(anyString(), anyString());
  }


  /**
   * A failure that leaves nothing behind needs no drop.
   */
  @Test
  public void testFailureWithoutLeftover() throws SQLException {
    // given
    givenRow(DeferredIndexStatus.PENDING, 0);
    when(dialect.isIndexValid(connection, "Customer", "Customer_1")).thenReturn(Optional.empty());
    when(statement.execute("CREATE")).thenThrow(new SQLException("lock timeout", "55P03"));

    // when
    builder.build("Customer", "Customer_1");

    // then
    verify(statement, never()).execute("DROP");
  }


  /**
   * A failure retrying cannot fix parks the index at once.
   */
  @Test
  public void testNonRetryableFailureParks() throws SQLException {
    // given
    givenRow(DeferredIndexStatus.PENDING, 0);
    when(dialect.isIndexValid(connection, "Customer", "Customer_1")).thenReturn(Optional.empty());
    SQLException failure = new SQLException("duplicate keys", "23505");
    when(statement.execute("CREATE")).thenThrow(failure);
    when(dialect.isNonRetryableIndexBuildFailure(failure)).thenReturn(true);

    // when
    DeferredIndexBuildOutcome outcome = builder.build("Customer", "Customer_1");

    // then
    assertEquals(DeferredIndexBuildOutcome.PARKED, outcome);
    verify(dao).recordFailure("Customer", "Customer_1", DeferredIndexStatus.PARKED, "duplicate keys");
  }


  /**
   * The failure that uses up the last attempt parks the index.
   */
  @Test
  public void testLastAttemptParks() throws SQLException {
    // given
    givenRow(DeferredIndexStatus.PENDING, 2);
    when(dialect.isIndexValid(connection, "Customer", "Customer_1")).thenReturn(Optional.empty());
    when(statement.execute("CREATE")).thenThrow(new SQLException("lock timeout", "55P03"));

    // when
    DeferredIndexBuildOutcome outcome = builder.build("Customer", "Customer_1");

    // then
    assertEquals(DeferredIndexBuildOutcome.PARKED, outcome);
    verify(dao).recordFailure("Customer", "Customer_1", DeferredIndexStatus.PARKED, "lock timeout");
  }


  /**
   * The leftover of a failed build is dropped on a connection of its own: the build's connection may be broken, for
   * example when its database session was ended.
   */
  @Test
  public void testLeftoverDroppedOnFreshConnection() throws SQLException {
    // given
    givenRow(DeferredIndexStatus.PENDING, 0);
    Connection fresh = mock(Connection.class);
    Statement freshStatement = mock(Statement.class);
    when(fresh.createStatement()).thenReturn(freshStatement);
    when(dataSource.getConnection()).thenReturn(connection, fresh);
    when(dialect.isIndexValid(connection, "Customer", "Customer_1")).thenReturn(Optional.empty());
    when(dialect.isIndexValid(fresh, "Customer", "Customer_1")).thenReturn(Optional.of(false));
    when(statement.execute("CREATE")).thenThrow(new SQLException("terminating connection due to administrator command", "57P01"));

    // when
    DeferredIndexBuildOutcome outcome = builder.build("Customer", "Customer_1");

    // then
    assertEquals(DeferredIndexBuildOutcome.FAILED, outcome);
    verify(freshStatement).execute("DROP");
    verify(statement, never()).execute("DROP");
    verify(fresh, times(2)).close();
  }


  /**
   * The failure is recorded before the leftover is dropped, so that it is known at once even when the drop has to wait.
   */
  @Test
  public void testFailureRecordedBeforeLeftoverDropped() throws SQLException {
    // given
    givenRow(DeferredIndexStatus.PENDING, 0);
    when(dialect.isIndexValid(connection, "Customer", "Customer_1")).thenReturn(Optional.empty(), Optional.of(false));
    when(statement.execute("CREATE")).thenThrow(new SQLException("terminating connection due to administrator command", "57P01"));

    // when
    builder.build("Customer", "Customer_1");

    // then
    InOrder order = inOrder(dao, statement);
    order.verify(dao).recordFailure("Customer", "Customer_1", DeferredIndexStatus.PENDING, "terminating connection due to administrator command");
    order.verify(statement).execute("DROP");
  }


  /**
   * The leftover is dropped with a short lock timeout, so that the drop gives up rather than wait for long
   * transactions on the table.
   */
  @Test
  public void testLeftoverDroppedWithLockTimeout() throws SQLException {
    // given
    givenRow(DeferredIndexStatus.PENDING, 0);
    when(dialect.isIndexValid(connection, "Customer", "Customer_1")).thenReturn(Optional.empty(), Optional.of(false));
    when(statement.execute("CREATE")).thenThrow(new SQLException("terminating connection due to administrator command", "57P01"));

    // when
    builder.build("Customer", "Customer_1");

    // then
    InOrder order = inOrder(dialect, statement);
    order.verify(dialect).applyDeferredIndexSessionSettings(connection, Duration.ofSeconds(10));
    order.verify(statement).execute("DROP");
  }


  /**
   * A drop that gives up keeps the leftover: the failure stays recorded, the run goes on, and the next build of the
   * index drops the leftover first.
   */
  @Test
  public void testLeftoverKeptWhenDropGivesUp() throws SQLException {
    // given
    givenRow(DeferredIndexStatus.PENDING, 0);
    when(dialect.isIndexValid(connection, "Customer", "Customer_1")).thenReturn(Optional.empty(), Optional.of(false));
    when(statement.execute("CREATE")).thenThrow(new SQLException("terminating connection due to administrator command", "57P01"));
    when(statement.execute("DROP")).thenThrow(new SQLException("canceling statement due to lock timeout", "55P03"));

    // when
    DeferredIndexBuildOutcome outcome = builder.build("Customer", "Customer_1");

    // then
    assertEquals(DeferredIndexBuildOutcome.FAILED, outcome);
    verify(dao).recordFailure("Customer", "Customer_1", DeferredIndexStatus.PENDING, "terminating connection due to administrator command");
  }


  /**
   * The leftover of a build cancelled by another session is kept for the next build: the session that cancelled it, such
   * as an upgrade, may be about to drop, rename or rebuild the index, and would fail if the index were gone.
   */
  @Test
  public void testLeftoverOfCancelledBuildKept() throws SQLException {
    // given
    givenRow(DeferredIndexStatus.PENDING, 0);
    when(dialect.isIndexValid(connection, "Customer", "Customer_1")).thenReturn(Optional.empty(), Optional.of(false));
    SQLException cancelled = new SQLException("canceling statement due to user request", "57014");
    when(statement.execute("CREATE")).thenThrow(cancelled);
    when(dialect.isIndexBuildCancelled(cancelled)).thenReturn(true);

    // when
    DeferredIndexBuildOutcome outcome = builder.build("Customer", "Customer_1");

    // then
    assertEquals(DeferredIndexBuildOutcome.FAILED, outcome);
    verify(dao).recordFailure("Customer", "Customer_1", DeferredIndexStatus.PENDING, "canceling statement due to user request");
    verify(statement, never()).execute("DROP");
  }


  /**
   * When what the failed build left behind cannot be read, it is left to the next build; the failure is still recorded.
   */
  @Test
  public void testFailureRecordedWhenLeftoverUnreadable() throws SQLException {
    // given
    givenRow(DeferredIndexStatus.PENDING, 0);
    when(dialect.isIndexValid(connection, "Customer", "Customer_1"))
      .thenReturn(Optional.empty())
      .thenThrow(new RuntimeSqlException(new SQLException("catalogue unreadable")));
    when(statement.execute("CREATE")).thenThrow(new SQLException("terminating connection due to administrator command", "57P01"));

    // when
    DeferredIndexBuildOutcome outcome = builder.build("Customer", "Customer_1");

    // then
    assertEquals(DeferredIndexBuildOutcome.FAILED, outcome);
    verify(dao).recordFailure("Customer", "Customer_1", DeferredIndexStatus.PENDING, "terminating connection due to administrator command");
    verify(statement, never()).execute("DROP");
  }


  /**
   * A leftover that its own build session is still building (a session orphaned by a lost connection) is not dropped,
   * as the drop would wait for it, and the failure is not counted: the index is busy, so even on its last attempt it is
   * not parked while the build may still succeed.
   */
  @Test
  public void testLeftoverStillBuildingIsBusy() throws SQLException {
    // given
    givenRow(DeferredIndexStatus.PENDING, 2);
    when(dialect.isIndexValid(connection, "Customer", "Customer_1")).thenReturn(Optional.empty(), Optional.of(false));
    when(dialect.isIndexBuildInProgress(connection, "Customer", "Customer_1")).thenReturn(Optional.of(true));
    when(statement.execute("CREATE")).thenThrow(new SQLException("An I/O error occurred while sending to the backend", "08006"));

    // when
    DeferredIndexBuildOutcome outcome = builder.build("Customer", "Customer_1");

    // then
    assertEquals(DeferredIndexBuildOutcome.BUSY, outcome);
    verify(statement, never()).execute("DROP");
    verify(dao, never()).recordFailure(anyString(), anyString(), any(DeferredIndexStatus.class), anyString());
    verify(dao, never()).delete(anyString(), anyString());
  }


  /**
   * A failure that would park the index, reported while another session is building it (two builds creating the same
   * index at once can fail with a duplicate key in the catalogue), leaves the index busy rather than parked.
   */
  @Test
  public void testNonRetryableFailureWhileAnotherSessionBuildsIsBusy() throws SQLException {
    // given
    givenRow(DeferredIndexStatus.PENDING, 0);
    when(dialect.isIndexValid(connection, "Customer", "Customer_1")).thenReturn(Optional.empty(), Optional.of(false));
    when(dialect.isIndexBuildInProgress(connection, "Customer", "Customer_1")).thenReturn(Optional.of(true));
    SQLException duplicate = new SQLException("duplicate key value violates unique constraint \"pg_class_relname_nsp_index\"", "23505");
    when(statement.execute("CREATE")).thenThrow(duplicate);
    when(dialect.isNonRetryableIndexBuildFailure(duplicate)).thenReturn(true);

    // when
    DeferredIndexBuildOutcome outcome = builder.build("Customer", "Customer_1");

    // then
    assertEquals(DeferredIndexBuildOutcome.BUSY, outcome);
    verify(dao, never()).recordFailure(anyString(), anyString(), any(DeferredIndexStatus.class), anyString());
  }


  /**
   * A build connection broken by the failure cannot have its autocommit restored or be closed cleanly; that does not
   * hide the outcome, so the other indexes of the run are still built.
   */
  @Test
  public void testBrokenConnectionKeepsOutcome() throws SQLException {
    // given
    givenRow(DeferredIndexStatus.PENDING, 0);
    when(dialect.deferredIndexBuildRequiresAutoCommit()).thenReturn(true);
    when(connection.getAutoCommit()).thenReturn(false);
    when(dialect.isIndexValid(connection, "Customer", "Customer_1")).thenReturn(Optional.empty());
    when(statement.execute("CREATE")).thenThrow(new SQLException("terminating connection due to administrator command", "57P01"));
    doThrow(new SQLException("Connection is closed")).when(connection).setAutoCommit(false);
    doThrow(new SQLException("Connection is closed")).when(connection).close();

    // when
    DeferredIndexBuildOutcome outcome = builder.build("Customer", "Customer_1");

    // then
    assertEquals(DeferredIndexBuildOutcome.FAILED, outcome);
    verify(dao).recordFailure("Customer", "Customer_1", DeferredIndexStatus.PENDING, "terminating connection due to administrator command");
  }


  /**
   * On a dialect whose build cannot run in a transaction, the connection is switched to autocommit and switched back.
   */
  @Test
  public void testAutoCommitSetAndRestored() throws SQLException {
    // given
    givenRow(DeferredIndexStatus.PENDING, 0);
    when(dialect.deferredIndexBuildRequiresAutoCommit()).thenReturn(true);
    when(connection.getAutoCommit()).thenReturn(false);
    when(dialect.isIndexValid(connection, "Customer", "Customer_1")).thenReturn(Optional.empty());

    // when
    builder.build("Customer", "Customer_1");

    // then
    InOrder order = inOrder(connection, statement);
    order.verify(connection).setAutoCommit(true);
    order.verify(statement).execute("CREATE");
    order.verify(connection).setAutoCommit(false);
    order.verify(connection).close();
  }


  /**
   * The build runs with the session settings the dialect gives deferred index work, with no lock timeout, and the
   * previous settings are put back before the connection is returned.
   */
  @Test
  public void testSessionSettingsAppliedAndRestored() throws SQLException {
    // given
    givenRow(DeferredIndexStatus.PENDING, 0);
    when(dialect.deferredIndexBuildRequiresAutoCommit()).thenReturn(true);
    when(connection.getAutoCommit()).thenReturn(false);
    when(dialect.isIndexValid(connection, "Customer", "Customer_1")).thenReturn(Optional.empty());
    when(dialect.applyDeferredIndexSessionSettings(connection, Duration.ZERO)).thenReturn(List.of("RESTORE"));

    // when
    builder.build("Customer", "Customer_1");

    // then
    InOrder order = inOrder(connection, dialect, statement);
    order.verify(connection).setAutoCommit(true);
    order.verify(dialect).applyDeferredIndexSessionSettings(connection, Duration.ZERO);
    order.verify(statement).execute("CREATE");
    order.verify(statement).execute("RESTORE");
    order.verify(connection).setAutoCommit(false);
    order.verify(connection).close();
  }


  /**
   * Settings that cannot be put back, for example on a connection the build broke, do not hide the outcome; the
   * connection is still closed.
   */
  @Test
  public void testSessionRestoreFailureKeepsOutcome() throws SQLException {
    // given
    givenRow(DeferredIndexStatus.PENDING, 0);
    when(dialect.isIndexValid(connection, "Customer", "Customer_1")).thenReturn(Optional.empty());
    when(dialect.applyDeferredIndexSessionSettings(connection, Duration.ZERO)).thenReturn(List.of("RESTORE"));
    when(statement.execute("RESTORE")).thenThrow(new SQLException("Connection is closed"));

    // when
    DeferredIndexBuildOutcome outcome = builder.build("Customer", "Customer_1");

    // then
    assertEquals(DeferredIndexBuildOutcome.BUILT, outcome);
    verify(connection).close();
  }


  /**
   * A connection the pool closed because the build lost its database session has nothing left to restore: no
   * statement is run on it, and the outcome of the build stands.
   */
  @Test
  public void testConnectionClosedByPoolNotRestored() throws SQLException {
    // given
    givenRow(DeferredIndexStatus.PENDING, 0);
    when(dialect.deferredIndexBuildRequiresAutoCommit()).thenReturn(true);
    when(connection.getAutoCommit()).thenReturn(false);
    when(dialect.isIndexValid(connection, "Customer", "Customer_1")).thenReturn(Optional.empty());
    when(dialect.applyDeferredIndexSessionSettings(connection, Duration.ZERO)).thenReturn(List.of("RESTORE"));
    when(connection.isClosed()).thenReturn(true);

    // when
    DeferredIndexBuildOutcome outcome = builder.build("Customer", "Customer_1");

    // then
    assertEquals(DeferredIndexBuildOutcome.BUILT, outcome);
    verify(statement, never()).execute("RESTORE");
    verify(connection, never()).setAutoCommit(false);
    verify(connection).close();
  }


  /**
   * Session settings that cannot be changed are an unexpected error; the connection is closed.
   */
  @Test
  public void testSessionSettingsErrorPropagates() throws SQLException {
    // given
    givenRow(DeferredIndexStatus.PENDING, 0);
    when(dialect.applyDeferredIndexSessionSettings(connection, Duration.ZERO)).thenThrow(new RuntimeSqlException(new SQLException("connection lost")));

    // when / then
    assertThrows(RuntimeSqlException.class, () -> builder.build("Customer", "Customer_1"));
    verify(dao, never()).recordFailure(anyString(), anyString(), any(DeferredIndexStatus.class), anyString());
    verify(connection).close();
  }


  /**
   * Other dialects leave the connection's autocommit alone.
   */
  @Test
  public void testAutoCommitUntouched() throws SQLException {
    // given
    givenRow(DeferredIndexStatus.PENDING, 0);
    when(dialect.isIndexValid(connection, "Customer", "Customer_1")).thenReturn(Optional.empty());

    // when
    builder.build("Customer", "Customer_1");

    // then
    verify(connection, never()).setAutoCommit(any(Boolean.class));
  }


  /**
   * An unexpected error, such as the catalogue not being readable, reaches the caller; the connection is still
   * restored and closed.
   */
  @Test
  public void testUnexpectedErrorPropagates() throws SQLException {
    // given
    givenRow(DeferredIndexStatus.PENDING, 0);
    when(dialect.deferredIndexBuildRequiresAutoCommit()).thenReturn(true);
    when(connection.getAutoCommit()).thenReturn(false);
    when(dialect.isIndexValid(connection, "Customer", "Customer_1")).thenThrow(new RuntimeSqlException(new SQLException("catalogue unreadable")));

    // when / then
    assertThrows(RuntimeSqlException.class, () -> builder.build("Customer", "Customer_1"));
    verify(connection).setAutoCommit(false);
    verify(connection).close();
    verify(dao, never()).recordFailure(anyString(), anyString(), any(DeferredIndexStatus.class), anyString());
  }


  /**
   * A connection that cannot be opened reaches the caller.
   */
  @Test
  public void testNoConnection() throws SQLException {
    // given
    givenRow(DeferredIndexStatus.PENDING, 0);
    when(dataSource.getConnection()).thenThrow(new SQLException("database down"));

    // when / then
    assertThrows(RuntimeSqlException.class, () -> builder.build("Customer", "Customer_1"));
    verify(dao, never()).recordFailure(anyString(), anyString(), any(DeferredIndexStatus.class), eq("database down"));
  }


  /**
   * Gives the DAO a row for Customer_1 on Customer.
   */
  private void givenRow(DeferredIndexStatus status, int attempts) {
    when(dao.find("Customer", "Customer_1")).thenReturn(Optional.of(
      new DeferredIndex(1L, "Customer", "Customer_1", false, List.of("surname"), status, attempts, 0L, null, null)));
  }
}
