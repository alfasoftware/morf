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

package org.alfasoftware.morf.jdbc;

import static org.alfasoftware.morf.sql.SqlUtils.field;
import static org.alfasoftware.morf.sql.SqlUtils.select;
import static org.alfasoftware.morf.sql.SqlUtils.tableRef;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyIterable;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.alfasoftware.morf.jdbc.ResultSetComparer.CompareCallback;
import org.alfasoftware.morf.metadata.DataSetUtils;
import org.alfasoftware.morf.metadata.StatementParameters;
import org.alfasoftware.morf.sql.SelectStatement;
import org.alfasoftware.morf.stringcomparator.DatabaseEquivalentStringComparator;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.Timeout;
import org.mockito.InOrder;
import org.mockito.stubbing.Answer;

import com.google.common.base.Predicate;
import com.google.inject.Provider;

/**
 * Tests how {@link ResultSetComparer} runs its left and right queries, with and without an {@link Executor}.
 *
 * @author Copyright (c) Alfa Financial Software 2026
 */
public class TestResultSetComparerParallelQueries {

  private static final String LEFT_SQL = "SELECT a FROM LeftTable";
  private static final String RIGHT_SQL = "SELECT a FROM RightTable";
  private static final int[] KEY_COLUMNS = {1};

  /** These tests would otherwise hang if the queries deadlocked. */
  @Rule public Timeout timeout = Timeout.seconds(60);

  private final SelectStatement left = select(field("a")).from(tableRef("LeftTable"));
  private final SelectStatement right = select(field("a")).from(tableRef("RightTable"));

  private final Connection leftConnection = mock(Connection.class);
  private final Connection rightConnection = mock(Connection.class);
  private final Statement leftStatement = mock(Statement.class);
  private final Statement rightStatement = mock(Statement.class);
  private final PreparedStatement leftPrepared = mock(PreparedStatement.class);
  private final PreparedStatement rightPrepared = mock(PreparedStatement.class);
  private final ResultSet leftResultSet = mock(ResultSet.class);
  private final ResultSet rightResultSet = mock(ResultSet.class);
  private final CompareCallback callback = mock(CompareCallback.class);

  private final SQLException originalFailure = new SQLException("Original failure");
  private final SQLException cancellationFailure = new SQLException("Query was cancelled");

  private final ExecutorService executorService = Executors.newSingleThreadExecutor();


  @Before
  public void setUp() throws SQLException {
    when(leftConnection.createStatement()).thenReturn(leftStatement);
    when(rightConnection.createStatement()).thenReturn(rightStatement);
    when(leftStatement.executeQuery(LEFT_SQL)).thenReturn(leftResultSet);
    when(rightStatement.executeQuery(RIGHT_SQL)).thenReturn(rightResultSet);

    when(leftConnection.prepareStatement(anyString(), anyInt(), anyInt())).thenReturn(leftPrepared);
    when(rightConnection.prepareStatement(anyString(), anyInt(), anyInt())).thenReturn(rightPrepared);
    when(leftPrepared.executeQuery()).thenReturn(leftResultSet);
    when(rightPrepared.executeQuery()).thenReturn(rightResultSet);

    ResultSetMetaData noColumns = mock(ResultSetMetaData.class);
    when(leftResultSet.getMetaData()).thenReturn(noColumns);
    when(rightResultSet.getMetaData()).thenReturn(noColumns);
  }


  @After
  public void tearDown() {
    executorService.shutdownNow();
  }


  /**
   * Without an executor, the left query runs and then the right.
   */
  @Test
  public void testNoExecutor() throws SQLException {
    ResultSetComparer comparer = new ResultSetComparer(connectionResources(LEFT_SQL), connectionResources(RIGHT_SQL), stringComparator());
    assertEquals(0, comparer.compare(KEY_COLUMNS, left, right, leftConnection, rightConnection, callback));

    InOrder inOrder = inOrder(leftStatement, rightStatement);
    inOrder.verify(leftStatement).executeQuery(LEFT_SQL);
    inOrder.verify(rightStatement).executeQuery(RIGHT_SQL);
  }


  /**
   * Without an executor, each side's parameters are set just before its query runs.
   */
  @Test
  public void testNoExecutorWithParameters() throws SQLException {
    ConnectionResources leftResources = connectionResources(LEFT_SQL);
    ConnectionResources rightResources = connectionResources(RIGHT_SQL);
    StatementParameters leftParameters = DataSetUtils.statementParameters();
    StatementParameters rightParameters = DataSetUtils.statementParameters();

    ResultSetComparer comparer = new ResultSetComparer(leftResources, rightResources, stringComparator());
    assertEquals(0, comparer.compare(KEY_COLUMNS, left, right, leftConnection, rightConnection, callback, leftParameters, rightParameters));

    SqlDialect leftDialect = leftResources.sqlDialect();
    SqlDialect rightDialect = rightResources.sqlDialect();
    InOrder inOrder = inOrder(leftDialect, leftPrepared, rightDialect, rightPrepared);
    inOrder.verify(leftDialect).prepareStatementParameters(any(), anyIterable(), same(leftParameters));
    inOrder.verify(leftPrepared).executeQuery();
    inOrder.verify(rightDialect).prepareStatementParameters(any(), anyIterable(), same(rightParameters));
    inOrder.verify(rightPrepared).executeQuery();
  }


  /**
   * With a free executor thread, both queries are running at the same time.
   */
  @Test
  public void testQueriesOverlap() throws SQLException {
    CyclicBarrier bothRunning = new CyclicBarrier(2);
    AtomicReference<Thread> leftThread = new AtomicReference<>();
    when(leftStatement.executeQuery(LEFT_SQL)).thenAnswer(i -> {
      leftThread.set(Thread.currentThread());
      bothRunning.await(30, TimeUnit.SECONDS);
      return leftResultSet;
    });
    when(rightStatement.executeQuery(RIGHT_SQL)).thenAnswer(i -> {
      bothRunning.await(30, TimeUnit.SECONDS);
      return rightResultSet;
    });

    assertEquals(0, compare(executorService));

    assertNotSame(Thread.currentThread(), leftThread.get());
    verify(leftStatement, never()).cancel();
    verify(rightStatement, never()).cancel();
    verify(leftResultSet).close();
    verify(rightResultSet).close();
    verify(leftStatement).close();
    verify(rightStatement).close();
  }


  /**
   * Only the left query itself runs on the executor's thread. Parameters for both sides are set on the calling thread.
   */
  @Test
  public void testParametersAreSetOnTheCallingThread() throws SQLException {
    CountDownLatch leftRunning = new CountDownLatch(1);
    when(leftPrepared.executeQuery()).thenAnswer(i -> {
      leftRunning.countDown();
      return leftResultSet;
    });
    when(rightPrepared.executeQuery()).thenAnswer(i -> {
      await(leftRunning);
      return rightResultSet;
    });

    ConnectionResources leftResources = connectionResources(LEFT_SQL);
    ConnectionResources rightResources = connectionResources(RIGHT_SQL);
    StatementParameters leftParameters = DataSetUtils.statementParameters();
    StatementParameters rightParameters = DataSetUtils.statementParameters();
    AtomicReference<Thread> leftThread = recordParameterThread(leftResources.sqlDialect(), leftParameters);
    AtomicReference<Thread> rightThread = recordParameterThread(rightResources.sqlDialect(), rightParameters);

    assertEquals(0, comparer(leftResources, rightResources, executorService).compare(
      KEY_COLUMNS, left, right, leftConnection, rightConnection, callback, leftParameters, rightParameters));

    assertSame(Thread.currentThread(), leftThread.get());
    assertSame(Thread.currentThread(), rightThread.get());
  }


  /**
   * An executor which never runs the left query must not cause a deadlock.
   */
  @Test
  public void testExecutorNeverRunsTheQuery() throws SQLException {
    List<Runnable> queued = new ArrayList<>();

    assertEquals(0, compare(queued::add));
    verify(leftStatement).executeQuery(LEFT_SQL);

    // If the executor gets round to it later, the query must not run a second time
    queued.forEach(Runnable::run);
    verify(leftStatement).executeQuery(LEFT_SQL);
  }


  /**
   * An executor with no capacity is treated the same as one which never runs the query.
   */
  @Test
  public void testExecutorRejectsTheQuery() throws SQLException {
    assertEquals(0, compare(task -> { throw new RejectedExecutionException(); }));

    verify(leftStatement).executeQuery(LEFT_SQL);
    verify(rightStatement).executeQuery(RIGHT_SQL);
  }


  /**
   * The owner of an executor may cancel any queued {@link Future} when shutting it down. The left query must still run.
   */
  @Test
  public void testExecutorCancelsQueuedFutures() throws SQLException {
    assertEquals(0, compare(task -> {
      if (task instanceof Future) {
        ((Future<?>) task).cancel(true);
      }
    }));

    verify(leftStatement).executeQuery(LEFT_SQL);
    verify(rightStatement).executeQuery(RIGHT_SQL);
  }


  /**
   * One connection must not be used by two threads at once, so the executor is ignored.
   */
  @Test
  public void testSameConnectionOnBothSides() throws SQLException {
    when(leftConnection.createStatement()).thenReturn(leftStatement, rightStatement);
    Executor executor = mock(Executor.class);

    assertEquals(0, comparer(executor).compare(KEY_COLUMNS, left, right, leftConnection, leftConnection, callback));

    verifyNoInteractions(executor);
    InOrder inOrder = inOrder(leftStatement, rightStatement);
    inOrder.verify(leftStatement).executeQuery(LEFT_SQL);
    inOrder.verify(rightStatement).executeQuery(RIGHT_SQL);
  }


  /**
   * As {@link #testSameConnectionOnBothSides()}, but for statements with parameters.
   */
  @Test
  public void testSameConnectionOnBothSidesWithParameters() throws SQLException {
    when(leftConnection.prepareStatement(anyString(), anyInt(), anyInt())).thenReturn(leftPrepared, rightPrepared);
    Executor executor = mock(Executor.class);

    assertEquals(0, compareWithParameters(executor, leftConnection));

    verifyNoInteractions(executor);
    InOrder inOrder = inOrder(leftPrepared, rightPrepared);
    inOrder.verify(leftPrepared).executeQuery();
    inOrder.verify(rightPrepared).executeQuery();
  }


  /**
   * A {@link ResultSetComparer.Factory} written before the executor was added must still work, by running the queries in sequence.
   */
  @Test
  public void testFactoryWhichDoesNotSupportAnExecutor() {
    ResultSetComparer.Factory factory = mock(ResultSetComparer.Factory.class);
    ConnectionResources leftResources = mock(ConnectionResources.class);
    ConnectionResources rightResources = mock(ConnectionResources.class);
    Predicate<Void> terminatePredicate = v -> false;
    ResultSetComparer sequentialComparer = mock(ResultSetComparer.class);
    when(factory.create(leftResources, rightResources, terminatePredicate)).thenReturn(sequentialComparer);
    when(factory.create(any(), any(), any(), any())).thenCallRealMethod();

    assertSame(sequentialComparer, factory.create(leftResources, rightResources, terminatePredicate, executorService));
  }


  /**
   * If the left query fails before the right has started, the right is never run.
   */
  @Test
  public void testLeftFailsBeforeRightHasStarted() throws SQLException {
    when(leftStatement.executeQuery(LEFT_SQL)).thenThrow(originalFailure);

    RuntimeSqlException thrown = assertThrows(RuntimeSqlException.class, () -> compare(Runnable::run));

    assertSame(originalFailure, thrown.getCause());
    verify(rightStatement, never()).executeQuery(anyString());
    verify(rightStatement, never()).cancel();
  }


  /**
   * If the right query fails before the left has started, the left is never run.
   */
  @Test
  public void testRightFailsBeforeLeftHasStarted() throws SQLException {
    List<Runnable> queued = new ArrayList<>();
    when(rightStatement.executeQuery(RIGHT_SQL)).thenThrow(originalFailure);

    RuntimeSqlException thrown = assertThrows(RuntimeSqlException.class, () -> compare(queued::add));
    queued.forEach(Runnable::run);

    assertSame(originalFailure, thrown.getCause());
    verify(leftStatement, never()).executeQuery(anyString());
    verify(leftStatement, never()).cancel();
  }


  /**
   * If the left query fails while the right is running, the right is cancelled and the left error is thrown.
   */
  @Test
  public void testLeftFailsWhileRightIsRunning() throws SQLException {
    CountDownLatch rightRunning = new CountDownLatch(1);
    CountDownLatch rightCancelled = countDownOnCancel(rightStatement);
    when(leftStatement.executeQuery(LEFT_SQL)).thenAnswer(failOnceRunning(rightRunning));
    when(rightStatement.executeQuery(RIGHT_SQL)).thenAnswer(runUntilCancelled(rightRunning, rightCancelled));

    RuntimeSqlException thrown = assertThrows(RuntimeSqlException.class, () -> compare(executorService));

    assertSame(originalFailure, thrown.getCause());
    verify(rightStatement, atLeastOnce()).cancel();
    verify(leftStatement, never()).cancel();
  }


  /**
   * If the right query fails while the left is running, the left is cancelled and the right error is thrown.
   */
  @Test
  public void testRightFailsWhileLeftIsRunning() throws SQLException {
    CountDownLatch leftRunning = new CountDownLatch(1);
    CountDownLatch leftCancelled = countDownOnCancel(leftStatement);
    when(leftStatement.executeQuery(LEFT_SQL)).thenAnswer(runUntilCancelled(leftRunning, leftCancelled));
    when(rightStatement.executeQuery(RIGHT_SQL)).thenAnswer(failOnceRunning(leftRunning));

    RuntimeSqlException thrown = assertThrows(RuntimeSqlException.class, () -> compare(executorService));

    assertSame(originalFailure, thrown.getCause());
    verify(leftStatement, atLeastOnce()).cancel();
    verify(rightStatement, never()).cancel();
  }


  /**
   * Cancelling also works for statements with parameters, which are run through {@link NamedParameterPreparedStatement}.
   */
  @Test
  public void testLeftFailsWhileRightIsRunningWithParameters() throws SQLException {
    CountDownLatch rightRunning = new CountDownLatch(1);
    CountDownLatch rightCancelled = countDownOnCancel(rightPrepared);
    when(leftPrepared.executeQuery()).thenAnswer(failOnceRunning(rightRunning));
    when(rightPrepared.executeQuery()).thenAnswer(runUntilCancelled(rightRunning, rightCancelled));

    RuntimeSqlException thrown = assertThrows(RuntimeSqlException.class, () -> compareWithParameters(executorService, rightConnection));

    assertSame(originalFailure, thrown.getCause());
    verify(rightPrepared, atLeastOnce()).cancel();
  }


  /**
   * As {@link #testLeftFailsWhileRightIsRunningWithParameters()}, but where the left query is the one cancelled.
   */
  @Test
  public void testRightFailsWhileLeftIsRunningWithParameters() throws SQLException {
    CountDownLatch leftRunning = new CountDownLatch(1);
    CountDownLatch leftCancelled = countDownOnCancel(leftPrepared);
    when(leftPrepared.executeQuery()).thenAnswer(runUntilCancelled(leftRunning, leftCancelled));
    when(rightPrepared.executeQuery()).thenAnswer(failOnceRunning(leftRunning));

    RuntimeSqlException thrown = assertThrows(RuntimeSqlException.class, () -> compareWithParameters(executorService, rightConnection));

    assertSame(originalFailure, thrown.getCause());
    verify(leftPrepared, atLeastOnce()).cancel();
  }


  /**
   * An unchecked exception is thrown as it is, the same as when the queries run on the calling thread.
   */
  @Test
  public void testUncheckedExceptionIsNotWrapped() throws SQLException {
    IllegalStateException failure = new IllegalStateException("Unchecked");
    when(leftStatement.executeQuery(LEFT_SQL)).thenThrow(failure);

    assertSame(failure, assertThrows(IllegalStateException.class, () -> compare(executorService)));
  }


  /**
   * If the calling thread is interrupted while waiting for the left query, the left is cancelled and the interrupt flag is restored.
   */
  @Test
  public void testInterruptedWhileWaitingForLeft() throws SQLException {
    CountDownLatch leftRunning = new CountDownLatch(1);
    CountDownLatch leftCancelled = countDownOnCancel(leftStatement);
    when(leftStatement.executeQuery(LEFT_SQL)).thenAnswer(runUntilCancelled(leftRunning, leftCancelled));
    when(rightStatement.executeQuery(RIGHT_SQL)).thenAnswer(i -> {
      await(leftRunning);
      Thread.currentThread().interrupt();
      return rightResultSet;
    });

    RuntimeSqlException thrown = assertThrows(RuntimeSqlException.class, () -> compare(executorService));

    assertTrue("Interrupt flag should be restored", Thread.interrupted());
    assertTrue(thrown.getCause().getCause() instanceof InterruptedException);
    verify(leftStatement, atLeastOnce()).cancel();
  }


  /**
   * The statements must not be closed while the left query is still using its connection on another thread.
   */
  @Test
  public void testStatementsStayOpenUntilTheLeftQueryStops() throws SQLException {
    CountDownLatch leftRunning = new CountDownLatch(1);
    CountDownLatch leftCancelled = countDownOnCancel(leftStatement);
    CountDownLatch leftClosed = new CountDownLatch(1);
    AtomicReference<Boolean> closedWhileRunning = new AtomicReference<>();
    doAnswer(i -> {
      leftClosed.countDown();
      return null;
    }).when(leftStatement).close();
    when(leftStatement.executeQuery(LEFT_SQL)).thenAnswer(i -> {
      leftRunning.countDown();
      await(leftCancelled);
      closedWhileRunning.set(leftClosed.await(200, TimeUnit.MILLISECONDS));
      throw cancellationFailure;
    });
    when(rightStatement.executeQuery(RIGHT_SQL)).thenAnswer(failOnceRunning(leftRunning));

    assertThrows(RuntimeSqlException.class, () -> compare(executorService));

    assertEquals("Statement was closed while its query was running", false, closedWhileRunning.get());
    verify(leftStatement).close();
  }


  /**
   * A driver can ignore a cancel which arrives just before the query reaches the database, so the cancel must be repeated.
   */
  @Test
  public void testCancelIsRepeatedUntilLeftStops() throws SQLException {
    CountDownLatch leftRunning = new CountDownLatch(1);
    CountDownLatch leftCancelledTwice = countDownOnCancel(leftStatement, 2);
    when(leftStatement.executeQuery(LEFT_SQL)).thenAnswer(runUntilCancelled(leftRunning, leftCancelledTwice));
    when(rightStatement.executeQuery(RIGHT_SQL)).thenAnswer(failOnceRunning(leftRunning));

    RuntimeSqlException thrown = assertThrows(RuntimeSqlException.class, () -> compare(executorService));

    assertSame(originalFailure, thrown.getCause());
    verify(leftStatement, atLeast(2)).cancel();
  }


  /**
   * A cancel which fails once, for example because the driver could not open a connection to send it, is tried again.
   */
  @Test
  public void testCancelIsRepeatedAfterItFails() throws SQLException {
    SQLException cancelFailed = new SQLException("Could not send the cancel");
    CountDownLatch leftRunning = new CountDownLatch(1);
    CountDownLatch leftCancelled = new CountDownLatch(1);
    doThrow(cancelFailed).doAnswer(i -> {
      leftCancelled.countDown();
      return null;
    }).when(leftStatement).cancel();
    when(leftStatement.executeQuery(LEFT_SQL)).thenAnswer(runUntilCancelled(leftRunning, leftCancelled));
    when(rightStatement.executeQuery(RIGHT_SQL)).thenAnswer(failOnceRunning(leftRunning));

    RuntimeSqlException thrown = assertThrows(RuntimeSqlException.class, () -> compare(executorService));

    assertSame(originalFailure, thrown.getCause());
    assertArrayEquals(new Throwable[] {cancelFailed}, originalFailure.getSuppressed());
    verify(leftStatement, atLeast(2)).cancel();
  }


  /**
   * If a driver cannot cancel, the original failure is still the one thrown, even if the driver throws an {@link Error}.
   */
  @Test
  public void testCancelNotSupported() throws SQLException {
    Error cancelNotSupported = new AbstractMethodError();
    CountDownLatch leftRunning = new CountDownLatch(1);
    CountDownLatch cancelAttempted = new CountDownLatch(1);
    doAnswer(i -> {
      cancelAttempted.countDown();
      throw cancelNotSupported;
    }).when(leftStatement).cancel();
    when(leftStatement.executeQuery(LEFT_SQL)).thenAnswer(i -> {
      leftRunning.countDown();
      await(cancelAttempted);
      return leftResultSet;
    });
    when(rightStatement.executeQuery(RIGHT_SQL)).thenAnswer(failOnceRunning(leftRunning));

    RuntimeSqlException thrown = assertThrows(RuntimeSqlException.class, () -> compare(executorService));

    assertSame(originalFailure, thrown.getCause());
    assertArrayEquals(new Throwable[] {cancelNotSupported}, originalFailure.getSuppressed());
  }


  private int compareWithParameters(Executor executor, Connection connectionForRight) {
    return comparer(executor).compare(KEY_COLUMNS, left, right, leftConnection, connectionForRight, callback,
      DataSetUtils.statementParameters(), DataSetUtils.statementParameters());
  }


  private int compare(Executor executor) {
    return comparer(executor).compare(KEY_COLUMNS, left, right, leftConnection, rightConnection, callback);
  }


  private ResultSetComparer comparer(Executor executor) {
    return comparer(connectionResources(LEFT_SQL), connectionResources(RIGHT_SQL), executor);
  }


  private ResultSetComparer comparer(ConnectionResources leftResources, ConnectionResources rightResources, Executor executor) {
    return new ResultSetComparer.FactoryImpl(mock(ConnectionResources.class), stringComparator()).create(leftResources, rightResources, v -> false, executor);
  }


  private static ConnectionResources connectionResources(String sql) {
    SqlDialect dialect = mock(SqlDialect.class);
    when(dialect.convertStatementToSQL(any(SelectStatement.class))).thenReturn(sql);
    ConnectionResources connectionResources = mock(ConnectionResources.class);
    when(connectionResources.sqlDialect()).thenReturn(dialect);
    return connectionResources;
  }


  private static Provider<DatabaseEquivalentStringComparator> stringComparator() {
    return () -> mock(DatabaseEquivalentStringComparator.class);
  }


  /** A query which signals that it is running, then fails once it has been cancelled. */
  private Answer<ResultSet> runUntilCancelled(CountDownLatch running, CountDownLatch cancelled) {
    return i -> {
      running.countDown();
      await(cancelled);
      throw cancellationFailure;
    };
  }


  /** A query which fails once the other query is running. */
  private Answer<ResultSet> failOnceRunning(CountDownLatch otherRunning) {
    return i -> {
      await(otherRunning);
      throw originalFailure;
    };
  }


  private static AtomicReference<Thread> recordParameterThread(SqlDialect dialect, StatementParameters parameters) {
    AtomicReference<Thread> thread = new AtomicReference<>();
    doAnswer(i -> {
      thread.set(Thread.currentThread());
      return null;
    }).when(dialect).prepareStatementParameters(any(), anyIterable(), same(parameters));
    return thread;
  }


  private static CountDownLatch countDownOnCancel(Statement statement) throws SQLException {
    return countDownOnCancel(statement, 1);
  }


  private static CountDownLatch countDownOnCancel(Statement statement, int cancelsNeeded) throws SQLException {
    CountDownLatch cancelled = new CountDownLatch(cancelsNeeded);
    doAnswer(i -> {
      cancelled.countDown();
      return null;
    }).when(statement).cancel();
    return cancelled;
  }


  private static void await(CountDownLatch latch) throws InterruptedException {
    assertTrue("Timed out", latch.await(30, TimeUnit.SECONDS));
  }
}
