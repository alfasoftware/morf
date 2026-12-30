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

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.commons.lang3.function.FailableCallable;
import org.apache.commons.lang3.function.FailableRunnable;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;

import com.google.common.util.concurrent.Uninterruptibles;

/**
 * Runs a left and a right query at the same time, by giving the left query to an {@link Executor}
 * while the right query runs on the calling thread.
 *
 * <p>If either query fails, the other is cancelled, or is never run if it has not started. Cancelling relies on
 * {@link Statement#cancel()}, so where a driver does not support that, the other query runs to completion before
 * the failure is thrown.</p>
 *
 * @author Copyright (c) Alfa Financial Software 2026
 */
final class ParallelQueries {

  private static final Log log = LogFactory.getLog(ParallelQueries.class);

  private static final int CANCEL_RETRY_SECONDS = 1;

  private final Query left;
  private final Query right;
  private final AtomicReference<Throwable> firstFailure = new AtomicReference<>();


  /**
   * @param left the query to give to the executor.
   * @param right the query to run on the calling thread.
   */
  ParallelQueries(Query left, Query right) {
    this.left = left;
    this.right = right;
  }


  /**
   * Runs both queries, returning once neither is running. The results are then available from {@link Query#getResultSet()}.
   *
   * @param executor the executor to give the left query to.
   * @throws SQLException if either query fails, or the calling thread is interrupted while waiting for the left query.
   *           Any result set which was opened is left for the caller to close, by closing its statement.
   */
  void run(Executor executor) throws SQLException {

    Thread callingThread = Thread.currentThread();

    FutureTask<Void> leftTask = new FutureTask<>(() -> {
      if (Thread.currentThread() == callingThread) {
        log.debug("The executor did not run the left query on another thread, so the queries are not running in parallel");
      }
      runUnlessFailed(left, right);
    }, null);

    try {
      // Not passed as a Future, because the owner of an executor may cancel those when shutting it down
      executor.execute(leftTask::run);
    } catch (RejectedExecutionException e) { // NOPMD
      // The executor has no capacity, so the left query runs on this thread below
    }

    runUnlessFailed(right, left);

    // This does nothing if the executor has already started the task. Without it, an executor which never gets a free
    // thread would leave us waiting forever.
    leftTask.run();
    waitForLeft(leftTask);

    if (firstFailure.get() != null) {
      ExceptionUtils.rethrow(firstFailure.get());
    }
  }


  private void runUnlessFailed(Query query, Query other) {
    // Set before checking for a failure, so that a failure on the other side either is seen here or sees this query running
    query.running = true;
    try {
      if (firstFailure.get() == null) {
        query.execute();
      }
    } catch (Throwable e) { // NOPMD - rethrown on the calling thread
      failAndCancel(e, other);
    } finally {
      query.running = false;
      query.stopped.countDown();
    }
  }


  /**
   * Later failures are discarded, as they are normally the result of the cancellation.
   */
  private void failAndCancel(Throwable failure, Query queryToCancel) {
    if (!firstFailure.compareAndSet(null, failure)) {
      return;
    }

    // Drivers can ignore a cancel which arrives just before the query starts, so repeat it until the query stops
    boolean cancelFailed = false;
    while (queryToCancel.running) {
      try {
        queryToCancel.cancellation.run();
      } catch (Throwable e) { // NOPMD - must not hide the original failure, or stop us waiting for the other query
        if (!cancelFailed) {
          failure.addSuppressed(e);
        }
        cancelFailed = true;
      }
      Uninterruptibles.awaitUninterruptibly(queryToCancel.stopped, CANCEL_RETRY_SECONDS, TimeUnit.SECONDS);
    }
  }


  /**
   * Keeps waiting if interrupted, as the statements must not be closed while the left query is still using its connection.
   */
  private void waitForLeft(FutureTask<Void> leftTask) {
    boolean interrupted = false;
    try {
      while (true) {
        try {
          leftTask.get();
          return;
        } catch (InterruptedException e) {
          interrupted = true;
          failAndCancel(new SQLException("Interrupted while waiting for the left query", e), left);
        } catch (ExecutionException e) {
          throw new IllegalStateException("Unexpected error running the left query", e);
        }
      }
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }


  /**
   * One side of a comparison. This must only be run once.
   *
   * @author Copyright (c) Alfa Financial Software 2026
   */
  static final class Query {

    private final FailableCallable<ResultSet, SQLException> execution;
    private final FailableRunnable<SQLException> cancellation;
    private final CountDownLatch stopped = new CountDownLatch(1);
    private volatile boolean running;
    private ResultSet resultSet;


    /**
     * @param execution runs the query.
     * @param cancellation cancels the query. This is called from a different thread to the one running the query.
     */
    Query(FailableCallable<ResultSet, SQLException> execution, FailableRunnable<SQLException> cancellation) {
      this.execution = execution;
      this.cancellation = cancellation;
    }


    /**
     * Runs the query on the current thread.
     *
     * @return the result set, which is also available from {@link #getResultSet()}.
     * @throws SQLException if the query fails.
     */
    ResultSet execute() throws SQLException {
      resultSet = execution.call();
      return resultSet;
    }


    /**
     * @return the result set, or null if the query has not been run successfully.
     */
    ResultSet getResultSet() {
      return resultSet;
    }
  }
}
