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

import static org.alfasoftware.morf.metadata.SchemaUtils.table;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;

import javax.sql.DataSource;

import org.alfasoftware.morf.jdbc.RuntimeSqlException;
import org.alfasoftware.morf.jdbc.SqlDialect;
import org.alfasoftware.morf.metadata.Index;
import org.alfasoftware.morf.metadata.Table;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;

/**
 * Builds one outstanding deferred index of a schema.
 *
 * <p>The registry row is read again first, then the database: an index that is already valid only has its row
 * deleted; an invalid leftover of an earlier build is dropped and built again, unless another session is building it;
 * an absent index is built. A failed build is recorded at once, the index parked when retrying cannot help or the
 * attempts are used up, and then its leftover dropped on a connection of its own (a leftover unique index would still
 * reject duplicate rows on PostgreSQL, and the build's connection may be broken). A failure while a database session is
 * still building the index, such as the build's own session after its connection was lost, is not counted: the index is
 * busy until that build ends. The leftover of a build cancelled by another session is kept instead, as that session, such as an upgrade, may be about to drop, rename or rebuild the
 * index. A failure reported after the index became valid keeps the index. A name already taken means another build got there first only if the table has an
 * index of that name; otherwise it is an ordinary failure.</p>
 *
 * <p>Builds run with the session settings the dialect gives deferred index work, so that a statement or lock timeout
 * the database user has does not stop them: they take as long as they need, by design. Dropping a leftover after a
 * failure is the exception: it waits at most {@link #LEFTOVER_DROP_LOCK_TIMEOUT} for locks, so that a long transaction
 * on the table cannot hold up the run; a leftover that cannot be dropped then is dropped by the next build. As the drop
 * waits for locks more than once, it can take a few times that long.</p>
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
class DeferredIndexBuilder {

  /** The longest the drop of a failed build's leftover waits for each lock. */
  static final Duration LEFTOVER_DROP_LOCK_TIMEOUT = Duration.ofSeconds(10);

  private static final Log log = LogFactory.getLog(DeferredIndexBuilder.class);

  private final DataSource dataSource;
  private final SqlDialect sqlDialect;
  private final DeferredIndexesDAO dao;
  private final int maxAttempts;
  private final Duration leftoverDropLockTimeout;


  /**
   * @param dataSource provides the connection each build runs on.
   * @param sqlDialect the dialect of the schema.
   * @param dao the registry of the schema.
   * @param maxAttempts failed attempts after which an index is parked.
   */
  DeferredIndexBuilder(DataSource dataSource, SqlDialect sqlDialect, DeferredIndexesDAO dao, int maxAttempts) {
    this(dataSource, sqlDialect, dao, maxAttempts, LEFTOVER_DROP_LOCK_TIMEOUT);
  }


  /**
   * @param dataSource provides the connection each build runs on.
   * @param sqlDialect the dialect of the schema.
   * @param dao the registry of the schema.
   * @param maxAttempts failed attempts after which an index is parked.
   * @param leftoverDropLockTimeout the longest the drop of a failed build's leftover waits for locks.
   */
  DeferredIndexBuilder(DataSource dataSource, SqlDialect sqlDialect, DeferredIndexesDAO dao, int maxAttempts, Duration leftoverDropLockTimeout) {
    this.dataSource = dataSource;
    this.sqlDialect = sqlDialect;
    this.dao = dao;
    this.maxAttempts = maxAttempts;
    this.leftoverDropLockTimeout = leftoverDropLockTimeout;
  }


  /**
   * @param tableName the table.
   * @param indexName the index.
   * @return what the build did.
   */
  DeferredIndexBuildOutcome build(String tableName, String indexName) {
    Optional<DeferredIndex> row = dao.find(tableName, indexName);
    if (row.isEmpty() || row.get().getStatus() != DeferredIndexStatus.PENDING) {
      log.debug("Deferred index [" + tableName + "." + indexName + "] is not pending; nothing to build");
      return DeferredIndexBuildOutcome.NOT_PENDING;
    }
    return onConnection(tableName, indexName, Duration.ZERO, connection -> build(connection, row.get()));
  }


  /**
   * Runs the work on a connection of its own, prepared for deferred index work, then restores and closes the
   * connection.
   *
   * @param lockTimeout the longest a statement of the work may wait for locks; zero for no limit.
   * @return what the work returned.
   */
  private <T> T onConnection(String tableName, String indexName, Duration lockTimeout, Function<Connection, T> work) {
    try (WorkConnection connection = new WorkConnection(open(tableName, indexName))) {
      connection.prepare(tableName, indexName, lockTimeout);
      return work.apply(connection.connection);
    }
  }


  /**
   * @return a connection from the data source.
   */
  private Connection open(String tableName, String indexName) {
    try {
      return dataSource.getConnection();
    } catch (SQLException e) {
      throw new RuntimeSqlException("Error building deferred index [" + tableName + "." + indexName + "]", e);
    }
  }


  /**
   * Builds the index on the connection, unless it is already valid or being built by another session.
   */
  private DeferredIndexBuildOutcome build(Connection connection, DeferredIndex row) {
    String tableName = row.getTableName();
    String indexName = row.getIndexName();
    Table table = table(tableName);
    Index index = row.toIndex();

    Optional<Boolean> valid = sqlDialect.isIndexValid(connection, tableName, indexName);
    if (valid.isPresent() && valid.get()) {
      log.info("Deferred index [" + tableName + "." + indexName + "] is already in the database; it is no longer outstanding");
      dao.delete(tableName, indexName);
      return DeferredIndexBuildOutcome.ALREADY_BUILT;
    }

    try {
      if (valid.isPresent()) {
        if (sqlDialect.isIndexBuildInProgress(connection, tableName, indexName).orElse(false)) {
          log.info("Deferred index [" + tableName + "." + indexName + "] is being built by another session");
          return DeferredIndexBuildOutcome.BUSY;
        }
        log.info("Dropping invalid deferred index [" + tableName + "." + indexName + "] left by an earlier build");
        execute(connection, sqlDialect.deferredIndexDropStatements(table, index));
      }
      log.info("Building deferred index [" + tableName + "." + indexName + "] on " + (index.isUnique() ? "unique " : "")
          + "columns " + index.columnNames() + ", attempt " + (row.getAttempts() + 1));
      long started = System.nanoTime();
      execute(connection, sqlDialect.deferredIndexDeploymentStatements(table, index));
      log.info("Built deferred index [" + tableName + "." + indexName + "] in " + Duration.ofNanos(System.nanoTime() - started).toSeconds() + " s");
    } catch (SQLException e) {
      return failed(row, table, index, e);
    }

    dao.delete(tableName, indexName);
    return DeferredIndexBuildOutcome.BUILT;
  }


  /**
   * Handles a failed build: a name taken by an index on the table means another build got there first; an index that
   * is valid after all, because the failure came after it was built, is kept; an index a session is still building is
   * busy, and the failure is not counted, so that a build that goes on without its connection is not parked; any other
   * failure is recorded, the index parked if retrying cannot help or the attempts are used up, and then its leftover
   * dropped, unless the build was cancelled by another session.
   */
  private DeferredIndexBuildOutcome failed(DeferredIndex row, Table table, Index index, SQLException failure) {
    String tableName = row.getTableName();
    String indexName = row.getIndexName();
    if (sqlDialect.isIndexAlreadyExistsFailure(failure)) {
      if (existsOnTable(tableName, indexName)) {
        log.info("Deferred index [" + tableName + "." + indexName + "] was created by another session meanwhile: " + failure.getMessage());
        return DeferredIndexBuildOutcome.BUSY;
      }
      return recordFailure(row, failure);
    }

    Leftover leftover = leftover(tableName, indexName);
    if (leftover == Leftover.VALID) {
      log.warn("Deferred index [" + tableName + "." + indexName + "] is valid although its build reported a failure; it is no"
          + " longer outstanding: " + failure.getMessage());
      dao.delete(tableName, indexName);
      return DeferredIndexBuildOutcome.BUILT;
    }
    if (leftover == Leftover.STILL_BUILDING) {
      log.warn("The build of deferred index [" + tableName + "." + indexName + "] failed, but a database session is still"
          + " building the index, such as the build's own session after its connection was lost. The failure is not counted;"
          + " the index is busy until that build ends: " + failure.getMessage());
      return DeferredIndexBuildOutcome.BUSY;
    }
    DeferredIndexBuildOutcome outcome = recordFailure(row, failure);
    if (leftover == Leftover.INVALID) {
      if (sqlDialect.isIndexBuildCancelled(failure)) {
        log.info("Kept the invalid index the cancelled build of deferred index [" + tableName + "." + indexName + "] left"
            + " behind, as the session that cancelled it, such as an upgrade, may be about to change the index; the next"
            + " build of the index drops it first");
      } else {
        dropLeftover(table, index, outcome);
      }
    }
    return outcome;
  }


  /**
   * Records a failed attempt, parking the index if retrying cannot help or the attempts are used up.
   *
   * @return FAILED, or PARKED if the index is parked.
   */
  private DeferredIndexBuildOutcome recordFailure(DeferredIndex row, SQLException failure) {
    String tableName = row.getTableName();
    String indexName = row.getIndexName();
    boolean park = sqlDialect.isNonRetryableIndexBuildFailure(failure) || row.getAttempts() + 1 >= maxAttempts;
    DeferredIndexStatus status = park ? DeferredIndexStatus.PARKED : DeferredIndexStatus.PENDING;
    dao.recordFailure(tableName, indexName, status, failure.getMessage());
    log.warn("Failed to build deferred index [" + tableName + "." + indexName + "] (attempt " + (row.getAttempts() + 1) + ")"
        + (park ? "; parked until the cause is fixed and it is un-parked" : "; it will be retried") + ": " + failure.getMessage());
    return park ? DeferredIndexBuildOutcome.PARKED : DeferredIndexBuildOutcome.FAILED;
  }


  /**
   * Reads, on a connection of its own, whether an index of the name is on the table after the build was told the name
   * is taken. If the database cannot be read, the index is taken to be there, so that the run reports BUSY as nothing
   * shows otherwise.
   *
   * @return whether the table has an index of the name, valid or not.
   */
  private boolean existsOnTable(String tableName, String indexName) {
    try {
      return onConnection(tableName, indexName, Duration.ZERO, connection -> sqlDialect.isIndexValid(connection, tableName, indexName).isPresent());
    } catch (RuntimeException e) {
      log.warn("Could not read whether deferred index [" + tableName + "." + indexName + "] exists after its name was"
          + " reported taken: " + e.getMessage());
      return true;
    }
  }


  /**
   * Looks at what a failed build left in the database, on a connection of its own: the build's connection may be
   * broken. If the database cannot be read, the leftover is left to the next build.
   *
   * @return what the failed build left.
   */
  private Leftover leftover(String tableName, String indexName) {
    try {
      return onConnection(tableName, indexName, Duration.ZERO, connection -> leftover(connection, tableName, indexName));
    } catch (RuntimeException e) {
      log.warn("Could not read what the failed build of deferred index [" + tableName + "." + indexName + "] left behind;"
          + " the next build deals with it: " + e.getMessage());
      return Leftover.UNKNOWN;
    }
  }


  /**
   * @return what the failed build left: nothing, a valid index, an invalid one, or one a session is still building
   *     (such as a session orphaned by a lost connection), which must not be dropped as the drop would wait for it.
   */
  private Leftover leftover(Connection connection, String tableName, String indexName) {
    Optional<Boolean> valid = sqlDialect.isIndexValid(connection, tableName, indexName);
    if (valid.isEmpty()) {
      return Leftover.NONE;
    }
    if (sqlDialect.isIndexBuildInProgress(connection, tableName, indexName).orElse(false)) {
      return Leftover.STILL_BUILDING;
    }
    return valid.get() ? Leftover.VALID : Leftover.INVALID;
  }


  /**
   * Drops the invalid index a failed build left, on a connection of its own, waiting at most
   * {@link #leftoverDropLockTimeout} for each lock. Best effort: a leftover that cannot be dropped is kept, and the next
   * build of the index drops it first.
   *
   * @param outcome the outcome recorded for the failed build.
   */
  private void dropLeftover(Table table, Index index, DeferredIndexBuildOutcome outcome) {
    String name = "[" + table.getName() + "." + index.getName() + "]";
    try {
      onConnection(table.getName(), index.getName(), leftoverDropLockTimeout, connection -> {
        try {
          execute(connection, sqlDialect.deferredIndexDropStatements(table, index));
          return null;
        } catch (SQLException e) {
          throw new RuntimeSqlException("Error dropping the leftover of deferred index " + name, e);
        }
      });
      log.info("Dropped the invalid index the failed build of deferred index " + name + " left behind");
    } catch (RuntimeException e) {
      log.warn("Kept the invalid index the failed build of deferred index " + name + " left behind, as dropping it did not"
          + " finish (" + rootMessage(e) + "); the next build of the index drops it first"
          + (outcome == DeferredIndexBuildOutcome.PARKED ? ", which for a parked index is once it is un-parked" : "")
          + (index.isUnique() ? ". Until then it may still reject rows with duplicate keys" : ""));
    }
  }


  /**
   * @return the message of the deepest cause, which for SQL failures is the database's own.
   */
  private String rootMessage(Throwable throwable) {
    Throwable cause = throwable;
    while (cause.getCause() != null) {
      cause = cause.getCause();
    }
    return cause.getMessage();
  }


  /**
   * Runs the statements on the connection, in order.
   */
  private void execute(Connection connection, Collection<String> statements) throws SQLException {
    try (Statement statement = connection.createStatement()) {
      for (String sql : statements) {
        statement.execute(sql);
      }
    }
  }


  /**
   * What a failed build left in the database.
   */
  private enum Leftover {
    /** No index of the name on the table. */
    NONE,
    /** A valid index: the failure came after the index was built. */
    VALID,
    /** An invalid index, to be dropped. */
    INVALID,
    /** An index a session is still building. */
    STILL_BUILDING,
    /** The database could not be read. */
    UNKNOWN
  }


  /**
   * A connection prepared for deferred index work: in autocommit when the dialect builds outside transactions, and with
   * the dialect's session settings. Closing it restores both and closes the connection. A connection broken by the
   * work, for example because its database session was ended, cannot be restored: one the pool has already closed is
   * left alone, and one that fails with a lost connection is only logged at DEBUG, as the failure of the work is logged
   * already. Neither hides the outcome of the work. Any other failure to restore is logged at WARN, as the connection
   * may go back to its pool with changed settings.
   */
  private final class WorkConnection implements AutoCloseable {

    private final Connection connection;
    private Boolean previousAutoCommit;
    private List<String> restoreStatements = List.of();


    /**
     * @param connection the connection.
     */
    WorkConnection(Connection connection) {
      this.connection = connection;
    }


    /**
     * Switches to autocommit if the dialect needs it, then applies the session settings.
     *
     * @param lockTimeout the longest a statement may wait for locks; zero for no limit.
     */
    void prepare(String tableName, String indexName, Duration lockTimeout) {
      if (sqlDialect.deferredIndexBuildRequiresAutoCommit()) {
        try {
          boolean autoCommit = connection.getAutoCommit();
          connection.setAutoCommit(true);
          previousAutoCommit = autoCommit;
        } catch (SQLException e) {
          throw new RuntimeSqlException("Error building deferred index [" + tableName + "." + indexName + "]", e);
        }
      }
      restoreStatements = sqlDialect.applyDeferredIndexSessionSettings(connection, lockTimeout);
    }


    /**
     * Restores the session settings and autocommit, then closes the connection.
     *
     * @see java.lang.AutoCloseable#close()
     */
    @Override
    public void close() {
      if (isClosedByPool()) {
        log.debug("A deferred index connection was closed by its pool after its work lost the database session; nothing to restore");
        try {
          connection.close();
        } catch (SQLException e) {
          log.debug("Closing a deferred index connection the pool had closed failed: " + e.getMessage());
        }
        return;
      }
      List<SQLException> problems = new ArrayList<>();
      if (!restoreStatements.isEmpty()) {
        try {
          execute(connection, restoreStatements);
        } catch (SQLException e) {
          problems.add(e);
        }
      }
      if (previousAutoCommit != null) {
        try {
          connection.setAutoCommit(previousAutoCommit);
        } catch (SQLException e) {
          problems.add(e);
        }
      }
      try {
        connection.close();
      } catch (SQLException e) {
        problems.add(e);
      }
      if (problems.isEmpty()) {
        return;
      }
      String messages = problems.stream().map(SQLException::getMessage).distinct().collect(Collectors.joining("; "));
      if (problems.stream().allMatch(this::isConnectionLost)) {
        log.debug("A deferred index connection lost by its work could not be restored or closed: " + messages);
      } else {
        log.warn("A deferred index connection could not be restored or closed; it may go back to its pool with changed settings: " + messages);
      }
    }


    /**
     * @return whether the connection is closed already, as a pool closes a connection whose database session has ended.
     */
    private boolean isClosedByPool() {
      try {
        return connection.isClosed();
      } catch (SQLException e) {
        return false;
      }
    }


    /**
     * @return whether the failure is a lost connection: SQL state class 08.
     */
    private boolean isConnectionLost(SQLException failure) {
      return failure.getSQLState() != null && failure.getSQLState().startsWith("08");
    }
  }
}
