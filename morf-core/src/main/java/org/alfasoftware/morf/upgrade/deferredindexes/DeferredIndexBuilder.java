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
import java.util.Collection;
import java.util.Optional;
import java.util.function.Function;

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
 * an absent index is built. A failed build is recorded, its leftover dropped at once on a connection of its own (a
 * leftover unique index would still reject duplicate rows on PostgreSQL, and the build's connection may be broken), and
 * the index parked when retrying cannot help or the attempts are used up. A failure reported after the index became
 * valid keeps the index. A name already taken means another build got there first only if the table has an index of
 * that name; otherwise it is an ordinary failure.</p>
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
class DeferredIndexBuilder {

  private static final Log log = LogFactory.getLog(DeferredIndexBuilder.class);

  private final DataSource dataSource;
  private final SqlDialect sqlDialect;
  private final DeferredIndexesDAO dao;
  private final int maxAttempts;


  /**
   * @param dataSource provides the connection each build runs on.
   * @param sqlDialect the dialect of the schema.
   * @param dao the registry of the schema.
   * @param maxAttempts failed attempts after which an index is parked.
   */
  DeferredIndexBuilder(DataSource dataSource, SqlDialect sqlDialect, DeferredIndexesDAO dao, int maxAttempts) {
    this.dataSource = dataSource;
    this.sqlDialect = sqlDialect;
    this.dao = dao;
    this.maxAttempts = maxAttempts;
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
    return onConnection(tableName, indexName, connection -> build(connection, row.get()));
  }


  /**
   * Runs the work on a connection of its own, switched to autocommit for the duration when the dialect builds indexes
   * outside transactions, then closes the connection.
   *
   * @return what the work returned.
   */
  private <T> T onConnection(String tableName, String indexName, Function<Connection, T> work) {
    Connection connection = open(tableName, indexName);
    try {
      if (!sqlDialect.deferredIndexBuildRequiresAutoCommit()) {
        return work.apply(connection);
      }
      boolean autoCommit = switchToAutoCommit(connection, tableName, indexName);
      try {
        return work.apply(connection);
      } finally {
        restoreAutoCommit(connection, autoCommit);
      }
    } finally {
      close(connection);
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
   * Switches the connection to autocommit.
   *
   * @return the autocommit setting to restore afterwards.
   */
  private boolean switchToAutoCommit(Connection connection, String tableName, String indexName) {
    try {
      boolean autoCommit = connection.getAutoCommit();
      connection.setAutoCommit(true);
      return autoCommit;
    } catch (SQLException e) {
      throw new RuntimeSqlException("Error building deferred index [" + tableName + "." + indexName + "]", e);
    }
  }


  /**
   * Restores the autocommit setting. A connection broken by the build, for example because its database session was
   * ended, cannot be restored; that is logged and must not hide the outcome of the build.
   */
  private void restoreAutoCommit(Connection connection, boolean autoCommit) {
    try {
      connection.setAutoCommit(autoCommit);
    } catch (SQLException e) {
      log.warn("Could not restore autocommit on a deferred index connection; it is probably broken: " + e.getMessage());
    }
  }


  /**
   * Closes the connection; a broken connection that fails to close is logged, as for {@link #restoreAutoCommit}.
   */
  private void close(Connection connection) {
    try {
      connection.close();
    } catch (SQLException e) {
      log.warn("Could not close a deferred index connection; it is probably broken: " + e.getMessage());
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
      log.info("Building deferred index " + row);
      execute(connection, sqlDialect.deferredIndexDeploymentStatements(table, index));
    } catch (SQLException e) {
      return failed(row, table, index, e);
    }

    dao.delete(tableName, indexName);
    log.info("Built deferred index [" + tableName + "." + indexName + "]");
    return DeferredIndexBuildOutcome.BUILT;
  }


  /**
   * Handles a failed build: a name taken by an index on the table means another build got there first; an index that
   * is valid after all, because the failure came after it was built, is kept; any other failure is recorded, its
   * leftover dropped, and the index parked if retrying cannot help or the attempts are used up.
   */
  private DeferredIndexBuildOutcome failed(DeferredIndex row, Table table, Index index, SQLException failure) {
    String tableName = row.getTableName();
    String indexName = row.getIndexName();
    if (sqlDialect.isIndexAlreadyExistsFailure(failure)) {
      if (existsOnTable(tableName, indexName)) {
        log.info("Deferred index [" + tableName + "." + indexName + "] was created by another session meanwhile: " + failure.getMessage());
        return DeferredIndexBuildOutcome.BUSY;
      }
    } else if (builtDespiteFailure(tableName, indexName, table, index)) {
      log.warn("Deferred index [" + tableName + "." + indexName + "] is valid although its build reported a failure; it is no"
          + " longer outstanding: " + failure.getMessage());
      dao.delete(tableName, indexName);
      return DeferredIndexBuildOutcome.BUILT;
    }

    boolean park = sqlDialect.isNonRetryableIndexBuildFailure(failure) || row.getAttempts() + 1 >= maxAttempts;
    DeferredIndexStatus status = park ? DeferredIndexStatus.PARKED : DeferredIndexStatus.PENDING;
    dao.recordFailure(tableName, indexName, status, failure.getMessage());
    log.warn("Failed to build deferred index [" + tableName + "." + indexName + "] (attempt " + (row.getAttempts() + 1) + ")"
        + (park ? "; parked until it is un-parked" : "; it will be retried") + ": " + failure.getMessage());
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
      return onConnection(tableName, indexName, connection -> sqlDialect.isIndexValid(connection, tableName, indexName).isPresent());
    } catch (RuntimeException e) {
      log.warn("Could not read whether deferred index [" + tableName + "." + indexName + "] exists after its name was"
          + " reported taken: " + e.getMessage());
      return true;
    }
  }


  /**
   * Looks at what a failed build left in the database, on a connection of its own: the build's connection may be
   * broken. A valid index is kept; an invalid leftover is dropped, unless a session is still building it (such as a
   * session orphaned by a lost connection), as dropping it would wait for that session. Best effort: the next build
   * drops what remains.
   *
   * @return whether the index is valid after all.
   */
  private boolean builtDespiteFailure(String tableName, String indexName, Table table, Index index) {
    try {
      return onConnection(tableName, indexName, connection -> builtDespiteFailure(connection, tableName, indexName, table, index));
    } catch (RuntimeException e) {
      log.warn("Could not drop what the failed build of deferred index [" + tableName + "." + indexName + "] left behind;"
          + " the next build drops it: " + e.getMessage());
      return false;
    }
  }


  /**
   * Keeps a valid index, and drops an invalid leftover on the connection unless a session is still building it.
   *
   * @return whether the index is valid.
   */
  private boolean builtDespiteFailure(Connection connection, String tableName, String indexName, Table table, Index index) {
    Optional<Boolean> valid = sqlDialect.isIndexValid(connection, tableName, indexName);
    if (valid.isEmpty() || sqlDialect.isIndexBuildInProgress(connection, tableName, indexName).orElse(false)) {
      return false;
    }
    if (valid.get()) {
      return true;
    }
    try {
      execute(connection, sqlDialect.deferredIndexDropStatements(table, index));
      return false;
    } catch (SQLException e) {
      throw new RuntimeSqlException("Error dropping the leftover of deferred index [" + tableName + "." + indexName + "]", e);
    }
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
}
