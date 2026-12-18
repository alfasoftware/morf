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
 * an absent index is built. A failed build is recorded, its leftover dropped at once (a leftover unique index would
 * still reject duplicate rows on PostgreSQL), and the index parked when retrying cannot help or the attempts are used
 * up.</p>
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
    try (Connection connection = dataSource.getConnection()) {
      if (!sqlDialect.deferredIndexBuildRequiresAutoCommit()) {
        return build(connection, row.get());
      }
      boolean autoCommit = connection.getAutoCommit();
      connection.setAutoCommit(true);
      try {
        return build(connection, row.get());
      } finally {
        connection.setAutoCommit(autoCommit);
      }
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
      log.info("Building deferred index " + row);
      execute(connection, sqlDialect.deferredIndexDeploymentStatements(table, index));
    } catch (SQLException e) {
      return failed(connection, row, table, index, e);
    }

    dao.delete(tableName, indexName);
    log.info("Built deferred index [" + tableName + "." + indexName + "]");
    return DeferredIndexBuildOutcome.BUILT;
  }


  /**
   * Handles a failed build: a name already taken means another build got there first; any other failure is recorded,
   * its leftover dropped, and the index parked if retrying cannot help or the attempts are used up.
   */
  private DeferredIndexBuildOutcome failed(Connection connection, DeferredIndex row, Table table, Index index, SQLException failure) {
    String tableName = row.getTableName();
    String indexName = row.getIndexName();
    if (sqlDialect.isIndexAlreadyExistsFailure(failure)) {
      log.info("Deferred index [" + tableName + "." + indexName + "] was created by another session meanwhile: " + failure.getMessage());
      return DeferredIndexBuildOutcome.BUSY;
    }

    dropLeftover(connection, tableName, indexName, table, index);
    boolean park = sqlDialect.isNonRetryableIndexBuildFailure(failure) || row.getAttempts() + 1 >= maxAttempts;
    DeferredIndexStatus status = park ? DeferredIndexStatus.PARKED : DeferredIndexStatus.PENDING;
    dao.recordFailure(tableName, indexName, status, failure.getMessage());
    log.warn("Failed to build deferred index [" + tableName + "." + indexName + "] (attempt " + (row.getAttempts() + 1) + ")"
        + (park ? "; parked until it is un-parked" : "; it will be retried") + ": " + failure.getMessage());
    return park ? DeferredIndexBuildOutcome.PARKED : DeferredIndexBuildOutcome.FAILED;
  }


  /**
   * Drops what a failed build left in the database, if anything. Best effort: the next build drops it otherwise.
   */
  private void dropLeftover(Connection connection, String tableName, String indexName, Table table, Index index) {
    try {
      if (sqlDialect.isIndexValid(connection, tableName, indexName).isPresent()) {
        execute(connection, sqlDialect.deferredIndexDropStatements(table, index));
      }
    } catch (SQLException | RuntimeException e) {
      log.warn("Could not drop what the failed build of deferred index [" + tableName + "." + indexName + "] left behind;"
          + " the next build drops it: " + e.getMessage());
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
