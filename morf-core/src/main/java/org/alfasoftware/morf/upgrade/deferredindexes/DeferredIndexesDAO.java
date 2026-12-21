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

import static org.alfasoftware.morf.metadata.DataSetUtils.statementParameters;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import javax.sql.DataSource;

import org.alfasoftware.morf.jdbc.SqlDialect;
import org.alfasoftware.morf.jdbc.SqlScriptExecutorProvider;
import org.alfasoftware.morf.sql.SelectStatement;
import org.alfasoftware.morf.sql.element.SqlParameter;

/**
 * Reads and writes the DeferredIndexes table of one schema, outside the upgrade script.
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
class DeferredIndexesDAO {

  private final SqlScriptExecutorProvider executorProvider;
  private final SqlDialect sqlDialect;
  private final DeferredIndexesStatements statements;


  /**
   * @param dataSource the data source of the schema.
   * @param sqlDialect the dialect of the schema.
   */
  DeferredIndexesDAO(DataSource dataSource, SqlDialect sqlDialect) {
    this(new SqlScriptExecutorProvider(dataSource, sqlDialect), sqlDialect, new DeferredIndexesStatements());
  }


  /**
   * @param executorProvider runs the statements.
   * @param sqlDialect converts the statements to SQL.
   * @param statements the statements.
   */
  DeferredIndexesDAO(SqlScriptExecutorProvider executorProvider, SqlDialect sqlDialect, DeferredIndexesStatements statements) {
    this.executorProvider = executorProvider;
    this.sqlDialect = sqlDialect;
    this.statements = statements;
  }


  /**
   * @return every outstanding index, oldest first.
   */
  List<DeferredIndex> findAll() {
    return query(statements.selectAll());
  }


  /**
   * @return the outstanding indexes waiting to be built, oldest first.
   */
  List<DeferredIndex> findPending() {
    return query(statements.selectPending());
  }


  /**
   * @param tableName the table.
   * @param indexName the index.
   * @return the outstanding index, if it is still outstanding.
   */
  Optional<DeferredIndex> find(String tableName, String indexName) {
    return query(statements.selectOne(tableName, indexName)).stream().findFirst();
  }


  /**
   * @param tableName the table.
   * @param indexName the index, which is no longer outstanding.
   */
  void delete(String tableName, String indexName) {
    executorProvider.get().execute(sqlDialect.convertStatementToSQL(statements.deleteIndex(tableName, indexName)));
  }


  /**
   * Counts a failed build attempt of a PENDING index; a row parked meanwhile is left as it is.
   *
   * @param tableName the table.
   * @param indexName the index.
   * @param newStatus PENDING to retry, or PARKED to stop.
   * @param errorMessage the failure message; cut to the width of the column.
   */
  void recordFailure(String tableName, String indexName, DeferredIndexStatus newStatus, String errorMessage) {
    SqlParameter lastError = statements.lastErrorParameter();
    executorProvider.get().execute(
      sqlDialect.convertStatementToSQL(statements.recordFailure(tableName, indexName, newStatus)),
      List.of(lastError),
      statementParameters().setString(lastError.getMetadata().getName(), statements.truncateError(errorMessage)));
  }


  /**
   * @param tableName the table.
   * @param indexName the index.
   * @return true if the index was PARKED and is now PENDING.
   */
  boolean unpark(String tableName, String indexName) {
    return executorProvider.get().execute(sqlDialect.convertStatementToSQL(statements.unpark(tableName, indexName))) > 0;
  }


  /**
   * @param select a select of rows of the table.
   * @return the rows.
   */
  private List<DeferredIndex> query(SelectStatement select) {
    return executorProvider.get().executeQuery(sqlDialect.convertStatementToSQL(select), resultSet -> {
      List<DeferredIndex> rows = new ArrayList<>();
      while (resultSet.next()) {
        rows.add(statements.map(resultSet));
      }
      return rows;
    });
  }
}
