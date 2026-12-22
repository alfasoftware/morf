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

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Optional;

import javax.sql.DataSource;

import org.alfasoftware.morf.jdbc.IndexBuildProgress;
import org.alfasoftware.morf.jdbc.RuntimeSqlException;
import org.alfasoftware.morf.jdbc.SqlDialect;

/**
 * Reads the progress of a running build of an index from the database. The progress is never stored, so it cannot go
 * stale: a build whose session has ended simply has none.
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
class DeferredIndexProgressReader {

  private final DataSource dataSource;
  private final SqlDialect sqlDialect;


  /**
   * @param dataSource provides the connection each read runs on.
   * @param sqlDialect the dialect of the schema.
   */
  DeferredIndexProgressReader(DataSource dataSource, SqlDialect sqlDialect) {
    this.dataSource = dataSource;
    this.sqlDialect = sqlDialect;
  }


  /**
   * @param tableName the table.
   * @param indexName the index.
   * @return the progress of the build of the index running in any session, or empty if none is running or the dialect
   *     cannot tell.
   */
  Optional<IndexBuildProgress> read(String tableName, String indexName) {
    try (Connection connection = dataSource.getConnection()) {
      return sqlDialect.indexBuildProgress(connection, tableName, indexName);
    } catch (SQLException e) {
      throw new RuntimeSqlException("Error reading the progress of the build of deferred index [" + tableName + "." + indexName + "]", e);
    }
  }
}
