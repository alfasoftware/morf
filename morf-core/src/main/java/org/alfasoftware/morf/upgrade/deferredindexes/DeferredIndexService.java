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

import java.util.List;
import java.util.Optional;

import javax.sql.DataSource;

import org.alfasoftware.morf.jdbc.ConnectionResources;
import org.alfasoftware.morf.jdbc.IndexBuildProgress;
import org.alfasoftware.morf.jdbc.SqlDialect;
import org.alfasoftware.morf.upgrade.UpgradeConfigAndContext;

/**
 * Builds the outstanding deferred indexes of one schema after an upgrade, while the application runs.
 *
 * <p>The adopter decides when and where the tasks run, typically once after startup on one node of a cluster. Running
 * tasks again, or on two nodes at once, is harmless: each task checks the database first, and a second build of the
 * same index finds it built or being built.</p>
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
public interface DeferredIndexService {

  /**
   * @return one task for each index waiting to be built, oldest first. Parked indexes have no task.
   */
  List<DeferredIndexBuildTask> getBuildTasks();


  /**
   * @return every outstanding index, pending or parked, with its attempts and last error.
   */
  List<DeferredIndex> getOutstanding();


  /**
   * Makes a parked index buildable again, with its attempts reset, once the cause of its failures is fixed.
   *
   * @param tableName the table.
   * @param indexName the index.
   * @return true if the index was parked and is now pending.
   */
  boolean unpark(String tableName, String indexName);


  /**
   * Reads, from the database, how far a build of an outstanding index has got, whichever session or node runs it. The
   * progress is never stored: it is read live each time, so it cannot go stale.
   *
   * @param tableName the table.
   * @param indexName the index.
   * @return the progress of the running build, or empty if none is running or the database cannot tell.
   */
  Optional<IndexBuildProgress> getBuildProgress(String tableName, String indexName);


  /**
   * Creates the {@link DeferredIndexService} of a schema.
   */
  class Factory {

    /**
     * @param connectionResources the connection resources of the schema; its data source provides the connections.
     * @param upgradeConfigAndContext the upgrade configuration of the schema, which sets the number of attempts.
     * @return the service of the schema.
     */
    public DeferredIndexService create(ConnectionResources connectionResources, UpgradeConfigAndContext upgradeConfigAndContext) {
      return create(connectionResources, connectionResources.getDataSource(), upgradeConfigAndContext);
    }


    /**
     * Use this when the connections of the connection resources may not build indexes, for example when the tables
     * belong to a separate upgrade user, as with the data source given to an upgrade.
     *
     * @param connectionResources the connection resources of the schema.
     * @param dataSource provides the connections that build the indexes and update the registry.
     * @param upgradeConfigAndContext the upgrade configuration of the schema, which sets the number of attempts.
     * @return the service of the schema.
     */
    public DeferredIndexService create(ConnectionResources connectionResources, DataSource dataSource, UpgradeConfigAndContext upgradeConfigAndContext) {
      SqlDialect sqlDialect = connectionResources.sqlDialect();
      DeferredIndexesDAO dao = new DeferredIndexesDAO(dataSource, sqlDialect);
      return new DeferredIndexServiceImpl(dao, new DeferredIndexBuilder(dataSource, sqlDialect, dao, upgradeConfigAndContext.getDeferredIndexMaxAttempts()),
        new DeferredIndexProgressReader(dataSource, sqlDialect));
    }
  }
}
