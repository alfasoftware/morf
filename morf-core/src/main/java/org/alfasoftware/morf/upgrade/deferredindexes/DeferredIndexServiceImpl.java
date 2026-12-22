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
import java.util.stream.Collectors;

import org.alfasoftware.morf.jdbc.IndexBuildProgress;

/**
 * The {@link DeferredIndexService} of one schema.
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
final class DeferredIndexServiceImpl implements DeferredIndexService {

  private final DeferredIndexesDAO dao;
  private final DeferredIndexBuilder builder;
  private final DeferredIndexProgressReader progressReader;


  /**
   * @param dao the registry of the schema.
   * @param builder builds the indexes of the schema.
   * @param progressReader reads the progress of running builds.
   */
  DeferredIndexServiceImpl(DeferredIndexesDAO dao, DeferredIndexBuilder builder, DeferredIndexProgressReader progressReader) {
    this.dao = dao;
    this.builder = builder;
    this.progressReader = progressReader;
  }


  /**
   * @see org.alfasoftware.morf.upgrade.deferredindexes.DeferredIndexService#getBuildTasks()
   */
  @Override
  public List<DeferredIndexBuildTask> getBuildTasks() {
    return dao.findPending().stream()
        .map(row -> new BuildTask(row.getTableName(), row.getIndexName()))
        .collect(Collectors.toList());
  }


  /**
   * @see org.alfasoftware.morf.upgrade.deferredindexes.DeferredIndexService#getOutstanding()
   */
  @Override
  public List<DeferredIndex> getOutstanding() {
    return dao.findAll();
  }


  /**
   * @see org.alfasoftware.morf.upgrade.deferredindexes.DeferredIndexService#unpark(java.lang.String, java.lang.String)
   */
  @Override
  public boolean unpark(String tableName, String indexName) {
    return dao.unpark(tableName, indexName);
  }


  /**
   * @see org.alfasoftware.morf.upgrade.deferredindexes.DeferredIndexService#getBuildProgress(java.lang.String, java.lang.String)
   */
  @Override
  public Optional<IndexBuildProgress> getBuildProgress(String tableName, String indexName) {
    return progressReader.read(tableName, indexName);
  }


  /**
   * The task of one index.
   */
  private final class BuildTask implements DeferredIndexBuildTask {

    private final String tableName;
    private final String indexName;

    /**
     * @param tableName the table.
     * @param indexName the index.
     */
    BuildTask(String tableName, String indexName) {
      this.tableName = tableName;
      this.indexName = indexName;
    }

    /**
     * @see org.alfasoftware.morf.upgrade.deferredindexes.DeferredIndexBuildTask#getTableName()
     */
    @Override
    public String getTableName() {
      return tableName;
    }

    /**
     * @see org.alfasoftware.morf.upgrade.deferredindexes.DeferredIndexBuildTask#getIndexName()
     */
    @Override
    public String getIndexName() {
      return indexName;
    }

    /**
     * @see org.alfasoftware.morf.upgrade.deferredindexes.DeferredIndexBuildTask#run()
     */
    @Override
    public DeferredIndexBuildOutcome run() {
      return builder.build(tableName, indexName);
    }

    /**
     * @see java.lang.Object#toString()
     */
    @Override
    public String toString() {
      return "DeferredIndexBuildTask-" + tableName + "." + indexName;
    }
  }
}
