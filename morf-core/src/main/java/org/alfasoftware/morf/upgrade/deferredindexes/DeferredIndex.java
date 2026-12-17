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

import static org.alfasoftware.morf.metadata.SchemaUtils.index;

import java.util.List;
import java.util.Optional;

import org.alfasoftware.morf.metadata.Index;
import org.alfasoftware.morf.metadata.SchemaUtils.IndexBuilder;

import com.google.common.collect.ImmutableList;

/**
 * An outstanding deferred index: one row of the DeferredIndexes table.
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
public final class DeferredIndex {

  private final long id;
  private final String tableName;
  private final String indexName;
  private final boolean unique;
  private final ImmutableList<String> columnNames;
  private final DeferredIndexStatus status;
  private final int attempts;
  private final long createdTime;
  private final Long lastAttemptTime;
  private final String lastError;


  /**
   * @param id the row id.
   * @param tableName the table the index belongs to.
   * @param indexName the index name.
   * @param unique whether the index is unique.
   * @param columnNames the indexed columns, in order.
   * @param status the state of the index.
   * @param attempts failed build attempts since the row was created or un-parked.
   * @param createdTime when the row was created, in epoch milliseconds.
   * @param lastAttemptTime when the last failed attempt ended, in epoch milliseconds, or null.
   * @param lastError the message of the last failure, or null.
   */
  DeferredIndex(long id, String tableName, String indexName, boolean unique, List<String> columnNames,
      DeferredIndexStatus status, int attempts, long createdTime, Long lastAttemptTime, String lastError) {
    this.id = id;
    this.tableName = tableName;
    this.indexName = indexName;
    this.unique = unique;
    this.columnNames = ImmutableList.copyOf(columnNames);
    this.status = status;
    this.attempts = attempts;
    this.createdTime = createdTime;
    this.lastAttemptTime = lastAttemptTime;
    this.lastError = lastError;
  }


  /**
   * @return the row id.
   */
  public long getId() {
    return id;
  }


  /**
   * @return the table the index belongs to.
   */
  public String getTableName() {
    return tableName;
  }


  /**
   * @return the index name.
   */
  public String getIndexName() {
    return indexName;
  }


  /**
   * @return whether the index is unique.
   */
  public boolean isUnique() {
    return unique;
  }


  /**
   * @return the indexed columns, in order.
   */
  public List<String> getColumnNames() {
    return columnNames;
  }


  /**
   * @return the state of the index.
   */
  public DeferredIndexStatus getStatus() {
    return status;
  }


  /**
   * @return failed build attempts since the row was created or un-parked.
   */
  public int getAttempts() {
    return attempts;
  }


  /**
   * @return when the row was created, in epoch milliseconds.
   */
  public long getCreatedTime() {
    return createdTime;
  }


  /**
   * @return when the last failed attempt ended, in epoch milliseconds, if there was one.
   */
  public Optional<Long> getLastAttemptTime() {
    return Optional.ofNullable(lastAttemptTime);
  }


  /**
   * @return the message of the last failure, if there was one.
   */
  public Optional<String> getLastError() {
    return Optional.ofNullable(lastError);
  }


  /**
   * @return the index this row describes, marked deferred.
   */
  public Index toIndex() {
    IndexBuilder index = index(indexName).columns(columnNames);
    return (unique ? index.unique() : index).deferred();
  }


  /**
   * @see java.lang.Object#toString()
   */
  @Override
  public String toString() {
    return "DeferredIndex-" + tableName + "." + indexName
        + "-" + (unique ? "unique" : "")
        + "-" + String.join(",", columnNames)
        + "-" + status
        + "-attempts=" + attempts;
  }
}
