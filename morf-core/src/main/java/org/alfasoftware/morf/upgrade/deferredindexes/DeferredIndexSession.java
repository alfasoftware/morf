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

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Collectors;

import org.alfasoftware.morf.metadata.Index;
import org.alfasoftware.morf.sql.Statement;

import com.google.common.collect.ImmutableList;

/**
 * The outstanding deferred indexes of one upgrade, as its schema changes are turned into SQL. Each change that
 * affects an outstanding index returns the registry DML to emit with the change's DDL.
 *
 * <p>Every outstanding index is either physically present (built, by an earlier build that did not get to delete its
 * row, by hand, or left behind invalid) or absent. DDL may reference a present one, never an absent one.</p>
 *
 * <p>An upgrade is turned into SQL more than once (inline and graph-based), so each walk works on its own
 * {@link #copy()}.</p>
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
public final class DeferredIndexSession {

  private final DeferredIndexesStatements statements;

  /** Outstanding indexes by upper-case table name, then upper-case index name. */
  private final Map<String, Map<String, Outstanding>> outstanding = new LinkedHashMap<>();


  /**
   * Creates an empty session.
   */
  public DeferredIndexSession() {
    this(new DeferredIndexesStatements());
  }


  /**
   * @param statements builds the registry DML.
   */
  DeferredIndexSession(DeferredIndexesStatements statements) {
    this.statements = statements;
  }


  /**
   * Records an index that was already outstanding when the upgrade started. Emits nothing.
   *
   * @param row the registry row.
   * @param physicallyPresent whether an index of that name exists on the table in the database.
   */
  public void prime(DeferredIndex row, boolean physicallyPresent) {
    put(new Outstanding(row.getTableName(), row.getIndexName(), row.getColumnNames(), physicallyPresent));
  }


  /**
   * Each walk of an upgrade changes its session as it goes: it registers the indexes it defers and removes or renames
   * the ones it changes. An upgrade is walked twice from the same start, once by the {@code InlineTableUpgrader} for
   * the single script and once by the {@code GraphBasedUpgradeBuilder} for the graph, and only one of the two results is
   * run. If both walks shared one session, the second would start from the first one's end state and generate wrong
   * SQL, for example dropping an index the first walk had already recorded as outstanding. So the session primed from
   * the registry is copied for each walk.
   *
   * @return an independent session with the same outstanding indexes.
   */
  public DeferredIndexSession copy() {
    DeferredIndexSession copy = new DeferredIndexSession(statements);
    outstanding.forEach((table, indexes) -> copy.outstanding.put(table, new LinkedHashMap<>(indexes)));
    return copy;
  }


  /**
   * @return true if there are no outstanding indexes, so no change needs registry DML or a physical view.
   */
  public boolean isEmpty() {
    return outstanding.isEmpty();
  }


  /**
   * @return the outstanding indexes, as {@code Table.Index}, grouped by table.
   */
  public List<String> getOutstandingIndexNames() {
    return outstanding.values().stream()
        .flatMap(indexes -> indexes.values().stream())
        .map(index -> index.tableName + "." + index.indexName)
        .collect(Collectors.toList());
  }


  /**
   * @param tableName the table.
   * @param indexName the index.
   * @return true if the index is outstanding.
   */
  public boolean isOutstanding(String tableName, String indexName) {
    return find(tableName, indexName) != null;
  }


  /**
   * @param tableName the table.
   * @param indexName the index.
   * @return true if the index is outstanding and not in the database, so DDL must not reference it.
   */
  public boolean isOutstandingAndAbsent(String tableName, String indexName) {
    Outstanding index = find(tableName, indexName);
    return index != null && !index.physicallyPresent;
  }


  /**
   * @param tableName the table.
   * @return true if any outstanding index of the table is not in the database.
   */
  public boolean hasOutstandingAbsentIndexes(String tableName) {
    return indexesOf(tableName).stream().anyMatch(index -> !index.physicallyPresent);
  }


  /**
   * Records a deferred index declared by this upgrade. It is absent until it is built.
   *
   * @param tableName the table.
   * @param index the deferred index.
   * @return the insert of its row.
   */
  public List<Statement> register(String tableName, Index index) {
    put(new Outstanding(tableName, index.getName(), index.columnNames(), false));
    return List.of(statements.register(tableName, index));
  }


  /**
   * The index is removed, or changed into another one.
   *
   * @param tableName the table.
   * @param indexName the index.
   * @return the delete of its row, or nothing if it is not outstanding.
   */
  public List<Statement> unregister(String tableName, String indexName) {
    Outstanding removed = remove(tableName, indexName);
    return removed == null ? List.of() : List.of(statements.deleteIndex(removed.tableName, removed.indexName));
  }


  /**
   * The table is removed.
   *
   * @param tableName the table.
   * @return the delete of the rows of its outstanding indexes, or nothing if it has none.
   */
  public List<Statement> unregisterTable(String tableName) {
    Map<String, Outstanding> removed = outstanding.remove(key(tableName));
    return removed == null ? List.of() : List.of(statements.deleteTable(removed.values().iterator().next().tableName));
  }


  /**
   * A column of the table is removed. The outstanding indexes that use it can no longer be built, so their rows are
   * deleted. The database drops them with the column, so they stay known as absent: the step still has to remove them
   * from the schema, and that removal must not drop them physically.
   *
   * @param tableName the table.
   * @param columnName the column.
   * @return the deletes of the rows of the outstanding indexes that use the column.
   */
  public List<Statement> removeColumn(String tableName, String columnName) {
    List<Statement> dml = new ArrayList<>();
    for (Outstanding index : indexesOf(tableName)) {
      if (index.uses(columnName)) {
        put(index.absent());
        dml.add(statements.deleteIndex(index.tableName, index.indexName));
      }
    }
    return dml;
  }


  /**
   * @param oldTableName the current table name.
   * @param newTableName the new table name.
   * @return the update moving the rows of its outstanding indexes, or nothing if it has none.
   */
  public List<Statement> renameTable(String oldTableName, String newTableName) {
    Map<String, Outstanding> moved = outstanding.remove(key(oldTableName));
    if (moved == null) {
      return List.of();
    }
    String storedName = moved.values().iterator().next().tableName;
    moved.values().forEach(index -> put(index.onTable(newTableName)));
    return List.of(statements.renameTable(storedName, newTableName));
  }


  /**
   * @param tableName the table.
   * @param oldIndexName the current index name.
   * @param newIndexName the new index name.
   * @return the update renaming the index in its row, or nothing if it is not outstanding.
   */
  public List<Statement> renameIndex(String tableName, String oldIndexName, String newIndexName) {
    Outstanding renamed = remove(tableName, oldIndexName);
    if (renamed == null) {
      return List.of();
    }
    put(renamed.named(newIndexName));
    return List.of(statements.renameIndex(renamed.tableName, renamed.indexName, newIndexName));
  }


  /**
   * @param tableName the table.
   * @param oldColumnName the current column name.
   * @param newColumnName the new column name.
   * @return the updates of the columns of the outstanding indexes that use the column.
   */
  public List<Statement> renameColumn(String tableName, String oldColumnName, String newColumnName) {
    List<Statement> dml = new ArrayList<>();
    for (Outstanding index : indexesOf(tableName)) {
      if (index.uses(oldColumnName)) {
        Outstanding updated = index.withColumnRenamed(oldColumnName, newColumnName);
        put(updated);
        dml.add(statements.updateColumns(updated.tableName, updated.indexName, updated.columnNames));
      }
    }
    return dml;
  }


  /**
   * @return the outstanding indexes of the table, in registration order.
   */
  private List<Outstanding> indexesOf(String tableName) {
    Map<String, Outstanding> indexes = outstanding.get(key(tableName));
    return indexes == null ? List.of() : ImmutableList.copyOf(indexes.values());
  }


  /**
   * @return the outstanding index, or null.
   */
  private Outstanding find(String tableName, String indexName) {
    Map<String, Outstanding> indexes = outstanding.get(key(tableName));
    return indexes == null ? null : indexes.get(key(indexName));
  }


  /**
   * Records an outstanding index, replacing any with the same table and index names.
   */
  private void put(Outstanding index) {
    outstanding.computeIfAbsent(key(index.tableName), table -> new LinkedHashMap<>()).put(key(index.indexName), index);
  }


  /**
   * @return the removed outstanding index, or null if it was not outstanding.
   */
  private Outstanding remove(String tableName, String indexName) {
    Map<String, Outstanding> indexes = outstanding.get(key(tableName));
    if (indexes == null) {
      return null;
    }
    Outstanding removed = indexes.remove(key(indexName));
    if (indexes.isEmpty()) {
      outstanding.remove(key(tableName));
    }
    return removed;
  }


  /**
   * @return the map key of a table or index name: names match whatever their case.
   */
  private String key(String name) {
    return name.toUpperCase(Locale.ROOT);
  }


  /**
   * One outstanding index, with the names as stored in its row.
   */
  private static final class Outstanding {

    private final String tableName;
    private final String indexName;
    private final List<String> columnNames;
    private final boolean physicallyPresent;

    /**
     * @param tableName the table, as stored.
     * @param indexName the index, as stored.
     * @param columnNames the indexed columns, in order.
     * @param physicallyPresent whether the index is in the database.
     */
    Outstanding(String tableName, String indexName, List<String> columnNames, boolean physicallyPresent) {
      this.tableName = tableName;
      this.indexName = indexName;
      this.columnNames = ImmutableList.copyOf(columnNames);
      this.physicallyPresent = physicallyPresent;
    }

    /**
     * @return true if the index uses the column.
     */
    boolean uses(String columnName) {
      return columnNames.stream().anyMatch(columnName::equalsIgnoreCase);
    }

    /**
     * @return the same index on the renamed table.
     */
    Outstanding onTable(String newTableName) {
      return new Outstanding(newTableName, indexName, columnNames, physicallyPresent);
    }

    /**
     * @return the same index, no longer in the database.
     */
    Outstanding absent() {
      return new Outstanding(tableName, indexName, columnNames, false);
    }

    /**
     * @return the same index under its new name.
     */
    Outstanding named(String newIndexName) {
      return new Outstanding(tableName, newIndexName, columnNames, physicallyPresent);
    }

    /**
     * @return the same index after a column it uses is renamed.
     */
    Outstanding withColumnRenamed(String oldColumnName, String newColumnName) {
      return new Outstanding(tableName, indexName,
        columnNames.stream().map(column -> column.equalsIgnoreCase(oldColumnName) ? newColumnName : column).collect(Collectors.toList()),
        physicallyPresent);
    }
  }
}
