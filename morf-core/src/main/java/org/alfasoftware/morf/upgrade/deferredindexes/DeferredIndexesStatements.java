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

import static org.alfasoftware.morf.sql.SqlUtils.delete;
import static org.alfasoftware.morf.sql.SqlUtils.field;
import static org.alfasoftware.morf.sql.SqlUtils.insert;
import static org.alfasoftware.morf.sql.SqlUtils.literal;
import static org.alfasoftware.morf.sql.SqlUtils.select;
import static org.alfasoftware.morf.sql.SqlUtils.tableRef;
import static org.alfasoftware.morf.sql.SqlUtils.update;
import static org.alfasoftware.morf.sql.element.Criterion.and;
import static org.alfasoftware.morf.sql.element.Function.upperCase;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.function.LongSupplier;

import org.alfasoftware.morf.metadata.DataType;
import org.alfasoftware.morf.metadata.Index;
import org.alfasoftware.morf.sql.DeleteStatement;
import org.alfasoftware.morf.sql.InsertStatement;
import org.alfasoftware.morf.sql.SelectStatement;
import org.alfasoftware.morf.sql.UpdateStatement;
import org.alfasoftware.morf.sql.element.Criterion;
import org.alfasoftware.morf.sql.element.SqlParameter;
import org.alfasoftware.morf.sql.element.TableReference;
import org.alfasoftware.morf.upgrade.db.DatabaseUpgradeTableContribution;

/**
 * The statements that read and write the DeferredIndexes table, and the mapping of its rows.
 * Table and index names are matched case-insensitively.
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
final class DeferredIndexesStatements {

  /** Width of the lastError column: the widest STRING that works on Oracle (see the DeferredIndexes table definition). */
  static final int LAST_ERROR_WIDTH = 1300;

  private static final String ID = "id";
  private static final String TABLE_NAME = "tableName";
  private static final String INDEX_NAME = "indexName";
  private static final String INDEX_UNIQUE = "indexUnique";
  private static final String INDEX_COLUMNS = "indexColumns";
  private static final String STATUS = "status";
  private static final String ATTEMPTS = "attempts";
  private static final String CREATED_TIME = "createdTime";
  private static final String LAST_ATTEMPT_TIME = "lastAttemptTime";
  private static final String LAST_ERROR = "lastError";

  private final LongSupplier clock;
  private final LongSupplier idGenerator;


  /**
   * Uses the system clock and random positive ids.
   */
  DeferredIndexesStatements() {
    this(System::currentTimeMillis, () -> UUID.randomUUID().getMostSignificantBits() & Long.MAX_VALUE);
  }


  /**
   * @param clock supplies the current time in epoch milliseconds.
   * @param idGenerator supplies the ids of new rows.
   */
  DeferredIndexesStatements(LongSupplier clock, LongSupplier idGenerator) {
    this.clock = clock;
    this.idGenerator = idGenerator;
  }


  /**
   * @return every row, oldest first (ids are random, so they only break ties).
   */
  SelectStatement selectAll() {
    return select().from(table()).orderBy(field(CREATED_TIME), field(ID));
  }


  /**
   * @return the PENDING rows, oldest first.
   */
  SelectStatement selectPending() {
    return select().from(table()).where(field(STATUS).eq(DeferredIndexStatus.PENDING.name())).orderBy(field(CREATED_TIME), field(ID));
  }


  /**
   * @param tableName the table.
   * @param indexName the index.
   * @return the row of the index, if there is one.
   */
  SelectStatement selectOne(String tableName, String indexName) {
    return select().from(table()).where(isIndex(tableName, indexName));
  }


  /**
   * @param tableName the table.
   * @param index the index to record as outstanding.
   * @return an insert of a PENDING row.
   */
  InsertStatement register(String tableName, Index index) {
    return insert().into(table()).values(
      literal(idGenerator.getAsLong()).as(ID),
      literal(tableName).as(TABLE_NAME),
      literal(index.getName()).as(INDEX_NAME),
      literal(index.isUnique()).as(INDEX_UNIQUE),
      literal(String.join(",", index.columnNames())).as(INDEX_COLUMNS),
      literal(DeferredIndexStatus.PENDING.name()).as(STATUS),
      literal(0).as(ATTEMPTS),
      literal(clock.getAsLong()).as(CREATED_TIME));
  }


  /**
   * @param tableName the table.
   * @param indexName the index.
   * @return a delete of the row of the index.
   */
  DeleteStatement deleteIndex(String tableName, String indexName) {
    return delete(table()).where(isIndex(tableName, indexName));
  }


  /**
   * @param tableName the table.
   * @return a delete of the rows of every index on the table.
   */
  DeleteStatement deleteTable(String tableName) {
    return delete(table()).where(isTable(tableName));
  }


  /**
   * @param oldTableName the current table name.
   * @param newTableName the new table name.
   * @return an update moving the rows of the table to its new name.
   */
  UpdateStatement renameTable(String oldTableName, String newTableName) {
    return update(table()).set(literal(newTableName).as(TABLE_NAME)).where(isTable(oldTableName));
  }


  /**
   * @param tableName the table.
   * @param oldIndexName the current index name.
   * @param newIndexName the new index name.
   * @return an update renaming the index in its row.
   */
  UpdateStatement renameIndex(String tableName, String oldIndexName, String newIndexName) {
    return update(table()).set(literal(newIndexName).as(INDEX_NAME)).where(isIndex(tableName, oldIndexName));
  }


  /**
   * @param tableName the table.
   * @param indexName the index.
   * @param columnNames the new indexed columns, in order.
   * @return an update replacing the columns of the index.
   */
  UpdateStatement updateColumns(String tableName, String indexName, List<String> columnNames) {
    return update(table()).set(literal(String.join(",", columnNames)).as(INDEX_COLUMNS)).where(isIndex(tableName, indexName));
  }


  /**
   * Counts a failed build attempt of a PENDING index; a row parked meanwhile, by a run that overlapped this one, is left
   * as it is. The error message is bound to {@link #lastErrorParameter()}, rather than inlined, so that any text fits;
   * pass it through {@link #truncateError(String)}.
   *
   * @param tableName the table.
   * @param indexName the index.
   * @param newStatus PENDING to retry, or PARKED to stop.
   * @return an update recording the attempt.
   */
  UpdateStatement recordFailure(String tableName, String indexName, DeferredIndexStatus newStatus) {
    return update(table())
        .set(
          literal(newStatus.name()).as(STATUS),
          field(ATTEMPTS).plus(literal(1)).as(ATTEMPTS),
          literal(clock.getAsLong()).as(LAST_ATTEMPT_TIME),
          lastErrorParameter().as(LAST_ERROR))
        .where(and(isIndex(tableName, indexName), field(STATUS).eq(DeferredIndexStatus.PENDING.name())));
  }


  /**
   * @param tableName the table.
   * @param indexName the index.
   * @return an update making a PARKED index PENDING again with no attempts; other rows are not changed.
   */
  UpdateStatement unpark(String tableName, String indexName) {
    return update(table())
        .set(
          literal(DeferredIndexStatus.PENDING.name()).as(STATUS),
          literal(0).as(ATTEMPTS))
        .where(and(isIndex(tableName, indexName), field(STATUS).eq(DeferredIndexStatus.PARKED.name())));
  }


  /**
   * @param resultSet positioned on a row of the table.
   * @return the row.
   * @throws SQLException if the row cannot be read.
   */
  DeferredIndex map(ResultSet resultSet) throws SQLException {
    String tableName = resultSet.getString(TABLE_NAME);
    String indexName = resultSet.getString(INDEX_NAME);
    DeferredIndexStatus status = status(tableName, indexName, resultSet.getString(STATUS));
    long lastAttemptTime = resultSet.getLong(LAST_ATTEMPT_TIME);
    Long lastAttempt = resultSet.wasNull() ? null : lastAttemptTime;
    return new DeferredIndex(
      resultSet.getLong(ID),
      tableName,
      indexName,
      resultSet.getBoolean(INDEX_UNIQUE),
      Arrays.asList(resultSet.getString(INDEX_COLUMNS).split(",")),
      status,
      resultSet.getInt(ATTEMPTS),
      resultSet.getLong(CREATED_TIME),
      lastAttempt,
      resultSet.getString(LAST_ERROR));
  }


  /**
   * Reads a status. A value this version does not know (a hand edit, or a status of a later version) is corrupt data:
   * the upgrade stops with a message saying which row to fix, rather than guessing what the row means.
   *
   * @return the status.
   * @throws IllegalStateException if the value is not a status.
   */
  private DeferredIndexStatus status(String tableName, String indexName, String value) {
    return Arrays.stream(DeferredIndexStatus.values())
        .filter(status -> status.name().equals(value))
        .findFirst()
        .orElseThrow(() -> new IllegalStateException("Deferred index [" + tableName + "." + indexName + "] has an unknown status ["
            + value + "] in the " + DatabaseUpgradeTableContribution.DEFERRED_INDEXES_NAME + " table; the status must be one of "
            + Arrays.toString(DeferredIndexStatus.values())));
  }


  /**
   * @return the parameter that carries the error message of {@link #recordFailure(String, String, DeferredIndexStatus)}.
   */
  SqlParameter lastErrorParameter() {
    return SqlParameter.parameter(LAST_ERROR).type(DataType.STRING).width(LAST_ERROR_WIDTH).build();
  }


  /**
   * @param message an error message, or null.
   * @return the message cut to the width of the lastError column, without splitting a character.
   */
  String truncateError(String message) {
    if (message == null || message.length() <= LAST_ERROR_WIDTH) {
      return message;
    }
    int end = Character.isHighSurrogate(message.charAt(LAST_ERROR_WIDTH - 1)) ? LAST_ERROR_WIDTH - 1 : LAST_ERROR_WIDTH;
    return message.substring(0, end);
  }


  /**
   * @return the DeferredIndexes table.
   */
  private TableReference table() {
    return tableRef(DatabaseUpgradeTableContribution.DEFERRED_INDEXES_NAME);
  }


  /**
   * @return a case-insensitive match on the table name.
   */
  private Criterion isTable(String tableName) {
    return upperCase(field(TABLE_NAME)).eq(literal(tableName.toUpperCase(Locale.ROOT)));
  }


  /**
   * @return a case-insensitive match on the table and index names.
   */
  private Criterion isIndex(String tableName, String indexName) {
    return and(isTable(tableName), upperCase(field(INDEX_NAME)).eq(literal(indexName.toUpperCase(Locale.ROOT))));
  }
}
