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

package org.alfasoftware.morf.upgrade.db;

import static java.util.stream.Collectors.toSet;
import static org.alfasoftware.morf.metadata.SchemaUtils.column;
import static org.alfasoftware.morf.metadata.SchemaUtils.index;
import static org.alfasoftware.morf.metadata.SchemaUtils.table;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.util.Set;

import org.alfasoftware.morf.metadata.DataType;
import org.alfasoftware.morf.metadata.SchemaHomology;
import org.alfasoftware.morf.metadata.SchemaHomology.ThrowingDifferenceWriter;
import org.alfasoftware.morf.metadata.Table;
import org.junit.Test;

/**
 * Tests for {@link DatabaseUpgradeTableContribution}.
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
public class TestDatabaseUpgradeTableContribution {

  /**
   * The registry of outstanding deferred indexes is one of the tables Morf contributes.
   */
  @Test
  public void testTablesIncludeDeferredIndexes() {
    // given
    DatabaseUpgradeTableContribution contribution = new DatabaseUpgradeTableContribution();

    // when
    Set<String> names = contribution.tables().stream().map(Table::getName).collect(toSet());

    // then
    assertEquals(Set.of("DeployedViews", "UpgradeAudit", "DeferredIndexes"), names);
  }


  /**
   * Pins the layout of the registry table.
   */
  @Test
  public void testDeferredIndexesTable() {
    // given
    Table expected = table("DeferredIndexes")
      .columns(
        column("id", DataType.BIG_INTEGER).primaryKey(),
        column("tableName", DataType.STRING, 60),
        column("indexName", DataType.STRING, 60),
        column("indexUnique", DataType.BOOLEAN),
        column("indexColumns", DataType.STRING, 1300),
        column("status", DataType.STRING, 10),
        column("attempts", DataType.INTEGER),
        column("createdTime", DataType.DECIMAL, 14),
        column("lastAttemptTime", DataType.DECIMAL, 14).nullable(),
        column("lastError", DataType.STRING, 1300).nullable()
      )
      .indexes(
        index("DeferredIdx_1").unique().columns("tableName", "indexName")
      );

    // when
    Table actual = DatabaseUpgradeTableContribution.deferredIndexesTable();

    // then
    assertEquals("DeferredIndexes", DatabaseUpgradeTableContribution.DEFERRED_INDEXES_NAME);
    assertTrue(new SchemaHomology(new ThrowingDifferenceWriter()).tablesMatch(expected, actual));
  }
}
