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

package org.alfasoftware.morf.upgrade.upgrade;

import static org.alfasoftware.morf.metadata.SchemaUtils.column;
import static org.alfasoftware.morf.metadata.SchemaUtils.index;
import static org.alfasoftware.morf.metadata.SchemaUtils.table;

import org.alfasoftware.morf.metadata.DataType;
import org.alfasoftware.morf.upgrade.DataEditor;
import org.alfasoftware.morf.upgrade.ExclusiveExecution;
import org.alfasoftware.morf.upgrade.SchemaEditor;
import org.alfasoftware.morf.upgrade.Sequence;
import org.alfasoftware.morf.upgrade.UUID;
import org.alfasoftware.morf.upgrade.UpgradeStep;
import org.alfasoftware.morf.upgrade.Version;

/**
 * Creates the DeferredIndexes table, which holds the deferred indexes that are still to be built.
 * The table starts empty: indexes built before this step are ordinary indexes.
 *
 * <p>The step runs on its own in a graph-based upgrade, so that every later step can record deferred indexes in the
 * table, whatever its dependencies say: steps record them without depending on the table, and the dependencies of
 * some steps come from annotations, or miss changes made by a schema change adaptor. It only matters in the one
 * upgrade that creates the table.</p>
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
@Version("2.36.2")
@Sequence(1797435311)
@UUID("fd1bd6a6-bb53-4e49-9733-9392c4f9a3c6")
@ExclusiveExecution
class CreateDeferredIndexes implements UpgradeStep {

  /**
   * @see org.alfasoftware.morf.upgrade.UpgradeStep#getJiraId()
   */
  @Override
  public String getJiraId() {
    return "MORF-141";
  }


  /**
   * @see org.alfasoftware.morf.upgrade.UpgradeStep#getDescription()
   */
  @Override
  public String getDescription() {
    return "Create the DeferredIndexes table for deferred index creation";
  }


  /**
   * @see org.alfasoftware.morf.upgrade.UpgradeStep#execute(org.alfasoftware.morf.upgrade.SchemaEditor, org.alfasoftware.morf.upgrade.DataEditor)
   */
  @Override
  public void execute(SchemaEditor schema, DataEditor data) {
    // The definition is repeated here rather than taken from DatabaseUpgradeTableContribution,
    // so that this step keeps creating the original layout if the table changes in a later step.
    schema.addTable(table("DeferredIndexes")
      .columns(
        column("id", DataType.BIG_INTEGER).primaryKey(),
        column("tableName", DataType.STRING, 60),
        column("indexName", DataType.STRING, 60),
        column("indexUnique", DataType.BOOLEAN),
        // 1300 is the widest STRING that works on Oracle under any national character set: NVARCHAR2 holds at most
        // 4000 bytes, which is 1333 characters with UTF8. It fits 32 index columns (the most Oracle and PostgreSQL allow)
        // with names of up to 39 characters.
        column("indexColumns", DataType.STRING, 1300),
        column("status", DataType.STRING, 10),
        column("attempts", DataType.INTEGER),
        column("createdTime", DataType.DECIMAL, 14),
        column("lastAttemptTime", DataType.DECIMAL, 14).nullable(),
        column("lastError", DataType.STRING, 1300).nullable() // as wide as indexColumns, for the same reason
      )
      .indexes(
        index("DeferredIdx_1").unique().columns("tableName", "indexName")
      ));
  }
}
