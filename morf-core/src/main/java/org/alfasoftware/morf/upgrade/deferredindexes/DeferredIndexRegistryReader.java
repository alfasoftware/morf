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
import java.util.List;
import java.util.function.Function;

import javax.sql.DataSource;

import org.alfasoftware.morf.jdbc.ConnectionResources;
import org.alfasoftware.morf.metadata.Schema;
import org.alfasoftware.morf.metadata.SchemaUtils;
import org.alfasoftware.morf.metadata.Table;
import org.alfasoftware.morf.upgrade.AddIndex;
import org.alfasoftware.morf.upgrade.db.DatabaseUpgradeTableContribution;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;

/**
 * Reads the outstanding deferred indexes of a schema when an upgrade starts.
 *
 * <p>The registry is read whether or not deferred index creation is enabled, so that switching the feature off never
 * strands outstanding indexes. Each outstanding index that is not built is added to the source schema: the schema then
 * matches what earlier upgrades declared, and schema validation passes while the index waits to be built.</p>
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
public class DeferredIndexRegistryReader {

  private static final Log log = LogFactory.getLog(DeferredIndexRegistryReader.class);

  private final Function<DataSource, DeferredIndexesDAO> daoFactory;


  /**
   * @param connectionResources the connection resources of the schema being upgraded; their dialect reads the registry.
   */
  public DeferredIndexRegistryReader(ConnectionResources connectionResources) {
    this(dataSource -> new DeferredIndexesDAO(dataSource, connectionResources.sqlDialect()));
  }


  /**
   * @param daoFactory builds the DAO for the data source the upgrade reads from.
   */
  DeferredIndexRegistryReader(Function<DataSource, DeferredIndexesDAO> daoFactory) {
    this.daoFactory = daoFactory;
  }


  /**
   * @param physicalSchema the schema as read from the database.
   * @param dataSource the data source the upgrade reads from.
   * @return the source schema for the upgrade and its outstanding indexes. Before the registry table exists, the
   *     schema unchanged and no outstanding indexes.
   */
  public OutstandingDeferredIndexes read(Schema physicalSchema, DataSource dataSource) {
    DeferredIndexSession session = new DeferredIndexSession();
    if (!physicalSchema.tableExists(DatabaseUpgradeTableContribution.DEFERRED_INDEXES_NAME)) {
      return new OutstandingDeferredIndexes(physicalSchema, session, List.of());
    }

    Schema sourceSchema = physicalSchema;
    List<DeferredIndex> present = new ArrayList<>();
    int absent = 0;
    for (DeferredIndex row : daoFactory.apply(dataSource).findAll()) {
      if (!sourceSchema.tableExists(row.getTableName())) {
        log.warn("Ignoring outstanding deferred index " + row + ": its table does not exist");
        continue;
      }
      Table table = sourceSchema.getTable(row.getTableName());
      boolean physicallyPresent = table.indexes().stream().anyMatch(index -> index.getName().equalsIgnoreCase(row.getIndexName()));
      if (physicallyPresent) {
        present.add(row);
      } else {
        if (!hasColumns(table, row.getColumnNames())) {
          log.warn("Ignoring outstanding deferred index " + row + ": its table does not have all its columns");
          continue;
        }
        sourceSchema = new AddIndex(table.getName(), row.toIndex()).apply(sourceSchema);
        absent++;
      }
      session.prime(row, physicallyPresent);
    }

    if (!session.isEmpty()) {
      log.info("Deferred indexes outstanding as the upgrade starts: " + (absent + present.size()) + ", of which " + absent
          + " not built yet (taken as present for the upgrade) and " + present.size() + " in the database (built, invalid or being built)");
    }
    return new OutstandingDeferredIndexes(absent == 0 ? physicalSchema : withViews(sourceSchema, physicalSchema), session, present);
  }


  /**
   * Adding an index keeps the tables and sequences of a schema but not its views, which the upgrade needs to decide
   * which views to drop and deploy.
   *
   * @return the tables and sequences of the schema, with the views of the physical schema.
   */
  private Schema withViews(Schema schema, Schema physicalSchema) {
    return SchemaUtils.schema(schema, SchemaUtils.schema(physicalSchema.views()));
  }


  /**
   * @return true if the table has every one of the columns.
   */
  private boolean hasColumns(Table table, List<String> columnNames) {
    return columnNames.stream().allMatch(columnName -> table.columns().stream().anyMatch(column -> column.getName().equalsIgnoreCase(columnName)));
  }
}
