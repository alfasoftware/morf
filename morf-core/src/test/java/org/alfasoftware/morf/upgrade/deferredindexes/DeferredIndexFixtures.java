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

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;

import javax.sql.DataSource;

/**
 * Registry rows for tests outside this package.
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
public final class DeferredIndexFixtures {

  /**
   * @param tableName the table.
   * @param indexName the index.
   * @param columnNames the indexed columns.
   * @return a PENDING, non-unique row with no attempts.
   */
  public DeferredIndex outstanding(String tableName, String indexName, String... columnNames) {
    return new DeferredIndex(1L, tableName, indexName, false, List.of(columnNames), DeferredIndexStatus.PENDING, 0, 0L, null, null);
  }


  /**
   * @param dataSourcesUsed receives the data source of each read.
   * @param rows the registry rows every read returns.
   * @return a registry reader that reads the rows, whatever the data source, and records the data sources it is given.
   */
  public DeferredIndexRegistryReader reader(List<DataSource> dataSourcesUsed, DeferredIndex... rows) {
    DeferredIndexesDAO dao = mock(DeferredIndexesDAO.class);
    when(dao.findAll()).thenReturn(List.of(rows));
    return new DeferredIndexRegistryReader(dataSource -> {
      dataSourcesUsed.add(dataSource);
      return dao;
    });
  }
}
