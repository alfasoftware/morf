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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.SQLException;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

import javax.sql.DataSource;

import org.alfasoftware.morf.jdbc.ConnectionResources;
import org.alfasoftware.morf.jdbc.IndexBuildProgress;
import org.alfasoftware.morf.jdbc.SqlDialect;
import org.alfasoftware.morf.upgrade.UpgradeConfigAndContext;
import org.junit.Test;

/**
 * Tests for {@link DeferredIndexService}.
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
public class TestDeferredIndexService {

  private final DeferredIndexesDAO dao = mock(DeferredIndexesDAO.class);
  private final DeferredIndexBuilder builder = mock(DeferredIndexBuilder.class);
  private final DeferredIndexProgressReader progressReader = mock(DeferredIndexProgressReader.class);
  private final DeferredIndexService service = new DeferredIndexServiceImpl(dao, builder, progressReader);


  /**
   * There is one build task for each index waiting to be built.
   */
  @Test
  public void testBuildTasks() {
    // given
    when(dao.findPending()).thenReturn(List.of(row("Customer", "Customer_1"), row("Product", "Product_1")));

    // when
    List<DeferredIndexBuildTask> tasks = service.getBuildTasks();

    // then
    assertEquals(List.of("Customer.Customer_1", "Product.Product_1"),
      tasks.stream().map(task -> task.getTableName() + "." + task.getIndexName()).collect(Collectors.toList()));
  }


  /**
   * Running a task builds its index and reports the outcome.
   */
  @Test
  public void testRunTask() {
    // given
    when(dao.findPending()).thenReturn(List.of(row("Customer", "Customer_1")));
    when(builder.build("Customer", "Customer_1")).thenReturn(DeferredIndexBuildOutcome.BUILT);
    DeferredIndexBuildTask task = service.getBuildTasks().get(0);

    // when
    DeferredIndexBuildOutcome outcome = task.run();

    // then
    assertEquals(DeferredIndexBuildOutcome.BUILT, outcome);
    verify(builder).build("Customer", "Customer_1");
  }


  /**
   * The outstanding indexes include the parked ones.
   */
  @Test
  public void testOutstanding() {
    // given
    List<DeferredIndex> rows = List.of(row("Customer", "Customer_1"));
    when(dao.findAll()).thenReturn(rows);

    // when
    List<DeferredIndex> outstanding = service.getOutstanding();

    // then
    assertEquals(rows, outstanding);
  }


  /**
   * Un-parking goes to the registry.
   */
  @Test
  public void testUnpark() {
    // given
    when(dao.unpark("Customer", "Customer_1")).thenReturn(true);

    // when
    boolean unparked = service.unpark("Customer", "Customer_1");

    // then
    assertTrue(unparked);
  }


  /**
   * The progress of a build is read from the database, never stored.
   */
  @Test
  public void testBuildProgress() {
    // given
    IndexBuildProgress progress = new IndexBuildProgress("building index", "1234", null, 0, 0, List.of(), true);
    when(progressReader.read("Customer", "Customer_1")).thenReturn(Optional.of(progress));

    // when
    Optional<IndexBuildProgress> read = service.getBuildProgress("Customer", "Customer_1");

    // then
    assertEquals(Optional.of(progress), read);
  }


  /**
   * The factory builds a service for the schema the connection resources point at.
   */
  @Test
  public void testFactory() {
    // given
    ConnectionResources connectionResources = mock(ConnectionResources.class);
    when(connectionResources.sqlDialect()).thenReturn(mock(SqlDialect.class));

    // when
    DeferredIndexService created = new DeferredIndexService.Factory().create(connectionResources, new UpgradeConfigAndContext());

    // then
    assertTrue(created instanceof DeferredIndexServiceImpl);
    verify(connectionResources).getDataSource();
  }


  /**
   * The factory can be given the data source to work on, for example one whose user owns the tables, instead of the
   * one of the connection resources.
   */
  @Test
  public void testFactoryWithDataSource() throws SQLException {
    // given
    ConnectionResources connectionResources = mock(ConnectionResources.class);
    when(connectionResources.sqlDialect()).thenReturn(mock(SqlDialect.class));
    DataSource dataSource = mock(DataSource.class);
    when(dataSource.getConnection()).thenThrow(new SQLException("Connection refused"));
    DeferredIndexService created = new DeferredIndexService.Factory().create(connectionResources, dataSource, new UpgradeConfigAndContext());

    // when
    assertThrows(RuntimeException.class, created::getOutstanding);

    // then
    verify(dataSource).getConnection();
    verify(connectionResources, never()).getDataSource();
  }


  /**
   * @return a PENDING row.
   */
  private DeferredIndex row(String table, String index) {
    return new DeferredIndex(1L, table, index, false, List.of("c"), DeferredIndexStatus.PENDING, 0, 0L, null, null);
  }
}
