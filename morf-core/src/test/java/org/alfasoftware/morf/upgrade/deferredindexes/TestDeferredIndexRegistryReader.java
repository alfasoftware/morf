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

import static org.alfasoftware.morf.metadata.SchemaUtils.column;
import static org.alfasoftware.morf.metadata.SchemaUtils.index;
import static org.alfasoftware.morf.metadata.SchemaUtils.schema;
import static org.alfasoftware.morf.metadata.SchemaUtils.sequence;
import static org.alfasoftware.morf.metadata.SchemaUtils.table;
import static org.alfasoftware.morf.metadata.SchemaUtils.view;
import static org.alfasoftware.morf.sql.SqlUtils.field;
import static org.alfasoftware.morf.sql.SqlUtils.select;
import static org.alfasoftware.morf.sql.SqlUtils.tableRef;
import static org.alfasoftware.morf.upgrade.db.DatabaseUpgradeTableContribution.deferredIndexesTable;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.stream.Collectors;
import java.util.function.Function;

import javax.sql.DataSource;

import org.alfasoftware.morf.metadata.DataType;
import org.alfasoftware.morf.metadata.Index;
import org.alfasoftware.morf.metadata.Schema;
import org.alfasoftware.morf.metadata.Sequence;
import org.alfasoftware.morf.metadata.Table;
import org.junit.Before;
import org.junit.Test;

/**
 * Tests for {@link DeferredIndexRegistryReader}.
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
public class TestDeferredIndexRegistryReader {

  private final DataSource dataSource = mock(DataSource.class);
  private final DeferredIndexesDAO dao = mock(DeferredIndexesDAO.class);
  @SuppressWarnings("unchecked")
  private final Function<DataSource, DeferredIndexesDAO> daoFactory = mock(Function.class);
  private final DeferredIndexRegistryReader reader = new DeferredIndexRegistryReader(daoFactory);


  /**
   * The DAO is built for the data source the upgrade reads the schema from.
   */
  @Before
  public void setUp() {
    when(daoFactory.apply(dataSource)).thenReturn(dao);
  }


  /**
   * Before the registry table exists nothing is read and the schema is unchanged.
   */
  @Test
  public void testNoRegistryTable() {
    // given
    Schema physical = schema(customer());

    // when
    OutstandingDeferredIndexes outstanding = reader.read(physical, dataSource);

    // then
    verify(daoFactory, never()).apply(dataSource);
    assertSame(physical, outstanding.getSourceSchema());
    assertTrue(outstanding.newSession().isEmpty());
  }


  /**
   * An outstanding index that is not built is added to its table, so the upgrade sees the schema as declared.
   */
  @Test
  public void testAbsentIndexAddedToSchema() {
    // given
    when(dao.findAll()).thenReturn(List.of(row("Customer", "Customer_2", true, "postcode")));

    // when
    OutstandingDeferredIndexes outstanding = reader.read(schema(deferredIndexesTable(), customer()), dataSource);

    // then
    Table customer = outstanding.getSourceSchema().getTable("Customer");
    assertEquals(List.of("Customer_1", "Customer_2"), indexNames(customer));
    Index added = customer.indexes().get(1);
    assertTrue(added.isUnique());
    assertTrue(added.isDeferred());
    assertEquals(List.of("postcode"), added.columnNames());
    assertTrue(outstanding.newSession().isOutstandingAndAbsent("Customer", "Customer_2"));
    assertTrue(outstanding.getPresentIndexes().isEmpty());
  }


  /**
   * Adding outstanding indexes keeps the views and sequences of the source schema, which the upgrade compares with the
   * target to decide which views to drop and deploy.
   */
  @Test
  public void testViewsAndSequencesKept() {
    // given
    when(dao.findAll()).thenReturn(List.of(row("Customer", "Customer_2", false, "postcode")));
    Schema physicalSchema = schema(
      schema(deferredIndexesTable(), customer()),
      schema(view("CustomerView", select(field("id")).from(tableRef("Customer")))),
      schema(List.<Sequence>of(sequence("CustomerSequence"))));

    // when
    Schema sourceSchema = reader.read(physicalSchema, dataSource).getSourceSchema();

    // then
    assertEquals(List.of("Customer_1", "Customer_2"), indexNames(sourceSchema.getTable("Customer")));
    assertTrue(sourceSchema.viewExists("CustomerView"));
    assertTrue(sourceSchema.sequenceExists("CustomerSequence"));
  }


  /**
   * An outstanding index that is already in the database is not added again, and counts as present.
   */
  @Test
  public void testPresentIndexKept() {
    // given
    when(dao.findAll()).thenReturn(List.of(row("CUSTOMER", "customer_1", false, "surname")));
    Schema physical = schema(deferredIndexesTable(), customer());

    // when
    OutstandingDeferredIndexes outstanding = reader.read(physical, dataSource);

    // then
    assertSame(physical, outstanding.getSourceSchema());
    DeferredIndexSession session = outstanding.newSession();
    assertTrue(session.isOutstanding("Customer", "Customer_1"));
    assertFalse(session.isOutstandingAndAbsent("Customer", "Customer_1"));
    assertEquals(List.of("customer_1"), outstanding.getPresentIndexes().stream().map(DeferredIndex::getIndexName).collect(Collectors.toList()));
  }


  /**
   * A row for a table that is no longer in the schema is ignored.
   */
  @Test
  public void testRowForMissingTableIgnored() {
    // given
    when(dao.findAll()).thenReturn(List.of(row("Product", "Product_1", false, "code")));
    Schema physical = schema(deferredIndexesTable(), customer());

    // when
    OutstandingDeferredIndexes outstanding = reader.read(physical, dataSource);

    // then
    assertSame(physical, outstanding.getSourceSchema());
    assertTrue(outstanding.newSession().isEmpty());
  }


  /**
   * A row for an index on a column the table no longer has is ignored: the index can never be built.
   */
  @Test
  public void testRowForMissingColumnIgnored() {
    // given
    when(dao.findAll()).thenReturn(List.of(row("Customer", "Customer_2", false, "email")));
    Schema physical = schema(deferredIndexesTable(), customer());

    // when
    OutstandingDeferredIndexes outstanding = reader.read(physical, dataSource);

    // then
    assertSame(physical, outstanding.getSourceSchema());
    assertTrue(outstanding.newSession().isEmpty());
  }


  /**
   * Each walk of the upgrade gets its own session: changes to one do not show in another.
   */
  @Test
  public void testNewSessionIsIndependent() {
    // given
    when(dao.findAll()).thenReturn(List.of(row("Customer", "Customer_2", false, "postcode")));
    OutstandingDeferredIndexes outstanding = reader.read(schema(deferredIndexesTable(), customer()), dataSource);
    DeferredIndexSession first = outstanding.newSession();

    // when
    first.unregister("Customer", "Customer_2");

    // then
    assertFalse(first.isOutstanding("Customer", "Customer_2"));
    assertTrue(outstanding.newSession().isOutstanding("Customer", "Customer_2"));
  }


  /**
   * @return the Customer table, with the built index Customer_1.
   */
  private Table customer() {
    return table("Customer")
      .columns(column("surname", DataType.STRING, 20), column("postcode", DataType.STRING, 10).nullable())
      .indexes(index("Customer_1").columns("surname"));
  }


  /**
   * @return a PENDING registry row.
   */
  private DeferredIndex row(String table, String index, boolean unique, String... columns) {
    return new DeferredIndex(1L, table, index, unique, List.of(columns), DeferredIndexStatus.PENDING, 0, 0L, null, null);
  }


  /**
   * @return the names of the indexes of the table.
   */
  private List<String> indexNames(Table table) {
    return table.indexes().stream().map(Index::getName).collect(Collectors.toList());
  }
}
