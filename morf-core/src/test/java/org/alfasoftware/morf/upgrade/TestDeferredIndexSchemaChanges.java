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

package org.alfasoftware.morf.upgrade;

import static org.alfasoftware.morf.metadata.SchemaUtils.column;
import static org.alfasoftware.morf.metadata.SchemaUtils.idColumn;
import static org.alfasoftware.morf.metadata.SchemaUtils.index;
import static org.alfasoftware.morf.metadata.SchemaUtils.schema;
import static org.alfasoftware.morf.metadata.SchemaUtils.table;
import static org.alfasoftware.morf.metadata.SchemaUtils.versionColumn;
import static org.alfasoftware.morf.upgrade.db.DatabaseUpgradeTableContribution.deferredIndexesTable;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.startsWith;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.alfasoftware.morf.jdbc.SqlDialect;
import org.alfasoftware.morf.metadata.Column;
import org.alfasoftware.morf.metadata.DataType;
import org.alfasoftware.morf.metadata.Index;
import org.alfasoftware.morf.metadata.Schema;
import org.alfasoftware.morf.metadata.Table;
import org.alfasoftware.morf.sql.Statement;
import org.alfasoftware.morf.upgrade.deferredindexes.DeferredIndex;
import org.alfasoftware.morf.upgrade.deferredindexes.DeferredIndexFixtures;
import org.alfasoftware.morf.upgrade.deferredindexes.DeferredIndexSession;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

/**
 * Tests how {@link AbstractSchemaChangeVisitor} turns schema changes into DDL and registry DML for deferred and
 * outstanding indexes, through {@link InlineTableUpgrader}.
 *
 * <p>The schema holds the outstanding index {@code Customer_2} as the upgrade sees it (virtualised); the session says
 * whether it is in the database.</p>
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
public class TestDeferredIndexSchemaChanges {

  private static final Column SURNAME = column("surname", DataType.STRING, 20);
  private static final Column POSTCODE = column("postcode", DataType.STRING, 10).nullable();

  private final UpgradeConfigAndContext config = new UpgradeConfigAndContext();
  private final SqlDialect dialect = mock(SqlDialect.class);
  private final SqlStatementWriter writer = mock(SqlStatementWriter.class);
  private final DeferredIndexSession session = new DeferredIndexSession();
  private final DeferredIndexFixtures fixtures = new DeferredIndexFixtures();


  /**
   * The dialect supports deferred index creation unless a test says otherwise.
   */
  @Before
  public void setUp() {
    when(dialect.supportsDeferredIndexCreation()).thenReturn(true);
  }


  // ---------------------------------------------------------------- declarations

  /**
   * A deferred addIndex inserts a PENDING row instead of building the index.
   */
  @Test
  public void testDeferredAddIndexRecordedNotBuilt() {
    // given
    InlineTableUpgrader upgrader = upgrader(schemaWith(customer()));

    // when
    upgrader.visit(new AddIndex("Customer", index("Customer_3").deferred().columns("postcode")));

    // then
    verify(dialect, never()).addIndexStatements(any(Table.class), any(Index.class));
    assertThat(registryDml(), contains(allOf(startsWith("SQL INSERT INTO [DeferredIndexes]"), containsString("Customer_3"))));
  }


  /**
   * An ordinary addIndex builds the index and writes no row.
   */
  @Test
  public void testImmediateAddIndexBuilt() {
    // given
    InlineTableUpgrader upgrader = upgrader(schemaWith(customer()));

    // when
    upgrader.visit(new AddIndex("Customer", index("Customer_3").columns("postcode")));

    // then
    verify(dialect).addIndexStatements(any(Table.class), indexNamed("Customer_3", "postcode"));
    assertThat(registryDml(), empty());
  }


  /**
   * On a dialect without support a deferred index is built during the upgrade.
   */
  @Test
  public void testDeferredAddIndexBuiltWithoutDialectSupport() {
    // given
    when(dialect.supportsDeferredIndexCreation()).thenReturn(false);
    InlineTableUpgrader upgrader = upgrader(schemaWith(customer()));

    // when
    upgrader.visit(new AddIndex("Customer", index("Customer_3").deferred().columns("postcode")));

    // then
    verify(dialect).addIndexStatements(any(Table.class), any(Index.class));
    assertThat(registryDml(), empty());
  }


  /**
   * Before the registry table exists, for example in a step ordered before the one that creates it, a deferred index
   * is built during the upgrade.
   */
  @Test
  public void testDeferredAddIndexBuiltWithoutRegistryTable() {
    // given
    InlineTableUpgrader upgrader = upgrader(schema(customer()));

    // when
    upgrader.visit(new AddIndex("Customer", index("Customer_3").deferred().columns("postcode")));

    // then
    verify(dialect).addIndexStatements(any(Table.class), any(Index.class));
    assertThat(registryDml(), empty());
  }


  /**
   * A deferred index matching an ignored _PRF index renames it, as for any index, and writes no row.
   */
  @Test
  public void testDeferredAddIndexMatchingPrfIndexRenamed() {
    // given
    config.setIgnoredIndexes(Map.of("Customer", List.of(index("Customer_PRF1").columns("postcode"))));
    InlineTableUpgrader upgrader = upgrader(schemaWith(customer()));

    // when
    upgrader.visit(new AddIndex("Customer", index("Customer_3").deferred().columns("postcode")));

    // then
    verify(dialect).renameIndexStatements(any(Table.class), eq("Customer_PRF1"), eq("Customer_3"));
    verify(dialect, never()).addIndexStatements(any(Table.class), any(Index.class));
    assertThat(registryDml(), empty());
  }


  /**
   * A new table is empty, so its indexes are built with it even when declared deferred.
   */
  @Test
  public void testAddTableIgnoresDeferredFlag() {
    // given
    Table product = table("Product").columns(idColumn(), versionColumn(), column("code", DataType.STRING, 10)).indexes(index("Product_1").deferred().columns("code"));
    InlineTableUpgrader upgrader = upgrader(schemaWith(customer()));

    // when
    upgrader.visit(new AddTable(product));

    // then
    verify(dialect).tableDeploymentStatements(product);
    assertThat(registryDml(), empty());
  }


  /**
   * Changing a built index into a deferred one drops the old index and inserts a row for the new one.
   */
  @Test
  public void testChangeIndexToDeferred() {
    // given
    InlineTableUpgrader upgrader = upgrader(schemaWith(customer()));

    // when
    upgrader.visit(new ChangeIndex("Customer", index("Customer_1").columns("surname"), index("Customer_1").deferred().columns("surname", "postcode")));

    // then
    verify(dialect).indexDropStatements(any(Table.class), indexNamed("Customer_1", "surname"));
    verify(dialect, never()).addIndexStatements(any(Table.class), any(Index.class));
    assertThat(registryDml(), contains(allOf(startsWith("SQL INSERT INTO [DeferredIndexes]"), containsString("Customer_1"))));
  }


  // ---------------------------------------------------------------- outstanding indexes

  /**
   * Changing an outstanding index that is not built deletes its row and drops nothing; the new index is handled as a
   * new declaration (here an ordinary one, so it is built).
   */
  @Test
  public void testChangeOutstandingAbsentIndex() {
    // given
    session.prime(outstandingRow("Customer_2", "postcode"), false);
    InlineTableUpgrader upgrader = upgrader(schemaWith(customer()));

    // when
    upgrader.visit(new ChangeIndex("Customer", index("Customer_2").columns("postcode"), index("Customer_2").columns("postcode", "surname")));

    // then
    verify(dialect, never()).indexDropStatements(any(Table.class), any(Index.class));
    verify(dialect).addIndexStatements(any(Table.class), indexNamed("Customer_2", "postcode", "surname"));
    assertThat(registryDml(), contains(allOf(startsWith("SQL DELETE FROM [DeferredIndexes]"), containsString("CUSTOMER_2"))));
  }


  /**
   * Removing an outstanding index that is not built deletes its row and drops nothing.
   */
  @Test
  public void testRemoveOutstandingAbsentIndex() {
    // given
    session.prime(outstandingRow("Customer_2", "postcode"), false);
    InlineTableUpgrader upgrader = upgrader(schemaWith(customer()));

    // when
    upgrader.visit(new RemoveIndex("Customer", index("Customer_2").columns("postcode")));

    // then
    verify(dialect, never()).indexDropStatements(any(Table.class), any(Index.class));
    assertThat(registryDml(), contains(startsWith("SQL DELETE FROM [DeferredIndexes]")));
  }


  /**
   * Removing an outstanding index that is in the database (built, but its row not yet deleted) drops it and deletes its row.
   */
  @Test
  public void testRemoveOutstandingPresentIndex() {
    // given
    session.prime(outstandingRow("Customer_2", "postcode"), true);
    InlineTableUpgrader upgrader = upgrader(schemaWith(customer()));

    // when
    upgrader.visit(new RemoveIndex("Customer", index("Customer_2").columns("postcode")));

    // then
    verify(dialect).indexDropStatements(any(Table.class), indexNamed("Customer_2", "postcode"));
    assertThat(registryDml(), contains(startsWith("SQL DELETE FROM [DeferredIndexes]")));
  }


  /**
   * Renaming an outstanding index that is not built updates its row and renames nothing.
   */
  @Test
  public void testRenameOutstandingAbsentIndex() {
    // given
    session.prime(outstandingRow("Customer_2", "postcode"), false);
    InlineTableUpgrader upgrader = upgrader(schemaWith(customer()));

    // when
    upgrader.visit(new RenameIndex("Customer", "Customer_2", "Customer_9"));

    // then
    verify(dialect, never()).renameIndexStatements(any(Table.class), anyString(), anyString());
    assertThat(registryDml(), contains(allOf(startsWith("SQL UPDATE [DeferredIndexes]"), containsString("Customer_9"))));
  }


  /**
   * Renaming an outstanding index that is in the database renames it and updates its row.
   */
  @Test
  public void testRenameOutstandingPresentIndex() {
    // given
    session.prime(outstandingRow("Customer_2", "postcode"), true);
    InlineTableUpgrader upgrader = upgrader(schemaWith(customer()));

    // when
    upgrader.visit(new RenameIndex("Customer", "Customer_2", "Customer_9"));

    // then
    verify(dialect).renameIndexStatements(any(Table.class), eq("Customer_2"), eq("Customer_9"));
    assertThat(registryDml(), contains(startsWith("SQL UPDATE [DeferredIndexes]")));
  }


  /**
   * Removing a column an outstanding index uses deletes its row; the dialect never sees the index, and the later
   * removal of the index from the schema drops nothing.
   */
  @Test
  public void testRemoveColumnUsedByOutstandingIndex() {
    // given
    session.prime(outstandingRow("Customer_2", "postcode"), false);
    InlineTableUpgrader upgrader = upgrader(schemaWith(customer()));

    // when
    upgrader.visit(new RemoveColumn("Customer", POSTCODE));
    upgrader.visit(new RemoveIndex("Customer", index("Customer_2").columns("postcode")));

    // then
    ArgumentCaptor<Table> table = ArgumentCaptor.forClass(Table.class);
    verify(dialect).alterTableDropColumnStatements(table.capture(), eq(POSTCODE));
    assertEquals(List.of("Customer_1"), indexNames(table.getValue()));
    verify(dialect, never()).indexDropStatements(any(Table.class), any(Index.class));
    assertThat(registryDml().get(0), startsWith("SQL DELETE FROM [DeferredIndexes]"));
  }


  /**
   * Renaming a column an outstanding index uses updates the columns in its row; the dialect never sees the index.
   */
  @Test
  public void testRenameColumnUsedByOutstandingIndex() {
    // given
    session.prime(outstandingRow("Customer_2", "postcode"), false);
    InlineTableUpgrader upgrader = upgrader(schemaWith(customer()));
    Column zip = column("zip", DataType.STRING, 10).nullable();

    // when
    upgrader.visit(new ChangeColumn("Customer", POSTCODE, zip));

    // then
    ArgumentCaptor<Table> table = ArgumentCaptor.forClass(Table.class);
    verify(dialect).alterTableChangeColumnStatements(table.capture(), eq(POSTCODE), eq(zip));
    assertEquals(List.of("Customer_1"), indexNames(table.getValue()));
    assertThat(registryDml(), contains(allOf(startsWith("SQL UPDATE [DeferredIndexes]"), containsString("zip"))));
  }


  /**
   * Changing the width of a column an outstanding index uses changes no row, and the dialect never sees the index, so a
   * dialect that rebuilds the indexes of a changed column cannot reference it.
   */
  @Test
  public void testChangeColumnTypeUnderOutstandingIndex() {
    // given
    session.prime(outstandingRow("Customer_2", "postcode"), false);
    InlineTableUpgrader upgrader = upgrader(schemaWith(customer()));
    Column widerPostcode = column("postcode", DataType.STRING, 20).nullable();

    // when
    upgrader.visit(new ChangeColumn("Customer", POSTCODE, widerPostcode));

    // then
    ArgumentCaptor<Table> table = ArgumentCaptor.forClass(Table.class);
    verify(dialect).alterTableChangeColumnStatements(table.capture(), eq(POSTCODE), eq(widerPostcode));
    assertEquals(List.of("Customer_1"), indexNames(table.getValue()));
    assertThat(registryDml(), empty());
  }


  /**
   * Renaming a table moves the rows of its outstanding indexes; the dialect never sees the indexes that are not built.
   */
  @Test
  public void testRenameTableWithOutstandingIndex() {
    // given
    session.prime(outstandingRow("Customer_2", "postcode"), false);
    InlineTableUpgrader upgrader = upgrader(schemaWith(customer()));

    // when
    upgrader.visit(new RenameTable("Customer", "Client"));

    // then
    ArgumentCaptor<Table> oldTable = ArgumentCaptor.forClass(Table.class);
    ArgumentCaptor<Table> newTable = ArgumentCaptor.forClass(Table.class);
    verify(dialect).renameTableStatements(oldTable.capture(), newTable.capture());
    assertEquals(List.of("Customer_1"), indexNames(oldTable.getValue()));
    assertEquals(List.of("Customer_1"), indexNames(newTable.getValue()));
    assertThat(registryDml(), contains(allOf(startsWith("SQL UPDATE [DeferredIndexes]"), containsString("Client"))));
  }


  /**
   * Removing a table deletes the rows of all its outstanding indexes.
   */
  @Test
  public void testRemoveTableWithOutstandingIndex() {
    // given
    session.prime(outstandingRow("Customer_2", "postcode"), false);
    InlineTableUpgrader upgrader = upgrader(schemaWith(customer()));

    // when
    upgrader.visit(new RemoveTable(customer()));

    // then
    ArgumentCaptor<Table> table = ArgumentCaptor.forClass(Table.class);
    verify(dialect).dropStatements(table.capture());
    assertEquals(List.of("Customer_1"), indexNames(table.getValue()));
    assertThat(registryDml(), contains(allOf(startsWith("SQL DELETE FROM [DeferredIndexes]"), containsString("CUSTOMER"))));
  }


  // ---------------------------------------------------------------- physical view

  /**
   * Adding a column passes the table without the indexes that are not built.
   */
  @Test
  public void testAddColumnSeesPhysicalTable() {
    // given
    session.prime(outstandingRow("Customer_2", "postcode"), false);
    InlineTableUpgrader upgrader = upgrader(schemaWith(customer()));
    Column email = column("email", DataType.STRING, 50).nullable();

    // when
    upgrader.visit(new AddColumn("Customer", email));

    // then
    ArgumentCaptor<Table> table = ArgumentCaptor.forClass(Table.class);
    verify(dialect).alterTableAddColumnStatements(table.capture(), eq(email));
    assertEquals(List.of("Customer_1"), indexNames(table.getValue()));
    assertEquals(5, table.getValue().columns().size());
  }


  /**
   * Changing the primary key passes the table without the indexes that are not built.
   */
  @Test
  public void testChangePrimaryKeySeesPhysicalTable() {
    // given
    session.prime(outstandingRow("Customer_2", "postcode"), false);
    InlineTableUpgrader upgrader = upgrader(schemaWith(customer()));

    // when
    upgrader.visit(new ChangePrimaryKeyColumns("Customer", List.of("id"), List.of("id", "surname")));

    // then
    ArgumentCaptor<Table> table = ArgumentCaptor.forClass(Table.class);
    verify(dialect).changePrimaryKeyColumns(table.capture(), eq(List.of("id")), eq(List.of("id", "surname")));
    assertEquals(List.of("Customer_1"), indexNames(table.getValue()));
  }


  /**
   * An outstanding index that is in the database stays in the table the dialect sees.
   */
  @Test
  public void testPhysicalTableKeepsPresentOutstandingIndex() {
    // given
    session.prime(outstandingRow("Customer_2", "postcode"), true);
    InlineTableUpgrader upgrader = upgrader(schemaWith(customer()));

    // when
    upgrader.visit(new AnalyseTable("Customer"));

    // then
    ArgumentCaptor<Table> table = ArgumentCaptor.forClass(Table.class);
    verify(dialect).getSqlForAnalyseTable(table.capture());
    assertEquals(List.of("Customer_1", "Customer_2"), indexNames(table.getValue()));
  }


  /**
   * Without outstanding indexes the dialect gets the table from the schema itself.
   */
  @Test
  public void testPhysicalTableIsSameTableWhenNothingOutstanding() {
    // given
    Schema schema = schemaWith(customer());
    InlineTableUpgrader upgrader = upgrader(schema);

    // when
    upgrader.visit(new AnalyseTable("Customer"));

    // then
    ArgumentCaptor<Table> table = ArgumentCaptor.forClass(Table.class);
    verify(dialect).getSqlForAnalyseTable(table.capture());
    assertSame(new AnalyseTable("Customer").apply(schema).getTable("Customer"), table.getValue());
  }


  /**
   * @return an upgrader starting from the schema, with the test's session.
   */
  private InlineTableUpgrader upgrader(Schema schema) {
    return new InlineTableUpgrader(schema, config, dialect, writer, SqlDialect.IdTable.withDeterministicName("idTable"), session);
  }


  /**
   * @return the Customer table with a built index, Customer_1, and an outstanding deferred one, Customer_2.
   */
  private Table customer() {
    return table("Customer")
      .columns(idColumn(), versionColumn(), SURNAME, POSTCODE)
      .indexes(index("Customer_1").columns("surname"), index("Customer_2").deferred().columns("postcode"));
  }


  /**
   * @return a schema with the registry table and the given table.
   */
  private Schema schemaWith(Table table) {
    return schema(deferredIndexesTable(), table);
  }


  /**
   * @return a registry row for an outstanding index on Customer.
   */
  private DeferredIndex outstandingRow(String indexName, String... columns) {
    return fixtures.outstanding("Customer", indexName, columns);
  }


  /**
   * @return the registry DML the visitor generated, as text.
   */
  private List<String> registryDml() {
    ArgumentCaptor<Statement> statements = ArgumentCaptor.forClass(Statement.class);
    verify(dialect, atLeast(0)).convertStatementToSQL(statements.capture(), any(Schema.class), any(Table.class));
    return statements.getAllValues().stream().map(Object::toString).collect(Collectors.toList());
  }


  /**
   * @return a matcher for an index with the name and columns.
   */
  private Index indexNamed(String name, String... columns) {
    return argThat(index -> index != null && index.getName().equals(name) && index.columnNames().equals(List.of(columns)));
  }


  /**
   * @return the names of the indexes of the table.
   */
  private List<String> indexNames(Table table) {
    return table.indexes().stream().map(Index::getName).collect(Collectors.toList());
  }
}
