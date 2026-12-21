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
import static org.alfasoftware.morf.upgrade.db.DatabaseUpgradeTableContribution.deferredIndexesTable;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import org.alfasoftware.morf.guicesupport.InjectMembersRule;
import org.alfasoftware.morf.jdbc.ConnectionResources;
import org.alfasoftware.morf.jdbc.SqlDialect;
import org.alfasoftware.morf.jdbc.SqlScriptExecutorProvider;
import org.alfasoftware.morf.metadata.SchemaUtils;
import org.alfasoftware.morf.sql.DeleteStatement;
import org.alfasoftware.morf.sql.InsertStatement;
import org.alfasoftware.morf.sql.UpdateStatement;
import org.alfasoftware.morf.testing.DatabaseSchemaManager;
import org.alfasoftware.morf.testing.DatabaseSchemaManager.TruncationBehavior;
import org.alfasoftware.morf.testing.TestingDataSourceModule;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.MethodRule;

import com.google.common.base.Strings;
import com.google.inject.Inject;

/**
 * Runs the registry statements of {@link DeferredIndexesStatements} through {@link DeferredIndexesDAO}
 * against the test database.
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
public class TestDeferredIndexesDAO {

  private static final long NOW = 1_700_000_000_000L;

  @Rule
  public MethodRule injectorRule = new InjectMembersRule(new TestingDataSourceModule());

  @Inject
  private SqlScriptExecutorProvider sqlScriptExecutorProvider;

  @Inject
  private DatabaseSchemaManager schemaManager;

  @Inject
  private ConnectionResources connectionResources;

  private final AtomicLong ids = new AtomicLong();
  private DeferredIndexesStatements statements;
  private DeferredIndexesDAO dao;
  private SqlDialect dialect;


  /**
   * Deploys an empty registry table and builds the DAO with a fixed clock and sequential ids.
   */
  @Before
  public void setUp() {
    schemaManager.dropAllTables();
    schemaManager.mutateToSupportSchema(SchemaUtils.schema(deferredIndexesTable()), TruncationBehavior.ALWAYS);
    dialect = connectionResources.sqlDialect();
    statements = new DeferredIndexesStatements(() -> NOW, ids::incrementAndGet);
    dao = new DeferredIndexesDAO(sqlScriptExecutorProvider, dialect, statements);
  }


  /**
   * Forgets the cached schema, which the tests changed.
   */
  @After
  public void tearDown() {
    schemaManager.invalidateCache();
  }


  /**
   * A registered index is read back as PENDING, with no attempts, in registration order.
   */
  @Test
  public void testRegisterAndFindAll() {
    // given
    execute(statements.register("Customer", index("Customer_1").unique().columns("surname", "postcode")));
    execute(statements.register("Product", index("Product_1").columns("code")));

    // when
    List<DeferredIndex> all = dao.findAll();

    // then
    assertEquals(2, all.size());
    DeferredIndex first = all.get(0);
    assertEquals(1L, first.getId());
    assertEquals("Customer", first.getTableName());
    assertEquals("Customer_1", first.getIndexName());
    assertTrue(first.isUnique());
    assertEquals(List.of("surname", "postcode"), first.getColumnNames());
    assertEquals(DeferredIndexStatus.PENDING, first.getStatus());
    assertEquals(0, first.getAttempts());
    assertEquals(NOW, first.getCreatedTime());
    assertEquals(Optional.empty(), first.getLastAttemptTime());
    assertEquals(Optional.empty(), first.getLastError());
    assertEquals("Product_1", all.get(1).getIndexName());
    assertFalse(all.get(1).isUnique());
  }


  /**
   * Table and index names match whatever their case.
   */
  @Test
  public void testFindIsCaseInsensitive() {
    // given
    execute(statements.register("Customer", index("Customer_1").columns("surname")));

    // when
    Optional<DeferredIndex> found = dao.find("CUSTOMER", "customer_1");

    // then
    assertEquals("Customer_1", found.get().getIndexName());
  }


  /**
   * Looking up an index that is not registered finds nothing.
   */
  @Test
  public void testFindMissingIndex() {
    // given
    execute(statements.register("Customer", index("Customer_1").columns("surname")));

    // when
    Optional<DeferredIndex> found = dao.find("Customer", "Customer_2");

    // then
    assertFalse(found.isPresent());
  }


  /**
   * Only PENDING rows are offered for building.
   */
  @Test
  public void testFindPendingExcludesParked() {
    // given
    execute(statements.register("Customer", index("Customer_1").columns("surname")));
    execute(statements.register("Customer", index("Customer_2").columns("postcode")));
    dao.recordFailure("Customer", "Customer_1", DeferredIndexStatus.PARKED, "duplicate keys");

    // when
    List<DeferredIndex> pending = dao.findPending();

    // then
    assertEquals(List.of("Customer_2"), indexNames(pending));
  }


  /**
   * Deleting an index removes only its row, whatever the case of the names.
   */
  @Test
  public void testDeleteIndex() {
    // given
    execute(statements.register("Customer", index("Customer_1").columns("surname")));
    execute(statements.register("Customer", index("Customer_2").columns("postcode")));

    // when
    dao.delete("CUSTOMER", "CUSTOMER_1");

    // then
    assertEquals(List.of("Customer_2"), indexNames(dao.findAll()));
  }


  /**
   * Removing a table removes the rows of all its indexes and no others.
   */
  @Test
  public void testDeleteTable() {
    // given
    execute(statements.register("Customer", index("Customer_1").columns("surname")));
    execute(statements.register("Customer", index("Customer_2").columns("postcode")));
    execute(statements.register("Product", index("Product_1").columns("code")));

    // when
    execute(statements.deleteTable("customer"));

    // then
    assertEquals(List.of("Product_1"), indexNames(dao.findAll()));
  }


  /**
   * Renaming a table moves the rows of its indexes to the new name.
   */
  @Test
  public void testRenameTable() {
    // given
    execute(statements.register("Customer", index("Customer_1").columns("surname")));
    execute(statements.register("Product", index("Product_1").columns("code")));

    // when
    execute(statements.renameTable("CUSTOMER", "Client"));

    // then
    assertEquals("Client", dao.find("Client", "Customer_1").get().getTableName());
    assertEquals("Product", dao.find("Product", "Product_1").get().getTableName());
  }


  /**
   * Renaming an index updates its row.
   */
  @Test
  public void testRenameIndex() {
    // given
    execute(statements.register("Customer", index("Customer_1").columns("surname")));

    // when
    execute(statements.renameIndex("customer", "CUSTOMER_1", "Customer_9"));

    // then
    assertEquals(List.of("Customer_9"), indexNames(dao.findAll()));
  }


  /**
   * The columns of an outstanding index can be replaced, for example after a column rename.
   */
  @Test
  public void testUpdateColumns() {
    // given
    execute(statements.register("Customer", index("Customer_1").columns("surname", "postcode")));

    // when
    execute(statements.updateColumns("Customer", "Customer_1", List.of("familyName", "postcode")));

    // then
    assertEquals(List.of("familyName", "postcode"), dao.find("Customer", "Customer_1").get().getColumnNames());
  }


  /**
   * A failure is counted and recorded with its time and message.
   */
  @Test
  public void testRecordFailure() {
    // given
    execute(statements.register("Customer", index("Customer_1").columns("surname")));

    // when
    dao.recordFailure("Customer", "Customer_1", DeferredIndexStatus.PENDING, "lock timeout");
    dao.recordFailure("Customer", "Customer_1", DeferredIndexStatus.PARKED, "duplicate keys");

    // then
    DeferredIndex row = dao.find("Customer", "Customer_1").get();
    assertEquals(DeferredIndexStatus.PARKED, row.getStatus());
    assertEquals(2, row.getAttempts());
    assertEquals(Optional.of(NOW), row.getLastAttemptTime());
    assertEquals(Optional.of("duplicate keys"), row.getLastError());
  }


  /**
   * A failure recorded by an overlapping run that read the row before it was parked leaves it parked.
   */
  @Test
  public void testRecordFailureLeavesParkedIndexParked() {
    // given
    execute(statements.register("Customer", index("Customer_1").columns("surname")));
    dao.recordFailure("Customer", "Customer_1", DeferredIndexStatus.PARKED, "duplicate keys");

    // when
    dao.recordFailure("Customer", "Customer_1", DeferredIndexStatus.PENDING, "lock timeout");

    // then
    DeferredIndex row = dao.find("Customer", "Customer_1").get();
    assertEquals(DeferredIndexStatus.PARKED, row.getStatus());
    assertEquals(1, row.getAttempts());
    assertEquals(Optional.of("duplicate keys"), row.getLastError());
  }


  /**
   * Outstanding indexes are read oldest first, whatever their ids, which are random outside tests.
   */
  @Test
  public void testFindAllOldestFirst() {
    // given
    AtomicLong times = new AtomicLong(NOW);
    DeferredIndexesStatements descendingIds = new DeferredIndexesStatements(times::incrementAndGet, () -> 100 - ids.incrementAndGet());
    execute(descendingIds.register("Customer", index("Customer_1").columns("surname")));
    execute(descendingIds.register("Product", index("Product_1").columns("code")));
    execute(descendingIds.register("Agreement", index("Agreement_1").columns("reference")));

    // when
    List<DeferredIndex> all = dao.findAll();

    // then
    assertEquals(List.of("Customer_1", "Product_1", "Agreement_1"), indexNames(all));
  }


  /**
   * Indexes waiting to be built are read oldest first, whatever their ids.
   */
  @Test
  public void testFindPendingOldestFirst() {
    // given
    AtomicLong times = new AtomicLong(NOW);
    DeferredIndexesStatements descendingIds = new DeferredIndexesStatements(times::incrementAndGet, () -> 100 - ids.incrementAndGet());
    execute(descendingIds.register("Customer", index("Customer_1").columns("surname")));
    execute(descendingIds.register("Product", index("Product_1").columns("code")));

    // when
    List<DeferredIndex> pending = dao.findPending();

    // then
    assertEquals(List.of("Customer_1", "Product_1"), indexNames(pending));
  }


  /**
   * An error message is stored as it is, including quotes, line breaks and non-ASCII characters.
   */
  @Test
  public void testRecordFailureKeepsMessageAsIs() {
    // given
    execute(statements.register("Customer", index("Customer_1").columns("surname")));
    String message = "ERROR: could not create unique index \"Customer_1\"\nDETAIL: Key (surname)=('Zo\u00EB') is duplicated; \\ end";

    // when
    dao.recordFailure("Customer", "Customer_1", DeferredIndexStatus.PARKED, message);

    // then
    assertEquals(Optional.of(message), dao.find("Customer", "Customer_1").get().getLastError());
  }


  /**
   * A long error message is cut to the width of the column.
   */
  @Test
  public void testRecordFailureTruncatesLongMessage() {
    // given
    execute(statements.register("Customer", index("Customer_1").columns("surname")));
    String message = Strings.repeat("0123456789", 500);

    // when
    dao.recordFailure("Customer", "Customer_1", DeferredIndexStatus.PENDING, message);

    // then
    assertEquals(Optional.of(message.substring(0, 2000)), dao.find("Customer", "Customer_1").get().getLastError());
  }


  /**
   * Un-parking makes a parked index buildable again with its attempts reset; the last error is kept.
   */
  @Test
  public void testUnparkParkedIndex() {
    // given
    execute(statements.register("Customer", index("Customer_1").columns("surname")));
    dao.recordFailure("Customer", "Customer_1", DeferredIndexStatus.PARKED, "duplicate keys");

    // when
    boolean unparked = dao.unpark("customer", "customer_1");

    // then
    assertTrue(unparked);
    DeferredIndex row = dao.find("Customer", "Customer_1").get();
    assertEquals(DeferredIndexStatus.PENDING, row.getStatus());
    assertEquals(0, row.getAttempts());
    assertEquals(Optional.of("duplicate keys"), row.getLastError());
  }


  /**
   * Un-parking an index that is not parked changes nothing.
   */
  @Test
  public void testUnparkPendingIndex() {
    // given
    execute(statements.register("Customer", index("Customer_1").columns("surname")));
    dao.recordFailure("Customer", "Customer_1", DeferredIndexStatus.PENDING, "lock timeout");

    // when
    boolean unparked = dao.unpark("Customer", "Customer_1");

    // then
    assertFalse(unparked);
    assertEquals(1, dao.find("Customer", "Customer_1").get().getAttempts());
  }


  /**
   * Runs an insert, as the upgrade script would.
   */
  private void execute(InsertStatement statement) {
    sqlScriptExecutorProvider.get().execute(dialect.convertStatementToSQL(statement));
  }


  /**
   * Runs an update, as the upgrade script would.
   */
  private void execute(UpdateStatement statement) {
    sqlScriptExecutorProvider.get().execute(dialect.convertStatementToSQL(statement));
  }


  /**
   * Runs a delete, as the upgrade script would.
   */
  private void execute(DeleteStatement statement) {
    sqlScriptExecutorProvider.get().execute(dialect.convertStatementToSQL(statement));
  }


  /**
   * @return the index names of the rows, in order.
   */
  private List<String> indexNames(List<DeferredIndex> rows) {
    return rows.stream().map(DeferredIndex::getIndexName).collect(Collectors.toList());
  }
}
