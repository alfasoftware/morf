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
import static org.alfasoftware.morf.metadata.SchemaUtils.table;
import static org.alfasoftware.morf.sql.SqlUtils.field;
import static org.alfasoftware.morf.sql.SqlUtils.insert;
import static org.alfasoftware.morf.sql.SqlUtils.literal;
import static org.alfasoftware.morf.sql.SqlUtils.tableRef;
import static org.alfasoftware.morf.sql.SqlUtils.update;
import static org.alfasoftware.morf.upgrade.db.DatabaseUpgradeTableContribution.deferredIndexesTable;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

import javax.sql.DataSource;

import org.alfasoftware.morf.guicesupport.InjectMembersRule;
import org.alfasoftware.morf.jdbc.ConnectionResources;
import org.alfasoftware.morf.jdbc.SqlDialect;
import org.alfasoftware.morf.jdbc.SqlScriptExecutorProvider;
import org.alfasoftware.morf.metadata.DataType;
import org.alfasoftware.morf.metadata.Index;
import org.alfasoftware.morf.metadata.Table;
import org.alfasoftware.morf.testing.DatabaseSchemaManager;
import org.alfasoftware.morf.testing.DatabaseSchemaManager.TruncationBehavior;
import org.alfasoftware.morf.testing.TestingDataSourceModule;
import org.alfasoftware.morf.upgrade.UpgradeConfigAndContext;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.MethodRule;

import com.google.inject.Inject;

/**
 * Builds deferred indexes through {@link DeferredIndexService} on the test database.
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
public class TestDeferredIndexServiceIntegration {

  private static final Table CUSTOMER = table("Customer").columns(
    column("id", DataType.BIG_INTEGER).primaryKey(),
    column("surname", DataType.STRING, 20),
    column("postcode", DataType.STRING, 10).nullable());

  @Rule
  public MethodRule injectorRule = new InjectMembersRule(new TestingDataSourceModule());

  @Inject
  private SqlScriptExecutorProvider sqlScriptExecutorProvider;

  @Inject
  private DatabaseSchemaManager schemaManager;

  @Inject
  private ConnectionResources connectionResources;

  @Inject
  private DataSource dataSource;

  private final AtomicLong ids = new AtomicLong();
  private final DeferredIndexesStatements statements = new DeferredIndexesStatements(System::currentTimeMillis, ids::incrementAndGet);
  private SqlDialect dialect;
  private DeferredIndexService service;


  /**
   * Deploys the registry and a Customer table with two customers of the same surname.
   */
  @Before
  public void setUp() {
    schemaManager.dropAllTables();
    schemaManager.mutateToSupportSchema(schema(deferredIndexesTable(), CUSTOMER), TruncationBehavior.ALWAYS);
    dialect = connectionResources.sqlDialect();
    insertCustomer(1, "Smith", "A1");
    insertCustomer(2, "Smith", "B2");
    service = new DeferredIndexService.Factory().create(connectionResources, new UpgradeConfigAndContext());
  }


  /**
   * Forgets the cached schema, which the tests changed.
   */
  @After
  public void tearDown() {
    schemaManager.invalidateCache();
  }


  /**
   * A pending index is built by its task and is then no longer outstanding.
   */
  @Test
  public void testBuildTaskBuildsIndex() {
    // given
    register(index("Customer_1").deferred().columns("postcode"));
    List<DeferredIndexBuildTask> tasks = service.getBuildTasks();

    // when
    DeferredIndexBuildOutcome outcome = tasks.get(0).run();

    // then
    assertEquals(1, tasks.size());
    assertEquals(DeferredIndexBuildOutcome.BUILT, outcome);
    assertEquals(Optional.of(true), indexValidity("Customer_1"));
    assertTrue(service.getOutstanding().isEmpty());
  }


  /**
   * An index already in the database only has its row cleared.
   */
  @Test
  public void testIndexAlreadyBuilt() {
    // given
    sqlScriptExecutorProvider.get().execute(dialect.addIndexStatements(CUSTOMER, index("Customer_1").columns("postcode")));
    register(index("Customer_1").deferred().columns("postcode"));

    // when
    DeferredIndexBuildOutcome outcome = service.getBuildTasks().get(0).run();

    // then
    assertEquals(DeferredIndexBuildOutcome.ALREADY_BUILT, outcome);
    assertTrue(service.getOutstanding().isEmpty());
  }


  /**
   * A unique index over duplicate keys is parked at once, with the error, and nothing is left in the database.
   */
  @Test
  public void testDuplicateKeysPark() {
    // given
    register(index("Customer_2").unique().deferred().columns("surname"));

    // when
    DeferredIndexBuildOutcome outcome = service.getBuildTasks().get(0).run();

    // then
    assertEquals(DeferredIndexBuildOutcome.PARKED, outcome);
    DeferredIndex row = service.getOutstanding().get(0);
    assertEquals(DeferredIndexStatus.PARKED, row.getStatus());
    assertEquals(1, row.getAttempts());
    assertTrue(row.getLastError().isPresent());
    assertEquals(Optional.empty(), indexValidity("Customer_2"));
    assertTrue(service.getBuildTasks().isEmpty());
  }


  /**
   * Once the data is fixed, an un-parked index is built.
   */
  @Test
  public void testUnparkAfterFix() {
    // given
    register(index("Customer_2").unique().deferred().columns("surname"));
    service.getBuildTasks().get(0).run();
    sqlScriptExecutorProvider.get().execute(dialect.convertStatementToSQL(
      update(tableRef("Customer")).set(literal("Jones").as("surname")).where(field("id").eq(2))));

    // when
    boolean unparked = service.unpark("Customer", "Customer_2");
    DeferredIndexBuildOutcome outcome = service.getBuildTasks().get(0).run();

    // then
    assertTrue(unparked);
    assertEquals(DeferredIndexBuildOutcome.BUILT, outcome);
    assertEquals(Optional.of(true), indexValidity("Customer_2"));
    assertTrue(service.getOutstanding().isEmpty());
  }


  /**
   * Running a task again after its index was built does nothing.
   */
  @Test
  public void testRunTwice() {
    // given
    register(index("Customer_1").deferred().columns("postcode"));
    DeferredIndexBuildTask task = service.getBuildTasks().get(0);
    task.run();

    // when
    DeferredIndexBuildOutcome outcome = task.run();

    // then
    assertEquals(DeferredIndexBuildOutcome.NOT_PENDING, outcome);
  }


  /**
   * Records the index as outstanding, as an upgrade would.
   */
  private void register(Index index) {
    sqlScriptExecutorProvider.get().execute(dialect.convertStatementToSQL(statements.register("Customer", index)));
  }


  /**
   * Inserts a customer.
   */
  private void insertCustomer(long id, String surname, String postcode) {
    sqlScriptExecutorProvider.get().execute(dialect.convertStatementToSQL(insert().into(tableRef("Customer")).values(
      literal(id).as("id"), literal(surname).as("surname"), literal(postcode).as("postcode"))));
  }


  /**
   * @return whether the index is in the database and usable.
   */
  private Optional<Boolean> indexValidity(String indexName) {
    try (Connection connection = dataSource.getConnection()) {
      return dialect.isIndexValid(connection, "Customer", indexName);
    } catch (SQLException e) {
      throw new IllegalStateException(e);
    }
  }
}
