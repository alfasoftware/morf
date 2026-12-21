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
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.junit.Assume.assumeTrue;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import javax.sql.DataSource;

import org.alfasoftware.morf.guicesupport.InjectMembersRule;
import org.alfasoftware.morf.jdbc.ConnectionResources;
import org.alfasoftware.morf.jdbc.RuntimeSqlException;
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
import org.mockito.InOrder;

import com.google.inject.Inject;

/**
 * Deferred index builds on PostgreSQL: concurrent builds in autocommit, invalid leftovers, and overlapping builds of
 * the same index. Skipped on other databases.
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
public class TestDeferredIndexPostgreSQLIntegration {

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
  private final ExecutorService executor = Executors.newSingleThreadExecutor();
  private SqlDialect dialect;
  private DeferredIndexesDAO dao;


  /**
   * On PostgreSQL only, deploys the registry and a Customer table with two customers of the same surname.
   */
  @Before
  public void setUp() {
    assumeTrue("PostgreSQL only", "PGSQL".equals(connectionResources.getDatabaseType()));
    schemaManager.dropAllTables();
    schemaManager.mutateToSupportSchema(schema(deferredIndexesTable(), CUSTOMER), TruncationBehavior.ALWAYS);
    dialect = connectionResources.sqlDialect();
    dao = new DeferredIndexesDAO(dataSource, dialect);
    insertCustomer(1, "Smith", "A1");
    insertCustomer(2, "Smith", "B2");
  }


  /**
   * Stops the background build, if any, and forgets the cached schema, which the tests changed.
   */
  @After
  public void tearDown() {
    executor.shutdownNow();
    schemaManager.invalidateCache();
  }


  /**
   * A concurrent build cannot run in a transaction: the build switches the connection it borrows to autocommit, and
   * hands it back as it was.
   */
  @Test
  public void testBuildRunsInAutoCommitAndRestoresConnection() throws SQLException {
    // given
    register(index("Customer_1").deferred().columns("postcode"));
    Connection connection = dataSource.getConnection();
    connection.setAutoCommit(false);
    Connection borrowed = spy(connection);
    DataSource lender = mock(DataSource.class);
    when(lender.getConnection()).thenReturn(borrowed);

    // when
    DeferredIndexBuildOutcome outcome = new DeferredIndexBuilder(lender, dialect, dao, 3).build("Customer", "Customer_1");

    // then
    assertEquals(DeferredIndexBuildOutcome.BUILT, outcome);
    assertEquals(Optional.of(true), indexValidity("Customer_1"));
    InOrder order = inOrder(borrowed);
    order.verify(borrowed).setAutoCommit(true);
    order.verify(borrowed).setAutoCommit(false);
    order.verify(borrowed).close();
  }


  /**
   * P15: an invalid index left behind by an earlier build is dropped and the index built again.
   */
  @Test
  public void testInvalidLeftoverIsRebuilt() throws SQLException {
    // given
    Index uniqueSurname = index("Customer_2").unique().deferred().columns("surname");
    failToBuild(uniqueSurname);
    assertEquals(Optional.of(false), indexValidity("Customer_2"));
    sqlScriptExecutorProvider.get().execute(dialect.convertStatementToSQL(
      update(tableRef("Customer")).set(literal("Jones").as("surname")).where(field("id").eq(2))));
    register(uniqueSurname);

    // when
    DeferredIndexBuildOutcome outcome = service().getBuildTasks().get(0).run();

    // then
    assertEquals(DeferredIndexBuildOutcome.BUILT, outcome);
    assertEquals(Optional.of(true), indexValidity("Customer_2"));
    assertTrue(dao.findAll().isEmpty());
  }


  /**
   * N5: while one build of an index is running, another build of the same index reports busy without counting an
   * attempt, no exclusive lock is taken or queued on the table, and other sessions can still write to it. The running
   * build is held in its wait for writers by an open transaction, and completes once that transaction ends.
   */
  @Test(timeout = 120_000)
  public void testOverlappingBuildIsBusy() throws Exception {
    // given
    register(index("Customer_1").deferred().columns("postcode"));
    DeferredIndexService service = service();
    try (Connection writer = dataSource.getConnection()) {
      writer.setAutoCommit(false);
      try (Statement statement = writer.createStatement()) {
        statement.executeUpdate(setPostcodeSql(1, "C3"));
      }
      Future<DeferredIndexBuildOutcome> first = executor.submit(() -> service.getBuildTasks().get(0).run());
      awaitBuildInProgress("Customer_1");

      // when
      DeferredIndexBuildOutcome second = service.getBuildTasks().get(0).run();

      // then
      assertEquals(DeferredIndexBuildOutcome.BUSY, second);
      assertEquals(0, dao.find("Customer", "Customer_1").orElseThrow().getAttempts());
      assertEquals(0, accessExclusiveLocksOnCustomer());
      assertEquals(1, sqlScriptExecutorProvider.get().execute(setPostcodeSql(2, "D4")));
      writer.commit();
      assertEquals(DeferredIndexBuildOutcome.BUILT, first.get(60, TimeUnit.SECONDS));
    }
    assertEquals(Optional.of(true), indexValidity("Customer_1"));
  }


  /**
   * The build's database session is ended mid-build, as when its connection or node dies: the build still reports
   * FAILED and counts the attempt, and drops the INVALID leftover on a fresh connection although its own is broken.
   */
  @Test(timeout = 120_000)
  public void testBuildSessionEndedMidBuild() throws Exception {
    // given
    register(index("Customer_1").deferred().columns("postcode"));
    Connection writer = dataSource.getConnection();
    writer.setAutoCommit(false);
    try (Statement statement = writer.createStatement()) {
      statement.executeUpdate(setPostcodeSql(1, "C3"));
    }
    Connection buildConnection = dataSource.getConnection();
    buildConnection.setAutoCommit(false);
    DataSource lender = mock(DataSource.class);
    when(lender.getConnection()).thenReturn(buildConnection).thenAnswer(invocation -> dataSource.getConnection());
    Future<DeferredIndexBuildOutcome> build = executor.submit(() -> new DeferredIndexBuilder(lender, dialect, dao, 3).build("Customer", "Customer_1"));
    awaitBuildInProgress("Customer_1");

    // when
    sqlScriptExecutorProvider.get().executeQuery("SELECT pg_terminate_backend(p.pid) FROM pg_stat_progress_create_index p"
      + " JOIN pg_class ic ON ic.oid = p.index_relid WHERE ic.relname = 'customer_1'", resultSet -> resultSet.next());
    writer.commit();
    writer.close();
    DeferredIndexBuildOutcome outcome = build.get(60, TimeUnit.SECONDS);

    // then
    assertEquals(DeferredIndexBuildOutcome.FAILED, outcome);
    DeferredIndex row = dao.find("Customer", "Customer_1").orElseThrow();
    assertEquals(DeferredIndexStatus.PENDING, row.getStatus());
    assertEquals(1, row.getAttempts());
    assertTrue(row.getLastError().isPresent());
    assertEquals(Optional.empty(), indexValidity("Customer_1"));
  }


  /**
   * Writes go on while a concurrent build runs: rows inserted by other sessions during the build are written at once,
   * no exclusive lock is taken or queued on the table, and the finished index covers those rows.
   */
  @Test(timeout = 120_000)
  public void testWritesGoOnDuringBuild() throws Exception {
    // given
    register(index("Customer_1").unique().deferred().columns("postcode"));
    DeferredIndexService service = service();
    Future<DeferredIndexBuildOutcome> build;
    try (Connection writer = dataSource.getConnection()) {
      writer.setAutoCommit(false);
      try (Statement statement = writer.createStatement()) {
        statement.executeUpdate(setPostcodeSql(1, "C3"));
      }
      build = executor.submit(() -> service.getBuildTasks().get(0).run());
      awaitBuildInProgress("Customer_1");

      // when
      long slowest = 0;
      for (long id = 10; id < 30; id++) {
        long start = System.nanoTime();
        insertCustomer(id, "Brown", "P" + id);
        slowest = Math.max(slowest, System.nanoTime() - start);
      }
      int exclusiveLocks = accessExclusiveLocksOnCustomer();
      writer.commit();

      // then
      assertTrue("Slowest insert during the build took " + TimeUnit.NANOSECONDS.toMillis(slowest) + " ms",
        slowest < TimeUnit.SECONDS.toNanos(5));
      assertEquals(0, exclusiveLocks);
    }
    assertEquals(DeferredIndexBuildOutcome.BUILT, build.get(60, TimeUnit.SECONDS));
    assertEquals(Optional.of(true), indexValidity("Customer_1"));
    assertThrows(RuntimeSqlException.class, () -> insertCustomer(99, "Brown", "P15"));
  }


  /**
   * After a build whose database session was ended, the next index of the same run is still built.
   */
  @Test(timeout = 120_000)
  public void testNextIndexBuiltAfterSessionEnded() throws Exception {
    // given
    register(index("Customer_1").deferred().columns("postcode"));
    register(index("Customer_3").deferred().columns("surname", "postcode"));
    Connection writer = dataSource.getConnection();
    writer.setAutoCommit(false);
    try (Statement statement = writer.createStatement()) {
      statement.executeUpdate(setPostcodeSql(1, "C3"));
    }
    Connection buildConnection = dataSource.getConnection();
    DataSource lender = mock(DataSource.class);
    when(lender.getConnection()).thenReturn(buildConnection).thenAnswer(invocation -> dataSource.getConnection());
    DeferredIndexBuilder builder = new DeferredIndexBuilder(lender, dialect, dao, 3);
    Future<DeferredIndexBuildOutcome> first = executor.submit(() -> builder.build("Customer", "Customer_1"));
    awaitBuildInProgress("Customer_1");
    endBuildSession("customer_1");
    writer.commit();
    writer.close();
    assertEquals(DeferredIndexBuildOutcome.FAILED, first.get(60, TimeUnit.SECONDS));

    // when
    DeferredIndexBuildOutcome second = builder.build("Customer", "Customer_3");

    // then
    assertEquals(DeferredIndexBuildOutcome.BUILT, second);
    assertEquals(Optional.of(true), indexValidity("Customer_3"));
    assertEquals(List.of("Customer_1"), dao.findAll().stream().map(DeferredIndex::getIndexName).collect(Collectors.toList()));
  }


  /**
   * A build cancelled every time, a failure retrying could fix, is parked once the attempts are used up, and its
   * leftover is dropped each time.
   */
  @Test(timeout = 120_000)
  public void testRetryableFailureParkedAfterMaxAttempts() throws Exception {
    // given
    register(index("Customer_1").deferred().columns("postcode"));
    DeferredIndexBuilder builder = new DeferredIndexBuilder(dataSource, dialect, dao, 2);
    assertEquals(DeferredIndexBuildOutcome.FAILED, buildCancelled(builder));

    // when
    DeferredIndexBuildOutcome outcome = buildCancelled(builder);

    // then
    assertEquals(DeferredIndexBuildOutcome.PARKED, outcome);
    DeferredIndex row = dao.find("Customer", "Customer_1").orElseThrow();
    assertEquals(DeferredIndexStatus.PARKED, row.getStatus());
    assertEquals(2, row.getAttempts());
    assertEquals(Optional.empty(), indexValidity("Customer_1"));
  }


  /**
   * A unique index over duplicate rows is parked at once and leaves no invalid index behind, which would still reject
   * duplicates; once the rows are fixed and the index un-parked, it is built.
   */
  @Test
  public void testUniqueIndexOverDuplicatesParkedThenBuiltAfterFix() {
    // given
    register(index("Customer_2").unique().deferred().columns("surname"));
    DeferredIndexService service = service();
    assertEquals(DeferredIndexBuildOutcome.PARKED, service.getBuildTasks().get(0).run());
    assertEquals(Optional.empty(), indexValidity("Customer_2"));
    sqlScriptExecutorProvider.get().execute(dialect.convertStatementToSQL(
      update(tableRef("Customer")).set(literal("Jones").as("surname")).where(field("id").eq(2))));

    // when
    boolean unparked = service.unpark("Customer", "Customer_2");
    DeferredIndexBuildOutcome outcome = service.getBuildTasks().get(0).run();

    // then
    assertTrue(unparked);
    assertEquals(DeferredIndexBuildOutcome.BUILT, outcome);
    assertEquals(Optional.of(true), indexValidity("Customer_2"));
    assertTrue(dao.findAll().isEmpty());
  }


  /**
   * An index name already used by an index on another table is not another build: the build fails, is retried and is
   * parked once the attempts are used up, rather than reporting BUSY on every run.
   */
  @Test
  public void testNameTakenOnAnotherTableParked() {
    // given
    schemaManager.mutateToSupportSchema(schema(deferredIndexesTable(), CUSTOMER,
      table("Supplier").columns(column("id", DataType.BIG_INTEGER).primaryKey(), column("name", DataType.STRING, 20))
        .indexes(index("Customer_1").columns("name"))), TruncationBehavior.ONLY_ON_TABLE_CHANGE);
    register(index("Customer_1").deferred().columns("postcode"));
    DeferredIndexBuilder builder = new DeferredIndexBuilder(dataSource, dialect, dao, 2);
    assertEquals(DeferredIndexBuildOutcome.FAILED, builder.build("Customer", "Customer_1"));

    // when
    DeferredIndexBuildOutcome outcome = builder.build("Customer", "Customer_1");

    // then
    assertEquals(DeferredIndexBuildOutcome.PARKED, outcome);
    assertTrue(dao.find("Customer", "Customer_1").orElseThrow().getLastError().orElseThrow().contains("already exists"));
  }


  /**
   * Builds the index while an open transaction holds the build in its wait, and cancels the build's statement.
   *
   * @return the outcome of the build.
   */
  private DeferredIndexBuildOutcome buildCancelled(DeferredIndexBuilder builder) throws Exception {
    try (Connection writer = dataSource.getConnection()) {
      writer.setAutoCommit(false);
      try (Statement statement = writer.createStatement()) {
        statement.executeUpdate(setPostcodeSql(1, "C3"));
      }
      Future<DeferredIndexBuildOutcome> build = executor.submit(() -> builder.build("Customer", "Customer_1"));
      awaitBuildInProgress("Customer_1");
      sqlScriptExecutorProvider.get().executeQuery("SELECT pg_cancel_backend(p.pid) FROM pg_stat_progress_create_index p"
        + " JOIN pg_class ic ON ic.oid = p.index_relid WHERE ic.relname = 'customer_1'", resultSet -> resultSet.next());
      writer.rollback();
      return build.get(60, TimeUnit.SECONDS);
    }
  }


  /**
   * Ends the database session building the index, as when its connection or node dies.
   */
  private void endBuildSession(String indexName) {
    sqlScriptExecutorProvider.get().executeQuery("SELECT pg_terminate_backend(p.pid) FROM pg_stat_progress_create_index p"
      + " JOIN pg_class ic ON ic.oid = p.index_relid WHERE ic.relname = '" + indexName + "'", resultSet -> resultSet.next());
  }


  /**
   * Runs the deferred build statements of the index outside the build task, expecting them to fail, as a crashed or
   * failed build would, which leaves an invalid index behind.
   */
  private void failToBuild(Index index) throws SQLException {
    try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) {
      connection.setAutoCommit(true);
      for (String sql : dialect.deferredIndexDeploymentStatements(CUSTOMER, index)) {
        statement.execute(sql);
      }
      fail("Expected the build of " + index + " to fail on duplicate keys");
    } catch (SQLException e) {
      if (!dialect.isNonRetryableIndexBuildFailure(e)) {
        throw e;
      }
    }
  }


  /**
   * Waits until PostgreSQL reports a running build of the index.
   */
  private void awaitBuildInProgress(String indexName) throws SQLException, InterruptedException {
    try (Connection connection = dataSource.getConnection()) {
      while (!dialect.isIndexBuildInProgress(connection, "Customer", indexName).orElse(false)) {
        Thread.sleep(100);
      }
    }
  }


  /**
   * @return the number of ACCESS EXCLUSIVE locks held or awaited on the Customer table.
   */
  private int accessExclusiveLocksOnCustomer() {
    return sqlScriptExecutorProvider.get().executeQuery(
      "SELECT COUNT(*) FROM pg_locks l JOIN pg_class c ON c.oid = l.relation"
        + " WHERE c.relname = 'customer' AND l.mode = 'AccessExclusiveLock'",
      resultSet -> resultSet.next() ? resultSet.getInt(1) : -1);
  }


  /**
   * @return SQL setting the postcode of a customer.
   */
  private String setPostcodeSql(long id, String postcode) {
    return dialect.convertStatementToSQL(update(tableRef("Customer")).set(literal(postcode).as("postcode")).where(field("id").eq(id)));
  }


  /**
   * @return the service an adopter would use for this schema.
   */
  private DeferredIndexService service() {
    return new DeferredIndexService.Factory().create(connectionResources, new UpgradeConfigAndContext());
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
