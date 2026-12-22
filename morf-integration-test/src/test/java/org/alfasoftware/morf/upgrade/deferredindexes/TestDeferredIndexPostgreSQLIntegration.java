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
import static org.alfasoftware.morf.upgrade.db.DatabaseUpgradeTableContribution.deployedViewsTable;
import static org.alfasoftware.morf.upgrade.db.DatabaseUpgradeTableContribution.upgradeAuditTable;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.junit.Assume.assumeTrue;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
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
import org.alfasoftware.morf.jdbc.IndexBuildProgress;
import org.alfasoftware.morf.jdbc.IndexBuildProgress.BlockingSession;
import org.alfasoftware.morf.jdbc.RuntimeSqlException;
import org.alfasoftware.morf.jdbc.SqlDialect;
import org.alfasoftware.morf.jdbc.SqlScriptExecutorProvider;
import org.alfasoftware.morf.metadata.DataType;
import org.alfasoftware.morf.metadata.Index;
import org.alfasoftware.morf.metadata.Table;
import org.alfasoftware.morf.testing.DatabaseSchemaManager;
import org.alfasoftware.morf.testing.DatabaseSchemaManager.TruncationBehavior;
import org.alfasoftware.morf.testing.TestingDataSourceModule;
import org.alfasoftware.morf.upgrade.DataEditor;
import org.alfasoftware.morf.upgrade.PortableSqlStatement;
import org.alfasoftware.morf.upgrade.SchemaEditor;
import org.alfasoftware.morf.upgrade.Sequence;
import org.alfasoftware.morf.upgrade.UUID;
import org.alfasoftware.morf.upgrade.Upgrade;
import org.alfasoftware.morf.upgrade.UpgradeConfigAndContext;
import org.alfasoftware.morf.upgrade.UpgradeStep;
import org.alfasoftware.morf.upgrade.Version;
import org.alfasoftware.morf.upgrade.ViewDeploymentValidator;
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

  @Inject
  private ViewDeploymentValidator viewDeploymentValidator;

  private final AtomicLong ids = new AtomicLong();
  private final DeferredIndexesStatements statements = new DeferredIndexesStatements(System::currentTimeMillis, ids::incrementAndGet);
  private final ExecutorService executor = Executors.newSingleThreadExecutor();
  private SqlDialect dialect;
  private DeferredIndexesDAO dao;


  /**
   * On PostgreSQL only, deploys the upgrade tables, the registry and a Customer table with two customers of the same
   * surname.
   */
  @Before
  public void setUp() {
    assumeTrue("PostgreSQL only", "PGSQL".equals(connectionResources.getDatabaseType()));
    schemaManager.dropAllTables();
    schemaManager.mutateToSupportSchema(schema(deployedViewsTable(), upgradeAuditTable(), deferredIndexesTable(), CUSTOMER), TruncationBehavior.ALWAYS);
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
   * A build cancelled every time, a failure retrying could fix, is parked once the attempts are used up. Its leftover is
   * kept each time, as the session that cancelled it may be about to change the index, and the next build drops it
   * first.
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
    assertEquals(Optional.of(false), indexValidity("Customer_1"));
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
    schemaManager.mutateToSupportSchema(schema(deployedViewsTable(), upgradeAuditTable(), deferredIndexesTable(), CUSTOMER,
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
   * The progress of a build waiting for a writer names the writer's session, read live by any session; once the build
   * is done there is no progress.
   */
  @Test(timeout = 120_000)
  public void testProgressNamesTheWriterTheBuildWaitsFor() throws Exception {
    // given
    register(index("Customer_1").deferred().columns("postcode"));
    DeferredIndexService service = service();
    Future<DeferredIndexBuildOutcome> build;
    try (Connection writer = dataSource.getConnection()) {
      writer.setAutoCommit(false);
      try (Statement statement = writer.createStatement()) {
        statement.executeUpdate(setPostcodeSql(1, "C3"));
      }
      build = executor.submit(() -> service.getBuildTasks().get(0).run());

      // when
      IndexBuildProgress progress = awaitPhase(service, "waiting for writers before build");

      // then
      assertTrue(progress.isWaiting());
      assertTrue(progress.isCancellable());
      assertEquals(List.of(String.valueOf(sessionId(writer))), progress.getBlockingSessions().stream().map(BlockingSession::getSessionId).collect(Collectors.toList()));
      assertThat(progress.toString(), containsString("idle in transaction"));
      writer.commit();
    }
    assertEquals(DeferredIndexBuildOutcome.BUILT, build.get(60, TimeUnit.SECONDS));
    assertEquals(Optional.empty(), service.getBuildProgress("Customer", "Customer_1"));
  }


  /**
   * The progress of a build waiting for a long read, such as a report in a REPEATABLE READ transaction, names the
   * reader's session, although the reader holds no lock on the table.
   */
  @Test(timeout = 120_000)
  public void testProgressNamesTheSnapshotTheBuildWaitsFor() throws Exception {
    // given
    register(index("Customer_1").deferred().columns("postcode"));
    DeferredIndexService service = service();
    Future<DeferredIndexBuildOutcome> build;
    try (Connection reader = holdSnapshot()) {
      build = executor.submit(() -> service.getBuildTasks().get(0).run());

      // when
      IndexBuildProgress progress = awaitPhase(service, "waiting for old snapshots");

      // then
      assertEquals(List.of(String.valueOf(sessionId(reader))), progress.getBlockingSessions().stream().map(BlockingSession::getSessionId).collect(Collectors.toList()));
    }
    assertEquals(DeferredIndexBuildOutcome.BUILT, build.get(60, TimeUnit.SECONDS));
  }


  /**
   * A statement or lock timeout the connection has, as set for the database user, does not stop a build that waits
   * longer: the build switches them off for its session, and puts them back afterwards.
   */
  @Test(timeout = 120_000)
  public void testUserTimeoutsDoNotStopBuild() throws Exception {
    // given
    register(index("Customer_1").deferred().columns("postcode"));
    Connection connection = dataSource.getConnection();
    try (Statement statement = connection.createStatement()) {
      statement.execute("SET statement_timeout = '500ms'");
      statement.execute("SET lock_timeout = '400ms'");
    }
    Connection borrowed = spy(connection);
    doNothing().when(borrowed).close();
    DataSource lender = mock(DataSource.class);
    when(lender.getConnection()).thenReturn(borrowed);
    Future<DeferredIndexBuildOutcome> build;
    try (Connection writer = dataSource.getConnection()) {
      writer.setAutoCommit(false);
      try (Statement statement = writer.createStatement()) {
        statement.executeUpdate(setPostcodeSql(1, "C3"));
      }
      build = executor.submit(() -> new DeferredIndexBuilder(lender, dialect, dao, 3).build("Customer", "Customer_1"));
      awaitBuildInProgress("Customer_1");

      // when
      Thread.sleep(1_500);
      writer.commit();
    }

    // then
    assertEquals(DeferredIndexBuildOutcome.BUILT, build.get(60, TimeUnit.SECONDS));
    assertEquals(Optional.of(true), indexValidity("Customer_1"));
    assertEquals("500ms", setting(connection, "statement_timeout"));
    assertEquals("400ms", setting(connection, "lock_timeout"));
    connection.close();
  }


  /**
   * A build that fails while a long transaction is open on the table, here because its session is ended, has its failure
   * recorded at once; dropping its leftover gives up after the lock timeout, keeping the leftover, so the run is not held
   * up. The next build drops the leftover and builds the index.
   */
  @Test(timeout = 120_000)
  public void testFailureRecordedAtOnceAndLeftoverKeptWhileTableBusy() throws Exception {
    // given
    register(index("Customer_1").deferred().columns("postcode"));
    DeferredIndexBuilder builder = new DeferredIndexBuilder(dataSource, dialect, dao, 3, Duration.ofSeconds(1));
    try (Connection writer = dataSource.getConnection()) {
      writer.setAutoCommit(false);
      try (Statement statement = writer.createStatement()) {
        statement.executeUpdate(setPostcodeSql(1, "C3"));
      }
      Future<DeferredIndexBuildOutcome> build = executor.submit(() -> builder.build("Customer", "Customer_1"));
      awaitBuildInProgress("Customer_1");
      endBuildSession("customer_1");

      // when
      DeferredIndexBuildOutcome outcome = build.get(30, TimeUnit.SECONDS);

      // then
      assertEquals(DeferredIndexBuildOutcome.FAILED, outcome);
      DeferredIndex row = dao.find("Customer", "Customer_1").orElseThrow();
      assertEquals(DeferredIndexStatus.PENDING, row.getStatus());
      assertEquals(1, row.getAttempts());
      assertEquals(Optional.of(false), indexValidity("Customer_1"));
      writer.rollback();
    }
    assertEquals(DeferredIndexBuildOutcome.BUILT, builder.build("Customer", "Customer_1"));
    assertEquals(Optional.of(true), indexValidity("Customer_1"));
  }


  /**
   * An upgrade that modifies a table while a build of an outstanding index on it runs, as when the build outlived the
   * node that started it, cancels the build first rather than waiting for it: the upgrade completes while the long read
   * holding the build is still open. The index stays outstanding, and is built after the upgrade.
   */
  @Test(timeout = 120_000)
  public void testUpgradeCancelsBuildOnTableItModifies() throws Exception {
    // given
    register(index("Customer_1").deferred().columns("postcode"));
    ExecutorService upgrader = Executors.newSingleThreadExecutor();
    try (Connection reader = holdSnapshot()) {
      Future<DeferredIndexBuildOutcome> build = executor.submit(() -> service().getBuildTasks().get(0).run());
      awaitPhase(service(), "waiting for old snapshots");

      // when
      Future<?> upgrade = upgrader.submit(() -> Upgrade.performUpgrade(
        schema(deployedViewsTable(), upgradeAuditTable(), deferredIndexesTable(), customerWithEmail()), List.of(AddCustomerEmail.class),
        connectionResources, new UpgradeConfigAndContext(), viewDeploymentValidator));
      upgrade.get(60, TimeUnit.SECONDS);

      // then
      assertFalse(reader.isClosed());
      assertEquals(DeferredIndexBuildOutcome.FAILED, build.get(60, TimeUnit.SECONDS));
    } finally {
      upgrader.shutdownNow();
    }
    assertEquals(DeferredIndexStatus.PENDING, dao.find("Customer", "Customer_1").orElseThrow().getStatus());
    assertEquals(DeferredIndexBuildOutcome.BUILT, service().getBuildTasks().get(0).run());
    assertEquals(Optional.of(true), indexValidity("Customer_1"));
  }


  /**
   * An upgrade that removes an outstanding index while a build of it runs on a live node cancels the build, and the
   * builder keeps the leftover rather than dropping it, so the upgrade's own DROP of the index, which comes a while
   * later as in any upgrade with work before it, finds it: the upgrade completes, the index and its row are gone, and
   * nothing is left to build.
   */
  @Test(timeout = 120_000)
  public void testUpgradeRemovesIndexWhoseBuildItCancels() throws Exception {
    // given
    register(index("Customer_1").deferred().columns("postcode"));
    ExecutorService upgrader = Executors.newSingleThreadExecutor();
    try (Connection reader = holdSnapshot()) {
      Future<DeferredIndexBuildOutcome> build = executor.submit(() -> service().getBuildTasks().get(0).run());
      awaitPhase(service(), "waiting for old snapshots");

      // when
      Future<?> upgrade = upgrader.submit(() -> Upgrade.performUpgrade(
        schema(deployedViewsTable(), upgradeAuditTable(), deferredIndexesTable(), CUSTOMER), List.of(PauseTwoSeconds.class, RemoveCustomerIndex.class),
        connectionResources, new UpgradeConfigAndContext(), viewDeploymentValidator));
      upgrade.get(60, TimeUnit.SECONDS);

      // then
      assertEquals(DeferredIndexBuildOutcome.FAILED, build.get(60, TimeUnit.SECONDS));
    } finally {
      upgrader.shutdownNow();
    }
    assertEquals(Optional.empty(), indexValidity("Customer_1"));
    assertTrue(dao.findAll().isEmpty());
    assertTrue(service().getBuildTasks().isEmpty());
  }


  /**
   * @return the Customer table with an email column, and its deferred index, as the upgrade declares it.
   */
  private Table customerWithEmail() {
    return table("Customer").columns(
      column("id", DataType.BIG_INTEGER).primaryKey(),
      column("surname", DataType.STRING, 20),
      column("postcode", DataType.STRING, 10).nullable(),
      column("email", DataType.STRING, 40).nullable())
      .indexes(index("Customer_1").deferred().columns("postcode"));
  }


  /**
   * Opens a REPEATABLE READ transaction that has taken its snapshot, like a long report, without touching the Customer
   * table. Closing the connection ends it.
   *
   * @return the connection of the transaction.
   */
  private Connection holdSnapshot() throws SQLException {
    Connection reader = dataSource.getConnection();
    reader.setAutoCommit(false);
    reader.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
    try (Statement statement = reader.createStatement(); ResultSet resultSet = statement.executeQuery("SELECT COUNT(*) FROM DeferredIndexes")) {
      resultSet.next();
    }
    return reader;
  }


  /**
   * Waits until the build of Customer_1 reaches the phase.
   *
   * @return its progress then.
   */
  private IndexBuildProgress awaitPhase(DeferredIndexService service, String phase) throws InterruptedException {
    while (true) {
      Optional<IndexBuildProgress> progress = service.getBuildProgress("Customer", "Customer_1");
      if (progress.isPresent() && progress.get().getPhase().equals(phase) && (!progress.get().isWaiting() || !progress.get().getBlockingSessions().isEmpty())) {
        return progress.get();
      }
      Thread.sleep(100);
    }
  }


  /**
   * @return the database session of the connection.
   */
  private int sessionId(Connection connection) throws SQLException {
    try (Statement statement = connection.createStatement(); ResultSet resultSet = statement.executeQuery("SELECT pg_backend_pid()")) {
      resultSet.next();
      return resultSet.getInt(1);
    }
  }


  /**
   * @return the value of the setting in the session of the connection.
   */
  private String setting(Connection connection, String name) throws SQLException {
    try (Statement statement = connection.createStatement(); ResultSet resultSet = statement.executeQuery("SHOW " + name)) {
      resultSet.next();
      return resultSet.getString(1);
    }
  }


  /**
   * Builds the index while an open transaction holds the build in its wait, and cancels the build's statement.
   *
   * @return the outcome of the build.
   */
  private DeferredIndexBuildOutcome buildCancelled(DeferredIndexBuilder builder) throws Exception {
    try (Connection reader = holdSnapshot()) {
      Future<DeferredIndexBuildOutcome> build = executor.submit(() -> builder.build("Customer", "Customer_1"));
      awaitBuildInProgress("Customer_1");
      sqlScriptExecutorProvider.get().executeQuery("SELECT pg_cancel_backend(p.pid) FROM pg_stat_progress_create_index p"
        + " JOIN pg_class ic ON ic.oid = p.index_relid WHERE ic.relname = 'customer_1'", resultSet -> resultSet.next());
      reader.rollback();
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


  /**
   * Waits two seconds, as the work of an upgrade before a later step would.
   */
  @Sequence(1797800000)
  @UUID("5d2c8a61-9f47-4b13-a0e2-7c6f1b8d3e94")
  @Version("1.0.0")
  public static final class PauseTwoSeconds implements UpgradeStep {

    /** @see org.alfasoftware.morf.upgrade.UpgradeStep#getJiraId() */
    @Override
    public String getJiraId() {
      return "MORF-141";
    }

    /** @see org.alfasoftware.morf.upgrade.UpgradeStep#getDescription() */
    @Override
    public String getDescription() {
      return "Wait two seconds";
    }

    /** @see org.alfasoftware.morf.upgrade.UpgradeStep#execute(org.alfasoftware.morf.upgrade.SchemaEditor, org.alfasoftware.morf.upgrade.DataEditor) */
    @Override
    public void execute(SchemaEditor schema, DataEditor data) {
      data.executeStatement(new PortableSqlStatement().add("PGSQL", "SELECT pg_sleep(2)"));
    }
  }


  /**
   * Removes the deferred index Customer_1.
   */
  @Sequence(1797800002)
  @UUID("0b7e4f3a-2c91-4d65-8e1f-6a3b9c2d4e57")
  @Version("1.0.0")
  public static final class RemoveCustomerIndex implements UpgradeStep {

    /** @see org.alfasoftware.morf.upgrade.UpgradeStep#getJiraId() */
    @Override
    public String getJiraId() {
      return "MORF-141";
    }

    /** @see org.alfasoftware.morf.upgrade.UpgradeStep#getDescription() */
    @Override
    public String getDescription() {
      return "Remove the deferred index Customer_1";
    }

    /** @see org.alfasoftware.morf.upgrade.UpgradeStep#execute(org.alfasoftware.morf.upgrade.SchemaEditor, org.alfasoftware.morf.upgrade.DataEditor) */
    @Override
    public void execute(SchemaEditor schema, DataEditor data) {
      schema.removeIndex("Customer", index("Customer_1").deferred().columns("postcode"));
    }
  }


  /**
   * Adds an email column to Customer.
   */
  @Sequence(1797800001)
  @UUID("6f1c2b0e-6a43-4c8e-9a3b-2d4f5e6a7b81")
  @Version("1.0.0")
  public static final class AddCustomerEmail implements UpgradeStep {

    /** @see org.alfasoftware.morf.upgrade.UpgradeStep#getJiraId() */
    @Override
    public String getJiraId() {
      return "MORF-141";
    }

    /** @see org.alfasoftware.morf.upgrade.UpgradeStep#getDescription() */
    @Override
    public String getDescription() {
      return "Add an email column to Customer";
    }

    /** @see org.alfasoftware.morf.upgrade.UpgradeStep#execute(org.alfasoftware.morf.upgrade.SchemaEditor, org.alfasoftware.morf.upgrade.DataEditor) */
    @Override
    public void execute(SchemaEditor schema, DataEditor data) {
      schema.addColumn("Customer", column("email", DataType.STRING, 40).nullable());
    }
  }
}
