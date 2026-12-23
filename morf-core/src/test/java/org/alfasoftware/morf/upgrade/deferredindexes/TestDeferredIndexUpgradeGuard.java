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
import static org.alfasoftware.morf.metadata.SchemaUtils.schema;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.containsString;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import javax.sql.DataSource;

import org.alfasoftware.morf.jdbc.IndexBuildProgress;
import org.alfasoftware.morf.jdbc.SqlDialect;
import org.alfasoftware.morf.metadata.DataType;
import org.alfasoftware.morf.upgrade.DataEditor;
import org.alfasoftware.morf.upgrade.PortableSqlStatement;
import org.alfasoftware.morf.upgrade.SchemaChangeSequence;
import org.alfasoftware.morf.upgrade.SchemaEditor;
import org.alfasoftware.morf.upgrade.UpgradeConfigAndContext;
import org.alfasoftware.morf.upgrade.UpgradeModifies;
import org.alfasoftware.morf.upgrade.UpgradeStep;
import org.junit.Before;
import org.junit.Test;

/**
 * Tests for {@link DeferredIndexUpgradeGuard}.
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
public class TestDeferredIndexUpgradeGuard {

  private final DataSource dataSource = mock(DataSource.class);
  private final SqlDialect dialect = mock(SqlDialect.class);
  private final DeferredIndexProgressReader progressReader = mock(DeferredIndexProgressReader.class);
  private final List<DataSource> dataSourcesRead = new ArrayList<>();
  private final DeferredIndexUpgradeGuard guard = new DeferredIndexUpgradeGuard(dataSource -> {
    dataSourcesRead.add(dataSource);
    return progressReader;
  }, dialect);


  /**
   * The dialect cancels with CANCEL, and comments with a comment.
   */
  @Before
  public void setUp() {
    when(dialect.deferredIndexBuildCancelStatements(anyString(), anyString())).thenAnswer(invocation -> List.of("CANCEL " + invocation.getArgument(1)));
    when(dialect.convertCommentToSQL(anyString())).thenReturn("-- comment");
  }


  /**
   * A build of an outstanding index on a table the upgrade modifies is cancelled by the upgrade's first statements, as
   * the upgrade's DDL on the table would otherwise wait for it; the progress is read from the upgrade's data source.
   */
  @Test
  public void testBuildOnModifiedTableCancelled() {
    // given
    when(progressReader.read("Customer", "Customer_1")).thenReturn(Optional.of(runningBuild(true)));

    // when
    List<String> statements = guard.cancelStatements(outstanding(row("Customer", "Customer_1")), sequence(new ChangeCustomer()), dataSource);

    // then
    assertEquals(List.of("-- comment", "CANCEL Customer_1"), statements);
    assertEquals(List.of(dataSource), dataSourcesRead);
  }


  /**
   * Builds on tables the upgrade does not modify go on; their progress is not even read.
   */
  @Test
  public void testBuildOnOtherTableLeftAlone() {
    // when
    List<String> statements = guard.cancelStatements(outstanding(row("Product", "Product_1")), sequence(new ChangeCustomer()), dataSource);

    // then
    assertTrue(statements.isEmpty());
    verifyNoInteractions(progressReader);
  }


  /**
   * Table names match whatever their case.
   */
  @Test
  public void testTableNamesMatchInAnyCase() {
    // given
    when(progressReader.read("CUSTOMER", "Customer_1")).thenReturn(Optional.of(runningBuild(true)));

    // when
    List<String> statements = guard.cancelStatements(outstanding(row("CUSTOMER", "Customer_1")), sequence(new ChangeCustomer()), dataSource);

    // then
    assertEquals(List.of("-- comment", "CANCEL Customer_1"), statements);
  }


  /**
   * The cancel is emitted for an outstanding index on a modified table even when no build of it runs as the upgrade is
   * planned: the statements do nothing then, and a script run later still cancels a build running by that time.
   */
  @Test
  public void testCancelEmittedWithoutRunningBuild() {
    // given
    when(progressReader.read("Customer", "Customer_1")).thenReturn(Optional.empty());

    // when
    List<String> statements = guard.cancelStatements(outstanding(row("Customer", "Customer_1")), sequence(new ChangeCustomer()), dataSource);

    // then
    assertEquals(List.of("-- comment", "CANCEL Customer_1"), statements);
  }


  /**
   * A build that cannot be cancelled stops the upgrade even when another build in the way could be cancelled.
   */
  @Test
  public void testOneBuildThatCannotBeCancelledStopsUpgrade() {
    // given
    when(progressReader.read("Customer", "Customer_1")).thenReturn(Optional.of(runningBuild(true)));
    when(progressReader.read("Customer", "Customer_2")).thenReturn(Optional.of(runningBuild(false)));
    OutstandingDeferredIndexes outstanding = outstanding(row("Customer", "Customer_1"), row("Customer", "Customer_2"));
    SchemaChangeSequence sequence = sequence(new ChangeCustomer());

    // when
    IllegalStateException e = assertThrows(IllegalStateException.class, () -> guard.cancelStatements(outstanding, sequence, dataSource));

    // then
    assertThat(e.getMessage(), containsString("[Customer.Customer_2]"));
  }


  /**
   * A step whose SQL cannot be read for the tables it modifies may modify any table: every running build of an
   * outstanding index is cancelled.
   */
  @Test
  public void testPortableSqlModifiesEveryTable() {
    // given
    when(progressReader.read("Product", "Product_1")).thenReturn(Optional.of(runningBuild(true)));

    // when
    List<String> statements = guard.cancelStatements(outstanding(row("Product", "Product_1")), sequence(new RunPortableSql()), dataSource);

    // then
    assertEquals(List.of("-- comment", "CANCEL Product_1"), statements);
  }


  /**
   * A step that declares the tables it modifies is taken at its word, even if it runs portable SQL.
   */
  @Test
  public void testDeclaredModifiedTables() {
    // given
    when(progressReader.read("Product", "Product_1")).thenReturn(Optional.of(runningBuild(true)));

    // when
    List<String> statements = guard.cancelStatements(outstanding(row("Product", "Product_1"), row("Customer", "Customer_1")),
      sequence(new RunPortableSqlOnProduct()), dataSource);

    // then
    assertEquals(List.of("-- comment", "CANCEL Product_1"), statements);
    verify(progressReader, never()).read("Customer", "Customer_1");
  }


  /**
   * A build the current database user may not cancel stops the upgrade, with a message naming the index and saying
   * what to do, rather than letting the upgrade wait for the build.
   */
  @Test
  public void testBuildThatCannotBeCancelledStopsUpgrade() {
    // given
    when(progressReader.read("Customer", "Customer_1")).thenReturn(Optional.of(runningBuild(false)));
    OutstandingDeferredIndexes outstanding = outstanding(row("Customer", "Customer_1"));
    SchemaChangeSequence sequence = sequence(new ChangeCustomer());

    // when
    IllegalStateException e = assertThrows(IllegalStateException.class, () -> guard.cancelStatements(outstanding, sequence, dataSource));

    // then
    assertThat(e.getMessage(), allOf(containsString("[Customer.Customer_1]"), containsString("session 1234"), containsString("cannot cancel"),
      containsString("Cancel the builds, or wait for them to finish")));
  }


  /**
   * On a dialect that cannot cancel builds, a running build in the way stops the upgrade.
   */
  @Test
  public void testDialectThatCannotCancelStopsUpgrade() {
    // given
    when(dialect.deferredIndexBuildCancelStatements("Customer", "Customer_1")).thenReturn(List.of());
    when(progressReader.read("Customer", "Customer_1")).thenReturn(Optional.of(runningBuild(true)));
    OutstandingDeferredIndexes outstanding = outstanding(row("Customer", "Customer_1"));
    SchemaChangeSequence sequence = sequence(new ChangeCustomer());

    // when / then
    assertThrows(IllegalStateException.class, () -> guard.cancelStatements(outstanding, sequence, dataSource));
  }


  /**
   * Only outstanding indexes in the database can be being built: absent ones are not looked at.
   */
  @Test
  public void testAbsentIndexesNotLookedAt() {
    // given
    DeferredIndexSession session = new DeferredIndexSession();
    session.prime(row("Customer", "Customer_1"), false);
    OutstandingDeferredIndexes outstanding = new OutstandingDeferredIndexes(schema(), session, List.of());

    // when
    List<String> statements = guard.cancelStatements(outstanding, sequence(new ChangeCustomer()), dataSource);

    // then
    assertTrue(statements.isEmpty());
    verifyNoInteractions(progressReader);
  }


  /**
   * @return a build in session 1234, which the current user may or may not cancel.
   */
  private IndexBuildProgress runningBuild(boolean cancellable) {
    return new IndexBuildProgress("building index", "1234", null, 0, 0, List.of(), cancellable);
  }


  /**
   * @return outstanding indexes that are all in the database.
   */
  private OutstandingDeferredIndexes outstanding(DeferredIndex... rows) {
    DeferredIndexSession session = new DeferredIndexSession();
    for (DeferredIndex row : rows) {
      session.prime(row, true);
    }
    return new OutstandingDeferredIndexes(schema(), session, List.of(rows));
  }


  /**
   * @return a PENDING row.
   */
  private DeferredIndex row(String tableName, String indexName) {
    return new DeferredIndexFixtures().outstanding(tableName, indexName, "c");
  }


  /**
   * @return the schema change sequence of the steps.
   */
  private SchemaChangeSequence sequence(UpgradeStep... steps) {
    return new SchemaChangeSequence(new UpgradeConfigAndContext(), List.of(steps));
  }


  /**
   * Adds a column to Customer.
   */
  private static final class ChangeCustomer implements UpgradeStep {

    /** @see org.alfasoftware.morf.upgrade.UpgradeStep#getJiraId() */
    @Override
    public String getJiraId() {
      return "TEST-1";
    }

    /** @see org.alfasoftware.morf.upgrade.UpgradeStep#getDescription() */
    @Override
    public String getDescription() {
      return "Change Customer";
    }

    /** @see org.alfasoftware.morf.upgrade.UpgradeStep#execute(org.alfasoftware.morf.upgrade.SchemaEditor, org.alfasoftware.morf.upgrade.DataEditor) */
    @Override
    public void execute(SchemaEditor schema, DataEditor data) {
      schema.addColumn("Customer", column("forename", DataType.STRING, 10).nullable());
    }
  }


  /**
   * Runs portable SQL, which may modify any table.
   */
  private static class RunPortableSql implements UpgradeStep {

    /** @see org.alfasoftware.morf.upgrade.UpgradeStep#getJiraId() */
    @Override
    public String getJiraId() {
      return "TEST-2";
    }

    /** @see org.alfasoftware.morf.upgrade.UpgradeStep#getDescription() */
    @Override
    public String getDescription() {
      return "Run portable SQL";
    }

    /** @see org.alfasoftware.morf.upgrade.UpgradeStep#execute(org.alfasoftware.morf.upgrade.SchemaEditor, org.alfasoftware.morf.upgrade.DataEditor) */
    @Override
    public void execute(SchemaEditor schema, DataEditor data) {
      data.executeStatement(new PortableSqlStatement().add("PGSQL", "UPDATE Product SET name = 'x'"));
    }
  }


  /**
   * Runs portable SQL, declaring that it modifies Product.
   */
  @UpgradeModifies("Product")
  private static final class RunPortableSqlOnProduct extends RunPortableSql {
  }
}
