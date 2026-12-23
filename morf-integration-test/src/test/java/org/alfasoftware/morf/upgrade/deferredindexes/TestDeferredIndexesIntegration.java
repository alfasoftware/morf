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

import static java.util.stream.Collectors.toList;
import static java.util.stream.Collectors.toSet;
import static org.alfasoftware.morf.metadata.SchemaUtils.column;
import static org.alfasoftware.morf.metadata.SchemaUtils.index;
import static org.alfasoftware.morf.metadata.SchemaUtils.schema;
import static org.alfasoftware.morf.metadata.SchemaUtils.table;
import static org.alfasoftware.morf.metadata.SchemaUtils.view;
import static org.alfasoftware.morf.sql.SqlUtils.field;
import static org.alfasoftware.morf.sql.SqlUtils.insert;
import static org.alfasoftware.morf.sql.SqlUtils.literal;
import static org.alfasoftware.morf.sql.SqlUtils.select;
import static org.alfasoftware.morf.sql.SqlUtils.tableRef;
import static org.alfasoftware.morf.sql.element.Function.count;
import static org.alfasoftware.morf.upgrade.db.DatabaseUpgradeTableContribution.deferredIndexesTable;
import static org.alfasoftware.morf.upgrade.db.DatabaseUpgradeTableContribution.deployedViewsTable;
import static org.alfasoftware.morf.upgrade.db.DatabaseUpgradeTableContribution.upgradeAuditTable;
import static org.alfasoftware.morf.upgrade.deferredindexes.upgrade.v1_0_0.DeferredIndexSteps.CATEGORY_INDEX;
import static org.alfasoftware.morf.upgrade.deferredindexes.upgrade.v1_0_0.DeferredIndexSteps.NAME;
import static org.alfasoftware.morf.upgrade.deferredindexes.upgrade.v1_0_0.DeferredIndexSteps.NAME_INDEX;
import static org.alfasoftware.morf.upgrade.deferredindexes.upgrade.v1_0_0.DeferredIndexSteps.VENDOR_NAME_INDEX;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assume.assumeTrue;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Deque;
import java.util.List;
import java.util.Locale;
import java.util.Set;

import org.alfasoftware.morf.guicesupport.InjectMembersRule;
import org.alfasoftware.morf.guicesupport.MorfModule;
import org.alfasoftware.morf.jdbc.ConnectionResources;
import org.alfasoftware.morf.jdbc.SqlScriptExecutor;
import org.alfasoftware.morf.jdbc.SqlScriptExecutorProvider;
import org.alfasoftware.morf.metadata.Column;
import org.alfasoftware.morf.metadata.DataType;
import org.alfasoftware.morf.metadata.Index;
import org.alfasoftware.morf.metadata.Schema;
import org.alfasoftware.morf.metadata.SchemaResource;
import org.alfasoftware.morf.metadata.Table;
import org.alfasoftware.morf.sql.SelectStatement;
import org.alfasoftware.morf.testing.DatabaseSchemaManager;
import org.alfasoftware.morf.testing.DatabaseSchemaManager.TruncationBehavior;
import org.alfasoftware.morf.testing.TestingDataSourceModule;
import org.alfasoftware.morf.upgrade.GraphBasedUpgrade;
import org.alfasoftware.morf.upgrade.GraphBasedUpgradeNode;
import org.alfasoftware.morf.upgrade.GraphBasedUpgradeTraversalService;
import org.alfasoftware.morf.upgrade.GraphBasedUpgradeTraversalService.GraphBasedUpgradeTraversalServiceFactory;
import org.alfasoftware.morf.upgrade.LoggingSqlScriptVisitor;
import org.alfasoftware.morf.upgrade.UpdateToCtasAdaptor;
import org.alfasoftware.morf.upgrade.Upgrade;
import org.alfasoftware.morf.upgrade.UpgradeConfigAndContext;
import org.alfasoftware.morf.upgrade.UpgradePath;
import org.alfasoftware.morf.upgrade.UpgradePathFinder.NoUpgradePathExistsException;
import org.alfasoftware.morf.upgrade.UpgradeStatusTableService;
import org.alfasoftware.morf.upgrade.UpgradeStep;
import org.alfasoftware.morf.upgrade.ViewDeploymentValidator;
import org.alfasoftware.morf.upgrade.deferredindexes.upgrade.v1_0_0.DeferredIndexSteps.AddDeferredIndex;
import org.alfasoftware.morf.upgrade.deferredindexes.upgrade.v1_0_0.DeferredIndexSteps.AddDeferredIndexAfterRegistry;
import org.alfasoftware.morf.upgrade.deferredindexes.upgrade.v1_0_0.DeferredIndexSteps.AddDeferredIndexAfterRegistryAnnotated;
import org.alfasoftware.morf.upgrade.deferredindexes.upgrade.v1_0_0.DeferredIndexSteps.AddDeferredVendorIndex;
import org.alfasoftware.morf.upgrade.deferredindexes.upgrade.v1_0_0.DeferredIndexSteps.AddDeferredUniqueIndex;
import org.alfasoftware.morf.upgrade.deferredindexes.upgrade.v1_0_0.DeferredIndexSteps.AddImmediateIndex;
import org.alfasoftware.morf.upgrade.deferredindexes.upgrade.v1_0_0.DeferredIndexSteps.AddTableWithDeferredIndex;
import org.alfasoftware.morf.upgrade.deferredindexes.upgrade.v1_0_0.DeferredIndexSteps.ChangeDeferredIndexToDeferred;
import org.alfasoftware.morf.upgrade.deferredindexes.upgrade.v1_0_0.DeferredIndexSteps.ChangeDeferredIndexToImmediate;
import org.alfasoftware.morf.upgrade.deferredindexes.upgrade.v1_0_0.DeferredIndexSteps.CopyProductTable;
import org.alfasoftware.morf.upgrade.deferredindexes.upgrade.v1_0_0.DeferredIndexSteps.RemoveDeferredIndex;
import org.alfasoftware.morf.upgrade.deferredindexes.upgrade.v1_0_0.DeferredIndexSteps.RemoveIndexedColumn;
import org.alfasoftware.morf.upgrade.deferredindexes.upgrade.v1_0_0.DeferredIndexSteps.RemoveProductTable;
import org.alfasoftware.morf.upgrade.deferredindexes.upgrade.v1_0_0.DeferredIndexSteps.RenameDeferredIndex;
import org.alfasoftware.morf.upgrade.deferredindexes.upgrade.v1_0_0.DeferredIndexSteps.RenameIndexedColumn;
import org.alfasoftware.morf.upgrade.deferredindexes.upgrade.v1_0_0.DeferredIndexSteps.RenameProductTable;
import org.alfasoftware.morf.upgrade.deferredindexes.upgrade.v1_0_0.DeferredIndexSteps.UpdateCategoriesWithCtas;
import org.alfasoftware.morf.upgrade.deferredindexes.upgrade.v1_0_0.DeferredIndexSteps.WidenIndexedColumn;
import org.alfasoftware.morf.upgrade.upgrade.UpgradeSteps;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.MethodRule;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameter;
import org.junit.runners.Parameterized.Parameters;

import com.google.inject.Inject;

/**
 * Deferred indexes end to end: real upgrades declare, carry forward and change outstanding indexes, then
 * {@link DeferredIndexService} builds them. Every test runs once with the single upgrade script and once with the
 * graph-based upgrade, which an adopter gets through {@link Upgrade.Factory}.
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
@RunWith(Parameterized.class)
public class TestDeferredIndexesIntegration {

  private static final Column ID = column("id", DataType.BIG_INTEGER).primaryKey();
  private static final Column CATEGORY = column("category", DataType.STRING, 20).nullable();
  private static final String NAME_INDEX_ROW = "Product.Product_Name_1[name] PENDING";

  /**
   * How an upgrade is applied.
   */
  public enum Walk {
    /** The single upgrade script, as {@link Upgrade#performUpgrade} runs it. */
    INLINE,
    /** The graph-based upgrade, node by node. */
    GRAPH
  }

  @Rule
  public MethodRule injectMembersRule = new InjectMembersRule(new MorfModule(), new TestingDataSourceModule());

  @Parameter
  public Walk walk;

  @Inject
  private ConnectionResources connectionResources;

  @Inject
  private DatabaseSchemaManager schemaManager;

  @Inject
  private SqlScriptExecutorProvider sqlScriptExecutorProvider;

  @Inject
  private ViewDeploymentValidator viewDeploymentValidator;

  @Inject
  private Upgrade.Factory upgradeFactory;

  @Inject
  private UpgradeStatusTableService.Factory upgradeStatusTableServiceFactory;

  @Inject
  private GraphBasedUpgradeTraversalServiceFactory traversalServiceFactory;

  private final UpgradeConfigAndContext config = new UpgradeConfigAndContext();


  /**
   * @return both walks.
   */
  @Parameters(name = "{0}")
  public static Collection<Object[]> walks() {
    return List.of(new Object[] { Walk.INLINE }, new Object[] { Walk.GRAPH });
  }


  /**
   * Deploys the upgrade tables, the registry and a Product table with three products, and turns the feature on.
   */
  @Before
  public void setUp() {
    config.setDeferredIndexCreationEnabled(true);
    deploy(schema(deployedViewsTable(), upgradeAuditTable(), deferredIndexesTable(), product()));
  }


  /**
   * Drops the views some tests deploy, which would keep other tests from dropping their tables, and forgets the cached
   * schema, which the tests changed.
   */
  @After
  public void tearDown() {
    schemaManager.dropAllViews();
    schemaManager.invalidateCache();
  }


  /**
   * P1, P17: a deferred index is recorded as outstanding and not built.
   */
  @Test
  public void testDeferredIndexIsNotBuilt() {
    // when
    upgrade(schemaWith(product(NAME_INDEX)), AddDeferredIndex.class);

    // then
    assertEquals(List.of(NAME_INDEX_ROW), outstanding());
    assertEquals(Set.of(), physicalIndexes("Product"));
  }


  /**
   * P2, P17: the build tasks build the index and clear its row.
   */
  @Test
  public void testBuildTasksBuildIndex() {
    // given
    upgrade(schemaWith(product(NAME_INDEX)), AddDeferredIndex.class);

    // when
    List<DeferredIndexBuildOutcome> outcomes = buildAll();

    // then
    assertEquals(List.of(DeferredIndexBuildOutcome.BUILT), outcomes);
    assertEquals(Set.of("PRODUCT_NAME_1[NAME]"), physicalIndexes("Product"));
    assertEquals(List.of(), outstanding());
  }


  /**
   * P3: before the index is built, the database still matches the schema, so no upgrade is needed.
   */
  @Test
  public void testRestartBeforeBuildNeedsNoUpgrade() {
    // given
    upgrade(schemaWith(product(NAME_INDEX)), AddDeferredIndex.class);

    // when
    UpgradePath path = findPath(schemaWith(product(NAME_INDEX)), AddDeferredIndex.class);

    // then
    assertFalse(path.hasStepsToApply());
  }


  /**
   * P4: a later upgrade runs while the index is outstanding, and the index stays outstanding.
   */
  @Test
  public void testLaterUpgradeCarriesOutstandingIndexForward() {
    // given
    upgrade(schemaWith(product(NAME_INDEX)), AddDeferredIndex.class);

    // when
    upgrade(schemaWith(product(NAME_INDEX, CATEGORY_INDEX)), AddDeferredIndex.class, AddImmediateIndex.class);

    // then
    assertEquals(List.of(NAME_INDEX_ROW), outstanding());
    assertEquals(Set.of("PRODUCT_CATEGORY_1[CATEGORY]"), physicalIndexes("Product"));
  }


  /**
   * A later upgrade that starts with an outstanding index leaves the deployed views alone: the source schema still has
   * its views after the outstanding index is added to it.
   */
  @Test
  public void testLaterUpgradeKeepsViews() {
    // given
    upgrade(schemaWithView(product(NAME_INDEX)), AddDeferredIndex.class);

    // when
    upgrade(schemaWithView(product(NAME_INDEX, CATEGORY_INDEX)), AddDeferredIndex.class, AddImmediateIndex.class);

    // then
    assertEquals(List.of(NAME_INDEX_ROW), outstanding());
    assertEquals(3, queryNumber(select(count()).from(tableRef("ProductView"))));
  }


  /**
   * P5: removing an outstanding index in a later upgrade deletes its row and drops nothing.
   */
  @Test
  public void testRemoveOutstandingIndex() {
    // given
    upgrade(schemaWith(product(NAME_INDEX)), AddDeferredIndex.class);

    // when
    upgrade(schemaWith(product()), AddDeferredIndex.class, RemoveDeferredIndex.class);

    // then
    assertEquals(List.of(), outstanding());
    assertEquals(Set.of(), physicalIndexes("Product"));
  }


  /**
   * P5: renaming an outstanding index in a later upgrade renames its row.
   */
  @Test
  public void testRenameOutstandingIndex() {
    // given
    upgrade(schemaWith(product(NAME_INDEX)), AddDeferredIndex.class);

    // when
    upgrade(schemaWith(product(index("Product_Name_3").columns("name"))), AddDeferredIndex.class, RenameDeferredIndex.class);

    // then
    assertEquals(List.of("Product.Product_Name_3[name] PENDING"), outstanding());
    assertEquals(Set.of(), physicalIndexes("Product"));
  }


  /**
   * Renaming a parked outstanding index in a later upgrade renames its row and keeps it parked; the views over the
   * table are kept.
   */
  @Test
  public void testRenameParkedIndex() {
    // given
    upgrade(schemaWithView(product(NAME_INDEX)), AddDeferredIndex.class);
    park("Product_Name_1");

    // when
    upgrade(schemaWithView(product(index("Product_Name_3").columns("name"))), AddDeferredIndex.class, RenameDeferredIndex.class);

    // then
    assertEquals(List.of("Product.Product_Name_3[name] PARKED"), outstanding());
    assertEquals(Set.of(), physicalIndexes("Product"));
    assertEquals(3, queryNumber(select(count()).from(tableRef("ProductView"))));
  }


  /**
   * Removing a parked outstanding index in a later upgrade deletes its row and drops nothing; the views over the table
   * are kept.
   */
  @Test
  public void testRemoveParkedIndex() {
    // given
    upgrade(schemaWithView(product(NAME_INDEX)), AddDeferredIndex.class);
    park("Product_Name_1");

    // when
    upgrade(schemaWithView(product()), AddDeferredIndex.class, RemoveDeferredIndex.class);

    // then
    assertEquals(List.of(), outstanding());
    assertEquals(Set.of(), physicalIndexes("Product"));
    assertEquals(3, queryNumber(select(count()).from(tableRef("ProductView"))));
  }


  /**
   * Decision 2: steps that defer indexes on different tables do not depend on each other in the graph-based upgrade,
   * so they can run in parallel.
   */
  @Test
  public void testDeferringStepsOnDifferentTablesAreIndependent() {
    // given
    assumeTrue(walk == Walk.GRAPH);
    deploy(schema(deployedViewsTable(), upgradeAuditTable(), deferredIndexesTable(), product(), vendor()));

    // when
    GraphBasedUpgrade graph = findPath(schemaWith(product(NAME_INDEX), vendor(VENDOR_NAME_INDEX)), AddDeferredIndex.class, AddDeferredVendorIndex.class)
        .getGraphBasedUpgradeUpgrade();

    // then
    assertEquals(Set.of("root"),
      node(graph, AddDeferredVendorIndex.class).getParents().stream().map(GraphBasedUpgradeNode::getName).collect(toSet()));
  }


  /**
   * P5: changing an outstanding index into an ordinary one deletes its row and builds the new index.
   */
  @Test
  public void testChangeOutstandingIndexToImmediate() {
    // given
    upgrade(schemaWith(product(NAME_INDEX)), AddDeferredIndex.class);

    // when
    upgrade(schemaWith(product(index("Product_Name_1").columns("name", "category"))),
      AddDeferredIndex.class, ChangeDeferredIndexToImmediate.class);

    // then
    assertEquals(List.of(), outstanding());
    assertEquals(Set.of("PRODUCT_NAME_1[NAME, CATEGORY]"), physicalIndexes("Product"));
  }


  /**
   * P5: changing an outstanding index into another deferred one replaces its row and builds nothing.
   */
  @Test
  public void testChangeOutstandingIndexToDeferred() {
    // given
    upgrade(schemaWith(product(NAME_INDEX)), AddDeferredIndex.class);

    // when
    upgrade(schemaWith(product(index("Product_Name_1").columns("name", "category"))),
      AddDeferredIndex.class, ChangeDeferredIndexToDeferred.class);

    // then
    assertEquals(List.of("Product.Product_Name_1[name, category] PENDING"), outstanding());
    assertEquals(Set.of(), physicalIndexes("Product"));
  }


  /**
   * P6: renaming a column of an outstanding index updates the columns of its row.
   */
  @Test
  public void testRenameIndexedColumn() {
    // given
    upgrade(schemaWith(product(NAME_INDEX)), AddDeferredIndex.class);

    // when
    upgrade(schemaWith(productWithTitle()), AddDeferredIndex.class, RenameIndexedColumn.class);

    // then
    assertEquals(List.of("Product.Product_Name_1[title] PENDING"), outstanding());
    assertEquals(Set.of(), physicalIndexes("Product"));
  }


  /**
   * P6: the build after a column rename uses the new column name.
   */
  @Test
  public void testBuildAfterColumnRename() {
    // given
    upgrade(schemaWith(product(NAME_INDEX)), AddDeferredIndex.class);
    upgrade(schemaWith(productWithTitle()), AddDeferredIndex.class, RenameIndexedColumn.class);

    // when
    List<DeferredIndexBuildOutcome> outcomes = buildAll();

    // then
    assertEquals(List.of(DeferredIndexBuildOutcome.BUILT), outcomes);
    assertEquals(Set.of("PRODUCT_NAME_1[TITLE]"), physicalIndexes("Product"));
  }


  /**
   * P6: removing a column of an outstanding index deletes its row, and removing the index afterwards drops nothing.
   */
  @Test
  public void testRemoveIndexedColumn() {
    // given
    upgrade(schemaWith(product(NAME_INDEX)), AddDeferredIndex.class);

    // when
    upgrade(schemaWith(table("Product").columns(ID, CATEGORY)), AddDeferredIndex.class, RemoveIndexedColumn.class);

    // then
    assertEquals(List.of(), outstanding());
    assertEquals(Set.of(), physicalIndexes("Product"));
  }


  /**
   * P6: renaming the table of an outstanding index updates the table of its row.
   */
  @Test
  public void testRenameTable() {
    // given
    upgrade(schemaWith(product(NAME_INDEX)), AddDeferredIndex.class);

    // when
    upgrade(schemaWith(item(NAME_INDEX)), AddDeferredIndex.class, RenameProductTable.class);

    // then
    assertEquals(List.of("Item.Product_Name_1[name] PENDING"), outstanding());
    assertEquals(Set.of(), physicalIndexes("Item"));
  }


  /**
   * P6: the build after a table rename builds the index on the renamed table.
   */
  @Test
  public void testBuildAfterTableRename() {
    // given
    upgrade(schemaWith(product(NAME_INDEX)), AddDeferredIndex.class);
    upgrade(schemaWith(item(NAME_INDEX)), AddDeferredIndex.class, RenameProductTable.class);

    // when
    List<DeferredIndexBuildOutcome> outcomes = buildAll();

    // then
    assertEquals(List.of(DeferredIndexBuildOutcome.BUILT), outcomes);
    assertEquals(Set.of("PRODUCT_NAME_1[NAME]"), physicalIndexes("Item"));
  }


  /**
   * P6: removing the table of an outstanding index deletes its row.
   */
  @Test
  public void testRemoveTable() {
    // given
    upgrade(schemaWith(product(NAME_INDEX)), AddDeferredIndex.class);

    // when
    upgrade(schemaWith(), AddDeferredIndex.class, RemoveProductTable.class);

    // then
    assertEquals(List.of(), outstanding());
  }


  /**
   * P7: changing a column of an outstanding index leaves the index outstanding.
   */
  @Test
  public void testWidenIndexedColumn() {
    // given
    upgrade(schemaWith(product(NAME_INDEX)), AddDeferredIndex.class);

    // when
    upgrade(schemaWith(productWithWideName()), AddDeferredIndex.class, WidenIndexedColumn.class);

    // then
    assertEquals(List.of(NAME_INDEX_ROW), outstanding());
    assertEquals(Set.of(), physicalIndexes("Product"));
  }


  /**
   * P7: the build after a column change builds the index on the changed column.
   */
  @Test
  public void testBuildAfterColumnChange() {
    // given
    upgrade(schemaWith(product(NAME_INDEX)), AddDeferredIndex.class);
    upgrade(schemaWith(productWithWideName()), AddDeferredIndex.class, WidenIndexedColumn.class);

    // when
    List<DeferredIndexBuildOutcome> outcomes = buildAll();

    // then
    assertEquals(List.of(DeferredIndexBuildOutcome.BUILT), outcomes);
    assertEquals(Set.of("PRODUCT_NAME_1[NAME]"), physicalIndexes("Product"));
  }


  /**
   * P8: an index deferred and renamed in the same upgrade is outstanding under its new name.
   */
  @Test
  public void testAddThenRenameInOneUpgrade() {
    // when
    upgrade(schemaWith(product(index("Product_Name_3").columns("name"))), AddDeferredIndex.class, RenameDeferredIndex.class);

    // then
    assertEquals(List.of("Product.Product_Name_3[name] PENDING"), outstanding());
    assertEquals(Set.of(), physicalIndexes("Product"));
  }


  /**
   * P8: an index deferred and removed in the same upgrade leaves nothing behind.
   */
  @Test
  public void testAddThenRemoveInOneUpgrade() {
    // when
    upgrade(schemaWith(product()), AddDeferredIndex.class, RemoveDeferredIndex.class);

    // then
    assertEquals(List.of(), outstanding());
    assertEquals(Set.of(), physicalIndexes("Product"));
  }


  /**
   * P8: an index deferred and then changed into an ordinary index in the same upgrade is built.
   */
  @Test
  public void testAddThenChangeToImmediateInOneUpgrade() {
    // when
    upgrade(schemaWith(product(index("Product_Name_1").columns("name", "category"))),
      AddDeferredIndex.class, ChangeDeferredIndexToImmediate.class);

    // then
    assertEquals(List.of(), outstanding());
    assertEquals(Set.of("PRODUCT_NAME_1[NAME, CATEGORY]"), physicalIndexes("Product"));
  }


  /**
   * N6: an index deferred and then its table renamed in the same upgrade is outstanding on the new table name.
   */
  @Test
  public void testAddThenRenameTableInOneUpgrade() {
    // when
    upgrade(schemaWith(item(NAME_INDEX)), AddDeferredIndex.class, RenameProductTable.class);

    // then
    assertEquals(List.of("Item.Product_Name_1[name] PENDING"), outstanding());
    assertEquals(Set.of(), physicalIndexes("Item"));
  }


  /**
   * P9: a table created from a select is populated, and the deferred index added to it is outstanding.
   */
  @Test
  public void testAddTableFromThenDeferredIndex() {
    // when
    upgrade(schemaWith(product(), productCopy()), CopyProductTable.class);

    // then
    assertEquals(List.of("ProductCopy.ProductCopy_Name_1[name] PENDING"), outstanding());
    assertEquals(Set.of(), physicalIndexes("ProductCopy"));
    assertEquals(3, queryNumber(select(count()).from(tableRef("ProductCopy"))));
  }


  /**
   * P9: the deferred index on a table created from a select is built by the build tasks.
   */
  @Test
  public void testBuildAfterAddTableFrom() {
    // given
    upgrade(schemaWith(product(), productCopy()), CopyProductTable.class);

    // when
    List<DeferredIndexBuildOutcome> outcomes = buildAll();

    // then
    assertEquals(List.of(DeferredIndexBuildOutcome.BUILT), outcomes);
    assertEquals(Set.of("PRODUCTCOPY_NAME_1[NAME]"), physicalIndexes("ProductCopy"));
  }


  /**
   * P10: a deferred index declared with a new table is created with the table.
   */
  @Test
  public void testAddTableIgnoresDeferral() {
    // when
    upgrade(schemaWith(product(), supplier()), AddTableWithDeferredIndex.class);

    // then
    assertEquals(List.of(), outstanding());
    assertEquals(Set.of("SUPPLIER_NAME_1[NAME]"), physicalIndexes("Supplier"));
  }


  /**
   * P11, R5: a deferred index matching a {@code _PRF} index is made by renaming that index, so nothing is outstanding.
   * Only dialects that report {@code _PRF} indexes run this test.
   */
  @Test
  public void testMatchingPrfIndexIsRenamed() {
    // given
    assumeTrue(reportsIgnoredIndexes());
    sqlScriptExecutorProvider.get().execute(connectionResources.sqlDialect().addIndexStatements(product(),
      index("Product_PRF1").columns("name")));

    // when
    upgrade(schemaWith(product(NAME_INDEX)), AddDeferredIndex.class);

    // then
    assertEquals(List.of(), outstanding());
    assertEquals(Set.of("PRODUCT_NAME_1[NAME]"), physicalIndexes("Product"));
  }


  /**
   * P12: a deferred index named in the force-immediate list is built during the upgrade.
   */
  @Test
  public void testForceImmediate() {
    // given
    config.setForceImmediateIndexes(Set.of("Product_Name_1"));

    // when
    upgrade(schemaWith(product(NAME_INDEX)), AddDeferredIndex.class);

    // then
    assertEquals(List.of(), outstanding());
    assertEquals(Set.of("PRODUCT_NAME_1[NAME]"), physicalIndexes("Product"));
  }


  /**
   * P12: an ordinary index named in the force-deferred list is deferred.
   */
  @Test
  public void testForceDeferred() {
    // given
    config.setForceDeferredIndexes(Set.of("Product_Category_1"));

    // when
    upgrade(schemaWith(product(CATEGORY_INDEX)), AddImmediateIndex.class);

    // then
    assertEquals(List.of("Product.Product_Category_1[category] PENDING"), outstanding());
    assertEquals(Set.of(), physicalIndexes("Product"));
  }


  /**
   * P13: with the feature switched off, a later upgrade still runs while an index is outstanding.
   */
  @Test
  public void testSwitchOffKeepsOutstandingIndexes() {
    // given
    upgrade(schemaWith(product(NAME_INDEX)), AddDeferredIndex.class);
    config.setDeferredIndexCreationEnabled(false);

    // when
    upgrade(schemaWith(product(NAME_INDEX, CATEGORY_INDEX)), AddDeferredIndex.class, AddImmediateIndex.class);

    // then
    assertEquals(List.of(NAME_INDEX_ROW), outstanding());
    assertEquals(Set.of("PRODUCT_CATEGORY_1[CATEGORY]"), physicalIndexes("Product"));
  }


  /**
   * P13: with the feature switched off, outstanding indexes are still built.
   */
  @Test
  public void testSwitchOffStillBuilds() {
    // given
    upgrade(schemaWith(product(NAME_INDEX)), AddDeferredIndex.class);
    config.setDeferredIndexCreationEnabled(false);

    // when
    List<DeferredIndexBuildOutcome> outcomes = buildAll();

    // then
    assertEquals(List.of(DeferredIndexBuildOutcome.BUILT), outcomes);
    assertEquals(Set.of("PRODUCT_NAME_1[NAME]"), physicalIndexes("Product"));
  }


  /**
   * P14: an index created by hand only has its row cleared.
   */
  @Test
  public void testIndexCreatedByHand() {
    // given
    upgrade(schemaWith(product(NAME_INDEX)), AddDeferredIndex.class);
    sqlScriptExecutorProvider.get().execute(connectionResources.sqlDialect().addIndexStatements(product(),
      index("Product_Name_1").columns("name")));

    // when
    List<DeferredIndexBuildOutcome> outcomes = buildAll();

    // then
    assertEquals(List.of(DeferredIndexBuildOutcome.ALREADY_BUILT), outcomes);
    assertEquals(List.of(), outstanding());
  }


  /**
   * P16: a unique deferred index over unique data is built unique.
   */
  @Test
  public void testUniqueDeferredIndex() {
    // given
    upgrade(schemaWith(product(index("Product_Name_2").unique().columns("name"))), AddDeferredUniqueIndex.class);

    // when
    List<DeferredIndexBuildOutcome> outcomes = buildAll();

    // then
    assertEquals(List.of(DeferredIndexBuildOutcome.BUILT), outcomes);
    assertEquals(Set.of("PRODUCT_NAME_2[NAME] UNIQUE"), physicalIndexes("Product"));
  }


  /**
   * Decision 4: an outstanding index that is in the database after all, for example because the build finished but
   * its row was not deleted, is dropped when a later upgrade removes it.
   */
  @Test
  public void testRemoveOutstandingIndexThatIsPresent() {
    // given
    upgrade(schemaWith(product(NAME_INDEX)), AddDeferredIndex.class);
    sqlScriptExecutorProvider.get().execute(connectionResources.sqlDialect().addIndexStatements(product(),
      index("Product_Name_1").columns("name")));

    // when
    upgrade(schemaWith(product()), AddDeferredIndex.class, RemoveDeferredIndex.class);

    // then
    assertEquals(List.of(), outstanding());
    assertEquals(Set.of(), physicalIndexes("Product"));
  }


  /**
   * R1: with the feature off, a deferred index is built during the upgrade.
   */
  @Test
  public void testFeatureOffBuildsImmediately() {
    // given
    config.setDeferredIndexCreationEnabled(false);

    // when
    upgrade(schemaWith(product(NAME_INDEX)), AddDeferredIndex.class);

    // then
    assertEquals(List.of(), outstanding());
    assertEquals(Set.of("PRODUCT_NAME_1[NAME]"), physicalIndexes("Product"));
  }


  /**
   * R2: an ordinary index is built during the upgrade.
   */
  @Test
  public void testOrdinaryIndexBuiltImmediately() {
    // when
    upgrade(schemaWith(product(CATEGORY_INDEX)), AddImmediateIndex.class);

    // then
    assertEquals(List.of(), outstanding());
    assertEquals(Set.of("PRODUCT_CATEGORY_1[CATEGORY]"), physicalIndexes("Product"));
  }


  /**
   * R4: once built, a deferred index is checked like any other, so losing it makes the schema not match.
   */
  @Test
  public void testDroppedBuiltIndexFailsValidation() {
    // given
    upgrade(schemaWith(product(NAME_INDEX)), AddDeferredIndex.class);
    buildAll();
    sqlScriptExecutorProvider.get().execute(connectionResources.sqlDialect().indexDropStatements(product(), NAME_INDEX));

    // when / then
    assertThrows(NoUpgradePathExistsException.class, () -> findPath(schemaWith(product(NAME_INDEX)), AddDeferredIndex.class));
  }


  /**
   * Decision 2: the first upgrade, which creates the registry, already defers the indexes of steps sequenced after
   * the registry step.
   */
  @Test
  public void testFirstUpgradeDefersAfterRegistryStep() {
    // given
    deploy(schema(deployedViewsTable(), upgradeAuditTable(), product()));

    // when
    upgrade(schemaWith(product(NAME_INDEX)), createDeferredIndexesStep(), AddDeferredIndexAfterRegistry.class);

    // then
    assertEquals(List.of(NAME_INDEX_ROW), outstanding());
    assertEquals(Set.of(), physicalIndexes("Product"));
  }


  /**
   * Decision 2: in the first upgrade, steps sequenced before the registry step build their indexes.
   */
  @Test
  public void testFirstUpgradeBuildsBeforeRegistryStep() {
    // given
    deploy(schema(deployedViewsTable(), upgradeAuditTable(), product()));

    // when
    upgrade(schemaWith(product(NAME_INDEX)), createDeferredIndexesStep(), AddDeferredIndex.class);

    // then
    assertEquals(List.of(), outstanding());
    assertEquals(Set.of("PRODUCT_NAME_1[NAME]"), physicalIndexes("Product"));
  }


  /**
   * Decision 2, graph-based upgrade: in the first upgrade, the step deferring an index depends on the step that creates
   * the registry, so the two never run in parallel.
   */
  @Test
  public void testFirstUpgradeGraphOrdersDeferralAfterRegistryStep() {
    // given
    assumeTrue(walk == Walk.GRAPH);
    deploy(schema(deployedViewsTable(), upgradeAuditTable(), product()));

    // when
    GraphBasedUpgrade graph = findPath(schemaWith(product(NAME_INDEX)), createDeferredIndexesStep(), AddDeferredIndexAfterRegistry.class)
        .getGraphBasedUpgradeUpgrade();

    // then
    assertEquals(Set.of(createDeferredIndexesStep().getName()),
      node(graph, AddDeferredIndexAfterRegistry.class).getParents().stream().map(GraphBasedUpgradeNode::getName).collect(toSet()));
  }


  /**
   * Decision 2, with the dependencies of the deferring step declared by annotation: the graph-based upgrade takes the
   * annotation instead of the tables the step touches, and the registry step still runs first because it runs alone.
   */
  @Test
  public void testFirstUpgradeGraphOrdersAnnotatedDeferralAfterRegistryStep() {
    // given
    assumeTrue(walk == Walk.GRAPH);
    deploy(schema(deployedViewsTable(), upgradeAuditTable(), product()));

    // when
    GraphBasedUpgrade graph = findPath(schemaWith(product(NAME_INDEX)), createDeferredIndexesStep(), AddDeferredIndexAfterRegistryAnnotated.class)
        .getGraphBasedUpgradeUpgrade();

    // then
    assertEquals(Set.of(createDeferredIndexesStep().getName()),
      node(graph, AddDeferredIndexAfterRegistryAnnotated.class).getParents().stream().map(GraphBasedUpgradeNode::getName).collect(toSet()));
  }


  /**
   * Decision 8: an update turned into a copy of the table by the update-to-CTAS adaptor keeps the index outstanding.
   */
  @Test
  public void testCtasUpdateKeepsIndexOutstanding() {
    // given
    config.setSchemaChangeToSchemaAdaptor(new UpdateToCtasAdaptor());
    upgrade(schemaWith(product(NAME_INDEX)), AddDeferredIndex.class);

    // when
    upgrade(schemaWith(product(NAME_INDEX)), AddDeferredIndex.class, UpdateCategoriesWithCtas.class);

    // then: the adaptor names the table as the database reports it, which only differs in case
    assertEquals(List.of(NAME_INDEX_ROW.toUpperCase(Locale.ROOT)),
      outstanding().stream().map(row -> row.toUpperCase(Locale.ROOT)).collect(toList()));
    assertEquals(Set.of(), physicalIndexes("Product"));
    assertEquals(3, queryNumber(select(count()).from(tableRef("Product")).where(field("category").eq("Food"))));
  }


  /**
   * Applies the steps the way this test run walks the upgrade.
   */
  @SafeVarargs
  private void upgrade(Schema targetSchema, Class<? extends UpgradeStep>... steps) {
    List<Class<? extends UpgradeStep>> stepList = Arrays.asList(steps);
    if (walk == Walk.INLINE) {
      Upgrade.performUpgrade(targetSchema, stepList, connectionResources, config, viewDeploymentValidator);
    } else {
      upgradeThroughGraph(targetSchema, stepList);
    }
  }


  /**
   * Runs the graph-based upgrade one node at a time, in an order the graph allows.
   */
  private void upgradeThroughGraph(Schema targetSchema, List<Class<? extends UpgradeStep>> steps) {
    UpgradePath path = upgradeFactory.withUpgradeConfiguration(config).create(connectionResources)
        .findPath(targetSchema, steps, List.of(), connectionResources.getDataSource());
    try {
      if (!path.hasStepsToApply()) {
        return;
      }
      GraphBasedUpgrade graph = path.getGraphBasedUpgradeUpgrade();
      SqlScriptExecutor executor = sqlScriptExecutorProvider.get(new LoggingSqlScriptVisitor());
      executor.execute(graph.getPreUpgradeStatements());
      GraphBasedUpgradeTraversalService traversal = traversalServiceFactory.create(graph);
      while (!traversal.allNodesCompleted()) {
        GraphBasedUpgradeNode node = traversal.nextNode().orElseThrow(() -> new IllegalStateException("No node ready"));
        executor.execute(node.getUpgradeStatements());
        traversal.completeNode(node);
      }
      executor.execute(graph.getPostUpgradeStatements());
    } finally {
      upgradeStatusTableServiceFactory.create(connectionResources).tidyUp(connectionResources.getDataSource());
    }
  }


  /**
   * @return the upgrade path to the target schema, as a restart would find it.
   */
  @SafeVarargs
  private UpgradePath findPath(Schema targetSchema, Class<? extends UpgradeStep>... steps) {
    return upgradeFactory.withUpgradeConfiguration(config).create(connectionResources)
        .findPath(targetSchema, Arrays.asList(steps), List.of(), connectionResources.getDataSource());
  }


  /**
   * @return the node of the step in the graph.
   */
  private GraphBasedUpgradeNode node(GraphBasedUpgrade graph, Class<? extends UpgradeStep> step) {
    Deque<GraphBasedUpgradeNode> toVisit = new ArrayDeque<>(List.of(graph.getRoot()));
    while (!toVisit.isEmpty()) {
      GraphBasedUpgradeNode node = toVisit.pop();
      if (node.getName().equals(step.getName())) {
        return node;
      }
      toVisit.addAll(node.getChildren());
    }
    throw new IllegalArgumentException(step.getName() + " is not in the graph");
  }


  /**
   * @return the step that creates the registry table.
   */
  private Class<? extends UpgradeStep> createDeferredIndexesStep() {
    return UpgradeSteps.LIST.stream()
        .filter(step -> step.getSimpleName().equals("CreateDeferredIndexes"))
        .findFirst()
        .orElseThrow();
  }


  /**
   * Replaces every table with the schema and inserts three products.
   */
  private void deploy(Schema schema) {
    schemaManager.dropAllViews();
    schemaManager.dropAllTables();
    schemaManager.mutateToSupportSchema(schema, TruncationBehavior.ALWAYS);
    insertProduct(1, "Apple", "Fruit");
    insertProduct(2, "Pear", "Fruit");
    insertProduct(3, "Leek", "Vegetable");
  }


  /**
   * Inserts a product.
   */
  private void insertProduct(long id, String name, String category) {
    sqlScriptExecutorProvider.get().execute(connectionResources.sqlDialect().convertStatementToSQL(
      insert().into(tableRef("Product")).values(literal(id).as("id"), literal(name).as("name"), literal(category).as("category"))));
  }


  /**
   * @return the upgrade tables, the registry and the tables given.
   */
  private Schema schemaWith(Table... tables) {
    List<Table> all = new ArrayList<>(List.of(deployedViewsTable(), upgradeAuditTable(), deferredIndexesTable()));
    all.addAll(Arrays.asList(tables));
    return schema(all);
  }


  /**
   * @return the upgrade tables, the registry, the tables given and a view over Product.
   */
  private Schema schemaWithView(Table... tables) {
    return schema(schemaWith(tables), schema(view("ProductView", select(field("id"), field("name")).from(tableRef("Product")))));
  }


  /**
   * @return the Vendor table with the indexes.
   */
  private Table vendor(Index... indexes) {
    return table("Vendor").columns(ID, NAME).indexes(indexes);
  }


  /**
   * Parks the outstanding index of Product, as a build that cannot succeed would.
   */
  private void park(String indexName) {
    new DeferredIndexesDAO(connectionResources.getDataSource(), connectionResources.sqlDialect())
        .recordFailure("Product", indexName, DeferredIndexStatus.PARKED, "duplicate keys");
  }


  /**
   * @return the Product table with the indexes.
   */
  private Table product(Index... indexes) {
    return table("Product").columns(ID, NAME, CATEGORY).indexes(indexes);
  }


  /**
   * @return Product after its name column was renamed to title.
   */
  private Table productWithTitle() {
    return table("Product").columns(ID, column("title", DataType.STRING, 50), CATEGORY)
        .indexes(index("Product_Name_1").columns("title"));
  }


  /**
   * @return Product after its name column was widened to 80 characters.
   */
  private Table productWithWideName() {
    return table("Product").columns(ID, column("name", DataType.STRING, 80), CATEGORY).indexes(NAME_INDEX);
  }


  /**
   * @return Product renamed to Item, with the indexes.
   */
  private Table item(Index... indexes) {
    return table("Item").columns(ID, NAME, CATEGORY).indexes(indexes);
  }


  /**
   * @return the copy of Product with its deferred index.
   */
  private Table productCopy() {
    return table("ProductCopy").columns(ID, NAME).indexes(index("ProductCopy_Name_1").columns("name"));
  }


  /**
   * @return the Supplier table with its index.
   */
  private Table supplier() {
    return table("Supplier").columns(ID, NAME).indexes(index("Supplier_Name_1").columns("name"));
  }


  /**
   * @return the outstanding indexes, as "table.index[columns] status".
   */
  private List<String> outstanding() {
    return service().getOutstanding().stream()
        .map(row -> row.getTableName() + "." + row.getIndexName() + row.getColumnNames() + " " + row.getStatus())
        .collect(toList());
  }


  /**
   * @return what running every build task did, in order.
   */
  private List<DeferredIndexBuildOutcome> buildAll() {
    return service().getBuildTasks().stream().map(DeferredIndexBuildTask::run).collect(toList());
  }


  /**
   * @return the service an adopter would use for this schema.
   */
  private DeferredIndexService service() {
    return new DeferredIndexService.Factory().create(connectionResources, config);
  }


  /**
   * @return the indexes in the database on the table, as "NAME[COLUMNS]", followed by " UNIQUE" when unique.
   */
  private Set<String> physicalIndexes(String tableName) {
    try (SchemaResource schemaResource = connectionResources.openSchemaResource()) {
      return schemaResource.getTable(tableName).indexes().stream()
          .map(index -> (index.getName() + index.columnNames() + (index.isUnique() ? " unique" : "")).toUpperCase(Locale.ROOT))
          .collect(toSet());
    }
  }


  /**
   * @return whether the dialect reports {@code _PRF} indexes, which upgrades rename into matching new indexes.
   */
  private boolean reportsIgnoredIndexes() {
    try (SchemaResource schemaResource = connectionResources.openSchemaResource()) {
      return schemaResource.getAdditionalMetadata().isPresent();
    }
  }


  /**
   * @return the single number the query returns.
   */
  private int queryNumber(SelectStatement query) {
    return sqlScriptExecutorProvider.get().executeQuery(connectionResources.sqlDialect().convertStatementToSQL(query),
      resultSet -> resultSet.next() ? resultSet.getInt(1) : -1);
  }
}
