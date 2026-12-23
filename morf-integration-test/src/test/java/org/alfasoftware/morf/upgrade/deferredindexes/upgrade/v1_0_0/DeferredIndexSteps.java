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

package org.alfasoftware.morf.upgrade.deferredindexes.upgrade.v1_0_0;

import static org.alfasoftware.morf.metadata.SchemaUtils.column;
import static org.alfasoftware.morf.metadata.SchemaUtils.index;
import static org.alfasoftware.morf.metadata.SchemaUtils.table;
import static org.alfasoftware.morf.sql.SqlUtils.field;
import static org.alfasoftware.morf.sql.SqlUtils.literal;
import static org.alfasoftware.morf.sql.SqlUtils.select;
import static org.alfasoftware.morf.sql.SqlUtils.tableRef;
import static org.alfasoftware.morf.sql.UpdateStatement.update;

import org.alfasoftware.morf.metadata.Column;
import org.alfasoftware.morf.metadata.DataType;
import org.alfasoftware.morf.metadata.Index;
import org.alfasoftware.morf.metadata.Table;
import org.alfasoftware.morf.upgrade.DataEditor;
import org.alfasoftware.morf.upgrade.SchemaEditor;
import org.alfasoftware.morf.upgrade.Sequence;
import org.alfasoftware.morf.upgrade.UUID;
import org.alfasoftware.morf.upgrade.UpgradeModifies;
import org.alfasoftware.morf.upgrade.UpgradeStep;

/**
 * Upgrade steps used by the deferred index integration tests. They all work on a Product table with the columns id,
 * name STRING(50) and category STRING(20).
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
public final class DeferredIndexSteps {

  /** The deferred index on Product.name that most steps work on. */
  public static final Index NAME_INDEX = index("Product_Name_1").deferred().columns("name");

  /** The ordinary index on Product.category. */
  public static final Index CATEGORY_INDEX = index("Product_Category_1").columns("category");

  /** A deferred index on the Vendor table. */
  public static final Index VENDOR_NAME_INDEX = index("Vendor_Name_1").deferred().columns("name");

  /** The name column as created by the tests. */
  public static final Column NAME = column("name", DataType.STRING, 50);


  /**
   * Not instantiated: the steps are the nested classes.
   */
  private DeferredIndexSteps() {
  }


  /**
   * Gives the steps a JIRA id and a description.
   */
  abstract static class Step implements UpgradeStep {

    /**
     * @see org.alfasoftware.morf.upgrade.UpgradeStep#getJiraId()
     */
    @Override
    public String getJiraId() {
      return "MORF-141";
    }


    /**
     * @see org.alfasoftware.morf.upgrade.UpgradeStep#getDescription()
     */
    @Override
    public String getDescription() {
      return getClass().getSimpleName();
    }
  }


  /**
   * Adds the deferred index Product_Name_1 on name.
   */
  @Sequence(1001)
  @UUID("db8fa51f-de7f-4438-abd0-7853644875c6")
  public static class AddDeferredIndex extends Step {

    /**
     * @see org.alfasoftware.morf.upgrade.UpgradeStep#execute(SchemaEditor, DataEditor)
     */
    @Override
    public void execute(SchemaEditor schema, DataEditor data) {
      schema.addIndex("Product", NAME_INDEX);
    }
  }


  /**
   * Adds the ordinary index Product_Category_1 on category.
   */
  @Sequence(1002)
  @UUID("1c00457d-d3dd-4b30-b012-2741b5a510b2")
  public static class AddImmediateIndex extends Step {

    /**
     * @see org.alfasoftware.morf.upgrade.UpgradeStep#execute(SchemaEditor, DataEditor)
     */
    @Override
    public void execute(SchemaEditor schema, DataEditor data) {
      schema.addIndex("Product", CATEGORY_INDEX);
    }
  }


  /**
   * Adds the deferred unique index Product_Name_2 on name.
   */
  @Sequence(1003)
  @UUID("b79940b5-a80d-47c2-9513-5aaf9f7de87a")
  public static class AddDeferredUniqueIndex extends Step {

    /**
     * @see org.alfasoftware.morf.upgrade.UpgradeStep#execute(SchemaEditor, DataEditor)
     */
    @Override
    public void execute(SchemaEditor schema, DataEditor data) {
      schema.addIndex("Product", index("Product_Name_2").unique().deferred().columns("name"));
    }
  }


  /**
   * Removes Product_Name_1.
   */
  @Sequence(2001)
  @UUID("cda53533-3923-4982-8662-4cbb7437435f")
  public static class RemoveDeferredIndex extends Step {

    /**
     * @see org.alfasoftware.morf.upgrade.UpgradeStep#execute(SchemaEditor, DataEditor)
     */
    @Override
    public void execute(SchemaEditor schema, DataEditor data) {
      schema.removeIndex("Product", NAME_INDEX);
    }
  }


  /**
   * Renames Product_Name_1 to Product_Name_3.
   */
  @Sequence(2002)
  @UUID("bd621be1-d3af-43ed-aa44-81da57d90f6c")
  public static class RenameDeferredIndex extends Step {

    /**
     * @see org.alfasoftware.morf.upgrade.UpgradeStep#execute(SchemaEditor, DataEditor)
     */
    @Override
    public void execute(SchemaEditor schema, DataEditor data) {
      schema.renameIndex("Product", "Product_Name_1", "Product_Name_3");
    }
  }


  /**
   * Changes Product_Name_1 into an ordinary index on name and category.
   */
  @Sequence(2003)
  @UUID("e4199d1b-8206-45d2-935c-0df9a72dc79a")
  public static class ChangeDeferredIndexToImmediate extends Step {

    /**
     * @see org.alfasoftware.morf.upgrade.UpgradeStep#execute(SchemaEditor, DataEditor)
     */
    @Override
    public void execute(SchemaEditor schema, DataEditor data) {
      schema.changeIndex("Product", NAME_INDEX, index("Product_Name_1").columns("name", "category"));
    }
  }


  /**
   * Changes Product_Name_1 into a deferred index on name and category.
   */
  @Sequence(2004)
  @UUID("8e4278be-fa65-4e76-a187-8b0e6a7e3cc3")
  public static class ChangeDeferredIndexToDeferred extends Step {

    /**
     * @see org.alfasoftware.morf.upgrade.UpgradeStep#execute(SchemaEditor, DataEditor)
     */
    @Override
    public void execute(SchemaEditor schema, DataEditor data) {
      schema.changeIndex("Product", NAME_INDEX, index("Product_Name_1").deferred().columns("name", "category"));
    }
  }


  /**
   * Renames the name column to title.
   */
  @Sequence(2005)
  @UUID("75b239a4-eebd-4950-8ea9-f74ed1a982f3")
  public static class RenameIndexedColumn extends Step {

    /**
     * @see org.alfasoftware.morf.upgrade.UpgradeStep#execute(SchemaEditor, DataEditor)
     */
    @Override
    public void execute(SchemaEditor schema, DataEditor data) {
      schema.changeColumn("Product", NAME, column("title", DataType.STRING, 50));
    }
  }


  /**
   * Removes the name column, then Product_Name_1.
   */
  @Sequence(2006)
  @UUID("bffa4bc6-5366-4a6e-a1c6-61ce54bf507c")
  public static class RemoveIndexedColumn extends Step {

    /**
     * @see org.alfasoftware.morf.upgrade.UpgradeStep#execute(SchemaEditor, DataEditor)
     */
    @Override
    public void execute(SchemaEditor schema, DataEditor data) {
      schema.removeColumn("Product", NAME);
      schema.removeIndex("Product", NAME_INDEX);
    }
  }


  /**
   * Widens the name column to 80 characters.
   */
  @Sequence(2007)
  @UUID("ef5ec3b6-1493-4687-b301-5745f2357ef4")
  public static class WidenIndexedColumn extends Step {

    /**
     * @see org.alfasoftware.morf.upgrade.UpgradeStep#execute(SchemaEditor, DataEditor)
     */
    @Override
    public void execute(SchemaEditor schema, DataEditor data) {
      schema.changeColumn("Product", NAME, column("name", DataType.STRING, 80));
    }
  }


  /**
   * Renames Product to Item.
   */
  @Sequence(2008)
  @UUID("ee728e73-d9ce-4fdb-85e5-60c0ebefe801")
  public static class RenameProductTable extends Step {

    /**
     * @see org.alfasoftware.morf.upgrade.UpgradeStep#execute(SchemaEditor, DataEditor)
     */
    @Override
    public void execute(SchemaEditor schema, DataEditor data) {
      schema.renameTable("Product", "Item");
    }
  }


  /**
   * Removes Product, which has the deferred index Product_Name_1.
   */
  @Sequence(2009)
  @UUID("1ed1020e-7915-4d52-983c-7ee6473d939c")
  public static class RemoveProductTable extends Step {

    /**
     * @see org.alfasoftware.morf.upgrade.UpgradeStep#execute(SchemaEditor, DataEditor)
     */
    @Override
    public void execute(SchemaEditor schema, DataEditor data) {
      schema.removeTable(table("Product").columns(
        column("id", DataType.BIG_INTEGER).primaryKey(),
        NAME,
        column("category", DataType.STRING, 20).nullable())
        .indexes(NAME_INDEX));
    }
  }


  /**
   * Copies Product into a new table ProductCopy, then adds the deferred index ProductCopy_Name_1 to the copy.
   */
  @Sequence(2010)
  @UUID("126e51ed-08b8-402b-bb90-610e10f24c0f")
  public static class CopyProductTable extends Step {

    /**
     * @see org.alfasoftware.morf.upgrade.UpgradeStep#execute(SchemaEditor, DataEditor)
     */
    @Override
    public void execute(SchemaEditor schema, DataEditor data) {
      Table copy = table("ProductCopy").columns(
        column("id", DataType.BIG_INTEGER).primaryKey(),
        NAME);
      schema.addTableFrom(copy, select(field("id"), field("name")).from(tableRef("Product")));
      schema.addIndex("ProductCopy", index("ProductCopy_Name_1").deferred().columns("name"));
    }
  }


  /**
   * Adds a Supplier table declaring the deferred index Supplier_Name_1.
   */
  @Sequence(2011)
  @UUID("7bda97ae-44bf-4234-9935-068c9e1120bd")
  public static class AddTableWithDeferredIndex extends Step {

    /**
     * @see org.alfasoftware.morf.upgrade.UpgradeStep#execute(SchemaEditor, DataEditor)
     */
    @Override
    public void execute(SchemaEditor schema, DataEditor data) {
      schema.addTable(table("Supplier").columns(
          column("id", DataType.BIG_INTEGER).primaryKey(),
          NAME)
        .indexes(index("Supplier_Name_1").deferred().columns("name")));
    }
  }


  /**
   * Sets every category through an update that the update-to-CTAS adaptor turns into a copy of the table.
   */
  @Sequence(2012)
  @UUID("61776ef3-7e0a-424e-bb9f-22023793b6e0")
  public static class UpdateCategoriesWithCtas extends Step {

    /**
     * @see org.alfasoftware.morf.upgrade.UpgradeStep#execute(SchemaEditor, DataEditor)
     */
    @Override
    public void execute(SchemaEditor schema, DataEditor data) {
      data.executeStatement(update(tableRef("Product"))
        .set(literal("Food").as("category"))
        .useCtasDuringUpgrade(true)
        .build());
    }
  }


  /**
   * Adds the deferred index Product_Name_1, sequenced after the step that creates the registry table.
   */
  @Sequence(1800000001)
  @UUID("433b66ab-f438-4496-82c0-96c74339ceb8")
  public static class AddDeferredIndexAfterRegistry extends Step {

    /**
     * @see org.alfasoftware.morf.upgrade.UpgradeStep#execute(SchemaEditor, DataEditor)
     */
    @Override
    public void execute(SchemaEditor schema, DataEditor data) {
      schema.addIndex("Product", NAME_INDEX);
    }
  }


  /**
   * Adds the deferred index Product_Name_1 after the step that creates the registry table, with its dependencies
   * declared by annotation, which the graph-based upgrade then takes instead of the tables the step touches.
   */
  @Sequence(1800000002)
  @UUID("0b7f6f39-5d0e-4a8f-9f43-2c1a8a6e4d17")
  @UpgradeModifies("Product")
  public static class AddDeferredIndexAfterRegistryAnnotated extends Step {

    /**
     * @see org.alfasoftware.morf.upgrade.UpgradeStep#execute(SchemaEditor, DataEditor)
     */
    @Override
    public void execute(SchemaEditor schema, DataEditor data) {
      schema.addIndex("Product", NAME_INDEX);
    }
  }


  /**
   * Adds the deferred index Vendor_Name_1 on the Vendor table, which no other step touches.
   */
  @Sequence(1004)
  @UUID("6a1f3e52-8c4d-4b7a-9e21-5d0c7b3f9a84")
  public static class AddDeferredVendorIndex extends Step {

    /**
     * @see org.alfasoftware.morf.upgrade.UpgradeStep#execute(SchemaEditor, DataEditor)
     */
    @Override
    public void execute(SchemaEditor schema, DataEditor data) {
      schema.addIndex("Vendor", VENDOR_NAME_INDEX);
    }
  }
}
