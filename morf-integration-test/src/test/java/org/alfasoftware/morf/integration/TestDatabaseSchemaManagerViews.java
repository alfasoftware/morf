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

package org.alfasoftware.morf.integration;

import static org.alfasoftware.morf.metadata.SchemaUtils.column;
import static org.alfasoftware.morf.metadata.SchemaUtils.schema;
import static org.alfasoftware.morf.metadata.SchemaUtils.table;
import static org.alfasoftware.morf.metadata.SchemaUtils.view;
import static org.alfasoftware.morf.sql.InsertStatement.insert;
import static org.alfasoftware.morf.sql.SelectStatement.select;
import static org.alfasoftware.morf.sql.SqlUtils.field;
import static org.alfasoftware.morf.sql.SqlUtils.literal;
import static org.alfasoftware.morf.sql.SqlUtils.tableRef;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

import java.util.ArrayList;
import java.util.List;

import net.jcip.annotations.NotThreadSafe;

import org.alfasoftware.morf.guicesupport.InjectMembersRule;
import org.alfasoftware.morf.jdbc.DatabaseDataSetProducer;
import org.alfasoftware.morf.jdbc.SqlDialect;
import org.alfasoftware.morf.jdbc.SqlScriptExecutorProvider;
import org.alfasoftware.morf.metadata.DataType;
import org.alfasoftware.morf.metadata.Schema;
import org.alfasoftware.morf.metadata.Table;
import org.alfasoftware.morf.metadata.View;
import org.alfasoftware.morf.testing.DatabaseSchemaManager;
import org.alfasoftware.morf.testing.DatabaseSchemaManager.TruncationBehavior;
import org.alfasoftware.morf.testing.TestingDataSourceModule;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;

import com.google.inject.Inject;
import com.google.inject.Provider;

/**
 * Tests that {@link DatabaseSchemaManager} redeploys a view that it has deployed when a later schema defines the view
 * differently, as happens when a view is built from what each test has configured.
 *
 * @author Copyright (c) Alfa Financial Software 2026
 */
@NotThreadSafe
public class TestDatabaseSchemaManagerViews {

  @Rule public InjectMembersRule injectMembersRule = new InjectMembersRule(new TestingDataSourceModule());

  @Inject private Provider<DatabaseSchemaManager> schemaManager;
  @Inject private Provider<DatabaseDataSetProducer> databaseDataSetProducer;
  @Inject private SqlScriptExecutorProvider sqlScriptExecutorProvider;
  @Inject private SqlDialect sqlDialect;

  private final Table codeTable = table("ViewTestCode").columns(column("code", DataType.STRING, 10).primaryKey());


  /**
   * Starts from an empty table and no views.
   */
  @Before
  public void before() {
    schemaManager.get().dropAllViews();
    schemaManager.get().invalidateCache();
    schemaManager.get().mutateToSupportSchema(schema(codeTable), TruncationBehavior.ALWAYS);
    sqlScriptExecutorProvider.get().execute(sqlDialect.convertStatementToSQL(insert().into(tableRef("ViewTestCode")).values(literal("B").as("code")).build()));
  }


  /**
   * Removes the views, so that other tests can change the table.
   */
  @After
  public void after() {
    schemaManager.get().dropAllViews();
  }


  /**
   * The tables are unchanged, so only the view's new definition can make it be redeployed.
   */
  @Test
  public void testViewIsRedeployedWhenItsDefinitionChanges() {
    mutateToSupport(onlyCodeA());
    assertEquals("Before the change", List.of(), codesIn("ViewTestCodes"));

    mutateToSupport(allCodes());
    assertEquals("After the change", List.of("B"), codesIn("ViewTestCodes"));
  }


  /**
   * A view that depends on a changed view is redeployed too, although its own definition has not changed.
   */
  @Test
  public void testDependentViewIsRedeployedWhenTheViewItDependsOnChanges() {
    mutateToSupport(onlyCodeA(), dependentView());
    assertEquals("Before the change", List.of(), codesIn("ViewTestDependentCodes"));

    mutateToSupport(allCodes(), dependentView());
    assertEquals("After the change", List.of("B"), codesIn("ViewTestDependentCodes"));
  }


  /**
   * The view is dropped behind the schema manager's back. The schema manager does not redeploy it for a definition
   * that is equal but not the same object, which shows that it left the view alone.
   */
  @Test
  public void testViewWithAnUnchangedDefinitionIsLeftAlone() {
    mutateToSupport(allCodes());
    sqlScriptExecutorProvider.get().execute(sqlDialect.dropStatements(allCodes()));

    mutateToSupport(allCodes());

    assertFalse("The view should not have been redeployed", viewExists("ViewTestCodes"));
  }


  private void mutateToSupport(View... views) {
    schemaManager.get().mutateToSupportSchema(schema(schema(codeTable), schema(views)), TruncationBehavior.ONLY_ON_TABLE_CHANGE);
  }


  private static View onlyCodeA() {
    return view("ViewTestCodes", select(field("code")).from(tableRef("ViewTestCode")).where(field("code").eq(literal("A"))).build());
  }


  private static View allCodes() {
    return view("ViewTestCodes", select(field("code")).from(tableRef("ViewTestCode")).build());
  }


  private static View dependentView() {
    return view("ViewTestDependentCodes", select(field("code")).from(tableRef("ViewTestCodes")).build(), "ViewTestCodes");
  }


  private List<String> codesIn(String viewName) {
    return sqlScriptExecutorProvider.get()
      .executeQuery(select(field("code")).from(tableRef(viewName)).build())
      .processWith(resultSet -> {
        List<String> codes = new ArrayList<>();
        while (resultSet.next()) {
          codes.add(resultSet.getString(1));
        }
        return codes;
      });
  }


  private boolean viewExists(String viewName) {
    DatabaseDataSetProducer producer = databaseDataSetProducer.get();
    producer.open();
    try {
      Schema databaseSchema = producer.getSchema();
      return databaseSchema.viewExists(viewName);
    } finally {
      producer.close();
    }
  }
}
