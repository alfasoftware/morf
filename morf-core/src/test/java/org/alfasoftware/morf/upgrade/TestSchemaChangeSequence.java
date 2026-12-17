package org.alfasoftware.morf.upgrade;

import static org.alfasoftware.morf.metadata.SchemaUtils.index;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.any;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;

import org.alfasoftware.morf.metadata.Column;
import org.alfasoftware.morf.metadata.DataType;
import org.alfasoftware.morf.metadata.Index;
import org.alfasoftware.morf.metadata.Table;
import org.alfasoftware.morf.sql.SelectStatement;
import org.alfasoftware.morf.sql.Statement;
import org.alfasoftware.morf.sql.element.FieldLiteral;
import org.hamcrest.Matchers;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.mockito.hamcrest.MockitoHamcrest;

/**
 * Tests of {@link SchemaChangeSequence}.
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2022
 */
public class TestSchemaChangeSequence {

  @Mock
  Column col, col2;

  @Mock
  Table table, table2, table3;

  @Mock
  Statement statement;

  @Mock
  Index index;

  @Mock
  SelectStatement select;


  @Before
  public void setUp() throws Exception {
    MockitoAnnotations.openMocks(this);
  }


  @Test
  public void testTableResolution() {
    // given
    when(col.isNullable()).thenReturn(true);
    when(col.getType()).thenReturn(DataType.STRING);

    when(table.getName()).thenReturn("t3");
    when(table2.getName()).thenReturn("t4");
    when(table3.getName()).thenReturn("t16");

    List<UpgradeStep> upgSteps = new ArrayList<>();
    upgSteps.add(new UpgradeStep1());

    // when
    SchemaChangeSequence schemaChangeSequence = new SchemaChangeSequence(upgSteps);

    // then
    UpgradeTableResolution res = schemaChangeSequence.getUpgradeTableResolution();
    assertThat(res.getModifiedTables(UpgradeStep1.class.getName()),
      Matchers.containsInAnyOrder("T1", "T2", "T3", "T4", "T5", "T6", "T7", "T8", "T9", "T10",
        "T11", "T12", "T13", "T14", "T15", "T16", "T17"));
    verify(statement).accept(MockitoHamcrest.argThat(any(UpgradeTableResolutionVisitor.class)));
    verify(select).accept(MockitoHamcrest.argThat(any(UpgradeTableResolutionVisitor.class)));
  }


  /**
   * With the feature on, a deferred addIndex stays deferred and the step also depends on the DeferredIndexes table.
   */
  @Test
  public void testDeferredAddIndex() {
    // given
    UpgradeConfigAndContext config = new UpgradeConfigAndContext();
    config.setDeferredIndexCreationEnabled(true);
    UpgradeStep step = new EditingStep(schema -> schema.addIndex("Customer", index("Customer_1").deferred().columns("surname")));

    // when
    SchemaChangeSequence sequence = new SchemaChangeSequence(config, List.of(step));

    // then
    assertTrue(addedIndex(sequence).isDeferred());
    assertThat(sequence.getUpgradeTableResolution().getModifiedTables(EditingStep.class.getName()),
      Matchers.containsInAnyOrder("CUSTOMER", "DEFERREDINDEXES"));
  }


  /**
   * With the feature off, a deferred addIndex becomes an ordinary one and depends only on its table.
   */
  @Test
  public void testDeferredAddIndexWithFeatureOff() {
    // given
    UpgradeStep step = new EditingStep(schema -> schema.addIndex("Customer", index("Customer_1").deferred().columns("surname")));

    // when
    SchemaChangeSequence sequence = new SchemaChangeSequence(new UpgradeConfigAndContext(), List.of(step));

    // then
    assertFalse(addedIndex(sequence).isDeferred());
    assertThat(sequence.getUpgradeTableResolution().getModifiedTables(EditingStep.class.getName()),
      Matchers.containsInAnyOrder("CUSTOMER"));
  }


  /**
   * The force lists apply to addIndex.
   */
  @Test
  public void testForceDeferredAddIndex() {
    // given
    UpgradeConfigAndContext config = new UpgradeConfigAndContext();
    config.setDeferredIndexCreationEnabled(true);
    config.setForceDeferredIndexes(Set.of("customer_1"));
    UpgradeStep step = new EditingStep(schema -> schema.addIndex("Customer", index("Customer_1").columns("surname")));

    // when
    SchemaChangeSequence sequence = new SchemaChangeSequence(config, List.of(step));

    // then
    assertTrue(addedIndex(sequence).isDeferred());
  }


  /**
   * With the feature on, a changeIndex to a deferred index keeps the to-index deferred and also depends on the DeferredIndexes table.
   */
  @Test
  public void testDeferredChangeIndex() {
    // given
    UpgradeConfigAndContext config = new UpgradeConfigAndContext();
    config.setDeferredIndexCreationEnabled(true);
    UpgradeStep step = new EditingStep(schema -> schema.changeIndex("Customer", index("Customer_1").columns("surname"), index("Customer_1").deferred().columns("surname", "postcode")));

    // when
    SchemaChangeSequence sequence = new SchemaChangeSequence(config, List.of(step));

    // then
    assertTrue(changedIndex(sequence).getToIndex().isDeferred());
    assertThat(sequence.getUpgradeTableResolution().getModifiedTables(EditingStep.class.getName()),
      Matchers.containsInAnyOrder("CUSTOMER", "DEFERREDINDEXES"));
  }


  /**
   * The force-immediate list applies to the to-index of changeIndex.
   */
  @Test
  public void testForceImmediateChangeIndex() {
    // given
    UpgradeConfigAndContext config = new UpgradeConfigAndContext();
    config.setDeferredIndexCreationEnabled(true);
    config.setForceImmediateIndexes(Set.of("CUSTOMER_1"));
    UpgradeStep step = new EditingStep(schema -> schema.changeIndex("Customer", index("Customer_1").columns("surname"), index("Customer_1").deferred().columns("surname", "postcode")));

    // when
    SchemaChangeSequence sequence = new SchemaChangeSequence(config, List.of(step));

    // then
    assertFalse(changedIndex(sequence).getToIndex().isDeferred());
    assertThat(sequence.getUpgradeTableResolution().getModifiedTables(EditingStep.class.getName()),
      Matchers.containsInAnyOrder("CUSTOMER"));
  }


  /**
   * @return the index of the AddIndex change the sequence holds.
   */
  private Index addedIndex(SchemaChangeSequence sequence) {
    SchemaChangeVisitor visitor = mock(SchemaChangeVisitor.class);
    sequence.applyTo(visitor);
    ArgumentCaptor<AddIndex> captor = ArgumentCaptor.forClass(AddIndex.class);
    verify(visitor).visit(captor.capture());
    return captor.getValue().getNewIndex();
  }


  /**
   * @return the ChangeIndex change the sequence holds.
   */
  private ChangeIndex changedIndex(SchemaChangeSequence sequence) {
    SchemaChangeVisitor visitor = mock(SchemaChangeVisitor.class);
    sequence.applyTo(visitor);
    ArgumentCaptor<ChangeIndex> captor = ArgumentCaptor.forClass(ChangeIndex.class);
    verify(visitor).visit(captor.capture());
    return captor.getValue();
  }


  /**
   * A step that makes the given schema changes.
   */
  @UUID("d2f8c7d6-eba1-47c6-9ade-decc9a3f04b8")
  private static class EditingStep implements UpgradeStep {

    private final Consumer<SchemaEditor> changes;

    /**
     * @param changes the schema changes the step makes.
     */
    EditingStep(Consumer<SchemaEditor> changes) {
      this.changes = changes;
    }

    /**
     * @see org.alfasoftware.morf.upgrade.UpgradeStep#getJiraId()
     */
    @Override
    public String getJiraId() {
      return "x";
    }

    /**
     * @see org.alfasoftware.morf.upgrade.UpgradeStep#getDescription()
     */
    @Override
    public String getDescription() {
      return "x";
    }

    /**
     * @see org.alfasoftware.morf.upgrade.UpgradeStep#execute(org.alfasoftware.morf.upgrade.SchemaEditor, org.alfasoftware.morf.upgrade.DataEditor)
     */
    @Override
    public void execute(SchemaEditor schema, DataEditor data) {
      changes.accept(schema);
    }
  }


  private class UpgradeStep1 implements UpgradeStep {

    @Override
    public String getJiraId() {
      return "x";
    }

    @Override
    public String getDescription() {
      return "x";
    }

    @SuppressWarnings("deprecation")
    @Override
    public void execute(SchemaEditor schema, DataEditor data) {
      schema.addColumn("t1", col);
      schema.addColumn("t2", col, FieldLiteral.fromObject("x"));
      schema.addTable(table);
      schema.removeTable(table2);
      schema.changeColumn("t5", col, col);
      schema.removeColumn("t6", col);
      schema.removeColumns("t7", col, col2);
      schema.addIndex("t8", index);
      schema.removeIndex("t9", index);
      schema.changeIndex("t10", index, index);
      schema.renameIndex("t11", "x", "y");
      schema.renameTable("t12", "t13");
      schema.changePrimaryKeyColumns("t14", new ArrayList<>(), new ArrayList<>());
      schema.correctPrimaryKeyColumns("t15", new ArrayList<>());
      schema.addTableFrom(table3, select);
      schema.analyseTable("t17");

      data.executeStatement(statement);
    }

  }
}

