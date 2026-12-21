package org.alfasoftware.morf.upgrade.upgrade;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;

import java.util.List;

import org.alfasoftware.morf.metadata.SchemaHomology;
import org.alfasoftware.morf.metadata.SchemaHomology.ThrowingDifferenceWriter;
import org.alfasoftware.morf.metadata.Table;
import org.alfasoftware.morf.upgrade.DataEditor;
import org.alfasoftware.morf.upgrade.ExclusiveExecution;
import org.alfasoftware.morf.upgrade.SchemaEditor;
import org.alfasoftware.morf.upgrade.UpgradeGraph;
import org.alfasoftware.morf.upgrade.UpgradeStep;
import org.alfasoftware.morf.upgrade.db.DatabaseUpgradeTableContribution;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;

public class TestUpgradeSteps {



    private void testUpgradeStep(UpgradeStep upgradeStep){
        assertFalse("JiraId is set", upgradeStep.getJiraId().isEmpty());
        assertFalse("Description is set", upgradeStep.getDescription().isEmpty());
    }


    @Test
    public void testCreateDeployedViews() {
        CreateDeployedViews upgradeStep = new CreateDeployedViews();
        testUpgradeStep(upgradeStep);
        SchemaEditor schema = mock(SchemaEditor.class);
        DataEditor dataEditor = mock(DataEditor.class);
        upgradeStep.execute(schema, dataEditor);
        verify(schema, times(1)).addTable(any());
    }

    @Test
    public void testRecreateOracleSequences() {
        RecreateOracleSequences upgradeStep = new RecreateOracleSequences();
        testUpgradeStep(upgradeStep);
        SchemaEditor schema = mock(SchemaEditor.class);
        DataEditor dataEditor = mock(DataEditor.class);
        upgradeStep.execute(schema, dataEditor);
        verifyNoInteractions(schema);
    }

    /**
     * The step runs on its own in a graph-based upgrade, so that every step after it, including steps whose dependencies
     * come from annotations or changes made by an adaptor, can record deferred indexes in the table it creates.
     */
    @Test
    public void testCreateDeferredIndexesRunsAlone() {
        // when
        boolean exclusive = CreateDeferredIndexes.class.isAnnotationPresent(ExclusiveExecution.class);

        // then
        assertTrue(exclusive);
    }


    /**
     * The step creates the DeferredIndexes table as Morf defines it, is listed, and touches no data.
     */
    @Test
    public void testCreateDeferredIndexes() {
        // given
        CreateDeferredIndexes upgradeStep = new CreateDeferredIndexes();
        SchemaEditor schema = mock(SchemaEditor.class);
        DataEditor dataEditor = mock(DataEditor.class);

        // when
        upgradeStep.execute(schema, dataEditor);

        // then
        testUpgradeStep(upgradeStep);
        assertEquals("MORF-141", upgradeStep.getJiraId());
        assertTrue(UpgradeSteps.LIST.contains(CreateDeferredIndexes.class));
        ArgumentCaptor<Table> table = ArgumentCaptor.forClass(Table.class);
        verify(schema).addTable(table.capture());
        verifyNoMoreInteractions(schema);
        verifyNoInteractions(dataEditor);
        assertTrue(new SchemaHomology(new ThrowingDifferenceWriter()).tablesMatch(DatabaseUpgradeTableContribution.deferredIndexesTable(), table.getValue()));
    }

    /**
     * Morf's own steps, including the new one, have valid and distinct sequences and versions.
     */
    @Test
    public void testStepsFormAValidUpgradeGraph() {
        // given
        List<Class<? extends UpgradeStep>> steps = UpgradeSteps.LIST;

        // when
        UpgradeGraph graph = new UpgradeGraph(steps);

        // then
        assertEquals(steps.size(), graph.orderedSteps().size());
    }

}