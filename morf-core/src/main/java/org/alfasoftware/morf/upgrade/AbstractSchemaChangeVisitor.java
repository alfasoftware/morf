package org.alfasoftware.morf.upgrade;

import java.util.Collection;
import java.util.List;
import java.util.stream.Collectors;

import org.alfasoftware.morf.jdbc.SqlDialect;
import org.alfasoftware.morf.metadata.Column;
import org.alfasoftware.morf.metadata.Index;
import org.alfasoftware.morf.metadata.Schema;
import org.alfasoftware.morf.metadata.Table;
import org.alfasoftware.morf.sql.Statement;
import org.alfasoftware.morf.upgrade.deferredindexes.DeferredIndexSession;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;

/**
 * Common code between SchemaChangeVisitor implementors
 */
public abstract class AbstractSchemaChangeVisitor implements SchemaChangeVisitor {

  private static final Log log = LogFactory.getLog(AbstractSchemaChangeVisitor.class);

  protected Schema     currentSchema;
  protected SqlDialect sqlDialect;
  protected final UpgradeConfigAndContext upgradeConfigAndContext;
  protected final Table idTable;
  protected final TableNameResolver  tracker;
  /** The outstanding deferred indexes, as this walk of the upgrade sees them. */
  protected final DeferredIndexSession deferredIndexSession;
  private final DeferredIndexRegistrationPolicy deferredIndexPolicy;


  /**
   * Creates a visitor that knows of no outstanding deferred indexes.
   *
   * @param currentSchema the schema before the change.
   * @param upgradeConfigAndContext the upgrade configuration.
   * @param sqlDialect the dialect to generate statements for.
   * @param idTable the table for id generation.
   */
  public AbstractSchemaChangeVisitor(Schema currentSchema, UpgradeConfigAndContext upgradeConfigAndContext, SqlDialect sqlDialect,
                                     Table idTable) {
    this(currentSchema, upgradeConfigAndContext, sqlDialect, idTable, new DeferredIndexSession());
  }


  /**
   * @param currentSchema the schema before the change.
   * @param upgradeConfigAndContext the upgrade configuration.
   * @param sqlDialect the dialect to generate statements for.
   * @param idTable the table for id generation.
   * @param deferredIndexSession the outstanding deferred indexes, as this walk of the upgrade sees them; not shared with
   *     another walk.
   */
  public AbstractSchemaChangeVisitor(Schema currentSchema, UpgradeConfigAndContext upgradeConfigAndContext, SqlDialect sqlDialect,
                                     Table idTable, DeferredIndexSession deferredIndexSession) {
    this.currentSchema = currentSchema;
    this.upgradeConfigAndContext = upgradeConfigAndContext;
    this.sqlDialect = sqlDialect;
    this.idTable = idTable;
    this.tracker = new IdTableTracker(idTable.getName());
    this.deferredIndexSession = deferredIndexSession;
    this.deferredIndexPolicy = new DeferredIndexRegistrationPolicy(upgradeConfigAndContext);
  }


  /**
   * Provides an entry point to write the generated sql statement to some defined place on the inheritors
   * The visit methods would add a statement by calling this.
   * @param statement the statement
   */
  protected abstract void writeStatement(String statement);

  /**
   * Provides an entry point to write the generated sql statements to some defined place on the inheritors
   * The visit methods would add a collection of statements by calling this.
   * @param statements the statements
   */
  protected abstract void writeStatements(Collection<String> statements);


  /**
   * Produce and write the DSL statement.
   *
   * @param statement The {@link Statement}.
   */
  protected void visitStatement(Statement statement) {
    writeStatements(sqlDialect.convertStatementToSQL(statement, currentSchema, idTable));
  }


  /**
   * Deploys the table with all its indexes: a new table is empty, so even deferred indexes are built with it.
   */
  @Override
  public void visit(AddTable addTable) {
    currentSchema = addTable.apply(currentSchema);
    writeStatements(sqlDialect.tableDeploymentStatements(addTable.getTable()));
  }


  /**
   * Drops the table and deletes the rows of its outstanding indexes.
   */
  @Override
  public void visit(RemoveTable removeTable) {
    Table physicalTable = physical(removeTable.getTable());
    currentSchema = removeTable.apply(currentSchema);
    writeStatements(sqlDialect.dropStatements(physicalTable));
    if (!deferredIndexSession.isEmpty()) {
      writeRegistryStatements(deferredIndexSession.unregisterTable(removeTable.getTable().getName()));
    }
  }


  /**
   * Adds the column; the dialect sees the physical table.
   */
  @Override
  public void visit(AddColumn addColumn) {
    currentSchema = addColumn.apply(currentSchema);
    writeStatements(sqlDialect.alterTableAddColumnStatements(physical(currentSchema.getTable(addColumn.getTableName())), addColumn.getNewColumnDefinition()));
  }


  /**
   * Changes the column; the dialect sees the physical table, so it never rebuilds an outstanding index that is not built. A rename also renames the column in the rows of the outstanding indexes that use it.
   */
  @Override
  public void visit(ChangeColumn changeColumn) {
    currentSchema = changeColumn.apply(currentSchema);
    writeStatements(sqlDialect.alterTableChangeColumnStatements(physical(currentSchema.getTable(changeColumn.getTableName())), changeColumn.getFromColumn(), changeColumn.getToColumn()));
    if (!deferredIndexSession.isEmpty() && isRename(changeColumn.getFromColumn(), changeColumn.getToColumn())) {
      writeRegistryStatements(deferredIndexSession.renameColumn(changeColumn.getTableName(), changeColumn.getFromColumn().getName(), changeColumn.getToColumn().getName()));
    }
  }


  /**
   * Drops the column, and deletes the rows of the outstanding indexes that use it.
   */
  @Override
  public void visit(RemoveColumn removeColumn) {
    currentSchema = removeColumn.apply(currentSchema);
    writeStatements(sqlDialect.alterTableDropColumnStatements(physical(currentSchema.getTable(removeColumn.getTableName())), removeColumn.getColumnDefinition()));
    if (!deferredIndexSession.isEmpty()) {
      writeRegistryStatements(deferredIndexSession.removeColumn(removeColumn.getTableName(), removeColumn.getColumnDefinition().getName()));
    }
  }


  /**
   * Drops the index if it is in the database, and deletes its row if it is outstanding.
   */
  @Override
  public void visit(RemoveIndex removeIndex) {
    currentSchema = removeIndex.apply(currentSchema);
    String tableName = removeIndex.getTableName();
    Index index = removeIndex.getIndexToBeRemoved();
    if (!isOutstandingAndAbsent(tableName, index)) {
      writeStatements(sqlDialect.indexDropStatements(physical(currentSchema.getTable(tableName)), index));
    }
    if (!deferredIndexSession.isEmpty()) {
      writeRegistryStatements(deferredIndexSession.unregister(tableName, index.getName()));
    }
  }


  /**
   * Drops the from-index if it is in the database and deletes its row if it is outstanding, then creates the to-index as a new declaration (see {@link #visit(AddIndex)}).
   */
  @Override
  public void visit(ChangeIndex changeIndex) {
    currentSchema = changeIndex.apply(currentSchema);
    String tableName = changeIndex.getTableName();
    Index fromIndex = changeIndex.getFromIndex();

    // The from-index is dropped if it is in the database, and its row deleted if it is outstanding
    if (!isOutstandingAndAbsent(tableName, fromIndex)) {
      writeStatements(sqlDialect.indexDropStatements(physical(currentSchema.getTable(tableName)), fromIndex));
    }
    if (!deferredIndexSession.isEmpty()) {
      writeRegistryStatements(deferredIndexSession.unregister(tableName, fromIndex.getName()));
    }

    // The to-index is handled as a new declaration
    createIndex(tableName, changeIndex.getToIndex());
  }


  /**
   * Renames the index if it is in the database, and renames it in its row if it is outstanding.
   */
  @Override
  public void visit(final RenameIndex renameIndex) {
    currentSchema = renameIndex.apply(currentSchema);
    String tableName = renameIndex.getTableName();
    boolean absent = !deferredIndexSession.isEmpty() && deferredIndexSession.isOutstandingAndAbsent(tableName, renameIndex.getFromIndexName());
    if (!absent) {
      writeStatements(sqlDialect.renameIndexStatements(physical(currentSchema.getTable(tableName)),
        renameIndex.getFromIndexName(), renameIndex.getToIndexName()));
    }
    if (!deferredIndexSession.isEmpty()) {
      writeRegistryStatements(deferredIndexSession.renameIndex(tableName, renameIndex.getFromIndexName(), renameIndex.getToIndexName()));
    }
  }


  /**
   * Renames the table, and moves the rows of its outstanding indexes to the new name.
   */
  @Override
  public void visit(RenameTable renameTable) {
    Table oldTable = physical(currentSchema.getTable(renameTable.getOldTableName()));
    currentSchema = renameTable.apply(currentSchema);
    List<Statement> registryStatements = deferredIndexSession.isEmpty() ? List.of() : deferredIndexSession.renameTable(renameTable.getOldTableName(), renameTable.getNewTableName());
    Table newTable = physical(currentSchema.getTable(renameTable.getNewTableName()));
    writeStatements(sqlDialect.renameTableStatements(oldTable, newTable));
    writeRegistryStatements(registryStatements);
  }


  /**
   * Changes the primary key; the dialect sees the physical table.
   */
  @Override
  public void visit(ChangePrimaryKeyColumns changePrimaryKeyColumns) {
    currentSchema = changePrimaryKeyColumns.apply(currentSchema);
    writeStatements(sqlDialect.changePrimaryKeyColumns(physical(currentSchema.getTable(changePrimaryKeyColumns.getTableName())), changePrimaryKeyColumns.getOldPrimaryKeyColumns(), changePrimaryKeyColumns.getNewPrimaryKeyColumns()));
  }


  /**
   * @see org.alfasoftware.morf.upgrade.SchemaChangeVisitor#visit(org.alfasoftware.morf.upgrade.AddTableFrom)
   */
  @Override
  public void visit(AddTableFrom addTableFrom) {
    currentSchema = addTableFrom.apply(currentSchema);
    writeStatements(sqlDialect.addTableFromStatements(addTableFrom.getTable(), addTableFrom.getSelectStatement()));
  }


  /**
   * @see org.alfasoftware.morf.upgrade.SchemaChangeVisitor#visit(org.alfasoftware.morf.upgrade.AnalyseTable)
   */
  @Override
  public void visit(AnalyseTable analyseTable) {
    currentSchema = analyseTable.apply(currentSchema);
    writeStatements(sqlDialect.getSqlForAnalyseTable(physical(currentSchema.getTable(analyseTable.getTableName()))));
  }


  /**
   * @see org.alfasoftware.morf.upgrade.SchemaChangeVisitor#visit(org.alfasoftware.morf.upgrade.AddSequence)
   */
  @Override
  public void visit(AddSequence addSequence) {
    currentSchema = addSequence.apply(currentSchema);
    writeStatements(sqlDialect.sequenceDeploymentStatements(addSequence.getSequence()));
  }


  /**
   * @see org.alfasoftware.morf.upgrade.SchemaChangeVisitor#visit(org.alfasoftware.morf.upgrade.RemoveSequence)
   */
  @Override
  public void visit(RemoveSequence removeSequence) {
    currentSchema = removeSequence.apply(currentSchema);
    writeStatements(sqlDialect.dropStatements(removeSequence.getSequence()));
  }


  /**
   * @see org.alfasoftware.morf.upgrade.SchemaChangeVisitor#visit(org.alfasoftware.morf.upgrade.ExecuteStatement)
   */
  @Override
  public void visit(ExecuteStatement executeStatement) {
    if (executeStatement.getStatement() instanceof PortableSqlStatement) {
      PortableSqlStatement sql = (PortableSqlStatement) executeStatement.getStatement();
      visitPortableSqlStatement(sql);
    } else {
      visitStatement(executeStatement.getStatement());
    }
  }


  /**
   * Write the sql statement.
   *
   * @param sql The {@link PortableSqlStatement}
   */
  private void visitPortableSqlStatement(PortableSqlStatement sql) {
    sql.inplaceUpdateTransitionalTableNames(tracker);
    writeStatement(sql.getStatement(sqlDialect.getDatabaseType().identifier(), sqlDialect.schemaNamePrefix()));
  }


  /**
   * Renames a matching ignored index if there is one; otherwise records a deferred index as outstanding when the
   * dialect supports it and the DeferredIndexes table exists; otherwise builds the index.
   *
   * @see org.alfasoftware.morf.upgrade.SchemaChangeVisitor#visit(org.alfasoftware.morf.upgrade.AddIndex)
   */
  @Override
  public void visit(AddIndex addIndex) {
    currentSchema = addIndex.apply(currentSchema);
    createIndex(addIndex.getTableName(), addIndex.getNewIndex());
  }


  /**
   * Creates an index declared by addIndex or as the to-index of changeIndex: renames a matching ignored index if there
   * is one, otherwise records a deferred index as outstanding where possible, otherwise builds the index.
   */
  private void createIndex(String tableName, Index index) {
    Index ignoredIndex = ignoredIndexMatching(tableName, index);
    if (ignoredIndex != null) {
      writeStatements(sqlDialect.renameIndexStatements(physical(currentSchema.getTable(tableName)), ignoredIndex.getName(), index.getName()));
    } else if (deferredIndexPolicy.canDefer(index, sqlDialect, currentSchema)) {
      if (log.isDebugEnabled()) log.debug("Deferring index [" + tableName + "." + index.getName() + "]: recorded as outstanding, to be built after the upgrade");
      writeRegistryStatements(deferredIndexSession.register(tableName, index));
    } else {
      writeStatements(sqlDialect.addIndexStatements(physical(currentSchema.getTable(tableName)), index));
    }
  }


  /**
   * @return an ignored index (for example a _PRF index) with the same columns and uniqueness, which is renamed instead
   *     of creating the index, or null.
   */
  private Index ignoredIndexMatching(String tableName, Index index) {
    for (Index ignoredIndex : upgradeConfigAndContext.getIgnoredIndexesForTable(tableName)) {
      if (ignoredIndex.columnNames().equals(index.columnNames()) && ignoredIndex.isUnique() == index.isUnique()) {
        return ignoredIndex;
      }
    }
    return null;
  }


  /**
   * @return true if the index is outstanding and not in the database, so DDL must not reference it.
   */
  private boolean isOutstandingAndAbsent(String tableName, Index index) {
    return !deferredIndexSession.isEmpty() && deferredIndexSession.isOutstandingAndAbsent(tableName, index.getName());
  }


  /**
   * @return true if a column change renames the column.
   */
  private boolean isRename(Column fromColumn, Column toColumn) {
    return !fromColumn.getName().equalsIgnoreCase(toColumn.getName());
  }


  /**
   * Writes the registry DML that keeps the DeferredIndexes table in step with a schema change.
   */
  private void writeRegistryStatements(List<Statement> statements) {
    statements.forEach(this::visitStatement);
  }


  /**
   * The physical view of a table: the table as it is in the database, without the outstanding indexes that are not
   * built. Every table handed to the dialect for DDL passes through here, so that no generated statement, including the
   * index rebuilds some dialects do for a changed column, references an index that does not exist.
   *
   * @param table a table of the current schema, or null.
   * @return the same table if none of its indexes is outstanding and absent, otherwise a view without them.
   */
  private Table physical(Table table) {
    if (table == null || deferredIndexSession.isEmpty() || !deferredIndexSession.hasOutstandingAbsentIndexes(table.getName())) {
      return table;
    }
    List<Index> builtIndexes = table.indexes().stream()
        .filter(index -> !deferredIndexSession.isOutstandingAndAbsent(table.getName(), index.getName()))
        .collect(Collectors.toList());
    return new PhysicalTable(table, builtIndexes);
  }


  /**
   * A table with some of its indexes left out.
   */
  private static final class PhysicalTable implements Table {

    private final Table table;
    private final List<Index> indexes;

    /**
     * @param table the table.
     * @param indexes the indexes of the table that are in the database.
     */
    PhysicalTable(Table table, List<Index> indexes) {
      this.table = table;
      this.indexes = indexes;
    }

    /**
     * @see org.alfasoftware.morf.metadata.Table#getName()
     */
    @Override
    public String getName() {
      return table.getName();
    }

    /**
     * @see org.alfasoftware.morf.metadata.Table#columns()
     */
    @Override
    public List<Column> columns() {
      return table.columns();
    }

    /**
     * @return the indexes of the table that are in the database.
     */
    @Override
    public List<Index> indexes() {
      return indexes;
    }

    /**
     * @see org.alfasoftware.morf.metadata.Table#isTemporary()
     */
    @Override
    public boolean isTemporary() {
      return table.isTemporary();
    }
  }
}
