/* Copyright 2017 Alfa Financial Software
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

package org.alfasoftware.morf.jdbc.h2;

import static org.alfasoftware.morf.metadata.SchemaUtils.namesOfColumns;
import static org.alfasoftware.morf.metadata.SchemaUtils.primaryKeysForTable;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

import org.alfasoftware.morf.jdbc.DatabaseType;
import org.alfasoftware.morf.jdbc.RuntimeSqlException;
import org.alfasoftware.morf.jdbc.SqlDialect;
import org.alfasoftware.morf.metadata.Column;
import org.alfasoftware.morf.metadata.DataType;
import org.alfasoftware.morf.metadata.Index;
import org.alfasoftware.morf.metadata.Sequence;
import org.alfasoftware.morf.metadata.Table;
import org.alfasoftware.morf.sql.MergeStatement;
import org.alfasoftware.morf.sql.element.AliasedField;
import org.alfasoftware.morf.sql.element.BlobFieldLiteral;
import org.alfasoftware.morf.sql.element.FieldLiteral;
import org.alfasoftware.morf.sql.element.Function;
import org.alfasoftware.morf.sql.element.FunctionType;
import org.alfasoftware.morf.sql.element.SequenceReference;
import org.alfasoftware.morf.sql.element.SqlParameter;
import org.alfasoftware.morf.sql.element.TableReference;
import org.apache.commons.lang3.StringUtils;

import com.google.common.base.Joiner;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableList.Builder;
import com.google.common.collect.Lists;

/**
 * Implements database specific statement generation for H2.
 *
 * @author Copyright (c) Alfa Financial Software 2010
 */
class H2Dialect extends SqlDialect {

  /**
   * The prefix to add to all temporary tables.
   */
  public static final String TEMPORARY_TABLE_PREFIX = "TEMP_";
  public static final String SYSTEM_SEQUENCE_PREFIX = "SYSTEM_SEQUENCE_";

  /** H2 error code of a duplicate key. */
  private static final int DUPLICATE_KEY = 23505;

  /** H2 error code of a missing column. */
  private static final int COLUMN_NOT_FOUND = 42122;

  /** H2 error code of an index name already in use. */
  private static final int INDEX_ALREADY_EXISTS = 42111;



  /**
   * @param schemaName Name of the schema to connect to
   *
   */
  public H2Dialect(String schemaName) {
    super(schemaName);
  }


  /**
   * Supported so that the feature can be exercised in tests and local development. H2 builds the index with an ordinary
   * CREATE INDEX.
   *
   * @see org.alfasoftware.morf.jdbc.SqlDialect#supportsDeferredIndexCreation()
   */
  @Override
  public boolean supportsDeferredIndexCreation() {
    return true;
  }


  /**
   * Reads INFORMATION_SCHEMA.INDEXES. H2 has no unusable indexes, so an index that exists is valid.
   *
   * @see org.alfasoftware.morf.jdbc.SqlDialect#isIndexValid(java.sql.Connection, java.lang.String, java.lang.String)
   */
  @Override
  public Optional<Boolean> isIndexValid(Connection connection, String tableName, String indexName) {
    boolean inSchema = StringUtils.isNotBlank(getSchemaName());
    String sql = "SELECT 1 FROM INFORMATION_SCHEMA.INDEXES WHERE UPPER(TABLE_NAME) = ? AND UPPER(INDEX_NAME) = ?"
        + (inSchema ? " AND UPPER(TABLE_SCHEMA) = ?" : "");
    try (PreparedStatement statement = connection.prepareStatement(sql)) {
      statement.setString(1, tableName.toUpperCase());
      statement.setString(2, indexName.toUpperCase());
      if (inSchema) {
        statement.setString(3, getSchemaName().toUpperCase());
      }
      try (ResultSet resultSet = statement.executeQuery()) {
        return resultSet.next() ? Optional.of(true) : Optional.empty();
      }
    } catch (SQLException e) {
      throw new RuntimeSqlException("Error reading whether index [" + indexName + "] on table [" + tableName + "] exists", e);
    }
  }


  /**
   * Duplicate keys for a unique index (23505) and a missing column (42122) cannot be fixed by retrying.
   *
   * @see org.alfasoftware.morf.jdbc.SqlDialect#isNonRetryableIndexBuildFailure(java.sql.SQLException)
   */
  @Override
  public boolean isNonRetryableIndexBuildFailure(SQLException failure) {
    return failure.getErrorCode() == DUPLICATE_KEY || failure.getErrorCode() == COLUMN_NOT_FOUND;
  }


  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#isIndexAlreadyExistsFailure(java.sql.SQLException)
   */
  @Override
  public boolean isIndexAlreadyExistsFailure(SQLException failure) {
    return failure.getErrorCode() == INDEX_ALREADY_EXISTS;
  }


  @Override
  protected String databaseTypeIdentifier() {
    return H2.IDENTIFIER;
  }


  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#tableDeploymentStatements(org.alfasoftware.morf.metadata.Table)
   */
  @Override
  public Collection<String> internalTableDeploymentStatements(Table table) {
    List<String> statements = new ArrayList<>();

    // Create the table deployment statement
    StringBuilder createTableStatement = new StringBuilder();
    createTableStatement.append("CREATE ");

    if (table.isTemporary()) {
      createTableStatement.append("TEMPORARY ");
    }

    createTableStatement.append("TABLE ");
    createTableStatement.append(schemaNamePrefix());
    createTableStatement.append(table.getName());
    createTableStatement.append(" (");

    List<String> primaryKeys = new ArrayList<>();
    boolean first = true;
    for (Column column : table.columns()) {
      if (!first) {
        createTableStatement.append(", ");
      }
      createTableStatement.append(column.getName()).append(" ");
      createTableStatement.append(sqlRepresentationOfColumnType(column));
      if (column.isAutoNumbered()) {
        int autoNumberStart = column.getAutoNumberStart() == -1 ? 1 : column.getAutoNumberStart();
        createTableStatement.append(" AUTO_INCREMENT(").append(autoNumberStart)
                .append(") COMMENT 'AUTONUMSTART:[").append(autoNumberStart).append("]'");
      }

      if (column.isPrimaryKey()) {
        primaryKeys.add(column.getName());
      }

      first = false;
    }

    if (!primaryKeys.isEmpty()) {
      createTableStatement.append(", CONSTRAINT ");
      createTableStatement.append(table.getName());
      createTableStatement.append("_PK PRIMARY KEY (");
      createTableStatement.append(Joiner.on(", ").join(primaryKeys));
      createTableStatement.append(")");
    }

    createTableStatement.append(")");

    statements.add(createTableStatement.toString());

    return statements;
  }


  /**
   * @see SqlDialect#internalSequenceDeploymentStatements(Sequence)
   */
  @Override
  public Collection<String> internalSequenceDeploymentStatements(Sequence sequence) {
    List<String> statements = new ArrayList<>();

    // Create the sequence deployment statement
    StringBuilder createSequenceStatement = new StringBuilder();
    createSequenceStatement.append("CREATE ");

    createSequenceStatement.append("SEQUENCE ");
    createSequenceStatement.append(schemaNamePrefix());
    createSequenceStatement.append(sequence.getName());

    if (sequence.getStartsWith() != null) {
      createSequenceStatement.append(" START WITH ");
      createSequenceStatement.append(sequence.getStartsWith());
    }

    statements.add(createSequenceStatement.toString());

    return statements;
  }


  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#dropStatements(org.alfasoftware.morf.metadata.Table)
   */
  @Override
  public Collection<String> dropStatements(Table table) {
    return dropTables(Lists.newArrayList(table), false, true);
  }


  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#getColumnRepresentation(org.alfasoftware.morf.metadata.DataType,
   *      int, int)
   */
  @Override
  protected String getColumnRepresentation(DataType dataType, int width, int scale) {
    switch (dataType) {
      case STRING:
        return width == 0 ? "VARCHAR" : String.format("VARCHAR(%d)", width);

      case DECIMAL:
        return width == 0 ? "DECIMAL" : String.format("DECIMAL(%d,%d)", width, scale);

      case DATE:
        return "DATE";

      case BOOLEAN:
        return "BIT";

      case BIG_INTEGER:
        return "BIGINT";

      case INTEGER:
        return "INTEGER";

      case BLOB:
        return "LONGVARBINARY";

      case CLOB:
        return "NCLOB";

      default:
        throw new UnsupportedOperationException("Cannot map column with type [" + dataType + "]");
    }
  }


  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#getFromDummyTable()
   */
  @Override
  protected String getFromDummyTable() {
    return " FROM dual";
  }


  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#connectionTestStatement()
   */
  @Override
  public String connectionTestStatement() {
    return "select 1";
  }


  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#getDatabaseType()
   */
  @Override
  public DatabaseType getDatabaseType() {
    return DatabaseType.Registry.findByIdentifier(H2.IDENTIFIER);
  }


  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#getSelectLimitSuffix(int)
   */
  @Override
  protected Optional<String> getSelectLimitSuffix(int limit) {
    return Optional.of("LIMIT " + limit);
  }


  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#alterTableAddColumnStatements(org.alfasoftware.morf.metadata.Table, org.alfasoftware.morf.metadata.Column)
   */
  @Override
  public Collection<String> alterTableAddColumnStatements(Table table, Column column) {
    String statement = "ALTER TABLE " + schemaNamePrefix() + table.getName() + " ADD COLUMN " +
            column.getName() + ' ' + sqlRepresentationOfColumnType(column, true);

    return Collections.singletonList(statement);
  }


  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#alterTableChangeColumnStatements(org.alfasoftware.morf.metadata.Table, org.alfasoftware.morf.metadata.Column, org.alfasoftware.morf.metadata.Column)
   */
  @Override
  public Collection<String> alterTableChangeColumnStatements(Table table, Column oldColumn, Column newColumn) {
    List<String> result = new ArrayList<>();

    // the existing PK has to go whenever the key changes, including when the column joins it
    boolean recreatePrimaryKey = oldColumn.isPrimaryKey() != newColumn.isPrimaryKey();
    if (recreatePrimaryKey && !primaryKeysForTable(oldTableForChangeColumn(table, oldColumn, newColumn)).isEmpty()) {
      result.add(dropPrimaryKeyConstraintStatement(table));
    }

    // Rename has to happen BEFORE any operations on the newly renamed column
    if (!newColumn.getName().equals(oldColumn.getName())) {
      result.add("ALTER TABLE " + schemaNamePrefix() + table.getName() + " ALTER COLUMN " + oldColumn.getName() + " RENAME TO "
          + newColumn.getName());
    }

    // Now do column operations on the new
    if (StringUtils.isNotEmpty(newColumn.getDefaultValue())) {

      result.add("ALTER TABLE " + schemaNamePrefix() + table.getName() + " ALTER COLUMN " + newColumn.getName() + " SET DEFAULT "
          + sqlForDefaultClauseLiteral(newColumn));
    }

    if (oldColumn.isNullable() != newColumn.isNullable()) {
      result.add("ALTER TABLE " + schemaNamePrefix() + table.getName() + " ALTER COLUMN " + newColumn.getName() + " SET "
          + (newColumn.isNullable() ? "NULL" : "NOT NULL"));
    }

    if (oldColumn.getType() != newColumn.getType() ||
        oldColumn.getScale() != newColumn.getScale() ||
        oldColumn.getWidth() != newColumn.getWidth() ||
        !StringUtils.equals(oldColumn.getDefaultValue(), newColumn.getDefaultValue()) ||
        oldColumn.isAutoNumbered() != newColumn.isAutoNumbered()) {
      result.add("ALTER TABLE " + schemaNamePrefix() + table.getName() + " ALTER COLUMN " + newColumn.getName() + " " +
        sqlRepresentationOfColumnType(newColumn, false, false, true));
    }

    // rebuild the PK if required
    List<Column> primaryKeys = primaryKeysForTable(table);
    if (recreatePrimaryKey && !primaryKeys.isEmpty()) {
      result.add(addPrimaryKeyConstraintStatement(table, namesOfColumns(primaryKeys)));
    }

    return result;
  }

  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#alterTableDropColumnStatements(org.alfasoftware.morf.metadata.Table, org.alfasoftware.morf.metadata.Column)
   */
  @Override
  public Collection<String> alterTableDropColumnStatements(Table table, Column column) {
    String statement = "ALTER TABLE " + schemaNamePrefix() + table.getName() +
            " DROP COLUMN " + column.getName();

    // H2 can't remove a column from a multi-column key, so the key is recreated on the remaining columns
    List<Column> primaryKeys = primaryKeysForTable(table);
    if (column.isPrimaryKey() && !primaryKeys.isEmpty()) {
      return ImmutableList.of(dropPrimaryKeyConstraintStatement(table), statement, addPrimaryKeyConstraintStatement(table, namesOfColumns(primaryKeys)));
    }

    return Collections.singletonList(statement);
  }


  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#changePrimaryKeyColumns(org.alfasoftware.morf.metadata.Table, java.util.List, java.util.List)
   */
  @Override
  public Collection<String> changePrimaryKeyColumns(Table table, List<String> oldPrimaryKeyColumns, List<String> newPrimaryKeyColumns) {
    List<String> result = new ArrayList<>();

    if (!oldPrimaryKeyColumns.isEmpty()) {
      result.add(dropPrimaryKeyConstraintStatement(table));
    }

    if (!newPrimaryKeyColumns.isEmpty()) {
      result.add(addPrimaryKeyConstraintStatement(table, newPrimaryKeyColumns));
    }

    return result;
  }


  /**
   * @param table The table to add the constraint for
   * @param primaryKeyColumnNames List of the column names of the primary key
   * @return The statement
   */
  private String addPrimaryKeyConstraintStatement(Table table, List<String> primaryKeyColumnNames) {
    return "ALTER TABLE " + schemaNamePrefix() + table.getName() + " ADD CONSTRAINT " + table.getName() + "_PK PRIMARY KEY (" + Joiner.on(", ").join(primaryKeyColumnNames) + ")";
  }


  /**
   * @param table The table whose primary key should be dropped
   * @return The statement
   */
  private String dropPrimaryKeyConstraintStatement(Table table) {
    return "ALTER TABLE " + schemaNamePrefix() + table.getName() + " DROP PRIMARY KEY";
  }


  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#indexDeploymentStatements(org.alfasoftware.morf.metadata.Table,
   *      org.alfasoftware.morf.metadata.Index)
   */
  @Override
  protected Collection<String> indexDeploymentStatements(Table table, Index index) {
    StringBuilder statement = new StringBuilder();

    statement.append("CREATE ");
    if (index.isUnique()) {
      statement.append("UNIQUE ");
    }
    statement.append("INDEX ").append(index.getName()).append(" ON ").append(schemaNamePrefix()).append(table.getName()).append(" (")
        .append(Joiner.on(',').join(index.columnNames())).append(")");

    return Collections.singletonList(statement.toString());
  }


  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#indexDropStatements(org.alfasoftware.morf.metadata.Table,
   *      org.alfasoftware.morf.metadata.Index)
   */
  @Override
  public Collection<String> indexDropStatements(Table table, Index indexToBeRemoved) {
    return Arrays.asList("DROP INDEX " + indexToBeRemoved.getName());
  }


  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#getSqlFrom(Boolean)
   */
  @Override
  protected String getSqlFrom(Boolean literalValue) {
    return literalValue ? "true" : "false";
  }

  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#getSqlFrom(BlobFieldLiteral)
   */
  @Override
  protected String getSqlFrom(BlobFieldLiteral field) {
    return String.format("X'%s'", field.getValue());
  }

  /**
   * It does explicit VARCHAR casting to avoid a HSQLDB 'feature' in which
   * string literal values are effectively returned as CHAR (fixed width) data
   * types rather than VARCHARs, where the length of the CHAR to hold the value
   * is given by the maximum string length of any of the values that can be
   * returned by the CASE statement.
   *
   * @see org.alfasoftware.morf.jdbc.SqlDialect#makeStringLiteral(java.lang.String)
   */
  @Override
  protected String makeStringLiteral(String literalValue) {
    if (StringUtils.isEmpty(literalValue)) {
      return "NULL";
    }

    return String.format("CAST(%s AS VARCHAR(%d))", super.makeStringLiteral(literalValue), literalValue.length());
  }


  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#decorateTemporaryTableName(java.lang.String)
   */
  @Override
  public String decorateTemporaryTableName(String undecoratedName) {
    return TEMPORARY_TABLE_PREFIX + undecoratedName;
  }


  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#getSqlForYYYYMMDDToDate(org.alfasoftware.morf.sql.element.Function)
   */
  @Override
  protected String getSqlForYYYYMMDDToDate(Function function) {
    AliasedField field = function.getArguments().get(0);
    return "CAST(SUBSTRING(" + getSqlFrom(field) + ", 1, 4)||'-'||SUBSTRING(" + getSqlFrom(field) + ", 5, 2)||'-'||SUBSTRING(" + getSqlFrom(field) + ", 7, 2) AS DATE)";
  }



  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#getSqlForDateToYyyymmdd(org.alfasoftware.morf.sql.element.Function)
   */
  @Override
  protected String getSqlForDateToYyyymmdd(Function function) {
    String sqlExpression = getSqlFrom(function.getArguments().get(0));
    return String.format("CAST(SUBSTRING(%1$s, 1, 4)||SUBSTRING(%1$s, 6, 2)||SUBSTRING(%1$s, 9, 2) AS DECIMAL(8))",sqlExpression);
  }


  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#getSqlForDateToYyyymmddHHmmss(org.alfasoftware.morf.sql.element.Function)
   */
  @Override
  protected String getSqlForDateToYyyymmddHHmmss(Function function) {
    String sqlExpression = getSqlFrom(function.getArguments().get(0));
    // Example for CURRENT_TIMESTAMP() -> 2015-06-23 11:25:08.11
    return String.format("CAST(SUBSTRING(%1$s, 1, 4)||SUBSTRING(%1$s, 6, 2)||SUBSTRING(%1$s, 9, 2)||SUBSTRING(%1$s, 12, 2)||SUBSTRING(%1$s, 15, 2)||SUBSTRING(%1$s, 18, 2) AS DECIMAL(14))", sqlExpression);
  }


  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#getSqlForNow(org.alfasoftware.morf.sql.element.Function)
   */
  @Override
  protected String getSqlForNow(Function function) {
    return "CURRENT_TIMESTAMP()";
  }


  @Override
  protected String getSqlForSHA256Hex(AliasedField field, AliasedField salt) {
    if (salt instanceof FieldLiteral && StringUtils.isBlank(((FieldLiteral) salt).getValue())) {
      return String.format("RAWTOHEX(HASH('SHA256', %s))",
          getSqlFrom(field));
    } else {
      return String.format("RAWTOHEX(HASH('SHA256', CONCAT(%s, %s)))",
          getSqlFrom(field), getSqlFrom(salt));
    }
  }


  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#getSqlForDaysBetween(org.alfasoftware.morf.sql.element.AliasedField,
   *      org.alfasoftware.morf.sql.element.AliasedField)
   */
  @Override
  protected String getSqlForDaysBetween(AliasedField toDate, AliasedField fromDate) {
    return "DATEDIFF('DAY'," + getSqlFrom(fromDate) + ", " + getSqlFrom(toDate) + ")";
  }


  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#getSqlForMonthsBetween(org.alfasoftware.morf.sql.element.AliasedField, org.alfasoftware.morf.sql.element.AliasedField)
   */
  @Override
  protected String getSqlForMonthsBetween(AliasedField toDate, AliasedField fromDate) {
    return String.format(
       "CASE " +
        "WHEN %1$s = %2$s THEN 0 " +
        "ELSE " +
         "DATEDIFF(MONTH, %1$s, %2$s) + " +
         "CASE " +
          "WHEN %2$s > %1$s THEN " +
            "CASE " +
             "WHEN DAY(%1$s) <= DAY(%2$s) OR MONTH(%2$s) <> MONTH(DATEADD(DAY, 1, %2$s)) THEN 0 " +
             "ELSE -1 " +
            "END " +
          "ELSE " +
            "CASE " +
             "WHEN DAY(%2$s) <= DAY(%1$s) OR MONTH(%1$s) <> MONTH(DATEADD(DAY, 1, %1$s)) THEN 0 " +
             "ELSE 1 " +
            "END " +
         "END " +
       "END ",
       getSqlFrom(fromDate), getSqlFrom(toDate)
    );
  }


  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#getSqlForAddDays(org.alfasoftware.morf.sql.element.Function)
   */
  @Override
  protected String getSqlForAddDays(Function function) {
    return String.format(
      "DATEADD('DAY', %s, %s)",
      getSqlFrom(function.getArguments().get(1)),
      getSqlFrom(function.getArguments().get(0))
    );
  }


  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#getSqlForAddMonths(org.alfasoftware.morf.sql.element.Function)
   */
  @Override
  protected String getSqlForAddMonths(Function function) {
    return String.format(
      "DATEADD('MONTH', %s, %s)",
      getSqlFrom(function.getArguments().get(1)),
      getSqlFrom(function.getArguments().get(0))
        );
  }


  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#renameTableStatements(org.alfasoftware.morf.metadata.Table, org.alfasoftware.morf.metadata.Table)
   */
  @Override
  public Collection<String> renameTableStatements(Table from, Table to) {

    Builder<String> builder = ImmutableList.builder();

    // H2 special: PK gets dropped upon rename!
    if (!primaryKeysForTable(from).isEmpty()) {
      builder.add(dropPrimaryKeyConstraintStatement(from));
    }

    builder.add("ALTER TABLE " + schemaNamePrefix() + from.getName() + " RENAME TO " + to.getName());

    if (!primaryKeysForTable(to).isEmpty()) {
      builder.add(addPrimaryKeyConstraintStatement(to, namesOfColumns(primaryKeysForTable(to))));
    }

    return builder.build();
  }


  /**
   *  TODO
   * The following is a workaround to a bug in H2 version 1.4.200 whereby the MERGE...USING statement does not release the source select statement
   * Please remove this method once <a href="https://github.com/h2database/h2database/issues/2196">issue 2196</a> has been fixed and H2 upgraded to the fixed version
   * This workaround uses the following alternative syntax, which fortunately does not lead to the same bug:
   *
   * <pre>
   *   WITH xmergesource AS (SELECT ...)
   *   MERGE INTO Table
   *     USING xmergesource
   *     ON (Table.id = xmergesource.id)
   *     WHEN MATCHED THEN UPDATE ...
   *     WHEN NOT MATCHED THEN INSERT ...
   * </pre>
   *
   * @see SqlDialect#getSqlFrom(MergeStatement)
   */
//  @Override
//  protected String getSqlFrom(MergeStatement statement) {
//
//    // --- TODO
//    // call the original implementation which performs various consistency checks
//    super.getSqlFrom(statement);
//
//    // --- TODO
//    // but ignore whatever it produces, and create a slightly different variant
//    final StringBuilder sqlBuilder = new StringBuilder();
//
//    // WITH xmergesource AS (SELECT ...)
//    sqlBuilder.append("WITH ")
//              .append(MERGE_SOURCE_ALIAS)
//              .append(" AS (")
//              .append(getSqlFrom(statement.getSelectStatement()))
//              .append(") ");
//
//    // MERGE INTO Table USING xmergesource
//    sqlBuilder.append("MERGE INTO ")
//              .append(schemaNamePrefix())
//              .append(statement.getTable().getName())
//              .append(" USING ")
//              .append(MERGE_SOURCE_ALIAS);
//
//    // ON (Table.id = xmergesource.id)
//    sqlBuilder.append(" ON (")
//              .append(matchConditionSqlForMergeFields(statement, MERGE_SOURCE_ALIAS, statement.getTable().getName()))
//              .append(")");
//
//    // WHEN MATCHED THEN UPDATE ...
//    sqlBuilder.append(mergeStatementWhenMatchedUpdateClause(statement));
//
//    // WHEN NOT MATCHED THEN INSERT ...
//    Iterable<String> insertField = Iterables.transform(statement.getSelectStatement().getFields(), AliasedField::getImpliedName);
//    Iterable<String> valueFields = Iterables.transform(statement.getSelectStatement().getFields(), field -> MERGE_SOURCE_ALIAS + "." + field.getImpliedName());
//
//    sqlBuilder.append(" WHEN NOT MATCHED THEN INSERT (")
//              .append(Joiner.on(", ").join(insertField))
//              .append(") VALUES (")
//              .append(Joiner.on(", ").join(valueFields))
//              .append(")");
//
//    return sqlBuilder.toString();
//  }


  @Override
  protected String getSqlFrom(SqlParameter sqlParameter) {
    return String.format("CAST(:%s AS %s)", sqlParameter.getMetadata().getName(), sqlRepresentationOfColumnType(sqlParameter.getMetadata(), false));
  }


  /**
   * @see SqlDialect#getSqlFrom(SequenceReference)
   */
  @Override
  protected String getSqlFrom(SequenceReference sequenceReference) {
    StringBuilder result = new StringBuilder();

    switch (sequenceReference.getTypeOfOperation()) {
      case NEXT_VALUE:
        result.append("NEXT");
        break;
      case CURRENT_VALUE:
        result.append("CURRENT");
        break;
    }
    result.append(" VALUE FOR ");
    result.append(sequenceReference.getName());

    return result.toString();
  }

  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#getSqlForRandomString(org.alfasoftware.morf.sql.element.Function)
   */
  @Override
  protected String getSqlForRandomString(Function function) {
    return String.format("SUBSTRING(REPLACE(RANDOM_UUID(),'-'), 1, %s)", getSqlFrom(function.getArguments().get(0)));
  }


  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#getSqlForLastDayOfMonth
   */
  @Override
  protected String getSqlForLastDayOfMonth(AliasedField date) {
    return "DATEADD(dd, -DAY(DATEADD(m,1," + getSqlFrom(date) + ")), DATEADD(m,1," + getSqlFrom(date) + "))";
  }


  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#getSqlForRowNumber()
   */
  @Override
  protected String getSqlForRowNumber() {
    return "ROW_NUMBER() OVER()";
  }


  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#getSqlForWindowFunction(Function)
   */
  @Override
  protected String getSqlForWindowFunction(Function function) {
    FunctionType functionType = function.getType();
    switch (functionType) {
      case ROW_NUMBER:
        return "ROW_NUMBER()";

      default:
        return super.getSqlForWindowFunction(function);
    }
  }


  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#getDeleteLimitSuffix(int)
   */
  @Override
  protected Optional<String> getDeleteLimitSuffix(int limit) {
    return Optional.of("LIMIT " + limit);
  }


  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#tableNameWithSchemaName(org.alfasoftware.morf.sql.element.TableReference)
   */
  @Override
  protected String tableNameWithSchemaName(TableReference tableRef) {
    if (!StringUtils.isEmpty(tableRef.getDblink())) throw new IllegalStateException("DB Links are not supported in the H2 dialect. Found dbLink=" + tableRef.getDblink() + " for tableNameWithSchemaName=" + super.tableNameWithSchemaName(tableRef));
    return super.tableNameWithSchemaName(tableRef);
  }


  @Override
  public boolean useForcedSerialImport() {
    return true;
  }
}