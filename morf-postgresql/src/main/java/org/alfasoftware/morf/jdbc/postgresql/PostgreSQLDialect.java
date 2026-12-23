package org.alfasoftware.morf.jdbc.postgresql;

import static com.google.common.base.Predicates.instanceOf;
import static org.alfasoftware.morf.metadata.SchemaUtils.namesOfColumns;
import static org.alfasoftware.morf.metadata.SchemaUtils.primaryKeysForTable;
import static org.alfasoftware.morf.sql.SelectStatement.select;
import static org.alfasoftware.morf.sql.SqlUtils.field;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.StringJoiner;

import org.alfasoftware.morf.jdbc.DatabaseMetaDataProvider;
import org.alfasoftware.morf.jdbc.DatabaseType;
import org.alfasoftware.morf.jdbc.IndexBuildProgress;
import org.alfasoftware.morf.jdbc.IndexBuildProgress.BlockingSession;
import org.alfasoftware.morf.jdbc.NamedParameterPreparedStatement;
import org.alfasoftware.morf.jdbc.RuntimeSqlException;
import org.alfasoftware.morf.jdbc.SqlDialect;
import org.alfasoftware.morf.metadata.Column;
import org.alfasoftware.morf.metadata.DataType;
import org.alfasoftware.morf.metadata.DataValueLookup;
import org.alfasoftware.morf.metadata.Index;
import org.alfasoftware.morf.metadata.SchemaResource;
import org.alfasoftware.morf.metadata.SchemaUtils;
import org.alfasoftware.morf.metadata.Sequence;
import org.alfasoftware.morf.metadata.Table;
import org.alfasoftware.morf.metadata.View;


import org.alfasoftware.morf.sql.DeleteStatement;
import org.alfasoftware.morf.sql.DeleteStatementBuilder;
import org.alfasoftware.morf.sql.DialectSpecificHint;
import org.alfasoftware.morf.sql.MergeMatchClause.MatchAction;
import org.alfasoftware.morf.sql.MergeStatement;
import org.alfasoftware.morf.sql.Hint;
import org.alfasoftware.morf.sql.OptimiseForRowCount;
import org.alfasoftware.morf.sql.ParallelQueryHint;
import org.alfasoftware.morf.sql.PostgreSQLCustomHint;
import org.alfasoftware.morf.sql.SelectFirstStatement;
import org.alfasoftware.morf.sql.SelectStatement;
import org.alfasoftware.morf.sql.SelectStatementBuilder;
import org.alfasoftware.morf.sql.UpdateStatement;
import org.alfasoftware.morf.sql.UseImplicitJoinOrder;
import org.alfasoftware.morf.sql.UseIndex;
import org.alfasoftware.morf.sql.element.AliasedField;
import org.alfasoftware.morf.sql.MergeMatchClause;
import org.alfasoftware.morf.sql.element.BlobFieldLiteral;
import org.alfasoftware.morf.sql.element.Cast;
import org.alfasoftware.morf.sql.element.ConcatenatedField;
import org.alfasoftware.morf.sql.element.Criterion;
import org.alfasoftware.morf.sql.element.FieldLiteral;
import org.alfasoftware.morf.sql.element.Function;
import org.alfasoftware.morf.sql.element.FunctionType;
import org.alfasoftware.morf.sql.element.SequenceReference;
import org.alfasoftware.morf.sql.element.SqlParameter;
import org.alfasoftware.morf.sql.element.TableReference;
import org.apache.commons.lang3.StringUtils;

import com.google.common.base.Joiner;
import com.google.common.collect.FluentIterable;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;

class PostgreSQLDialect extends SqlDialect {

  /** SQL state of a unique key violation. */
  private static final String UNIQUE_VIOLATION = "23505";

  /** SQL state of a reference to a column that does not exist. */
  private static final String UNDEFINED_COLUMN = "42703";

  /** SQL state of a reference to a table or view that does not exist. */
  private static final String UNDEFINED_TABLE = "42P01";

  /** SQL state of creating a relation, such as an index, whose name is taken. */
  private static final String DUPLICATE_TABLE = "42P07";

  /** SQL state of a missing privilege, such as building an index on a table the user does not own. */
  private static final String INSUFFICIENT_PRIVILEGE = "42501";

  /** SQL state of a program limit exceeded, such as an index row too large. */
  private static final String PROGRAM_LIMIT_EXCEEDED = "54000";

  /** SQL state of a statement cancelled, such as by {@code pg_cancel_backend}. */
  private static final String QUERY_CANCELED = "57014";

  /** SQL state of a transaction chosen as the victim of a deadlock. */
  private static final String DEADLOCK_DETECTED = "40P01";

  public PostgreSQLDialect(String schemaName) {
   super(schemaName);
  }


  @Override
  protected String databaseTypeIdentifier() {
    return PostgreSQL.IDENTIFIER;
  }


  @Override
  public DatabaseType getDatabaseType() {
    return DatabaseType.Registry.findByIdentifier(PostgreSQL.IDENTIFIER);
  }


  @Override
  public String schemaNamePrefix() {
    String schemaName = getSchemaName();

    if (StringUtils.isEmpty(schemaName)) {
      return "";
    }

    return schemaName + ".";
  }


  private String schemaNamePrefix(TableReference tableRef) {
    if(tableRef.isTemporary()) {
      return "";
    }
    if (StringUtils.isEmpty(tableRef.getSchemaName())) {
      return schemaNamePrefix();
    } else {
      return tableRef.getSchemaName() + ".";
    }
  }


  @Override
  protected String schemaNamePrefix(Table table) {
    if (table.isTemporary()) {
      return "";
    }
    return schemaNamePrefix();
  }


  @Override
  protected String schemaNamePrefix(Sequence sequence) {
    if (sequence.isTemporary()) {
      return "";
    }
    return schemaNamePrefix();
  }



  @Override
  protected String getSqlForRowNumber(){
    return "ROW_NUMBER() OVER()";
  }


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
   * https://www.postgresql.org/docs/current/datatype-numeric.html
   *  - The types DECIMAL and NUMERIC are equivalent.
   *  - BIG_INTEGER is therefore comparable to DECIMAL
   */
  @Override
  protected String getDataTypeRepresentation(DataType dataType, int width, int scale) {
    switch (dataType) {
      case STRING:
        return String.format("VARCHAR(%d)", width);

      case DECIMAL:
        return String.format("DECIMAL(%d,%d)", width, scale);

      case DATE:
        return "DATE";

      case BOOLEAN:
        return "BOOLEAN";

      case BIG_INTEGER:
        return "NUMERIC(19)";

      case INTEGER:
        return "INTEGER";

      case BLOB:
        return "BYTEA";

      case CLOB:
        return "TEXT";

      default:
        throw new UnsupportedOperationException("Cannot map column with type [" + dataType + "]");
    }
  }


  @Override
  protected String getColumnRepresentation(DataType dataType, int width, int scale) {
    if (dataType == DataType.STRING) {
      return getDataTypeRepresentation(dataType, width, scale) + " COLLATE \"POSIX\"";
    }

    return getDataTypeRepresentation(dataType, width, scale);
  }


  @Override
  protected String getSqlFrom(Cast cast) {
    if (cast.getDataType() == DataType.STRING) {
      return super.getSqlFrom(cast) + " COLLATE \"POSIX\"";
    }

    return super.getSqlFrom(cast);
  }


  @Override
  protected Collection<String> internalTableDeploymentStatements(Table table) {
    return ImmutableList.<String>builder()
        .addAll(createTableStatement(table))
        .addAll(createCommentStatements(table))
        .build();
  }


  /**
   * @see SqlDialect#internalSequenceDeploymentStatements(Sequence)
   */
  @Override
  protected Collection<String> internalSequenceDeploymentStatements(Sequence sequence) {
    return ImmutableList.<String>builder()
        .add(createSequenceStatement(sequence))
        .build();
  }


  @Override
  public Collection<String> addTableFromStatements(Table table, SelectStatement selectStatement) {
    return internalAddTableFromStatements(table, selectStatement, true);
  }


  @Override
  public Collection<String> addTableFromStatementsWithCasting(Table table, SelectStatement selectStatement) {
    return internalAddTableFromStatements(table, selectStatement, true);
  }


  private Collection<String> internalAddTableFromStatements(Table table, SelectStatement selectStatement, boolean withCasting) {
    return ImmutableList.<String>builder()
            .addAll(createTableStatement(table, selectStatement, withCasting))
            .addAll(createFieldStatements(table))
            .addAll(createCommentStatements(table))
            .addAll(createAllIndexStatements(table))
            .build();
  }


  private List<String> createTableStatement(Table table) {
    List<String> preStatements = new ArrayList<>();
    List<String> postStatements = new ArrayList<>();

    StringBuilder createTableStatement = new StringBuilder();
    beginTableStatement(table, createTableStatement);

    List<String> primaryKeys = new ArrayList<>();
    boolean first = true;

    for (Column column : table.columns()) {
      if (!first) {
        createTableStatement.append(", ");
      }

      createTableStatement.append(column.getName());
      createTableStatement.append(" ").append(sqlRepresentationOfColumnType(column));
      handleAutoNumberedColumn(table, preStatements, postStatements, createTableStatement, column, false);

      if (column.isPrimaryKey()) {
        primaryKeys.add(column.getName());
      }

      first = false;
    }

    if (!primaryKeys.isEmpty()) {
      createTableStatement
              .append(", CONSTRAINT ")
              .append(table.getName())
              .append("_PK PRIMARY KEY(")
              .append(Joiner.on(", ").join(primaryKeys))
              .append(")");
    }

    createTableStatement.append(")");

    ImmutableList.Builder<String> statements = ImmutableList.<String>builder()
            .addAll(preStatements)
            .add(createTableStatement.toString());

    statements.addAll(postStatements);

    return statements.build();
  }


  /**
   * Private method to form the SQL statement required to create a sequence in the schema.
   *
   * @param sequence The {@link Sequence} for which a create sequence SQL statement should be created.
   * @return A create sequence SQL statement
   */
  private String createSequenceStatement(Sequence sequence) {

    StringBuilder createSequenceStatement = new StringBuilder();
    createSequenceStatement.append("CREATE ");

    if (sequence.isTemporary()) {
      createSequenceStatement.append("TEMPORARY ");
    }

    createSequenceStatement.append("SEQUENCE ")
        .append(schemaNamePrefix(sequence))
        .append(sequence.getName());

    if (sequence.getStartsWith() != null) {
      createSequenceStatement.append(" START WITH ");
      createSequenceStatement.append(sequence.getStartsWith());
    }

    return createSequenceStatement.toString();

  }


  private List<String> createTableStatement(Table table, SelectStatement asSelect, boolean withCasting) {
    List<String> preStatements = new ArrayList<>();
    List<String> postStatements = new ArrayList<>();

    StringBuilder createTableStatement = new StringBuilder();
    beginTableStatement(table, createTableStatement);

    boolean first = true;

    for (Column column : table.columns()) {
      if (!first) {
        createTableStatement.append(", ");
      }

      createTableStatement.append(column.getName());
      createTableStatement.append(sqlRepresentationOfColumnType(column, false, false, false));
      handleAutoNumberedColumn(table, preStatements, postStatements, createTableStatement, column, true);

      first = false;
    }

    createTableStatement.append(")");

    String selectStatement = withCasting ? convertStatementToSQL(addCastsToSelect(table, asSelect)) : convertStatementToSQL(asSelect);
    createTableStatement.append(" AS ").append(selectStatement);

    ImmutableList.Builder<String> statements = ImmutableList.<String>builder()
            .addAll(preStatements)
            .add(createTableStatement.toString());

    statements.addAll(postStatements);

    return statements.build();
  }


  private void beginTableStatement(Table table, StringBuilder createTableStatement) {
    createTableStatement.append("CREATE ");

    if (table.isTemporary()) {
      createTableStatement.append("TEMP ");
    }

    createTableStatement.append("TABLE ")
            .append(schemaNamePrefix(table))
            .append(table.getName())
            .append(" (");
  }


  private void handleAutoNumberedColumn(Table table, List<String> preStatements, List<String> postStatements, StringBuilder createTableStatement, Column column, boolean asSelect) {
    if(column.isAutoNumbered()) {
      int autoNumberStart = column.getAutoNumberStart() == -1 ? 1 : column.getAutoNumberStart();
      String autoNumberSequenceName = schemaNamePrefix() + table.getName() + "_" + column.getName() + "_seq";
      preStatements.add("DROP SEQUENCE IF EXISTS " + autoNumberSequenceName);
      preStatements.add("CREATE SEQUENCE " + autoNumberSequenceName + " START " + autoNumberStart);

      if (asSelect) {
        postStatements.add("ALTER TABLE " + table.getName() + " ALTER " + column.getName() + " SET DEFAULT nextval('" + autoNumberSequenceName + "')");
      } else {
        createTableStatement.append(" DEFAULT nextval('").append(autoNumberSequenceName).append("')");
      }

      postStatements.add("ALTER SEQUENCE " + autoNumberSequenceName + " OWNED BY " + schemaNamePrefix() + table.getName() + "." + column.getName());
    }
  }


  private List<String> createFieldStatements(Table table) {
    List<String> fieldStatements = new ArrayList<>();
    List<String> primaryKeys = new ArrayList<>();

    StringJoiner joiner = new StringJoiner(",", "ALTER TABLE " + table.getName(), "");

    for (Column column : table.columns()) {
      if (column.isPrimaryKey()) {
        primaryKeys.add(column.getName());
      }

      if (!column.isNullable()) {
        joiner.add(" ALTER " + column.getName() + " SET NOT NULL");
      }

      if (StringUtils.isNotEmpty(column.getDefaultValue()) && !column.isAutoNumbered()) {
        joiner.add(" ALTER " + column.getName() + " SET DEFAULT " + column.getDefaultValue());
      }
    }

    if (!primaryKeys.isEmpty()) {
      joiner.add(" ADD CONSTRAINT " + table.getName() + "_PK PRIMARY KEY(" + Joiner.on(", ").join(primaryKeys) + ")");
    }

    fieldStatements.add(joiner.toString());
    return fieldStatements;
  }


  private Collection<String> createCommentStatements(Table table) {
    List<String> commentStatements = Lists.newArrayList();

    commentStatements.add(addTableComment(table));
    for (Column column : table.columns()) {
      commentStatements.add(addColumnComment(table, column));
    }

    return commentStatements;
  }


  private String addTableComment(Table table) {
    return "COMMENT ON TABLE " + schemaNamePrefix(table) + table.getName() + " IS '"+REAL_NAME_COMMENT_LABEL+":[" + table.getName() + "]'";
  }


  @Override
  public Collection<String> renameTableStatements(Table from, Table to) {
    Iterable<String> renameTable = ImmutableList.of("ALTER TABLE " + schemaNamePrefix(from) + from.getName() + " RENAME TO " + to.getName());

    // Important: PK does not get dropped upon rename!
    Iterable<String> renamePk = SchemaUtils.primaryKeysForTable(from).isEmpty()
        ? ImmutableList.of()
        : renameIndexStatements(from, from.getName() + "_pk", to.getName() + "_pk");

    Iterable<String> renameSeq = SchemaUtils.autoNumbersForTable(from).isEmpty()
        ? ImmutableList.of()
        : renameSequenceStatements(from.getName() + "_seq", to.getName() + "_seq");

    return ImmutableList.<String>builder()
        .addAll(renameTable)
        .addAll(renamePk)
        .addAll(renameSeq)
        .add(addTableComment(to))
        .build();
  }


  @Override
  public Collection<String> renameIndexStatements(Table table, String fromIndexName, String toIndexName) {
    return ImmutableList.<String>builder()
        .addAll(super.renameIndexStatements(table, fromIndexName, toIndexName))
        .add(addIndexComment(toIndexName))
        .build();
  }


  private Collection<String> renameSequenceStatements(String fromSeqName, String toSeqName) {
    return ImmutableList.of(String.format("ALTER SEQUENCE %s RENAME TO %s", fromSeqName, toSeqName));
  }


  @Override
  public Collection<String> changePrimaryKeyColumns(Table table, List<String> oldPrimaryKeyColumns, List<String> newPrimaryKeyColumns) {
    List<String> result = new ArrayList<>();

    if (!oldPrimaryKeyColumns.isEmpty()) {
      result.add(dropPrimaryKeyConstraint(table));
    }

    if (!newPrimaryKeyColumns.isEmpty()) {
      result.add(addPrimaryKeyConstraint(table));
    }

    return result;
  }


  @Override
  public Collection<String> viewDeploymentStatements(View view) {
    return ImmutableList.<String>builder()
        .addAll(super.viewDeploymentStatements(view))
        .add(addViewComment(view.getName()))
        .build();
  }


  private String addViewComment(String viewName) {
    return "COMMENT ON VIEW " + viewName + " IS '"+REAL_NAME_COMMENT_LABEL+":[" + viewName + "]'";
  }


  @Override
  public String connectionTestStatement() {
    return "SELECT 1";
  }


  @Override
  public Collection<String> dropStatements(View view) {
    return ImmutableList.of("DROP VIEW IF EXISTS " + schemaNamePrefix() + view.getName() + " CASCADE");
  }


  @Override
  protected String getFromDummyTable() {
    return "";
  }


  @Override
  protected String getSqlFrom(ConcatenatedField concatenatedField) {
    List<String> sql = new ArrayList<>();
    for (AliasedField field : concatenatedField.getConcatenationFields()) {
      sql.add(getSqlFrom(field));
    }
    return "CONCAT(" + StringUtils.join(sql, ", ") + ")";
  }

  @Override
  protected String getSqlFrom(BlobFieldLiteral field) {
    return String.format("decode('%s','hex')", field.getValue());
  }

  @Override
  protected String getSqlForDaysBetween(AliasedField toDate, AliasedField fromDate) {
    return "(" + getSqlFrom(toDate) + ") - (" + getSqlFrom(fromDate) + ")";
  }


  @Override
  protected String getSqlForMonthsBetween(AliasedField toDate, AliasedField fromDate) {
    String toDateStr = getSqlFrom(toDate);
    String fromDateStr = getSqlFrom(fromDate);
    return "("
         + "(EXTRACT(YEAR FROM "+toDateStr+") - EXTRACT(YEAR FROM "+fromDateStr+")) * 12"
         + " + (EXTRACT(MONTH FROM "+toDateStr+") - EXTRACT(MONTH FROM "+fromDateStr+"))"
         + " + CASE WHEN "+toDateStr+" > "+fromDateStr
                + " THEN CASE WHEN EXTRACT(DAY FROM "+toDateStr+") >= EXTRACT(DAY FROM "+fromDateStr+") THEN 0"
                          + " WHEN EXTRACT(MONTH FROM "+toDateStr+") <> EXTRACT(MONTH FROM "+toDateStr+" + 1) THEN 0"
                          + " ELSE -1 END"
                + " ELSE CASE WHEN EXTRACT(MONTH FROM "+fromDateStr+") <> EXTRACT(MONTH FROM "+fromDateStr+" + 1) THEN 0"
                          + " WHEN EXTRACT(DAY FROM "+fromDateStr+") >= EXTRACT(DAY FROM "+toDateStr+") THEN 0"
                          + " ELSE 1 END"
           + " END"
         + ")";
  }


  @Override
  protected String getSqlForLastDayOfMonth(AliasedField date) {
    return String.format(
        "(DATE_TRUNC('MONTH', (%s)) + INTERVAL '1 MONTH' - INTERVAL '1 DAY') :: DATE",
        getSqlFrom(date));
  }


  @Override
  protected String getSqlForDateToYyyymmdd(Function function) {
    AliasedField field = function.getArguments().get(0);
    return "TO_CHAR("+ getSqlFrom(field) + ",'YYYYMMDD') :: NUMERIC";
  }


  @Override
  protected String getSqlForDateToYyyymmddHHmmss(Function function) {
    AliasedField field = function.getArguments().get(0);
    return "TO_CHAR("+ getSqlFrom(field) + ",'YYYYMMDDHH24MISS') :: NUMERIC";
  }


  @Override
  protected String getSqlForYYYYMMDDToDate(Function function) {
    AliasedField field = function.getArguments().get(0);
    return "TO_DATE(("+ getSqlFrom(field) + ") :: TEXT,'YYYYMMDD')";
  }


  @Override
  protected String getSqlForNow(Function function) {
    return "NOW()";
  }


  @Override
  protected String getSqlForSHA256Hex(AliasedField field, AliasedField salt) {
    if (salt instanceof FieldLiteral && StringUtils.isBlank(((FieldLiteral) salt).getValue())) {
      return String.format("ENCODE(SHA256(CAST(%s as bytea)), 'hex')",
          getSqlFrom(field));
    } else {
      return String.format("ENCODE(SHA256(CAST(%s || %s as bytea)), 'hex')",
          getSqlFrom(field), getSqlFrom(salt));
    }
  }


  @Override
  protected String getSqlForAddDays(Function function) {
    AliasedField date = function.getArguments().get(0);
    AliasedField days = function.getArguments().get(1);
    return String.format(
      "(((%s) + (%s) * INTERVAL '1 DAY') :: DATE)",
      getSqlFrom(date), getSqlFrom(days));
  }


  @Override
  protected String getSqlForAddMonths(Function function) {
    AliasedField date = function.getArguments().get(0);
    AliasedField months = function.getArguments().get(1);
    return String.format(
      "(((%s) + (%s) * INTERVAL '1 MONTH') :: DATE)",
      getSqlFrom(date), getSqlFrom(months));
  }


  @Override
  protected String getSqlForRandomString(Function function) {
    String lengthSql = getSqlFrom(function.getArguments().get(0));
    String randomString = "MD5(RANDOM() :: TEXT)";
    return "UPPER(SUBSTRING(" + randomString + ", 1, (" + lengthSql + ") :: INT))";
  }


  @Override
  protected String getSqlForRandom() {
    return "RANDOM()";
  }


  @Override
  protected String getSqlForRound(Function function) {
    return "ROUND((" + getSqlFrom(function.getArguments().get(0)) + ") :: NUMERIC, " + getSqlFrom(function.getArguments().get(1)) + ")";
  }


  @Override
  protected String getSqlFrom(MergeStatement statement) {
    if (StringUtils.isBlank(statement.getTable().getName())) {
      throw new IllegalArgumentException("Cannot create SQL for a blank table");
    }

    checkSelectStatementHasNoHints(statement.getSelectStatement(), "MERGE may not be used with SELECT statement hints");

    Iterable<String> destinationFields = Iterables.transform(
        statement.getSelectStatement().getFields(),
        AliasedField::getImpliedName);

    Iterable<AliasedField> updateExpressions = getMergeStatementUpdateExpressions(statement);
    String updateExpressionsSql = getMergeStatementAssignmentsSql(updateExpressions);

    Iterable<String> keyFields = Iterables.transform(
        statement.getTableUniqueKey(),
        AliasedField::getImpliedName);

    StringBuilder sqlBuilder = new StringBuilder();

    sqlBuilder.append("INSERT INTO ")
              .append(tableNameWithSchemaName(statement.getTable()))
              .append(" (")
              .append(Joiner.on(", ").join(destinationFields))
              .append(") ")
              .append(getSqlFrom(statement.getSelectStatement()))
              .append(" ON CONFLICT (")
              .append(Joiner.on(",").join(keyFields))
              .append(")");

    if (getNonKeyFieldsFromMergeStatement(statement).iterator().hasNext()) {
      sqlBuilder.append(" DO UPDATE SET ")
                .append(updateExpressionsSql);

      Optional<MergeMatchClause> whenMatchedAction = statement.getWhenMatchedAction();
      if (whenMatchedAction.isPresent()) {
        MergeMatchClause mergeMatchClause = whenMatchedAction.get();
        Optional<Criterion> whereClause = mergeMatchClause.getWhereClause();
        if (mergeMatchClause.getAction() == MatchAction.UPDATE && whereClause.isPresent()) {
          sqlBuilder.append(" WHERE ")
          .append(getSqlFrom(whereClause.get()));
        }
      }
    } else {
      sqlBuilder.append(" DO NOTHING");
    }

    return sqlBuilder.toString();
  }


  /**
   * @see SqlDialect#getSqlFrom(SequenceReference)
   */
  @Override
  protected String getSqlFrom(SequenceReference sequenceReference) {
    StringBuilder result = new StringBuilder();

    switch (sequenceReference.getTypeOfOperation()) {
      case NEXT_VALUE:
        result.append("nextval('");
        break;
      case CURRENT_VALUE:
        result.append("currval('");
        break;
    }

    result.append(sequenceReference.getName());

    result.append("')");

    return result.toString();

  }

  @Override
  protected String getSqlFrom(MergeStatement.InputField field) {
    return "EXCLUDED." + field.getName();
  }


  @Override
  protected String getSqlFrom(SelectFirstStatement stmt) {
    StringBuilder result = new StringBuilder("SELECT ");
    // Start by adding the field
    result.append(getSqlFrom(stmt.getFields().get(0)));

    appendFrom(result, stmt);
    appendJoins(result, stmt, innerJoinKeyword(stmt));
    appendWhere(result, stmt);
    appendOrderBy(result, stmt);

    result.append(" LIMIT 1 OFFSET 0");

    return result.toString().trim();
  }


  @Override
  protected Optional<String> getSelectLimitSuffix(int limit) {
    return Optional.of("LIMIT " + limit);
  }


  @Override
  protected String selectStatementPreFieldDirectives(SelectStatement selectStatement) {
    StringBuilder builder = new StringBuilder();

    for (Hint hint : selectStatement.getHints()) {
      if (hint instanceof OptimiseForRowCount) {
        // not available in pg_hint_plan
      }
      else if (hint instanceof UseIndex) {
        UseIndex useIndex = (UseIndex)hint;
        builder.append(" IndexScan(")
          .append(StringUtils.isEmpty(useIndex.getTable().getAlias()) ? useIndex.getTable().getName() : useIndex.getTable().getAlias())
          .append(" ")
          .append(useIndex.getIndexName().toLowerCase())
          .append(")");
      }
      else if (hint instanceof UseImplicitJoinOrder) {
        // not available in pg_hint_plan
        // actually, there is Leading hint, which we could abuse
      }
      else if (hint instanceof ParallelQueryHint) {
        // not available in pg_hint_plan
      }
      else if (hint instanceof PostgreSQLCustomHint) {
        builder.append(" ")
        .append(((PostgreSQLCustomHint)hint).getCustomHint());
      }
      else if ( hint instanceof DialectSpecificHint && ((DialectSpecificHint)hint).isSameDatabaseType(PostgreSQL.IDENTIFIER) ) {
        builder.append(" ")
        .append(((DialectSpecificHint)hint).getHintContents());
      }
    }

    if (builder.length() == 0) {
      return super.selectStatementPreFieldDirectives(selectStatement);
    }

    return "/*+" + builder.append(" */ ");
  }


  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#updateStatementPreTableDirectives(org.alfasoftware.morf.sql.UpdateStatement)
   */
  @Override
  protected String updateStatementPreTableDirectives(UpdateStatement updateStatement) {
    StringBuilder builder = new StringBuilder();

    for (Hint hint : updateStatement.getHints()) {
      if ( hint instanceof DialectSpecificHint && ((DialectSpecificHint)hint).isSameDatabaseType(PostgreSQL.IDENTIFIER) ) {
        builder.append(" ")
                .append(((DialectSpecificHint)hint).getHintContents());
      }
    }

    if (builder.length() == 0) {
      return super.updateStatementPreTableDirectives(updateStatement);
    }

    return "/*+" + builder.append(" */ ");
  }


  @Override
  public Collection<String> alterTableAddColumnStatements(Table table, Column column) {
    return ImmutableList.of("ALTER TABLE " + schemaNamePrefix(table) + table.getName() + " ADD COLUMN " + column.getName() + " " + sqlRepresentationOfColumnType(column, true),
        addColumnComment(table, column));
  }


  @Override
  public Collection<String> getSqlForAnalyseTable(Table table) {
    return ImmutableList.of("ANALYZE " + schemaNamePrefix(table) + table.getName());
  }


  @Override
  public Collection<String> alterTableChangeColumnStatements(Table table, Column oldColumn, Column newColumn) {
    List<String> statements = new ArrayList<>();

    Table oldTable = oldTableForChangeColumn(table, oldColumn, newColumn);

    // the key survives renames and type changes (PostgreSQL rebuilds its index itself when it has to),
    // so it is only recreated when the column joins or leaves it
    boolean recreatePrimaryKey = oldColumn.isPrimaryKey() != newColumn.isPrimaryKey();

    if (recreatePrimaryKey && !primaryKeysForTable(oldTable).isEmpty()) {
      statements.add(dropPrimaryKeyConstraint(table));
    }

    if (oldColumn.isAutoNumbered() && !newColumn.isAutoNumbered()) {
      String autoNumberSequenceName = schemaNamePrefix() + table.getName() + "_" + oldColumn.getName() + "_seq";
      statements.add("DROP SEQUENCE IF EXISTS " + autoNumberSequenceName + " CASCADE");
    }

    if(!oldColumn.getName().equalsIgnoreCase(newColumn.getName())) {
      statements.add("ALTER TABLE " + schemaNamePrefix(table) + table.getName() + " RENAME " + oldColumn.getName() + " TO " + newColumn.getName());
    }

    boolean alterNullable = oldColumn.isNullable() != newColumn.isNullable();
    boolean alterType = oldColumn.getType() != newColumn.getType() || oldColumn.getScale() != newColumn.getScale() || oldColumn.getWidth() != newColumn.getWidth();
    boolean alterDefaultValue = !Objects.equals(oldColumn.getDefaultValue(), newColumn.getDefaultValue());

    if(alterNullable || alterType || alterDefaultValue) {
      statements.add(addAlterTableConstraint(table, newColumn, alterNullable, alterType, alterDefaultValue));
    }

    if (recreatePrimaryKey && !primaryKeysForTable(table).isEmpty()) {
      statements.add(addPrimaryKeyConstraint(table));
    }

    statements.add(addColumnComment(table, newColumn));

    return statements;
  }


  private String addAlterTableConstraint(Table table, Column newColumn, boolean alterNullable, boolean alterType,
      boolean alterDefaultValue) {

    return "ALTER TABLE " + schemaNamePrefix(table) + table.getName()
            + (alterNullable ? " ALTER COLUMN " + newColumn.getName() + (newColumn.isNullable() ? " DROP NOT NULL" : " SET NOT NULL") : "")
            + (alterNullable && alterType ? "," : "")
            + (alterType ? " ALTER COLUMN " + newColumn.getName() + " TYPE " + sqlRepresentationOfColumnType(newColumn, false, false, true) : "")
            + (alterDefaultValue && (alterNullable || alterType) ? "," : "")
            + (alterDefaultValue ? " ALTER COLUMN " + newColumn.getName() + (!newColumn.getDefaultValue().isEmpty() ? " SET DEFAULT " + sqlForDefaultClauseLiteral(newColumn) : " DROP DEFAULT") : "");
  }


  private String addColumnComment(Table table, Column column) {
    StringBuilder comment = new StringBuilder ("COMMENT ON COLUMN " + schemaNamePrefix(table) + table.getName() + "." + column.getName() + " IS '"+REAL_NAME_COMMENT_LABEL+":[" + column.getName() + "]/TYPE:[" + column.getType().toString() + "]");
    if(column.isAutoNumbered()) {
      int autoNumberStart = column.getAutoNumberStart() == -1 ? 1 : column.getAutoNumberStart();
      comment.append("/AUTONUMSTART:[").append(autoNumberStart).append("]");
    }
    comment.append("'");
    return comment.toString();
  }


  private String dropPrimaryKeyConstraint(Table table) {
    return "ALTER TABLE " + schemaNamePrefix(table) + table.getName() + " DROP CONSTRAINT " + table.getName() + "_PK";
  }


  private String addPrimaryKeyConstraint(Table table) {
    return "ALTER TABLE " + schemaNamePrefix(table) + table.getName() + " ADD CONSTRAINT " + table.getName() + "_PK PRIMARY KEY(" + Joiner.on(", ").join(namesOfColumns(SchemaUtils.primaryKeysForTable(table))) + ")";
  }


  @Override
  public Collection<String> alterTableDropColumnStatements(Table table, Column column) {
    String dropColumn = "ALTER TABLE " + schemaNamePrefix(table) + table.getName() + " DROP COLUMN " + column.getName();

    // dropping a column silently drops a multi-column key containing it, so the key is recreated on the remaining columns
    if (column.isPrimaryKey() && !primaryKeysForTable(table).isEmpty()) {
      return ImmutableList.of(dropPrimaryKeyConstraint(table), dropColumn, addPrimaryKeyConstraint(table));
    }

    return ImmutableList.of(dropColumn);
  }


  @Override
  protected Collection<String> indexDeploymentStatements(Table table, Index index) {
    StringBuilder statement = new StringBuilder();

    statement.append("CREATE ");
    if (index.isUnique()) {
      statement.append("UNIQUE ");
    }
    statement.append("INDEX ")
             .append(index.getName())
             .append(" ON ")
             .append(schemaNamePrefix(table))
             .append(table.getName())
             .append(" (")
             .append(Joiner.on(", ").join(index.columnNames()))
             .append(")");

    return ImmutableList.<String>builder()
      .add(statement.toString())
      .add(addIndexComment(index.getName()))
      .build();
  }


  private String addIndexComment(String indexName) {
    return "COMMENT ON INDEX " + indexName + " IS '"+REAL_NAME_COMMENT_LABEL+":[" + indexName + "]'";
  }


  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#supportsDeferredIndexCreation()
   */
  @Override
  public boolean supportsDeferredIndexCreation() {
    return true;
  }


  /**
   * Builds the index concurrently, so that writes to the table go on during the build, and records its real name in
   * the index comment as {@link #addIndexStatements(Table, Index)} does. The comment is schema qualified because the
   * build runs on a pooled connection whose search path may not include the schema; the index itself is always created
   * in the schema of its table.
   *
   * @see org.alfasoftware.morf.jdbc.SqlDialect#deferredIndexDeploymentStatements(org.alfasoftware.morf.metadata.Table, org.alfasoftware.morf.metadata.Index)
   */
  @Override
  public Collection<String> deferredIndexDeploymentStatements(Table table, Index index) {
    return ImmutableList.of(
      "CREATE " + (index.isUnique() ? "UNIQUE " : "") + "INDEX CONCURRENTLY " + index.getName()
        + " ON " + schemaNamePrefix(table) + table.getName() + " (" + Joiner.on(", ").join(index.columnNames()) + ")",
      "COMMENT ON INDEX " + schemaNamePrefix(table) + index.getName() + " IS '" + REAL_NAME_COMMENT_LABEL + ":[" + index.getName() + "]'");
  }


  /**
   * Drops the index concurrently, so that writes to the table go on, and only if it exists.
   *
   * @see org.alfasoftware.morf.jdbc.SqlDialect#deferredIndexDropStatements(org.alfasoftware.morf.metadata.Table, org.alfasoftware.morf.metadata.Index)
   */
  @Override
  public Collection<String> deferredIndexDropStatements(Table table, Index index) {
    return ImmutableList.of("DROP INDEX CONCURRENTLY IF EXISTS " + schemaNamePrefix(table) + index.getName());
  }


  /**
   * CREATE INDEX CONCURRENTLY and DROP INDEX CONCURRENTLY cannot run inside a transaction.
   *
   * @see org.alfasoftware.morf.jdbc.SqlDialect#deferredIndexBuildRequiresAutoCommit()
   */
  @Override
  public boolean deferredIndexBuildRequiresAutoCommit() {
    return true;
  }


  /**
   * Reads {@code pg_index.indisvalid}, which is false for an index a failed concurrent build left behind.
   *
   * @see org.alfasoftware.morf.jdbc.SqlDialect#isIndexValid(java.sql.Connection, java.lang.String, java.lang.String)
   */
  @Override
  public Optional<Boolean> isIndexValid(Connection connection, String tableName, String indexName) {
    String sql = "SELECT i.indisvalid FROM pg_index i"
        + " JOIN pg_class ic ON ic.oid = i.indexrelid"
        + " JOIN pg_class tc ON tc.oid = i.indrelid"
        + " JOIN pg_namespace n ON n.oid = ic.relnamespace"
        + " WHERE lower(ic.relname) = lower(?) AND lower(tc.relname) = lower(?) AND " + indexSchemaCondition();
    try (PreparedStatement statement = connection.prepareStatement(sql)) {
      setIndexQueryParameters(statement, tableName, indexName);
      try (ResultSet resultSet = statement.executeQuery()) {
        return resultSet.next() ? Optional.of(resultSet.getBoolean(1)) : Optional.empty();
      }
    } catch (SQLException e) {
      throw new RuntimeSqlException("Error reading whether index [" + indexName + "] on table [" + tableName + "] is valid", e);
    }
  }


  /**
   * Reads {@code pg_stat_progress_create_index}, which lists the index builds running in any session, for the current
   * database, as object ids are only unique within a database. The view exists from PostgreSQL 12; on earlier versions
   * whether a build is running cannot be told. It only shows the tables and indexes of builds run by the same user (or
   * with the {@code pg_read_all_stats} role).
   *
   * @see org.alfasoftware.morf.jdbc.SqlDialect#isIndexBuildInProgress(java.sql.Connection, java.lang.String, java.lang.String)
   */
  @Override
  public Optional<Boolean> isIndexBuildInProgress(Connection connection, String tableName, String indexName) {
    String sql = "SELECT 1" + fromIndexBuildsInProgress("")
        + " AND lower(ic.relname) = lower(?) AND lower(tc.relname) = lower(?) AND " + indexSchemaCondition();
    try (PreparedStatement statement = connection.prepareStatement(sql)) {
      setIndexQueryParameters(statement, tableName, indexName);
      try (ResultSet resultSet = statement.executeQuery()) {
        return Optional.of(resultSet.next());
      }
    } catch (SQLException e) {
      if (UNDEFINED_TABLE.equals(e.getSQLState())) {
        return Optional.empty();
      }
      throw new RuntimeSqlException("Error reading whether index [" + indexName + "] on table [" + tableName + "] is being built", e);
    }
  }


  /**
   * Reads the phase, blocks and session of the build from {@code pg_stat_progress_create_index}, how long it has run
   * from {@code pg_stat_activity}, and the sessions it waits for from {@code pg_blocking_pids}, such as transactions
   * that started before a concurrent build. The same visibility as for
   * {@link #isIndexBuildInProgress(Connection, String, String)} applies. The current user may cancel a build as
   * {@code pg_cancel_backend} allows: if it has the privileges of the build's role or of {@code pg_signal_backend}, and,
   * for a build run by a superuser, only if it is a superuser too.
   *
   * @see org.alfasoftware.morf.jdbc.SqlDialect#indexBuildProgress(java.sql.Connection, java.lang.String, java.lang.String)
   */
  @Override
  public Optional<IndexBuildProgress> indexBuildProgress(Connection connection, String tableName, String indexName) {
    String sql = "SELECT p.pid, p.phase, p.blocks_done, p.blocks_total, EXTRACT(EPOCH FROM now() - a.query_start),"
        + " (pg_has_role(a.usesysid, 'USAGE') OR pg_has_role('pg_signal_backend', 'USAGE'))"
        + " AND (NOT r.rolsuper OR (SELECT rolsuper FROM pg_roles WHERE rolname = current_user))"
        + fromIndexBuildsInProgress(" JOIN pg_stat_activity a ON a.pid = p.pid JOIN pg_roles r ON r.oid = a.usesysid")
        + " AND lower(ic.relname) = lower(?) AND lower(tc.relname) = lower(?) AND " + indexSchemaCondition();
    try (PreparedStatement statement = connection.prepareStatement(sql)) {
      setIndexQueryParameters(statement, tableName, indexName);
      try (ResultSet resultSet = statement.executeQuery()) {
        if (!resultSet.next()) {
          return Optional.empty();
        }
        int pid = resultSet.getInt(1);
        String phase = resultSet.getString(2);
        long blocksDone = resultSet.getLong(3);
        long blocksTotal = resultSet.getLong(4);
        Duration elapsed = seconds(resultSet, 5);
        boolean cancellable = resultSet.getBoolean(6);
        return Optional.of(new IndexBuildProgress(phase, String.valueOf(pid), elapsed, blocksDone, blocksTotal, blockingSessions(connection, pid), cancellable));
      }
    } catch (SQLException e) {
      if (UNDEFINED_TABLE.equals(e.getSQLState())) {
        return Optional.empty();
      }
      throw new RuntimeSqlException("Error reading the progress of the build of index [" + indexName + "] on table [" + tableName + "]", e);
    }
  }


  /**
   * @return the sessions the session of the build waits for, with what they are doing and how long their transactions
   *     have been open, as far as the current user may see.
   */
  private List<BlockingSession> blockingSessions(Connection connection, int pid) throws SQLException {
    String sql = "SELECT b.pid, b.state, EXTRACT(EPOCH FROM now() - b.xact_start), b.application_name"
        + " FROM pg_stat_activity b WHERE b.pid = ANY (pg_blocking_pids(?)) ORDER BY b.pid";
    List<BlockingSession> sessions = new ArrayList<>();
    try (PreparedStatement statement = connection.prepareStatement(sql)) {
      statement.setInt(1, pid);
      try (ResultSet resultSet = statement.executeQuery()) {
        while (resultSet.next()) {
          sessions.add(new BlockingSession(String.valueOf(resultSet.getInt(1)), resultSet.getString(2), seconds(resultSet, 3), resultSet.getString(4)));
        }
      }
    }
    return sessions;
  }


  /**
   * @return the number of seconds in the column as a duration, or null if the column is null.
   */
  private Duration seconds(ResultSet resultSet, int column) throws SQLException {
    double seconds = resultSet.getDouble(column);
    return resultSet.wasNull() ? null : Duration.ofSeconds((long) seconds);
  }


  /**
   * Cancels the session building the index with {@code pg_cancel_backend}, which ends its statement and leaves an
   * invalid index, dropped by the next build. The upgrade's own statements on the table then wait only for the
   * cancelled build to end.
   *
   * @see org.alfasoftware.morf.jdbc.SqlDialect#deferredIndexBuildCancelStatements(java.lang.String, java.lang.String)
   */
  @Override
  public Collection<String> deferredIndexBuildCancelStatements(String tableName, String indexName) {
    String schemaCondition = StringUtils.isEmpty(getSchemaName())
        ? "n.nspname = current_schema()"
        : "lower(n.nspname) = lower(" + makeStringLiteral(getSchemaName()) + ")";
    return ImmutableList.of("SELECT pg_cancel_backend(p.pid)" + fromIndexBuildsInProgress("")
        + " AND lower(ic.relname) = lower(" + makeStringLiteral(indexName) + ")"
        + " AND lower(tc.relname) = lower(" + makeStringLiteral(tableName) + ") AND " + schemaCondition);
  }


  /**
   * Sets {@code statement_timeout} to zero, {@code transaction_timeout} (PostgreSQL 17 and later) to zero, and
   * {@code lock_timeout} as given, for the session; they may be set for the database user, and would otherwise stop
   * long builds. Any user may change them for its own session. They are session settings, as concurrent builds cannot
   * run in a transaction, so they are restored to what they were. If a change fails, the settings already changed are
   * put back before the failure is thrown.
   *
   * @see org.alfasoftware.morf.jdbc.SqlDialect#applyDeferredIndexSessionSettings(java.sql.Connection, java.time.Duration)
   */
  @Override
  public List<String> applyDeferredIndexSessionSettings(Connection connection, Duration lockTimeout) {
    try (Statement statement = connection.createStatement()) {
      String statementTimeout;
      String previousLockTimeout;
      String transactionTimeout;
      try (ResultSet resultSet = statement.executeQuery("SELECT current_setting('statement_timeout'), current_setting('lock_timeout'),"
          + " current_setting('transaction_timeout', true)")) {
        resultSet.next();
        statementTimeout = resultSet.getString(1);
        previousLockTimeout = resultSet.getString(2);
        transactionTimeout = resultSet.getString(3);
      }
      List<String> restore = new ArrayList<>();
      try {
        statement.execute("SET statement_timeout = 0");
        restore.add("SET statement_timeout = " + makeStringLiteral(statementTimeout));
        statement.execute("SET lock_timeout = " + lockTimeout.toMillis());
        restore.add("SET lock_timeout = " + makeStringLiteral(previousLockTimeout));
        if (transactionTimeout != null) {
          statement.execute("SET transaction_timeout = 0");
          restore.add("SET transaction_timeout = " + makeStringLiteral(transactionTimeout));
        }
      } catch (SQLException e) {
        restoreSessionSettings(statement, restore, e);
        throw e;
      }
      return restore;
    } catch (SQLException e) {
      throw new RuntimeSqlException("Error changing the session settings of a deferred index connection", e);
    }
  }


  /**
   * Puts back the settings changed before a later change failed, as the caller gets no statements to restore them with
   * and the connection would otherwise go back to its pool with its timeouts switched off. A setting that cannot be put
   * back is added to the failure.
   *
   * @param statement the statement of the session.
   * @param restore the statements that restore the settings changed so far.
   * @param failure the failure of the change, which is thrown afterwards.
   */
  private void restoreSessionSettings(Statement statement, List<String> restore, SQLException failure) {
    for (String sql : restore) {
      try {
        statement.execute(sql);
      } catch (SQLException e) {
        failure.addSuppressed(e);
      }
    }
  }


  /**
   * Duplicate keys for a unique index (23505), a missing column (42703), a user that does not own the table (42501) and
   * an index row too large (54000) cannot be fixed by retrying.
   *
   * @see org.alfasoftware.morf.jdbc.SqlDialect#isNonRetryableIndexBuildFailure(java.sql.SQLException)
   */
  @Override
  public boolean isNonRetryableIndexBuildFailure(SQLException failure) {
    return UNIQUE_VIOLATION.equals(failure.getSQLState())
        || UNDEFINED_COLUMN.equals(failure.getSQLState())
        || INSUFFICIENT_PRIVILEGE.equals(failure.getSQLState())
        || PROGRAM_LIMIT_EXCEEDED.equals(failure.getSQLState());
  }


  /**
   * A statement cancelled (57014), for example by an upgrade with {@code pg_cancel_backend}, or chosen as the victim of
   * a deadlock (40P01). Statement timeouts, which also report 57014, are switched off for builds.
   *
   * @see org.alfasoftware.morf.jdbc.SqlDialect#isIndexBuildCancelled(java.sql.SQLException)
   */
  @Override
  public boolean isIndexBuildCancelled(SQLException failure) {
    return QUERY_CANCELED.equals(failure.getSQLState()) || DEADLOCK_DETECTED.equals(failure.getSQLState());
  }


  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#isIndexAlreadyExistsFailure(java.sql.SQLException)
   */
  @Override
  public boolean isIndexAlreadyExistsFailure(SQLException failure) {
    return DUPLICATE_TABLE.equals(failure.getSQLState());
  }


  /**
   * @param joins further joins, on the build {@code p} or its index {@code ic}, table {@code tc} and schema {@code n}.
   * @return the FROM and WHERE clauses that select the index builds running in the current database.
   */
  private String fromIndexBuildsInProgress(String joins) {
    return " FROM pg_stat_progress_create_index p"
        + " JOIN pg_class ic ON ic.oid = p.index_relid"
        + " JOIN pg_class tc ON tc.oid = p.relid"
        + " JOIN pg_namespace n ON n.oid = ic.relnamespace"
        + joins
        + " WHERE p.datid = (SELECT oid FROM pg_database WHERE datname = current_database())";
  }


  /**
   * @return the condition on {@code n.nspname} that keeps the configured schema, or the current one.
   */
  private String indexSchemaCondition() {
    return StringUtils.isEmpty(getSchemaName()) ? "n.nspname = current_schema()" : "lower(n.nspname) = lower(?)";
  }


  /**
   * Sets the index, table and, if configured, schema parameters of a catalogue query.
   */
  private void setIndexQueryParameters(PreparedStatement statement, String tableName, String indexName) throws SQLException {
    statement.setString(1, indexName);
    statement.setString(2, tableName);
    if (!StringUtils.isEmpty(getSchemaName())) {
      statement.setString(3, getSchemaName());
    }
  }


  @Override
  public void prepareStatementParameters(NamedParameterPreparedStatement statement, DataValueLookup values, SqlParameter parameter) throws SQLException {
    switch (parameter.getMetadata().getType()) {
      case BLOB:
        byte[] blobVal = values.getByteArray(parameter.getImpliedName());
        if (blobVal == null) {
          InputStream inputStream = new ByteArrayInputStream(new byte[]{});
          statement.setBinaryStream(parameter, inputStream);
        } else {
          InputStream inputStream = new ByteArrayInputStream(blobVal);
          statement.setBinaryStream(parameter, inputStream);
        }
        return;

      default:
        super.prepareStatementParameters(statement, values, parameter);
        return;
    }
  }


  @Override
  protected String getSqlFrom(Boolean literalValue) {
    return literalValue ? "TRUE" : "FALSE";
  }


  @Override
  protected String getSqlForSome(Function function) {
    return "BOOL_OR(" + getSqlFrom(function.getArguments().get(0)) + ")";
  }


  @Override
  protected String getSqlForEvery(Function function) {
    return "BOOL_AND(" + getSqlFrom(function.getArguments().get(0)) + ")";
  }


  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#getSqlFrom(DeleteStatement)
   */
  @Override
  protected String getSqlFrom(DeleteStatement statement) {
    if (statement.getLimit().isPresent()) {
      StringBuilder sqlBuilder = new StringBuilder();

      DeleteStatementBuilder deleteStatement = DeleteStatement.delete(statement.getTable());
      sqlBuilder.append(super.getSqlFrom(deleteStatement.build()));

      // Now add the limit clause, using the current table id.
      sqlBuilder.append(" WHERE ctid IN (");

      SelectStatementBuilder selectStatement = select().fields(field("ctid")).from(statement.getTable());
      if (statement.getWhereCriterion() != null) {
        selectStatement = selectStatement.where(statement.getWhereCriterion());
      }
      sqlBuilder.append(getSqlFrom(selectStatement.build()));

      // We have already checked statement.getLimit().isPresent() here, but Sonar gives a false postive on the .get() below
      sqlBuilder.append(" LIMIT ").append(statement.getLimit().get()).append(")"); //NOSONAR

      return sqlBuilder.toString();
    }
    return super.getSqlFrom(statement);
  }


  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#tableNameWithSchemaName(org.alfasoftware.morf.sql.element.TableReference)
   */
  @Override
  protected String tableNameWithSchemaName(TableReference tableRef) {
    if (StringUtils.isEmpty(tableRef.getDblink())) {
      return schemaNamePrefix(tableRef) + tableRef.getName();
    } else {
      return tableRef.getDblink() + "." + tableRef.getName();
    }
  }

  //
  // ====== Auto-healing below ======
  //

  /**
   * @see org.alfasoftware.morf.jdbc.SqlDialect#getSchemaConsistencyStatements(org.alfasoftware.morf.metadata.SchemaResource)
   */
  @Override
  public List<String> getSchemaConsistencyStatements(SchemaResource schemaResource) {
    return getPostgreSQLMetaDataProvider(schemaResource)
            .map(this::getSchemaConsistencyStatements)
            .orElseGet(() -> super.getSchemaConsistencyStatements(schemaResource));
  }


  @Override
  public boolean useForcedSerialImport() {
    return false;
  }


  private List<String> getSchemaConsistencyStatements(PostgreSQLMetaDataProvider metaDataProvider) {
    return FluentIterable.from(metaDataProvider.tables())
            .transformAndConcat(table -> healTable(metaDataProvider, table))
            .toList(); // turn all the concatenated fluent iterables into a firm immutable list
  }


  private Iterable<String> healTable(PostgreSQLMetaDataProvider metaDataProvider, Table table) {
    Iterable<String> statements = healIndexes(metaDataProvider, table);

    if (statements.iterator().hasNext()) {
      List<String> intro = ImmutableList.of(convertCommentToSQL("Auto-Healing table: " + table.getName()));
      return Iterables.concat(intro, statements);
    }
    return ImmutableList.of();
  }


  private Iterable<String> healIndexes(PostgreSQLMetaDataProvider metaDataProvider, Table table) {
    // Postgres 15 can deal with duplicate NULLs in unique indexes on it's own
    if (Integer.parseInt(metaDataProvider.getDatabaseInformation().get(DatabaseMetaDataProvider.DATABASE_MAJOR_VERSION)) >= 15) {
      // TODO
      // See https://www.postgresql.org/docs/current/sql-createindex.html
      // Once we support Postgres 15, we should introduce CREATE INDEX ... NULLS NOT DISTINCT
      return ImmutableList.of();
    }

    return ImmutableList.of();
  }


  private Optional<PostgreSQLMetaDataProvider> getPostgreSQLMetaDataProvider(SchemaResource schemaResource) {
    return schemaResource.getAdditionalMetadata()
            .filter(instanceOf(PostgreSQLMetaDataProvider.class))
            .map(PostgreSQLMetaDataProvider.class::cast);
  }

}
