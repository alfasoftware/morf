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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;

import javax.sql.DataSource;

import org.alfasoftware.morf.jdbc.ConnectionResources;
import org.alfasoftware.morf.jdbc.IndexBuildProgress;
import org.alfasoftware.morf.jdbc.SqlDialect;
import org.alfasoftware.morf.upgrade.SchemaChangeSequence;
import org.alfasoftware.morf.upgrade.UpgradeModifies;
import org.alfasoftware.morf.upgrade.UpgradeStep;
import org.alfasoftware.morf.upgrade.UpgradeTableResolution;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;

/**
 * Keeps running builds of outstanding deferred indexes from holding up an upgrade.
 *
 * <p>A build goes on in the database after the node that started it stops, so an upgrade can start while one runs. The
 * upgrade's DDL on that table would then wait for the build, possibly for hours, and every query on the table would
 * queue behind the DDL meanwhile. So for an upgrade with steps to apply, the upgrade's first statements cancel any build
 * of the outstanding indexes in the database on the tables the steps modify; the indexes stay outstanding and are built
 * again after the upgrade (the cancelled build counts as a failed attempt). The statements are emitted whether or not a
 * build is running when the upgrade is planned, and do nothing if none is running when they run, so that a script run
 * later still cancels the builds then running. Builds on other tables go on. A step whose modified tables cannot be read
 * from its changes, because it runs portable SQL without declaring them with {@link UpgradeModifies}, is taken to modify
 * every table. Where a build running when the upgrade is planned cannot be cancelled, the upgrade is refused with a
 * message saying what to do, before anything is logged as cancelled.</p>
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
public class DeferredIndexUpgradeGuard {

  private static final Log log = LogFactory.getLog(DeferredIndexUpgradeGuard.class);

  private final Function<DataSource, DeferredIndexProgressReader> progressReaderFactory;
  private final SqlDialect sqlDialect;


  /**
   * @param connectionResources the connection resources of the schema being upgraded.
   */
  public DeferredIndexUpgradeGuard(ConnectionResources connectionResources) {
    this(dataSource -> new DeferredIndexProgressReader(dataSource, connectionResources.sqlDialect()), connectionResources.sqlDialect());
  }


  /**
   * @param progressReaderFactory builds the progress reader for the data source the upgrade reads from.
   * @param sqlDialect the dialect of the schema being upgraded.
   */
  DeferredIndexUpgradeGuard(Function<DataSource, DeferredIndexProgressReader> progressReaderFactory, SqlDialect sqlDialect) {
    this.progressReaderFactory = progressReaderFactory;
    this.sqlDialect = sqlDialect;
  }


  /**
   * @param outstanding the outstanding deferred indexes as the upgrade starts.
   * @param schemaChangeSequence the steps the upgrade applies.
   * @param dataSource the data source the upgrade reads from.
   * @return the statements, to run before the upgrade's steps, that cancel the running builds of outstanding indexes on
   *     the tables the steps modify; empty if there are none.
   * @throws IllegalStateException if such a build cannot be cancelled.
   */
  public List<String> cancelStatements(OutstandingDeferredIndexes outstanding, SchemaChangeSequence schemaChangeSequence, DataSource dataSource) {
    Optional<Set<String>> modifiedTables = modifiedTables(schemaChangeSequence);
    DeferredIndexProgressReader progressReader = null;
    List<String> statements = new ArrayList<>();
    List<String> cancelled = new ArrayList<>();
    List<String> uncancellable = new ArrayList<>();
    for (DeferredIndex row : outstanding.getPresentIndexes()) {
      if (modifiedTables.isPresent() && !modifiedTables.get().contains(row.getTableName())) {
        continue;
      }
      if (progressReader == null) {
        progressReader = progressReaderFactory.apply(dataSource);
      }
      String name = "[" + row.getTableName() + "." + row.getIndexName() + "] (";
      Collection<String> cancel = sqlDialect.deferredIndexBuildCancelStatements(row.getTableName(), row.getIndexName());
      Optional<IndexBuildProgress> progress = progressReader.read(row.getTableName(), row.getIndexName());
      if (progress.isPresent() && (cancel.isEmpty() || !progress.get().isCancellable())) {
        uncancellable.add(name + progress.get() + ")");
      } else if (progress.isPresent()) {
        cancelled.add(name + progress.get() + ")");
      }
      statements.addAll(cancel);
    }
    if (!uncancellable.isEmpty()) {
      throw new IllegalStateException("Deferred indexes are being built on tables this upgrade modifies, and the upgrade cannot"
          + " cancel the builds (the database cannot cancel them, or this database user may not): " + String.join(", ", uncancellable)
          + ". The upgrade would wait for them, holding up every query on those tables meanwhile. Cancel the builds, or wait"
          + " for them to finish (on some databases, for an interrupted build to be cleaned up), then start the upgrade again."
          + " The indexes stay outstanding and are built after the upgrade.");
    }
    if (!cancelled.isEmpty()) {
      log.warn("Deferred indexes are being built on tables this upgrade modifies: " + String.join(", ", cancelled) + ". The"
          + " upgrade's first statements cancel the builds, so as not to wait for them; the indexes stay outstanding and are"
          + " built again after the upgrade.");
    }
    if (!statements.isEmpty()) {
      statements.add(0, sqlDialect.convertCommentToSQL("Cancel any build of deferred indexes on tables this upgrade modifies; they are built again after the upgrade"));
    }
    return statements;
  }


  /**
   * @return the tables the steps modify, matched whatever their case, or empty if any table may be modified.
   */
  private Optional<Set<String>> modifiedTables(SchemaChangeSequence schemaChangeSequence) {
    UpgradeTableResolution resolution = schemaChangeSequence.getUpgradeTableResolution();
    Set<String> tables = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
    for (UpgradeStep step : schemaChangeSequence.getUpgradeSteps()) {
      String stepName = step.getClass().getName();
      UpgradeModifies declared = step.getClass().getAnnotation(UpgradeModifies.class);
      if (declared != null) {
        tables.addAll(Arrays.asList(declared.value()));
      } else if (Boolean.TRUE.equals(resolution.isPortableSqlStatementUsed(stepName))) {
        return Optional.empty();
      }
      Set<String> resolved = resolution.getModifiedTables(stepName);
      if (resolved != null) {
        tables.addAll(resolved);
      }
    }
    return Optional.of(tables);
  }
}
