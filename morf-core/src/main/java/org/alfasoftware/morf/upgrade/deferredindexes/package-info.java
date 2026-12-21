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

/**
 * Deferred index creation: indexes an upgrade step declares but does not build, so that building them on large tables
 * does not lengthen the upgrade.
 *
 * <h2>Declaring a deferred index</h2>
 * <p>An upgrade step marks an index with {@link org.alfasoftware.morf.metadata.SchemaUtils.IndexBuilder#deferred()} in
 * {@code addIndex} or as the to-index of {@code changeIndex}:</p>
 * <pre>
 * schema.addIndex("Customer", index("Customer_Search_1").deferred().columns("surname", "postcode"));
 * </pre>
 * <p>Only indexes the application can do without for a while should be deferred: queries that would use the index are
 * slower until it is built, and a deferred unique index does not reject duplicates until then. Indexes declared with
 * {@code addTable} are built with the table. {@code addTableFrom} cannot declare indexes, so a populated copy gets its
 * deferred index from a following {@code addIndex}.</p>
 *
 * <h2>What an upgrade does</h2>
 * <p>When the adopter enables the feature with
 * {@link org.alfasoftware.morf.upgrade.UpgradeConfigAndContext#setDeferredIndexCreationEnabled(boolean)}, the dialect
 * supports it and the {@code DeferredIndexes} table exists, the upgrade records a deferred index as a PENDING row in
 * that table instead of building it. The table is created by the infrastructure upgrade step
 * {@code CreateDeferredIndexes}; steps sequenced after it in the same upgrade already defer. Per-environment force lists
 * ({@link org.alfasoftware.morf.upgrade.UpgradeConfigAndContext#setForceImmediateIndexes(java.util.Set)} and
 * {@link org.alfasoftware.morf.upgrade.UpgradeConfigAndContext#setForceDeferredIndexes(java.util.Set)}) override the
 * declaration by index name. Otherwise, and on dialects without support, the index is built during the upgrade as
 * usual.</p>
 * <p>Every upgrade reads the table, whether or not the feature is enabled, and treats the outstanding indexes as part
 * of the source schema, so schema validation passes while they wait. Later changes to an outstanding index, its columns
 * or its table update or delete its row; no generated statement refers to an index that is not built.</p>
 *
 * <h2>Building the indexes</h2>
 * <p>After the upgrade, typically once the application has started, the adopter creates a
 * {@link org.alfasoftware.morf.upgrade.deferredindexes.DeferredIndexService} for the schema with
 * {@link org.alfasoftware.morf.upgrade.deferredindexes.DeferredIndexService.Factory} and runs its build tasks one after
 * another:</p>
 * <pre>
 * DeferredIndexService service = new DeferredIndexService.Factory().create(connectionResources, upgradeConfigAndContext);
 * for (DeferredIndexBuildTask task : service.getBuildTasks()) {
 *   DeferredIndexBuildOutcome outcome = task.run();
 * }
 * </pre>
 * <p>If the tables belong to a separate upgrade user, as with the data source given to an upgrade, pass that user's
 * data source to {@code create(ConnectionResources, DataSource, UpgradeConfigAndContext)}: only the owner of a table
 * may build indexes on it on some databases.</p>
 * <p>Each task builds one index with the dialect's non-blocking DDL ({@code CREATE INDEX CONCURRENTLY} on PostgreSQL,
 * an online build on Oracle) and deletes its row once the index is valid. A task can be run again at any time: it
 * re-reads its row and the database, so an index that is already built only has its row deleted, and the leftover of
 * an interrupted build is dropped and built again. Failures are recorded on the row; an index whose build cannot
 * succeed without help (for example duplicate keys for a unique index), or that failed
 * {@link org.alfasoftware.morf.upgrade.UpgradeConfigAndContext#getDeferredIndexMaxAttempts()} times, is parked and
 * skipped until an operator fixes the cause and calls
 * {@link org.alfasoftware.morf.upgrade.deferredindexes.DeferredIndexService#unpark(String, String)}.
 * {@link org.alfasoftware.morf.upgrade.deferredindexes.DeferredIndexService#getOutstanding()} lists what is left.</p>
 *
 * <h2>Adopter responsibilities</h2>
 * <ul>
 *   <li>Run the build tasks of a schema on one node at a time. Morf has no threads, schedulers or cluster locks; an
 *   accidental overlap is harmless (the second build reports
 *   {@link org.alfasoftware.morf.upgrade.deferredindexes.DeferredIndexBuildOutcome#BUSY}), but wastes work.</li>
 *   <li>Run them again, after a restart or periodically, while {@code getBuildTasks()} returns anything: a build that
 *   failed, or found another session building the index, leaves it pending.</li>
 *   <li>Never run build tasks while an upgrade of the same schema can run. An upgrade reads the table once, at its
 *   start: an index built while it runs is still taken to be absent, so a later step that removes the index emits no
 *   DROP and leaves an index the schema does not have. On PostgreSQL the upgrade's DDL on the table also waits for the
 *   running build.</li>
 *   <li>Run the tasks outside any transaction, and do not hold a lock through a long REPEATABLE READ or SERIALIZABLE
 *   transaction while they run: on PostgreSQL a concurrent build waits for every transaction with an older snapshot,
 *   including the caller's. A statement timeout set for the database user makes large builds fail.</li>
 *   <li>Use the same database user for every run: on PostgreSQL the progress of another user's index build is hidden, so
 *   a run under a different user cannot tell that the index is being built.</li>
 *   <li>Allow two connections per running task: the build's own, and one for the registry writes and for dropping the
 *   leftover of a failed build.</li>
 *   <li>A node that stops during a build can leave its database session building on PostgreSQL until the database
 *   notices the lost client; meanwhile the task for that index reports BUSY, and an upgrade's DDL on the table waits
 *   for the session.</li>
 *   <li>On Oracle, online builds need Enterprise Edition. If the connection is lost after the database finished a build,
 *   the index keeps the PARALLEL and NOLOGGING attributes it was built with.</li>
 *   <li>Schema change adaptors that rebuild an index must keep its deferred flag; otherwise the index is built during
 *   the upgrade.</li>
 * </ul>
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */

package org.alfasoftware.morf.upgrade.deferredindexes;
