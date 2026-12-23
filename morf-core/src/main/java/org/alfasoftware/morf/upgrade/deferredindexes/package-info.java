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
 * <p>A failure is recorded as soon as the build fails. The invalid index a failed build leaves behind is then dropped,
 * waiting only a few seconds for each lock so that a long transaction on the table cannot hold up the run; a leftover
 * that cannot be dropped then is kept, and the next build of the index drops it first. Until it is dropped, a unique
 * leftover may still reject rows with duplicate keys on PostgreSQL.</p>
 * <p>Builds take as long as they need, by design: each task switches off, for its own session, the statement and lock
 * timeouts its database user may have (on PostgreSQL, {@code statement_timeout}, {@code lock_timeout} and, from
 * PostgreSQL 17, {@code transaction_timeout}; any user may change them for its own session), and restores them before
 * handing the connection back. As the settings are session
 * settings, a connection pooler in transaction mode (such as PgBouncer) must not sit between the build and the
 * database.</p>
 * <p>{@link org.alfasoftware.morf.upgrade.deferredindexes.DeferredIndexService#getBuildProgress(String, String)} reads,
 * from the database, how far a running build has got, whichever node runs it: on PostgreSQL its phase, blocks, how long
 * it has run and the sessions it is waiting for, such as a long report; on Oracle only that an online build is running.
 * Nothing is stored, so the progress cannot go stale.</p>
 * <p>A build goes on in the database after the node that started it stops. An upgrade with steps to apply therefore
 * first cancels, with its first statements, any build of the outstanding indexes on the tables its steps modify, so
 * that its DDL does not wait for them; those indexes stay outstanding and are built again after the upgrade, the
 * cancelled build counting as a failed attempt. The leftover of a cancelled build is kept for the next build to drop,
 * as the upgrade may be about to change the index. A step that runs portable SQL without declaring the tables it
 * modifies with {@link org.alfasoftware.morf.upgrade.UpgradeModifies} is taken to modify every table. Where a build
 * running as the upgrade is planned cannot be cancelled (on Oracle, or on PostgreSQL by a user without the privileges
 * of the build's role or of {@code pg_signal_backend}), the upgrade stops with a message naming the index, before
 * changing anything.</p>
 *
 * <h2>Adopter responsibilities</h2>
 * <ul>
 *   <li>Run the build tasks of a schema on one node at a time. Morf has no threads, schedulers or cluster locks; an
 *   accidental overlap is harmless (the second build reports
 *   {@link org.alfasoftware.morf.upgrade.deferredindexes.DeferredIndexBuildOutcome#BUSY}), but wastes work.</li>
 *   <li>Run them again, after a restart or periodically, while {@code getBuildTasks()} returns anything: a build that
 *   failed, or found another session building the index, leaves it pending.</li>
 *   <li>Never start build tasks while an upgrade of the same schema can run. An upgrade reads the table once, at its
 *   start: an index built while it runs is still taken to be absent, so a later step that removes the index emits no
 *   DROP and leaves an index the schema does not have. Builds already running when an upgrade starts are dealt with by
 *   the upgrade, as above.</li>
 *   <li>Run the tasks outside any transaction, and do not hold a lock through a long REPEATABLE READ or SERIALIZABLE
 *   transaction while they run: on PostgreSQL a concurrent build waits for every transaction with an older snapshot,
 *   including the caller's.</li>
 *   <li>Use the same database user for every run and for the upgrade: on PostgreSQL the progress of another user's index
 *   build is hidden, so a run under a different user cannot tell that the index is being built, and an upgrade cannot
 *   find it to cancel it.</li>
 *   <li>Allow two connections per running task: the build's own, and one for the registry writes and for dropping the
 *   leftover of a failed build.</li>
 *   <li>A node that stops during a build can leave its database session building on PostgreSQL until the build ends;
 *   meanwhile the task for that index reports BUSY.</li>
 *   <li>On Oracle, online builds need Enterprise Edition. If the connection is lost after the database finished a build,
 *   the index keeps the PARALLEL and NOLOGGING attributes it was built with.</li>
 *   <li>Schema change adaptors that rebuild an index must keep its deferred flag; otherwise the index is built during
 *   the upgrade.</li>
 * </ul>
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */

package org.alfasoftware.morf.upgrade.deferredindexes;
