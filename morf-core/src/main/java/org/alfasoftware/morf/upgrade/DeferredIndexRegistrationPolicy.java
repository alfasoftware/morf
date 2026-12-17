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

package org.alfasoftware.morf.upgrade;

import static org.alfasoftware.morf.metadata.SchemaUtils.index;

import org.alfasoftware.morf.jdbc.SqlDialect;
import org.alfasoftware.morf.metadata.Index;
import org.alfasoftware.morf.metadata.Schema;
import org.alfasoftware.morf.metadata.SchemaUtils.IndexBuilder;
import org.alfasoftware.morf.upgrade.db.DatabaseUpgradeTableContribution;

/**
 * Decides whether an index an upgrade step adds is deferred. The configuration is applied when the step
 * declares the index ({@link #resolve(Index)}); the dialect and the schema being upgraded are checked when the
 * change is turned into SQL ({@link #canDefer(Index, SqlDialect, Schema)}).
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
final class DeferredIndexRegistrationPolicy {

  private final UpgradeConfigAndContext config;


  /**
   * @param config the configuration of the upgrade.
   */
  DeferredIndexRegistrationPolicy(UpgradeConfigAndContext config) {
    this.config = config;
  }


  /**
   * Applies the feature switch and the force lists to an index declared by addIndex or as the to-index of changeIndex.
   *
   * @param declared the index as the step declared it.
   * @return the declared index if its deferred flag stands, otherwise a copy with the flag set or cleared.
   */
  Index resolve(Index declared) {
    boolean deferred = config.isDeferredIndexCreationEnabled()
        && !config.isForceImmediateIndex(declared.getName())
        && (declared.isDeferred() || config.isForceDeferredIndex(declared.getName()));
    if (deferred == declared.isDeferred()) {
      return declared;
    }
    IndexBuilder index = index(declared.getName()).columns(declared.columnNames());
    if (declared.isUnique()) {
      index = index.unique();
    }
    return deferred ? index.deferred() : index;
  }


  /**
   * @param resolved an index after {@link #resolve(Index)}.
   * @param sqlDialect the dialect of the database being upgraded.
   * @param currentSchema the schema at this point of the upgrade.
   * @return true if the index is recorded as outstanding instead of being built: it is deferred, the dialect supports
   *     deferred creation and the DeferredIndexes table exists at this point of the upgrade.
   */
  static boolean canDefer(Index resolved, SqlDialect sqlDialect, Schema currentSchema) {
    return sqlDialect.supportsDeferredIndexCreation()
        && currentSchema.tableExists(DatabaseUpgradeTableContribution.DEFERRED_INDEXES_NAME)
        && resolved.isDeferred();
  }
}
