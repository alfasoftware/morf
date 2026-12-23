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

import java.util.List;

import org.alfasoftware.morf.metadata.Schema;

/**
 * The outstanding deferred indexes of a schema when an upgrade starts, read by {@link DeferredIndexRegistryReader}.
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
public final class OutstandingDeferredIndexes {

  private final Schema sourceSchema;
  private final DeferredIndexSession session;
  private final List<DeferredIndex> presentIndexes;


  /**
   * @param sourceSchema the schema as read from the database, with the outstanding indexes that are not built added.
   * @param session the outstanding indexes, primed from the registry.
   * @param presentIndexes the outstanding indexes that are in the database: built, or invalid, or being built.
   */
  OutstandingDeferredIndexes(Schema sourceSchema, DeferredIndexSession session, List<DeferredIndex> presentIndexes) {
    this.sourceSchema = sourceSchema;
    this.session = session;
    this.presentIndexes = List.copyOf(presentIndexes);
  }


  /**
   * @return the schema the upgrade starts from: as read from the database, with the outstanding indexes that are not
   *     built added, so that the schema matches what earlier upgrades declared.
   */
  public Schema getSourceSchema() {
    return sourceSchema;
  }


  /**
   * @return a session for one walk of the upgrade, independent of the sessions of other walks.
   */
  public DeferredIndexSession newSession() {
    return session.copy();
  }


  /**
   * @return the outstanding indexes that are in the database: built, or invalid, or being built.
   */
  public List<DeferredIndex> getPresentIndexes() {
    return presentIndexes;
  }
}
