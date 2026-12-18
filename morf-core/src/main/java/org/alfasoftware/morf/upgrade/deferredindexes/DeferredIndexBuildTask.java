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

/**
 * Builds one outstanding deferred index. A task is safe to run at any time and more than once: it re-reads the
 * registry and the database before doing anything, so a task for an index built or removed in the meantime does
 * nothing, and a task for an index another session is building reports {@link DeferredIndexBuildOutcome#BUSY}.
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
public interface DeferredIndexBuildTask {

  /**
   * @return the table of the index.
   */
  String getTableName();


  /**
   * @return the index.
   */
  String getIndexName();


  /**
   * Builds the index, on a connection of its own. Expected SQL failures of the build are recorded in the registry;
   * unexpected errors, for example when the registry or the catalogue cannot be read, are thrown.
   *
   * @return what the run did.
   */
  DeferredIndexBuildOutcome run();
}
