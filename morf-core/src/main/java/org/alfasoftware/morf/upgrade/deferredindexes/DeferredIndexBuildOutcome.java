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
 * What one run of a {@link DeferredIndexBuildTask} did.
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
public enum DeferredIndexBuildOutcome {

  /** The index was built and is no longer outstanding. */
  BUILT,

  /** The index was already in the database, for example built by a run that stopped before recording it; it is no longer outstanding. */
  ALREADY_BUILT,

  /** A database session is building the index: another one, or this build's own after its connection was lost; no attempt was counted. */
  BUSY,

  /** The build failed and was counted; the index stays pending and is built again by a later run. */
  FAILED,

  /** The build failed and the index is parked: it is not built again until it is un-parked. */
  PARKED,

  /** The index is no longer pending (built meanwhile, removed by an upgrade, or parked); nothing was done. */
  NOT_PENDING
}
