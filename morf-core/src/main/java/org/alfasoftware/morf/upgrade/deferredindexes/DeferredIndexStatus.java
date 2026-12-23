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
 * State of an outstanding deferred index. A built index has no state: its row is deleted.
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
public enum DeferredIndexStatus {

  /** Waiting to be built; build tasks are offered for these. */
  PENDING,

  /** Failed too often, or with an error that retrying cannot fix; waits until it is un-parked. */
  PARKED
}
