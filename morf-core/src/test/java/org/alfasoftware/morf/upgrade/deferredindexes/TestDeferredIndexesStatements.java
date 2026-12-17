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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

import org.junit.Test;

import com.google.common.base.Strings;

/**
 * Tests the error message handling of {@link DeferredIndexesStatements}; the statements themselves
 * are run against a database in the integration tests.
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
public class TestDeferredIndexesStatements {

  private final DeferredIndexesStatements statements = new DeferredIndexesStatements();


  /**
   * A message that fits the column is kept as it is.
   */
  @Test
  public void testShortMessageKept() {
    // given
    String message = "lock timeout";

    // when
    String stored = statements.truncateError(message);

    // then
    assertEquals(message, stored);
  }


  /**
   * A message longer than the column is cut to its width.
   */
  @Test
  public void testLongMessageCut() {
    // given
    String message = Strings.repeat("x", 2500);

    // when
    String stored = statements.truncateError(message);

    // then
    assertEquals(DeferredIndexesStatements.LAST_ERROR_WIDTH, stored.length());
  }


  /**
   * The cut never splits a character that takes two UTF-16 units.
   */
  @Test
  public void testCutDoesNotSplitSurrogatePair() {
    // given
    String message = Strings.repeat("x", DeferredIndexesStatements.LAST_ERROR_WIDTH - 1) + "\uD83D\uDE00" + "tail";

    // when
    String stored = statements.truncateError(message);

    // then
    assertEquals(Strings.repeat("x", DeferredIndexesStatements.LAST_ERROR_WIDTH - 1), stored);
  }


  /**
   * A missing message stays missing.
   */
  @Test
  public void testNullMessage() {
    // given
    String message = null;

    // when
    String stored = statements.truncateError(message);

    // then
    assertNull(stored);
  }
}
