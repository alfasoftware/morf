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

package org.alfasoftware.morf.jdbc;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.time.Duration;
import java.util.List;

import org.alfasoftware.morf.jdbc.IndexBuildProgress.BlockingSession;
import org.junit.Test;

/**
 * Tests for {@link IndexBuildProgress}.
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
public class TestIndexBuildProgress {

  /**
   * A working build reads as its phase, how long it has run, its session and blocks.
   */
  @Test
  public void testWorkingBuild() {
    // given
    IndexBuildProgress progress = new IndexBuildProgress("building index: scanning table", "1234", Duration.ofSeconds(150), 500, 2000, List.of(), true);

    // when
    String text = progress.toString();

    // then
    assertEquals("building index: scanning table, for 2 min in session 1234, blocks 500 of 2000", text);
    assertFalse(progress.isWaiting());
  }


  /**
   * A waiting build names the sessions it waits for, with what is known of them.
   */
  @Test
  public void testWaitingBuild() {
    // given
    IndexBuildProgress progress = new IndexBuildProgress("waiting for old snapshots", "1234", Duration.ofMinutes(40), 0, 0,
      List.of(new BlockingSession("5678", "idle in transaction", Duration.ofMinutes(123), "psql"), new BlockingSession("91", null, null, "")), true);

    // when
    String text = progress.toString();

    // then
    assertEquals("waiting for old snapshots, for 40 min in session 1234; waiting for session 5678 (idle in transaction, transaction open"
        + " for 2 h 3 min, application psql), session 91", text);
    assertTrue(progress.isWaiting());
  }


  /**
   * A build blocked by another session is waiting whatever its phase.
   */
  @Test
  public void testBlockedBuildIsWaiting() {
    // given
    IndexBuildProgress progress = new IndexBuildProgress("building index", "1234", Duration.ofSeconds(5), 0, 0,
      List.of(new BlockingSession("5678", "active", Duration.ofSeconds(30), null)), true);

    // when
    boolean waiting = progress.isWaiting();

    // then
    assertTrue(waiting);
    assertEquals("building index, for 5 s in session 1234; waiting for session 5678 (active, transaction open for 30 s)", progress.toString());
  }


  /**
   * A build in a session known without a duration still names the session.
   */
  @Test
  public void testSessionWithoutDuration() {
    // given
    IndexBuildProgress progress = new IndexBuildProgress("building index", "1234", null, 0, 0, List.of(), false);

    // when
    String text = progress.toString();

    // then
    assertEquals("building index, in session 1234", text);
  }
}
