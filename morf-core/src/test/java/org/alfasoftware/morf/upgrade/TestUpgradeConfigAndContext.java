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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.Set;

import org.junit.Test;

/**
 * Tests the deferred index settings of {@link UpgradeConfigAndContext}.
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
public class TestUpgradeConfigAndContext {

  private final UpgradeConfigAndContext config = new UpgradeConfigAndContext();


  /**
   * The feature is off until an adopter switches it on.
   */
  @Test
  public void testDeferredIndexCreationDisabledByDefault() {
    assertFalse(config.isDeferredIndexCreationEnabled());

    config.setDeferredIndexCreationEnabled(true);

    assertTrue(config.isDeferredIndexCreationEnabled());
  }


  /**
   * No index is forced either way by default.
   */
  @Test
  public void testForceListsEmptyByDefault() {
    assertTrue(config.getForceImmediateIndexes().isEmpty());
    assertTrue(config.getForceDeferredIndexes().isEmpty());
    assertFalse(config.isForceImmediateIndex("Idx_1"));
    assertFalse(config.isForceDeferredIndex("Idx_1"));
  }


  /**
   * Index names in the force-immediate list match whatever their case.
   */
  @Test
  public void testForceImmediateIsCaseInsensitive() {
    config.setForceImmediateIndexes(Set.of("Agreement_Search_1"));

    assertTrue(config.isForceImmediateIndex("AGREEMENT_SEARCH_1"));
    assertTrue(config.isForceImmediateIndex("agreement_search_1"));
    assertFalse(config.isForceImmediateIndex("Agreement_Search_2"));
    assertFalse(config.isForceDeferredIndex("Agreement_Search_1"));
  }


  /**
   * Index names in the force-deferred list match whatever their case.
   */
  @Test
  public void testForceDeferredIsCaseInsensitive() {
    config.setForceDeferredIndexes(Set.of("Agreement_Search_1"));

    assertTrue(config.isForceDeferredIndex("AGREEMENT_SEARCH_1"));
    assertFalse(config.isForceDeferredIndex("Agreement_Search_2"));
    assertFalse(config.isForceImmediateIndex("Agreement_Search_1"));
  }


  /**
   * An index cannot be forced both ways, whichever list is set first, and a rejected list leaves the settings unchanged.
   */
  @Test
  public void testForceListsMayNotOverlap() {
    config.setForceImmediateIndexes(Set.of("Idx_1", "Idx_2"));
    assertThrows(IllegalArgumentException.class, () -> config.setForceDeferredIndexes(Set.of("IDX_2", "Idx_3")));
    assertTrue(config.getForceDeferredIndexes().isEmpty());

    UpgradeConfigAndContext other = new UpgradeConfigAndContext();
    other.setForceDeferredIndexes(Set.of("Idx_1"));
    assertThrows(IllegalArgumentException.class, () -> other.setForceImmediateIndexes(Set.of("idx_1")));
    assertTrue(other.getForceImmediateIndexes().isEmpty());
  }


  /**
   * The force lists cannot be null.
   */
  @Test
  public void testForceListsRejectNull() {
    assertThrows(NullPointerException.class, () -> config.setForceImmediateIndexes(null));
    assertThrows(NullPointerException.class, () -> config.setForceDeferredIndexes(null));
  }


  /**
   * A failing index build is attempted three times by default before it is parked; the limit must be at least one.
   */
  @Test
  public void testDeferredIndexMaxAttempts() {
    assertEquals(3, config.getDeferredIndexMaxAttempts());

    config.setDeferredIndexMaxAttempts(1);
    assertEquals(1, config.getDeferredIndexMaxAttempts());

    assertThrows(IllegalArgumentException.class, () -> config.setDeferredIndexMaxAttempts(0));
    assertEquals(1, config.getDeferredIndexMaxAttempts());
  }
}
