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

  /**
   * The feature is off until an adopter switches it on.
   */
  @Test
  public void testDeferredIndexCreationDisabledByDefault() {
    // given
    UpgradeConfigAndContext config = new UpgradeConfigAndContext();

    // when
    boolean enabled = config.isDeferredIndexCreationEnabled();

    // then
    assertFalse(enabled);
  }


  /**
   * The feature can be switched on.
   */
  @Test
  public void testDeferredIndexCreationCanBeEnabled() {
    // given
    UpgradeConfigAndContext config = new UpgradeConfigAndContext();

    // when
    config.setDeferredIndexCreationEnabled(true);

    // then
    assertTrue(config.isDeferredIndexCreationEnabled());
  }


  /**
   * No index is forced either way by default.
   */
  @Test
  public void testForceListsEmptyByDefault() {
    // given
    UpgradeConfigAndContext config = new UpgradeConfigAndContext();

    // when
    boolean forcedImmediate = config.isForceImmediateIndex("Idx_1");
    boolean forcedDeferred = config.isForceDeferredIndex("Idx_1");

    // then
    assertFalse(forcedImmediate);
    assertFalse(forcedDeferred);
    assertTrue(config.getForceImmediateIndexes().isEmpty());
    assertTrue(config.getForceDeferredIndexes().isEmpty());
  }


  /**
   * Index names in the force-immediate list match whatever their case.
   */
  @Test
  public void testForceImmediateIsCaseInsensitive() {
    // given
    UpgradeConfigAndContext config = new UpgradeConfigAndContext();

    // when
    config.setForceImmediateIndexes(Set.of("Customer_Search_1"));

    // then
    assertTrue(config.isForceImmediateIndex("CUSTOMER_SEARCH_1"));
    assertTrue(config.isForceImmediateIndex("customer_search_1"));
    assertFalse(config.isForceImmediateIndex("Customer_Search_2"));
    assertFalse(config.isForceDeferredIndex("Customer_Search_1"));
  }


  /**
   * Index names in the force-deferred list match whatever their case.
   */
  @Test
  public void testForceDeferredIsCaseInsensitive() {
    // given
    UpgradeConfigAndContext config = new UpgradeConfigAndContext();

    // when
    config.setForceDeferredIndexes(Set.of("Customer_Search_1"));

    // then
    assertTrue(config.isForceDeferredIndex("CUSTOMER_SEARCH_1"));
    assertFalse(config.isForceDeferredIndex("Customer_Search_2"));
    assertFalse(config.isForceImmediateIndex("Customer_Search_1"));
  }


  /**
   * A force-deferred list that overlaps the force-immediate list is rejected when it is set, and leaves the settings unchanged.
   */
  @Test
  public void testForceDeferredOverlappingForceImmediateRejected() {
    // given
    UpgradeConfigAndContext config = new UpgradeConfigAndContext();
    config.setForceImmediateIndexes(Set.of("Idx_1", "Idx_2"));

    // when
    IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> config.setForceDeferredIndexes(Set.of("IDX_2", "Idx_3")));

    // then
    assertTrue(e.getMessage(), e.getMessage().contains("idx_2"));
    assertTrue(config.getForceDeferredIndexes().isEmpty());
  }


  /**
   * A force-immediate list that overlaps the force-deferred list is rejected when it is set, and leaves the settings unchanged.
   */
  @Test
  public void testForceImmediateOverlappingForceDeferredRejected() {
    // given
    UpgradeConfigAndContext config = new UpgradeConfigAndContext();
    config.setForceDeferredIndexes(Set.of("Idx_1"));

    // when
    assertThrows(IllegalArgumentException.class, () -> config.setForceImmediateIndexes(Set.of("idx_1")));

    // then
    assertTrue(config.getForceImmediateIndexes().isEmpty());
  }


  /**
   * The force-immediate list cannot be null.
   */
  @Test
  public void testForceImmediateListRejectsNull() {
    // given
    UpgradeConfigAndContext config = new UpgradeConfigAndContext();

    // when / then
    assertThrows(NullPointerException.class, () -> config.setForceImmediateIndexes(null));
  }


  /**
   * The force-deferred list cannot be null.
   */
  @Test
  public void testForceDeferredListRejectsNull() {
    // given
    UpgradeConfigAndContext config = new UpgradeConfigAndContext();

    // when / then
    assertThrows(NullPointerException.class, () -> config.setForceDeferredIndexes(null));
  }


  /**
   * A failing index build is attempted three times by default before it is parked.
   */
  @Test
  public void testDeferredIndexMaxAttemptsDefaultsToThree() {
    // given
    UpgradeConfigAndContext config = new UpgradeConfigAndContext();

    // when
    int maxAttempts = config.getDeferredIndexMaxAttempts();

    // then
    assertEquals(3, maxAttempts);
  }


  /**
   * The number of attempts can be changed.
   */
  @Test
  public void testDeferredIndexMaxAttemptsCanBeSet() {
    // given
    UpgradeConfigAndContext config = new UpgradeConfigAndContext();

    // when
    config.setDeferredIndexMaxAttempts(1);

    // then
    assertEquals(1, config.getDeferredIndexMaxAttempts());
  }


  /**
   * The number of attempts must be at least one; an invalid value is rejected when it is set.
   */
  @Test
  public void testDeferredIndexMaxAttemptsBelowOneRejected() {
    // given
    UpgradeConfigAndContext config = new UpgradeConfigAndContext();

    // when
    assertThrows(IllegalArgumentException.class, () -> config.setDeferredIndexMaxAttempts(0));

    // then
    assertEquals(3, config.getDeferredIndexMaxAttempts());
  }
}
