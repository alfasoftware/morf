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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.List;
import java.util.Optional;

import org.alfasoftware.morf.metadata.Index;
import org.junit.Test;

/**
 * Tests for {@link DeferredIndex}.
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
public class TestDeferredIndex {

  /**
   * An outstanding unique index becomes a deferred unique index with its columns in order.
   */
  @Test
  public void testToIndexUnique() {
    // given
    DeferredIndex row = new DeferredIndex(1L, "Customer", "Customer_1", true, List.of("surname", "postcode"), DeferredIndexStatus.PENDING, 0, 10L, null, null);

    // when
    Index index = row.toIndex();

    // then
    assertEquals("Customer_1", index.getName());
    assertTrue(index.isUnique());
    assertTrue(index.isDeferred());
    assertEquals(List.of("surname", "postcode"), index.columnNames());
  }


  /**
   * An outstanding non-unique index stays non-unique.
   */
  @Test
  public void testToIndexNonUnique() {
    // given
    DeferredIndex row = new DeferredIndex(1L, "Customer", "Customer_1", false, List.of("surname"), DeferredIndexStatus.PARKED, 3, 10L, 20L, "failed");

    // when
    Index index = row.toIndex();

    // then
    assertFalse(index.isUnique());
    assertTrue(index.isDeferred());
  }


  /**
   * Missing attempt details are reported as empty.
   */
  @Test
  public void testNoAttemptYet() {
    // given
    DeferredIndex row = new DeferredIndex(1L, "Customer", "Customer_1", false, List.of("surname"), DeferredIndexStatus.PENDING, 0, 10L, null, null);

    // when
    Optional<Long> lastAttemptTime = row.getLastAttemptTime();
    Optional<String> lastError = row.getLastError();

    // then
    assertEquals(Optional.empty(), lastAttemptTime);
    assertEquals(Optional.empty(), lastError);
  }


  /**
   * toString names the index, its table and its state, for logs.
   */
  @Test
  public void testToString() {
    // given
    DeferredIndex row = new DeferredIndex(1L, "Customer", "Customer_1", true, List.of("surname", "postcode"), DeferredIndexStatus.PARKED, 3, 10L, 20L, "failed");

    // when
    String text = row.toString();

    // then
    assertEquals("DeferredIndex-Customer.Customer_1-unique-surname,postcode-PARKED-attempts=3", text);
  }
}
