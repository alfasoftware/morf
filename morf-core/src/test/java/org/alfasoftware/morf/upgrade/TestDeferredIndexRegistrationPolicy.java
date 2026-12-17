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
import static org.alfasoftware.morf.metadata.SchemaUtils.schema;
import static org.alfasoftware.morf.metadata.SchemaUtils.table;
import static org.alfasoftware.morf.upgrade.db.DatabaseUpgradeTableContribution.deferredIndexesTable;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Set;

import org.alfasoftware.morf.jdbc.SqlDialect;
import org.alfasoftware.morf.metadata.Index;
import org.alfasoftware.morf.metadata.Schema;
import org.junit.Test;

/**
 * Tests for {@link DeferredIndexRegistrationPolicy}.
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
public class TestDeferredIndexRegistrationPolicy {

  private final UpgradeConfigAndContext config = new UpgradeConfigAndContext();


  /**
   * With the feature off, a deferred declaration becomes an ordinary index, keeping everything else.
   */
  @Test
  public void testFeatureOffBuildsImmediately() {
    // given
    Index declared = index("Customer_1").unique().deferred().columns("surname", "postcode");

    // when
    Index resolved = new DeferredIndexRegistrationPolicy(config).resolve(declared);

    // then
    assertFalse(resolved.isDeferred());
    assertTrue(resolved.isUnique());
    assertEquals("Customer_1", resolved.getName());
    assertEquals(List.of("surname", "postcode"), resolved.columnNames());
  }


  /**
   * With the feature on, a deferred declaration stays deferred.
   */
  @Test
  public void testFeatureOnKeepsDeferral() {
    // given
    config.setDeferredIndexCreationEnabled(true);
    Index declared = index("Customer_1").deferred().columns("surname");

    // when
    Index resolved = new DeferredIndexRegistrationPolicy(config).resolve(declared);

    // then
    assertSame(declared, resolved);
  }


  /**
   * With the feature on, an ordinary declaration stays ordinary.
   */
  @Test
  public void testFeatureOnKeepsImmediate() {
    // given
    config.setDeferredIndexCreationEnabled(true);
    Index declared = index("Customer_1").columns("surname");

    // when
    Index resolved = new DeferredIndexRegistrationPolicy(config).resolve(declared);

    // then
    assertSame(declared, resolved);
  }


  /**
   * The force-immediate list overrides a deferred declaration, whatever the case of the name.
   */
  @Test
  public void testForceImmediate() {
    // given
    config.setDeferredIndexCreationEnabled(true);
    config.setForceImmediateIndexes(Set.of("CUSTOMER_1"));
    Index declared = index("Customer_1").deferred().columns("surname");

    // when
    Index resolved = new DeferredIndexRegistrationPolicy(config).resolve(declared);

    // then
    assertFalse(resolved.isDeferred());
  }


  /**
   * The force-deferred list defers an ordinary declaration.
   */
  @Test
  public void testForceDeferred() {
    // given
    config.setDeferredIndexCreationEnabled(true);
    config.setForceDeferredIndexes(Set.of("customer_1"));
    Index declared = index("Customer_1").unique().columns("surname");

    // when
    Index resolved = new DeferredIndexRegistrationPolicy(config).resolve(declared);

    // then
    assertTrue(resolved.isDeferred());
    assertTrue(resolved.isUnique());
    assertEquals(List.of("surname"), resolved.columnNames());
  }


  /**
   * With the feature off, the force-deferred list does nothing.
   */
  @Test
  public void testForceDeferredIgnoredWhenFeatureOff() {
    // given
    config.setForceDeferredIndexes(Set.of("Customer_1"));
    Index declared = index("Customer_1").columns("surname");

    // when
    Index resolved = new DeferredIndexRegistrationPolicy(config).resolve(declared);

    // then
    assertSame(declared, resolved);
  }


  /**
   * A deferred index is recorded as outstanding when the dialect supports it and the registry table exists.
   */
  @Test
  public void testCanDefer() {
    // given
    Index resolved = index("Customer_1").deferred().columns("surname");
    Schema schema = schema(deferredIndexesTable(), table("Customer"));

    // when
    boolean canDefer = new DeferredIndexRegistrationPolicy(config).canDefer(resolved, dialect(true), schema);

    // then
    assertTrue(canDefer);
  }


  /**
   * On a dialect without support the index is built immediately.
   */
  @Test
  public void testCannotDeferWithoutDialectSupport() {
    // given
    Index resolved = index("Customer_1").deferred().columns("surname");
    Schema schema = schema(deferredIndexesTable(), table("Customer"));

    // when
    boolean canDefer = new DeferredIndexRegistrationPolicy(config).canDefer(resolved, dialect(false), schema);

    // then
    assertFalse(canDefer);
  }


  /**
   * Before the registry table exists (a step ordered before the one that creates it) the index is built immediately.
   */
  @Test
  public void testCannotDeferWithoutRegistryTable() {
    // given
    Index resolved = index("Customer_1").deferred().columns("surname");
    Schema schema = schema(table("Customer"));

    // when
    boolean canDefer = new DeferredIndexRegistrationPolicy(config).canDefer(resolved, dialect(true), schema);

    // then
    assertFalse(canDefer);
  }


  /**
   * An ordinary index is never recorded as outstanding.
   */
  @Test
  public void testCannotDeferOrdinaryIndex() {
    // given
    Index resolved = index("Customer_1").columns("surname");
    Schema schema = schema(deferredIndexesTable(), table("Customer"));

    // when
    boolean canDefer = new DeferredIndexRegistrationPolicy(config).canDefer(resolved, dialect(true), schema);

    // then
    assertFalse(canDefer);
  }


  /**
   * @return a dialect that does or does not support deferred index creation.
   */
  private SqlDialect dialect(boolean supportsDeferredIndexCreation) {
    SqlDialect dialect = mock(SqlDialect.class);
    when(dialect.supportsDeferredIndexCreation()).thenReturn(supportsDeferredIndexCreation);
    return dialect;
  }
}
