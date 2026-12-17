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

import static org.alfasoftware.morf.metadata.SchemaUtils.index;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.List;

import org.alfasoftware.morf.sql.Statement;
import org.junit.Test;

/**
 * Tests for {@link DeferredIndexSession}.
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
public class TestDeferredIndexSession {

  private static final long NOW = 1_700_000_000_000L;

  /** Statements identical to the ones the session makes, to build the expected DML. */
  private final DeferredIndexesStatements expected = new DeferredIndexesStatements(() -> NOW, () -> 7L);

  private final DeferredIndexSession session = new DeferredIndexSession(new DeferredIndexesStatements(() -> NOW, () -> 7L));


  /**
   * Registering a deferred index records it as outstanding and absent, and inserts its row.
   */
  @Test
  public void testRegister() {
    // given
    String table = "Customer";

    // when
    List<Statement> dml = session.register(table, index("Customer_1").deferred().columns("surname"));

    // then
    assertEquals(List.of(expected.register(table, index("Customer_1").deferred().columns("surname"))), dml);
    assertTrue(session.isOutstanding("Customer", "Customer_1"));
    assertTrue(session.isOutstandingAndAbsent("Customer", "Customer_1"));
    assertTrue(session.hasOutstandingAbsentIndexes("Customer"));
  }


  /**
   * An outstanding index read from the registry that is not in the database is absent.
   */
  @Test
  public void testPrimeAbsent() {
    // given
    DeferredIndex row = row("Customer", "Customer_1", "surname");

    // when
    session.prime(row, false);

    // then
    assertTrue(session.isOutstanding("Customer", "Customer_1"));
    assertTrue(session.isOutstandingAndAbsent("Customer", "Customer_1"));
  }


  /**
   * An outstanding index that is already in the database (built but not yet cleared) is outstanding but not absent.
   */
  @Test
  public void testPrimePresent() {
    // given
    DeferredIndex row = row("Customer", "Customer_1", "surname");

    // when
    session.prime(row, true);

    // then
    assertTrue(session.isOutstanding("Customer", "Customer_1"));
    assertFalse(session.isOutstandingAndAbsent("Customer", "Customer_1"));
    assertFalse(session.hasOutstandingAbsentIndexes("Customer"));
  }


  /**
   * Table and index names match whatever their case.
   */
  @Test
  public void testLookupIsCaseInsensitive() {
    // given
    session.prime(row("Customer", "Customer_1", "surname"), false);

    // when
    boolean absent = session.isOutstandingAndAbsent("CUSTOMER", "customer_1");

    // then
    assertTrue(absent);
  }


  /**
   * An index that is not outstanding is neither outstanding nor absent.
   */
  @Test
  public void testUnknownIndex() {
    // given
    session.prime(row("Customer", "Customer_1", "surname"), false);

    // when
    boolean outstanding = session.isOutstanding("Customer", "Customer_2");

    // then
    assertFalse(outstanding);
    assertFalse(session.isOutstandingAndAbsent("Customer", "Customer_2"));
    assertFalse(session.hasOutstandingAbsentIndexes("Product"));
  }


  /**
   * Removing an outstanding index deletes its row, using the names as stored.
   */
  @Test
  public void testUnregister() {
    // given
    session.prime(row("Customer", "Customer_1", "surname"), false);

    // when
    List<Statement> dml = session.unregister("CUSTOMER", "CUSTOMER_1");

    // then
    assertEquals(List.of(expected.deleteIndex("Customer", "Customer_1")), dml);
    assertFalse(session.isOutstanding("Customer", "Customer_1"));
  }


  /**
   * Removing an index that is not outstanding needs no registry change.
   */
  @Test
  public void testUnregisterUnknownIndex() {
    // given
    session.prime(row("Customer", "Customer_1", "surname"), false);

    // when
    List<Statement> dml = session.unregister("Customer", "Customer_2");

    // then
    assertEquals(List.of(), dml);
    assertTrue(session.isOutstanding("Customer", "Customer_1"));
  }


  /**
   * Removing a table deletes the rows of all its outstanding indexes in one statement.
   */
  @Test
  public void testUnregisterTable() {
    // given
    session.prime(row("Customer", "Customer_1", "surname"), false);
    session.prime(row("Customer", "Customer_2", "postcode"), true);
    session.prime(row("Product", "Product_1", "code"), false);

    // when
    List<Statement> dml = session.unregisterTable("customer");

    // then
    assertEquals(List.of(expected.deleteTable("Customer")), dml);
    assertFalse(session.isOutstanding("Customer", "Customer_1"));
    assertFalse(session.isOutstanding("Customer", "Customer_2"));
    assertTrue(session.isOutstanding("Product", "Product_1"));
  }


  /**
   * Removing a table without outstanding indexes needs no registry change.
   */
  @Test
  public void testUnregisterTableWithoutOutstandingIndexes() {
    // given
    session.prime(row("Customer", "Customer_1", "surname"), false);

    // when
    List<Statement> dml = session.unregisterTable("Product");

    // then
    assertEquals(List.of(), dml);
  }


  /**
   * Removing a column deletes the rows of the outstanding indexes that use it, and only those. The database drops those
   * indexes with the column, so from then on they count as absent: a later removeIndex must not drop them.
   */
  @Test
  public void testRemoveColumn() {
    // given
    session.prime(row("Customer", "Customer_1", "surname", "postcode"), true);
    session.prime(row("Customer", "Customer_2", "postcode"), false);
    session.prime(row("Customer", "Customer_3", "email"), true);

    // when
    List<Statement> dml = session.removeColumn("Customer", "POSTCODE");

    // then
    assertEquals(List.of(expected.deleteIndex("Customer", "Customer_1"), expected.deleteIndex("Customer", "Customer_2")), dml);
    assertTrue(session.isOutstandingAndAbsent("Customer", "Customer_1"));
    assertTrue(session.isOutstandingAndAbsent("Customer", "Customer_2"));
    assertFalse(session.isOutstandingAndAbsent("Customer", "Customer_3"));
  }


  /**
   * A new session has no outstanding indexes; priming or registering one makes it non-empty.
   */
  @Test
  public void testIsEmpty() {
    // given
    boolean emptyAtStart = session.isEmpty();

    // when
    session.register("Customer", index("Customer_1").deferred().columns("surname"));

    // then
    assertTrue(emptyAtStart);
    assertFalse(session.isEmpty());
  }


  /**
   * Renaming a table moves its outstanding indexes, keeping whether each is physically present.
   */
  @Test
  public void testRenameTable() {
    // given
    session.prime(row("Customer", "Customer_1", "surname"), false);
    session.prime(row("Customer", "Customer_2", "postcode"), true);

    // when
    List<Statement> dml = session.renameTable("CUSTOMER", "Client");

    // then
    assertEquals(List.of(expected.renameTable("Customer", "Client")), dml);
    assertFalse(session.isOutstanding("Customer", "Customer_1"));
    assertTrue(session.isOutstandingAndAbsent("Client", "Customer_1"));
    assertTrue(session.isOutstanding("Client", "Customer_2"));
    assertFalse(session.isOutstandingAndAbsent("Client", "Customer_2"));
  }


  /**
   * Renaming a table without outstanding indexes needs no registry change.
   */
  @Test
  public void testRenameTableWithoutOutstandingIndexes() {
    // given
    session.prime(row("Customer", "Customer_1", "surname"), false);

    // when
    List<Statement> dml = session.renameTable("Product", "Item");

    // then
    assertEquals(List.of(), dml);
  }


  /**
   * Renaming an outstanding index updates its row, keeping whether it is physically present.
   */
  @Test
  public void testRenameIndex() {
    // given
    session.prime(row("Customer", "Customer_1", "surname"), true);

    // when
    List<Statement> dml = session.renameIndex("Customer", "customer_1", "Customer_9");

    // then
    assertEquals(List.of(expected.renameIndex("Customer", "Customer_1", "Customer_9")), dml);
    assertFalse(session.isOutstanding("Customer", "Customer_1"));
    assertTrue(session.isOutstanding("Customer", "Customer_9"));
    assertFalse(session.isOutstandingAndAbsent("Customer", "Customer_9"));
  }


  /**
   * Renaming an index that is not outstanding needs no registry change.
   */
  @Test
  public void testRenameUnknownIndex() {
    // given
    session.prime(row("Customer", "Customer_1", "surname"), false);

    // when
    List<Statement> dml = session.renameIndex("Customer", "Customer_2", "Customer_9");

    // then
    assertEquals(List.of(), dml);
  }


  /**
   * Renaming a column updates the columns of the outstanding indexes that use it, and only those.
   */
  @Test
  public void testRenameColumn() {
    // given
    session.prime(row("Customer", "Customer_1", "surname", "postcode"), false);
    session.prime(row("Customer", "Customer_2", "email"), false);

    // when
    List<Statement> dml = session.renameColumn("Customer", "SURNAME", "familyName");

    // then
    assertEquals(List.of(expected.updateColumns("Customer", "Customer_1", List.of("familyName", "postcode"))), dml);
    assertEquals(List.of(), session.renameColumn("Customer", "surname", "other"));
  }


  /**
   * A copy is independent: changes to it do not show in the original.
   */
  @Test
  public void testCopyIsIndependent() {
    // given
    session.prime(row("Customer", "Customer_1", "surname"), false);
    DeferredIndexSession copy = session.copy();

    // when
    copy.unregister("Customer", "Customer_1");
    copy.register("Product", index("Product_1").deferred().columns("code"));

    // then
    assertTrue(session.isOutstanding("Customer", "Customer_1"));
    assertFalse(session.isOutstanding("Product", "Product_1"));
    assertFalse(copy.isOutstanding("Customer", "Customer_1"));
    assertTrue(copy.isOutstanding("Product", "Product_1"));
  }


  /**
   * @return a PENDING row for a non-unique index.
   */
  private DeferredIndex row(String table, String index, String... columns) {
    return new DeferredIndex(1L, table, index, false, List.of(columns), DeferredIndexStatus.PENDING, 0, NOW, null, null);
  }
}
