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

package org.alfasoftware.morf.jdbc.h2;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Optional;
import java.util.UUID;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Tests the catalogue checks and failure classification {@link H2Dialect} provides for deferred indexes, against an
 * in-memory H2 database.
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
public class TestH2DeferredIndexSupport {

  private final H2Dialect dialect = new H2Dialect(null);
  private Connection connection;


  /**
   * Creates a Customer table with two customers of the same surname and an index on the postcode.
   */
  @Before
  public void setUp() throws SQLException {
    connection = DriverManager.getConnection("jdbc:h2:mem:" + UUID.randomUUID(), "sa", "");
    execute("CREATE TABLE Customer (id INT PRIMARY KEY, surname VARCHAR(20), postcode VARCHAR(10))");
    execute("INSERT INTO Customer VALUES (1, 'Smith', 'A1'), (2, 'Smith', 'B2')");
    execute("CREATE INDEX Customer_1 ON Customer (postcode)");
    execute("CREATE TABLE Product (id INT PRIMARY KEY, code VARCHAR(10))");
  }


  /**
   * Closes the database.
   */
  @After
  public void tearDown() throws SQLException {
    connection.close();
  }


  /**
   * An index that exists is valid, whatever the case of the names.
   */
  @Test
  public void testIsIndexValidPresent() {
    // when
    Optional<Boolean> valid = dialect.isIndexValid(connection, "customer", "CUSTOMER_1");

    // then
    assertEquals(Optional.of(true), valid);
  }


  /**
   * A missing index is absent.
   */
  @Test
  public void testIsIndexValidAbsent() {
    // when
    Optional<Boolean> valid = dialect.isIndexValid(connection, "Customer", "Customer_2");

    // then
    assertEquals(Optional.empty(), valid);
  }


  /**
   * An index of the same name on another table does not count.
   */
  @Test
  public void testIsIndexValidOtherTable() {
    // when
    Optional<Boolean> valid = dialect.isIndexValid(connection, "Product", "Customer_1");

    // then
    assertEquals(Optional.empty(), valid);
  }


  /**
   * With a schema configured, only an index in that schema counts.
   */
  @Test
  public void testIsIndexValidInSchema() {
    // when
    Optional<Boolean> inPublic = new H2Dialect("PUBLIC").isIndexValid(connection, "Customer", "Customer_1");
    Optional<Boolean> inOther = new H2Dialect("OTHER").isIndexValid(connection, "Customer", "Customer_1");

    // then
    assertEquals(Optional.of(true), inPublic);
    assertEquals(Optional.empty(), inOther);
  }


  /**
   * Whether another build is running cannot be told on H2.
   */
  @Test
  public void testIsIndexBuildInProgressUnknown() {
    // when
    Optional<Boolean> inProgress = dialect.isIndexBuildInProgress(connection, "Customer", "Customer_1");

    // then
    assertEquals(Optional.empty(), inProgress);
  }


  /**
   * A unique index over duplicate keys cannot be built by retrying.
   */
  @Test
  public void testDuplicateKeysNotRetryable() {
    // when
    SQLException failure = assertThrows(SQLException.class, () -> execute("CREATE UNIQUE INDEX Customer_2 ON Customer (surname)"));

    // then
    assertTrue(dialect.isNonRetryableIndexBuildFailure(failure));
    assertFalse(dialect.isIndexAlreadyExistsFailure(failure));
  }


  /**
   * An index on a missing column cannot be built by retrying.
   */
  @Test
  public void testMissingColumnNotRetryable() {
    // when
    SQLException failure = assertThrows(SQLException.class, () -> execute("CREATE INDEX Customer_3 ON Customer (email)"));

    // then
    assertTrue(dialect.isNonRetryableIndexBuildFailure(failure));
  }


  /**
   * Building an index whose name is taken means another build got there first.
   */
  @Test
  public void testIndexAlreadyExists() {
    // when
    SQLException failure = assertThrows(SQLException.class, () -> execute("CREATE INDEX Customer_1 ON Customer (surname)"));

    // then
    assertTrue(dialect.isIndexAlreadyExistsFailure(failure));
    assertFalse(dialect.isNonRetryableIndexBuildFailure(failure));
  }


  /**
   * Runs a statement on the test database.
   */
  private void execute(String sql) throws SQLException {
    try (Statement statement = connection.createStatement()) {
      statement.execute(sql);
    }
  }
}
