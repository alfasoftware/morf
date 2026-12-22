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
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Optional;

import javax.sql.DataSource;

import org.alfasoftware.morf.jdbc.IndexBuildProgress;
import org.alfasoftware.morf.jdbc.RuntimeSqlException;
import org.alfasoftware.morf.jdbc.SqlDialect;
import org.junit.Test;

/**
 * Tests for {@link DeferredIndexProgressReader}.
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
public class TestDeferredIndexProgressReader {

  private final DataSource dataSource = mock(DataSource.class);
  private final Connection connection = mock(Connection.class);
  private final SqlDialect dialect = mock(SqlDialect.class);
  private final DeferredIndexProgressReader reader = new DeferredIndexProgressReader(dataSource, dialect);


  /**
   * The progress is read by the dialect on a connection of its own, which is closed afterwards.
   */
  @Test
  public void testReadsOnConnectionOfItsOwn() throws SQLException {
    // given
    IndexBuildProgress progress = new IndexBuildProgress("building index", "1234", null, 0, 0, List.of(), true);
    when(dataSource.getConnection()).thenReturn(connection);
    when(dialect.indexBuildProgress(connection, "Customer", "Customer_1")).thenReturn(Optional.of(progress));

    // when
    Optional<IndexBuildProgress> read = reader.read("Customer", "Customer_1");

    // then
    assertEquals(Optional.of(progress), read);
    verify(connection).close();
  }


  /**
   * An error reading the progress reaches the caller; the connection is closed.
   */
  @Test
  public void testErrorClosesConnection() throws SQLException {
    // given
    when(dataSource.getConnection()).thenReturn(connection);
    when(dialect.indexBuildProgress(connection, "Customer", "Customer_1")).thenThrow(new RuntimeSqlException(new SQLException("catalogue unreadable")));

    // when / then
    assertThrows(RuntimeSqlException.class, () -> reader.read("Customer", "Customer_1"));
    verify(connection).close();
  }


  /**
   * A connection that cannot be opened reaches the caller.
   */
  @Test
  public void testNoConnection() throws SQLException {
    // given
    when(dataSource.getConnection()).thenThrow(new SQLException("database down"));

    // when / then
    assertThrows(RuntimeSqlException.class, () -> reader.read("Customer", "Customer_1"));
  }
}
