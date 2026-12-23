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
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Optional;

import org.junit.Test;

/**
 * Tests what {@link SqlDialect} provides for deferred indexes on a dialect that does not support them.
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
public class TestSqlDialectDeferredIndexDefaults {

  private final SqlDialect dialect = mock(SqlDialect.class, CALLS_REAL_METHODS);
  private final Connection connection = mock(Connection.class);


  /**
   * Deferred index creation is not supported, and a build needs no autocommit connection.
   */
  @Test
  public void testNotSupported() {
    // when
    boolean supported = dialect.supportsDeferredIndexCreation();

    // then
    assertFalse(supported);
    assertFalse(dialect.deferredIndexBuildRequiresAutoCommit());
  }


  /**
   * The catalogue checks cannot tell anything, and query nothing.
   */
  @Test
  public void testCatalogueChecksCannotTell() {
    // when
    Optional<Boolean> valid = dialect.isIndexValid(connection, "Customer", "Customer_1");
    Optional<Boolean> inProgress = dialect.isIndexBuildInProgress(connection, "Customer", "Customer_1");

    // then
    assertEquals(Optional.empty(), valid);
    assertEquals(Optional.empty(), inProgress);
  }


  /**
   * Where the dialect cannot tell whether a build is running, there is no progress.
   */
  @Test
  public void testNoProgress() {
    // when
    Optional<IndexBuildProgress> progress = dialect.indexBuildProgress(connection, "Customer", "Customer_1");

    // then
    assertEquals(Optional.empty(), progress);
  }


  /**
   * Where the dialect can only tell that a build is running, the progress says just that, and the build cannot be
   * cancelled.
   */
  @Test
  public void testProgressOfRunningBuild() {
    // given
    doReturn(Optional.of(true)).when(dialect).isIndexBuildInProgress(connection, "Customer", "Customer_1");

    // when
    Optional<IndexBuildProgress> progress = dialect.indexBuildProgress(connection, "Customer", "Customer_1");

    // then
    assertEquals(IndexBuildProgress.IN_PROGRESS, progress.get().getPhase());
    assertFalse(progress.get().isCancellable());
    assertFalse(progress.get().isWaiting());
    assertTrue(progress.get().getBlockingSessions().isEmpty());
    assertEquals("in progress", progress.get().toString());
  }


  /**
   * No build running gives no progress.
   */
  @Test
  public void testNoProgressWithoutRunningBuild() {
    // given
    doReturn(Optional.of(false)).when(dialect).isIndexBuildInProgress(connection, "Customer", "Customer_1");

    // when
    Optional<IndexBuildProgress> progress = dialect.indexBuildProgress(connection, "Customer", "Customer_1");

    // then
    assertEquals(Optional.empty(), progress);
  }


  /**
   * Builds cannot be cancelled, and the session settings are left alone.
   */
  @Test
  public void testNoCancelNorSessionSettings() {
    // when
    List<String> restore = dialect.applyDeferredIndexSessionSettings(connection, Duration.ofSeconds(10));

    // then
    assertTrue(restore.isEmpty());
    assertTrue(dialect.deferredIndexBuildCancelStatements("Customer", "Customer_1").isEmpty());
    verifyNoInteractions(connection);
  }


  /**
   * No failure is classified as non-retryable or as an existing index.
   */
  @Test
  public void testFailuresNotClassified() {
    // given
    SQLException failure = new SQLException("duplicate key", "23505");

    // when
    boolean nonRetryable = dialect.isNonRetryableIndexBuildFailure(failure);

    // then
    assertFalse(nonRetryable);
    assertFalse(dialect.isIndexAlreadyExistsFailure(failure));
    assertFalse(dialect.isIndexBuildCancelled(new SQLException("canceling statement due to user request", "57014")));
  }
}
