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

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * What the database reports about an index build running in some session, as read by
 * {@link SqlDialect#indexBuildProgress(java.sql.Connection, String, String)}.
 *
 * <p>Dialects report what they can: some only that a build is running, others its phase, how far it has got, how long
 * it has run and which sessions it is waiting for.</p>
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2026
 */
public final class IndexBuildProgress {

  /** The phase reported when a dialect can only tell that a build is running. */
  public static final String IN_PROGRESS = "in progress";

  private final String phase;
  private final String sessionId;
  private final Duration elapsed;
  private final long blocksDone;
  private final long blocksTotal;
  private final List<BlockingSession> blockingSessions;
  private final boolean cancellable;


  /**
   * @param phase the phase of the build, as the database names it, or {@link #IN_PROGRESS}.
   * @param sessionId the session running the build, or null if unknown.
   * @param elapsed how long the build has run, or null if unknown.
   * @param blocksDone the blocks of the current phase done, or zero if unknown.
   * @param blocksTotal the blocks of the current phase in all, or zero if unknown.
   * @param blockingSessions the sessions the build is waiting for.
   * @param cancellable whether the current database user may cancel the build.
   */
  public IndexBuildProgress(String phase, String sessionId, Duration elapsed, long blocksDone, long blocksTotal,
      List<BlockingSession> blockingSessions, boolean cancellable) {
    this.phase = phase;
    this.sessionId = sessionId;
    this.elapsed = elapsed;
    this.blocksDone = blocksDone;
    this.blocksTotal = blocksTotal;
    this.blockingSessions = List.copyOf(blockingSessions);
    this.cancellable = cancellable;
  }


  /**
   * @return the phase of the build, as the database names it, or {@link #IN_PROGRESS}.
   */
  public String getPhase() {
    return phase;
  }


  /**
   * @return whether the build is waiting for other sessions rather than working, such as for transactions that started
   *     before it to end.
   */
  public boolean isWaiting() {
    return phase.startsWith("waiting") || !blockingSessions.isEmpty();
  }


  /**
   * @return the session running the build, if known.
   */
  public Optional<String> getSessionId() {
    return Optional.ofNullable(sessionId);
  }


  /**
   * @return how long the build has run, if known.
   */
  public Optional<Duration> getElapsed() {
    return Optional.ofNullable(elapsed);
  }


  /**
   * @return the blocks of the current phase done, or zero if unknown.
   */
  public long getBlocksDone() {
    return blocksDone;
  }


  /**
   * @return the blocks of the current phase in all, or zero if unknown.
   */
  public long getBlocksTotal() {
    return blocksTotal;
  }


  /**
   * @return the sessions the build is waiting for.
   */
  public List<BlockingSession> getBlockingSessions() {
    return blockingSessions;
  }


  /**
   * @return whether the current database user may cancel the build.
   */
  public boolean isCancellable() {
    return cancellable;
  }


  /**
   * Describes the build in one line, for example {@code waiting for old snapshots, for 40 min in session 1234, blocks
   * 65622 of 65623; waiting for session 5678 (idle in transaction, transaction open for 2 h 3 min, application psql)}.
   *
   * @see java.lang.Object#toString()
   */
  @Override
  public String toString() {
    StringBuilder text = new StringBuilder(phase);
    if (elapsed != null) {
      text.append(", for ").append(format(elapsed));
    }
    if (sessionId != null) {
      text.append(elapsed == null ? ", " : " ").append("in session ").append(sessionId);
    }
    if (blocksTotal > 0) {
      text.append(", blocks ").append(blocksDone).append(" of ").append(blocksTotal);
    }
    if (!blockingSessions.isEmpty()) {
      text.append("; waiting for ").append(blockingSessions.stream().map(this::describe).collect(Collectors.joining(", ")));
    }
    return text.toString();
  }


  /**
   * @return the blocking session in a few words: its id, state, how long its transaction has been open and its
   *     application, as far as they are known.
   */
  private String describe(BlockingSession session) {
    StringBuilder text = new StringBuilder("session ").append(session.getSessionId());
    StringBuilder details = new StringBuilder();
    session.getState().ifPresent(details::append);
    session.getTransactionAge().ifPresent(age -> details.append(details.length() == 0 ? "" : ", ").append("transaction open for ").append(format(age)));
    session.getApplicationName().ifPresent(application -> details.append(details.length() == 0 ? "" : ", ").append("application ").append(application));
    if (details.length() > 0) {
      text.append(" (").append(details).append(')');
    }
    return text.toString();
  }


  /**
   * @return the duration in hours and minutes, minutes, or seconds, whichever reads best.
   */
  private String format(Duration duration) {
    if (duration.toHours() > 0) {
      return duration.toHours() + " h " + duration.toMinutesPart() + " min";
    }
    if (duration.toMinutes() > 0) {
      return duration.toMinutes() + " min";
    }
    return duration.toSeconds() + " s";
  }


  /**
   * A session an index build is waiting for, such as a long transaction that started before the build.
   */
  public static final class BlockingSession {

    private final String sessionId;
    private final String state;
    private final Duration transactionAge;
    private final String applicationName;


    /**
     * @param sessionId the session.
     * @param state what the session is doing, such as {@code idle in transaction}, or null if unknown.
     * @param transactionAge how long its transaction has been open, or null if unknown.
     * @param applicationName the application the session belongs to, or null if unknown.
     */
    public BlockingSession(String sessionId, String state, Duration transactionAge, String applicationName) {
      this.sessionId = sessionId;
      this.state = state;
      this.transactionAge = transactionAge;
      this.applicationName = applicationName;
    }


    /**
     * @return the session.
     */
    public String getSessionId() {
      return sessionId;
    }


    /**
     * @return what the session is doing, if known.
     */
    public Optional<String> getState() {
      return Optional.ofNullable(state).filter(value -> !value.isEmpty());
    }


    /**
     * @return how long its transaction has been open, if known.
     */
    public Optional<Duration> getTransactionAge() {
      return Optional.ofNullable(transactionAge);
    }


    /**
     * @return the application the session belongs to, if known.
     */
    public Optional<String> getApplicationName() {
      return Optional.ofNullable(applicationName).filter(value -> !value.isEmpty());
    }
  }
}
