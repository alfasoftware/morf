package org.alfasoftware.morf.upgrade;

import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import org.alfasoftware.morf.metadata.Index;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;

/**
 * Configuration and context bean for the {@link Upgrade} process.
 *
 * @author Copyright (c) Alfa Financial Software Limited. 2024
 */
public class UpgradeConfigAndContext {

  /**
   * Set of full names of upgrade step classes which should be executed non-parallel.
   * No other other upgrade step will be running while listed upgrade steps are being executed.
   * This impacts Graph-Based Upgrade only.
   */
  private Set<String> exclusiveExecutionSteps = Set.of();

  /**
   * A schema change adaptor to be used during upgrade.
   */
  private SchemaChangeAdaptor schemaChangeAdaptor = new SchemaChangeAdaptor.NoOp();

  /**
   * A schema change adaptor to be used during upgrade.
   */
  private SchemaChangeToSchemaAdaptor schemaChangeToSchemaAdaptor = new SchemaChangeToSchemaAdaptor.NoOp();

  /**
   * A schema auto-healer to be used before upgrade.
   */
  private SchemaAutoHealer schemaAutoHealer = new SchemaAutoHealer.NoOp();


  /**
   * A map of ignored indexes.
   */
  private Map<String, List<Index>> ignoredIndexes = Map.of();

  /**
   * Whether indexes declared deferred by upgrade steps are recorded as outstanding work
   * instead of being built during the upgrade. When off, deferred declarations are built
   * immediately; indexes already outstanding are still honoured and built.
   */
  private boolean deferredIndexCreationEnabled;

  /**
   * Lower-case names of indexes built during the upgrade even when declared deferred.
   */
  private Set<String> forceImmediateIndexes = Set.of();

  /**
   * Lower-case names of indexes deferred even when not declared deferred.
   */
  private Set<String> forceDeferredIndexes = Set.of();

  /**
   * Number of failed build attempts after which a deferred index is parked.
   */
  private int deferredIndexMaxAttempts = 3;


  /**
   * @see #exclusiveExecutionSteps
   */
  public Set<String> getExclusiveExecutionSteps() {
    return exclusiveExecutionSteps;
  }


  /**
   * @see #exclusiveExecutionSteps
   */
  public UpgradeConfigAndContext setExclusiveExecutionSteps(Set<String> exclusiveExecutionSteps) {
    this.exclusiveExecutionSteps = exclusiveExecutionSteps;
    return this;
  }


  /**
   * @see #schemaChangeAdaptor
   */
  public SchemaChangeAdaptor getSchemaChangeAdaptor() {
    return schemaChangeAdaptor;
  }


  /**
   * @see #schemaChangeAdaptor
   */
  public void setSchemaChangeAdaptor(SchemaChangeAdaptor schemaChangeAdaptor) {
    Preconditions.checkNotNull(schemaChangeAdaptor);
    this.schemaChangeAdaptor = schemaChangeAdaptor;
  }


  /**
   * @see #schemaChangeToSchemaAdaptor
   */
  public SchemaChangeToSchemaAdaptor getSchemaChangeToSchemaAdaptor() {
    return schemaChangeToSchemaAdaptor;
  }


  /**
   * @see #schemaChangeToSchemaAdaptor
   */
  public void setSchemaChangeToSchemaAdaptor(SchemaChangeToSchemaAdaptor schemaChangeToSchemaAdaptor) {
    Preconditions.checkNotNull(schemaChangeToSchemaAdaptor);
    this.schemaChangeToSchemaAdaptor = schemaChangeToSchemaAdaptor;
  }


  /**
   * @see #schemaAutoHealer
   */
  public SchemaAutoHealer getSchemaAutoHealer() {
    return schemaAutoHealer;
  }

  /**
   * @see #schemaAutoHealer
   */
  public void setSchemaAutoHealer(SchemaAutoHealer schemaAutoHealer) {
    Preconditions.checkNotNull(schemaAutoHealer);
    this.schemaAutoHealer = schemaAutoHealer;
  }

  /**
   * @see #ignoredIndexes
   * @return ignoredIndexes map
   */
  public Map<String, List<Index>> getIgnoredIndexes() {
    return ignoredIndexes;
  }

  /**
   * @see #ignoredIndexes
   */
  public void setIgnoredIndexes(Map<String, List<Index>> ignoredIndexes) {
    this.ignoredIndexes = ignoredIndexes.entrySet().stream()
      .collect(ImmutableMap.toImmutableMap(e -> e.getKey().toLowerCase(), Map.Entry::getValue));
  }

  /**
   * Get the ignored indexes for table. If none return empty list.
   * @param tableName the table name
   * @return the list of ignored indexes
   */
  public List<Index> getIgnoredIndexesForTable(String tableName) {
    String toLowerCase = tableName.toLowerCase();
    if (ignoredIndexes.containsKey(toLowerCase)) {
      return ignoredIndexes.get(toLowerCase);
    } else {
      return List.of();
    }
  }


  /**
   * @return whether deferred index declarations are honoured.
   * @see #deferredIndexCreationEnabled
   */
  public boolean isDeferredIndexCreationEnabled() {
    return deferredIndexCreationEnabled;
  }


  /**
   * @param deferredIndexCreationEnabled whether deferred index declarations are honoured.
   * @see #deferredIndexCreationEnabled
   */
  public void setDeferredIndexCreationEnabled(boolean deferredIndexCreationEnabled) {
    this.deferredIndexCreationEnabled = deferredIndexCreationEnabled;
  }


  /**
   * @see #forceImmediateIndexes
   * @return the lower-case index names
   */
  public Set<String> getForceImmediateIndexes() {
    return forceImmediateIndexes;
  }


  /**
   * @see #forceImmediateIndexes
   * @param forceImmediateIndexes index names, in any case; none may be in the force-deferred list
   */
  public void setForceImmediateIndexes(Set<String> forceImmediateIndexes) {
    Set<String> names = toLowerCase(forceImmediateIndexes);
    checkNoOverlap(names, forceDeferredIndexes);
    this.forceImmediateIndexes = names;
  }


  /**
   * @param indexName an index name, in any case
   * @return true if the index is in the force-immediate list
   */
  public boolean isForceImmediateIndex(String indexName) {
    return forceImmediateIndexes.contains(indexName.toLowerCase(Locale.ROOT));
  }


  /**
   * @see #forceDeferredIndexes
   * @return the lower-case index names
   */
  public Set<String> getForceDeferredIndexes() {
    return forceDeferredIndexes;
  }


  /**
   * @see #forceDeferredIndexes
   * @param forceDeferredIndexes index names, in any case; none may be in the force-immediate list
   */
  public void setForceDeferredIndexes(Set<String> forceDeferredIndexes) {
    Set<String> names = toLowerCase(forceDeferredIndexes);
    checkNoOverlap(forceImmediateIndexes, names);
    this.forceDeferredIndexes = names;
  }


  /**
   * @param indexName an index name, in any case
   * @return true if the index is in the force-deferred list
   */
  public boolean isForceDeferredIndex(String indexName) {
    return forceDeferredIndexes.contains(indexName.toLowerCase(Locale.ROOT));
  }


  /**
   * @return the failed build attempts after which a deferred index is parked.
   * @see #deferredIndexMaxAttempts
   */
  public int getDeferredIndexMaxAttempts() {
    return deferredIndexMaxAttempts;
  }


  /**
   * @see #deferredIndexMaxAttempts
   * @param deferredIndexMaxAttempts at least 1
   */
  public void setDeferredIndexMaxAttempts(int deferredIndexMaxAttempts) {
    Preconditions.checkArgument(deferredIndexMaxAttempts >= 1, "deferredIndexMaxAttempts must be at least 1 but was %s", deferredIndexMaxAttempts);
    this.deferredIndexMaxAttempts = deferredIndexMaxAttempts;
  }


  /**
   * @return the index names in lower case; the set must not be null.
   */
  private Set<String> toLowerCase(Set<String> indexNames) {
    return Preconditions.checkNotNull(indexNames).stream()
      .map(name -> name.toLowerCase(Locale.ROOT))
      .collect(ImmutableSet.toImmutableSet());
  }


  /**
   * Rejects an index that is both forced immediate and forced deferred.
   */
  private void checkNoOverlap(Set<String> forceImmediate, Set<String> forceDeferred) {
    Set<String> overlap = Sets.intersection(forceImmediate, forceDeferred);
    Preconditions.checkArgument(overlap.isEmpty(), "Indexes cannot be both force-immediate and force-deferred: %s", overlap);
  }
}
