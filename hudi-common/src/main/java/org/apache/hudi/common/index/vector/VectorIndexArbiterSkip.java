/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.hudi.common.index.vector;

import org.apache.hudi.common.model.HoodieRecordGlobalLocation;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.apache.hudi.common.table.timeline.InstantComparison.GREATER_THAN;
import static org.apache.hudi.common.table.timeline.InstantComparison.compareTimestamps;

/**
 * When the record-level-index arbiter cannot change a search's result, and what it would return then.
 *
 * <p>The arbiter checks each finalist posting's partition and file group against the record index, because a
 * posting can stop matching its row after the row is updated, moved or deleted. Every such change is a write to
 * the data table after the index generation was built. If no write completed after the generation's covered
 * instant, every posting is exactly what the bootstrap wrote from the current file groups -- no deltas, no
 * tombstones, no relocations -- so every finalist is {@code SERVE} by construction and the record-index lookup
 * (a Spark job per search) can be skipped.
 *
 * <p>The decision reads only the data table's active timeline the planner already loaded: no storage call.
 * Archival never removes the latest instants, so a write after the covered instant is always visible there.
 */
public final class VectorIndexArbiterSkip {

  private VectorIndexArbiterSkip() {
  }

  /**
   * Whether no write that can change what a posting points at completed after {@code coveredInstant}: no
   * commit, delta commit, replace or clustering commit, compaction or log compaction (counted although they move
   * no row between file groups, to keep the rule simple), rollback or restore. Clean, savepoint and indexing
   * instants change no row. An instant counts when it was requested after the covered instant, or completed
   * after it (a write that started before the bootstrap but finished after it).
   *
   * @param activeTimeline the data table's active timeline, as already loaded by the planner
   * @param coveredInstant the instant the index generation covers ({@code VectorIndexMetadataCache#getBootstrapInstant});
   *                       null means unknown, and then the arbiter must run
   */
  public static boolean noRowChangeSince(HoodieTimeline activeTimeline, String coveredInstant) {
    if (coveredInstant == null || coveredInstant.isEmpty()) {
      return false;
    }
    Stream<HoodieInstant> changes = Stream.of(
            activeTimeline.getWriteTimeline(), activeTimeline.getRollbackTimeline(), activeTimeline.getRestoreTimeline())
        .flatMap(timeline -> timeline.filterCompletedInstants().getInstantsAsStream());
    return changes.noneMatch(instant -> changesAfter(instant, coveredInstant));
  }

  static boolean changesAfter(HoodieInstant instant, String coveredInstant) {
    if (instant.requestedTime().equals(coveredInstant)) {
      return false;
    }
    if (compareTimestamps(instant.requestedTime(), GREATER_THAN, coveredInstant)) {
      return true;
    }
    String completion = instant.getCompletionTime();
    return completion != null && compareTimestamps(completion, GREATER_THAN, coveredInstant);
  }

  /**
   * The arbitration result the arbiter would return when {@link #noRowChangeSince} holds: each finalist checked
   * against its own posting's partition and file group, through the arbiter's own classification, so every
   * finalist is {@code SERVE} with the location the arbiter would have resolved. Null when a finalist has no
   * partition or file group to check against, or two finalists share a record key with different locators;
   * the caller then runs the arbiter.
   */
  public static VectorIndexMdtSearchUtils.ArbitrationResult servedAsIndexed(List<ScoredVectorPostingMatch> finalists) {
    Map<String, HoodieRecordGlobalLocation> asIndexed = new HashMap<>();
    for (ScoredVectorPostingMatch finalist : finalists) {
      if (finalist.getPartitionPath() == null || finalist.getFileGroupId() == null) {
        return null;
      }
      HoodieRecordGlobalLocation location = new HoodieRecordGlobalLocation(
          finalist.getPartitionPath(), finalist.getBaseInstantTime(), finalist.getFileGroupId());
      HoodieRecordGlobalLocation previous = asIndexed.putIfAbsent(finalist.getRecordKey(), location);
      if (previous != null && !(previous.getPartitionPath().equals(location.getPartitionPath())
          && previous.getFileId().equals(location.getFileId()))) {
        return null;
      }
    }
    return VectorIndexMdtSearchUtils.arbitrateMaterializedFinalists(finalists, asIndexed);
  }
}
