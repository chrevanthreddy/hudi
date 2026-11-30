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
import org.apache.hudi.common.testutils.MockHoodieTimeline;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.hudi.common.testutils.HoodieTestUtils.INSTANT_GENERATOR;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TestVectorIndexArbiterSkip {

  private static final String COVERED = "20260101000000100";

  /** A bulk-loaded table: one insert (covered), then an index build, a clean and a savepoint. */
  @Test
  void skipsWhenOnlyCleansAndIndexBuildsFollowTheCoveredWrite() {
    HoodieTimeline timeline = timeline(
        completed(HoodieTimeline.COMMIT_ACTION, COVERED, "20260101000000200"),
        completed(HoodieTimeline.INDEXING_ACTION, "20260101000000300", "20260101000000400"),
        completed(HoodieTimeline.CLEAN_ACTION, "20260101000000500", "20260101000000501"),
        completed(HoodieTimeline.SAVEPOINT_ACTION, "20260101000000600", "20260101000000601"));
    assertTrue(VectorIndexArbiterSkip.noRowChangeSince(timeline, COVERED));
  }

  /** Every action that can change what a posting points at keeps the arbiter running. */
  @ParameterizedTest
  @ValueSource(strings = {HoodieTimeline.COMMIT_ACTION, HoodieTimeline.DELTA_COMMIT_ACTION,
      HoodieTimeline.REPLACE_COMMIT_ACTION, HoodieTimeline.CLUSTERING_ACTION, HoodieTimeline.COMPACTION_ACTION,
      HoodieTimeline.LOG_COMPACTION_ACTION, HoodieTimeline.ROLLBACK_ACTION, HoodieTimeline.RESTORE_ACTION})
  void runsAfterAnyLaterWriteRollbackOrRestore(String action) {
    HoodieTimeline timeline = timeline(
        completed(HoodieTimeline.COMMIT_ACTION, COVERED, "20260101000000200"),
        completed(action, "20260101000000300", "20260101000000400"));
    assertFalse(VectorIndexArbiterSkip.noRowChangeSince(timeline, COVERED), action);
  }

  /** A write requested before the bootstrap but completed after it may not be in the generation. */
  @Test
  void runsAfterAWriteThatCompletedAfterTheCoveredInstant() {
    HoodieTimeline timeline = timeline(
        completed(HoodieTimeline.COMMIT_ACTION, "20260101000000050", "20260101000000150"),
        completed(HoodieTimeline.COMMIT_ACTION, COVERED, "20260101000000200"));
    assertFalse(VectorIndexArbiterSkip.noRowChangeSince(timeline, COVERED));
  }

  @Test
  void ignoresEarlierWritesAndPendingOnes() {
    List<HoodieInstant> instants = new ArrayList<>(Arrays.asList(
        completed(HoodieTimeline.COMMIT_ACTION, "20260101000000050", "20260101000000060"),
        completed(HoodieTimeline.COMMIT_ACTION, COVERED, "20260101000000200")));
    instants.add(INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.INFLIGHT, HoodieTimeline.COMMIT_ACTION,
        "20260101000000300"));
    assertTrue(VectorIndexArbiterSkip.noRowChangeSince(new MockHoodieTimeline(instants), COVERED));
  }

  @Test
  void runsWhenTheCoveredInstantIsUnknown() {
    HoodieTimeline timeline = timeline(completed(HoodieTimeline.COMMIT_ACTION, COVERED, "20260101000000200"));
    assertFalse(VectorIndexArbiterSkip.noRowChangeSince(timeline, null));
    assertFalse(VectorIndexArbiterSkip.noRowChangeSince(timeline, ""));
  }

  // ---- servedAsIndexed: the arbiter's own classification against the postings' locators ---------------------

  @Test
  void servesEveryFinalistAtItsPostingsLocation() {
    List<ScoredVectorPostingMatch> finalists = Arrays.asList(
        finalist("k1", "p1", "fg-1", null), finalist("k2", "p2", "fg-2", null), finalist("k1", "p1", "fg-1", null));
    VectorIndexMdtSearchUtils.ArbitrationResult result = VectorIndexArbiterSkip.servedAsIndexed(finalists);

    assertEquals(3, result.serve().size());
    assertEquals(0, result.staleCount());
    assertEquals(0, result.deletedCount());
    // The same result the arbiter returns when the record index agrees with every posting.
    Map<String, HoodieRecordGlobalLocation> agreeing = new HashMap<>();
    agreeing.put("k1", new HoodieRecordGlobalLocation("p1", "001", "fg-1"));
    agreeing.put("k2", new HoodieRecordGlobalLocation("p2", "001", "fg-2"));
    VectorIndexMdtSearchUtils.ArbitrationResult arbiter =
        VectorIndexMdtSearchUtils.arbitrateMaterializedFinalists(finalists, agreeing);
    for (int i = 0; i < finalists.size(); i++) {
      assertEquals(arbiter.serve().get(i).getRecordKey(), result.serve().get(i).getRecordKey());
      assertEquals(arbiter.serve().get(i).getArbiterDecision(), result.serve().get(i).getArbiterDecision());
    }
  }

  /** A finalist that carries its own resolved location keeps it, as the arbiter's SERVE does. */
  @Test
  void keepsAFinalistsOwnLocation() {
    HoodieRecordGlobalLocation own = new HoodieRecordGlobalLocation("p1", "007", "fg-1", 42L);
    VectorIndexMdtSearchUtils.ArbitrationResult result =
        VectorIndexArbiterSkip.servedAsIndexed(Collections.singletonList(finalist("k1", "p1", "fg-1", own)));
    assertEquals(own, result.serve().get(0).getLocation());
  }

  @Test
  void declinesWithoutALocatorOrOnConflictingLocators() {
    assertNull(VectorIndexArbiterSkip.servedAsIndexed(Collections.singletonList(finalist("k1", null, "fg-1", null))));
    assertNull(VectorIndexArbiterSkip.servedAsIndexed(Collections.singletonList(finalist("k1", "p1", null, null))));
    assertNull(VectorIndexArbiterSkip.servedAsIndexed(Arrays.asList(
        finalist("k1", "p1", "fg-1", null), finalist("k1", "p1", "fg-9", null))));
  }

  private static ScoredVectorPostingMatch finalist(String key, String partition, String fileGroup,
                                                   HoodieRecordGlobalLocation location) {
    VectorPostingMatch match = new VectorPostingMatch(key, 1, 0, fileGroup, partition, "001", 3L, null, null,
        0f, 0f, 0f, 0f, false, false);
    return new ScoredVectorPostingMatch(match, 0.5f, location);
  }

  private static HoodieInstant completed(String action, String requested, String completion) {
    return INSTANT_GENERATOR.createNewInstant(HoodieInstant.State.COMPLETED, action, requested, completion);
  }

  private static HoodieTimeline timeline(HoodieInstant... instants) {
    return new MockHoodieTimeline(Arrays.asList(instants));
  }
}
