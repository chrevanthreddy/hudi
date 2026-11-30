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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TestVectorIndexPruner {

  private static final float[][] CENTROIDS = {
      {1f, 1f},
      {1f, -1f},
      {-1f, 1f},
      {-1f, -1f}
  };

  @Test
  void selectsClosestClustersInDistanceOrder() {
    VectorIndexPruner pruner = new VectorIndexPruner(CENTROIDS, VectorDistanceMetric.L2);

    assertArrayEquals(new int[] {1, 0}, pruner.findTopClusters(new float[] {0.9f, -0.9f}, 2));
  }

  @Test
  void capsProbesToAvailableClusters() {
    VectorIndexPruner pruner = new VectorIndexPruner(CENTROIDS, VectorDistanceMetric.L2);

    assertEquals(CENTROIDS.length, pruner.findTopClusters(new float[] {0f, 0f}, 100).length);
  }

  @Test
  void breaksDistanceTiesByClusterId() {
    VectorIndexPruner pruner = new VectorIndexPruner(CENTROIDS, VectorDistanceMetric.L2);

    assertArrayEquals(new int[] {0, 1, 2, 3}, pruner.findTopClusters(new float[] {0f, 0f}, 4));
  }

  @Test
  void returnsNoClustersWhenIndexIsEmpty() {
    VectorIndexPruner pruner = new VectorIndexPruner(new float[0][0], VectorDistanceMetric.L2);

    assertArrayEquals(new int[0], pruner.findTopClusters(new float[] {1f}, 1));
    assertEquals(0, pruner.numClusters());
  }

  @Test
  void rejectsNonPositiveProbeCount() {
    VectorIndexPruner pruner = new VectorIndexPruner(CENTROIDS, VectorDistanceMetric.L2);

    assertThrows(IllegalArgumentException.class,
        () -> pruner.findTopClusters(new float[] {0f, 0f}, 0));
  }

  @Test
  void rejectsAQueryOfAnotherDimension() {
    VectorIndexPruner pruner = new VectorIndexPruner(CENTROIDS, VectorDistanceMetric.L2);

    assertThrows(IllegalArgumentException.class, () -> pruner.findTopClusters(new float[] {0f, 0f, 0f}, 1));
  }

  @Test
  void rejectsCentroidsOfDifferentDimensions() {
    assertThrows(IllegalArgumentException.class,
        () -> new VectorIndexPruner(new float[][] {{1f, 1f}, {1f}}, VectorDistanceMetric.L2));
  }

  // ---- findTopClusters returns what the former full sort returned ---------------------------------------

  /**
   * Each distance sums in a different order from {@link VectorDistanceMetric#compute}, so it can differ in its last
   * bits, and two clusters equally close to that precision can swap. So at every rank the chosen cluster must be as
   * close, by {@code compute}, as the full sort's. Dimensions not a multiple of eight exercise the tail loop;
   * cluster counts are on both sides of the inline/parallel threshold, and probe counts go from one to more than
   * the clusters.
   */
  @ParameterizedTest
  @EnumSource(VectorDistanceMetric.class)
  void matchesAFullSortOnEveryMetric(VectorDistanceMetric metric) {
    Random random = new Random(metric.ordinal() + 17);
    for (int dimension : new int[] {3, 13, 32, 1024}) {
      for (int numClusters : new int[] {100, VectorIndexPruner.MIN_CENTROIDS_FOR_PARALLEL + 904}) {
        float[][] centroids = randomCentroids(random, numClusters, dimension);
        VectorIndexPruner pruner = new VectorIndexPruner(centroids, metric);
        for (int query = 0; query < 3; query++) {
          float[] q = randomVector(random, dimension);
          for (int numProbes : new int[] {1, 7, 128, numClusters, numClusters + 5}) {
            assertAsCloseAsAFullSort(centroids, metric, q, numProbes, pruner.findTopClusters(q, numProbes),
                metric + " dimension=" + dimension + " clusters=" + numClusters + " probes=" + numProbes);
          }
        }
      }
    }
  }

  /** The eight-total sums agree with {@link VectorDistanceMetric#compute} to float precision. */
  @ParameterizedTest
  @EnumSource(VectorDistanceMetric.class)
  void distancesAgreeWithTheMetric(VectorDistanceMetric metric) {
    Random random = new Random(metric.ordinal() + 29);
    for (int dimension : new int[] {1, 7, 8, 9, 1024}) {
      float[][] centroids = randomCentroids(random, 50, dimension);
      float[] q = randomVector(random, dimension);
      int[] all = new VectorIndexPruner(centroids, metric).findTopClusters(q, centroids.length);
      float[] expected = new float[centroids.length];
      for (int clusterId = 0; clusterId < centroids.length; clusterId++) {
        expected[clusterId] = metric.compute(q, centroids[clusterId]);
      }
      for (int rank = 1; rank < all.length; rank++) {
        assertTrue(expected[all[rank - 1]] <= expected[all[rank]] + tolerance(expected[all[rank]]),
            metric + " dimension=" + dimension + " rank=" + rank);
      }
    }
  }

  /**
   * Duplicated centroids tie exactly and must come back in cluster-id order; a centroid with a NaN component has
   * a NaN distance, which {@link Float#compare} ranks after every number.
   */
  @Test
  void keepsTiesAndNaNsInFullSortOrder() {
    Random random = new Random(5);
    int numClusters = VectorIndexPruner.MIN_CENTROIDS_FOR_PARALLEL + 100;
    float[][] centroids = randomCentroids(random, 64, 16);
    float[][] withDuplicates = new float[numClusters][];
    for (int i = 0; i < numClusters; i++) {
      withDuplicates[i] = centroids[i % centroids.length].clone();
    }
    withDuplicates[3][0] = Float.NaN;
    withDuplicates[numClusters - 1][0] = Float.NaN;
    VectorIndexPruner pruner = new VectorIndexPruner(withDuplicates, VectorDistanceMetric.L2);
    float[] q = randomVector(random, 16);
    for (int numProbes : new int[] {1, 64, 200, numClusters}) {
      assertArrayEquals(fullSort(withDuplicates, VectorDistanceMetric.L2, q, numProbes),
          pruner.findTopClusters(q, numProbes), "probes=" + numProbes);
    }
  }

  private static void assertAsCloseAsAFullSort(
      float[][] centroids, VectorDistanceMetric metric, float[] query, int numProbes, int[] actual, String message) {
    int[] expected = fullSort(centroids, metric, query, numProbes);
    assertEquals(expected.length, actual.length, message);
    for (int rank = 0; rank < expected.length; rank++) {
      float expectedDistance = metric.compute(query, centroids[expected[rank]]);
      float actualDistance = metric.compute(query, centroids[actual[rank]]);
      assertEquals(expectedDistance, actualDistance, tolerance(expectedDistance), message + " rank=" + rank);
    }
  }

  /** A few float ulps of headroom for a sum taken in another order. */
  private static float tolerance(float distance) {
    return 1e-5f * Math.max(1f, Math.abs(distance));
  }

  /** The former implementation, verbatim: every distance, then a full sort by (distance, cluster id). */
  private static int[] fullSort(float[][] centroids, VectorDistanceMetric metric, float[] query, int numProbes) {
    List<float[]> scored = new ArrayList<>(centroids.length);
    for (int clusterId = 0; clusterId < centroids.length; clusterId++) {
      scored.add(new float[] {clusterId, metric.compute(query, centroids[clusterId])});
    }
    scored.sort((left, right) -> {
      int distanceComparison = Float.compare(left[1], right[1]);
      return distanceComparison != 0 ? distanceComparison : Integer.compare((int) left[0], (int) right[0]);
    });
    int[] result = new int[Math.min(numProbes, scored.size())];
    for (int i = 0; i < result.length; i++) {
      result[i] = (int) scored.get(i)[0];
    }
    return result;
  }

  private static float[][] randomCentroids(Random random, int count, int dimension) {
    float[][] centroids = new float[count][];
    for (int i = 0; i < count; i++) {
      centroids[i] = randomVector(random, dimension);
    }
    return centroids;
  }

  private static float[] randomVector(Random random, int dimension) {
    float[] v = new float[dimension];
    for (int i = 0; i < dimension; i++) {
      v[i] = (float) random.nextGaussian();
    }
    return v;
  }
}
