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

import java.io.Serializable;
import java.util.function.IntConsumer;

/**
 * Selects the closest IVF centroids for a vector query.
 *
 * <p>Partition-aware posting filtering is deliberately outside this class. It ranks clusters only;
 * the query engine decides which postings are eligible for its table snapshot and predicates.
 */
public final class VectorIndexPruner implements Serializable {

  private static final long serialVersionUID = 1L;

  /** Every centroid's components, cluster by cluster: one array, so a probe reads memory front to back. */
  private final float[] flatCentroids;
  private final int numClusters;
  private final int dimension;
  /** Each centroid's L2 norm, for {@link VectorDistanceMetric#COSINE}; null for the other metrics. */
  private final double[] centroidNorms;
  private final VectorDistanceMetric metric;

  /**
   * Copies {@code centroids} into one flat array, so build one pruner per index generation and reuse it: the copy
   * is as large as the centroids.
   */
  public VectorIndexPruner(float[][] centroids, VectorDistanceMetric metric) {
    this.numClusters = centroids == null ? 0 : centroids.length;
    this.dimension = numClusters == 0 ? 0 : centroids[0].length;
    this.flatCentroids = new float[Math.multiplyExact(numClusters, dimension)];
    for (int clusterId = 0; clusterId < numClusters; clusterId++) {
      if (centroids[clusterId].length != dimension) {
        throw new IllegalArgumentException("Vector dimension mismatch: centroid " + clusterId + " has "
            + centroids[clusterId].length + " components, centroid 0 has " + dimension);
      }
      System.arraycopy(centroids[clusterId], 0, flatCentroids, clusterId * dimension, dimension);
    }
    this.metric = metric;
    if (metric == VectorDistanceMetric.COSINE) {
      centroidNorms = new double[numClusters];
      for (int clusterId = 0; clusterId < numClusters; clusterId++) {
        int offset = clusterId * dimension;
        centroidNorms[clusterId] = Math.sqrt(dot(flatCentroids, offset, flatCentroids, offset, dimension));
      }
    } else {
      centroidNorms = null;
    }
  }

  /**
   * Below this many centroids the distances are computed inline: the pool's hand-off costs more than it saves.
   */
  static final int MIN_CENTROIDS_FOR_PARALLEL = 4096;

  /**
   * Returns up to {@code numProbes} cluster ids ordered by ascending distance, ties broken by the lower cluster
   * id.
   *
   * <p>Every centroid's distance is computed by the formula of {@link VectorDistanceMetric#compute}, in double
   * precision, across the driver's cores ({@link VectorDriverParallelism}). Only the order of the additions
   * differs: each distance sums into eight running totals instead of one, so the additions don't each wait for
   * the one before. That is ~2.5x faster for 1024-dimension centroids, and can move a distance in its last bits,
   * which can only swap clusters that are equally close to float precision. The {@code numProbes} smallest are
   * then kept in a bounded heap instead of sorting every centroid; the result is the same array a full sort by
   * (distance, cluster id) of these distances gives.
   */
  public int[] findTopClusters(float[] query, int numProbes) {
    if (numProbes <= 0) {
      throw new IllegalArgumentException("Number of probes must be greater than zero: " + numProbes);
    }
    if (numClusters == 0) {
      return new int[0];
    }
    if (query.length != dimension) {
      throw new IllegalArgumentException("Vector dimension mismatch: " + query.length + " vs " + dimension);
    }

    float[] distances = new float[numClusters];
    VectorDriverParallelism.forEachIndex(numClusters, MIN_CENTROIDS_FOR_PARALLEL, distanceTo(query, distances));
    return smallest(distances, Math.min(numProbes, numClusters));
  }

  /** Writes the distance from {@code query} to centroid {@code clusterId} into {@code distances[clusterId]}. */
  private IntConsumer distanceTo(float[] query, float[] distances) {
    switch (metric) {
      case L2:
        return clusterId -> distances[clusterId] =
            (float) Math.sqrt(squaredL2(query, flatCentroids, clusterId * dimension, dimension));
      case DOT_PRODUCT:
        return clusterId -> distances[clusterId] =
            (float) -dot(query, 0, flatCentroids, clusterId * dimension, dimension);
      case COSINE:
        double queryNorm = Math.sqrt(dot(query, 0, query, 0, dimension));
        return clusterId -> {
          double denom = queryNorm * centroidNorms[clusterId];
          distances[clusterId] = denom == 0.0
              ? 1.0f : (float) (1.0 - dot(query, 0, flatCentroids, clusterId * dimension, dimension) / denom);
        };
      default:
        throw new IllegalStateException("Unsupported vector distance metric: " + metric);
    }
  }

  /** The squared L2 distance between {@code query} and the centroid at {@code offset}, in eight running totals. */
  static double squaredL2(float[] query, float[] flat, int offset, int dimension) {
    double s0 = 0;
    double s1 = 0;
    double s2 = 0;
    double s3 = 0;
    double s4 = 0;
    double s5 = 0;
    double s6 = 0;
    double s7 = 0;
    int i = 0;
    for (; i + 8 <= dimension; i += 8) {
      int o = offset + i;
      double d0 = (double) query[i] - flat[o];
      double d1 = (double) query[i + 1] - flat[o + 1];
      double d2 = (double) query[i + 2] - flat[o + 2];
      double d3 = (double) query[i + 3] - flat[o + 3];
      double d4 = (double) query[i + 4] - flat[o + 4];
      double d5 = (double) query[i + 5] - flat[o + 5];
      double d6 = (double) query[i + 6] - flat[o + 6];
      double d7 = (double) query[i + 7] - flat[o + 7];
      s0 += d0 * d0;
      s1 += d1 * d1;
      s2 += d2 * d2;
      s3 += d3 * d3;
      s4 += d4 * d4;
      s5 += d5 * d5;
      s6 += d6 * d6;
      s7 += d7 * d7;
    }
    for (; i < dimension; i++) {
      double d = (double) query[i] - flat[offset + i];
      s0 += d * d;
    }
    return ((s0 + s1) + (s2 + s3)) + ((s4 + s5) + (s6 + s7));
  }

  /** The dot product of {@code dimension} components of {@code a} and {@code b}, in eight running totals. */
  static double dot(float[] a, int aOffset, float[] b, int bOffset, int dimension) {
    double s0 = 0;
    double s1 = 0;
    double s2 = 0;
    double s3 = 0;
    double s4 = 0;
    double s5 = 0;
    double s6 = 0;
    double s7 = 0;
    int i = 0;
    for (; i + 8 <= dimension; i += 8) {
      int x = aOffset + i;
      int y = bOffset + i;
      s0 += (double) a[x] * b[y];
      s1 += (double) a[x + 1] * b[y + 1];
      s2 += (double) a[x + 2] * b[y + 2];
      s3 += (double) a[x + 3] * b[y + 3];
      s4 += (double) a[x + 4] * b[y + 4];
      s5 += (double) a[x + 5] * b[y + 5];
      s6 += (double) a[x + 6] * b[y + 6];
      s7 += (double) a[x + 7] * b[y + 7];
    }
    for (; i < dimension; i++) {
      s0 += (double) a[aOffset + i] * b[bOffset + i];
    }
    return ((s0 + s1) + (s2 + s3)) + ((s4 + s5) + (s6 + s7));
  }

  /**
   * The ids of the {@code k} smallest distances, ascending by (distance per {@link Float#compare}, id): a max-heap
   * of the best {@code k} seen so far, whose root is the worst of them.
   */
  static int[] smallest(float[] distances, int k) {
    int[] heap = new int[k];
    int size = 0;
    for (int id = 0; id < distances.length; id++) {
      if (size < k) {
        heap[size] = id;
        siftUp(heap, size, distances);
        size++;
      } else if (before(id, heap[0], distances)) {
        heap[0] = id;
        siftDown(heap, size, distances);
      }
    }
    // Drain the max-heap from the back: the root is always the worst remaining.
    int[] result = new int[size];
    for (int i = size - 1; i >= 0; i--) {
      result[i] = heap[0];
      heap[0] = heap[i];
      siftDown(heap, i, distances);
    }
    return result;
  }

  /** Whether {@code a} ranks before {@code b}: smaller distance, then smaller id. */
  private static boolean before(int a, int b, float[] distances) {
    int byDistance = Float.compare(distances[a], distances[b]);
    return byDistance != 0 ? byDistance < 0 : a < b;
  }

  private static void siftUp(int[] heap, int index, float[] distances) {
    int child = index;
    while (child > 0) {
      int parent = (child - 1) >>> 1;
      if (!before(heap[parent], heap[child], distances)) {
        return;
      }
      swap(heap, parent, child);
      child = parent;
    }
  }

  private static void siftDown(int[] heap, int size, float[] distances) {
    int parent = 0;
    while (true) {
      int worst = parent;
      int left = 2 * parent + 1;
      int right = left + 1;
      if (left < size && before(heap[worst], heap[left], distances)) {
        worst = left;
      }
      if (right < size && before(heap[worst], heap[right], distances)) {
        worst = right;
      }
      if (worst == parent) {
        return;
      }
      swap(heap, parent, worst);
      parent = worst;
    }
  }

  private static void swap(int[] heap, int i, int j) {
    int tmp = heap[i];
    heap[i] = heap[j];
    heap[j] = tmp;
  }

  public int numClusters() {
    return numClusters;
  }

  VectorDistanceMetric metric() {
    return metric;
  }
}
