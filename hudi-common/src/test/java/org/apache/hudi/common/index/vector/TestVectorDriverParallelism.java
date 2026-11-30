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

import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * An exception from the parallel body reaches the caller as the body threw it, as it does on the inline path:
 * not the copies {@code ForkJoinTask.join} makes when a task fails on another thread.
 */
class TestVectorDriverParallelism {

  private static final int PARALLEL = 1;
  private static final int COUNT = 10_000;

  @Test
  void runtimeExceptionArrivesUnwrapped() {
    IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
        () -> VectorDriverParallelism.forEachIndex(COUNT, PARALLEL, i -> {
          if (i == 7_777) {
            throw new IllegalArgumentException("Vector dimension mismatch: 3 vs 4");
          }
        }));
    assertEquals("Vector dimension mismatch: 3 vs 4", thrown.getMessage());
    assertNull(thrown.getCause());
  }

  @Test
  void anErrorArrivesUnwrapped() {
    AssertionError thrown = assertThrows(AssertionError.class,
        () -> VectorDriverParallelism.forEachIndex(COUNT, PARALLEL, i -> {
          if (i == 4_321) {
            throw new AssertionError("body failed");
          }
        }));
    assertEquals("body failed", thrown.getMessage());
  }

  /** A class with no (Throwable) constructor is copied without a message; the original still arrives. */
  @Test
  void nullPointerExceptionArrivesUnwrapped() {
    NullPointerException thrown = assertThrows(NullPointerException.class,
        () -> VectorDriverParallelism.forEachIndex(COUNT, PARALLEL, i -> {
          if (i == 5_555) {
            throw new NullPointerException("centroid 5555 is null");
          }
        }));
    assertEquals("centroid 5555 is null", thrown.getMessage());
    assertNull(thrown.getCause());
  }

  /** A same-class cause the body chose to attach is the body's own and is kept. */
  @Test
  void theBodysOwnSameClassCauseIsKept() {
    IllegalStateException inner = new IllegalStateException("inner");
    IllegalStateException thrown = assertThrows(IllegalStateException.class,
        () -> VectorDriverParallelism.forEachIndex(COUNT, PARALLEL, i -> {
          if (i == 9_000) {
            throw new IllegalStateException("outer", inner);
          }
        }));
    assertEquals("outer", thrown.getMessage());
    assertSame(inner, thrown.getCause());
  }

  /** End to end: a probe of a large index with a mis-sized query fails with the metric's own message. */
  @Test
  void probeFailsWithTheMetricsOwnMessage() {
    Random random = new Random(9);
    float[][] centroids = new float[VectorIndexPruner.MIN_CENTROIDS_FOR_PARALLEL + 10][4];
    for (float[] centroid : centroids) {
      for (int i = 0; i < centroid.length; i++) {
        centroid[i] = (float) random.nextGaussian();
      }
    }
    VectorIndexPruner pruner = new VectorIndexPruner(centroids, VectorDistanceMetric.L2);
    IllegalArgumentException parallel = assertThrows(IllegalArgumentException.class,
        () -> pruner.findTopClusters(new float[3], 8));
    IllegalArgumentException inline = assertThrows(IllegalArgumentException.class,
        () -> VectorDistanceMetric.L2.compute(new float[3], centroids[0]));
    assertEquals(inline.getMessage(), parallel.getMessage());
  }
}
