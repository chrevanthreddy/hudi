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

import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ForkJoinWorkerThread;
import java.util.function.IntConsumer;
import java.util.stream.IntStream;

/**
 * Runs the planner's per-element driver work -- the distance to every centroid -- across the driver's cores.
 * Each element is computed by exactly the code that ran serially before, so results
 * are bit-identical; only the elements run concurrently.
 *
 * <p>A dedicated pool rather than the JVM-wide common pool, so concurrent searches do not queue behind (or
 * starve) unrelated work that uses the common pool. Its threads are daemons and it is created on first use.
 */
final class VectorDriverParallelism {

  private static final int PARALLELISM = Math.max(1, Runtime.getRuntime().availableProcessors());
  private static volatile ForkJoinPool pool;

  private VectorDriverParallelism() {
  }

  /**
   * Calls {@code body} for every index in {@code [0, count)}: inline below {@code minCountForParallel} or on a
   * single-core host, else across the pool. Returns once every index is done. An exception from {@code body}
   * reaches the caller as {@code body} threw it, whichever thread it was thrown on.
   */
  static void forEachIndex(int count, int minCountForParallel, IntConsumer body) {
    if (count < minCountForParallel || PARALLELISM == 1) {
      for (int i = 0; i < count; i++) {
        body.accept(i);
      }
      return;
    }
    // A parallel stream started from inside a ForkJoinPool task runs in that pool.
    try {
      pool().submit(() -> IntStream.range(0, count).parallel().forEach(body)).join();
    } catch (RuntimeException e) {
      throw thrownByBody(e);
    } catch (Error e) {
      throw thrownByBody(e);
    }
  }

  /**
   * What {@code body} threw. When a task fails on another thread, {@code ForkJoinTask.join} rethrows a new
   * exception of the same class whose cause is the original -- once for the submitted task and possibly again
   * for the stream's own join. Its message is the original's {@code toString()} when the class has a
   * {@code (Throwable)} constructor (so a dimension mismatch would read
   * {@code "java.lang.IllegalArgumentException: ... mismatch"}), else none (e.g. {@code NullPointerException},
   * {@code AssertionError}). Only those copies are unwrapped: a same-class cause under any other message is the
   * body's own and is kept.
   */
  static <T extends Throwable> T thrownByBody(T thrown) {
    Throwable current = thrown;
    Throwable cause = current.getCause();
    while (cause != null && cause.getClass() == current.getClass()
        && (current.getMessage() == null || String.valueOf(cause).equals(current.getMessage()))) {
      current = cause;
      cause = current.getCause();
    }
    @SuppressWarnings("unchecked")
    T original = (T) current;
    return original;
  }

  private static ForkJoinPool pool() {
    ForkJoinPool current = pool;
    if (current == null) {
      synchronized (VectorDriverParallelism.class) {
        current = pool;
        if (current == null) {
          current = new ForkJoinPool(PARALLELISM, VectorDriverParallelism::newThread, null, false);
          pool = current;
        }
      }
    }
    return current;
  }

  private static ForkJoinWorkerThread newThread(ForkJoinPool owner) {
    ForkJoinWorkerThread thread = ForkJoinPool.defaultForkJoinWorkerThreadFactory.newThread(owner);
    thread.setName("hudi-vector-driver-" + thread.getPoolIndex());
    thread.setDaemon(true);
    return thread;
  }
}
