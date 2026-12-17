/**
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.activemq.command;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.Test;

/**
 * {@link ActiveMQDestination#getDestinationPaths()} computes the paths lazily. A destination instance can be
 * shared by several threads, e.g. the composite advisory topic every connection subscribes to and that an
 * embedded broker parses as the same instance over vm://, so a thread reading the cached paths must never
 * see a partially filled array.
 */
public class ActiveMQDestinationPathsRaceTest {

    private static final int THREADS = 4;
    private static final int ROUNDS = 20000;

    @Test(timeout = 120000)
    public void concurrentFirstCallsSeeCompletePaths() throws Exception {
        final StringBuilder name = new StringBuilder("level0");
        for (int i = 1; i < 64; i++) {
            name.append('.').append("level").append(i);
        }
        final String physicalName = name.toString();

        final AtomicReference<ActiveMQDestination> destination = new AtomicReference<>();
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final CyclicBarrier start = new CyclicBarrier(THREADS + 1);
        final CyclicBarrier end = new CyclicBarrier(THREADS + 1);

        final List<Thread> threads = new ArrayList<>();
        for (int t = 0; t < THREADS; t++) {
            final Thread thread = new Thread(() -> {
                try {
                    for (int round = 0; round < ROUNDS; round++) {
                        start.await(30, TimeUnit.SECONDS);
                        final String[] paths = destination.get().getDestinationPaths();
                        assertEquals(64, paths.length);
                        for (final String path : paths) {
                            assertNotNull("partially filled destination paths", path);
                        }
                        end.await(30, TimeUnit.SECONDS);
                    }
                } catch (final Throwable e) {
                    failure.compareAndSet(null, e);
                    start.reset();
                    end.reset();
                }
            }, "destination-paths-" + t);
            thread.start();
            threads.add(thread);
        }

        try {
            for (int round = 0; round < ROUNDS && failure.get() == null; round++) {
                destination.set(new ActiveMQTopic(physicalName));
                start.await(30, TimeUnit.SECONDS);
                end.await(30, TimeUnit.SECONDS);
            }
        } catch (final Exception e) {
            failure.compareAndSet(null, e);
        } finally {
            for (final Thread thread : threads) {
                thread.interrupt();
                thread.join(TimeUnit.SECONDS.toMillis(30));
            }
        }

        if (failure.get() != null) {
            throw new AssertionError("concurrent getDestinationPaths() failed", failure.get());
        }
    }
}
