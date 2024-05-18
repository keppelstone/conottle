/*
 * MIT License
 *
 * Copyright (c) 2022 Qingtian Wang
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 */

package conottle;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

import elf4j.Logger;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

class ConottleTest {
    private static final Duration MIN_TASK_DURATION = Duration.ofMillis(100);
    private static final Logger info = Logger.instance().atInfo();

    private static void testExecute(Conottle conottle) {
        try (Conottle toClose = conottle) {
            int clientCount = 2;
            int clientTaskCount = 10;

            List<Future<Void>> futures = new ArrayList<>();
            for (int c = 0; c < clientCount; c++) {
                String clientId = "clientId-" + (c + 1);
                for (int i = 0; i < clientTaskCount; i++) {
                    futures.add(conottle.execute(new Task(clientId + "-task-" + i, MIN_TASK_DURATION), clientId));
                }
            }
            int taskTotal = futures.size();
            assertEquals(clientTaskCount * clientCount, taskTotal);
            int doneCount = 0;
            for (Future<Void> future : futures) {
                if (future.isDone()) {
                    doneCount++;
                }
            }
            assertTrue(doneCount < futures.size());
            info.log("not all of the {} tasks were done immediately", taskTotal);
            info.atDebug().log("{} out of {} are done", doneCount, futures.size());
            for (Future<Void> future : futures) {
                await().until(future::isDone);
            }
            info.log("all of the {} tasks were done eventually", taskTotal);
            await().until(() -> conottle.countActiveExecutors() == 0);
            info.log("no active executor lingers when all tasks complete");
        }
    }

    @Nested
    class execute {
        @Test
        void allDefault() {
            testExecute(Conottle.builder().build());
        }

        @Test
        void customizedMaxActiveClients() {
            testExecute(Conottle.builder().maxClientsInParallel(42).build());
        }

        @Test
        void customizedThrottleLimit() {
            testExecute(Conottle.builder().maxParallelismPerClient(3).build());
        }
    }

    @Nested
    class submit {
        @Test
        void customized() {
            int clientCount = 2;
            int clientTaskCount = 10;
            try (Conottle conottle = Conottle.builder()
                    .maxParallelismPerClient(4)
                    .maxClientsInParallel(100)
                    .build()) {
                int activeExecutorCount = 0;
                List<Future<Task>> futures = new ArrayList<>(); // class Task implements Callable<Task>
                for (int c = 0; c < clientCount; c++) {
                    String clientId = "clientId-" + (c + 1);
                    for (int t = 0; t < clientTaskCount; t++) {
                        futures.add(conottle.submit(new Task(clientId + "-task-" + t, MIN_TASK_DURATION), clientId));
                        activeExecutorCount = Math.max(activeExecutorCount, conottle.countActiveExecutors());
                    }
                }
                assertEquals(clientCount, activeExecutorCount, "should be 1:1 between a client and its executor");
                int taskTotal = futures.size();
                assertEquals(clientTaskCount * clientCount, taskTotal);
                int doneCount = 0;
                for (Future<Task> future : futures) {
                    if (future.isDone()) {
                        doneCount++;
                    }
                }
                info.log("not all of the {} tasks were done immediately", taskTotal);
                info.atDebug().log("{} out of {} tasks were done", doneCount, futures.size());
                assertTrue(doneCount < futures.size());
                for (Future<Task> future : futures) {
                    await().until(future::isDone);
                }
                info.log("all of the {} tasks were done eventually", taskTotal);
                await().until(() -> conottle.countActiveExecutors() == 0);
                info.log("no active executor lingers when all tasks complete");
            }
        }
    }
}
