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

import coco4j.DefensiveFuture;
import coco4j.Semaphores;
import elf4j.Logger;
import java.util.concurrent.*;
import javax.annotation.concurrent.ThreadSafe;
import lombok.Builder;
import lombok.Data;
import lombok.NonNull;
import lombok.ToString;

/** Provides throttling on concurrent tasks per client, and on total number of clients serviced concurrently. */
@ThreadSafe
@ToString
public final class Conottle implements ClientTaskExecutor, AutoCloseable {
    private static final Logger logger = Logger.instance();
    private static final int DEFAULT_MAX = Math.max(16, Runtime.getRuntime().availableProcessors());
    private static final int ADMIN_WORKER_PARALLELISM =
            Math.max(1, Runtime.getRuntime().availableProcessors() / 2);
    private final ExecutorService adminExecutorService = Executors.newWorkStealingPool(ADMIN_WORKER_PARALLELISM);

    private final ConcurrentMap<Object, SingleClientThrottlingTaskExecutor> activeThrottlingExecutors;
    private final Semaphore clientTotalThrottle;
    private final int maxParallelismPerClient;
    private final ExecutorService workerExecutorService;

    @Builder
    private Conottle(int maxClientsPermitted, int maxParallelismPerClient, ExecutorService workerExecutorService) {
        this.activeThrottlingExecutors = new ConcurrentHashMap<>(requireNonNegativeOrThrow(maxClientsPermitted));
        this.clientTotalThrottle = new Semaphore(requireNonNegativeOrThrow(maxClientsPermitted));
        this.maxParallelismPerClient = requireNonNegativeOrThrow(maxParallelismPerClient);
        this.workerExecutorService =
                workerExecutorService == null ? Executors.newWorkStealingPool(DEFAULT_MAX) : workerExecutorService;
    }

    private static int requireNonNegativeOrThrow(int value) {
        if (value < 0) {
            throw new IllegalArgumentException("Negative value is not allowed: " + value);
        }
        if (value == 0) {
            logger.atDebug().log("Using default value: {}", DEFAULT_MAX);
            return DEFAULT_MAX;
        }
        return value;
    }

    @Override
    @NonNull
    public Future<Void> execute(@NonNull Runnable command, @NonNull Object clientId) {
        return submit(Executors.callable(command, null), clientId);
    }

    @Override
    @NonNull
    public <V> Future<V> submit(@NonNull Callable<V> task, @NonNull Object clientId) {
        CompletableFutureHolder<V> taskCompletableFutureHolder = new CompletableFutureHolder<>();
        activeThrottlingExecutors.compute(clientId, (k, presentExecutor) -> {
            SingleClientThrottlingTaskExecutor executor =
                    (presentExecutor == null) ? checkOutSingleClientExecutor() : presentExecutor;
            taskCompletableFutureHolder.setCompletableFuture(executor.submit(task));
            return executor;
        });
        CompletableFuture<V> taskCompletableFuture = taskCompletableFutureHolder.getCompletableFuture();
        CompletableFuture<V> copy = taskCompletableFuture.thenApply(r -> r);
        taskCompletableFuture.whenCompleteAsync(
                (r, e) -> activeThrottlingExecutors.computeIfPresent(clientId, (k, checkedExecutor) -> {
                    if (checkedExecutor.hasMoreWork()) {
                        return checkedExecutor;
                    }
                    checkInSingleClientExecutor();
                    return null;
                }),
                adminExecutorService);
        return new DefensiveFuture<>(copy);
    }

    @Override
    public void close() {
        workerExecutorService.shutdown();
        await().forever().until(workerExecutorService::isTerminated);
        adminExecutorService.shutdown();
    }

    int countActiveExecutors() {
        return activeThrottlingExecutors.size();
    }

    private @NonNull SingleClientThrottlingTaskExecutor checkOutSingleClientExecutor() {
        Semaphores.acquireInterruptiblyUnchecked(clientTotalThrottle);
        return new SingleClientThrottlingTaskExecutor(maxParallelismPerClient, workerExecutorService);
    }

    private void checkInSingleClientExecutor() {
        clientTotalThrottle.release();
    }

    @Data
    private static final class CompletableFutureHolder<V> {
        private CompletableFuture<V> completableFuture;
    }
}
