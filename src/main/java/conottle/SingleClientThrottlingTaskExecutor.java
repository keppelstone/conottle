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

import coco4j.Semaphores;
import coco4j.Tasks;
import java.util.concurrent.*;
import lombok.NonNull;
import lombok.ToString;

@ToString
final class SingleClientThrottlingTaskExecutor {
    private final int maxParallelism;
    private final Semaphore clientParallelismThrottle;
    private final ExecutorService workerExecutor;
    private final ExecutorService adminExecutor;

    public SingleClientThrottlingTaskExecutor(
            int maxParallelismPerClient, ExecutorService workerExecutor, ExecutorService adminExecutor) {
        this.maxParallelism = maxParallelismPerClient;
        this.clientParallelismThrottle = new Semaphore(maxParallelismPerClient);
        this.workerExecutor = workerExecutor;
        this.adminExecutor = adminExecutor;
    }

    public boolean hasMoreWork() {
        return clientParallelismThrottle.availablePermits() < maxParallelism;
    }

    public @NonNull <V> CompletableFuture<V> submit(Callable<V> task) {
        Semaphores.acquireInterruptiblyUnchecked(clientParallelismThrottle);
        return CompletableFuture.supplyAsync(Tasks.asSupplierUnchecked(task), workerExecutor)
                .whenCompleteAsync((r, e) -> clientParallelismThrottle.release(), adminExecutor);
    }
}
