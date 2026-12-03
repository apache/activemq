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
package org.apache.activemq.ra;

import java.util.concurrent.RejectedExecutionException;
import java.util.function.Consumer;

import jakarta.resource.spi.work.RetryableWorkRejectedException;
import jakarta.resource.spi.work.Work;
import jakarta.resource.spi.work.WorkAdapter;
import jakarta.resource.spi.work.WorkContextErrorCodes;
import jakarta.resource.spi.work.WorkEvent;
import jakarta.resource.spi.work.WorkException;
import jakarta.resource.spi.work.WorkManager;
import jakarta.resource.spi.work.WorkRejectedException;

// One listener per submission, not per Work instance: retries can reuse the same Work.
final class WorkSubmission extends WorkAdapter {
    private final Consumer<WorkException> onRejection;

    // Guarded by this listener's monitor.
    private boolean submitting = true;
    private boolean rejected;
    private WorkException earlyRejection;

    private WorkSubmission(Consumer<WorkException> onRejection) {
        this.onRejection = onRejection;
    }

    static boolean isRetryable(Exception failure) {
        if (failure instanceof RejectedExecutionException || failure instanceof RetryableWorkRejectedException) {
            return true;
        }
        if (!(failure instanceof WorkRejectedException rejection)) {
            return false;
        }
        if (rejection.getCause() instanceof RejectedExecutionException) {
            return true;
        }

        // Containers also report saturation as a plain WorkRejectedException. Retry unless
        // the container identifies an internal error or a context that resubmission cannot fix.
        String code = rejection.getErrorCode();
        return !WorkException.INTERNAL.equals(code)
                && !WorkException.TX_CONCURRENT_WORK_DISALLOWED.equals(code)
                && !WorkException.TX_RECREATE_FAILED.equals(code)
                && !WorkContextErrorCodes.CONTEXT_SETUP_FAILED.equals(code)
                && !WorkContextErrorCodes.CONTEXT_SETUP_UNSUPPORTED.equals(code)
                && !WorkContextErrorCodes.DUPLICATE_CONTEXTS.equals(code)
                && !WorkContextErrorCodes.UNSUPPORTED_CONTEXT_TYPE.equals(code);
    }

    static void schedule(WorkManager manager, Work work, Consumer<WorkException> onRejection) throws WorkException {
        WorkSubmission listener = new WorkSubmission(onRejection);
        try {
            manager.scheduleWork(work, WorkManager.INDEFINITE, null, listener);
        } catch (WorkException | RejectedExecutionException failure) {
            // A manager may both report and throw the same submission rejection.
            synchronized (listener) {
                listener.rejected = true;
            }
            throw failure;
        }
        synchronized (listener) {
            listener.submitting = false;
            if (listener.earlyRejection != null) {
                throw listener.earlyRejection;
            }
        }
    }

    @Override
    public void workRejected(WorkEvent event) {
        WorkException failure = event.getException();
        if (failure == null) {
            failure = new WorkRejectedException("WorkManager rejected work");
        }
        synchronized (this) {
            if (rejected) {
                return;
            }
            rejected = true;
            if (submitting) {
                // Leave recovery to the submitting thread until we know whether scheduleWork throws.
                earlyRejection = failure;
                return;
            }
        }
        // Recovery can take endpoint or pool locks; invoke it outside the listener monitor.
        onRejection.accept(failure);
    }
}
