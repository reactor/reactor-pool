/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.pool;

/**
 * A No-Op {@link PoolMetricsRecorder} that can be used as a default if instrumentation is not desired.
 *
 * @author Simon Baslé
 * @author Violeta Georgieva
 */
final class NoOpPoolMetricsRecorder implements PoolMetricsRecorder {

    static final NoOpPoolMetricsRecorder INSTANCE = new NoOpPoolMetricsRecorder();

    NoOpPoolMetricsRecorder() {

    }

    @Override
    public void recordAllocationSuccessAndLatency(long latencyMs) {

    }

    @Override
    public void recordAllocationFailureAndLatency(long latencyMs) {

    }

    @Override
    public void recordResetLatency(long latencyMs) {

    }

    @Override
    public void recordDestroyLatency(long latencyMs) {

    }

    @Override
    public void recordRecycled() {

    }

    @Override
    public void recordIdleTime(long millisecondsIdle) {

    }

    @Override
    public void recordLifetimeDuration(long millisecondsSinceAllocation) {

    }

    @Override
    public void recordSlowPath() {

    }

    @Override
    public void recordFastPath() {

    }

    @Override
    public void recordPendingSuccessAndLatency(long latencyMs) {

    }

    @Override
    public void recordPendingFailureAndLatency(long latencyMs) {

    }
}
