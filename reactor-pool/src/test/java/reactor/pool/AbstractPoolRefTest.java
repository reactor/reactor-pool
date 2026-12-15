/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.pool;

import java.time.Clock;
import java.time.Instant;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import reactor.core.publisher.Mono;

import static org.assertj.core.api.Assertions.assertThat;

class AbstractPoolRefTest {

	private static final class NaiveRef<T> extends AbstractPool.AbstractPooledRef<T> {

		NaiveRef(T poolable, PoolMetricsRecorder metricsRecorder, Clock clock) {
			super(poolable, metricsRecorder, clock, 0L);
		}

		NaiveRef(AbstractPool.AbstractPooledRef<T> oldRef) {
			super(oldRef);
		}

		@Override
		public Mono<Void> release() {
			return Mono.empty();
		}

		@Override
		public Mono<Void> invalidate() {
			return Mono.empty();
		}
	}

	protected TestUtils.VirtualClock clock;
	protected TestUtils.InMemoryPoolMetrics poolMetrics;

	@BeforeEach
	void init() {
		//we need to differentiate with 0 sometimes
		clock = new TestUtils.VirtualClock(Instant.ofEpochMilli(1));
		poolMetrics = new TestUtils.InMemoryPoolMetrics(clock);
	}

	@Test
	void initialTimestamps() {
		NaiveRef<String> ref = new NaiveRef<>("foo", poolMetrics, clock);

		assertThat(ref.allocationTimestamp()).as("allocation timestamp").isOne();
		assertThat(ref.releaseTimestamp()).as("release timestamp").isOne();
	}

	@Test
	void releaseTimestampWhenAcquired() {
		NaiveRef<String> ref = new NaiveRef<>("foo", poolMetrics, clock);

		clock.setTimeTo(10);
		ref.markAcquired();
		clock.setTimeTo(15);

		assertThat(ref.allocationTimestamp()).as("allocation timestamp").isOne();
		assertThat(ref.releaseTimestamp()).as("release timestamp").isZero();
		assertThat(ref.idleTime()).as("idle time").isZero();
	}

	@Test
	void releaseTimestampWhenNeverAcquired() {
		NaiveRef<String> ref = new NaiveRef<>("foo", poolMetrics, clock);
		clock.setTimeTo(15);

		assertThat(ref.allocationTimestamp()).as("allocation timestamp").isOne();
		assertThat(ref.releaseTimestamp()).as("release timestamp").isOne();
		assertThat(ref.idleTime()).as("idleTime vs lifeTime").isSameAs(ref.lifeTime());
	}

	@Test
	void releaseTimeTracking() {
		NaiveRef<String> ref = new NaiveRef<>("foo", poolMetrics, clock);
		ref.markAcquired();
		clock.setTimeTo(10);
		ref.markReleased();
		clock.setTimeTo(15);

		assertThat(ref.allocationTimestamp()).as("allocation timestamp").isOne();
		assertThat(ref.releaseTimestamp()).as("release timestamp").isEqualTo(10);
		assertThat(ref.idleTime()).as("idle time").isEqualTo(5); //clock now at 15, released at 10
	}

}