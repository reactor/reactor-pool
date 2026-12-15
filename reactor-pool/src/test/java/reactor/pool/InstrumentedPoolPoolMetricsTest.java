/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.pool;

import java.time.Duration;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class InstrumentedPoolPoolMetricsTest {

	@Test
	void testIsInactiveForMoreThan() {
		InstrumentedPool.PoolMetrics metrics = new TestPool(2);

		assertThat(metrics.isInactiveForMoreThan(Duration.ofMillis(1999))).isTrue();
		assertThat(metrics.isInactiveForMoreThan(Duration.ofSeconds(2))).isTrue();
		
		assertThat(metrics.isInactiveForMoreThan(Duration.ofMillis(2001))).isFalse();
		assertThat(metrics.isInactiveForMoreThan(Duration.ofSeconds(3))).isFalse();
	}

	static class TestPool implements InstrumentedPool.PoolMetrics {

		final long inactiveSeconds;

		TestPool(long inactiveSeconds) {
			this.inactiveSeconds = inactiveSeconds;
		}

		@Override
		public int acquiredSize() {
			return 0;
		}

		@Override
		public int allocatedSize() {
			return 0;
		}

		@Override
		public int idleSize() {
			return 0;
		}

		@Override
		public int pendingAcquireSize() {
			return 0;
		}

		@Override
		public long secondsSinceLastInteraction() {
			return inactiveSeconds;
		}

		@Override
		public int getMaxAllocatedSize() {
			return 0;
		}

		@Override
		public int getMaxPendingAcquireSize() {
			return 0;
		}
	}
}
