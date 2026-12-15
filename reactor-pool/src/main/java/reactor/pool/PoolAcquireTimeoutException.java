/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.pool;

import java.time.Duration;
import java.util.concurrent.TimeoutException;

/**
 * A specialized {@link TimeoutException} that denotes that a {@link Pool#acquire(Duration)}
 * has timed out. Said {@link Duration} can be obtained via {@link #getAcquireTimeout()}.
 *
 * @author Simon Baslé
 */
public class PoolAcquireTimeoutException extends TimeoutException {

	private final Duration acquireTimeout;

	public PoolAcquireTimeoutException(Duration acquireTimeout) {
		super("Pool#acquire(Duration) has been pending for more than the configured timeout of " + acquireTimeout.toMillis() + "ms");
		this.acquireTimeout = acquireTimeout;
	}

	/**
	 * @return the configured acquire timeout that was just overshot
	 */
	public Duration getAcquireTimeout() {
		return acquireTimeout;
	}
}
