/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.pool;

/**
 * A {@link RuntimeException} that rejects a {@link Pool#acquire()} operation due to too
 * many similar operations being in a pending state waiting for resources to be released.
 * The configured maximum pending size for the {@link Pool} can be obtained by calling
 * {@link #getAcquirePendingLimit()}.
 *
 * @author Simon Baslé
 */
public class PoolAcquirePendingLimitException extends RuntimeException {

	private final int maxPending;

	public PoolAcquirePendingLimitException(int maxPending) {
		super("Pending acquire queue has reached its maximum size of " + maxPending);
		this.maxPending = maxPending;
	}

	public PoolAcquirePendingLimitException(int maxPending, String message) {
		super(message);
		this.maxPending = maxPending;
	}

	/**
	 * @return the configured maximum pending size for the {@link Pool}
	 */
	public int getAcquirePendingLimit() {
		return this.maxPending;
	}
}
