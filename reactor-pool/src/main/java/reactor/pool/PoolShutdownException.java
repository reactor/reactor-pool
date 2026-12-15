/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.pool;

/**
 * A {@link RuntimeException} that denotes that a {@link Pool} has been
 * {@link Pool#dispose() disposed}.
 *
 * @author Simon Baslé
 */
public class PoolShutdownException extends RuntimeException {

	public PoolShutdownException() {
		super("Pool has been shut down");
	}

	public PoolShutdownException(String reason) {
		super(reason);
	}

}
