/*
 * Copyright (c) 2018-2026 VMware Inc. or its affiliates, All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package reactor.pool;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Deque;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import java.util.function.BiPredicate;
import java.util.function.Function;

import org.jspecify.annotations.Nullable;
import org.reactivestreams.Publisher;
import org.reactivestreams.Subscription;

import reactor.core.CoreSubscriber;
import reactor.core.Disposable;
import reactor.core.Disposables;
import reactor.core.Exceptions;
import reactor.core.Scannable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Operators;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;
import reactor.util.Loggers;

/**
 * The {@link SimpleDequePool} is based on {@link Deque} for idle resources and pending {@link Pool#acquire()} Monos,
 * allowing both to be ordered either LIFO or FIFO.
 * It uses non-blocking drain loops to deliver resources to borrowers, which means that a resource could
 * be handed off on any of the following {@link Thread threads}:
 * <ul>
 *     <li>any thread on which a resource was last allocated</li>
 *     <li>any thread on which a resource was recently released</li>
 *     <li>any thread on which an {@link Pool#acquire()} {@link Mono} was subscribed</li>
 * </ul>
 * For a more deterministic approach, the {@link PoolBuilder#acquisitionScheduler(Scheduler)} property of the builder can be used.
 *
 * @author Simon Baslé
 */
public class SimpleDequePool<POOLABLE> extends AbstractPool<POOLABLE> {

	@SuppressWarnings("rawtypes")
	private static final ConcurrentLinkedDeque TERMINATED = new ConcurrentLinkedDeque();

	final boolean idleResourceLeastRecentlyUsed;

	volatile @Nullable Deque<QueuePooledRef<POOLABLE>> idleResources;
	@SuppressWarnings("rawtypes")
	protected static final AtomicReferenceFieldUpdater<SimpleDequePool, @Nullable Deque> IDLE_RESOURCES =
			AtomicReferenceFieldUpdater.newUpdater(SimpleDequePool.class, Deque.class, "idleResources");

	volatile             int                                        acquired;
	@SuppressWarnings("rawtypes")
	private static final AtomicIntegerFieldUpdater<SimpleDequePool> ACQUIRED =
			AtomicIntegerFieldUpdater.newUpdater(SimpleDequePool.class, "acquired");

	//TODO rework into a STATE that uses 31 bits for wip guard and 1 bit for TERMINATED, make queues final and not volatile
	volatile             int                                        wip;
	@SuppressWarnings("rawtypes")
	private static final AtomicIntegerFieldUpdater<SimpleDequePool> WIP =
			AtomicIntegerFieldUpdater.newUpdater(SimpleDequePool.class, "wip");

	volatile             ConcurrentLinkedDeque<Borrower<POOLABLE>> pending;
	@SuppressWarnings("rawtypes")
	private static final AtomicReferenceFieldUpdater<SimpleDequePool, ConcurrentLinkedDeque> PENDING =
			AtomicReferenceFieldUpdater.newUpdater(SimpleDequePool.class, ConcurrentLinkedDeque.class, "pending");

	volatile int pendingSize;
	@SuppressWarnings("rawtypes")
	private static final AtomicIntegerFieldUpdater<SimpleDequePool> PENDING_SIZE =
		AtomicIntegerFieldUpdater.newUpdater(SimpleDequePool.class, "pendingSize");

	volatile int idleSize;
	@SuppressWarnings("rawtypes")
	private static final AtomicIntegerFieldUpdater<SimpleDequePool> IDLE_SIZE =
		AtomicIntegerFieldUpdater.newUpdater(SimpleDequePool.class, "idleSize");

	@Nullable Disposable evictionTask;

	volatile @Nullable Disposable healthCheckTask;

	/**
	 * Refs taken out of {@link #idleResources} for a background health check, mapped to that {@link HealthCheck},
	 * from the moment they are taken out until they are back in the idle deque or destroyed. Each check resolves on
	 * its own: a stalled check only occupies its own slot out of {@link PoolConfig#healthCheckParallelism()}. See
	 * {@link HealthCheck} for who owns the ref at each step.
	 */
	final ConcurrentHashMap<QueuePooledRef<POOLABLE>, HealthCheck> healthChecksInFlight = new ConcurrentHashMap<>();

	/**
	 * Health checks that resolved healthy, waiting for {@link #drainLoop()} to put their ref back in
	 * {@link #idleResources} at its place in the reuse order (which needs {@link #WIP}). Each stays in
	 * {@link #healthChecksInFlight} until then, which is where {@link #disposeLater()} finds it: a check here that
	 * disposeLater() claimed in the meantime is skipped.
	 */
	final ConcurrentLinkedQueue<HealthCheck> healthCheckedReturns = new ConcurrentLinkedQueue<>();

	/**
	 * Sections of work in progress that hold resources outside of what {@link #disposeLater()} looks at, which
	 * disposeLater() waits for (see {@link #beginHandoff()}).
	 */
	final Set<Sinks.Empty<Void>> pendingHandoffs = ConcurrentHashMap.newKeySet();

	/**
	 * Last {@link QueuePooledRef#idleOrder} stamped by {@link #stampIdleOrder(Deque)}. Only accessed while holding
	 * {@link #WIP}.
	 */
	long idleOrderSequence;

	/**
	 * Source of {@link QueuePooledRef#healthCheckOrder}, so health check candidates are picked least recently
	 * checked first, independently of the reuse order. Only accessed while holding {@link #WIP}.
	 */
	long healthCheckSequence;

	SimpleDequePool(PoolConfig<POOLABLE> poolConfig) {
		super(poolConfig, Loggers.getLogger(SimpleDequePool.class));
		this.idleResourceLeastRecentlyUsed = poolConfig.reuseIdleResourcesInLruOrder();
		this.pending = new ConcurrentLinkedDeque<>(); //unbounded
		this.idleResources = new ConcurrentLinkedDeque<>();
		recordInteractionTimestamp();

		scheduleEviction();
		scheduleHealthCheck();
	}

	@Override
	public Mono<PooledRef<POOLABLE>> acquire() {
		return new QueueBorrowerMono<>(this,
				Duration.ZERO); //the mono is unknown to the pool until requested
	}

	@Override
	public Mono<PooledRef<POOLABLE>> acquire(Duration timeout) {
		return new QueueBorrowerMono<>(this,
				timeout); //the mono is unknown to the pool until requested
	}

	@Override
	public int acquiredSize() {
		return acquired;
	}


	void scheduleEviction() {
		if (!poolConfig.evictInBackgroundInterval().isZero()) {
			long nanosEvictionInterval = poolConfig.evictInBackgroundInterval().toNanos();
			this.evictionTask = poolConfig.evictInBackgroundScheduler().schedule(this::evictInBackground, nanosEvictionInterval, TimeUnit.NANOSECONDS);
		}
		else {
			this.evictionTask = Disposables.disposed();
		}
	}

	void evictInBackground() {
		@SuppressWarnings("unchecked")
		Queue<QueuePooledRef<POOLABLE>> e = IDLE_RESOURCES.get(this);
		if (e == null) {
			//no need to schedule the task again, pool has been disposed
			return;
		}

		if (WIP.getAndIncrement(this) == 0) {
			if (pendingSize == 0) {
				BiPredicate<POOLABLE, PooledRefMetadata> evictionPredicate = poolConfig.evictionPredicate();
				//only one evictInBackground can enter here, and it won vs `drain` calls
				//let's "purge" the pool
				Iterator<QueuePooledRef<POOLABLE>> iterator = e.iterator();
				while (iterator.hasNext()) {
					QueuePooledRef<POOLABLE> pooledRef = iterator.next();
					if (evictionPredicate.test(pooledRef.poolable, pooledRef)) {
						//note that usually a manually released ref will put a new ref in the queue, so we expect refs to be pristine here
						if (pooledRef.markDestroy()) {
							recordInteractionTimestamp();
							iterator.remove();
							decrementIdle();
							destroyPoolable(pooledRef).subscribe(v -> {},
									destroyError -> this.logger.warn("Error while destroying resource in background eviction:", destroyError));
						}
					}
				}
			}
			//at the end if there are racing drain calls, go into the drainLoop
			if (WIP.decrementAndGet(this) > 0) {
				drainLoop();
			}
		}
		//schedule the next iteration
		scheduleEviction();
	}

	void scheduleHealthCheck() {
		if (isDisposed()) {
			return;
		}
		if (!poolConfig.healthCheckInBackgroundInterval().isZero()) {
			long nanosHealthCheckInterval = poolConfig.healthCheckInBackgroundInterval().toNanos();
			Disposable task = poolConfig.healthCheckInBackgroundScheduler().schedule(this::healthCheckInBackground, nanosHealthCheckInterval, TimeUnit.NANOSECONDS);
			this.healthCheckTask = task;
			//disposeLater() may have run since the check above, and disposed the previous task rather than this one:
			//isDisposed() is a one-way transition, so checking it again after publishing the task reliably catches that
			if (isDisposed()) {
				task.dispose();
			}
		}
		else {
			this.healthCheckTask = Disposables.disposed();
		}
	}

	void healthCheckInBackground() {
		@SuppressWarnings("unchecked")
		Deque<QueuePooledRef<POOLABLE>> e = IDLE_RESOURCES.get(this);
		if (e == null) {
			//no need to schedule the task again, pool has been disposed
			return;
		}

		//back off if there's pool activity, so as to not compete with drainLoop for idle resources
		if (pendingSize == 0) {
			List<QueuePooledRef<POOLABLE>> candidates = pollHealthCheckCandidates(e);
			if (!candidates.isEmpty()) {
				startHealthChecks(candidates);
			}
		}
		scheduleHealthCheck();
	}

	/**
	 * Take idle resources out of {@code e} for checking, least recently health checked first (oldest in the idle
	 * order first among equals), so that successive ticks rotate through the whole idle set regardless of the reuse
	 * order. Only tops up to {@link PoolConfig#healthCheckParallelism()}: checks still in flight from previous ticks
	 * (eg. one that never resolves) keep their slot, but don't prevent the free slots from checking other resources.
	 * <p>
	 * Selection happens under the same {@link #WIP} guard evictInBackground/drainLoop use, so a ref can't be taken
	 * here at the same time eviction's iterator is destroying it, and two ticks can't both see the same free slots.
	 * Mirrors evictInBackground's contended-WIP handling: takes nothing (back off until the next tick) rather than
	 * wait.
	 */
	List<QueuePooledRef<POOLABLE>> pollHealthCheckCandidates(Deque<QueuePooledRef<POOLABLE>> e) {
		if (WIP.getAndIncrement(this) != 0) {
			return Collections.emptyList();
		}
		int max = poolConfig.healthCheckParallelism() - healthChecksInFlight.size();
		List<QueuePooledRef<POOLABLE>> candidates = new ArrayList<>(Math.max(max, 0));
		List<QueuePooledRef<POOLABLE>> idle = max > 0 ? stampIdleOrder(e) : Collections.emptyList();
		if (!idle.isEmpty()) {
			idle.sort(Comparator.<QueuePooledRef<POOLABLE>>comparingLong(ref -> ref.healthCheckOrder)
			                    .thenComparingLong(ref -> ref.idleOrder));
			for (QueuePooledRef<POOLABLE> ref : idle) {
				if (candidates.size() == max) {
					break;
				}
				//register before taking the ref out of the deque: disposeLater() drains the deque before it looks at
				//healthChecksInFlight, so the ref is always in a place where disposeLater() will find it
				HealthCheck check = new HealthCheck(ref);
				healthChecksInFlight.put(ref, check);
				if (e.removeFirstOccurrence(ref)) {
					decrementIdle();
					ref.healthCheckOrder = ++healthCheckSequence;
					candidates.add(ref);
				}
				else {
					//only fails if disposeLater() concurrently drained the deque, in which case it destroys the ref
					check.abandon();
				}
			}
		}
		if (WIP.decrementAndGet(this) > 0) {
			drainLoop();
		}
		return candidates;
	}

	/**
	 * Stamp {@link QueuePooledRef#idleOrder} on the refs of {@code e} that don't have one yet, following the deque's
	 * actual order, and return a snapshot of the deque. Must be called while holding {@link #WIP}.
	 * <p>
	 * Stamps are assigned here rather than when a ref is created, because a release can create its ref and then
	 * be delayed before appending it: only the deque itself knows the order resources really entered it. Refs that
	 * were stamped by an earlier pass keep their stamp, and refs without one were appended after that pass, so
	 * they are all behind the stamped ones and get increasing stamps in the order this pass finds them.
	 */
	List<QueuePooledRef<POOLABLE>> stampIdleOrder(Deque<QueuePooledRef<POOLABLE>> e) {
		List<QueuePooledRef<POOLABLE>> idle = new ArrayList<>();
		for (QueuePooledRef<POOLABLE> ref : e) {
			if (ref.idleOrder == 0) {
				ref.idleOrder = ++idleOrderSequence;
			}
			idle.add(ref);
		}
		return idle;
	}

	/**
	 * Start the checks of {@code candidates}, which {@link #pollHealthCheckCandidates(Deque)} registered in
	 * {@link #healthChecksInFlight}.
	 */
	void startHealthChecks(List<QueuePooledRef<POOLABLE>> candidates) {
		for (QueuePooledRef<POOLABLE> ref : candidates) {
			//still this tick's check: it can't be reinserted (and the ref registered again) before it was started
			HealthCheck check = healthChecksInFlight.get(ref);
			if (check != null) {
				check.start();
			}
		}
	}

	static final int HC_SUBSCRIBING         = 0;
	static final int HC_RUNNING             = 1;
	static final int HC_RESOLVED_HEALTHY    = 2;
	static final int HC_RESOLVED_UNHEALTHY  = 3;
	static final int HC_DISPOSE_REQUESTED   = 4;
	static final int HC_HEALTHY             = 5;
	static final int HC_CLAIMED             = 6;

	/**
	 * One background health check of {@link #ref}. Its {@link #state} decides who owns the ref, and every transition
	 * is a CAS on this check only, so a check can never act on the ref of a later check of the same resource:
	 * <ul>
	 *     <li>{@code SUBSCRIBING}: {@link #start()} is subscribing the check, and owns the ref until subscribe()
	 *     returns. A result arriving meanwhile is only recorded ({@code RESOLVED_HEALTHY}/{@code RESOLVED_UNHEALTHY})
	 *     for start() to act on, and {@link #disposeLater()} only requests disposal ({@code DISPOSE_REQUESTED}) for
	 *     start() to cancel the check and destroy the ref, then report to {@link #disposed}. So the ref is never
	 *     reoffered or destroyed while the check is being set up.</li>
	 *     <li>{@code RUNNING}: subscribed, waiting for the result. The result, or disposeLater() (which cancels the
	 *     check), claims the ref.</li>
	 *     <li>{@code HEALTHY}: the check passed, waiting in {@link #healthCheckedReturns} for drainLoop, or
	 *     disposeLater(), to claim the ref.</li>
	 *     <li>{@code CLAIMED}: the ref is owned by whoever made this transition, and this check is out of
	 *     {@link #healthChecksInFlight}.</li>
	 * </ul>
	 */
	final class HealthCheck {

		final QueuePooledRef<POOLABLE> ref;
		final AtomicInteger state = new AtomicInteger(HC_SUBSCRIBING);
		final Sinks.Empty<Void> disposed = Sinks.empty();

		volatile @Nullable Disposable subscription;

		HealthCheck(QueuePooledRef<POOLABLE> ref) {
			this.ref = ref;
		}

		void start() {
			if (state.get() == HC_SUBSCRIBING) {
				Disposable subscription = check().subscribe(v -> {},
						error -> logger.warn("Error during background health check:", error));
				this.subscription = subscription;
				if (state.compareAndSet(HC_SUBSCRIBING, HC_RUNNING)) {
					return;
				}
			}
			//the check resolved, or disposeLater() requested disposal, while subscribing: act on it now that
			//subscribe() has returned
			for (;;) {
				int s = state.get();
				if (s == HC_RESOLVED_HEALTHY) {
					if (toHealthy(s)) {
						return;
					}
				}
				else if (s == HC_RESOLVED_UNHEALTHY) {
					if (destroy(s)) {
						return;
					}
				}
				else if (s == HC_DISPOSE_REQUESTED) {
					//only this thread can move on from DISPOSE_REQUESTED, and disposeLater() waits on disposed
					Disposable subscription = this.subscription;
					if (subscription != null) {
						subscription.dispose();
					}
					state.set(HC_CLAIMED);
					healthChecksInFlight.remove(ref, this);
					if (ref.markDestroy()) {
						destroyPoolable(ref).subscribe(v -> {}, disposed::tryEmitError, disposed::tryEmitEmpty);
					}
					else {
						disposed.tryEmitEmpty();
					}
					return;
				}
				else {
					return;
				}
			}
		}

		Mono<Void> check() {
			Duration timeout = poolConfig.healthCheckTimeout();
			Mono<Boolean> check;
			try {
				check = Mono.from(poolConfig.healthCheck().apply(ref.poolable, ref));
			}
			catch (Throwable healthCheckError) {
				check = Mono.error(healthCheckError);
			}
			if (!timeout.isZero()) {
				check = check.timeout(timeout, Mono.just(Boolean.FALSE), poolConfig.healthCheckInBackgroundScheduler());
			}
			return check.defaultIfEmpty(Boolean.TRUE)
			            .onErrorReturn(Boolean.FALSE)
			            .doOnNext(this::resolve)
			            .then();
		}

		void resolve(boolean healthy) {
			for (;;) {
				int s = state.get();
				if (s == HC_SUBSCRIBING) {
					//start() acts on it once subscribe() returns
					if (state.compareAndSet(s, healthy ? HC_RESOLVED_HEALTHY : HC_RESOLVED_UNHEALTHY)) {
						return;
					}
				}
				else if (s == HC_RUNNING) {
					if (healthy ? toHealthy(s) : destroy(s)) {
						return;
					}
				}
				else {
					//disposeLater() requested or claimed it
					return;
				}
			}
		}

		boolean toHealthy(int from) {
			if (!state.compareAndSet(from, HC_HEALTHY)) {
				return false;
			}
			healthCheckedReturns.offer(this);
			//disposeLater() clears healthCheckedReturns: if it already did, don't leave this behind for drainLoop,
			//which won't run anymore (disposeLater() destroys the ref from healthChecksInFlight)
			if (isDisposed()) {
				healthCheckedReturns.remove(this);
			}
			//drainLoop puts the ref back in the idle deque, then serves any pending acquire with it
			drain();
			return true;
		}

		boolean destroy(int from) {
			//once claimed below, the ref is only tracked here until destroyed: register a handoff first, so that
			//disposeLater() either claims the ref itself or waits for this destroy (see beginHandoff)
			Sinks.Empty<Void> handoff = Sinks.empty();
			pendingHandoffs.add(handoff);
			if (!state.compareAndSet(from, HC_CLAIMED)) {
				endHandoff(handoff);
				return false;
			}
			healthChecksInFlight.remove(ref, this);
			if (!ref.markDestroy()) {
				endHandoff(handoff);
				return true;
			}
			//destroyPoolable returns the permit as soon as it is invoked: drain right away so an acquire that went
			//pending while this ref was under check is served by a fresh allocation, without waiting for the
			//(possibly slow or never terminating) destroy handler
			endHandoff(handoff, destroyPoolable(ref), "Error while destroying resource in background health check:");
			drain();
			if (!isDisposed()) {
				//best effort refill toward the configured minimum size. warmup only offers to idle without
				//draining, so drain afterwards to hand any backfilled resource to a pending acquire
				warmup().doFinally(sig -> drain())
				        .subscribe(count -> {},
						        warmupError -> logger.warn("Error while warming up pool after background health check:", warmupError));
			}
			return true;
		}

		/**
		 * Claim the ref for drainLoop to put it back into the idle deque.
		 */
		boolean claimHealthy() {
			if (!state.compareAndSet(HC_HEALTHY, HC_CLAIMED)) {
				return false;
			}
			healthChecksInFlight.remove(ref, this);
			return true;
		}

		/**
		 * Abandon a check that was registered but whose ref disposeLater() took out of the idle deque first (and
		 * destroys).
		 */
		void abandon() {
			int previous = state.getAndSet(HC_CLAIMED);
			healthChecksInFlight.remove(ref, this);
			if (previous == HC_DISPOSE_REQUESTED) {
				disposed.tryEmitEmpty();
			}
		}

		/**
		 * Claim the ref on behalf of disposeLater(): cancel the check and return the {@link Mono} destroying the ref,
		 * or {@code null} if there is nothing to destroy here. If the check is still being subscribed, only request
		 * disposal: the returned {@link Mono} then completes once start() destroyed the ref.
		 */
		@Nullable Mono<Void> claimForDisposal() {
			for (;;) {
				int s = state.get();
				if (s == HC_SUBSCRIBING || s == HC_RESOLVED_HEALTHY || s == HC_RESOLVED_UNHEALTHY) {
					if (state.compareAndSet(s, HC_DISPOSE_REQUESTED)) {
						return disposed.asMono();
					}
				}
				else if (s == HC_DISPOSE_REQUESTED) {
					return disposed.asMono();
				}
				else if (s == HC_RUNNING || s == HC_HEALTHY) {
					if (state.compareAndSet(s, HC_CLAIMED)) {
						Disposable subscription = this.subscription;
						if (s == HC_RUNNING && subscription != null) {
							subscription.dispose();
						}
						healthChecksInFlight.remove(ref, this);
						return ref.markDestroy() ? destroyPoolable(ref) : null;
					}
				}
				else {
					return null;
				}
			}
		}
	}

	/**
	 * Put the refs whose health check resolved healthy back into {@code resources}. Must be called while holding
	 * {@link #WIP}.
	 */
	private void reinsertHealthChecked(Deque<QueuePooledRef<POOLABLE>> resources) {
		//once claimed from healthChecksInFlight, the ref being reinserted and the refs insertInIdleOrder moves around
		//are only tracked here: make disposeLater() wait until they are all back in the deque, and destroyed if it
		//missed them
		Sinks.Empty<Void> handoff = beginHandoff();
		if (handoff == null) {
			//disposeLater() already started: it destroys what is left in the deque and in healthChecksInFlight
			return;
		}
		HealthCheck check;
		while ((check = healthCheckedReturns.poll()) != null) {
			//fails if disposeLater() claimed it, in which case it destroys it
			if (check.claimHealthy()) {
				insertInIdleOrder(resources, check.ref);
				incrementIdle();
			}
		}
		QueuePooledRef<POOLABLE> ref;
		//disposeLater() may have drained this deque while we were reinserting: whatever is left would be stranded.
		//Delayed errors, as in disposeLater(): a failed destroy must not cancel the others
		List<Mono<Void>> cleanup = new ArrayList<>();
		if (isDisposed()) {
			while ((ref = resources.poll()) != null) {
				if (ref.markDestroy()) {
					decrementIdle();
					cleanup.add(destroyPoolable(ref));
				}
			}
		}
		endHandoff(handoff, Mono.whenDelayError(cleanup), "Error while destroying resource after background health check:");
	}

	/**
	 * Start a section of work that holds resources outside of anything {@link #disposeLater()} looks at (the idle
	 * deque and {@link #healthChecksInFlight}), so that disposeLater() waits for it.
	 *
	 * @return the handoff to pass to {@link #endHandoff(Sinks.Empty, Mono, String)} once those resources are back
	 * where disposeLater() can see them, or {@code null} if disposeLater() already started, in which case the caller
	 * must not move any resource out of its sight
	 */
	Sinks.@Nullable Empty<Void> beginHandoff() {
		Sinks.Empty<Void> handoff = Sinks.empty();
		pendingHandoffs.add(handoff);
		//disposeLater() marks the pool disposed before it collects pendingHandoffs: either it sees this handoff, or
		//we see the pool disposed here
		if (isDisposed()) {
			pendingHandoffs.remove(handoff);
			handoff.tryEmitEmpty();
			return null;
		}
		return handoff;
	}

	/**
	 * End a section started with {@link #beginHandoff()} that has nothing to clean up.
	 */
	void endHandoff(Sinks.Empty<Void> handoff) {
		handoff.tryEmitEmpty();
		releaseHandoff(handoff);
	}

	/**
	 * End a section started with {@link #beginHandoff()} once {@code cleanup} completes: {@code cleanup} destroys
	 * whatever resources the section found disposeLater() may have missed, and disposeLater() completes (or fails)
	 * with it.
	 */
	void endHandoff(Sinks.Empty<Void> handoff, Mono<Void> cleanup, String errorLogMessage) {
		cleanup.subscribe(v -> {}, error -> {
			this.logger.warn(errorLogMessage, error);
			handoff.tryEmitError(error);
			releaseHandoff(handoff);
		}, () -> {
			handoff.tryEmitEmpty();
			releaseHandoff(handoff);
		});
	}

	/**
	 * Forget a terminated handoff, unless {@link #disposeLater()} already started: it may not have collected
	 * {@link #pendingHandoffs} yet, so the handoff stays there for it to observe its outcome (the sink replays it),
	 * and disposeLater() removes it when collecting it. If the pool isn't disposed yet, the section ended before
	 * disposal started, and isn't part of it.
	 */
	void releaseHandoff(Sinks.Empty<Void> handoff) {
		if (!isDisposed()) {
			pendingHandoffs.remove(handoff);
		}
	}

	/**
	 * Insert {@code ref} into {@code resources} at its place in {@link QueuePooledRef#idleOrder}, so that health
	 * checks don't change which resource the configured LRU/MRU reuse order hands out next.
	 * <p>
	 * The idle deque is ordered by idleOrder from first (oldest) to last (newest, then unstamped): resources are
	 * only ever added by appending a newly created ref last, or by drainLoop putting back what it just took from the
	 * same end. Releases only append last, so walking from the first end while holding {@link #WIP} doesn't compete with
	 * anything but disposeLater() (which {@link #reinsertHealthChecked(Deque)} handles, see {@link #beginHandoff()}).
	 */
	void insertInIdleOrder(Deque<QueuePooledRef<POOLABLE>> resources, QueuePooledRef<POOLABLE> ref) {
		ArrayDeque<QueuePooledRef<POOLABLE>> older = null;
		QueuePooledRef<POOLABLE> head;
		while ((head = resources.pollFirst()) != null) {
			//an unstamped ref entered the deque after ref was taken out of it (see stampIdleOrder)
			if (head.idleOrder == 0 || head.idleOrder > ref.idleOrder) {
				resources.offerFirst(head);
				break;
			}
			if (older == null) {
				older = new ArrayDeque<>();
			}
			older.push(head);
		}
		resources.offerFirst(ref);
		if (older != null) {
			while ((head = older.poll()) != null) {
				resources.offerFirst(head);
			}
		}
	}

	@Override
	public Mono<Void> disposeLater() {
		return Mono.defer(() -> {
			recordInteractionTimestamp();

			//TODO mark the termination differently and handle Borrower.fail inside drainLoop
			//TODO also IDLE_RESOURCE
			//to make it truly MPSC

			@SuppressWarnings("unchecked") ConcurrentLinkedDeque<Borrower<POOLABLE>> q =
					PENDING.getAndSet(this, TERMINATED);
			if (q != TERMINATED) {
				//stop reaper thread
				if (this.evictionTask != null) {
					this.evictionTask.dispose();
				}
				if (this.healthCheckTask != null) {
					this.healthCheckTask.dispose();
				}

				Borrower<POOLABLE> p;
				while ((p = q.pollFirst()) != null) {
					p.fail(new PoolShutdownException());
				}
				//unlike IDLE_SIZE below, there should be no competing decrementAndGet, so safe to set to 0 in one go
				PENDING_SIZE.set(this, 0);

				@SuppressWarnings("unchecked")
				Queue<QueuePooledRef<POOLABLE>> e =
						IDLE_RESOURCES.getAndSet(this, null);

				//destroys are aggregated with delayed errors: a failed destroy must not cancel the others, so that
				//disposal still waits for every resource to be destroyed before reporting the error
				List<Mono<Void>> destroyMonos = new ArrayList<>();
				QueuePooledRef<POOLABLE> ref;
				if (e != null) {
					//poll-until-null, not "while(!isEmpty()) poll()": a concurrent release (maybeRecycleAndDrain),
					//drain loop or health check can still be polling this same deque, so isEmpty()+poll()
					//can't be treated as atomic
					while ((ref = e.poll()) != null) {
						if (ref.markDestroy()) {
							decrementIdle();
							destroyMonos.add(destroyPoolable(ref));
						}
					}
					//we're not setting IDLE_SIZE to zero here on purpose, as competing
					//markDestroy might happen concurrently which would bring it below 0
				}
				//resources under a health check that hasn't resolved (eg. a check that never emits), or that resolved
				//healthy but that drainLoop didn't put back yet: cancel each check and destroy its resource (see
				//healthChecksInFlight javadoc)
				for (HealthCheck check : healthChecksInFlight.values()) {
					Mono<Void> destroy = check.claimForDisposal();
					if (destroy != null) {
						destroyMonos.add(destroy);
					}
				}
				//drainLoop won't run anymore to consume these (their refs were destroyed above)
				healthCheckedReturns.clear();
				//resources that were moved around while we did the above, out of our sight (see beginHandoff), including
				//sections that already ended since disposal started (see releaseHandoff)
				for (Sinks.Empty<Void> handoff : pendingHandoffs) {
					destroyMonos.add(handoff.asMono());
					pendingHandoffs.remove(handoff);
				}
				return Mono.whenDelayError(destroyMonos);
			}
			return Mono.empty(); //TODO subsequent calls misleading: destroying might still be in progress yet second subscriber sees immediate termination
		});
	}

	@Override
	public int idleSize() {
		return idleSize;
	}

	@Override
	public Mono<Integer> warmup() {
		if (poolConfig.allocationStrategy()
		              .permitMinimum() > 0) {
			return Mono.deferContextual(ctx -> {
				recordInteractionTimestamp();
				int initSize = poolConfig.allocationStrategy()
				                         .getPermits(0);
				if (initSize <= 0) {
					return Mono.just(0);
				}
				@SuppressWarnings({ "unchecked", "rawtypes" }) //rawtypes added since javac actually complains
				Mono<POOLABLE>[] allWarmups = new Mono[initSize];
				for (int i = 0; i < initSize; i++) {
					long start = clock.millis();
					allWarmups[i] = poolConfig.allocator()
					                          .contextWrite(ctx)
					                          .doOnNext(p -> {
						                          metricsRecorder.recordAllocationSuccessAndLatency(
								                          clock.millis() - start);
						                          //the pool slot won't access this pool instance until after it has been constructed
					                              if (!elementOffer(p)) {
					                              	//the pool was disposed while this was allocated: destroy it, which also returns its permit
					                              	destroyLateWarmup(p);
					                              }
					                          })
					                          .doOnError(e -> {
						                          metricsRecorder.recordAllocationFailureAndLatency(
								                          clock.millis() - start);
						                          poolConfig.allocationStrategy()
						                                    .returnPermits(1);
					                          });
				}
				// merge will eagerly subscribe to all warmups from the current thread, but
				// the parallelism can be controlled from configuration.
				int mergeConcurrency = Math.min(poolConfig.allocationStrategy().warmupParallelism(), allWarmups.length);
				return Flux.merge(Flux.fromArray(allWarmups), mergeConcurrency)
				           .reduce(0, (count, p) -> count + 1);
			});
		}
		else {
			return Mono.just(0);
		}
	}

	void decrementIdle() {
		if (IDLE_SIZE.decrementAndGet(this) < 0) {
			System.err.println("unexpected decrement below 0");
		}
	}

	void incrementIdle() {
		if (IDLE_SIZE.incrementAndGet(this) == 0) {
			System.err.println("unexpected increment from below 0");
		}
	}

	@Override
	void cancelAcquire(Borrower<POOLABLE> borrower) {
		if (!isDisposed()) { //ignore pool disposed
			ConcurrentLinkedDeque<Borrower<POOLABLE>> q = this.pending;
			if (q.remove(borrower)) {
				PENDING_SIZE.decrementAndGet(this);
			}
		}
	}

	QueuePooledRef<POOLABLE> createSlot(POOLABLE element) {
		return new QueuePooledRef<>(this, element, poolConfig.generateMaxLifeTimeMs());
	}

	@Override
	void doAcquire(Borrower<POOLABLE> borrower) {
		if (borrower.get()) {
			// Borrower is cancelled, do nothing
			return;
		}

		if (isDisposed()) {
			borrower.fail(new PoolShutdownException());
			return;
		}

		pendingOffer(borrower);
		drain();
	}

	void drain() {
		if (WIP.getAndIncrement(this) == 0) {
			drainLoop();
		}
	}

	private void drainLoop() {
		//we mark the interaction timestamp twice (beginning and end) rather than continuously on each iteration
		recordInteractionTimestamp();
		int maxPending = poolConfig.maxPending();

		for (;;) {
			@SuppressWarnings("unchecked")
			Deque<QueuePooledRef<POOLABLE>> resources = IDLE_RESOURCES.get(this);
			@SuppressWarnings("unchecked")
			ConcurrentLinkedDeque<Borrower<POOLABLE>> borrowers = PENDING.get(this);
			if (resources == null || borrowers == TERMINATED) {
				//null queue indicates a terminated pool
				return;
			}

			if (!healthCheckedReturns.isEmpty()) {
				reinsertHealthChecked(resources);
			}

			int borrowersCount = pendingSize;
			int resourcesCount = idleSize;

			if (borrowersCount == 0) {
				/*=========================================*
				 * No Pending: Nothing to do *
				 *=========================================*/
				//TODO in 0.2.x we might want to warm up here too
			}
			else {
				if (resourcesCount > 0) {
					/*===================================================*
					 * MATCH: one PENDING Borrower can get IDLE resource *
					 *===================================================*/
					//get the resource
					QueuePooledRef<POOLABLE> slot = idleResourceLeastRecentlyUsed ? resources.pollFirst() : resources.pollLast();
					if (slot == null) {
						continue;
					}
					decrementIdle();
					//check it is still valid
					if (poolConfig.evictionPredicate().test(slot.poolable, slot)) {
						if (slot.markDestroy()) {
							destroyPoolable(slot).subscribe(null,
									error -> drain(),
									this::drain);
						}
						continue;
					}
					Borrower<POOLABLE> borrower = pendingPoll(borrowers);
					if (borrower == null || borrower.get()) {
						if (idleResourceLeastRecentlyUsed) {
							resources.offerFirst(slot);
						}
						else {
							resources.offerLast(slot);
						}
						incrementIdle();
						//we expect to detect a disposed pool in the next round
						//or the Borrower was cancelled
						continue;
					}
					if (isDisposed()) {
						slot.invalidate().subscribe(); //TODO double check this is enough
						borrower.fail(new PoolShutdownException());
						return;
					}
					borrower.stopPendingCountdown(true);
					ACQUIRED.incrementAndGet(this);
					poolConfig.acquisitionScheduler()
					          .schedule(() -> borrower.deliver(slot));
				}
				else {
					/*==================================*
					 * One Borrower, but NO RESOURCE... *
					 *==================================*/
					// Can we allocate more?
					int permits = poolConfig.allocationStrategy().getPermits(1);
					if (permits <= 0) {
						/*==========================*
						 * ... and CANNOT ALLOCATE  => MAX PENDING ENFORCING *
						 *==========================*/
						//we don't have idle resource nor allocation permit
						//we look at the borrowers and cull those that are above the maxPending limit (using pollLast!)
						if (maxPending >= 0) {
							borrowersCount = pendingSize;
							int toCull = borrowersCount - maxPending;
							for (int i = 0; i < toCull; i++) {
								Borrower<POOLABLE> extraneous = pendingPoll(borrowers);
								if (extraneous != null) {
									//fail fast. differentiate slightly special case of maxPending == 0
									if (maxPending == 0) {
										extraneous.fail(new PoolAcquirePendingLimitException(0, "No pending allowed and pool has reached allocation limit"));
									}
									else {
										extraneous.fail(new PoolAcquirePendingLimitException(maxPending));
									}
								}
							}
						}
					}
					else {
						/*=======================*
						 * ... and CAN ALLOCATE  => Subscribe to allocator + Warmup *
						 *=======================*/
						Borrower<POOLABLE> borrower = pendingPoll(borrowers);
						if (borrower == null || borrower.get()) {
							poolConfig.allocationStrategy().returnPermits(permits);
							continue; //we expect to detect pool is shut down in next round or the Borrower was cancelled
						}
						if (isDisposed()) {
							borrower.fail(new PoolShutdownException());
							return;
						}
						borrower.stopPendingCountdown(true);
						long start = clock.millis();
						Mono<POOLABLE> allocator = allocatorWithScheduler();

						Mono<POOLABLE> primary = allocator.doOnEach(sig -> {
							if (sig.isOnNext()) {
								POOLABLE newInstance = sig.get();
								assert newInstance != null;
								ACQUIRED.incrementAndGet(this);
								metricsRecorder.recordAllocationSuccessAndLatency(clock.millis() - start);
								borrower.deliver(createSlot(newInstance));
							}
							else if (sig.isOnError()) {
								Throwable error = sig.getThrowable();
								assert error != null;
								metricsRecorder.recordAllocationFailureAndLatency(clock.millis() - start);
								poolConfig.allocationStrategy()
								          .returnPermits(1);
								borrower.fail(error);
							}
						}).contextWrite(borrower.currentContext());

						if (permits == 1) {
							//subscribe to the primary, which will directly feed to the borrower
							primary.subscribe(alreadyPropagated -> { }, alreadyPropagatedOrLogged -> drain(), this::drain);
						}
						else {
							/*=============================================*
							 * (warm up in sequence to primary allocation) *
							 *=============================================*/
							int toWarmup = permits - 1;
							logger.debug("should warm up {} extra resources", toWarmup);

							final long startWarmupIteration = clock.millis();
							// flatMap will eagerly subscribe to the allocator from the current thread, but the concurrency
							// can be controlled from configuration
							final int mergeConcurrency = Math.min(poolConfig.allocationStrategy().warmupParallelism(), toWarmup + 1);
							Flux.range(1, toWarmup)
									.map(i -> warmupMono(i, toWarmup, startWarmupIteration, allocator).doOnSuccess(__ -> drain()))
									.startWith(primary.doOnSuccess(__ -> drain()).onErrorComplete().then())
									.flatMap(Function.identity(), mergeConcurrency, 1) // since we dont store anything the inner buffer can be simplified
									.onErrorResume(e -> Mono.empty())
									.subscribe(aVoid -> { }, alreadyPropagatedOrLogged -> drain(), this::drain);
						}
					}
				}
			}

			if (WIP.decrementAndGet(this) == 0) {
				recordInteractionTimestamp();
				break;
			}
		}
	}

	private Mono<POOLABLE> allocatorWithScheduler() {
		Scheduler s = poolConfig.acquisitionScheduler();
		if (s != Schedulers.immediate()) {
			return poolConfig.allocator().publishOn(s);
		}
		return poolConfig.allocator();
	}

	Mono<Void> warmupMono(int index, int max, long startWarmupIteration, Mono<POOLABLE> allocator) {
		return allocator.flatMap(poolable -> {
			logger.debug("warmed up extra resource {}/{}", index, max);
			metricsRecorder.recordAllocationSuccessAndLatency(
					clock.millis() - startWarmupIteration);
			if (!elementOffer(poolable)) {
				return destroyUnoffered(poolable);
			}
			return Mono.empty();
		}).onErrorResume(warmupError -> {
			logger.debug("failed to warm up extra resource {}/{}: {}", index, max,
					warmupError.toString());
			metricsRecorder.recordAllocationFailureAndLatency(
					clock.millis() - startWarmupIteration);
			//we return permits in case of warmup failure, but shouldn't further decrement ACQUIRED
			poolConfig.allocationStrategy().returnPermits(1);
			return Mono.empty();
		});
		//draining will be triggered again at the end of the warmup execution
	}

	@Override
	public int pendingAcquireSize() {
		return pendingSize;
	}

	@Override
	boolean elementOffer(POOLABLE element) {
		@SuppressWarnings("unchecked")
		Deque<QueuePooledRef<POOLABLE>> irq = IDLE_RESOURCES.get(this);
		if (irq == null) {
			return false;
		}
		QueuePooledRef<POOLABLE> slot = createSlot(element);
		if (irq.offer(slot)) {
			incrementIdle();
			//the pool was disposed concurrently and disposeLater() may already be done with this deque: take the
			//slot back for the caller to destroy, unless disposeLater() took it (it destroys it then)
			if (isDisposed() && irq.remove(slot)) {
				decrementIdle();
				return false;
			}
			return true;
		}
		return false;
	}

	/**
	 * Destroy a newly allocated resource that couldn't be offered to the idle deque.
	 */
	Mono<Void> destroyUnoffered(POOLABLE poolable) {
		//destroyPoolable will correctly return permit and won't decrement ACQUIRED, unlike invalidate
		//BUT: it requires a PoolRef that is marked as invalidated
		QueuePooledRef<POOLABLE> tempRef = createSlot(poolable);
		tempRef.markDestroy();
		return destroyPoolable(tempRef);
	}

	void destroyLateWarmup(POOLABLE poolable) {
		destroyUnoffered(poolable).subscribe(v -> {},
				destroyError -> this.logger.warn("Error while destroying resource warmed up after the pool was disposed:", destroyError));
	}

	@SuppressWarnings("WeakerAccess")
	final void maybeRecycleAndDrain(QueuePooledRef<POOLABLE> poolSlot, CoreSubscriber<? super Void> actual) {
		if (!isDisposed()) {
			recordInteractionTimestamp();
			if (!poolConfig.evictionPredicate()
			               .test(poolSlot.poolable, poolSlot)) {
				metricsRecorder.recordRecycled();
				@SuppressWarnings("unchecked")
				Deque<QueuePooledRef<POOLABLE>> irq = IDLE_RESOURCES.get(this);
				if (irq != null) {
					QueuePooledRef<POOLABLE> slot = recycleSlot(poolSlot);
					boolean addedIdle = irq.offerLast(slot);
					if (addedIdle) {
						incrementIdle();
					}
					actual.onComplete();
					drain();
					//the pool was disposed concurrently: destroy the slot only if it is still idle, i.e. we can take it back.
					//if drain() delivered it, it is destroyed once released. if disposeLater() took it, it destroys it.
					if (isDisposed() && addedIdle && irq.remove(slot) && slot.markDestroy()) {
						decrementIdle();
						destroyPoolable(slot).subscribe(); //TODO manage errors?
					}
					return;
				}
			}
		}
		//if we destroy instead of recycle, be sure to propagate destroy handler errors
		//to the release() subscriber
		if (poolSlot.markDestroy()) {
			destroyPoolable(poolSlot).subscribe(null,
					e -> {
						actual.onError(e);
						this.drain();
					},
					() -> {
						actual.onComplete();
						this.drain();
					}); //TODO manage errors?
		}
		else {
			actual.onComplete(); //already invalidated
		}
	}

	/**
	 * @param pending a new {@link reactor.pool.AbstractPool.Borrower} to add to the queue and later either serve or consider pending
	 */
	void pendingOffer(Borrower<POOLABLE> pending) {
		ConcurrentLinkedDeque<Borrower<POOLABLE>> pendingQueue = this.pending;
		if (pendingQueue == TERMINATED) {
			return;
		}
		int postOffer = pendingSize;
		if (pendingQueue.offerLast(pending)) {
			postOffer = PENDING_SIZE.incrementAndGet(this);
		}

		int idle = idleSize;
		int estimatePermitCount = poolConfig.allocationStrategy().estimatePermitCount();

		// This is "best effort"
		if (idle + estimatePermitCount < postOffer) {
			pending.pendingAcquireStart = clock.millis();
			if (!pending.pendingAcquireTimeout.isZero() && pending.timeoutTask == Borrower.TIMEOUT_DISPOSED) {
				Disposable task = config().pendingAcquireTimer().apply(pending, pending.pendingAcquireTimeout);
				if (!pending.setTimeoutTask(task)) {
					task.dispose();
				}
			}
		}

		if (WIP.getAndIncrement(this) == 0) {
			int maxPending = poolConfig.maxPending();
			if (maxPending >= 0 && postOffer > maxPending && idleSize == 0 && poolConfig.allocationStrategy().estimatePermitCount() == 0) {
				//fail fast. differentiate slightly special case of maxPending == 0
				Borrower<POOLABLE> toCull = pendingQueue.pollLast();
				if (toCull != null) {
					PENDING_SIZE.decrementAndGet(this);
					if (maxPending == 0) {
						toCull.fail(new PoolAcquirePendingLimitException(0, "No pending allowed and pool has reached allocation limit"));
					}
					else {
						toCull.fail(new PoolAcquirePendingLimitException(maxPending));
					}
				}

				//we've managed the object, but let's drain loop in case there was another parallel interaction
				if (WIP.decrementAndGet(this) > 0) {
					drainLoop();
				}
				return;
			}

			//at this point, the pending is expected to be matched against a resource
			//let's invoke the drain loop (since we've won the WIP race)
			drainLoop();
		} //else we've lost the WIP race, but the pending has been enqueued
	}

	/**
	 * @return the next {@link reactor.pool.AbstractPool.Borrower} to serve
	 */
	@Nullable Borrower<POOLABLE> pendingPoll(Deque<Borrower<POOLABLE>> borrowers) {
		Borrower<POOLABLE> b = borrowers.pollFirst();
		if (b != null) {
			PENDING_SIZE.decrementAndGet(this);
		}
		return b;
	}

	QueuePooledRef<POOLABLE> recycleSlot(QueuePooledRef<POOLABLE> slot) {
		return new QueuePooledRef<>(slot);
	}

	@Override
	public boolean isDisposed() {
		return PENDING.get(this) == TERMINATED || IDLE_RESOURCES.get(this) == null;
	}




	static final class QueuePooledRef<T> extends AbstractPooledRef<T> {

		final SimpleDequePool<T> pool;

		//TODO we can probably have a Mono<Void> field to always return the same mono to invalidate/release calls
		//TODO we should also be able to collapse QueuePoolRecyclerMono and QueuePoolRecyclerInner (since it is intended to be idempotent)

		/**
		 * Position of this ref in the idle deque's actual order, stamped by
		 * {@link SimpleDequePool#stampIdleOrder(Deque)} while holding WIP, or {@code 0} if not stamped yet (ie. it
		 * entered the idle deque after the last stamping pass, so it is behind every stamped ref). A recycled
		 * resource gets a new, unstamped ref. Only accessed while holding WIP.
		 */
		long idleOrder;

		/**
		 * When this resource was last picked for a background health check (in
		 * {@link SimpleDequePool#healthCheckSequence} order), {@code 0} if never. Carried over when recycled.
		 */
		volatile long healthCheckOrder;

		QueuePooledRef(SimpleDequePool<T> pool, T poolable, long maxLifeTimeMs) {
			super(poolable, pool.metricsRecorder, pool.clock, maxLifeTimeMs);
			this.pool = pool;
		}

		QueuePooledRef(QueuePooledRef<T> oldRef) {
			super(oldRef);
			this.pool = oldRef.pool;
			this.healthCheckOrder = oldRef.healthCheckOrder;
		}

		@Override
		public Mono<Void> invalidate() {
			return Mono.defer(() -> {
				if (markSoftInvalidate()) {
					//immediately clean up state
					ACQUIRED.decrementAndGet(pool);
					return pool.destroyPoolable(this)
							//when invalidating, be sure to trigger drain even if there was an error
							.doFinally(st -> pool.drain());
				}
				else {
					return Mono.empty();
				}
			});
		}

		@Override
		public Mono<Void> release() {
			return Mono.defer(() -> {
				if (STATE.get(this) == STATE_RELEASED) {
					return Mono.empty();
				}

				if (pool.isDisposed()) {
					ACQUIRED.decrementAndGet(pool); //immediately clean up state
					if (markDestroy()) {
						return pool.destroyPoolable(this);
					}
					else {
						return Mono.empty();
					}
				}

				Publisher<Void> cleaner;
				try {
					cleaner = pool.poolConfig.releaseHandler()
					                         .apply(poolable);
				}
				catch (Throwable releaseError) {
					ACQUIRED.decrementAndGet(pool); //immediately clean up state
					if (markDestroy()) {
						return pool.destroyPoolable(this)
								.onErrorResume(destroyError ->
									Mono.error(new IllegalStateException("Couldn't apply releaseHandler nor destroyHandler",
											Exceptions.multiple(releaseError, destroyError)))
								)
								.then(Mono.<Void>error(new IllegalStateException("Couldn't apply releaseHandler, resource destroyed", releaseError)))
								.doFinally(st -> pool.drain());
					}
					return Mono.error(new IllegalStateException("Couldn't apply releaseHandler", releaseError)); //should be a very rare corner case
				}
				//the PoolRecyclerMono will wrap the cleaning Mono returned by the Function and perform state updates
				return new QueuePoolRecyclerMono<>(cleaner, this);
			});
		}
	}



	static final class QueueBorrowerMono<T> extends Mono<PooledRef<T>> {

		final SimpleDequePool<T> parent;
		final Duration           acquireTimeout;

		QueueBorrowerMono(SimpleDequePool<T> pool, Duration acquireTimeout) {
			this.parent = pool;
			this.acquireTimeout = acquireTimeout;
		}

		@Override
		public void subscribe(CoreSubscriber<? super PooledRef<T>> actual) {
			Objects.requireNonNull(actual, "subscribing with null");
			Borrower<T> borrower = new Borrower<>(actual, parent, acquireTimeout);
			actual.onSubscribe(borrower);
		}
	}

	private static final class QueuePoolRecyclerInner<T>
			implements CoreSubscriber<Void>, Scannable, Subscription {

		final CoreSubscriber<? super Void> actual;
		final SimpleDequePool<T>           pool;

		//poolable can be checked for null to protect against protocol errors
		@Nullable QueuePooledRef<T>                     pooledRef;
		//upstream is initialized on onSubscribe,
		//the current usage doesn't require checking it for null value
		@SuppressWarnings("NullAway.Init") Subscription upstream;
		long                                            start;

		//once protects against multiple requests
		volatile     int once;
		QueuePoolRecyclerInner(CoreSubscriber<? super Void> actual,
				QueuePooledRef<T> pooledRef) {
			this.actual = actual;
			this.pooledRef = Objects.requireNonNull(pooledRef, "pooledRef");
			this.pool = pooledRef.pool;
		}

		@Override
		public void cancel() {
			//NO-OP, once requested, release cannot be cancelled
		}

		@Override
		public void onComplete() {
			QueuePooledRef<T> slot = pooledRef;
			pooledRef = null;
			if (slot == null) {
				return;
			}

			//some operators might immediately produce without request (eg. fromRunnable)
			// we decrement ACQUIRED EXACTLY ONCE to indicate that the poolable was released by the user
			if (ONCE.compareAndSet(this, 0, 1)) {
				ACQUIRED.decrementAndGet(pool);
			}

			pool.metricsRecorder.recordResetLatency(pool.clock.millis() - start);

			pool.maybeRecycleAndDrain(slot, actual);
		}

		@Override
		public void onError(Throwable throwable) {
			QueuePooledRef<T> slot = pooledRef;
			pooledRef = null;
			if (slot == null) {
				Operators.onErrorDropped(throwable, actual.currentContext());
				return;
			}

			//some operators might immediately produce without request (eg. fromRunnable)
			// we decrement ACQUIRED EXACTLY ONCE to indicate that the poolable was released by the user
			if (ONCE.compareAndSet(this, 0, 1)) {
				ACQUIRED.decrementAndGet(pool);
			}

			//TODO should we separate reset errors?
			pool.metricsRecorder.recordResetLatency(pool.clock.millis() - start);

			if (slot.markDestroy()) {
				pool.destroyPoolable(slot)
				    .subscribe(null, null, pool::drain); //TODO manage errors?
			}

			actual.onError(throwable);
		}

		@Override
		public void onNext(Void o) {
			//N/A
		}

		@Override
		public void onSubscribe(Subscription s) {
			if (Operators.validate(upstream, s)) {
				this.start = pool.clock.millis();
				this.upstream = s;
				actual.onSubscribe(this);
			}
		}

		@Override
		public void request(long l) {
			if (Operators.validate(l)) {
				//upstream is initialized on onSubscribe,
				//the current usage doesn't require checking it for null value
				upstream.request(l);
				// we decrement ACQUIRED EXACTLY ONCE to indicate that the poolable was released by the user
				if (ONCE.compareAndSet(this, 0, 1)) {
					ACQUIRED.decrementAndGet(pool);
				}
			}
		}

		@Override
		@SuppressWarnings("rawtypes")
		public @Nullable Object scanUnsafe(Scannable.Attr key) {
			if (key == Attr.ACTUAL) {
				return actual;
			}
			if (key == Attr.PARENT) {
				return upstream;
			}
			if (key == Attr.CANCELLED) {
				return false;
			}
			if (key == Attr.TERMINATED) {
				return pooledRef == null;
			}
			if (key == Attr.BUFFERED) {
				return (pooledRef == null) ? 0 : 1;
			}
			return null;
		}
		@SuppressWarnings("rawtypes")
		static final AtomicIntegerFieldUpdater<QueuePoolRecyclerInner> ONCE =
				AtomicIntegerFieldUpdater.newUpdater(QueuePoolRecyclerInner.class, "once");
	}

	private static final class QueuePoolRecyclerMono<T> extends Mono<Void>
			implements Scannable {

		final Publisher<Void>                                    source;
		final AtomicReference<@Nullable QueuePooledRef<T>> slotRef;

		QueuePoolRecyclerMono(Publisher<Void> source, QueuePooledRef<T> poolSlot) {
			this.source = source;
			this.slotRef = new AtomicReference<>(poolSlot);
		}

		@Override
		@SuppressWarnings("rawtypes")
		public @Nullable Object scanUnsafe(Attr key) {
			if (key == Attr.PREFETCH) {
				return Integer.MAX_VALUE;
			}
			if (key == Attr.PARENT) {
				return source;
			}
			return null;
		}

		@Override
		public void subscribe(CoreSubscriber<? super Void> actual) {
			QueuePooledRef<T> slot = slotRef.getAndSet(null);
			if (slot == null || !slot.markReleased()) {
				Operators.complete(actual);
			}
			else {
				QueuePoolRecyclerInner<T> qpr =
						new QueuePoolRecyclerInner<>(actual, slot);
				source.subscribe(qpr);
			}
		}
	}
}
