/*
 * Copyright (c) 2026 VMware Inc. or its affiliates, All Rights Reserved.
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
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import reactor.core.Disposable;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Scheduler;
import reactor.test.scheduler.VirtualTimeScheduler;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for the background async health check feature added for
 * <a href="https://github.com/reactor/reactor-pool/issues/285">reactor-pool#285</a>.
 */
class SimpleDequePoolHealthCheckTest {

	@Test
	void disabledByDefaultNeverInvokesHealthCheck() {
		AtomicInteger invocations = new AtomicInteger();
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.just("example"))
				           .sizeBetween(1, 1)
				           .healthCheck((s, meta) -> {
					           invocations.incrementAndGet();
					           return Mono.just(true);
				           })
				           .buildConfig());

		assertThat(pool.healthCheckTask).as("no task scheduled").isNotNull();
		assertThat(pool.healthCheckTask.isDisposed()).as("no-op disposable").isTrue();

		pool.warmup().block();
		vts.advanceTimeBy(Duration.ofDays(1));

		assertThat(invocations).as("health check never invoked").hasValue(0);
	}

	@Test
	void healthyResourceStaysIdleAndIsNotReallocated() {
		AtomicInteger allocations = new AtomicInteger();
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.fromCallable(() -> "resource-" + allocations.incrementAndGet()))
				           .sizeBetween(1, 1)
				           .healthCheck((s, meta) -> Mono.just(true))
				           .healthCheckInBackground(Duration.ofSeconds(10), vts)
				           .buildConfig());

		pool.warmup().block();
		assertThat(pool.idleSize()).isEqualTo(1);
		assertThat(allocations).hasValue(1);

		vts.advanceTimeBy(Duration.ofSeconds(10));

		assertThat(pool.idleSize()).as("still idle after healthy check").isEqualTo(1);
		assertThat(allocations).as("resource wasn't recreated").hasValue(1);
	}

	@Test
	void unhealthyResourceIsDestroyedAndPoolIsBackfilled() {
		AtomicInteger allocations = new AtomicInteger();
		AtomicInteger destructions = new AtomicInteger();
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.fromCallable(() -> "resource-" + allocations.incrementAndGet()))
				           .sizeBetween(1, 1)
				           .destroyHandler(s -> Mono.fromRunnable(destructions::incrementAndGet))
				           .healthCheck((s, meta) -> Mono.just(false))
				           .healthCheckInBackground(Duration.ofSeconds(10), vts)
				           .buildConfig());

		pool.warmup().block();
		assertThat(allocations).hasValue(1);

		vts.advanceTimeBy(Duration.ofSeconds(10));

		assertThat(destructions).as("unhealthy resource destroyed").hasValue(1);
		assertThat(allocations).as("pool backfilled to minimum size").hasValue(2);
		assertThat(pool.idleSize()).as("backfilled resource is idle").isEqualTo(1);
	}

	/**
	 * Port of HikariCP's {@code TestConnections#testKeepalive2}: it's not enough that internal counters/idleSize
	 * look right after an unhealthy resource is destroyed, a caller that acquires afterward must observe a
	 * genuinely different (fresh) instance, never the one that failed its health check.
	 */
	@Test
	void nextAcquireAfterUnhealthyDestroyGetsAFreshInstanceNotTheDeadOne() {
		AtomicInteger allocations = new AtomicInteger();
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.fromCallable(() -> "resource-" + allocations.incrementAndGet()))
				           .sizeBetween(1, 1)
				           .healthCheck((s, meta) -> Mono.just(false))
				           .healthCheckInBackground(Duration.ofSeconds(10), vts)
				           .buildConfig());

		pool.warmup().block();
		PooledRef<String> original = pool.acquire().block();
		assertThat(original).isNotNull();
		original.release().block();
		assertThat(original.poolable()).isEqualTo("resource-1");

		vts.advanceTimeBy(Duration.ofSeconds(10));

		PooledRef<String> replacement = pool.acquire().block();
		assertThat(replacement).isNotNull();
		assertThat(replacement.poolable())
				.as("acquirer gets the freshly backfilled resource, never the dead one")
				.isNotEqualTo(original.poolable())
				.isEqualTo("resource-2");
	}

	@Test
	void resourceUnderHealthCheckIsNotConcurrentlyAcquirable() {
		Sinks.One<Boolean> healthCheckSink = Sinks.one();
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.just("the-one-resource"))
				           .sizeBetween(1, 1)
				           .healthCheck((s, meta) -> healthCheckSink.asMono())
				           .healthCheckInBackground(Duration.ofSeconds(10), vts)
				           .buildConfig());

		pool.warmup().block();
		assertThat(pool.idleSize()).isEqualTo(1);

		//trigger the sweep: the resource is popped out of idleResources and the (still pending) check subscribed
		vts.advanceTimeBy(Duration.ofSeconds(10));
		assertThat(pool.idleSize()).as("resource removed from idle while under test").isEqualTo(0);

		AtomicReference<PooledRef<String>> acquired = new AtomicReference<>();
		pool.acquire().subscribe(acquired::set);

		assertThat(acquired).as("acquire cannot be served while resource is under health check").hasValue(null);
		assertThat(pool.pendingAcquireSize()).as("acquire is queued as pending").isEqualTo(1);

		//now let the health check resolve as healthy
		healthCheckSink.tryEmitValue(true);

		assertThat(acquired.get()).as("pending acquire is served with the resource once healthy").isNotNull();
		assertThat(acquired.get().poolable()).isEqualTo("the-one-resource");
		assertThat(pool.pendingAcquireSize()).isEqualTo(0);
	}

	@Test
	void pendingAcquireIsServedWhenResourceUnderHealthCheckFails() {
		AtomicInteger allocations = new AtomicInteger();
		Sinks.One<Boolean> healthCheckSink = Sinks.one();
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.fromCallable(() -> "resource-" + allocations.incrementAndGet()))
				           .sizeBetween(1, 1)
				           .healthCheck((s, meta) -> healthCheckSink.asMono())
				           .healthCheckInBackground(Duration.ofSeconds(10), vts)
				           .buildConfig());

		pool.warmup().block();
		vts.advanceTimeBy(Duration.ofSeconds(10));
		assertThat(pool.idleSize()).as("resource removed from idle while under test").isEqualTo(0);

		AtomicReference<PooledRef<String>> acquired = new AtomicReference<>();
		pool.acquire().subscribe(acquired::set);
		assertThat(acquired).as("acquire cannot be served while resource is under health check").hasValue(null);
		assertThat(pool.pendingAcquireSize()).as("acquire is queued as pending").isEqualTo(1);

		//the check fails: the resource is destroyed, which frees the only permit
		healthCheckSink.tryEmitValue(false);

		assertThat(acquired.get()).as("pending acquire is served with a fresh resource").isNotNull();
		assertThat(acquired.get().poolable()).isEqualTo("resource-2");
		assertThat(pool.pendingAcquireSize()).isEqualTo(0);
		assertThat(allocations).as("exactly one replacement allocated").hasValue(2);
	}

	@Test
	void pendingAcquireIsServedWhenResourceUnderHealthCheckTimesOut() {
		AtomicInteger allocations = new AtomicInteger();
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.fromCallable(() -> "resource-" + allocations.incrementAndGet()))
				           .sizeBetween(1, 1)
				           .healthCheck((s, meta) -> Mono.never())
				           .healthCheckTimeout(Duration.ofSeconds(1))
				           .healthCheckInBackground(Duration.ofSeconds(10), vts)
				           .buildConfig());

		pool.warmup().block();
		vts.advanceTimeBy(Duration.ofSeconds(10));

		AtomicReference<PooledRef<String>> acquired = new AtomicReference<>();
		pool.acquire().subscribe(acquired::set);
		assertThat(pool.pendingAcquireSize()).as("acquire is queued as pending").isEqualTo(1);

		vts.advanceTimeBy(Duration.ofSeconds(1));

		assertThat(acquired.get()).as("pending acquire is served after the check times out").isNotNull();
		assertThat(acquired.get().poolable()).isEqualTo("resource-2");
		assertThat(pool.pendingAcquireSize()).isEqualTo(0);
		assertThat(allocations).as("exactly one replacement allocated").hasValue(2);
	}

	/**
	 * Destroying a resource returns its allocation permit as soon as {@code destroyPoolable} is invoked, not when
	 * the destroy handler's {@link org.reactivestreams.Publisher} terminates. A pending acquire must be served from
	 * that permit right away, even if the destroy handler never completes and another check is still in flight.
	 */
	@Test
	void pendingAcquireIsServedWhenFailedCheckDestroyNeverCompletesAndAnotherCheckIsInFlight() {
		AtomicInteger allocations = new AtomicInteger();
		Sinks.One<Boolean> firstCheck = Sinks.one();
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.fromCallable(() -> "resource-" + allocations.incrementAndGet()))
				           .sizeBetween(2, 2)
				           .destroyHandler(s -> Mono.never()) //asynchronous destroy that never terminates
				           .healthCheck((s, meta) -> "resource-1".equals(s) ? firstCheck.asMono() : Mono.never())
				           .healthCheckParallelism(2)
				           .healthCheckInBackground(Duration.ofSeconds(10), vts)
				           .buildConfig());

		pool.warmup().block();
		vts.advanceTimeBy(Duration.ofSeconds(10));
		assertThat(pool.idleSize()).as("both resources under check").isEqualTo(0);

		AtomicReference<PooledRef<String>> acquired = new AtomicReference<>();
		pool.acquire().subscribe(acquired::set);
		assertThat(pool.pendingAcquireSize()).as("acquire is queued as pending").isEqualTo(1);

		firstCheck.tryEmitValue(false);

		assertThat(acquired.get()).as("pending acquire is served from the permit the destroy returned").isNotNull();
		assertThat(acquired.get().poolable()).isEqualTo("resource-3");
		assertThat(pool.pendingAcquireSize()).isEqualTo(0);
		assertThat(allocations).as("exactly one replacement allocated").hasValue(3);
	}

	/**
	 * A healthy resource must go back to its original place in the reuse order: with LRU and idle resources
	 * released in order 1 then 2, checking resource-1 must not make resource-2 the next one acquired.
	 */
	@Test
	void healthyResourceKeepsItsPlaceInLruReuseOrder() {
		AtomicInteger allocations = new AtomicInteger();
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.fromCallable(() -> "resource-" + allocations.incrementAndGet()))
				           .sizeBetween(2, 2)
				           .idleResourceReuseLruOrder()
				           .healthCheck((s, meta) -> Mono.just(true))
				           .healthCheckInBackground(Duration.ofSeconds(10), vts)
				           .buildConfig());

		pool.warmup().block();
		vts.advanceTimeBy(Duration.ofSeconds(10));

		PooledRef<String> acquired = pool.acquire().block();
		assertThat(acquired).isNotNull();
		assertThat(acquired.poolable()).as("least recently used resource is still acquired first").isEqualTo("resource-1");
	}

	/**
	 * MRU counterpart of {@link #healthyResourceKeepsItsPlaceInLruReuseOrder()}: checking resource-1 must not
	 * make it the next one acquired ahead of the more recently used resource-2.
	 */
	@Test
	void healthyResourceKeepsItsPlaceInMruReuseOrder() {
		AtomicInteger allocations = new AtomicInteger();
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.fromCallable(() -> "resource-" + allocations.incrementAndGet()))
				           .sizeBetween(2, 2)
				           .idleResourceReuseMruOrder()
				           .healthCheck((s, meta) -> Mono.just(true))
				           .healthCheckInBackground(Duration.ofSeconds(10), vts)
				           .buildConfig());

		pool.warmup().block();
		vts.advanceTimeBy(Duration.ofSeconds(10));

		PooledRef<String> acquired = pool.acquire().block();
		assertThat(acquired).isNotNull();
		assertThat(acquired.poolable()).as("most recently used resource is still acquired first").isEqualTo("resource-2");
	}

	/**
	 * Checks resolve independently: a check that never completes (no timeout configured) only occupies its own
	 * slot out of {@code healthCheckParallelism}, while the other idle resources keep getting checked.
	 */
	@Test
	void stalledCheckDoesNotStopLaterChecksOfOtherResources() {
		List<String> checkedOrder = new CopyOnWriteArrayList<>();
		AtomicInteger allocations = new AtomicInteger();
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.fromCallable(() -> "resource-" + allocations.incrementAndGet()))
				           .sizeBetween(3, 3)
				           .healthCheck((s, meta) -> {
					           checkedOrder.add(s);
					           return "resource-1".equals(s) ? Mono.never() : Mono.just(true);
				           })
				           .healthCheckParallelism(2)
				           .healthCheckInBackground(Duration.ofSeconds(10), vts)
				           .buildConfig());

		pool.warmup().block();
		for (int i = 0; i < 3; i++) {
			vts.advanceTimeBy(Duration.ofSeconds(10));
		}

		assertThat(checkedOrder)
				.as("resource-1 stays stalled in its slot while the remaining slot keeps rotating over the others")
				.containsExactly("resource-1", "resource-2", "resource-3", "resource-2");
		assertThat(pool.idleSize()).as("resources 2 and 3 remain idle").isEqualTo(2);
	}

	/**
	 * A release creates its ref and can be delayed before appending it to the idle deque. The reuse order is the
	 * deque's actual order, not the order refs were created in: if resource B entered the deque, was taken out for a
	 * check, and resource A was appended (late) in the meantime, B must go back in front of A.
	 */
	@Test
	void healthyResourceGoesBackAtItsActualDequePositionNotItsCreationOrder() {
		Sinks.One<Boolean> checkOfB = Sinks.one();
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.just("unused"))
				           .sizeBetween(0, 2)
				           .idleResourceReuseLruOrder()
				           .healthCheck((s, meta) -> checkOfB.asMono())
				           .healthCheckInBackground(Duration.ofSeconds(10), vts)
				           .buildConfig());

		//A's release creates its ref first, then pauses before appending it
		SimpleDequePool.QueuePooledRef<String> a = pool.createSlot("A");
		SimpleDequePool.QueuePooledRef<String> b = pool.createSlot("B");
		assertThat(pool.idleResources).isNotNull();
		pool.idleResources.offerLast(b);
		pool.incrementIdle();

		vts.advanceTimeBy(Duration.ofSeconds(10));
		assertThat(pool.healthChecksInFlight).as("B is under check").containsOnlyKeys(b);

		//A's release resumes
		pool.idleResources.offerLast(a);
		pool.incrementIdle();

		checkOfB.tryEmitValue(true);

		PooledRef<String> acquired = pool.acquire().block();
		assertThat(acquired).isNotNull();
		assertThat(acquired.poolable()).as("B entered the idle deque before A, so LRU still hands out B first").isEqualTo("B");
	}

	/**
	 * Disposing while checks are being started (here: from within the first check, while the second one hasn't
	 * been started yet) must never destroy a resource before its check starts, nor while its check is still running.
	 */
	@Test
	void disposeWhileChecksAreBeingStartedNeverDestroysAResourceBeforeOrDuringItsCheck() {
		Set<String> underCheck = ConcurrentHashMap.newKeySet();
		List<String> destroyed = new CopyOnWriteArrayList<>();
		List<String> violations = new CopyOnWriteArrayList<>();
		AtomicReference<SimpleDequePool<String>> poolRef = new AtomicReference<>();
		AtomicInteger allocations = new AtomicInteger();
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.fromCallable(() -> "resource-" + allocations.incrementAndGet()))
				           .sizeBetween(2, 2)
				           .destroyHandler(s -> Mono.fromRunnable(() -> {
					           if (underCheck.contains(s)) {
						           violations.add("destroyed while under check: " + s);
					           }
					           destroyed.add(s);
				           }))
				           .healthCheck((s, meta) -> {
					           if (destroyed.contains(s)) {
						           violations.add("checked after being destroyed: " + s);
					           }
					           underCheck.add(s);
					           if ("resource-1".equals(s)) {
						           poolRef.get().disposeLater().subscribe();
					           }
					           return Mono.<Boolean>never().doFinally(sig -> underCheck.remove(s));
				           })
				           .healthCheckParallelism(2)
				           .healthCheckInBackground(Duration.ofSeconds(10), vts)
				           .buildConfig());
		poolRef.set(pool);

		pool.warmup().block();
		vts.advanceTimeBy(Duration.ofSeconds(10));

		assertThat(violations).isEmpty();
		assertThat(destroyed).as("both resources destroyed exactly once").containsExactlyInAnyOrder("resource-1", "resource-2");
		assertThat(underCheck).as("checks cancelled").isEmpty();
		assertThat(pool.healthChecksInFlight).isEmpty();
	}

	/**
	 * When disposal leaves the destroy of resources whose checks are being started to the thread starting them,
	 * the {@code disposeLater()} {@link Mono} must still only complete once those destroys have, and must surface
	 * their errors.
	 */
	@Test
	void disposeLaterAwaitsDestroysDeferredToTheThreadStartingTheChecks() {
		Map<String, Sinks.Empty<Void>> destroys = new ConcurrentHashMap<>();
		AtomicReference<SimpleDequePool<String>> poolRef = new AtomicReference<>();
		AtomicBoolean disposeCompleted = new AtomicBoolean();
		AtomicReference<Throwable> disposeError = new AtomicReference<>();
		AtomicInteger allocations = new AtomicInteger();
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.fromCallable(() -> "resource-" + allocations.incrementAndGet()))
				           .sizeBetween(2, 2)
				           .destroyHandler(s -> destroys.computeIfAbsent(s, k -> Sinks.empty()).asMono())
				           .healthCheck((s, meta) -> {
					           if ("resource-1".equals(s)) {
						           poolRef.get().disposeLater().subscribe(v -> {}, disposeError::set, () -> disposeCompleted.set(true));
					           }
					           return Mono.never();
				           })
				           .healthCheckParallelism(2)
				           .healthCheckInBackground(Duration.ofSeconds(10), vts)
				           .buildConfig());
		poolRef.set(pool);

		pool.warmup().block();
		vts.advanceTimeBy(Duration.ofSeconds(10));

		assertThat(destroys).as("both deferred destroys started").containsOnlyKeys("resource-1", "resource-2");
		assertThat(disposeCompleted).as("dispose waits for the deferred destroys").isFalse();
		assertThat(disposeError).hasValue(null);

		destroys.get("resource-1").tryEmitEmpty();
		assertThat(disposeCompleted).as("dispose still waits for resource-2").isFalse();
		assertThat(disposeError).hasValue(null);

		destroys.get("resource-2").tryEmitError(new IllegalStateException("destroy failed"));
		assertThat(disposeError.get()).as("deferred destroy error surfaces through disposeLater()")
		                              .isInstanceOf(IllegalStateException.class)
		                              .hasMessage("destroy failed");
	}

	/**
	 * Disposing right after the tick took its candidates out of the idle deque, but before their checks started:
	 * {@code disposeLater()} must still find those resources, wait for their destroy and surface its error, and no
	 * check may be started on them afterwards.
	 */
	@Test
	void disposeBetweenCandidateSelectionAndCheckStartAwaitsTheirDestroy() {
		AtomicInteger checks = new AtomicInteger();
		Sinks.Empty<Void> destroy = Sinks.empty();
		AtomicBoolean disposeCompleted = new AtomicBoolean();
		AtomicReference<Throwable> disposeError = new AtomicReference<>();
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		PoolConfig<String> config = PoolBuilder.from(Mono.just("resource"))
		                                       .sizeBetween(1, 1)
		                                       .destroyHandler(s -> destroy.asMono())
		                                       .healthCheck((s, meta) -> {
			                                       checks.incrementAndGet();
			                                       return Mono.just(true);
		                                       })
		                                       .healthCheckInBackground(Duration.ofSeconds(10), vts)
		                                       .buildConfig();
		SimpleDequePool<String> pool = new SimpleDequePool<String>(config) {
			@Override
			void startHealthChecks(List<QueuePooledRef<String>> candidates) {
				//shutdown runs in the window between taking candidates out of idleResources and starting their checks
				disposeLater().subscribe(v -> {}, disposeError::set, () -> disposeCompleted.set(true));
				super.startHealthChecks(candidates);
			}
		};

		pool.warmup().block();
		vts.advanceTimeBy(Duration.ofSeconds(10));

		assertThat(checks).as("no check started on a resource of a disposed pool").hasValue(0);
		assertThat(disposeCompleted).as("dispose waits for the candidate's destroy").isFalse();

		destroy.tryEmitError(new IllegalStateException("destroy failed"));

		assertThat(disposeError.get()).as("candidate's destroy error surfaces through disposeLater()")
		                              .isInstanceOf(IllegalStateException.class)
		                              .hasMessage("destroy failed");
		assertThat(pool.healthChecksInFlight).isEmpty();
	}

	/**
	 * Disposing while a healthy resource is being reinserted into the idle deque, ie. while it is out of the deque
	 * and out of the health check tracking structures: {@code disposeLater()} must still wait for its destroy and
	 * surface its error, as well as those of the resources it destroys from the deque itself.
	 */
	@Test
	void disposeDuringReinsertionAwaitsTheDestroyOfTheResourcesBeingMoved() {
		Map<String, Sinks.Empty<Void>> destroys = new ConcurrentHashMap<>();
		AtomicBoolean disposeCompleted = new AtomicBoolean();
		AtomicReference<Throwable> disposeError = new AtomicReference<>();
		AtomicInteger allocations = new AtomicInteger();
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		PoolConfig<String> config = PoolBuilder.from(Mono.fromCallable(() -> "resource-" + allocations.incrementAndGet()))
		                                       .sizeBetween(2, 2)
		                                       .destroyHandler(s -> destroys.computeIfAbsent(s, k -> Sinks.empty()).asMono())
		                                       .healthCheck((s, meta) -> Mono.just(true))
		                                       .healthCheckInBackground(Duration.ofSeconds(10), vts)
		                                       .buildConfig();
		SimpleDequePool<String> pool = new SimpleDequePool<String>(config) {
			@Override
			void insertInIdleOrder(Deque<QueuePooledRef<String>> resources, QueuePooledRef<String> ref) {
				//shutdown runs while ref is only tracked by the reinsertion
				disposeLater().subscribe(v -> {}, disposeError::set, () -> disposeCompleted.set(true));
				super.insertInIdleOrder(resources, ref);
			}
		};

		pool.warmup().block();
		vts.advanceTimeBy(Duration.ofSeconds(10));

		assertThat(destroys).as("both resources being destroyed").containsOnlyKeys("resource-1", "resource-2");
		destroys.get("resource-2").tryEmitEmpty();
		assertThat(disposeCompleted).as("dispose waits for the destroy of the resource being reinserted").isFalse();
		assertThat(disposeError).hasValue(null);

		destroys.get("resource-1").tryEmitError(new IllegalStateException("destroy failed"));

		assertThat(disposeError.get()).as("destroy error of the resource being reinserted surfaces through disposeLater()")
		                              .isInstanceOf(IllegalStateException.class)
		                              .hasMessage("destroy failed");
		assertThat(pool.pendingHandoffs).isEmpty();
	}

	/**
	 * A healthy resource is handed to a pending acquire synchronously (default immediate acquisition scheduler).
	 * If that borrower's callback disposes the pool and blocks on it, disposal must not wait on the health check
	 * that is delivering the resource, which can only finish once that callback returns.
	 */
	@Test
	void pendingAcquireCallbackCanBlockOnDisposeWhenServedByAHealthyResource() {
		Sinks.One<Boolean> healthCheckSink = Sinks.one();
		AtomicReference<Throwable> disposeFailure = new AtomicReference<>();
		AtomicBoolean disposed = new AtomicBoolean();
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.just("the-one-resource"))
				           .sizeBetween(1, 1)
				           .healthCheck((s, meta) -> healthCheckSink.asMono())
				           .healthCheckInBackground(Duration.ofSeconds(10), vts)
				           .buildConfig());

		pool.warmup().block();
		vts.advanceTimeBy(Duration.ofSeconds(10));

		pool.acquire().subscribe(ref -> {
			try {
				pool.disposeLater().block(Duration.ofSeconds(5));
				disposed.set(true);
			}
			catch (Throwable t) {
				disposeFailure.set(t);
			}
		});
		assertThat(pool.pendingAcquireSize()).as("acquire is queued as pending").isEqualTo(1);

		healthCheckSink.tryEmitValue(true);

		assertThat(disposeFailure).as("blocking on dispose from the borrower callback doesn't deadlock").hasValue(null);
		assertThat(disposed).as("dispose completed from within the borrower callback").isTrue();
		assertThat(pool.pendingHandoffs).isEmpty();
	}

	/**
	 * A health check publisher can emit its result synchronously from within subscribe() and keep running setup code
	 * afterwards. Until subscribe() returns, the resource must not be handed back nor destroyed, even by a disposal
	 * happening at that point.
	 */
	@Test
	void resourceIsNotDestroyedWhileItsSynchronousCheckIsStillSubscribing() {
		List<String> destroyed = new CopyOnWriteArrayList<>();
		AtomicReference<String> violation = new AtomicReference<>();
		AtomicBoolean disposeCompleted = new AtomicBoolean();
		AtomicReference<SimpleDequePool<String>> poolRef = new AtomicReference<>();
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.just("resource"))
				           .sizeBetween(1, 1)
				           .destroyHandler(s -> Mono.fromRunnable(() -> destroyed.add(s)))
				           .healthCheck((s, meta) -> Mono.create(sink -> {
					           sink.success(true);
					           //the publisher's setup code keeps running after it emitted, and disposal happens meanwhile
					           poolRef.get().disposeLater().subscribe(v -> {}, e -> {}, () -> disposeCompleted.set(true));
					           if (destroyed.contains(s)) {
						           violation.set("destroyed while its check was still subscribing: " + s);
					           }
				           }))
				           .healthCheckInBackground(Duration.ofSeconds(10), vts)
				           .buildConfig());
		poolRef.set(pool);

		pool.warmup().block();
		vts.advanceTimeBy(Duration.ofSeconds(10));

		assertThat(violation).hasValue(null);
		assertThat(destroyed).as("destroyed once its check finished subscribing").containsExactly("resource");
		assertThat(disposeCompleted).as("dispose completed once the resource was destroyed").isTrue();
		assertThat(pool.healthChecksInFlight).isEmpty();
	}

	/**
	 * A check that resolved synchronously must not let its resource be checked again by another tick while its own
	 * subscribe() hasn't returned yet: the earlier check's registration could then be mistaken for the later one's,
	 * cancelling the later check and stranding its resource.
	 */
	@Test
	void earlierCheckStillSubscribingCannotInterfereWithALaterCheckOfTheSameResource() throws Exception {
		AtomicInteger checks = new AtomicInteger();
		AtomicBoolean laterCheckCancelled = new AtomicBoolean();
		CountDownLatch firstResolved = new CountDownLatch(1);
		CountDownLatch secondRegistered = new CountDownLatch(1);
		CountDownLatch firstTickDone = new CountDownLatch(1);
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.just("resource"))
				           .sizeBetween(1, 1)
				           .healthCheck((s, meta) -> {
					           if (checks.incrementAndGet() == 1) {
						           return Mono.create(sink -> {
							           sink.success(true);
							           firstResolved.countDown();
							           //keep subscribing while the other tick runs (if it can select the resource)
							           awaitLatch(secondRegistered, 500);
						           });
					           }
					           secondRegistered.countDown();
					           awaitLatch(firstTickDone, 5000);
					           return Mono.<Boolean>never().doOnCancel(() -> laterCheckCancelled.set(true));
				           })
				           .buildConfig());

		pool.warmup().block();
		ExecutorService executor = Executors.newFixedThreadPool(2);
		try {
			Future<?> firstTick = executor.submit(() -> {
				pool.healthCheckInBackground();
				firstTickDone.countDown();
			});
			awaitLatch(firstResolved, 5000);
			Future<?> secondTick = executor.submit(pool::healthCheckInBackground);
			firstTick.get(5, TimeUnit.SECONDS);
			secondTick.get(5, TimeUnit.SECONDS);
		}
		finally {
			executor.shutdownNow();
		}

		assertThat(laterCheckCancelled).as("a later check is never cancelled by an earlier one").isFalse();
		if (checks.get() == 1) {
			assertThat(pool.idleSize()).as("resource back to idle").isEqualTo(1);
			assertThat(pool.healthChecksInFlight).isEmpty();
		}
		else {
			assertThat(pool.healthChecksInFlight).as("resource tracked by the later, still running check").hasSize(1);
		}
	}

	/**
	 * A healthy check's pointer left for drainLoop must not outlive disposal: here drainLoop can't take it while
	 * background eviction holds the pool's drain guard, and the pool is disposed meanwhile.
	 */
	@Test
	void disposeDoesNotLeaveHealthyChecksBehindForDrainLoop() throws Exception {
		Sinks.One<Boolean> checkResult = Sinks.one();
		AtomicBoolean blockEviction = new AtomicBoolean();
		CountDownLatch evictionEntered = new CountDownLatch(1);
		CountDownLatch releaseEviction = new CountDownLatch(1);
		AtomicInteger allocations = new AtomicInteger();
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.fromCallable(() -> "resource-" + allocations.incrementAndGet()))
				           .sizeBetween(2, 2)
				           .evictionPredicate((s, meta) -> {
					           if (blockEviction.get()) {
						           evictionEntered.countDown();
						           awaitLatch(releaseEviction, 5000);
					           }
					           return false;
				           })
				           .healthCheck((s, meta) -> checkResult.asMono())
				           .buildConfig());

		pool.warmup().block();
		pool.healthCheckInBackground();
		assertThat(pool.healthChecksInFlight).as("one resource under check").hasSize(1);

		blockEviction.set(true);
		ExecutorService executor = Executors.newSingleThreadExecutor();
		try {
			Future<?> eviction = executor.submit(pool::evictInBackground);
			awaitLatch(evictionEntered, 5000);

			//drainLoop can't run now: the healthy check waits in healthCheckedReturns
			checkResult.tryEmitValue(true);
			pool.disposeLater().block(Duration.ofSeconds(5));

			releaseEviction.countDown();
			eviction.get(5, TimeUnit.SECONDS);
		}
		finally {
			executor.shutdownNow();
		}

		assertThat(pool.healthCheckedReturns).as("nothing left behind for drainLoop on the disposed pool").isEmpty();
		assertThat(pool.healthChecksInFlight).isEmpty();
	}

	/**
	 * A failed check's destroy that terminates after disposal started, but before disposal collected what it has
	 * to wait for, must still have its error surface through {@code disposeLater()}.
	 */
	@Test
	void destroyErrorOfAFailedCheckDuringDisposalSurfacesThroughDisposeLater() {
		Sinks.Empty<Void> failedCheckDestroy = Sinks.empty();
		AtomicInteger allocations = new AtomicInteger();
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.fromCallable(() -> "resource-" + allocations.incrementAndGet()))
				           .sizeBetween(2, 2)
				           .destroyHandler(s -> {
					           if ("resource-1".equals(s)) {
						           return failedCheckDestroy.asMono();
					           }
					           //called by disposeLater() while it destroys the idle resources, before it collects
					           //the pending handoffs: the failed check's destroy fails right then
					           failedCheckDestroy.tryEmitError(new IllegalStateException("destroy failed"));
					           return Mono.empty();
				           })
				           .healthCheck((s, meta) -> Mono.just(!"resource-1".equals(s)))
				           .healthCheckInBackground(Duration.ofSeconds(10), vts)
				           .buildConfig());

		pool.warmup().block();
		vts.advanceTimeBy(Duration.ofSeconds(10));
		assertThat(pool.pendingHandoffs).as("resource-1 destroy in progress").hasSize(1);

		AtomicReference<Throwable> disposeError = new AtomicReference<>();
		pool.disposeLater().subscribe(v -> {}, disposeError::set);

		assertThat(disposeError.get()).as("destroy error surfaces through disposeLater()")
		                              .isInstanceOf(IllegalStateException.class)
		                              .hasMessage("destroy failed");
		assertThat(pool.pendingHandoffs).as("nothing retained after disposal").isEmpty();
	}

	/**
	 * A destroy that already failed must not cut disposal short: {@code disposeLater()} still waits for (and
	 * doesn't cancel) the destroys that are still running, and only then reports the error.
	 */
	@Test
	void failedDestroyDoesNotCancelOtherDestroysDuringDisposal() {
		Sinks.Empty<Void> failedCheckDestroy = Sinks.empty();
		Sinks.Empty<Void> pendingDestroy = Sinks.empty();
		AtomicBoolean pendingDestroyCancelled = new AtomicBoolean();
		AtomicInteger allocations = new AtomicInteger();
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.fromCallable(() -> "resource-" + allocations.incrementAndGet()))
				           .sizeBetween(2, 2)
				           .destroyHandler(s -> {
					           if ("resource-1".equals(s)) {
						           return failedCheckDestroy.asMono();
					           }
					           failedCheckDestroy.tryEmitError(new IllegalStateException("destroy failed"));
					           if ("resource-2".equals(s)) {
						           return pendingDestroy.asMono().doOnCancel(() -> pendingDestroyCancelled.set(true));
					           }
					           return Mono.empty();
				           })
				           .healthCheck((s, meta) -> Mono.just(!"resource-1".equals(s)))
				           .healthCheckInBackground(Duration.ofSeconds(10), vts)
				           .buildConfig());

		pool.warmup().block();
		vts.advanceTimeBy(Duration.ofSeconds(10));

		AtomicReference<Throwable> disposeError = new AtomicReference<>();
		AtomicBoolean disposeTerminated = new AtomicBoolean();
		pool.disposeLater().subscribe(v -> {}, e -> {
			disposeError.set(e);
			disposeTerminated.set(true);
		}, () -> disposeTerminated.set(true));

		assertThat(disposeTerminated).as("disposal waits for the still running destroy").isFalse();
		assertThat(pendingDestroyCancelled).as("still running destroy isn't cancelled").isFalse();

		pendingDestroy.tryEmitEmpty();

		assertThat(disposeError.get()).as("destroy error reported once every destroy finished")
		                              .isInstanceOf(IllegalStateException.class)
		                              .hasMessage("destroy failed");
	}

	/**
	 * When disposal races with reinsertion, the reinsertion destroys what it was moving around itself: here the
	 * resource being reinserted and an older one that insertInIdleOrder had set aside. A failed destroy must not
	 * cancel the other: {@code disposeLater()} waits for both before reporting the error.
	 */
	@Test
	void failedDestroyDuringReinsertionDoesNotCancelTheOthers() {
		Sinks.Empty<Void> pendingDestroy = Sinks.empty();
		AtomicBoolean pendingDestroyCancelled = new AtomicBoolean();
		AtomicReference<Throwable> disposeError = new AtomicReference<>();
		AtomicBoolean disposeTerminated = new AtomicBoolean();
		AtomicInteger allocations = new AtomicInteger();
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		PoolConfig<String> config = PoolBuilder.from(Mono.fromCallable(() -> "resource-" + allocations.incrementAndGet()))
		                                       .sizeBetween(2, 2)
		                                       .destroyHandler(s -> "resource-1".equals(s)
				                                       ? Mono.error(new IllegalStateException("destroy failed"))
				                                       : pendingDestroy.asMono().doOnCancel(() -> pendingDestroyCancelled.set(true)))
		                                       .healthCheck((s, meta) -> Mono.just(true))
		                                       .healthCheckInBackground(Duration.ofSeconds(10), vts)
		                                       .buildConfig();
		SimpleDequePool<String> pool = new SimpleDequePool<String>(config) {
			@Override
			void insertInIdleOrder(Deque<QueuePooledRef<String>> resources, QueuePooledRef<String> ref) {
				//like insertInIdleOrder itself, set an idle resource aside, and have disposal happen meanwhile
				QueuePooledRef<String> setAside = resources.pollFirst();
				disposeLater().subscribe(v -> {}, e -> {
					disposeError.set(e);
					disposeTerminated.set(true);
				}, () -> disposeTerminated.set(true));
				super.insertInIdleOrder(resources, ref);
				if (setAside != null) {
					resources.offerFirst(setAside);
				}
			}
		};

		pool.warmup().block();
		vts.advanceTimeBy(Duration.ofSeconds(10));

		assertThat(disposeTerminated).as("disposal waits for the still running destroy").isFalse();
		assertThat(pendingDestroyCancelled).as("still running destroy isn't cancelled").isFalse();

		pendingDestroy.tryEmitEmpty();

		assertThat(disposeError.get()).as("destroy error reported once every destroy finished")
		                              .isInstanceOf(IllegalStateException.class)
		                              .hasMessage("destroy failed");
	}

	private static void awaitLatch(CountDownLatch latch, long millis) {
		try {
			latch.await(millis, TimeUnit.MILLISECONDS);
		}
		catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
	}

	/**
	 * If the pool is disposed while the next health check tick is being scheduled (after
	 * {@code scheduleHealthCheck()} checked for disposal, but before it stored the new task), the new task must not
	 * stay scheduled on the disposed pool.
	 */
	@Test
	void taskScheduledWhileDisposingIsCancelled() {
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		AtomicReference<SimpleDequePool<String>> poolRef = new AtomicReference<>();
		AtomicInteger schedules = new AtomicInteger();
		Scheduler disposingOnSecondSchedule = new Scheduler() {
			@Override
			public Disposable schedule(Runnable task) {
				return vts.schedule(task);
			}

			@Override
			public Disposable schedule(Runnable task, long delay, TimeUnit unit) {
				if (schedules.incrementAndGet() == 2) {
					poolRef.get().disposeLater().block();
				}
				return vts.schedule(task, delay, unit);
			}

			@Override
			public Worker createWorker() {
				return vts.createWorker();
			}
		};
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.just("resource"))
				           .sizeBetween(1, 1)
				           .healthCheck((s, meta) -> Mono.just(true))
				           .healthCheckInBackground(Duration.ofSeconds(10), disposingOnSecondSchedule)
				           .buildConfig());
		poolRef.set(pool);

		pool.warmup().block();
		vts.advanceTimeBy(Duration.ofSeconds(10));

		assertThat(schedules).as("the first tick rescheduled while the pool got disposed").hasValue(2);
		assertThat(pool.isDisposed()).isTrue();
		assertThat(pool.healthCheckTask).isNotNull();
		assertThat(pool.healthCheckTask.isDisposed()).as("task scheduled during dispose is cancelled").isTrue();
	}

	/**
	 * The warmup started after a failed check reserves a permit and allocates a replacement. If the pool is disposed
	 * before that allocation completes, the replacement must be destroyed and its permit returned, not leaked.
	 */
	@Test
	void replacementAllocatedAfterDisposeIsDestroyedAndItsPermitReturned() {
		AtomicInteger allocations = new AtomicInteger();
		Sinks.One<String> lateAllocation = Sinks.one();
		List<String> destroyed = new CopyOnWriteArrayList<>();
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.defer(() -> allocations.incrementAndGet() == 1 ? Mono.just("resource-1") : lateAllocation.asMono()))
				           .sizeBetween(1, 1)
				           .destroyHandler(s -> Mono.fromRunnable(() -> destroyed.add(s)))
				           .healthCheck((s, meta) -> Mono.just(false))
				           .healthCheckInBackground(Duration.ofSeconds(10), vts)
				           .buildConfig());

		pool.warmup().block();
		vts.advanceTimeBy(Duration.ofSeconds(10));
		assertThat(destroyed).as("unhealthy resource destroyed").containsExactly("resource-1");
		assertThat(allocations).as("replacement allocation in progress").hasValue(2);

		pool.disposeLater().block();
		lateAllocation.tryEmitValue("resource-2");

		assertThat(destroyed).as("late replacement destroyed").containsExactly("resource-1", "resource-2");
		assertThat(pool.poolConfig.allocationStrategy().permitGranted()).as("all permits returned").isZero();
	}

	@Test
	void timeoutCausesResourceToBeTreatedAsUnhealthy() {
		AtomicInteger destructions = new AtomicInteger();
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.just("example"))
				           .sizeBetween(1, 1)
				           .destroyHandler(s -> Mono.fromRunnable(destructions::incrementAndGet))
				           .healthCheck((s, meta) -> Mono.never()) //never resolves on its own
				           .healthCheckTimeout(Duration.ofSeconds(1))
				           .healthCheckInBackground(Duration.ofSeconds(10), vts)
				           .buildConfig());

		pool.warmup().block();

		vts.advanceTimeBy(Duration.ofSeconds(10));
		assertThat(destructions).as("not yet timed out").hasValue(0);

		vts.advanceTimeBy(Duration.ofSeconds(1));
		assertThat(destructions).as("destroyed after timeout").hasValue(1);
	}

	@Test
	void errorFromHealthCheckIsTreatedAsUnhealthy() {
		AtomicInteger destructions = new AtomicInteger();
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.just("example"))
				           .sizeBetween(1, 1)
				           .destroyHandler(s -> Mono.fromRunnable(destructions::incrementAndGet))
				           .healthCheck((s, meta) -> Mono.error(new IllegalStateException("boom")))
				           .healthCheckInBackground(Duration.ofSeconds(10), vts)
				           .buildConfig());

		pool.warmup().block();

		vts.advanceTimeBy(Duration.ofSeconds(10));

		assertThat(destructions).as("errored check treated as unhealthy").hasValue(1);
	}

	@Test
	void healthCheckParallelismBoundsResourcesPulledPerSweep() {
		AtomicInteger concurrentChecks = new AtomicInteger();
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.just("example"))
				           .sizeBetween(3, 3)
				           .healthCheck((s, meta) -> {
					           concurrentChecks.incrementAndGet();
					           return Mono.never(); //never resolves, so we can observe the in-flight state
				           })
				           .healthCheckParallelism(2)
				           .healthCheckInBackground(Duration.ofSeconds(10), vts)
				           .buildConfig());

		pool.warmup().block();
		assertThat(pool.idleSize()).isEqualTo(3);

		vts.advanceTimeBy(Duration.ofSeconds(10));

		assertThat(concurrentChecks).as("only up to parallelism checks started").hasValue(2);
		assertThat(pool.idleSize()).as("remaining resource still idle/available").isEqualTo(1);
	}

	/**
	 * With parallelism 1 (or more generally parallelism &lt; idle count), a sweep only checks a subset of the
	 * idle resources at a time. Candidates must be picked least recently checked first, otherwise successive
	 * sweeps keep re-picking the same resource(s) and the rest of the idle set is never checked. This asserts full round-robin coverage across several sweeps,
	 * including wrap-around back to the first resource.
	 */
	@Test
	void repeatedSweepsRotateThroughAllIdleResourcesInsteadOfRecheckingTheSameOne() {
		List<String> checkedOrder = new CopyOnWriteArrayList<>();
		AtomicInteger allocations = new AtomicInteger();
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.fromCallable(() -> "resource-" + allocations.incrementAndGet()))
				           .sizeBetween(3, 3)
				           .healthCheck((s, meta) -> {
					           checkedOrder.add(s);
					           return Mono.just(true);
				           })
				           .healthCheckParallelism(1)
				           .healthCheckInBackground(Duration.ofSeconds(10), vts)
				           .buildConfig());

		pool.warmup().block();
		assertThat(pool.idleSize()).isEqualTo(3);

		//4 sweeps: one full rotation over the 3 idle resources, plus one to prove it wraps back around
		for (int i = 0; i < 4; i++) {
			vts.advanceTimeBy(Duration.ofSeconds(10));
		}

		assertThat(checkedOrder)
				.as("every idle resource gets checked in turn, then wraps back around, instead of only the first ever being revisited")
				.containsExactly("resource-1", "resource-2", "resource-3", "resource-1");
		assertThat(allocations).as("no resource was destroyed/reallocated, all checks were healthy").hasValue(3);
		assertThat(pool.idleSize()).as("all resources remain idle").isEqualTo(3);
	}

	@Test
	void sweepBacksOffWhenThereArePendingAcquires() {
		AtomicInteger invocations = new AtomicInteger();
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.just("example"))
				           .sizeBetween(1, 1)
				           .healthCheck((s, meta) -> {
					           invocations.incrementAndGet();
					           return Mono.just(true);
				           })
				           .healthCheckInBackground(Duration.ofSeconds(10), vts)
				           .buildConfig());

		pool.warmup().block();
		pool.pendingSize = 1; //simulate an in-flight pending acquire, same-package test access

		vts.advanceTimeBy(Duration.ofSeconds(10));

		assertThat(invocations).as("sweep backed off due to pool activity").hasValue(0);
		assertThat(pool.idleSize()).as("idle resource untouched").isEqualTo(1);
	}

	@Test
	void disposeLaterCancelsHealthCheckTask() {
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.just("example"))
				           .healthCheck((s, meta) -> Mono.just(true))
				           .healthCheckInBackground(Duration.ofSeconds(10), vts)
				           .buildConfig());

		assertThat(pool.healthCheckTask).isNotNull();
		assertThat(pool.healthCheckTask.isDisposed()).isFalse();

		pool.disposeLater().block();

		assertThat(pool.healthCheckTask.isDisposed()).as("background task cancelled on dispose").isTrue();
	}

	/**
	 * A resource pulled out of {@code idleResources} for an in-flight background health check is not tracked
	 * anywhere else. If the {@link PoolConfig#healthCheck()} publisher never emits (the documented default has
	 * no timeout) and {@code disposeLater()} is called while the check is still pending, the resource must
	 * still be destroyed and its allocation permit returned - it must not be silently leaked.
	 */
	@Test
	void disposeLaterDestroysResourceStuckInAnInFlightHealthCheck() {
		AtomicInteger destructions = new AtomicInteger();
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.just("example"))
				           .sizeBetween(1, 1)
				           .destroyHandler(s -> Mono.fromRunnable(destructions::incrementAndGet))
				           .healthCheck((s, meta) -> Mono.never()) //never resolves, no timeout configured
				           .healthCheckInBackground(Duration.ofSeconds(10), vts)
				           .buildConfig());

		pool.warmup().block();
		vts.advanceTimeBy(Duration.ofSeconds(10));
		assertThat(pool.idleSize()).as("resource pulled out for the (hanging) check").isEqualTo(0);

		pool.disposeLater().block();

		assertThat(destructions)
				.as("resource stuck in an in-flight health check is still destroyed on dispose, not leaked")
				.hasValue(1);
	}

	/**
	 * Disposing an in-flight check's subscription must not reschedule the health check task: a sweep-level
	 * {@code doFinally} that ran synchronously on cancellation used to call
	 * {@code scheduleHealthCheck()} unconditionally - re-arming a brand new {@code healthCheckTask} right after
	 * {@code disposeLater()} had just disposed the previous one. That leaves the pool with a live, un-disposed
	 * background task after shutdown.
	 */
	@Test
	void disposingAnInFlightSweepDoesNotRescheduleAfterDispose() {
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.just("example"))
				           .sizeBetween(1, 1)
				           .healthCheck((s, meta) -> Mono.never()) //never resolves: sweep stays in flight
				           .healthCheckInBackground(Duration.ofSeconds(10), vts)
				           .buildConfig());

		pool.warmup().block();
		vts.advanceTimeBy(Duration.ofSeconds(10));
		assertThat(pool.healthChecksInFlight).as("check is in flight").hasSize(1);

		pool.disposeLater().block();

		assertThat(pool.healthCheckTask)
				.as("no new task scheduled behind disposeLater()'s back")
				.isNotNull();
		assertThat(pool.healthCheckTask.isDisposed())
				.as("the task disposeLater() disposed must stay disposed, not be replaced by a fresh scheduled one")
				.isTrue();
	}

	/**
	 * {@code healthCheckInBackground()}'s early backoff (pool activity / lost the WIP race) and empty-candidate
	 * paths also call {@code scheduleHealthCheck()}, without themselves checking disposal - if a tick happens
	 * to reach either path in the (narrow, real) window where the pool has just been disposed, they'd re-arm a
	 * task the same way the doFinally path used to. The guard belongs inside {@code scheduleHealthCheck()}
	 * itself so every caller - present or future - is covered unconditionally, not just the doFinally one.
	 */
	@Test
	void scheduleHealthCheckNeverArmsANewTaskOnceDisposed() {
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.just("example"))
				           .healthCheckInBackground(Duration.ofSeconds(10), vts)
				           .buildConfig());

		pool.disposeLater().block();
		assertThat(pool.healthCheckTask.isDisposed()).as("disposed by disposeLater()").isTrue();

		//simulates any caller (backoff/empty-candidate paths, doFinally, or a future one) reaching
		//scheduleHealthCheck() after the pool is already disposed
		pool.scheduleHealthCheck();

		assertThat(pool.healthCheckTask)
				.as("still the same already-disposed task disposeLater() left behind")
				.isNotNull();
		assertThat(pool.healthCheckTask.isDisposed())
				.as("scheduleHealthCheck() must refuse to arm a new task once the pool is disposed, regardless of caller")
				.isTrue();
	}

	/**
	 * {@code healthChecksInFlight} must only ever contain refs whose check hasn't resolved yet. If one
	 * candidate in a batch resolves healthy (and gets reoffered, then acquired by a live borrower) while another
	 * candidate from the *same* batch is still pending, {@code disposeLater()} must not destroy the acquired one
	 * just because the batch as a whole isn't finished - that would destroy a resource out from under the
	 * borrower currently holding it, without their knowledge.
	 */
	@Test
	void disposeDoesNotDestroyAnAlreadyAcquiredResourceFromTheSameHealthCheckBatch() {
		List<String> destroyedPoolables = new CopyOnWriteArrayList<>();
		VirtualTimeScheduler vts = VirtualTimeScheduler.create();
		SimpleDequePool<String> pool = new SimpleDequePool<>(
				PoolBuilder.from(Mono.fromCallable(new AtomicInteger()::incrementAndGet).map(n -> "resource-" + n))
				           .sizeBetween(2, 2)
				           .destroyHandler(s -> Mono.fromRunnable(() -> destroyedPoolables.add(s)))
				           //resource-1 resolves immediately as healthy, resource-2 hangs forever: both are
				           //part of the same sweep batch (healthCheckParallelism(2))
				           .healthCheck((s, meta) -> "resource-1".equals(s) ? Mono.just(true) : Mono.never())
				           .healthCheckParallelism(2)
				           .healthCheckInBackground(Duration.ofSeconds(10), vts)
				           .buildConfig());

		pool.warmup().block();
		vts.advanceTimeBy(Duration.ofSeconds(10));

		//resource-1's check already resolved and was reoffered; resource-2's check is still pending
		assertThat(pool.idleSize()).as("resource-1 reoffered, resource-2 still checked out").isEqualTo(1);

		PooledRef<String> acquired = pool.acquire().block();
		assertThat(acquired).isNotNull();
		assertThat(acquired.poolable()).as("the only idle resource is the one that already resolved").isEqualTo("resource-1");

		pool.disposeLater().block();

		assertThat(destroyedPoolables)
				.as("acquired resource must not be destroyed while still held by its borrower")
				.doesNotContain("resource-1");
		assertThat(destroyedPoolables)
				.as("the genuinely still-hanging resource is destroyed by dispose as usual")
				.containsExactly("resource-2");

		acquired.release().block();
		assertThat(destroyedPoolables)
				.as("once released (pool already disposed), the resource is cleaned up through the normal release path")
				.contains("resource-1");
	}

	/**
	 * Background eviction ({@code evictInBackground()}) and the background health check sweep
	 * ({@code healthCheckInBackground()}) both mutate {@code idleResources}/{@code idleSize}. Without sharing the
	 * pool's {@code WIP} exclusion guard, a ref could be polled by the health check sweep at the same time
	 * eviction's iterator is independently destroying it: both sides would {@code decrementIdle()} for what is
	 * really a single removal, and the health check could later re-offer a ref that eviction already destroyed.
	 * <p>
	 * Runs both reapers from separate threads, synchronized to start together via a {@link CyclicBarrier} to
	 * maximize contention on the same set of idle refs, repeated over many iterations. Regardless of which
	 * reaper "wins" a given ref on a given run (the outcome is legitimately nondeterministic), the invariants
	 * below must always hold.
	 */
	@Test
	void concurrentEvictionAndHealthCheckDoNotCorruptIdleAccounting() throws Exception {
		int iterations = 300;
		int poolSize = 4;
		ExecutorService executor = Executors.newFixedThreadPool(2);
		try {
			for (int i = 0; i < iterations; i++) {
				AtomicInteger destroyCount = new AtomicInteger();
				List<String> destroyedPoolables = new CopyOnWriteArrayList<>();
				SimpleDequePool<String> pool = new SimpleDequePool<>(
						PoolBuilder.from(Mono.fromCallable(() -> "resource-" + System.nanoTime()))
						           .sizeBetween(poolSize, poolSize)
						           //evict everything: maximizes contention against the health check sweep below
						           .evictionPredicate((s, meta) -> true)
						           //always healthy: any ref the sweep grabs gets re-offered, contending with eviction
						           .healthCheck((s, meta) -> Mono.just(true))
						           .healthCheckParallelism(poolSize)
						           .destroyHandler(s -> Mono.fromRunnable(() -> {
							           destroyCount.incrementAndGet();
							           destroyedPoolables.add(s);
						           }))
						           .buildConfig());
				pool.warmup().block();
				assertThat(pool.idleSize()).isEqualTo(poolSize);

				CyclicBarrier barrier = new CyclicBarrier(2);
				Runnable runEviction = () -> {
					awaitBarrier(barrier);
					pool.evictInBackground();
				};
				Runnable runHealthCheck = () -> {
					awaitBarrier(barrier);
					pool.healthCheckInBackground();
				};

				Future<?> evictionFuture = executor.submit(runEviction);
				Future<?> healthCheckFuture = executor.submit(runHealthCheck);
				evictionFuture.get(5, TimeUnit.SECONDS);
				healthCheckFuture.get(5, TimeUnit.SECONDS);

				int finalIdleSize = pool.idleSize();
				int finalDestroyCount = destroyCount.get();

				assertThat(finalIdleSize).as("iteration %d: idleSize never goes negative", i).isGreaterThanOrEqualTo(0);
				assertThat(finalIdleSize + finalDestroyCount)
						.as("iteration %d: every resource is either still idle or destroyed exactly once, no leaks/no double-counting", i)
						.isEqualTo(poolSize);
				assertThat(destroyedPoolables)
						.as("iteration %d: no resource destroyed more than once", i)
						.doesNotHaveDuplicates();

				Deque<SimpleDequePool.QueuePooledRef<String>> remainingIdle = pool.idleResources;
				assertThat(remainingIdle).isNotNull();
				for (SimpleDequePool.QueuePooledRef<String> ref : remainingIdle) {
					assertThat(destroyedPoolables)
							.as("iteration %d: an already-destroyed resource must never reappear as idle/available", i)
							.doesNotContain(ref.poolable);
				}

				pool.disposeLater().block();
			}
		}
		finally {
			executor.shutdownNow();
		}
	}

	/**
	 * Candidates move from {@code idleResources} to {@code healthChecksInFlight} while {@code disposeLater()} may be
	 * running its cleanup pass. If there were a moment where a candidate is in neither (eg. taken out of
	 * {@code idleResources} before being registered), {@code disposeLater()} could miss it entirely, and it would
	 * leak forever if its check never resolves - since a second {@code disposeLater()} call is a no-op once the pool
	 * is already terminated.
	 * <p>
	 * Runs {@code healthCheckInBackground()} and {@code disposeLater()} from separate threads, synchronized via
	 * a {@link CyclicBarrier} to maximize the chance of {@code disposeLater()} landing in the middle of that move, repeated over many iterations. Every resource must always end up destroyed exactly once - regardless
	 * of which thread "wins" - never left permanently unaccounted for.
	 */
	@Test
	void disposeDuringSweepRegistrationNeverLeaksTheCandidates() throws Exception {
		int iterations = 2000;
		int poolSize = 4;
		ExecutorService executor = Executors.newFixedThreadPool(2);
		try {
			for (int i = 0; i < iterations; i++) {
				List<String> destroyedPoolables = new CopyOnWriteArrayList<>();
				SimpleDequePool<String> pool = new SimpleDequePool<>(
						PoolBuilder.from(Mono.fromCallable(() -> "resource-" + System.nanoTime()))
						           .sizeBetween(poolSize, poolSize)
						           //never resolves: maximizes the time a leaked ref would stay undestroyed,
						           //and keeps the check subscriptions alive/cancellable for longer
						           .healthCheck((s, meta) -> Mono.never())
						           .healthCheckParallelism(poolSize)
						           .destroyHandler(s -> Mono.fromRunnable(() -> destroyedPoolables.add(s)))
						           .buildConfig());
				pool.warmup().block();
				assertThat(pool.idleSize()).isEqualTo(poolSize);

				CyclicBarrier barrier = new CyclicBarrier(2);
				Runnable runHealthCheck = () -> {
					awaitBarrier(barrier);
					pool.healthCheckInBackground();
				};
				Runnable runDispose = () -> {
					awaitBarrier(barrier);
					pool.disposeLater().block();
				};

				Future<?> healthCheckFuture = executor.submit(runHealthCheck);
				Future<?> disposeFuture = executor.submit(runDispose);
				healthCheckFuture.get(5, TimeUnit.SECONDS);
				disposeFuture.get(5, TimeUnit.SECONDS);

				assertThat(destroyedPoolables)
						.as("iteration %d: every resource destroyed exactly once, none leaked by racing sweep registration against dispose", i)
						.hasSize(poolSize)
						.doesNotHaveDuplicates();
			}
		}
		finally {
			executor.shutdownNow();
		}
	}

	private static void awaitBarrier(CyclicBarrier barrier) {
		try {
			barrier.await(5, TimeUnit.SECONDS);
		}
		catch (Exception e) {
			throw new RuntimeException(e);
		}
	}
}
