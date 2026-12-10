/*
 * Copyright (c) 2020-2026 VMware Inc. or its affiliates, All Rights Reserved.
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
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.openjdk.jcstress.annotations.Actor;
import org.openjdk.jcstress.annotations.Arbiter;
import org.openjdk.jcstress.annotations.JCStressTest;
import org.openjdk.jcstress.annotations.Outcome;
import org.openjdk.jcstress.annotations.State;
import org.openjdk.jcstress.infra.results.IIII_Result;
import org.openjdk.jcstress.infra.results.III_Result;
import org.openjdk.jcstress.infra.results.II_Result;

import org.reactivestreams.Subscription;

import reactor.core.CoreSubscriber;
import reactor.core.Disposables;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import static org.openjdk.jcstress.annotations.Expect.*;

public class SimpleDequePoolStressTest {

	@JCStressTest
	@Outcome(id = "1001, 2, 0, 0", expect = ACCEPTABLE,  desc = "evicted, acquired second resource")
	@Outcome(id = "1001, -1, 0, 1", expect = ACCEPTABLE_INTERESTING,  desc = "evicted, acquired failed fast during/before destroy")
	@Outcome(id = "1001, 1, 0, 0", expect = FORBIDDEN,  desc = "evicted resource acquired, before destroy")
	@Outcome(id = "1001, 1001, 0, 0", expect = FORBIDDEN,  desc = "evicted resource acquired, after destroy")
	@State
	public static class BackgroundEvictionVsAcquire {

		//we'll check the resource has been modified by destroyHandler in arbiter
		final AtomicInteger resource = new AtomicInteger();
		final AtomicBoolean firstResourceCreated = new AtomicBoolean();

		final SimpleDequePool<AtomicInteger> pool = PoolBuilder
				.from(Mono.defer(() -> {
					if (firstResourceCreated.getAndSet(true)) {
						return Mono.just(new AtomicInteger(2));
					}
					resource.compareAndSet(0, 1);
					return Mono.just(resource);
				}))
				.evictInBackground(Duration.ZERO, Schedulers.immediate()) //we'll call directly
				.sizeBetween(1, 1) //we'll warmup the first resource
				.evictionPredicate((res, meta) -> res.get() > 0)
				.destroyHandler(ai -> Mono.fromRunnable(() -> ai.addAndGet(1000)))
				.build(SimpleDequePool::new);


		{
			int warmedUp = pool.warmup().block(Duration.ofSeconds(1));
			if (warmedUp != 1) throw new IllegalStateException("should have warmed up one");
			if (resource.get() != 1) throw new IllegalStateException("should have initiated");
		}

		@Actor
		public void backgroundEviction() {
			pool.evictInBackground();
		}

		@Actor
		public void acquisition(IIII_Result r) {
			try {
				AtomicInteger ai = pool.acquire().block().poolable();
				r.r2 = ai.get();
			}
			catch (PoolAcquirePendingLimitException error) {
				r.r2 = -1;
			}
		}

		@Arbiter
		public void arbiter(IIII_Result r) {
			r.r1 = resource.get();
			r.r3 = pool.idleResources.size();
			r.r4 = pool.poolConfig.allocationStrategy().estimatePermitCount();
		}
	}

	@JCStressTest
	@Outcome(id = "2, 0", expect = ACCEPTABLE,  desc = "acquired a new resource")
	@Outcome(id = "-1, 1", expect = ACCEPTABLE,  desc = "acquired failed fast during/before destroy")
	@Outcome(id = "1, 0", expect = FORBIDDEN,  desc = "acquired the first resource, before destroy")
	@Outcome(id = "1001, 0", expect = FORBIDDEN,  desc = "acquired the first resource, after destroy")
	@State
	public static class MaxPendingAcquireWhileDestroying {

		final AtomicBoolean firstResourceCreated = new AtomicBoolean();

		final SimpleDequePool<AtomicInteger> pool = PoolBuilder
				.from(Mono.fromCallable(() -> new AtomicInteger(firstResourceCreated.getAndSet(true) ? 2 : 1)))
				.sizeBetween(0, 1)
				.maxPendingAcquire(0)
				.releaseHandler(ai -> Mono.fromRunnable(ai::incrementAndGet))
				.evictionPredicate((res, meta) -> {
					int v = res.get();
					return v > 1;
				})
				.destroyHandler(ai -> Mono.fromRunnable(() -> ai.addAndGet(1000)))
				.build(SimpleDequePool::new);

		private final PooledRef<AtomicInteger> ref = pool.acquire().block(Duration.ofMillis(100));

		@Actor
		public void invalidate() {
			ref.invalidate().block(Duration.ofMillis(100));
		}

		@Actor
		public void acquisition(II_Result r) {
			try {
				AtomicInteger ai = pool.acquire().block().poolable();
				r.r1 = ai.get();
			}
			catch (PoolAcquirePendingLimitException error) {
				r.r1 = -1;
			}
		}

		@Arbiter
		public void arbiter(II_Result r) {
			r.r2 = pool.poolConfig.allocationStrategy().estimatePermitCount();
		}
	}

	@JCStressTest
	@Outcome(id = "1, 3, 1", expect = ACCEPTABLE,  desc = "1 obtained, 3 rejected, 1 pending")
	@Outcome(id = "1, 4, 0", expect = ACCEPTABLE_INTERESTING,  desc = "1 obtained, all overeagerly rejected")
	@Outcome(id = "1, 0, 4", expect = FORBIDDEN, desc = "1 obtained and all others pending")
	@Outcome(id = "1, 1, 3", expect = FORBIDDEN, desc = "1 obtained but 3 pending")
	@Outcome(id = "1, 2, 2", expect = FORBIDDEN, desc = "1 obtained but 2 pending")
	@State
	public static class MaxPendingAcquireHammeredWithOnePermit {

		final AtomicBoolean firstResourceCreated = new AtomicBoolean();

		final AtomicInteger obtained = new AtomicInteger();
		final AtomicInteger rejected = new AtomicInteger();

		final SimpleDequePool<AtomicInteger> pool = PoolBuilder
				.from(Mono.fromCallable(() -> new AtomicInteger(firstResourceCreated.getAndSet(true) ? 2 : 1)))
				.sizeBetween(0, 1)
				.maxPendingAcquire(1)
				.build(SimpleDequePool::new);

		@Actor
		public void acquisition1() {
			pool.acquire().subscribe(
					v -> obtained.incrementAndGet(),
					e -> {
						if (e instanceof PoolAcquirePendingLimitException) {
							rejected.incrementAndGet();
						}
					});
		}

		@Actor
		public void acquisition2() {
			pool.acquire().subscribe(
					v -> obtained.incrementAndGet(),
					e -> {
						if (e instanceof PoolAcquirePendingLimitException) {
							rejected.incrementAndGet();
						}
					});
		}

		@Actor
		public void acquisition3() {
			pool.acquire().subscribe(
					v -> obtained.incrementAndGet(),
					e -> {
						if (e instanceof PoolAcquirePendingLimitException) {
							rejected.incrementAndGet();
						}
					});
		}

		@Actor
		public void acquisition4() {
			pool.acquire().subscribe(
					v -> obtained.incrementAndGet(),
					e -> {
						if (e instanceof PoolAcquirePendingLimitException) {
							rejected.incrementAndGet();
						}
					});
		}

		@Actor
		public void acquisition5() {
			pool.acquire().subscribe(
					v -> obtained.incrementAndGet(),
					e -> {
						if (e instanceof PoolAcquirePendingLimitException) {
							rejected.incrementAndGet();
						}
					});
		}

		@Arbiter
		public void arbiter(III_Result r) {
			r.r1 = obtained.get();
			r.r2 = rejected.get();
			r.r3 = pool.pending.size();
		}
	}

	@JCStressTest
	@Outcome(id = "1, 0, 0, 1", expect = ACCEPTABLE, desc = "delivered, timer had no effect")
	@Outcome(id = "0, 1, 0, 1", expect = ACCEPTABLE, desc = "timed out, resource went back to the pool")
	@Outcome(expect = FORBIDDEN, desc = "borrower got both onNext and onError, or the resource leaked or wasn't recycled")
	@State
	public static class PendingAcquireTimeoutVsDelivery {

		final AtomicReference<Runnable> timer = new AtomicReference<>();
		final AtomicInteger onNext = new AtomicInteger();
		final AtomicInteger onError = new AtomicInteger();
		final AtomicReference<PooledRef<String>> delivered = new AtomicReference<>();

		final SimpleDequePool<String> pool = PoolBuilder
				.from(Mono.just("resource"))
				.sizeBetween(0, 1)
				//capture the timer task, an actor runs it
				.pendingAcquireTimer((r, d) -> {
					timer.set(r);
					return Disposables.single();
				})
				.build(SimpleDequePool::new);

		final PooledRef<String> held = pool.acquire().block();

		{
			//a raw subscriber, so that a signal arriving after another one is counted, not dropped
			pool.acquire(Duration.ofMillis(100)).subscribe(new CoreSubscriber<PooledRef<String>>() {
				@Override
				public void onSubscribe(Subscription s) {
					s.request(1);
				}

				@Override
				public void onNext(PooledRef<String> ref) {
					onNext.incrementAndGet();
					delivered.set(ref);
				}

				@Override
				public void onError(Throwable t) {
					onError.incrementAndGet();
				}

				@Override
				public void onComplete() {
				}
			});
			if (timer.get() == null) throw new IllegalStateException("pending acquire timer should be armed");
		}

		@Actor
		public void delivery() {
			held.release().block();
		}

		@Actor
		public void timeout() {
			timer.get().run();
		}

		@Arbiter
		public void arbiter(IIII_Result r) {
			PooledRef<String> ref = delivered.get();
			if (ref != null) {
				ref.release().block();
			}
			r.r1 = onNext.get();
			r.r2 = onError.get();
			r.r3 = pool.acquiredSize();
			r.r4 = pool.idleSize();
		}
	}

	@JCStressTest
	@Outcome(id = "1, 0, 0, 1", expect = ACCEPTABLE, desc = "delivered, destroyed once released to the disposed pool")
	@Outcome(id = "0, 0, 0, 1", expect = ACCEPTABLE, desc = "disposed first: borrower failed, resource destroyed once")
	@Outcome(expect = FORBIDDEN, desc = "resource destroyed while borrowed, not destroyed exactly once, or idle count off")
	@State
	public static class ReleaseVsDisposeWithPendingBorrower {

		final AtomicInteger destroyed = new AtomicInteger();
		final AtomicReference<PooledRef<AtomicBoolean>> delivered = new AtomicReference<>();

		final SimpleDequePool<AtomicBoolean> pool = PoolBuilder
				.from(Mono.fromCallable(AtomicBoolean::new))
				.sizeBetween(0, 1)
				.destroyHandler(resource -> Mono.fromRunnable(() -> {
					resource.set(true);
					destroyed.incrementAndGet();
				}))
				.build(SimpleDequePool::new);

		final PooledRef<AtomicBoolean> held = pool.acquire().block();

		{
			//the pending borrower the release delivers the recycled slot to, unless the pool is disposed first
			pool.acquire().subscribe(delivered::set, e -> { });
		}

		@Actor
		public void release() {
			held.release().block();
		}

		@Actor
		public void dispose() {
			pool.disposeLater().block();
		}

		@Arbiter
		public void arbiter(IIII_Result r) {
			PooledRef<AtomicBoolean> ref = delivered.get();
			r.r1 = ref == null ? 0 : 1;
			r.r2 = ref != null && ref.poolable().get() ? 1 : 0;
			r.r3 = pool.idleSize();
			if (ref != null) {
				ref.release().block();
			}
			r.r4 = destroyed.get();
		}
	}

}
