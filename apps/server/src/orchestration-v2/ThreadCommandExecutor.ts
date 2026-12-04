import type { ThreadId } from "@t3tools/contracts";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Result from "effect/Result";
import * as Semaphore from "effect/Semaphore";

export class ThreadCommandExecutor extends Context.Service<
  ThreadCommandExecutor,
  KeyedLock.KeyedLock<ThreadId> & {
    /**
     * One thread deletion plans and commits at a time: each decides what its deleted fork
     * sources keep for the forks still alive. Take it before any thread lock.
     */
    readonly withDeletionLock: <A, E, R>(effect: Effect.Effect<A, E, R>) => Effect.Effect<A, E, R>;
    readonly withGuardedDelete: <A, E, R, VerifyError, VerifyContext>(
      targetThreadId: ThreadId,
      verify: Effect.Effect<boolean, VerifyError, VerifyContext>,
      dispatch: Effect.Effect<A, E, R>,
    ) => Effect.Effect<boolean, E | VerifyError, R | VerifyContext>;
  }
>()("t3/orchestration-v2/ThreadCommandExecutor") {}

interface PendingDeleteGuard {
  readonly targetThreadId: ThreadId;
  readonly verify: Effect.Effect<boolean>;
  consumed: boolean;
}

interface LockScope {
  readonly executor: symbol;
  readonly owner: number;
  readonly sharedLockDepth: number;
  readonly exclusiveOwned: boolean;
  readonly pendingDeleteGuard: PendingDeleteGuard | null;
}

interface ExclusiveBarrier {
  readonly drained: Deferred.Deferred<void>;
  readonly released: Deferred.Deferred<void>;
}

const currentLockScope = Context.Reference<LockScope | null>(
  "t3/orchestration-v2/ThreadCommandExecutor/currentLockScope",
  { defaultValue: () => null },
);

// A private control-flow defect keeps the existing executor error channels unchanged.
// Catch only this identity at the guarded dispatch boundary, never ordinary defects.
const guardedDeleteAborted = Symbol("GuardedDeleteAborted");

export const make = Effect.gen(function* () {
  const deletion = yield* Semaphore.make(1);
  const keyed = yield* KeyedLock.make<ThreadId>();
  const owner = Symbol();
  const readLockScope = Effect.gen(function* () {
    const scope = yield* currentLockScope;
    return scope?.executor === owner && scope.owner === (yield* Effect.fiberId) ? scope : null;
  });
  let activeReaders = 0;
  // The existing deletion semaphore serializes writers before they register, so
  // one pending/active exclusive barrier is sufficient; new readers wait on it.
  let barrier: ExclusiveBarrier | null = null;

  const withShared = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    Effect.uninterruptibleMask((restore) => {
      const acquire: Effect.Effect<void> = Effect.suspend(() => {
        if (barrier !== null)
          return restore(Deferred.await(barrier.released)).pipe(Effect.andThen(acquire));
        activeReaders += 1;
        return Effect.void;
      });
      return Effect.flatMap(acquire, () =>
        restore(effect).pipe(
          Effect.ensuring(
            Effect.sync(() => {
              activeReaders -= 1;
              if (activeReaders === 0 && barrier !== null)
                Deferred.doneUnsafe(barrier.drained, Effect.void);
            }),
          ),
        ),
      );
    });

  return ThreadCommandExecutor.of({
    activeKeys: keyed.activeKeys,
    withLock: Effect.fn("ThreadCommandExecutor.withLock")(function* <A, E, R>(
      key: ThreadId,
      effect: Effect.Effect<A, E, R>,
    ) {
      const scope = yield* readLockScope;
      if (scope?.exclusiveOwned) {
        const guard = scope.pendingDeleteGuard;
        return yield* keyed.withLock(
          key,
          Effect.suspend(() => {
            if (guard === null || guard.consumed || guard.targetThreadId !== key) return effect;
            guard.consumed = true;
            return guard.verify.pipe(
              Effect.flatMap((safe) => (safe ? effect : Effect.die(guardedDeleteAborted))),
            );
          }),
        );
      }
      const locked = keyed.withLock(key, effect);
      if (scope && scope.sharedLockDepth > 0) {
        return yield* locked.pipe(
          Effect.provideService(currentLockScope, {
            ...scope,
            sharedLockDepth: scope.sharedLockDepth + 1,
          }),
        );
      }
      return yield* withShared(
        locked.pipe(
          Effect.provideService(currentLockScope, {
            owner: yield* Effect.fiberId,
            executor: owner,
            sharedLockDepth: 1,
            exclusiveOwned: false,
            pendingDeleteGuard: null,
          }),
        ),
      );
    }),
    withDeletionLock: Effect.fn("ThreadCommandExecutor.withDeletionLock")(function* <A, E, R>(
      effect: Effect.Effect<A, E, R>,
    ) {
      const scope = yield* readLockScope;
      if (scope?.pendingDeleteGuard == null) return yield* deletion.withPermit(effect);
      return yield* deletion.withPermit(
        Effect.acquireUseRelease(
          Effect.sync(() => {
            const next = {
              drained: Deferred.makeUnsafe<void>(),
              released: Deferred.makeUnsafe<void>(),
            };
            barrier = next;
            if (activeReaders === 0) Deferred.doneUnsafe(next.drained, Effect.void);
            return next;
          }),
          ({ drained }) =>
            Deferred.await(drained).pipe(
              Effect.andThen(effect),
              Effect.provideService(currentLockScope, { ...scope, exclusiveOwned: true }),
            ),
          ({ released }) =>
            Effect.sync(() => {
              barrier = null;
              Deferred.doneUnsafe(released, Effect.void);
            }),
        ),
      );
    }),
    withGuardedDelete: Effect.fn("ThreadCommandExecutor.withGuardedDelete")(function* <
      A,
      E,
      R,
      VerifyError,
      VerifyContext,
    >(
      targetThreadId: ThreadId,
      verify: Effect.Effect<boolean, VerifyError, VerifyContext>,
      dispatch: Effect.Effect<A, E, R>,
    ) {
      if ((yield* readLockScope) !== null)
        return yield* Effect.die("Guarded deletion must start outside the thread executor");
      const context = yield* Effect.context<VerifyContext>();
      let decision: Result.Result<boolean, VerifyError> | undefined;
      const guard: PendingDeleteGuard = {
        targetThreadId,
        consumed: false,
        verify: Effect.result(verify).pipe(
          Effect.provideContext(context),
          Effect.map((result) => {
            decision = result;
            return Result.isSuccess(result) && result.success;
          }),
        ),
      };
      return yield* dispatch.pipe(
        Effect.provideService(currentLockScope, {
          owner: yield* Effect.fiberId,
          executor: owner,
          sharedLockDepth: 0,
          exclusiveOwned: false,
          pendingDeleteGuard: guard,
        }),
        Effect.flatMap(() =>
          guard.consumed
            ? Effect.succeed(true)
            : Effect.die("Guarded dispatch must verify under the target thread lock"),
        ),
        Effect.catchDefect((defect) => {
          if (defect !== guardedDeleteAborted) return Effect.die(defect);
          return decision !== undefined && Result.isFailure(decision)
            ? Effect.fail(decision.failure)
            : Effect.succeed(false);
        }),
      );
    }),
  });
});

export const layer = Layer.effect(ThreadCommandExecutor, make);
