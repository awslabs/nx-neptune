import { act } from "@testing-library/react";

/**
 * Drain every request a component fired on mount, inside `act`.
 *
 * These pages start several independent requests when they mount. `waitFor` and
 * `findBy*` return as soon as the one thing being waited on appears, so the
 * remaining promises resolve later — and if that lands after the test body has
 * finished, React reports "An update to X inside a test was not wrapped in
 * act(...)". It is a race, so it shows on a slower machine (CI) and not on a
 * faster one, which makes it easy to believe it is fixed when it is not.
 *
 * Flushes microtasks only, deliberately. Awaiting a real timer inside `act`
 * deadlocks against a component that sets an interval on mount (Import does),
 * and advancing fake timers would fire that interval and change what is being
 * tested. A fixed number of turns is enough: each one resolves another link of
 * a `.then` chain, and these mounts are a handful of chained requests deep.
 */
const TURNS = 20;

export async function settleRequests(): Promise<void> {
  await act(async () => {
    for (let i = 0; i < TURNS; i++) {
      await Promise.resolve();
    }
  });
}
