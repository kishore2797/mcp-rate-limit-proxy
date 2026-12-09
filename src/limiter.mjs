export class TokenBucketRateLimiter {
  constructor({ capacity = 10, refillPerSecond = 2, clock = () => Date.now() } = {}) {
    if (!Number.isFinite(capacity) || capacity <= 0) {
      throw new RangeError("capacity must be a positive number");
    }
    if (!Number.isFinite(refillPerSecond) || refillPerSecond <= 0) {
      throw new RangeError("refillPerSecond must be a positive number");
    }
    this.capacity = capacity;
    this.refillPerSecond = refillPerSecond;
    this.clock = clock;
    this.buckets = new Map();
  }

  consume(key, cost = 1, override = null) {
    const cap = override?.capacity ?? this.capacity;
    const rate = override?.refillPerSecond ?? this.refillPerSecond;
    const now = this.clock();

    let bucket = this.buckets.get(key);
    if (!bucket) {
      bucket = { tokens: cap, lastRefillMs: now };
      this.buckets.set(key, bucket);
    } else {
      const elapsedSec = Math.max(0, (now - bucket.lastRefillMs) / 1000);
      bucket.tokens = Math.min(cap, bucket.tokens + elapsedSec * rate);
      bucket.lastRefillMs = now;
    }

    if (bucket.tokens >= cost) {
      bucket.tokens -= cost;
      return {
        allowed: true,
        limit: cap,
        remaining: Math.floor(bucket.tokens),
        retryAfterSeconds: 0,
      };
    }

    const deficit = cost - bucket.tokens;
    const retryAfterSeconds = Math.max(1, Math.ceil(deficit / rate));
    return {
      allowed: false,
      limit: cap,
      remaining: 0,
      retryAfterSeconds,
    };
  }

  reset() {
    this.buckets.clear();
  }
}

export class ConcurrencySemaphore {
  constructor({ maxConcurrent = 16 } = {}) {
    if (!Number.isInteger(maxConcurrent) || maxConcurrent < 1) {
      throw new RangeError("maxConcurrent must be an integer >= 1");
    }
    this.maxConcurrent = maxConcurrent;
    this.inFlight = 0;
  }

  tryAcquire() {
    if (this.inFlight >= this.maxConcurrent) {
      return false;
    }
    this.inFlight += 1;
    return true;
  }

  release() {
    if (this.inFlight > 0) {
      this.inFlight -= 1;
    }
  }
}

export const BreakerState = Object.freeze({
  CLOSED: "closed",
  OPEN: "open",
  HALF_OPEN: "half-open",
});

export class UpstreamCircuitBreaker {
  constructor({ failureThreshold = 3, resetTimeoutMs = 15_000, clock = () => Date.now() } = {}) {
    if (!Number.isInteger(failureThreshold) || failureThreshold < 1) {
      throw new RangeError("failureThreshold must be an integer >= 1");
    }
    if (!Number.isFinite(resetTimeoutMs) || resetTimeoutMs <= 0) {
      throw new RangeError("resetTimeoutMs must be positive");
    }
    this.failureThreshold = failureThreshold;
    this.resetTimeoutMs = resetTimeoutMs;
    this.clock = clock;
    this.state = BreakerState.CLOSED;
    this.failures = 0;
    this.openedAt = 0;
    this.probing = false;
  }

  #refresh() {
    if (this.state === BreakerState.OPEN && this.clock() - this.openedAt >= this.resetTimeoutMs) {
      this.state = BreakerState.HALF_OPEN;
      this.probing = false;
    }
  }

  getState() {
    this.#refresh();
    return this.state;
  }

  allowRequest() {
    this.#refresh();
    if (this.state === BreakerState.OPEN) {
      const retryAfterSeconds = Math.max(
        1,
        Math.ceil((this.resetTimeoutMs - (this.clock() - this.openedAt)) / 1000)
      );
      return { allowed: false, state: this.state, retryAfterSeconds };
    }
    if (this.state === BreakerState.HALF_OPEN) {
      if (this.probing) {
        return { allowed: false, state: this.state, retryAfterSeconds: 1 };
      }
      this.probing = true;
    }
    return { allowed: true, state: this.state, retryAfterSeconds: 0 };
  }

  recordSuccess() {
    this.state = BreakerState.CLOSED;
    this.failures = 0;
    this.probing = false;
  }

  recordFailure() {
    this.failures += 1;
    this.probing = false;
    if (this.state === BreakerState.HALF_OPEN || this.failures >= this.failureThreshold) {
      this.state = BreakerState.OPEN;
      this.openedAt = this.clock();
    }
  }
}
