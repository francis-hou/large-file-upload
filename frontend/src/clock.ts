export interface Clock {
  now(): number
  schedule(ms: number, fn: () => void): () => void
}

export function systemClock(): Clock {
  return {
    now: () => Date.now(),
    schedule(ms, fn) {
      const timer = setTimeout(fn, ms)
      return () => clearTimeout(timer)
    },
  }
}
