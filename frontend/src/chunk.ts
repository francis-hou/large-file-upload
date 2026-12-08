/** Fixed upload layout from the approved contract. Hash reads use a smaller slice. */
export const CHUNK_SIZE = 5 * 1024 * 1024
export const HASH_SLICE = 1024 * 1024

export function chunkCount(size: number): number {
  if (size <= 0) return 0
  return Math.ceil(size / CHUNK_SIZE)
}

export function chunkRange(size: number, index: number): { start: number; end: number } {
  const start = index * CHUNK_SIZE
  const end = Math.min(size, start + CHUNK_SIZE)
  return { start, end }
}
