import { createHash } from "node:crypto"
import { describe, expect, it } from "vitest"
import { createUploadApi } from "./api"
import { CHUNK_SIZE } from "./chunk"
import { UploadController, type Hasher, type UploadFile } from "./controller"

const live = process.env.LIVE === "1"
const base = "http://127.0.0.1:8080"

describe.skipIf(!live)("local upload flow", () => {
  it("uploads, resumes, pauses, clears, and reads a range", async () => {
    const api = createUploadApi((input, init) => fetch(base + String(input), init))
    await api.reset()

    const small = Uint8Array.from([9, 8, 7, 6])
    const smallSha = sha256(small)
    const paused = new UploadController(api, hasher(smallSha), undefined)
    await paused.select(bytesFile(small, "small.bin"))
    await api.debug({ failureRate: 0, slow: true })
    const started = paused.start()
    await waitFor(() => paused.snapshot().inFlight === 1)
    paused.pause()
    expect(paused.snapshot().phase).toBe("paused")
    await started
    await waitFor(() => paused.snapshot().confirmedBytes === small.length)
    expect(paused.snapshot().phase).toBe("paused")
    await api.debug({ failureRate: 0, slow: false })
    await paused.resume()
    expect(paused.snapshot().phase).toBe("completed")

    const partial = new Uint8Array(CHUNK_SIZE + 3)
    partial[0] = 1
    partial[partial.length - 1] = 2
    const partialSha = sha256(partial)
    const created = await api.create({ fileName: "partial.bin", size: partial.length, sha256: partialSha })
    if (created.result === "instant") throw new Error("unexpected instant")
    await api.putChunk(created.uploadId, 0, new Blob([partial.slice(0, CHUNK_SIZE)]))
    const puts: number[] = []
    const counting = createUploadApi(async (input, init) => {
      const url = String(input)
      const match = url.match(/\/chunks\/(\d+)/)
      if (match) puts.push(Number(match[1]))
      return fetch(base + url, init)
    })
    const resumed = new UploadController(counting, hasher(partialSha), undefined)
    await resumed.select(bytesFile(partial, "partial.bin"))
    await resumed.start()
    await waitFor(() => resumed.snapshot().phase === "completed" || resumed.snapshot().phase === "failed")
    expect(resumed.snapshot().phase, resumed.snapshot().message).toBe("completed")
    expect(puts).toEqual([1])

    const again = new UploadController(api, hasher(partialSha), undefined)
    await again.select(bytesFile(partial, "partial.bin"))
    await again.start()
    expect(again.snapshot().phase).toBe("completed")
    expect(again.snapshot().fileId).toBe(`${partialSha}_${partial.length}`)

    const ranged = await fetch(`${base}/api/files/${again.snapshot().fileId}`, {
      headers: { Range: "bytes=0-0" },
    })
    expect(ranged.status).toBe(206)
    expect(new Uint8Array(await ranged.arrayBuffer())).toEqual(Uint8Array.from([1]))

    await api.reset()
    const afterReset = await api.create({ fileName: "partial.bin", size: partial.length, sha256: partialSha })
    expect(afterReset.result).toBe("created")
  }, 20000)
})

function hasher(digest: string): Hasher {
  return {
    start: () => ({ done: Promise.resolve(digest), stop() {} }),
  }
}

function bytesFile(bytes: Uint8Array, name: string): UploadFile {
  return {
    name,
    size: bytes.length,
    slice(start, end) {
      return new Blob([bytes.slice(start, end)])
    },
  }
}

function sha256(bytes: Uint8Array): string {
  return createHash("sha256").update(bytes).digest("hex")
}

async function waitFor(read: () => boolean): Promise<void> {
  const deadline = Date.now() + 15000
  while (!read()) {
    if (Date.now() > deadline) throw new Error("timed out waiting for upload state")
    await new Promise((resolve) => setTimeout(resolve, 20))
  }
}
