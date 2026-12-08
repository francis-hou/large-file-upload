import { describe, expect, it } from "vitest"
import { ApiError, type SessionView, type UploadApi } from "./api"
import { CHUNK_SIZE, chunkRange } from "./chunk"
import type { Clock } from "./clock"
import { UploadController, type Hasher, type UploadFile } from "./controller"

describe("chunk layout", () => {
  it("keeps the last chunk short without reading the file", () => {
    const range = chunkRange(CHUNK_SIZE + 10, 1)
    expect(range.end - range.start).toBe(10)
    expect(range.end - range.start).toBeLessThanOrEqual(CHUNK_SIZE)
  })
})

describe("upload controller", () => {
  it("does not upload while the server is merging", async () => {
    const api = fakeApi()
    api.init = {
      result: "resumed",
      status: "merging",
      uploadId: "u1",
      fileName: "a.bin",
      size: 4,
      sha256: "abc",
      chunkSize: CHUNK_SIZE,
      chunkCount: 1,
      received: [],
    }
    const statuses: SessionView[] = [
      session("merging"),
      session("completed", { file: { id: "file-1", fileName: "a.bin", size: 4, sha256: "abc" } }),
    ]
    api.getImpl = async () => statuses.shift() ?? statuses[0]
    const clock = new ManualClock()
    const controller = new UploadController(api, doneHasher(), clock)
    await controller.select(fileOf(4))
    const pending = controller.start()
    await flush()
    await clock.advance(2000)
    await flush()
    await clock.advance(2000)
    await pending
    expect(api.puts).toBe(0)
    expect(api.completes).toBe(0)
    expect(controller.snapshot().phase).toBe("completed")
    expect(controller.snapshot().fileId).toBe("file-1")
  })

  it("pauses new work, retries, and completion", async () => {
    const api = fakeApi()
    const gate = defer<void>()
    api.putImpl = () => gate.promise.then(() => ({ duplicate: false }))
    const controller = new UploadController(api, doneHasher(), new ManualClock())
    await controller.select(fileOf(4))
    const started = controller.start()
    await flush()
    expect(api.puts).toBe(1)
    controller.pause()
    gate.resolve()
    await started
    await flush()
    expect(api.completes).toBe(0)
    expect(controller.snapshot().phase).toBe("paused")
    expect(controller.snapshot().confirmedBytes).toBe(4)
  })

  it("completes only after every chunk is confirmed and nothing is in flight", async () => {
    const api = fakeApi()
    const first = defer<{ duplicate: boolean }>()
    const second = defer<{ duplicate: boolean }>()
    const gates = [first, second]
    api.putImpl = () => {
      const gate = gates[api.puts - 1]
      return gate.promise
    }
    const controller = new UploadController(api, doneHasher(), new ManualClock())
    controller.setConcurrency(2)
    await controller.select(fileOf(CHUNK_SIZE + 4))
    const pending = controller.start()
    await flush()
    expect(api.puts).toBe(2)
    expect(api.completes).toBe(0)
    first.resolve({ duplicate: false })
    await flush()
    expect(api.completes).toBe(0)
    second.resolve({ duplicate: false })
    await pending
    await until(controller, "completed")
    expect(api.completes).toBe(1)
    expect(controller.snapshot().phase).toBe("completed")
  })

  it("recovers a lost complete response from status instead of looping", async () => {
    const api = fakeApi()
    api.completeImpl = async () => {
      throw new ApiError(0, "network")
    }
    api.getImpl = async () => session("completed", { file: { id: "done", fileName: "a.bin", size: 4, sha256: "abc" } })
    const controller = new UploadController(api, doneHasher(), new ManualClock())
    await controller.select(fileOf(4))
    await controller.start()
    await until(controller, "completed")
    expect(api.completes).toBe(1)
    expect(controller.snapshot().phase).toBe("completed")
  })

  it("allows one follow-up complete when status is still uploading", async () => {
    const api = fakeApi()
    api.completeImpl = async () => {
      if (api.completes === 1) throw new ApiError(0, "network")
      return { file: { id: "done", fileName: "a.bin", size: 4, sha256: "abc" } }
    }
    api.getImpl = async () => session("uploading", { received: [0] })
    const controller = new UploadController(api, doneHasher(), new ManualClock())
    await controller.select(fileOf(4))
    await controller.start()
    await until(controller, "completed")
    expect(api.completes).toBe(2)
    expect(controller.snapshot().fileId).toBe("done")
  })

  it("stops the previous hash when another file is selected", async () => {
    const stops: string[] = []
    const hasher: Hasher = {
      start(file) {
        return {
          done: Promise.resolve("abc"),
          stop() {
            stops.push(file.name)
          },
        }
      },
    }
    const controller = new UploadController(fakeApi(), hasher, new ManualClock())
    await controller.select(fileOf(4, "one.bin"))
    await controller.select(fileOf(4, "two.bin"))
    controller.dispose()
    expect(stops).toContain("one.bin")
    expect(stops).toContain("two.bin")
  })

  it("succeeds automatically after the first injected failures", async () => {
    const api = fakeApi()
    let calls = 0
    api.putImpl = async () => {
      calls++
      if (calls <= 2) throw new ApiError(503, "injected_failure")
      return { duplicate: false }
    }
    const clock = new ManualClock()
    const controller = new UploadController(api, doneHasher(), clock)
    await controller.select(fileOf(4))
    const pending = controller.start()
    await settle()
    await clock.advance(200)
    await settle()
    await clock.advance(400)
    await settle()
    await until(controller, "completed")
    await pending
    expect(calls).toBe(3)
    expect(api.completes).toBe(1)
  })

  it("stops after nine failures and resumes only the missing chunk", async () => {
    const api = fakeApi()
    let calls = 0
    api.putImpl = async () => {
      calls++
      if (calls <= 9) throw new ApiError(503, "injected_failure")
      return { duplicate: false }
    }
    const clock = new ManualClock()
    const controller = new UploadController(api, doneHasher(), clock)
    await controller.select(fileOf(4))
    const pending = controller.start()
    await settle()
    for (let i = 0; i < 8; i++) {
      await clock.advance(2000)
      await settle()
    }
    await until(controller, "failed")
    await pending
    expect(calls).toBe(9)
    expect(controller.snapshot().message).toContain("503")
    await controller.resume()
    await until(controller, "completed")
    expect(calls).toBe(10)
    expect(api.completes).toBe(1)
  })

  it("does not exceed concurrency when a retry becomes ready", async () => {
    const api = fakeApi()
    let calls = 0
    const gates = [defer<{ duplicate: boolean }>(), defer<{ duplicate: boolean }>(), defer<{ duplicate: boolean }>()]
    api.putImpl = () => {
      calls++
      if (calls === 1) throw new ApiError(503, "injected_failure")
      return gates[calls - 2].promise
    }
    const clock = new ManualClock()
    const controller = new UploadController(api, doneHasher(), clock)
    let maxInFlight = 0
    controller.subscribe((snapshot) => {
      maxInFlight = Math.max(maxInFlight, snapshot.inFlight)
    })
    controller.setConcurrency(2)
    await controller.select(fileOf(CHUNK_SIZE * 3))
    const pending = controller.start()
    await settle()
    await clock.advance(200)
    await settle()
    expect(maxInFlight).toBeLessThanOrEqual(2)
    expect(calls).toBe(3)
    gates[0].resolve({ duplicate: false })
    gates[1].resolve({ duplicate: false })
    await untilCount(() => calls, 4)
    expect(maxInFlight).toBeLessThanOrEqual(2)
    gates[2].resolve({ duplicate: false })
    await pending
    await until(controller, "completed")
    expect(maxInFlight).toBeLessThanOrEqual(2)
  })

  it("keeps the concurrency between 1 and 6 and does not abort in-flight work", async () => {
    const api = fakeApi()
    const gates = [defer<{ duplicate: boolean }>(), defer<{ duplicate: boolean }>(), defer<{ duplicate: boolean }>()]
    api.putImpl = () => gates[api.puts - 1].promise
    const controller = new UploadController(api, doneHasher(), new ManualClock())
    expect(controller.snapshot().concurrency).toBe(3)
    controller.setConcurrency(9)
    expect(controller.snapshot().concurrency).toBe(3)
    controller.setConcurrency(2)
    await controller.select(fileOf(CHUNK_SIZE * 3))
    const pending = controller.start()
    await flush()
    expect(api.puts).toBe(2)
    controller.setConcurrency(1)
    gates[0].resolve({ duplicate: false })
    gates[1].resolve({ duplicate: false })
    await untilCount(() => api.puts, 3)
    gates[2].resolve({ duplicate: false })
    await pending
    await until(controller, "completed")
  })
})

class ManualClock implements Clock {
  private nowMs = 0
  private tasks: { at: number; fn: () => void; cancelled: boolean }[] = []

  now(): number {
    return this.nowMs
  }

  schedule(ms: number, fn: () => void): () => void {
    const task = { at: this.nowMs + ms, fn, cancelled: false }
    this.tasks.push(task)
    return () => {
      task.cancelled = true
    }
  }

  async advance(ms: number): Promise<void> {
    this.nowMs += ms
    const due = this.tasks.filter((task) => !task.cancelled && task.at <= this.nowMs)
    this.tasks = this.tasks.filter((task) => task.cancelled || task.at > this.nowMs)
    for (const task of due) task.fn()
    await flush()
  }
}

function fakeApi(): UploadApi & {
  puts: number
  completes: number
  init: InitShape
  putImpl: () => Promise<{ duplicate: boolean }>
  completeImpl: () => Promise<{ file: { id: string; fileName: string; size: number; sha256: string } }>
  getImpl: () => Promise<SessionView>
} {
  const api = {
    puts: 0,
    completes: 0,
    init: session("uploading") as InitShape,
    putImpl: () => Promise.resolve({ duplicate: false }),
    completeImpl: () => Promise.resolve({ file: { id: "file", fileName: "a.bin", size: 4, sha256: "abc" } }),
    getImpl: () => Promise.resolve(session("uploading")),
    create: async (input: { fileName: string; size: number; sha256: string }) => ({
      ...api.init,
      fileName: input.fileName,
      size: input.size,
      sha256: input.sha256,
      chunkCount: Math.ceil(input.size / CHUNK_SIZE),
    }),
    get: async () => api.getImpl(),
    putChunk: async () => {
      api.puts++
      return api.putImpl()
    },
    complete: async () => {
      api.completes++
      return api.completeImpl()
    },
    debug: async () => undefined,
    reset: async () => undefined,
  }
  return api
}

type InitShape = {
  result: "created" | "resumed"
  uploadId: string
  status: "uploading" | "merging"
  fileName: string
  size: number
  sha256: string
  chunkSize: number
  chunkCount: number
  received: number[]
}

function session(status: SessionView["status"], extra: Partial<SessionView> = {}): SessionView & { result: "created" } {
  return {
    result: "created",
    uploadId: "u1",
    status,
    fileName: "a.bin",
    size: 4,
    sha256: "abc",
    chunkSize: CHUNK_SIZE,
    chunkCount: 1,
    received: [],
    ...extra,
  }
}

function doneHasher(): Hasher {
  return {
    start: () => ({ done: Promise.resolve("abc"), stop() {} }),
  }
}

function fileOf(size: number, name = "a.bin"): UploadFile {
  return {
    name,
    size,
    slice(start, end) {
      return new Blob([new Uint8Array(end - start)])
    },
  }
}

function defer<T>(): { promise: Promise<T>; resolve: (value: T) => void } {
  let resolve: (value: T) => void = () => undefined
  const promise = new Promise<T>((done) => {
    resolve = done
  })
  return { promise, resolve }
}

async function flush(): Promise<void> {
  await Promise.resolve()
  await Promise.resolve()
}

async function settle(): Promise<void> {
  for (let i = 0; i < 8; i++) await flush()
}

async function until(controller: UploadController, phase: string): Promise<void> {
  for (let i = 0; i < 20; i++) {
    if (controller.snapshot().phase === phase) return
    await flush()
  }
  throw new Error(`phase stayed ${controller.snapshot().phase}`)
}

async function untilCount(read: () => number, want: number): Promise<void> {
  for (let i = 0; i < 20; i++) {
    if (read() === want) return
    await flush()
  }
  throw new Error(`count stayed ${read()}`)
}
