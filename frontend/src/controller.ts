import { ApiError, type InitResult, type SessionView, type UploadApi } from "./api"
import { CHUNK_SIZE, chunkCount, chunkRange } from "./chunk"
import { type Clock, systemClock } from "./clock"

export interface UploadFile {
  name: string
  size: number
  slice(start: number, end: number): Blob
}

export interface HashJob {
  done: Promise<string>
  stop(): void
}

export interface Hasher {
  start(file: UploadFile): HashJob
}

export type Phase =
  | "idle"
  | "hashing"
  | "ready"
  | "uploading"
  | "paused"
  | "merging"
  | "completing"
  | "completed"
  | "failed"

export type ChunkStatus = "pending" | "uploading" | "confirmed" | "retrying" | "failed"

export interface UploadSnapshot {
  phase: Phase
  fileName: string
  size: number
  sha256: string
  concurrency: number
  confirmedBytes: number
  inFlight: number
  message: string
  fileId: string
  chunks: { index: number; status: ChunkStatus }[]
}

const BACKOFF_MS = [200, 400, 800, 1600, 2000]
const MERGE_POLL_MS = 2000
const MERGE_LIMIT_MS = 5 * 60 * 1000

export class UploadController {
  private task = 0
  private phase: Phase = "idle"
  private file: UploadFile | null = null
  private fileName = ""
  private size = 0
  private sha256 = ""
  private uploadId = ""
  private fileId = ""
  private message = ""
  private concurrency = 3
  private paused = false
  private inFlight = 0
  private pendingTimers = 0
  private completeSent = false
  private followUpUsed = false
  private readonly confirmed = new Set<number>()
  private readonly attempts = new Map<number, number>()
  private readonly deferredRetry = new Set<number>()
  private readonly chunkStatus = new Map<number, ChunkStatus>()
  private readonly listeners = new Set<(snapshot: UploadSnapshot) => void>()
  private stopHash: (() => void) | undefined
  private readonly cancelWaits = new Set<() => void>()

  constructor(
    private readonly api: UploadApi,
    private readonly hasher: Hasher,
    private readonly clock: Clock = systemClock(),
  ) {}

  subscribe(listener: (snapshot: UploadSnapshot) => void): () => void {
    this.listeners.add(listener)
    listener(this.snapshot())
    return () => this.listeners.delete(listener)
  }

  snapshot(): UploadSnapshot {
    const chunks = []
    for (let index = 0; index < chunkCount(this.size); index++) {
      chunks.push({ index, status: this.chunkStatus.get(index) ?? "pending" })
    }
    return {
      phase: this.phase,
      fileName: this.fileName,
      size: this.size,
      sha256: this.sha256,
      concurrency: this.concurrency,
      confirmedBytes: this.confirmedBytes(),
      inFlight: this.inFlight,
      message: this.message,
      fileId: this.fileId,
      chunks,
    }
  }

  async select(file: UploadFile): Promise<void> {
    this.task++
    const task = this.task
    this.resetTask()
    this.stopHash?.()
    this.file = file
    this.fileName = file.name
    this.size = file.size
    this.phase = "hashing"
    this.message = "正在计算哈希"
    this.emit()
    const job = this.hasher.start(file)
    this.stopHash = job.stop
    try {
      const digest = await job.done
      if (task !== this.task) return
      job.stop()
      this.stopHash = undefined
      this.sha256 = digest
      this.phase = "ready"
      this.message = "可以开始上传"
      this.emit()
    } catch {
      if (task !== this.task) return
      this.fail("哈希计算失败")
    }
  }

  setConcurrency(value: number): void {
    if (!Number.isInteger(value) || value < 1 || value > 6) return
    this.concurrency = value
    this.emit()
    if (this.phase === "uploading" && !this.paused) void this.pump()
  }

  async start(): Promise<void> {
    if (!this.file || this.phase !== "ready") return
    const task = this.task
    const init = await this.api.create({ fileName: this.fileName, size: this.size, sha256: this.sha256 })
    if (task !== this.task) return
    this.applyInit(init)
    if (init.result === "instant") return
    if (init.status === "merging") {
      await this.pollMerge(task)
      return
    }
    this.phase = "uploading"
    this.message = "正在上传"
    this.emit()
    await this.pump()
  }

  pause(): void {
    if (this.phase !== "uploading" && this.phase !== "paused") return
    this.paused = true
    this.phase = "paused"
    this.message = "已暂停"
    for (const cancel of this.cancelWaits) cancel()
    this.cancelWaits.clear()
    this.emit()
  }

  async resume(): Promise<void> {
    if (!this.uploadId || (this.phase !== "paused" && this.phase !== "failed")) return
    const task = this.task
    this.paused = false
    const status = await this.api.get(this.uploadId)
    if (task !== this.task) return
    if (status.status === "completed" && status.file) {
      this.phase = "completed"
      this.fileId = status.file.id
      this.message = "上传成功"
      this.emit()
      return
    }
    if (status.status === "failed") {
      this.fail("校验失败")
      return
    }
    if (status.status === "merging") {
      await this.pollMerge(task)
      return
    }
    this.applyReceived(status.received)
    this.attempts.clear()
    this.deferredRetry.clear()
    this.pendingTimers = 0
    this.completeSent = false
    this.followUpUsed = false
    for (let index = 0; index < chunkCount(this.size); index++) {
      if (!this.confirmed.has(index)) this.chunkStatus.set(index, "pending")
    }
    this.phase = "uploading"
    this.message = "正在上传"
    this.emit()
    await this.pump()
  }

  dispose(): void {
    this.task++
    this.stopHash?.()
    this.stopHash = undefined
    for (const cancel of this.cancelWaits) cancel()
    this.cancelWaits.clear()
  }

  private applyInit(init: InitResult): void {
    if (init.result === "instant") {
      this.phase = "completed"
      this.fileId = init.file.id
      this.message = "上传成功"
      this.emit()
      return
    }
    this.uploadId = init.uploadId
    this.size = init.size
    this.applyReceived(init.received)
    this.emit()
  }

  private async pollMerge(task: number): Promise<void> {
    this.phase = "merging"
    this.message = "正在合并"
    this.emit()
    const deadline = this.clock.now() + MERGE_LIMIT_MS
    while (this.clock.now() < deadline) {
      await this.wait(MERGE_POLL_MS)
      if (task !== this.task) return
      const status = await this.api.get(this.uploadId)
      if (task !== this.task) return
      if (status.status === "completed" && status.file) {
        this.phase = "completed"
        this.fileId = status.file.id
        this.message = "上传成功"
        this.emit()
        return
      }
      if (status.status === "failed") {
        this.fail("校验失败")
        return
      }
      if (status.status === "uploading") {
        this.applyReceived(status.received)
        this.completeSent = false
        this.followUpUsed = false
        this.phase = "uploading"
        this.message = "正在上传"
        this.emit()
        await this.pump()
        return
      }
    }
    this.fail("合并结果未知")
  }

  private async pump(): Promise<void> {
    if (this.paused || this.phase !== "uploading") return
    while (this.inFlight < this.concurrency) {
      const index = this.nextPending()
      if (index === undefined) break
      this.launch(index)
    }
    if (this.canComplete()) await this.finish(this.task)
  }

  private launch(index: number): void {
    this.inFlight++
    this.chunkStatus.set(index, "uploading")
    this.emit()
    void this.send(index, this.task, this.attempts.get(index) ?? 0)
  }

  private async send(index: number, task: number, attempt: number): Promise<void> {
    let retryDelay = 0
    try {
      await this.api.putChunk(this.uploadId, index, this.slice(index))
      if (task !== this.task) return
      this.confirm(index)
    } catch (error) {
      if (task !== this.task) return
      retryDelay = await this.failureDelay(index, attempt, error)
    } finally {
      this.inFlight--
    }
    if (task !== this.task) return
    if (retryDelay > 0) {
      this.chunkStatus.set(index, "retrying")
      this.pendingTimers++
      this.emit()
      await this.wait(retryDelay)
      this.pendingTimers--
      if (task !== this.task) return
      if (this.paused || this.phase !== "uploading") {
        this.deferredRetry.add(index)
        return
      }
      // Why: launching here ignores chunks already in flight and can exceed concurrency.
      this.attempts.set(index, attempt + 1)
      this.chunkStatus.set(index, "pending")
      await this.pump()
      return
    }
    if (!this.paused && this.phase === "uploading") await this.pump()
  }

  private async failureDelay(index: number, attempt: number, error: unknown): Promise<number> {
    if (error instanceof ApiError && error.status === 500) {
      const status = await this.api.get(this.uploadId)
      if (status.received.includes(index)) {
        this.confirm(index)
        return 0
      }
    }
    if (!isRetryable(error) || attempt >= 8) {
      this.chunkStatus.set(index, "failed")
      const detail = error instanceof ApiError ? `${error.status} ${error.code}` : "上传失败"
      this.fail(detail)
      return 0
    }
    if (error instanceof ApiError) this.message = `${error.status} ${error.code}`
    const retryAfter = error instanceof ApiError ? error.retryAfterSeconds ?? 0 : 0
    const backoff = BACKOFF_MS[Math.min(attempt, BACKOFF_MS.length - 1)]
    return Math.max(backoff, retryAfter * 1000)
  }

  private async finish(task: number): Promise<void> {
    if (!this.canComplete()) return
    this.completeSent = true
    this.phase = "completing"
    this.message = "正在合并"
    this.emit()
    try {
      const result = await this.api.complete(this.uploadId)
      if (task !== this.task) return
      this.phase = "completed"
      this.fileId = result.file.id
      this.message = "上传成功"
      this.emit()
    } catch {
      if (task !== this.task) return
      await this.recoverComplete(task)
    }
  }

  private async recoverComplete(task: number): Promise<void> {
    const status = await this.api.get(this.uploadId)
    if (task !== this.task) return
    if (status.status === "completed" && status.file) {
      this.phase = "completed"
      this.fileId = status.file.id
      this.message = "上传成功"
      this.emit()
      return
    }
    if (status.status === "merging") {
      await this.pollMerge(task)
      return
    }
    if (status.status === "uploading" && !this.followUpUsed) {
      this.applyReceived(status.received)
      this.followUpUsed = true
      this.completeSent = false
      this.phase = "uploading"
      if (this.canComplete()) {
        await this.finish(task)
        return
      }
    }
    this.fail("合并结果未知")
  }

  private canComplete(): boolean {
    return (
      this.phase === "uploading" &&
      !this.paused &&
      !this.completeSent &&
      this.inFlight === 0 &&
      this.pendingTimers === 0 &&
      this.deferredRetry.size === 0 &&
      this.confirmed.size === chunkCount(this.size) &&
      chunkCount(this.size) > 0
    )
  }

  private nextPending(): number | undefined {
    for (let index = 0; index < chunkCount(this.size); index++) {
      if (this.confirmed.has(index) || this.chunkStatus.get(index) === "uploading" || this.chunkStatus.get(index) === "retrying") {
        continue
      }
      if (this.deferredRetry.has(index)) continue
      return index
    }
    return undefined
  }

  private confirm(index: number): void {
    this.confirmed.add(index)
    this.chunkStatus.set(index, "confirmed")
    this.attempts.delete(index)
    this.deferredRetry.delete(index)
  }

  private applyReceived(received: number[]): void {
    this.confirmed.clear()
    for (const index of received) this.confirm(index)
  }

  private applyStatus(status: SessionView): void {
    this.applyReceived(status.received)
    if (status.status === "completed" && status.file) {
      this.phase = "completed"
      this.fileId = status.file.id
      this.message = "上传成功"
    }
  }

  private slice(index: number): Blob {
    if (!this.file) throw new Error("no file")
    const range = chunkRange(this.size, index)
    return this.file.slice(range.start, range.end)
  }

  private confirmedBytes(): number {
    let total = 0
    for (const index of this.confirmed) {
      const range = chunkRange(this.size, index)
      total += range.end - range.start
    }
    return total
  }

  private wait(ms: number): Promise<void> {
    return new Promise((resolve) => {
      let settled = false
      const finish = () => {
        if (settled) return
        settled = true
        this.cancelWaits.delete(cancelWait)
        resolve()
      }
      const cancel = this.clock.schedule(ms, finish)
      const cancelWait = () => {
        cancel()
        finish()
      }
      this.cancelWaits.add(cancelWait)
    })
  }

  private fail(message: string): void {
    this.phase = "failed"
    this.message = message
    this.emit()
  }

  private resetTask(): void {
    this.paused = false
    this.inFlight = 0
    this.pendingTimers = 0
    this.completeSent = false
    this.followUpUsed = false
    this.uploadId = ""
    this.fileId = ""
    this.sha256 = ""
    this.confirmed.clear()
    this.attempts.clear()
    this.deferredRetry.clear()
    this.chunkStatus.clear()
    for (const cancel of this.cancelWaits) cancel()
    this.cancelWaits.clear()
  }

  private emit(): void {
    const snapshot = this.snapshot()
    for (const listener of this.listeners) listener(snapshot)
  }
}

function isRetryable(error: unknown): boolean {
  if (!(error instanceof ApiError)) return true
  return error.status === 0 || error.status === 429 || error.status === 500 || error.status === 503
}
