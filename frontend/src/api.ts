import { chunkCount } from "./chunk"

export class ApiError extends Error {
  constructor(
    readonly status: number,
    readonly code: string,
    readonly retryAfterSeconds?: number,
  ) {
    super(code)
  }
}

export interface PublishedFile {
  id: string
  fileName: string
  size: number
  sha256: string
}

export interface SessionView {
  uploadId: string
  status: "uploading" | "merging" | "failed" | "completed"
  fileName: string
  size: number
  sha256: string
  chunkSize: number
  chunkCount: number
  received: number[]
  file?: PublishedFile
}

export type InitResult =
  | ({ result: "created" | "resumed" } & SessionView)
  | {
      result: "instant"
      status: "completed"
      fileName: string
      size: number
      sha256: string
      file: PublishedFile
    }

export interface UploadApi {
  create(input: { fileName: string; size: number; sha256: string }): Promise<InitResult>
  get(uploadId: string): Promise<SessionView>
  putChunk(uploadId: string, index: number, body: Blob): Promise<{ duplicate: boolean }>
  complete(uploadId: string): Promise<{ file: PublishedFile }>
  debug(settings: { failureRate: number; slow: boolean }): Promise<void>
  reset(): Promise<void>
}

export function createUploadApi(fetchImpl: typeof fetch = fetch): UploadApi {
  return {
    async create(input) {
      return parseInit(await request(fetchImpl, "POST", "/api/uploads", input))
    },
    async get(uploadId) {
      return parseSession(await request(fetchImpl, "GET", `/api/uploads/${uploadId}`))
    },
    async putChunk(uploadId, index, body) {
      const payload = await request(fetchImpl, "PUT", `/api/uploads/${uploadId}/chunks/${index}`, body)
      const record = asRecord(payload)
      if (typeof record.duplicate !== "boolean") throw new Error("invalid chunk response")
      return { duplicate: record.duplicate }
    },
    async complete(uploadId) {
      const payload = await request(fetchImpl, "POST", `/api/uploads/${uploadId}/complete`)
      const file = parseFile(asRecord(payload).file)
      return { file }
    },
    async debug(settings) {
      await request(fetchImpl, "PUT", "/api/debug/settings", settings)
    },
    async reset() {
      await request(fetchImpl, "POST", "/api/debug/reset", { confirm: true })
    },
  }
}

async function request(fetchImpl: typeof fetch, method: string, url: string, body?: unknown): Promise<unknown> {
  const headers = new Headers()
  let payload: BodyInit | undefined
  if (body instanceof Blob) {
    payload = body
    headers.set("Content-Type", "application/octet-stream")
  } else if (body !== undefined) {
    payload = JSON.stringify(body)
    headers.set("Content-Type", "application/json")
  }
  let response: Response
  try {
    response = await fetchImpl(url, { method, body: payload, headers })
  } catch {
    throw new ApiError(0, "network")
  }
  if (!response.ok) {
    let code = "http_error"
    try {
      const parsed = asRecord(await response.json())
      const error = asRecord(parsed.error)
      if (typeof error.code === "string") code = error.code
    } catch {
      // Keep the real status. A proxy 502 must not look like a backend 500.
      code = "http_error"
    }
    const retryAfter = Number(response.headers.get("Retry-After"))
    throw new ApiError(response.status, code, Number.isFinite(retryAfter) ? retryAfter : undefined)
  }
  if (response.status === 204) return {}
  return response.json()
}

function parseInit(value: unknown): InitResult {
  const record = asRecord(value)
  if (record.result === "instant") {
    return {
      result: "instant",
      status: "completed",
      fileName: text(record, "fileName"),
      size: num(record, "size"),
      sha256: text(record, "sha256"),
      file: parseFile(record.file),
    }
  }
  if (record.result !== "created" && record.result !== "resumed") {
    throw new Error("invalid init result")
  }
  const session = parseSession(record)
  return { ...session, result: record.result }
}

function parseSession(value: unknown): SessionView {
  const record = asRecord(value)
  const status = record.status
  if (status !== "uploading" && status !== "merging" && status !== "failed" && status !== "completed") {
    throw new Error("invalid status")
  }
  const received = Array.isArray(record.received) ? record.received.filter((item) => typeof item === "number") : []
  const session: SessionView = {
    uploadId: text(record, "uploadId"),
    status,
    fileName: text(record, "fileName"),
    size: num(record, "size"),
    sha256: text(record, "sha256"),
    chunkSize: num(record, "chunkSize"),
    chunkCount: chunkCount(num(record, "size")),
    received,
  }
  if (record.file !== undefined) session.file = parseFile(record.file)
  return session
}

function parseFile(value: unknown): PublishedFile {
  const record = asRecord(value)
  return {
    id: text(record, "id"),
    fileName: text(record, "fileName"),
    size: num(record, "size"),
    sha256: text(record, "sha256"),
  }
}

function asRecord(value: unknown): Record<string, unknown> {
  if (!value || typeof value !== "object") throw new Error("invalid response")
  return value as Record<string, unknown>
}

function text(record: Record<string, unknown>, key: string): string {
  const value = record[key]
  if (typeof value !== "string") throw new Error(`invalid ${key}`)
  return value
}

function num(record: Record<string, unknown>, key: string): number {
  const value = record[key]
  if (typeof value !== "number") throw new Error(`invalid ${key}`)
  return value
}
