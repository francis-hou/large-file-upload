import { describe, expect, it } from "vitest"
import { ApiError, createUploadApi } from "./api"

describe("request errors", () => {
  it("keeps the proxy status when the body is not the backend error", async () => {
    const api = createUploadApi(async () => new Response("<html>bad gateway</html>", { status: 502 }))
    await expect(api.create({ fileName: "a.bin", size: 1, sha256: "ab".repeat(32) })).rejects.toMatchObject({
      status: 502,
      code: "http_error",
    })
  })

  it("keeps a backend 503 injected_failure distinct from a proxy error", async () => {
    const api = createUploadApi(async () =>
      Response.json({ error: { code: "injected_failure", message: "调试设置使这次分片失败" } }, { status: 503 }),
    )
    await expect(api.putChunk("abc", 0, new Blob(["x"]))).rejects.toEqual(expect.any(ApiError))
    try {
      await api.putChunk("abc", 0, new Blob(["x"]))
    } catch (error) {
      expect(error).toMatchObject({ status: 503, code: "injected_failure" })
    }
  })
})
