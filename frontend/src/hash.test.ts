import { createSHA256 } from "hash-wasm"
import { describe, expect, it } from "vitest"

describe("hash-wasm", () => {
  it("hashes incrementally with the streaming SHA-256 API", async () => {
    const hasher = await createSHA256()
    hasher.init()
    hasher.update(new Uint8Array([97]))
    hasher.update(new Uint8Array([98, 99]))
    expect(hasher.digest("hex")).toBe("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad")
  })
})
