import { createSHA256 } from "hash-wasm"
import { HASH_SLICE } from "./chunk"

interface HashRequest {
  file: File
}

self.onmessage = async (event: MessageEvent<HashRequest>) => {
  const file = event.data.file
  const hasher = await createSHA256()
  hasher.init()
  for (let offset = 0; offset < file.size; offset += HASH_SLICE) {
    const bytes = new Uint8Array(await file.slice(offset, offset + HASH_SLICE).arrayBuffer())
    hasher.update(bytes)
  }
  self.postMessage({ digest: hasher.digest("hex") })
}
