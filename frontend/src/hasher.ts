import type { HashJob, Hasher, UploadFile } from "./controller"

export function createWorkerHasher(): Hasher {
  let worker: Worker | undefined
  return {
    start(file: UploadFile): HashJob {
      worker?.terminate()
      worker = new Worker(new URL("./hash.worker.ts", import.meta.url), { type: "module" })
      const current = worker
      const done = new Promise<string>((resolve, reject) => {
        current.onmessage = (event: MessageEvent<{ digest?: string }>) => {
          if (typeof event.data.digest !== "string") {
            reject(new Error("hash worker returned no digest"))
            return
          }
          resolve(event.data.digest)
        }
        current.onerror = () => reject(new Error("hash worker failed"))
        current.postMessage({ file })
      })
      return {
        done,
        stop() {
          current.terminate()
          if (worker === current) worker = undefined
        },
      }
    },
  }
}
