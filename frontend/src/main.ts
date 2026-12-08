import { createUploadApi } from "./api"
import { createWorkerHasher } from "./hasher"
import { UploadController, type UploadFile, type UploadSnapshot } from "./controller"

const api = createUploadApi()
const controller = new UploadController(api, createWorkerHasher())

const fileInput = document.querySelector<HTMLInputElement>("#file")
const startButton = document.querySelector<HTMLButtonElement>("#start")
const pauseButton = document.querySelector<HTMLButtonElement>("#pause")
const resumeButton = document.querySelector<HTMLButtonElement>("#resume")
const concurrencyInput = document.querySelector<HTMLInputElement>("#concurrency")
const phase = document.querySelector<HTMLElement>("#phase")
const progress = document.querySelector<HTMLElement>("#progress")
const chunks = document.querySelector<HTMLElement>("#chunks")
const failure = document.querySelector<HTMLInputElement>("#failure")
const failureValue = document.querySelector<HTMLElement>("#failure-value")
const slow = document.querySelector<HTMLInputElement>("#slow")
const reset = document.querySelector<HTMLButtonElement>("#reset")
const download = document.querySelector<HTMLAnchorElement>("#download")

fileInput?.addEventListener("change", () => {
  const file = fileInput.files?.[0]
  if (!file) return
  void controller.select(file as UploadFile)
})

startButton?.addEventListener("click", () => {
  void controller.start()
})
pauseButton?.addEventListener("click", () => controller.pause())
resumeButton?.addEventListener("click", () => {
  void controller.resume()
})
concurrencyInput?.addEventListener("change", () => {
  controller.setConcurrency(Number(concurrencyInput.value))
  concurrencyInput.value = String(controller.snapshot().concurrency)
})

failure?.addEventListener("input", () => {
  if (failureValue) failureValue.textContent = `${failure.value}%`
})
failure?.addEventListener("change", () => {
  void api.debug({ failureRate: Number(failure.value), slow: slow?.checked ?? false })
})
slow?.addEventListener("change", () => {
  void api.debug({ failureRate: Number(failure?.value ?? 0), slow: slow.checked })
})
reset?.addEventListener("click", () => {
  if (!window.confirm("确定清空服务端文件？")) return
  void api.reset()
})

window.addEventListener("pagehide", () => controller.dispose())

controller.subscribe(render)

function render(snapshot: UploadSnapshot): void {
  if (phase) phase.textContent = `${label(snapshot.phase)} ${snapshot.message}`.trim()
  if (progress && snapshot.size > 0) {
    progress.textContent = `${snapshot.confirmedBytes} / ${snapshot.size} 字节`
  }
  if (!chunks) return
  chunks.replaceChildren()
  for (const chunk of snapshot.chunks) {
    const item = document.createElement("li")
    item.textContent = `分片 ${chunk.index}：${chunkStatus(chunk.status)}`
    chunks.append(item)
  }
  if (!download) return
  if (snapshot.phase === "completed" && snapshot.fileId) {
    download.hidden = false
    download.href = `/api/files/${snapshot.fileId}`
    download.textContent = "下载"
  } else {
    download.hidden = true
    download.removeAttribute("href")
  }
}

function label(phaseName: UploadSnapshot["phase"]): string {
  switch (phaseName) {
    case "hashing":
      return "计算哈希"
    case "ready":
      return "就绪"
    case "uploading":
      return "上传中"
    case "paused":
      return "已暂停"
    case "merging":
    case "completing":
      return "合并中"
    case "completed":
      return "已完成"
    case "failed":
      return "失败"
    default:
      return "空闲"
  }
}

function chunkStatus(status: UploadSnapshot["chunks"][number]["status"]): string {
  switch (status) {
    case "uploading":
      return "上传中"
    case "confirmed":
      return "已确认"
    case "retrying":
      return "重试中"
    case "failed":
      return "失败"
    default:
      return "待上传"
  }
}
