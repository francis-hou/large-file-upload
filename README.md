# 大文件断点续传 Demo

当前状态：T-01 至 T-06 已完成本地实现和联调。独立验收测试仍另起会话。

仓库：<https://github.com/francis-hou/large-file-upload>（私有）

## 本机运行

需要 Go 1.27 和 Node.js 22。两个进程都在本机运行。

后端：

```bash
cd backend
go run ./cmd/server
```

服务监听 `http://127.0.0.1:8080`，数据写在 `backend/data/`，该目录不要提交。

前端：

```bash
cd frontend
npm install
npm test
npm run dev
```

页面在 `http://localhost:5173`。Vite 把 `/api` 代理到后端。选择文件后可上传、暂停、继续，并用调试面板调节失败率、限速和清空服务端文件。

## 已执行的小文件联调

2026-12-08 在前后端都启动后执行：

```bash
cd frontend
LIVE=1 npx vitest run src/live.integration.test.ts
```

结果通过。覆盖了小文件上传中的暂停和继续、只补传缺失分片、同一文件秒传、清空后重新创建上传，以及对已发布文件的 `Range: bytes=0-0` 读取。1 GiB 以上的资源验证留到里程碑。

## 目录

- `backend/`：Go 后端及单元测试。
- `frontend/`：Vite + TypeScript 页面及单元测试。
- `tests/`：独立测试规范及后续测试资产。
- `docs/`：需求、设计、任务和接口契约。
