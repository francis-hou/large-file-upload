# 大文件断点续传 Demo

在本机上传数百 MB 到 5 GiB 的文件。网络中断或刷新页面后，重新选择同一文件只会补传服务端还没有的分片。服务端已经有完整且长度一致的文件时，直接上传成功，不再传输正文。

后端是 Go，只监听 `127.0.0.1:8080`。页面是 Vite + TypeScript，开发时把 `/api` 代理到后端。这是无账号的本机演示，不是多用户系统。

## 启动

需要 Go 1.27 和 Node.js 22。在仓库根目录执行：

```bash
./scripts/dev.sh
```

然后打开 <http://localhost:5173>。按 Ctrl+C 会同时停下页面和后端。

第一次运行会在缺少 `frontend/node_modules` 时自动安装前端依赖。上传数据写在 `backend/data/`，不要提交这个目录。如果 `127.0.0.1:8080` 已被占用，先结束旧进程再启动。

## 页面能做什么

1. 选择文件后，在 Web Worker 里按约 1 MiB 增量计算 SHA-256。
2. 按 5 MiB 分片上传，默认 3 路并发，可在 1 到 6 之间调整。
3. 显示总进度和每个分片的状态。进度只统计服务端已确认的字节。
4. 暂停会停住新的分片、重试和自动合并；继续前先查询服务端，只传缺失分片。
5. 调试面板可以设置分片失败率、打开限速，或清空服务端文件后重新演示。

文件身份是 SHA-256 加上字节数，不看文件名。超过 24 小时没有进展的未完成上传会被清理。已发布文件支持 HTTP Range 下载。

## 目录

| 路径 | 内容 |
| --- | --- |
| `backend/cmd/server` | 进程入口，监听 `127.0.0.1:8080` |
| `backend/internal/store` | 本地磁盘、原子元数据和启动恢复 |
| `backend/internal/upload` | 会话、分片提交、合并发布 |
| `backend/internal/httpapi` | 契约里的 HTTP 接口和本机调试 |
| `frontend/src` | 页面、哈希 Worker 和上传调度 |
| `docs/requirements.md` | 需求 |
| `docs/design.md` | 技术设计 |
| `docs/api.yaml` | OpenAPI 契约 |
| `docs/tasks.md` | 任务拆分 |
| `tests/` | 独立测试规范，验收用例另起会话编写 |

## 测试

```bash
cd backend && go test -count=1 ./...
cd frontend && npm test
```

前后端都已启动时，可以用下面的命令再跑一遍小文件联调。它覆盖暂停后续传、只补缺失分片、秒传、清空后重传，以及 `Range: bytes=0-0`：

```bash
cd frontend && LIVE=1 npx vitest run src/live.integration.test.ts
```

不设置 `LIVE=1` 时，`npm test` 会跳过这条联调。1 GiB 以上的大文件验证留到里程碑，不作为日常命令。
