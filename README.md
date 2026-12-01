# lab-ingest-gateway

实验室采集网关的本机对象库服务：分段上传、断点续传、幂等提交、版本化读取、
在线时点备份（可暂停/续做）、仅凭备份独立开库恢复。TypeScript + Node.js 实现，
仅使用本地文件持久化（追加日志 + 检查点 + 不可变内容寻址块），无任何运行时依赖。

## 快速开始

```bash
npm install          # 仅需 devDependencies（typescript）
npm run build        # 编译到 dist/
npm run demo         # 一条命令：编译 + 启动服务 + 注入故障 + 恢复检查（< 80s）
npm run verify       # 一条命令：非阻塞/有界工作量/续做/独立开库切点的专项验收（< 80s）

# 正常运行
node dist/server.js --port 8080 --data ./data

# 从完整备份恢复到新目录（原目录不可用时）
node dist/restore.js --backup <导出目录> --data <新数据目录>
node dist/server.js --port 8080 --data <新数据目录>
```

`npm run demo` 会真实启动多个服务进程，依次注入：上传中途 SIGKILL、客户端
中途断连、导出中途 SIGKILL、源数据目录删除，并输出逐项检查结果、暂停备份的
空间占用对照、续做时从源库实际读取的字节范围清单。演示产物在 `.demo/`（含各
服务日志 `.demo/logs/`）。

## 存储模型

```
<dataDir>/
  chunks/<aa>/<sha256>      不可变内容寻址数据块（1 个分段 = 1 个块）
  chunks/tmp/               写入中的临时块（崩溃后启动时清理）
  journal/<n>.journal       追加式 JSONL 变更日志，应答前 fsync
  checkpoints/state-<lsn>.json   元数据全量快照（用于截断日志、加速重启）
  backups/<id>.snapshot.json     备份建立时的时点元数据快照
```

- 每个变更分配单调 LSN，先写日志（fsync）再应答，SIGKILL 后重启按检查点 +
  日志重放精确恢复。
- 块以引用计数管理：被可读版本或活动上传引用即存活；清理旧版本后计数归零
  的块由回收器删除。回收器只检查"零引用候选集"（引用计数降到 0 时入集），
  不再全库遍历块表，因此单次前台清理的工作量与库规模无关。
- **备份钉住（pin）两阶段**：`POST /backups` 在请求内只做一次内存块索引扫描
  （仅收集哈希、无序列化、无文件 IO）并随一条日志原子装钉，回收器从此不删
  被钉住的块——即使清理在快照文件写完前落地也安全；全量元数据序列化与快照
  文件写入被推迟到请求返回后协作完成（状态先 `pinning` 后 `active`）。暂停的
  备份因此只钉住"时点快照那么大"的一块固定集合——与之后覆盖/清理多少轮无关。
  导出完成（或备份删除）后钉住释放，占用回落。
- **下载保护**：开始下载时对所选版本的全部块加读者引用，下载结束才释放；
  覆盖或清理不影响已经开始的下载。

## 一致性时点

`POST /backups` 在请求处理内取一次一致性快照（当前 LSN），返回
`requestedAt / snapshotAt / returnedAt` 三个墙钟时间，恢复时点严格落在请求
发起与成功返回之间。名称指向、全部可读版本、上传回执、未完成上传的已确认
字节都来自同一 LSN 的状态。请求路径上只装钉块哈希（一条日志），全量元数据
序列化推迟到响应之后；导出逐块以**异步流式**复制（不再有整块的阻塞式
read/write）并让出事件循环——上传与清理全程无需等待全库遍历、序列化或复制。
请求路径的有界工作量由 `/admin/stats` 的 `metrics` 暴露（备份请求的版本/
上传元数据扫描数恒为 0；回收只计零引用候选扫描），`POST /admin/metrics-reset`
可归零后做规模对照。

## HTTP API

### 上传（分段、可续传、幂等）

| 方法 | 路径 | 说明 |
|---|---|---|
| `PUT` | `/uploads/{uploadId}` | 创建上传，body `{"name":"obj"}`。同 ID 重复调用返回当前状态（续传入口） |
| `GET` | `/uploads/{uploadId}` | 查询已确认分段与字节数（客户端据此续传） |
| `PUT` | `/uploads/{uploadId}/parts/{n}` | 上传第 n 段（body 为字节流，可带 `X-Content-Sha256` 校验）。已确认分段重发相同内容返回原回执（`dedup:true`），只生效一次；内容不同返回 409 |
| `POST` | `/uploads/{uploadId}/commit` | 提交为新版本。已提交的上传重发提交返回**原始回执**，只生效一次（跨重启、跨恢复均成立） |
| `POST` | `/uploads/{uploadId}/abort` | 中止并回收已确认分段 |

提交回执：`{uploadId, name, versionId, size, sha256, commitLsn, committedAt}`。
对象摘要对分段哈希串联再哈希（`sha256(join(partSha256))`）。对象完整提交后才可读。

```bash
curl -X PUT   localhost:8080/uploads/up-1 -H 'content-type: application/json' -d '{"name":"run-42"}'
curl -X PUT   localhost:8080/uploads/up-1/parts/1 --data-binary @part1.bin
curl -X PUT   localhost:8080/uploads/up-1/parts/2 --data-binary @part2.bin
curl -X POST  localhost:8080/uploads/up-1/commit
```

### 读取与版本清理

| 方法 | 路径 | 说明 |
|---|---|---|
| `GET` | `/objects` | 列出名称 -> 当前版本 |
| `GET` | `/objects/{name}` | 流式读当前版本（响应头带 `x-version-id`、`x-sha256`） |
| `GET` | `/objects/{name}/versions` | 列出全部可读版本 |
| `GET` | `/objects/{name}/versions/{vid}` | 按版本读（被清理后 404；已开始下载不受影响） |
| `POST` | `/objects/{name}/cleanup` | `{"keep":N}` 只保留最新 N 个版本 |
| `DELETE` | `/objects/{name}/versions/{vid}` | 删除指定版本 |
| `DELETE` | `/objects/{name}` | 删除全部版本与名称指向 |

### 备份

| 方法 | 路径 | 说明 |
|---|---|---|
| `POST` | `/backups` | `{"exportDir":"..."}` 建立备份，立即返回 `{backupId, lsn, requestedAt, snapshotAt, returnedAt, state:"pinning", ...}`；钉住随日志同步生效，快照文件在响应后写完（状态转 `active`） |
| `POST` | `/backups/{id}/export` | 启动/续做导出（异步）。快照仍在物化时返回 409 并由客户端短暂重试；源服务或导出被强杀后再次调用即沿原时点续做；已确认写入备份的块不会从源库重读 |
| `POST` | `/backups/{id}/pause` | 暂停导出（块边界上停，进度已落盘） |
| `GET` | `/backups/{id}` | 状态、进度、会话数 |
| `GET` | `/backups/{id}/progress` | 导出进度与每次会话实际从源库读取的范围清单 |

导出目录（单独计量）：

```
<exportDir>/
  snapshot.json           时点元数据（名称、版本、上传回执、未完成上传的已确认分段）
  chunks/<aa>/<sha256>    数据块
  progress.json           断点续做与审计状态（每块落盘一次）
  backup-complete.json    完成标记（原子写入；存在即"完整备份"，恢复的前提）
```

### 管理

| 方法 | 路径 | 说明 |
|---|---|---|
| `GET` | `/admin/stats` | LSN、对象/版本/块计数、目录占用、备份列表、请求路径有界工作量 `metrics` |
| `POST` | `/admin/reclaim` | 立即执行一轮块回收（只扫描零引用候选集） |
| `POST` | `/admin/checkpoint` | 立即写检查点并截断日志 |
| `POST` | `/admin/metrics-reset` | 有界工作量计数器归零（验收做规模对照用） |
| `GET` | `/health` | 健康检查 |

## 恢复

```bash
node dist/restore.js --backup .demo/E --data ./newdir
```

仅接受含 `backup-complete.json` 的完整备份；逐块校验 sha256 后写入新目录的
检查点。新目录与原目录完全独立，LSN 从恢复时点继续。恢复后：

- 原上传标识仍可用：已提交的上传重复提交返回原回执；未完成的上传从已确认
  分段续传；
- 名称指向与全部可读版本即恢复时点状态；时点之后的写入不在其中。

## 测试数据与故障夹具

- `src/datagen.ts`：确定性测试数据（`block(seed, size)`），演示据此在恢复后
  重新生成期望内容做逐字节核对。
- `GATEWAY_EXPORT_THROTTLE_MS`：导出每块人工延时（默认 0），供演示/测试在
  导出中途暂停或 SIGKILL。
- `GATEWAY_MATERIALIZE_DELAY_MS`：备份快照物化的人工延时（默认 0），供测试
  确定性地在 `pinning` 窗口内 SIGKILL。
- `GATEWAY_RETAIN_CUTS=1`：把每次备份物化得到的切点快照另存到
  `backups/cuts/<id>.cut.json`，供验收独立比对。
- `src/demo.ts`：完整故障注入与验收流程（`npm run demo`）。
- `src/verify.ts`：非阻塞与同切点专项验收（`npm run verify`），证明前台工作量
  不随库规模线性增长、写入/清理先于备份全量工作完成、强杀与检查点轮换后续做
  不重读、暂停占用有界，并独立开库核对同一切点。

## 设计要点（对应需求）

- **前台不随库规模增长**：`POST /backups` 请求内只扫描内存块索引收集哈希并
  写一条装钉日志（无元数据序列化、无文件 IO、无块复制）；全量序列化与快照
  文件在响应后协作完成。回收只遍历零引用候选集而非整个块表。导出用异步流式
  复制，逐块让出事件循环。`verify` 以计数器 + 延迟在 2.5 倍规模库上对照。
- **全量工作未完成也能写能清**：装钉在请求内同步生效，分段确认与旧版清理在
  快照物化、导出进行中照常成功；物化窗口内的删除+回收也不会丢掉切点所需的块。
- **续传**：上传标识即幂等键；分段确认与提交先落日志再应答；重启后按原标识
  查询已确认进度继续。
- **只生效一次**：重复分段（同内容）与重复提交都返回首次结果；提交回执持久
  化，跨重启、跨恢复一致。
- **强杀/轮换后续做同一切点**：切点 LSN 与装钉集在建立请求的日志里落盘；快照
  物化按记录的切点 LSN 重构（必要时从检查点+日志重放到该 LSN），检查点截断
  日志不影响续做。暂停备份钉住的只是时点快照引用的固定块集；覆盖轮数增加不
  扩大该集合（`verify` 中 4 轮与 12 轮的源目录超额占用相同，导出完成后回落到
  基线）。导出目录单独计量。
- **续做不重读**：导出进度逐块落盘在导出目录；源服务或导出被强杀后，续做
  只读缺失块，`GET /backups/{id}/progress` 可核对每次会话实际读取的范围。
