# lab-ingest-gateway

实验室采集网关的本机对象库服务：分段上传、断点续传、幂等提交、版本化读取、
在线时点备份（可暂停/续做、导出进程可独立强杀、跨网关重启的单写者围栏）、
仅凭备份独立开库恢复。TypeScript + Node.js 实现，仅使用本地文件持久化
（追加日志 + 检查点 + 不可变内容寻址块），无任何运行时依赖。

## 快速开始

```bash
npm install          # 仅需 devDependencies（typescript）
npm run build        # 编译到 dist/
npm run demo         # 一条命令：编译 + 启动多进程 + 注入故障 + 恢复检查（< 80s）

# 正常运行
node dist/server.js --port 8080 --data ./data

# 独立导出进程（通常由网关自动以 flock 包装启动，也可手工拉起）
node dist/exporter.js --source ./data --backup <id> --export-dir <dir> \
     --epoch <n> --token <token>

# 从完整备份恢复到新目录（原目录不可用时）
node dist/restore.js --backup <导出目录> --data <新数据目录>
node dist/server.js --port 8080 --data <新数据目录>
```

`npm run demo` 会真实启动多个服务进程，依次注入：**复制中强杀导出进程**、
**完成交接时强杀网关（旧导出仍存活）**、源数据目录删除，并输出逐项检查
结果与每次续做会话实际从源库读取的字节范围清单。演示产物在 `.demo/`
（网关日志 `.demo/logs/`，导出进程日志在各导出目录内）。

## 进程模型与单写者围栏

导出**不是网关内的协程，而是独立的 OS 进程**（`dist/exporter.js`，通常由
网关经 `flock -n <导出目录>/export.lock` 包装拉起，独立进程组、`unref`）：

- 导出进程**只读源数据目录、只写导出目录**，不碰网关的日志/元数据。强杀
  导出进程不影响网关：上传确认、提交、版本清理照常应答。
- 网关被强杀时导出进程成为孤儿并继续运行；网关重启后的 `reconcile()`
  立即把租约纪元（epoch）加一，孤儿在下一次落盘前的围栏检查处自行退出，
  **不能再写一个字节的进度，也不能发布完成标记**。
- 每次 `POST /backups/{id}/export` 都换发新的单调 epoch + 随机 token
  （`export-lease.json`，原子落盘）。导出进程在**每次持久化写之前**重新
  校验租约；完成标记只可能由当前租约持有者写出。同一备份因此在任意时刻
  最多只有一个实例能写进度、发布结果。
- 同一主机上还有一层 `flock(2)` 内核锁（`export.lock`）串行化存活的导出
  进程；SIGKILL 由内核自动释放锁。没有 `flock` 二进制时退化为带 PID
  探活的令牌锁文件，单写者安全性仍由 epoch 围栏保证。

续做恒用**原备份编号、原时点切点**：导出目录里已确认的块（`progress.json`
逐块 fsync）一律跳过，绝不从源库重读；切点需要的源块被备份 pin 钉住，
回收器在导出完成前不会删除；完成（或备份删除）后 pin 经日志释放。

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
  的块由回收器删除。
- **备份钉住（pin）**：建立备份时把时点快照引用到的全部块钉住；回收器不删
  被钉住的块。暂停的备份因此只钉住"时点快照那么大"的一块固定集合——与之后
  覆盖/清理多少轮无关。导出完成（或备份删除）后钉住释放，占用回落。
- **下载保护**：开始下载时对所选版本的全部块加读者引用，下载结束才释放；
  覆盖或清理不影响已经开始的下载。

## 一致性时点

`POST /backups` 在请求处理内取一次一致性快照（当前 LSN），返回
`requestedAt / snapshotAt / returnedAt` 三个墙钟时间，恢复时点严格落在请求
发起与成功返回之间。名称指向、全部可读版本、上传回执、未完成上传的已确认
字节都来自同一 LSN 的状态。建立备份只序列化内存元数据，导出由独立进程逐块
惰性复制——上传与清理全程无需等待全库遍历或复制。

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
| `POST` | `/backups` | `{"exportDir":"..."}` 建立备份，返回 `{backupId, lsn, requestedAt, snapshotAt, returnedAt, ...}` |
| `POST` | `/backups/{id}/export` | 在独立进程启动/续做导出（每次换发新围栏 epoch）。网关或导出被强杀后再次调用即沿原时点续做；已确认写入备份的块不会从源库重读 |
| `POST` | `/backups/{id}/pause` | 向导出进程组发 SIGTERM，在块边界上停（进度已落盘） |
| `GET` | `/backups/{id}` | 状态、进度、围栏 epoch、导出进程 pid、会话数 |
| `GET` | `/backups/{id}/progress` | 导出进度与每次会话实际从源库读取的范围清单 |

导出目录（单独计量）：

```
<exportDir>/
  snapshot.json           时点元数据（名称、版本、上传回执、未完成上传的已确认分段）
  chunks/<aa>/<sha256>    数据块
  progress.json           断点续做与审计状态（每块落盘一次，带 leaseEpoch）
  export-lease.json       围栏租约：当前唯一合法写者的 epoch + token
  export.lock             flock(2) 内核锁（无 flock 时为令牌锁文件）
  exporter.log / export.lock.log   导出进程与 flock 包装层日志
  backup-complete.json    完成标记（原子写入；存在即"完整备份"，恢复的前提）
```

### 管理

| 方法 | 路径 | 说明 |
|---|---|---|
| `GET` | `/admin/stats` | LSN、对象/版本/块计数、目录占用、备份列表 |
| `POST` | `/admin/reclaim` | 立即执行一轮块回收 |
| `POST` | `/admin/checkpoint` | 立即写检查点并截断日志 |
| `POST` | `/admin/kill-exporter/{id}` | 故障注入钩子：SIGKILL 独立导出进程组（不影响网关） |
| `GET` | `/health` | 健康检查 |

## 恢复

```bash
node dist/restore.js --backup .demo/Ea --data ./newdir
```

仅接受含 `backup-complete.json` 的完整备份（标记内的快照 sha256 与逐块
sha256 都会校验）；逐块校验后写入新目录的检查点。新目录与原目录完全独立，
LSN 从恢复时点继续，且不带任何备份作业/钉住。恢复后：

- 原上传标识仍可用：已提交的上传重复提交返回原回执；未完成的上传从已确认
  分段续传；
- 名称指向与全部可读版本即恢复时点状态；时点之后的写入不在其中；切点时已
  清理的版本不会被恢复（其块即使作为钉住垃圾存在于备份中也不会复活）。

## 测试数据与故障夹具

- `src/datagen.ts`：确定性测试数据（`block(seed, size)`），演示据此在恢复后
  重新生成期望内容做逐字节核对。
- `GATEWAY_EXPORT_THROTTLE_MS`：导出每块人工延时（默认 0），供演示/测试在
  导出中途暂停或 SIGKILL。
- `GATEWAY_EXPORT_HOLD_BEFORE_COMPLETE_MS`：导出复制完成后、发布完成标记前
  的驻留窗口（默认 0），用于在"完成交接"时刻强杀网关并观察围栏。
- `GATEWAY_FLOCK_BIN`：`flock` 二进制路径（默认 `/usr/bin/flock`）；指向不
  存在的路径即启用令牌锁文件回退路径。
- `src/demo.ts`：完整故障注入与验收流程（`npm run demo`）。

## 设计要点（对应需求）

- **独立可终止**：导出是独立进程组，只经文件与网关耦合；强杀导出网关不死，
  强杀网关导出不立即死——由 epoch 围栏决定它还能写什么。
- **单写者**：每次导出尝试换发 epoch+token；导出进程每次落盘前校验租约，
  完成标记带发布者 epoch，网关只接受与当前租约同 epoch 的标记，失败标记隔离
  为 `rejected-backup-complete-*.json`；再叠加同机 flock，杜绝双写。
- **续传**：上传标识即幂等键；分段确认与提交先落日志再应答；重启后按原标识
  查询已确认进度继续。
- **只生效一次**：重复分段（同内容）与重复提交都返回首次结果；提交回执持久
  化，跨重启、跨恢复一致。
- **沿原切点续做、不重读**：导出进度逐块落盘在导出目录；源服务或导出被强杀
  后，续做只读缺失块，`GET /backups/{id}/progress` 可核对每次会话实际读取
  的范围；累计源库读取字节数恰好等于切点快照字节数。
- **钉住与释放**：切点所需源块在导出全程被 pin 保留；完成经日志把状态切到
  `completed`（唯一释放路径，天然只执行一次），随后回收器释放钉住并回收
  无引用块。
