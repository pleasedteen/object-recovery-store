# lab-ingest-gateway

实验室采集网关的本机对象库服务：分段上传、断点续传、幂等提交、版本化读取、
在线时点备份（可暂停/续做）、仅凭备份独立开库恢复。TypeScript + Node.js 实现，
仅使用本地文件持久化（追加日志 + 检查点 + 不可变内容寻址块），无任何运行时依赖。

## 快速开始

```bash
npm install          # 仅需 devDependencies（typescript）
npm run build        # 编译到 dist/
npm run demo         # 一条命令：编译 + 启动服务 + 注入故障 + 恢复检查（< 80s）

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
字节都来自同一 LSN 的状态。建立备份只序列化内存元数据，导出逐块惰性复制并
让出事件循环——上传与清理全程无需等待全库遍历或复制。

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
| `POST` | `/backups/{id}/export` | 启动/续做导出（异步）。源服务或导出被强杀后再次调用即沿原时点续做；已确认写入备份的块不会从源库重读 |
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
| `GET` | `/admin/stats` | LSN、对象/版本/块计数、目录占用、备份列表 |
| `POST` | `/admin/reclaim` | 立即执行一轮块回收 |
| `POST` | `/admin/checkpoint` | 立即写检查点并截断日志 |
| `GET` | `/health` | 健康检查 |

### 连续归档

在完整备份之后可开启连续归档，把备份时点之后的增量持续归档，用于源库丢失
后恢复到窗口内的任意分段确认点或提交回执。

| 方法 | 路径 | 说明 |
|---|---|---|
| `POST` | `/archives` | `{"backupId":"...","exportDir":"..."}` 在完整备份之后开启；返回 `baseLsn` 与 `exportDir` |
| `GET` | `/archives` | 全部归档会话 |
| `GET` | `/archives/{id}` | 状态、已归档到的 LSN、分段范围、占用 |
| `POST` | `/archives/{id}/pause` | 暂停归档（源日志尾部与所需块被保留，不被清理） |
| `POST` | `/archives/{id}/resume` | 续做归档 |
| `POST` | `/archives/{id}/flush` | 立即把当前保留的日志尾归档为一段（同步） |
| `POST` | `/archives/{id}/checkpoint` | 强制整理源日志（演练日志整理后强杀：尾部因保留策略仍可补齐） |

归档目录（单独计量，不含完整备份）：

```
<archiveDir>/
  archive.json              头部：所属备份、baseLsn
  base-state.json           开启归档时的一致性元数据切点
  segments/<from>-<to>.json 连续的日志记录段（每次归档一段）
  chunks/<aa>/<sha256>      仅增量块（完整备份中已有的块不重复复制）
```

- 归档只承载"增量"：仅复制备份或历史段中尚不存在的块，占用与写入增量成正比，
  与库大小无关（8 MiB 不变数据不重复归档）。
- **暂停也保留历史**：归档暂停期间，源库检查点/日志整理不会丢弃归档位点之后的
  日志，未归档尾部引用的块也被回收器钉住。因此"日志整理 + 强杀"后重启，归档在
  启动时从保留的日志尾部自动补齐。
- 恢复时可指定 `--lsn`（任一分段确认或任意 LSN）或 `--receipt <uploadId>`（某次
  提交的原始上传标识）：落点严格为该笔刚确认时的状态，名称指向、全部可读版本、
  提交回执与未完成上传的已确认字节都一致；原上传标识继续可用。

## 恢复

```bash
# 仅完整备份
node dist/restore.js --backup .demo/QFULL --data ./newdir

# 完整备份 + 连续归档，恢复到某次提交回执（原始上传标识）
node dist/restore.js --backup .demo/QFULL --archive .demo/QARC --receipt up-rolling-8 --data ./newdir

# 恢复到某个分段确认 LSN
node dist/restore.js --backup .demo/QFULL --archive .demo/QARC --lsn 16 --data ./newdir
```

仅接受含 `backup-complete.json` 的完整备份；逐块校验 sha256 后写入新目录的
检查点。给定 `--archive` 时先取归档 base 切点，再重放至所选 LSN。新目录与原目录完全独立，LSN 从恢复时点继续。恢复后：

- 原上传标识仍可用：已提交的上传重复提交返回原回执；未完成的上传从已确认
  分段续传；
- 名称指向与全部可读版本即恢复时点状态；时点之后的写入不在其中。

## 测试数据与故障夹具

- `src/datagen.ts`：确定性测试数据（`block(seed, size)`），演示据此在恢复后
  重新生成期望内容做逐字节核对。
- `GATEWAY_EXPORT_THROTTLE_MS`：导出每块人工延时（默认 0），供演示/测试在
  导出中途暂停或 SIGKILL。
- `src/demo.ts`：完整故障注入与验收流程（`npm run demo`）。

## 设计要点（对应需求）

- **续传**：上传标识即幂等键；分段确认与提交先落日志再应答；重启后按原标识
  查询已确认进度继续。
- **只生效一次**：重复分段（同内容）与重复提交都返回首次结果；提交回执持久
  化，跨重启、跨恢复一致。
- **有界占用**：暂停备份钉住的只是时点快照引用的固定块集；覆盖轮数增加不
  扩大该集合（演示中 6 轮与 14 轮的源目录超额占用相同，且导出完成后回落
  到基线）。导出目录单独计量。
- **续做不重读**：导出进度逐块落盘在导出目录；源服务或导出被强杀后，续做
  只读缺失块，`GET /backups/{id}/progress` 可核对每次会话实际读取的范围。
- **连续归档**：完整备份之后的增量持续写入归档；归档只承载增量块，占用与写入
  增量成正比（演示中 16 轮 ×16 KiB 覆盖 + 8 MiB 不变数据，归档除完整备份外
  < 1 MiB）。暂停期间保留未归档日志尾与所需块，"日志整理 + 强杀"后重启自动
  补齐；可恢复到任一分段确认 LSN 或提交回执，并用原上传标识继续采集。
