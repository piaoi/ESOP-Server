# ESOP-Server —— ESOP 中转服务

> 部署在 **MES 服务器（Oracle）** 上的 Java 中转服务。当工单状态发生变更时，通过**数据库触发器**捕获变更并写入事件队列，本服务轮询队列、组装 TCP 报文，**及时推送到产线 ESOP 服务器**，实现 MES 与产线 ESOP 的实时对接。

## 一、项目简介

- **部署位置**：MES 服务器，只需运行一个 jar 即可。
- **触发方式**：在 Oracle 工单表 `BS_MO` 上创建触发器 `TRG_MO_STAT_CHANGE`，工单状态变化时自动向队列表 `MO_QUEUE` 写入记录。
- **推送目标**：产线 ESOP 服务器，通过 TCP 长连接实时发送工单变更信息。
- **开发方式**：本项目在开发过程中搭配 AI 辅助完成（代码生成、逻辑审计与文档整理）。

## 二、背景与目标

MES 系统中的工单（生产计划）在审核/下达等环节会发生状态变更，产线 ESOP（电子作业指导书）系统需要及时获知这些变更以更新产线展示。传统轮询整张工单表代价高、延迟大，本项目通过「**数据库触发器 + 事件队列表 + 轮询推送**」的组合，实现工单变更的准实时、低负载中转。

> 注：早期曾调研 Oracle **CQN（Continuous Query Notification / Database Change Notification，数据库变更通知）** 方案（见 `CQNTest.java`），最终落地采用「触发器 + 队列表轮询」的稳定方案。

## 三、架构 / 数据流

```text
Oracle 工单表 BS_MO
   │  AFTER UPDATE OF MO_STAT
   │  触发器 TRG_MO_STAT_CHANGE（OLD.MO_STAT=1 → NEW.MO_STAT=2 等条件）
   ▼
事件缓冲队列表 MO_QUEUE（PUSH_STATUS=0 待处理）
   │  Java 服务 DB 线程轮询（FOR UPDATE SKIP LOCKED，防并发重复抓取）
   │  短事务内批量标记为 PUSH_STATUS=2（处理中）
   ▼
内存队列 LinkedBlockingQueue（容量默认 10000，防止阻塞数据库）
   │  TCP 发送线程（单线程，保证顺序）
   ▼
组装 TCP 报文：Mes#MO_CODE#MTRL_CODE#PL_CODE
   │  TCP 长连接（默认目标端口 11982），失败自动重连 + 重试
   ▼
产线 ESOP 服务器
   │
   ▼
回写 MO_QUEUE：
   ├─ PUSH_STATUS=1 发送成功
   └─ PUSH_STATUS=3 失败终态（重试仍失败，写 failed_tasks.log，等待人工处理）
```

## 四、核心流程

1. **触发器写入**：`BS_MO.MO_STAT` 更新时，触发器把 `MO_ID / MO_CODE` 写入 `MO_QUEUE`（唯一索引防重复）。
2. **DB 线程抓取**：轮询 `PUSH_STATUS=0` 的任务，用 `FOR UPDATE OF Q.PUSH_STATUS SKIP LOCKED` 抢任务，短事务内批量标记为 `PUSH_STATUS=2`，放入内存队列。
3. **TCP 线程发送**：单线程从内存队列取任务，发送前做可达性探测与连接检查，发送成功后回写 `TCP_MSG` 和 `PUSH_STATUS=1`。
4. **失败重试**：发送失败最多重试 `send.max.retry` 次（默认 3 次，间隔 5 秒）；达到上限后标记 `PUSH_STATUS=3` 并写 `failed_tasks.log`。
5. **启动恢复**：启动时把上次异常退出残留的 `PUSH_STATUS=2` 任务重置为 `PUSH_STATUS=0`，防止任务卡死。
6. **停机释放**：通过 JVM ShutdownHook 在停止时释放数据库连接池。

### 状态码定义（MO_QUEUE.PUSH_STATUS）

| 状态码 | 含义 |
|---|---|
| `0` | 待处理：DB 线程可抓取 |
| `1` | 发送成功：已回写 `TCP_MSG` |
| `2` | 处理中：已被抓取，正在发送（防重复消费） |
| `3` | 失败终态：重试仍失败，需人工介入 |

### TCP 报文格式

服务通过 `V_MO_INFO` 视图联表查询，组装如下报文（UTF-8，末尾换行）：

```text
Mes#<MO_CODE 工单编码>#<MTRL_CODE 物料编码>#<PL_CODE 产线编码>
```

## 五、目录结构

| 文件 / 目录 | 说明 |
|---|---|
| `CQN_V12.java` | **主程序（最终版）**：DB 轮询、内存队列、TCP 发送、连接池、配置加载、日志 |
| `CQN_V1.java` | 早期版本（轮询 + TCP 发送的雏形） |
| `CQNTest.java` | Oracle CQN / DCN（数据库变更通知）方案验证示例 |
| `OracleConnectionTest.java` | Oracle 连接测试 |
| `esop.properties` | 运行配置（数据库、连接池、TCP、重试、队列），修改后重启即生效 |
| `esop.sh` | Linux 服务管理脚本（start/stop/restart/status/kill） |
| `esoptips.txt` | 运维速查手册（服务管理、连接检查、日志、故障排查） |
| `readme.txt` | 部署手册（数据库准备 SQL、软件准备、启动步骤） |
| `DB_CONNECTION_AUDIT_CQN_V8_2026-04-07.md` | 数据库连接审计记录 |
| `esop初版逻辑.pdf` | 初版逻辑设计文档 |
| `ojdbc8.jar` | Oracle JDBC 驱动 |
| `launch4j.log` / `ESOP.iml` | 打包/IDE 相关文件 |

## 六、环境要求

- **Java 8+**（运行 jar）
- **Oracle 数据库**（MES 库，需创建队列表、视图、触发器）
- **产线 ESOP 服务器**（TCP 服务，默认端口 `11982`）
- **Linux 服务器**（MES 服务器，推荐 `/opt/esop` 目录）

## 七、快速部署

### 1. 数据库准备

在 MES 的 Oracle 库中依次创建（完整 SQL 见 [readme.txt](readme.txt)）：

1. **创建用户并授权**：创建 ESOP 用户，授予 `CREATE SESSION`，以及对 `MO_QUEUE`、`BS_MO`、`BS_MTRL`、`BS_MO_PROG`、`BS_PL`、`V_MO_INFO` 的查询/更新权限。
2. **创建事件队列表 `MO_QUEUE`**（含 `ID`、`MO_ID`、`MO_CODE`、`PUSH_STATUS`、`PUSH_TIME`、`TCP_MSG` 字段），并建立唯一索引与状态索引。
3. **创建视图 `V_MO_INFO`**：联表查询 `MO_CODE`、`MTRL_CODE`、`PL_CODE`，供 Java 组装报文。
4. **创建触发器 `TRG_MO_STAT_CHANGE`**：在 `BS_MO.MO_STAT` 更新、`OLD.MO_STAT=1 AND NEW.MO_STAT=2`（可附加产线/时间条件）时向 `MO_QUEUE` 写入记录，用唯一索引防重复。
5. **（可选）创建定时任务**：定期清理已成功且超过保留期的队列记录。

### 2. 编译打包

```bash
# 编译（classpath 需包含 ojdbc8.jar）
javac -cp ojdbc8.jar CQN_V12.java

# 打包为 jar（主类 CQN_V12，配置文件可外置到 jar 同目录）
jar cfe ESOP.jar CQN_V12 *.class
```

### 3. 部署运行

```bash
# 上传 ESOP.jar、esop.properties、esop.sh 到 MES 服务器
sudo mkdir -p /opt/esop
sudo cp ESOP.jar esop.properties esop.sh /opt/esop/

# 赋权
sudo chmod 755 /opt/esop/esop.sh
sudo chmod -R 755 /opt/esop
sudo chown -R root:root /opt/esop

# 创建服务命令软链接（可选）
sudo ln -s /opt/esop/esop.sh /usr/local/bin/esopstart
sudo ln -s /opt/esop/esop.sh /usr/local/bin/esopstop
sudo ln -s /opt/esop/esop.sh /usr/local/bin/esoprestart
sudo ln -s /opt/esop/esop.sh /usr/local/bin/esopstatus
sudo ln -s /opt/esop/esop.sh /usr/local/bin/esopkill

# 启动服务
esopstart
```

手动启动等价命令：

```bash
nohup java -Xms256m -Xmx512m -Dfile.encoding=UTF-8 \
  -jar /opt/esop/ESOP.jar > /dev/null 2>&1 &
```

## 八、配置说明（esop.properties）

配置文件放在 jar 同目录（或工作目录 / classpath），修改后重启服务即可生效。主要配置项：

| 配置块 | 配置项 | 说明 |
|---|---|---|
| **数据库连接** | `db.url` / `db.user` / `db.password` / `db.schema` | Oracle 连接串、账号密码、表所属 schema |
| **连接池** | `db.pool.size` / `db.worker.count` / `db.fetch.size` | 最大连接数、DB 工作线程数、每批抓取行数 |
| **轮询节奏** | `db.idle.sleep.ms` / `db.error.sleep.ms` / `db.diag.interval.ms` | 空闲休眠、异常休眠、诊断日志间隔 |
| **TCP 连接** | `tcp.host` / `tcp.port` | 目标 ESOP 服务器地址与端口（默认 `11982`） |
| **TCP 发送** | `tcp.send.interval.ms` / `tcp.connect.timeout.ms` / `tcp.reconnect.sleep.ms` | 发送间隔、连接超时、断线重连等待 |
| **重试策略** | `send.max.retry` / `send.retry.sleep.ms` | 单条最大重试次数、重试间隔 |
| **内存队列** | `queue.capacity` | DB → TCP 内存缓冲队列容量 |

## 九、服务管理

| 命令 | 作用 |
|---|---|
| `esopstart` | 启动（后台运行，PID 写入 `/opt/esop/esop.pid`） |
| `esopstop` | 优雅停止（SIGTERM 等 5s → Java 释放连接池 → 必要时 SIGKILL） |
| `esoprestart` | 重启 |
| `esopstatus` | 查看运行状态 |
| `esopkill` | 强制杀死（不等待，连接可能残留，慎用） |

## 十、运维与故障排查

详见 [esoptips.txt](esoptips.txt)，常用命令速查：

```bash
# 进程
ps aux | grep ESOP
pgrep -f "ESOP.jar"

# 数据库连接（Oracle 1521）
ss -tn | grep 1521

# TCP 发送状态（11982）
ss -tn | grep 11982
nc -zv <ESOP服务器IP> 11982

# 日志（按日期目录，10MB 滚动）
tail -f /opt/esop/logs/$(date +%F)/log_1.log
grep "发送成功\|发送失败" /opt/esop/logs/$(date +%F)/log_*.log
cat /opt/esop/logs/$(date +%F)/failed_tasks.log
```

常见问题：

- **任务堆积（`PUSH_STATUS=0` 很多）**：检查 ESOP TCP 服务器可达性、内存队列容量、发送日志。
- **TCP 频繁失败**：检查目标端口、网络连通性，查看 `failed_tasks.log`。
- **数据库连接占满**：用 `esopstop` 优雅停止释放连接池；若仍有残留需在 Oracle 端 KILL SESSION。
- **日志磁盘写满**：清理旧日志，可配置 crontab 每周清理 30 天前的日志。

## 十一、相关文档

- [readme.txt](readme.txt) —— 数据库准备 SQL 与部署手册
- [esoptips.txt](esoptips.txt) —— 运维速查手册
- [DB_CONNECTION_AUDIT_CQN_V8_2026-04-07.md](DB_CONNECTION_AUDIT_CQN_V8_2026-04-07.md) —— 数据库连接审计记录
- [esop初版逻辑.pdf](esop初版逻辑.pdf) —— 初版逻辑设计文档
