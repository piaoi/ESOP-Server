# CQN_V8 数据库与服务卡死风险审计文档

审计日期：2026-04-07  
审计文件：[CQN_V8.java](/d:/Desktop/ESOP/CQN_V8.java)

## 1. 审计目标
- 梳理 `CQN_V8.java` 的完整程序主流程
- 审计数据库连接池、事务边界、状态回写路径
- 重点判断是否存在“数据库异常后导致服务卡死 / 假死 / 长时间不处理任务”的风险
- 结合现有运行日志，确认风险是否已经在真实运行中出现过

## 2. 结论先行
- 当前程序整体架构是：`DB抓取线程 -> 内存队列 -> TCP发送线程 -> 数据库状态回写`。
- 正常情况下，数据库主抓取事务是短事务，SQL 也设置了查询超时，通常不会直接把数据库“锁死”。
- 但当前版本存在明显的“连接池被打空后无法自愈”风险，且该问题已经在运行日志中真实出现。
- 一旦数据库网络抖动、建连失败或连接失效，服务可能进入“进程还活着，但持续报错、不再处理业务”的假死状态。
- 此外，发送成功后的数据库回写失败会让任务长期停在 `PUSH_STATUS=2`，业务表现同样会像“卡住”。

## 3. 程序整体逻辑

### 3.1 启动阶段
- 初始化日志系统：`LogUtil.init()` [CQN_V8.java:79](/d:/Desktop/ESOP/CQN_V8.java:79)
- 初始化数据库连接池：`initDbPool()` [CQN_V8.java:81](/d:/Desktop/ESOP/CQN_V8.java:81)
- 注册 JVM 关闭钩子，停机时关闭连接池：`registerShutdownHook()` [CQN_V8.java:82](/d:/Desktop/ESOP/CQN_V8.java:82)
- 启动 1 个 TCP 发送线程：`new Thread(new TcpSender()).start()` [CQN_V8.java:85](/d:/Desktop/ESOP/CQN_V8.java:85)
- 启动 1 个 DB 抓取线程：`threadPool.submit(new DbWorker())` [CQN_V8.java:88](/d:/Desktop/ESOP/CQN_V8.java:88)

### 3.2 状态码定义
- `0`：待处理，DB 线程可抓取 [CQN_V8.java:42](/d:/Desktop/ESOP/CQN_V8.java:42)
- `1`：发送成功，已回写 `TCP_MSG` [CQN_V8.java:43](/d:/Desktop/ESOP/CQN_V8.java:43)
- `2`：处理中，任务已被抓走，正在发送流程中 [CQN_V8.java:44](/d:/Desktop/ESOP/CQN_V8.java:44)
- `3`：失败终态，达到重试上限，等待人工处理 [CQN_V8.java:45](/d:/Desktop/ESOP/CQN_V8.java:45)

### 3.3 生产者-消费者模型
- DB 线程从数据库抓取任务并放入内存队列 [CQN_V8.java:164](/d:/Desktop/ESOP/CQN_V8.java:164) [CQN_V8.java:178](/d:/Desktop/ESOP/CQN_V8.java:178)
- TCP 线程从内存队列取任务并发送 [CQN_V8.java:286](/d:/Desktop/ESOP/CQN_V8.java:286)
- 队列容量为 `10000`，用于隔离数据库与网络发送速度 [CQN_V8.java:68](/d:/Desktop/ESOP/CQN_V8.java:68)

## 4. 数据库使用路径

### 路径A：抓取任务并标记处理中
- 入口：`fetchAndMarkTasks` [CQN_V8.java:190](/d:/Desktop/ESOP/CQN_V8.java:190)
- 借连接：`dbPool.borrow(DB_BORROW_TIMEOUT_MS)` [CQN_V8.java:196](/d:/Desktop/ESOP/CQN_V8.java:196)
- 开事务：`conn.setAutoCommit(false)` [CQN_V8.java:198](/d:/Desktop/ESOP/CQN_V8.java:198)
- 查询 SQL：`SELECT ... FOR UPDATE OF Q.PUSH_STATUS SKIP LOCKED` [CQN_V8.java:146](/d:/Desktop/ESOP/CQN_V8.java:146) [CQN_V8.java:200](/d:/Desktop/ESOP/CQN_V8.java:200)
- 将本批任务批量更新为 `PUSH_STATUS=2` [CQN_V8.java:216](/d:/Desktop/ESOP/CQN_V8.java:216)
- 提交事务：`conn.commit()` [CQN_V8.java:226](/d:/Desktop/ESOP/CQN_V8.java:226)
- 异常回滚：`rollbackQuietly(conn)` [CQN_V8.java:229](/d:/Desktop/ESOP/CQN_V8.java:229)
- finally 中恢复自动提交并归还连接 [CQN_V8.java:232](/d:/Desktop/ESOP/CQN_V8.java:232) [CQN_V8.java:234](/d:/Desktop/ESOP/CQN_V8.java:234)

结论：
- 这是标准短事务路径。
- 使用 `SKIP LOCKED`，即使未来增加多个抓取线程，也能减少互相等待。
- 在“正常数据库可用”的前提下，这条路径本身不容易拖死数据库。

### 路径B：待处理数量诊断查询
- 入口：`queryPendingCount` [CQN_V8.java:239](/d:/Desktop/ESOP/CQN_V8.java:239)
- 单独借连接执行 `SELECT COUNT(1)` [CQN_V8.java:242](/d:/Desktop/ESOP/CQN_V8.java:242) [CQN_V8.java:243](/d:/Desktop/ESOP/CQN_V8.java:243)

结论：
- 属于低风险只读查询。
- 当前诊断日志实际被注释掉了，因此这个方法调用频率不高。

### 路径C：发送成功后的回写
- 方法：`updateSuccessStatus` [CQN_V8.java:434](/d:/Desktop/ESOP/CQN_V8.java:434)
- SQL：`UPDATE MO_QUEUE SET TCP_MSG = ?, PUSH_STATUS = 1 WHERE ID = ?` [CQN_V8.java:438](/d:/Desktop/ESOP/CQN_V8.java:438)

结论：
- 功能上满足“发送成功后落库”。
- 但如果这里执行失败，只记录日志，不重试、不补偿，风险较高。

### 路径D：发送失败终态回写
- 方法：`updateFailedStatus` [CQN_V8.java:449](/d:/Desktop/ESOP/CQN_V8.java:449)
- SQL：`UPDATE MO_QUEUE SET TCP_MSG = ?, PUSH_STATUS = 3 WHERE ID = ?` [CQN_V8.java:453](/d:/Desktop/ESOP/CQN_V8.java:453)

结论：
- 逻辑上符合“重试上限后进入失败终态”的业务需求。
- 但和成功回写一样，如果数据库不可用，也只是打日志，没有进一步补偿。

### 路径E：通用状态更新
- 方法：`updateStatus` [CQN_V8.java:465](/d:/Desktop/ESOP/CQN_V8.java:465)
- TCP 外层异常分支可能调用 `updateStatus(task.id, STATUS_PENDING)` 回滚待处理 [CQN_V8.java:330](/d:/Desktop/ESOP/CQN_V8.java:330) [CQN_V8.java:332](/d:/Desktop/ESOP/CQN_V8.java:332)

结论：
- 这是兜底入口。
- 但它同样没有补偿机制，数据库一旦异常，状态不会可靠落库。

## 5. TCP 发送主流程
- TCP 线程启动后，先调用 `ensureConnected()` 确保建立连接 [CQN_V8.java:281](/d:/Desktop/ESOP/CQN_V8.java:281)
- 从内存队列中取任务：`queue.poll(...)` [CQN_V8.java:286](/d:/Desktop/ESOP/CQN_V8.java:286)
- 每个任务最多重试 5 次 [CQN_V8.java:292](/d:/Desktop/ESOP/CQN_V8.java:292)
- 发送前先做一次探测连接：`ensureServerReachable()` [CQN_V8.java:296](/d:/Desktop/ESOP/CQN_V8.java:296)
- 真正发送：`out.write((task.msg + "\\n").getBytes(...))` [CQN_V8.java:300](/d:/Desktop/ESOP/CQN_V8.java:300)
- 发送成功后回写数据库为 `STATUS=1` [CQN_V8.java:305](/d:/Desktop/ESOP/CQN_V8.java:305)
- 5 次失败后写失败日志并回写 `STATUS=3` [CQN_V8.java:316](/d:/Desktop/ESOP/CQN_V8.java:316) [CQN_V8.java:318](/d:/Desktop/ESOP/CQN_V8.java:318)
- 外层异常根据异常类型判断是否回滚到 `STATUS=0` 或改成 `STATUS=3` [CQN_V8.java:327](/d:/Desktop/ESOP/CQN_V8.java:327)

## 6. 关键参数
- `DB_POOL_SIZE = 5` [CQN_V8.java:39](/d:/Desktop/ESOP/CQN_V8.java:39)
- `DB_WORKER_COUNT = 1` [CQN_V8.java:40](/d:/Desktop/ESOP/CQN_V8.java:40)
- `DB_FETCH_SIZE = 50` [CQN_V8.java:41](/d:/Desktop/ESOP/CQN_V8.java:41)
- `DB_BORROW_TIMEOUT_MS = 3000` [CQN_V8.java:49](/d:/Desktop/ESOP/CQN_V8.java:49)
- `DB_QUERY_TIMEOUT_SEC = 5` [CQN_V8.java:51](/d:/Desktop/ESOP/CQN_V8.java:51)
- `MAX_SEND_RETRY = 5` [CQN_V8.java:52](/d:/Desktop/ESOP/CQN_V8.java:52)

## 7. 风险清单（按优先级）

## R1（高）：连接池可能被打空，服务进入长期假死

### 代码位置
- 借连接：`borrow` [CQN_V8.java:491](/d:/Desktop/ESOP/CQN_V8.java:491)
- 检查连接有效性：`isConnectionAvailable` [CQN_V8.java:541](/d:/Desktop/ESOP/CQN_V8.java:541)
- 创建新连接：`createConnection()` [CQN_V8.java:537](/d:/Desktop/ESOP/CQN_V8.java:537)
- 归还连接：`release` [CQN_V8.java:503](/d:/Desktop/ESOP/CQN_V8.java:503)

### 问题机制
- `borrow` 先从池里 `poll` 出一个连接 [CQN_V8.java:492](/d:/Desktop/ESOP/CQN_V8.java:492)
- 如果发现该连接失效，就先关闭，再尝试新建连接 [CQN_V8.java:496](/d:/Desktop/ESOP/CQN_V8.java:496) [CQN_V8.java:498](/d:/Desktop/ESOP/CQN_V8.java:498)
- 一旦新建失败，这个连接槽位就没有回到池里
- 多次失败后，连接池容量会从 5 逐步降到 0
- 当池为空时，后续所有数据库操作都会反复报“连接池无可用连接（等待超时）”

### 真实运行证据
- 先出现数据库网络建连异常：`ORA-17820` [log_1.log:86](/d:/Desktop/ESOP/logs/2026-04-01/log_1.log:86) [log_1.log:90](/d:/Desktop/ESOP/logs/2026-04-01/log_1.log:90)
- 随后马上开始持续报：`连接池无可用连接（等待超时）` [log_1.log:92](/d:/Desktop/ESOP/logs/2026-04-01/log_1.log:92)
- 并持续刷到进程停止前：[log_1.log:398](/d:/Desktop/ESOP/logs/2026-04-01/log_1.log:398)

### 后果
- 服务进程仍然存活
- 但 DB 抓取、状态回写都会失败
- 新任务无法推进，业务表现就是“卡死”或“假死”
- 这个问题不是理论风险，已经在现网/测试运行中出现过

## R2（高）：发送成功后数据库回写失败会让任务永久停在 `STATUS=2`

### 代码位置
- 发送成功后调用：`updateSuccessStatus` [CQN_V8.java:305](/d:/Desktop/ESOP/CQN_V8.java:305)
- 回写失败只记日志：`catch (Exception e)` [CQN_V8.java:444](/d:/Desktop/ESOP/CQN_V8.java:444)

### 问题机制
- DB 抓取阶段已经把任务改成了 `STATUS=2` [CQN_V8.java:149](/d:/Desktop/ESOP/CQN_V8.java:149)
- TCP 实际已发送成功
- 但如果此时数据库不可用，`updateSuccessStatus` 失败后不会重试，也不会写补偿清单
- 任务最终就停在 `STATUS=2`

### 后果
- 下次 DB 抓取不会再抓到它
- 任务既不是成功，也不是失败终态
- 它会长期滞留，造成业务数据与真实发送结果不一致

## R3（中）：失败终态和兜底状态更新也不可靠

### 代码位置
- `updateFailedStatus` [CQN_V8.java:449](/d:/Desktop/ESOP/CQN_V8.java:449)
- `updateStatus` [CQN_V8.java:465](/d:/Desktop/ESOP/CQN_V8.java:465)

### 问题机制
- 这两个方法与成功回写一样，失败后只打日志，不做补偿
- 如果 TCP 已判断任务失败，但数据库写不进去，数据库中仍可能保留旧状态

### 后果
- 可能出现“日志里说失败了，但表里还是处理中或旧状态”
- 运维排查时容易误判

## R4（中）：数据库建连未设置明确超时，线程可能在建连时长时间卡住

### 代码位置
- `DriverManager.getConnection(DB_URL, DB_USER, DB_PASSWORD)` [CQN_V8.java:537](/d:/Desktop/ESOP/CQN_V8.java:537)

### 说明
- 当前代码给 SQL 执行设置了 `setQueryTimeout(5)` [CQN_V8.java:202](/d:/Desktop/ESOP/CQN_V8.java:202) [CQN_V8.java:217](/d:/Desktop/ESOP/CQN_V8.java:217)
- 但 `getConnection()` 本身未看到显式连接超时、登录超时、socket 超时配置
- 数据库网络异常时，线程可能卡在建连过程，而不是卡在 SQL 执行过程

### 后果
- DB 线程或 TCP 回写线程可能长时间阻塞
- 配合 R1，会更容易进入“池被打空 + 线程又卡住”的复杂故障状态

## R5（中）：数据库已提交 `STATUS=2`，但任务尚未入内存队列，进程异常退出会造成任务遗失

### 代码位置
- 数据库提交：`conn.commit()` [CQN_V8.java:226](/d:/Desktop/ESOP/CQN_V8.java:226)
- 提交后再 `queue.put(task)` [CQN_V8.java:177](/d:/Desktop/ESOP/CQN_V8.java:177)

### 问题机制
- 当前设计是先把数据库改成处理中，再把任务写入内存队列
- 如果在这两个动作之间 JVM 崩溃、进程被杀、机器断电
- 这些任务已经不再是 `STATUS=0`，但又没有进入发送流程

### 后果
- 任务永久停留在 `STATUS=2`
- 这类问题会表现为“偶发卡单”

## 8. 是否会导致服务器卡死

### 8.1 会不会直接把数据库服务器打死
- 从当前代码看，概率不高。
- 原因：
- DB 抓取线程只有 1 个 [CQN_V8.java:40](/d:/Desktop/ESOP/CQN_V8.java:40)
- 主抓取事务短，提交快 [CQN_V8.java:198](/d:/Desktop/ESOP/CQN_V8.java:198) [CQN_V8.java:226](/d:/Desktop/ESOP/CQN_V8.java:226)
- 查询语句有 `SKIP LOCKED`，减少锁等待 [CQN_V8.java:146](/d:/Desktop/ESOP/CQN_V8.java:146)
- SQL 设置了查询超时 [CQN_V8.java:202](/d:/Desktop/ESOP/CQN_V8.java:202)

### 8.2 会不会导致应用服务器“看起来卡死”
- 会，而且这是当前版本最值得担心的问题。
- 典型表现：
- 进程没退出
- 日志持续刷数据库错误
- 新任务不再处理
- 队列无法推进
- 业务侧认为“服务卡住”

### 8.3 触发路径
- 数据库网络闪断 / Oracle 短暂不可达
- 连接池中的连接逐步失效
- `borrow()` 修复失效连接时创建新连接失败
- 连接池槽位丢失，最终被打空
- 后续持续出现 `连接池无可用连接（等待超时）`
- 服务只能靠重启恢复

## 9. 运行日志佐证

### 2026-04-01 的关键现象
- 16:21:32 到 16:21:40 连续出现 Oracle 网络建连异常 `ORA-17820` [log_1.log:86](/d:/Desktop/ESOP/logs/2026-04-01/log_1.log:86) [log_1.log:90](/d:/Desktop/ESOP/logs/2026-04-01/log_1.log:90)
- 从 16:21:45 开始持续出现“连接池无可用连接（等待超时）” [log_1.log:92](/d:/Desktop/ESOP/logs/2026-04-01/log_1.log:92)
- 该状态一直持续到 16:47:23 停机 [log_1.log:398](/d:/Desktop/ESOP/logs/2026-04-01/log_1.log:398)

结论：
- 这说明连接池耗尽后的确没有自动恢复。
- 当前风险已经被真实日志验证，不是纸面推演。

## 10. 当前版本优点
- 有明确的连接池封装 [CQN_V8.java:480](/d:/Desktop/ESOP/CQN_V8.java:480)
- 抓取事务边界清晰 [CQN_V8.java:190](/d:/Desktop/ESOP/CQN_V8.java:190)
- 使用 `finally` 归还连接 [CQN_V8.java:231](/d:/Desktop/ESOP/CQN_V8.java:231)
- 关键 SQL 已设置查询超时 [CQN_V8.java:202](/d:/Desktop/ESOP/CQN_V8.java:202) [CQN_V8.java:217](/d:/Desktop/ESOP/CQN_V8.java:217)
- 已补充停机时优雅关闭连接池 [CQN_V8.java:103](/d:/Desktop/ESOP/CQN_V8.java:103)

## 11. 建议优先级
1. P0：修复连接池“失效连接替换失败后槽位丢失”的问题，保证连接池不会被打空
2. P0：为状态回写增加重试与补偿机制，避免任务长期卡在 `STATUS=2`
3. P1：为 JDBC 建连增加明确超时配置，避免线程长时间阻塞
4. P1：增加启动补偿逻辑，扫描长期停留在 `STATUS=2` 的任务
5. P2：增加连接池健康诊断日志，便于定位“池容量逐步下降”问题

## 12. 最终判断
- `CQN_V8` 当前最严重的不是“炸数据库”，而是“数据库异常后服务自恢复能力不足”。
- 数据库短时抖动完全可能把应用拖进长期假死。
- 从现有日志看，这个问题已经发生过一次完整闭环：`Oracle建连异常 -> 连接池被打空 -> 长时间无可用连接 -> 人工停机`。
- 因此，如果你的关注点是“会不会因为数据库问题导致服务器卡死”，答案是：
- 会，且更像是应用服务层面的卡死/假死，而不是 Oracle 被压垮。

