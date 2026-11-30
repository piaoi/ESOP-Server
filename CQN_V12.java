import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.*;

public class CQN_V12 {

    /*
     * =============================
     * 状态码定义（MO_QUEUE.PUSH_STATUS）
     * =============================
     * 0 = 待处理：DB线程可抓取
     * 1 = 已成功：TCP发送成功，已回写TCP_MSG
     * 2 = 处理中：已被抓取，正在发送流程中（防重复消费）
     * 3 = 失败终态：发送重试5次仍失败，写失败日志，等待人工处理
     *
     * =============================
     * V12 新增（相对 V11）
     * =============================
     * 1) 所有配置项移至同目录 esop.properties 文件，修改后重启即生效，无需重新打包
     * 2) SQL 中的 schema（原硬编码 TEST.）改为从配置文件读取，支持多环境切换
     * 3) 配置查找优先级（Windows / Linux 通用）：
     *    ① -Desop.config= 系统属性 → ② jar 同目录 → ③ 当前工作目录 → ④ classpath
     *    找不到配置文件时使用内置默认值，不会启动失败
     * 4) 新增启动恢复机制：将上次异常退出残留的 PUSH_STATUS=2 任务重置为 0，防止任务卡死
     *
     * =============================
     * 核心流程说明
     * =============================
     * 1) DB线程循环抓取 PUSH_STATUS=0，短事务内批量改为 PUSH_STATUS=2，并放入内存队列
     * 2) TCP线程从内存队列取任务，发送前做可达性探测与连接检查
     * 3) 发送成功：回写 TCP_MSG + PUSH_STATUS=1
     * 4) 发送失败：最多重试 Config.MAX_SEND_RETRY 次；达到上限后回写 TCP_MSG + PUSH_STATUS=3，并写 failed_tasks.log
     * 5) TCP连接持续自动重连，但 PUSH_STATUS=3 的任务不会再次进入发送流程
     */

    // =============================
    // 配置（从 esop.properties 加载，修改后重启即生效，无需重新打包）
    // =============================
    // 状态码
    private static final int STATUS_PENDING = 0;   // 待处理
    private static final int STATUS_SUCCESS = 1;   // 发送成功
    private static final int STATUS_PROCESSING = 2; // 处理中
    private static final int STATUS_FAILED = 3;    // 失败终态

    // =============================
    // 内存队列（防止阻塞数据库）
    // =============================
    private static BlockingQueue<Task> queue; // 容量由配置文件决定，在 main() 中初始化
    private static DbConnectionPool dbPool; // DB连接池实例

    // ==============================
    // DB线程池
    // ==============================
    private static ExecutorService threadPool; // 线程数由配置文件决定，在 main() 中初始化

    public static void main(String[] args) {

        // 启动其他功能
        LogUtil.init();
        Config.load();  // 从 esop.properties 加载所有配置
        queue = new LinkedBlockingQueue<>(Config.QUEUE_CAPACITY);
        threadPool = Executors.newFixedThreadPool(Config.DB_WORKER_COUNT);
        LogUtil.info("服务启动：【科创致远ESOP项目发送端】-v12");
        initDbPool();
        recoverStuckTasks(); // 启动恢复：将上次异常退出残留的 status=2 任务重置为 status=0
        registerShutdownHook();

        // TCP发送线程（单线程，保证顺序）
        new Thread(new TcpSender()).start();

        // 启动 DB 工作线程
        for (int i = 0; i < Config.DB_WORKER_COUNT; i++) {
            threadPool.submit(new DbWorker());
        }
    }

    private static void initDbPool() {
        try {
            dbPool = new DbConnectionPool(Config.DB_POOL_SIZE);
            LogUtil.info("数据库连接池初始化完成，连接数=" + Config.DB_POOL_SIZE);
        } catch (Exception e) {
            LogUtil.error("数据库连接池初始化失败: " + e.getMessage());
            throw new RuntimeException(e);
        }
    }

    // =============================
    // 启动恢复：将上次异常退出残留的 PUSH_STATUS=2 任务重置为 0
    // =============================
    private static void recoverStuckTasks() {
        try (PooledConnection pooledConnection = dbPool.borrow(Config.DB_BORROW_TIMEOUT_MS);
             PreparedStatement ps = pooledConnection.getConnection().prepareStatement(
                     "UPDATE " + Config.SCHEMA + ".MO_QUEUE SET PUSH_STATUS = " + STATUS_PENDING
                             + " WHERE PUSH_STATUS = " + STATUS_PROCESSING
             )) {
            ps.setQueryTimeout(Config.DB_QUERY_TIMEOUT_SEC);
            int count = ps.executeUpdate();
            if (count > 0) {
                LogUtil.info("启动恢复：已将 " + count + " 条残留 PUSH_STATUS=" + STATUS_PROCESSING
                        + " 的任务重置为 PUSH_STATUS=" + STATUS_PENDING);
            }
        } catch (Exception e) {
            LogUtil.error("启动恢复失败: " + e.getMessage());
        }
    }

    private static void registerShutdownHook() {
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                LogUtil.info("收到停机信号，开始释放数据库连接...");
            } catch (Exception ignored) {}
            try {
                if (dbPool != null) {
                    dbPool.shutdown();
                }
            } catch (Exception e) {
                try {
                    LogUtil.error("关闭数据库连接池失败: " + e.getMessage());
                } catch (Exception ignored) {}
            } finally {
                LogUtil.shutdown();
            }
        }, "db-pool-shutdown-hook"));
    }


    // =============================
    // 任务对象（携带ID + TCP消息）
    // =============================
    static class Task {
        long id; // MO_QUEUE主键ID
        String msg; // 实际发送的TCP报文内容

        Task(long id, String msg) {
            this.id = id;
            this.msg = msg;
        }
    }

    // =============================
    // DB线程：负责"抢任务 + 标记处理中"
    // =============================
    static class DbWorker implements Runnable {

        private String fetchSqlPrefix() {
            return "SELECT Q.ID, V.MO_CODE, V.MTRL_CODE, V.PL_CODE " +
                    "FROM " + Config.SCHEMA + ".MO_QUEUE Q " +
                    "INNER JOIN " + Config.SCHEMA + ".V_MO_INFO V ON V.MO_ID = Q.MO_ID " +
                    "WHERE NVL(Q.PUSH_STATUS, 0) = " + STATUS_PENDING + " AND ROWNUM <= ";
        }

        private String markProcessingSql() {
            return "UPDATE " + Config.SCHEMA + ".MO_QUEUE SET PUSH_STATUS = " + STATUS_PROCESSING + " WHERE ID = ?";
        }

        @Override
        public void run() {
            LogUtil.info("DB线程已启动");
            long lastDiagTime = 0L;
            while (true) {
                try {
                    int remainingCapacity = queue.remainingCapacity();
                    if (remainingCapacity <= 0) {
                        sleep(Config.DB_QUEUE_FULL_SLEEP_MS);
                        continue;
                    }

                    int fetchLimit = Math.min(Config.DB_FETCH_SIZE, remainingCapacity);
                    List<Task> tasks = fetchAndMarkTasks(fetchLimit);
                    if (tasks.isEmpty()) {
                        long now = System.currentTimeMillis();
                        if (now - lastDiagTime >= Config.DB_DIAG_INTERVAL_MS) {
                            queryPendingCount(); // 诊断探活，确保 DB 连接正常
                            lastDiagTime = now;
                        }
                        sleep(Config.DB_IDLE_SLEEP_MS);
                        continue;
                    }

                    for (Task task : tasks) {
                        queue.put(task);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                } catch (Exception e) {
                    LogUtil.error("DB异常: " + e.getClass().getName() + " - " + e.getMessage());
                    sleep(Config.DB_ERROR_SLEEP_MS);
                }
            }
        }

        private List<Task> fetchAndMarkTasks(int fetchLimit) throws Exception {
            List<Task> tasks = new ArrayList<>(fetchLimit);
            PooledConnection pooledConnection = null;
            Connection conn = null;

            try {
                pooledConnection = dbPool.borrow(Config.DB_BORROW_TIMEOUT_MS);
                conn = pooledConnection.getConnection();
                conn.setAutoCommit(false);

                String fetchSql = fetchSqlPrefix() + fetchLimit + " FOR UPDATE OF Q.PUSH_STATUS SKIP LOCKED";
                try (PreparedStatement ps = conn.prepareStatement(fetchSql)) {
                    ps.setQueryTimeout(Config.DB_QUERY_TIMEOUT_SEC);
                    try (ResultSet rs = ps.executeQuery()) {
                        while (rs.next()) {
                            long id = rs.getLong("ID");
                            String moCode = rs.getString("MO_CODE");
                            String code = rs.getString("MTRL_CODE");
                            String stat = rs.getString("PL_CODE");
                            String msg = "Mes#" + moCode + "#" + code + "#" + stat;
                            tasks.add(new Task(id, msg));
                        }
                    }
                }

                if (!tasks.isEmpty()) {
                    try (PreparedStatement update = conn.prepareStatement(markProcessingSql())) {
                        update.setQueryTimeout(Config.DB_QUERY_TIMEOUT_SEC);
                        for (Task task : tasks) {
                            update.setLong(1, task.id);
                            update.addBatch();
                        }
                        update.executeBatch();
                    }
                }

                conn.commit();
                return tasks;
            } catch (Exception e) {
                rollbackQuietly(conn);
                throw e;
            } finally {
                resetAutoCommitQuietly(conn);
                if (pooledConnection != null) {
                    pooledConnection.close();
                }
            }
        }

        private int queryPendingCount() {
            PooledConnection pooledConnection = null;
            try {
                pooledConnection = dbPool.borrow(Config.DB_BORROW_TIMEOUT_MS);
                try (PreparedStatement ps = pooledConnection.getConnection().prepareStatement(
                        "SELECT COUNT(1) FROM " + Config.SCHEMA + ".MO_QUEUE WHERE NVL(PUSH_STATUS, 0) = " + STATUS_PENDING
                )) {
                    ps.setQueryTimeout(Config.DB_QUERY_TIMEOUT_SEC);
                    try (ResultSet rs = ps.executeQuery()) {
                        if (rs.next()) {
                            return rs.getInt(1);
                        }
                    }
                }
            } catch (Exception e) {
                LogUtil.error("查询待处理数量失败: " + e.getMessage());
            } finally {
                if (pooledConnection != null) {
                    pooledConnection.close();
                }
            }
            return -1;
        }
    }

    // =============================
    // TCP线程：负责发送
    // =============================
    static class TcpSender implements Runnable {

        private Socket socket; // TCP连接
        private OutputStream out; // TCP输出流
        private boolean tcpConnected = false; // 当前连接状态标记

        @Override
        public void run() {
            while (true) {
                Task task = null;

                try {
                    // 启动后先尝试建立连接，避免"无任务时看起来没有连TCP"
                    ensureConnected();

                    // =============================
                    // 1. 取任务
                    // =============================
                    task = queue.poll(Config.TCP_QUEUE_POLL_MS, TimeUnit.MILLISECONDS);
                    if (task == null) {
                        continue;
                    }

                    // 重试机制（避免瞬时网络问题导致任务直接失败）
                    int retryCount = 0;
                    boolean success = false;
                    while (retryCount < Config.MAX_SEND_RETRY) {
                        try {
                            ensureServerReachable();
                            ensureConnected();

                            // 每条消息发送前等待，防止TCP服务器过载
                            sleep(Config.TCP_SEND_INTERVAL_MS);

                            // 发送TCP
                            out.write((task.msg + "\n").getBytes(StandardCharsets.UTF_8));
                            out.flush();

                            LogUtil.info("发送成功: ID=" + task.id + "，信息=" + task.msg);
                            updateSuccessStatus(task.id, task.msg);
                            success = true;
                            break;
                        } catch (Exception e) {
                            LogUtil.error("发送失败: ID=" + task.id + "，task.msg=" + task.msg + "，重试次数：" + (retryCount + 1) + "，错误：" + e.getMessage());
                            LogUtil.error("检测到TCP发送异常，准备自动重连...");
                            close();
                            retryCount++;
                            if (retryCount < Config.MAX_SEND_RETRY) {
                                sleep(Config.SEND_RETRY_SLEEP_MS);
                            } else {
                                LogUtil.error(Config.MAX_SEND_RETRY + "次重试失败: ID=" + task.id + "，任务信息：" + task.msg);
                                logFailedTask(task);
                                updateFailedStatus(task.id, task.msg);
                            }
                        }
                    }

                    if (!success) {
                        close();
                    }

                } catch (Exception e) {
                    LogUtil.error("TCP异常: " + e.getMessage());
                    if (task != null) {
                        if (isRetryableTcpException(e)) {
                            LogUtil.error("TCP异常判定为可重试，任务回滚待处理: ID=" + task.id);
                            updateStatus(task.id, STATUS_PENDING);
                        } else {
                            LogUtil.error("TCP异常不可判定/不可重试，任务标记失败终态: ID=" + task.id);
                            logFailedTask(task);
                            updateFailedStatus(task.id, task.msg);
                        }
                    }
                    close();
                    sleep(Config.TCP_RECONNECT_SLEEP_MS);
                }
            }
        }

        private void ensureConnected() throws Exception {
            if (!isConnectionReady()) {
                LogUtil.info("建立TCP连接中...");
                close();
                socket = new Socket();
                socket.connect(new InetSocketAddress(Config.TCP_HOST, Config.TCP_PORT), Config.TCP_CONNECT_TIMEOUT_MS);
                socket.setKeepAlive(true);
                out = socket.getOutputStream();
                if (!tcpConnected) {
                    LogUtil.info("TCP连接成功");
                }
                tcpConnected = true;
            }
        }

        private void ensureServerReachable() throws Exception {
            try (Socket probeSocket = new Socket()) {
                probeSocket.connect(new InetSocketAddress(Config.TCP_HOST, Config.TCP_PORT), Config.TCP_PROBE_TIMEOUT_MS);
            } catch (Exception e) {
                throw new IOException("TCP服务器不可达", e);
            }
        }

        private boolean isConnectionReady() {
            return socket != null
                    && socket.isConnected()
                    && !socket.isClosed()
                    && !socket.isOutputShutdown()
                    && out != null;
        }

        private boolean isRetryableTcpException(Exception e) {
            Throwable root = e;
            while (root.getCause() != null) {
                root = root.getCause();
            }
            return root instanceof SocketTimeoutException
                    || root instanceof ConnectException
                    || root instanceof NoRouteToHostException
                    || root instanceof SocketException
                    || root instanceof EOFException;
        }

        private void close() {
            try { if (out != null) out.close(); } catch (Exception ignored) {}
            try { if (socket != null) socket.close(); } catch (Exception ignored) {}
            out = null;
            socket = null;
            tcpConnected = false;
        }
    }


    // ==============================
// 记录失败任务
// ==============================
    static void logFailedTask(Task task) {
        // 记录失败日志
        try {
            String os = System.getProperty("os.name").toLowerCase();
            String logDir;
            if (os.contains("win")) {
                logDir = "logs";
            } else if (os.contains("nix") || os.contains("nux") || os.contains("mac")) {
                logDir = "/opt/esop/logs";
            } else {
                logDir = "logs";
            }
            String today = new SimpleDateFormat("yyyy-MM-dd").format(new Date());
            File failedLogDir = new File(logDir + File.separator + today);
            if (!failedLogDir.exists()) {
                failedLogDir.mkdirs();
            }
            File failedLogFile = new File(failedLogDir, "failed_tasks.log");
            try (BufferedWriter writer = new BufferedWriter(new FileWriter(failedLogFile, true))) {
                String log = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date()) + " [FAILED] " +
                        "ID=" + task.id + ", Message=" + task.msg;
                writer.write(log);
                writer.newLine();
                writer.flush();
            }
        } catch (IOException e) {
            LogUtil.error("写入失败日志失败: " + e.getMessage());
        }
    }

    // =============================
    // 更新状态（统一入口）
    // =============================
    static void updateSuccessStatus(long id, String msg) {
        try (PooledConnection pooledConnection = dbPool.borrow(Config.DB_BORROW_TIMEOUT_MS);
             PreparedStatement ps = pooledConnection.getConnection().prepareStatement(
                     "UPDATE " + Config.SCHEMA + ".MO_QUEUE SET TCP_MSG = ?, PUSH_STATUS = " + STATUS_SUCCESS + " WHERE ID = ?"
             )) {
            ps.setQueryTimeout(Config.DB_QUERY_TIMEOUT_SEC);
            ps.setString(1, msg);
            ps.setLong(2, id);
            ps.executeUpdate();
        } catch (Exception e) {
            LogUtil.error("写入TCP_MSG失败: ID=" + id + "，错误：" + e.getMessage());
        }
    }

    static void updateFailedStatus(long id, String msg) {
        try (PooledConnection pooledConnection = dbPool.borrow(Config.DB_BORROW_TIMEOUT_MS);
             PreparedStatement ps = pooledConnection.getConnection().prepareStatement(
                     "UPDATE " + Config.SCHEMA + ".MO_QUEUE SET TCP_MSG = ?, PUSH_STATUS = " + STATUS_FAILED + " WHERE ID = ?"
             )) {
            ps.setQueryTimeout(Config.DB_QUERY_TIMEOUT_SEC);
            ps.setString(1, msg);
            ps.setLong(2, id);
            ps.executeUpdate();
            LogUtil.error("任务已标记失败终态: ID=" + id + "，PUSH_STATUS=" + STATUS_FAILED + "，等待IT手动处理");
        } catch (Exception e) {
            LogUtil.error("更新失败终态失败: ID=" + id + "，错误：" + e.getMessage());
        }
    }

    static void updateStatus(long id, int status) {
        try (PooledConnection pooledConnection = dbPool.borrow(Config.DB_BORROW_TIMEOUT_MS);
             PreparedStatement ps = pooledConnection.getConnection().prepareStatement(
                     "UPDATE " + Config.SCHEMA + ".MO_QUEUE SET PUSH_STATUS = ? WHERE ID = ?"
             )) {
            ps.setQueryTimeout(Config.DB_QUERY_TIMEOUT_SEC);
            ps.setInt(1, status);
            ps.setLong(2, id);
            ps.executeUpdate();
        } catch (Exception e) {
            LogUtil.error("更新状态失败: ID=" + id + "，错误：" + e.getMessage());
        }
    }

    static class DbConnectionPool {

        private final BlockingQueue<Connection> pool; // 连接池容器

        DbConnectionPool(int poolSize) throws SQLException {
            pool = new ArrayBlockingQueue<>(poolSize);
            for (int i = 0; i < poolSize; i++) {
                pool.offer(createConnection());
            }
        }

        PooledConnection borrow(long timeoutMs) throws Exception {
            Connection conn = pool.poll(timeoutMs, TimeUnit.MILLISECONDS);
            if (conn == null) {
                throw new SQLException("连接池无可用连接（等待超时）");
            }
            if (!isConnectionAvailable(conn)) {
                // 【修复】先创建新连接，成功后再关闭旧的，避免 createConnection() 失败导致连接槽永久丢失
                Connection newConn = createConnection();
                closeQuietly(conn);
                return new PooledConnection(this, newConn);
            }
            return new PooledConnection(this, conn);
        }

        void release(Connection conn) {
            if (conn == null) {
                return;
            }
            // 【修复】先检查连接是否已关闭，在 try 块外单独处理 —— 避免 isClosed()/setAutoCommit() 抛异常后
            // 进入 catch 块中 createConnection() 二次失败导致连接槽永久丢失
            try {
                if (conn.isClosed()) {
                    closeQuietly(conn);
                    Connection newConn = createConnection();
                    if (!pool.offer(newConn)) {
                        closeQuietly(newConn);
                    }
                    return;
                }
            } catch (Exception e) {
                closeQuietly(conn);
                try {
                    Connection newConn = createConnection();
                    if (!pool.offer(newConn)) {
                        closeQuietly(newConn);
                    }
                } catch (Exception createErr) {
                    LogUtil.error("连接池回收失败(连接已关闭): " + createErr.getMessage());
                }
                return;
            }

            try {
                if (!conn.getAutoCommit()) {
                    conn.setAutoCommit(true);
                }
                if (!pool.offer(conn)) {
                    closeQuietly(conn);
                }
            } catch (Exception e) {
                closeQuietly(conn);
                try {
                    Connection newConn = createConnection();
                    if (!pool.offer(newConn)) {
                        closeQuietly(newConn);
                    }
                } catch (Exception createErr) {
                    LogUtil.error("连接池回收失败: " + createErr.getMessage());
                }
            }
        }

        void shutdown() {
            Connection conn;
            while ((conn = pool.poll()) != null) {
                closeQuietly(conn);
            }
            LogUtil.info("数据库连接池已关闭");
        }

        private Connection createConnection() throws SQLException {
            return DriverManager.getConnection(Config.DB_URL, Config.DB_USER, Config.DB_PASSWORD);
        }

        private boolean isConnectionAvailable(Connection conn) {
            try {
                return conn != null && !conn.isClosed() && conn.isValid(2);
            } catch (Exception e) {
                return false;
            }
        }
    }

    static class PooledConnection implements AutoCloseable {
        private final DbConnectionPool pool; // 所属连接池
        private Connection connection; // 当前借出的连接

        PooledConnection(DbConnectionPool pool, Connection connection) {
            this.pool = pool;
            this.connection = connection;
        }

        Connection getConnection() {
            return connection;
        }

        @Override
        public void close() {
            if (connection != null) {
                pool.release(connection);
                connection = null;
            }
        }
    }

    static void rollbackQuietly(Connection conn) {
        if (conn == null) {
            return;
        }
        try {
            conn.rollback();
        } catch (Exception ignored) {}
    }

    static void resetAutoCommitQuietly(Connection conn) {
        if (conn == null) {
            return;
        }
        try {
            if (!conn.getAutoCommit()) {
                conn.setAutoCommit(true);
            }
        } catch (Exception ignored) {}
    }

    static void closeQuietly(Connection conn) {
        if (conn == null) {
            return;
        }
        try {
            conn.close();
        } catch (Exception ignored) {}
    }

    // =============================
    // 日志工具（每天目录 + 10MB滚动）
    // =============================
    static class LogUtil {

        private static BufferedWriter writer;
        private static File currentFile;  // 记录当前日志文件
        private static String currentDate;
        private static int fileIndex = 1;
        private static final long MAX_SIZE = 10 * 1024 * 1024;

        public static void init() {
            rollFile();
            // 创建一个空的 failed_tasks.log 文件
            createEmptyFailedTaskLog();
        }

        // ==============================
        // 创建失败任务日志文件（如果不存在）
        // ==============================
        private static void createEmptyFailedTaskLog() {
            try {
//                File failedLogFile = new File("failed_tasks.log");
                String logDir = getLogDirectory();
                // 根据当前日期生成日志文件夹路径
                String today = new SimpleDateFormat("yyyy-MM-dd").format(new Date());
                File failedLogDir = new File(logDir + File.separator + today);
                if (!failedLogDir.exists()) {
                    if (!failedLogDir.exists()) {
                        failedLogDir.mkdirs();  // 创建日期目录
                    }
                }
                // 生成当天的 failed_tasks.log 文件
                File failedLogFile = new File(failedLogDir, "failed_tasks.log");
                if (!failedLogFile.exists()) {
                    failedLogFile.createNewFile();  // 创建空的日志文件
                    LogUtil.info("成功创建空的失败日志文件: " + failedLogFile.getAbsolutePath());
                }
            } catch (IOException e) {
                LogUtil.error("创建失败日志文件失败: " + e.getMessage());
            }
        }

        public static synchronized void info(String msg) {
            write("INFO", msg);
        }

        public static synchronized void error(String msg) {
            write("ERROR", msg);
        }

        public static synchronized void shutdown() {
            try {
                if (writer != null) {
                    writer.flush();
                    writer.close();
                }
            } catch (Exception ignored) {
            } finally {
                writer = null;
            }
        }

        private static void write(String level, String msg) {

            try {
                String today = new SimpleDateFormat("yyyy-MM-dd").format(new Date());
                if (!today.equals(currentDate) || getFileSize() > MAX_SIZE) {
                    rollFile();
                }
                String log = time() + " [" + level + "] " + msg;
                System.out.println(log);
                if (writer != null) {
                    writer.write(log);
                    writer.newLine();
                    writer.flush();
                }
            } catch (Exception e) {
                e.printStackTrace();
            }
        }

        private static void rollFile() {
            try {
                // 获取当前日期
                currentDate = new SimpleDateFormat("yyyy-MM-dd").format(new Date());
                // 根据操作系统选择日志根目录路径
                String logDir = getLogDirectory();
                // 拼接日期目录
                File dir = new File(logDir + File.separator + currentDate);
                if (!dir.exists()) {
                    boolean created = dir.mkdirs(); // 尝试创建目录
                    if (!created) {
                        System.err.println("无法创建日志目录: " + dir.getAbsolutePath());
                    }
                }
                // 设置日志文件名，按递增序号创建
                File file = new File(dir, "log_" + (fileIndex++) + ".log");
                currentFile = file;
                // 打开日志文件并创建写入器
                writer = new BufferedWriter(new FileWriter(file, true));
                // 打印日志文件路径，用于调试
                // System.out.println("生成日志文件路径: " + file.getAbsolutePath());
                LogUtil.info("生成日志文件路径: " + file.getAbsolutePath());
            } catch (Exception e) {
                e.printStackTrace();
            }
        }

        // 根据操作系统返回日志根目录
        private static String getLogDirectory() {
            String os = System.getProperty("os.name").toLowerCase();
            if (os.contains("win")) {
                // Windows 使用相对路径
                return "logs";
            } else if (os.contains("nix") || os.contains("nux") || os.contains("mac")) {
                // Linux 使用绝对路径
                return "/opt/esop/logs";
            } else {
                // 其他操作系统（如果有），可以设置默认路径
                return "logs";
            }
        }

        private static long getFileSize() {
            try {
                // 直接使用 currentFile 引用，避免 fileIndex 不同步的问题
                if (currentFile != null && currentFile.exists()) {
                    return currentFile.length();
                }
                return 0;
            } catch (Exception e) {
                return 0;
            }
        }

        private static String time() {
            return new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date());
        }
    }

    // =============================
    // 配置加载器（从 esop.properties 读取）
    // =============================
    static class Config {
        static String DB_URL;
        static String DB_USER;
        static String DB_PASSWORD;
        static String SCHEMA;
        static int DB_POOL_SIZE;
        static int DB_WORKER_COUNT;
        static int DB_FETCH_SIZE;
        static long DB_IDLE_SLEEP_MS;
        static long DB_ERROR_SLEEP_MS;
        static long DB_QUEUE_FULL_SLEEP_MS;
        static long DB_BORROW_TIMEOUT_MS;
        static long DB_DIAG_INTERVAL_MS;
        static int DB_QUERY_TIMEOUT_SEC;
        static int MAX_SEND_RETRY;
        static long SEND_RETRY_SLEEP_MS;
        static int TCP_CONNECT_TIMEOUT_MS;
        static long TCP_RECONNECT_SLEEP_MS;
        static long TCP_QUEUE_POLL_MS;
        static int TCP_PROBE_TIMEOUT_MS;
        static long TCP_SEND_INTERVAL_MS;
        static String TCP_HOST;
        static int TCP_PORT;
        static int QUEUE_CAPACITY;

        static void load() {
            Properties props = new Properties();

            // 按优先级查找 esop.properties（Windows / Linux 通用）：
            //   ① 系统属性 -Desop.config=/path/to/file  （显式指定，最高优先级）
            //   ② jar 包所在目录                      （Linux 生产环境核心策略）
            //   ③ 当前工作目录                        （Windows / 开发调试）
            //   ④ classpath                          （jar 内打包兜底）

            boolean loaded = tryLoadFromSystemProperty(props)
                    || tryLoadFromJarDir(props)
                    || tryLoadFromWorkingDir(props)
                    || tryLoadFromClasspath(props);

            if (!loaded) {
                LogUtil.error("未找到 esop.properties，将使用内置默认值。请将配置文件放在 jar 同目录下。");
            }

            // 读取配置，带默认值兜底
            DB_URL = get(props, "db.url", "jdbc:oracle:thin:@192.168.88.12:1521/orcl");
            DB_USER = get(props, "db.user", "ESOP");
            DB_PASSWORD = get(props, "db.password", "ESOP");
            SCHEMA = get(props, "db.schema", "TEST");
            DB_POOL_SIZE = getInt(props, "db.pool.size", 5);
            DB_WORKER_COUNT = getInt(props, "db.worker.count", 1);
            DB_FETCH_SIZE = getInt(props, "db.fetch.size", 50);
            DB_IDLE_SLEEP_MS = getLong(props, "db.idle.sleep.ms", 1000L);
            DB_ERROR_SLEEP_MS = getLong(props, "db.error.sleep.ms", 2000L);
            DB_QUEUE_FULL_SLEEP_MS = getLong(props, "db.queue.full.sleep.ms", 1000L);
            DB_BORROW_TIMEOUT_MS = getLong(props, "db.borrow.timeout.ms", 3000L);
            DB_DIAG_INTERVAL_MS = getLong(props, "db.diag.interval.ms", 15000L);
            DB_QUERY_TIMEOUT_SEC = getInt(props, "db.query.timeout.sec", 5);
            MAX_SEND_RETRY = getInt(props, "send.max.retry", 3);
            SEND_RETRY_SLEEP_MS = getLong(props, "send.retry.sleep.ms", 5000L);
            TCP_CONNECT_TIMEOUT_MS = getInt(props, "tcp.connect.timeout.ms", 3000);
            TCP_RECONNECT_SLEEP_MS = getLong(props, "tcp.reconnect.sleep.ms", 2000L);
            TCP_QUEUE_POLL_MS = getLong(props, "tcp.queue.poll.ms", 1000L);
            TCP_PROBE_TIMEOUT_MS = getInt(props, "tcp.probe.timeout.ms", 1000);
            TCP_SEND_INTERVAL_MS = getLong(props, "tcp.send.interval.ms", 1000L);
            TCP_HOST = get(props, "tcp.host", "192.168.88.89");
            TCP_PORT = getInt(props, "tcp.port", 11982);
            QUEUE_CAPACITY = getInt(props, "queue.capacity", 10000);

            LogUtil.info("配置加载完成"
                    + " | DB=" + DB_URL
                    + " | TCP=" + TCP_HOST + ":" + TCP_PORT
                    + " | schema=" + SCHEMA
                    + " | pool=" + DB_POOL_SIZE
                    + " | workers=" + DB_WORKER_COUNT);
        }

        private static boolean tryLoadFromSystemProperty(Properties props) {
            String path = System.getProperty("esop.config");
            if (path != null && !path.trim().isEmpty()) {
                File f = new File(path.trim());
                if (f.isFile()) {
                    try (FileInputStream fis = new FileInputStream(f)) {
                        props.load(fis);
                        LogUtil.info("从系统属性加载配置: " + f.getAbsolutePath());
                        return true;
                    } catch (IOException e) {
                        LogUtil.error("加载指定配置文件失败: " + e.getMessage());
                    }
                }
            }
            return false;
        }

        private static boolean tryLoadFromJarDir(Properties props) {
            try {
                // 使用 toURI() 获取 jar 所在目录，Windows/Linux 均可正确处理路径
                File jarFile = new File(CQN_V12.class.getProtectionDomain()
                        .getCodeSource().getLocation().toURI());
                File jarDir = jarFile.getParentFile();
                if (jarDir != null) {
                    File cf = new File(jarDir, "esop.properties");
                    if (cf.isFile()) {
                        try (FileInputStream fis = new FileInputStream(cf)) {
                            props.load(fis);
                            LogUtil.info("从 jar 目录加载配置: " + cf.getAbsolutePath());
                            return true;
                        }
                    }
                }
            } catch (Exception e) {
                LogUtil.error("从 jar 目录查找配置失败: " + e.getMessage());
            }
            return false;
        }

        private static boolean tryLoadFromWorkingDir(Properties props) {
            File f = new File("esop.properties");
            if (f.isFile()) {
                try (FileInputStream fis = new FileInputStream(f)) {
                    props.load(fis);
                    LogUtil.info("从工作目录加载配置: " + f.getAbsolutePath());
                    return true;
                } catch (IOException e) {
                    LogUtil.error("从工作目录加载配置失败: " + e.getMessage());
                }
            }
            return false;
        }

        private static boolean tryLoadFromClasspath(Properties props) {
            try (InputStream is = CQN_V12.class.getClassLoader()
                    .getResourceAsStream("esop.properties")) {
                if (is != null) {
                    props.load(is);
                    LogUtil.info("从 classpath 加载配置: esop.properties");
                    return true;
                }
            } catch (IOException e) {
                LogUtil.error("从 classpath 加载配置失败: " + e.getMessage());
            }
            return false;
        }

        private static String get(Properties p, String key, String def) {
            return p.getProperty(key, def).trim();
        }

        private static int getInt(Properties p, String key, int def) {
            String v = p.getProperty(key);
            if (v != null && !v.trim().isEmpty()) {
                return Integer.parseInt(v.trim());
            }
            return def;
        }

        private static long getLong(Properties p, String key, long def) {
            String v = p.getProperty(key);
            if (v != null && !v.trim().isEmpty()) {
                return Long.parseLong(v.trim());
            }
            return def;
        }
    }

    static void sleep(long ms) {
        try { Thread.sleep(ms); } catch (Exception ignored) {}
    }
}
