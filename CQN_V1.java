import java.sql.*;
import java.util.concurrent.*;
import java.net.Socket;
import java.io.OutputStream;

public class CQN_V1 {

    // ===== 数据库配置 =====
    private static final String DB_URL = "jdbc:oracle:thin:@192.168. . :1521/orcl";
    private static final String DB_USER = " ";
    private static final String DB_PASSWORD = " ";

    // ===== TCP配置 =====
    private static final String TCP_HOST = "172.29.240.1";
    private static final int TCP_PORT = 8080;

    // ===== 线程池 =====
    private static final int THREAD_COUNT = 4;

    // ===== 内存队列 =====
    private static final BlockingQueue<String> queue = new LinkedBlockingQueue<>(10000);

    public static void main(String[] args) throws Exception {

        System.out.println("🚀 WPLAN 消费服务启动...");

        // 启动 TCP 发送线程
        new Thread(new TcpSender()).start();

        // 启动数据库消费线程
        ExecutorService executor = Executors.newFixedThreadPool(THREAD_COUNT);

        for (int i = 0; i < THREAD_COUNT; i++) {
            executor.submit(new DbWorker());
        }
    }

    // =============================
    // 数据库消费线程
    // =============================
    static class DbWorker implements Runnable {

        @Override
        public void run() {

            try (Connection conn = DriverManager.getConnection(DB_URL, DB_USER, DB_PASSWORD)) {

                conn.setAutoCommit(false);

                while (true) {

                    String sql =
                            "SELECT Q.ID, V.MO_CODE, V.MTRL_CODE, V.PL_CODE " +
                                    "FROM MO_QUEUE Q " +
                                    "INNER JOIN V_MO_INFO V ON V.MO_ID = Q.MO_ID " +
                                    "WHERE NVL(Q.PUSH_STATUS, 0) = 0 " +
                                    "AND ROWNUM <= 50 " +
                                    "FOR UPDATE OF Q.PUSH_STATUS SKIP LOCKED";

                    PreparedStatement ps = conn.prepareStatement(sql);
                    ResultSet rs = ps.executeQuery();

                    boolean hasData = false;

                    while (rs.next()) {
                        hasData = true;

                        long id = rs.getLong("ID");
                        String moCode = rs.getString("MO_CODE");
                        String code = rs.getString("MTRL_CODE");
                        String stat = rs.getString("PL_CODE");

                        String msg = "Mes#" + moCode + "#" + code + "#" + stat;

                        // 放入内存队列
                        queue.put(msg);

                        // 标记已处理
                        PreparedStatement update = conn.prepareStatement(
                                "UPDATE MO_QUEUE SET PUSH_STATUS = 1 WHERE ID = ?"
                        );
                        update.setLong(1, id);
                        update.executeUpdate();
                        update.close();
                    }

                    conn.commit();

                    rs.close();
                    ps.close();

                    if (!hasData) {
                        Thread.sleep(50); // 空闲等待
                    }
                }

            } catch (Exception e) {
                System.out.println("DB线程异常: " + e.getMessage());
                try { Thread.sleep(2000); } catch (InterruptedException ignored) {}
            }
        }
    }

    // =============================
    // TCP发送线程（长连接）
    // =============================
    static class TcpSender implements Runnable {

        private Socket socket;
        private OutputStream out;

        @Override
        public void run() {

            while (true) {

                try {

                    // 保证连接
                    ensureConnected();

                    // 从队列取数据
                    String msg = queue.take();

                    // 发送
                    out.write((msg + "\n").getBytes("UTF-8"));
                    out.flush();

                    System.out.println("发送成功: " + msg);

                } catch (Exception e) {

                    System.out.println("TCP异常，准备重连: " + e.getMessage());

                    close();
                    sleep(2000);
                }
            }
        }

        private void ensureConnected() throws Exception {

            if (socket == null || socket.isClosed()) {
                System.out.println("🔌 建立TCP连接...");
                socket = new Socket(TCP_HOST, TCP_PORT);
                out = socket.getOutputStream();
            }
        }

        private void close() {
            try { if (out != null) out.close(); } catch (Exception ignored) {}
            try { if (socket != null) socket.close(); } catch (Exception ignored) {}
        }

        private void sleep(long ms) {
            try { Thread.sleep(ms); } catch (InterruptedException ignored) {}
        }
    }
}
