import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;

public class OracleConnectionTest {

    // =============================
    // 数据库配置（改成你的）
    // =============================
    private static final String URL =
            "jdbc:oracle:thin:@(DESCRIPTION=" +
                    "(ADDRESS=(PROTOCOL=TCP)(HOST=192.168.88.5)(PORT=1521))" +
                    "(CONNECT_DATA=(SERVICE_NAME=orcl)))";

    private static final String USER = "test1";  // 改成你的用户名
    private static final String PASSWORD = "test1";  // 改成你的密码

    // 最大重试次数
    private static final int MAX_RETRY = 5;

    public static void main(String[] args) {
        int successCount = 0;
        int failCount = 0;

        while (true) {
            long startTime = System.currentTimeMillis();
            boolean success = false;

            for (int attempt = 1; attempt <= MAX_RETRY; attempt++) {
                try (Connection conn = DriverManager.getConnection(URL, USER, PASSWORD);
                     Statement stmt = conn.createStatement();

                     ResultSet rs = stmt.executeQuery("SELECT 1 FROM DUAL")) {

                    if (rs.next()) {
                        long cost = System.currentTimeMillis() - startTime;
                        System.out.println("✅ 成功 | 耗时=" + cost + "ms | 尝试次数=" + attempt);
                        successCount++;
                        success = true;
                        break;
                    }

                } catch (Exception e) {
                    System.out.println("❌ 第 " + attempt + " 次尝试失败 | " + e.getMessage());
                    try {
                        Thread.sleep(2000);  // 重试前等待2秒
                    } catch (InterruptedException ignored) {}
                }
            }

            if (!success) {
                System.out.println("⚠️ 连接连续 " + MAX_RETRY + " 次失败，请检查服务器/监听/防火墙");
                failCount++;
            }

            System.out.println("统计：成功=" + successCount + "，失败=" + failCount);
            System.out.println("--------------------------------------------------");

            try {
                Thread.sleep(2000);  // 每2秒测试一次连接
            } catch (InterruptedException ignored) {}
        }
    }
}