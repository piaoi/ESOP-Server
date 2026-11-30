

import java.sql.*;
import java.util.Properties;
import oracle.jdbc.*;
import oracle.jdbc.dcn.*;

public class CQNTest {

    public static void main(String[] args) throws Exception {

        String url = "jdbc:oracle:thin:@192.168.    :1521/orcl";
        String user = "test1";
        String password = "test1";

        OracleConnection conn = (OracleConnection)
                DriverManager.getConnection(url, user, password);

        // 注册属性
        Properties prop = new Properties();
        prop.setProperty(OracleConnection.DCN_NOTIFY_ROWIDS, "true");

        DatabaseChangeRegistration dcr =
                conn.registerDatabaseChangeNotification(prop);

        // 监听回调
        dcr.addListener(event -> {
            System.out.println("🔥 收到变更通知！");
            System.out.println(event);
        });

        // 绑定SQL
        Statement stmt = conn.createStatement();
        ((OracleStatement) stmt).setDatabaseChangeRegistration(dcr);

        ResultSet rs = stmt.executeQuery(
                "SELECT WPLAN_ID,WPLAN_CODE,WPLAN_STAT FROM BS_WPLAN WHERE WPLAN_STAT = 0  AND CREATED_DATE >= SYSDATE - 7"
        );

        while (rs.next()) {
            // 必须遍历一次
        }

        System.out.println("CQN监听已启动...");

        // 保持进程不退出
        Thread.sleep(Long.MAX_VALUE);
    }
}
