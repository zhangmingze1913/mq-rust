package dev.mqrust;

import java.util.Map;
import java.util.Properties;

import org.apache.rocketmq.common.protocol.body.KVTable;
import org.apache.rocketmq.tools.admin.DefaultMQAdminExt;

/**
 * R726: official 4.9.8 MQAdmin against mq-rust, exercising broker-address based
 * management commands: 26 GET_BROKER_CONFIG, 28 GET_BROKER_RUNTIME_INFO and
 * 25 UPDATE_BROKER_CONFIG.
 */
public class AdminSmoke {
    public static void main(String[] args) throws Exception {
        String namesrv = args[0];
        String broker = args[1];

        DefaultMQAdminExt admin = new DefaultMQAdminExt();
        admin.setNamesrvAddr(namesrv);
        admin.start();
        try {
            Properties config = admin.getBrokerConfig(broker);
            String brokerName = config == null ? null : config.getProperty("brokerName");
            System.out.println("BROKER_CONFIG brokerName=" + brokerName
                    + " keys=" + (config == null ? 0 : config.size()));
            if (brokerName == null || brokerName.isEmpty()) {
                System.err.println("ADMIN_SMOKE_FAIL config=" + config);
                System.exit(1);
            }

            KVTable runtime = admin.fetchBrokerRuntimeStats(broker);
            Map<String, String> table = runtime == null ? null : runtime.getTable();
            System.out.println("BROKER_RUNTIME keys=" + (table == null ? 0 : table.size())
                    + " brokerName=" + (table == null ? null : table.get("brokerName")));
            if (table == null || table.isEmpty()) {
                System.err.println("ADMIN_SMOKE_FAIL runtime=" + table);
                System.exit(1);
            }

            Properties update = new Properties();
            update.setProperty("smokeFlag", "true");
            admin.updateBrokerConfig(broker, update);
            System.out.println("BROKER_CONFIG_UPDATE accepted");

            System.out.println("ADMIN_SMOKE_OK configKeys=" + config.size()
                    + " runtimeKeys=" + table.size());
        } finally {
            admin.shutdown();
        }
    }
}
