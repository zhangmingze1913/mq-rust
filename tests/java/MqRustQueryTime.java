import org.apache.rocketmq.client.QueryResult;
import org.apache.rocketmq.client.impl.MQAdminImpl;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.message.MessageExt;

public class MqRustQueryTime {
    public static void main(String[] args) throws Exception {
        String namesrv = args.length > 0 ? args[0] : "mq-ns:9877";
        String topic = args.length > 1 ? args[1] : "QUERY_TIME_TEST";
        DefaultMQProducer producer = new DefaultMQProducer("query_time_producer");
        producer.setNamesrvAddr(namesrv);
        producer.start();
        long begin = System.currentTimeMillis() - 60_000;
        for (int i = 0; i < 3; i++) {
            Message message = new Message(topic, "tagA", ("time-value-" + i).getBytes());
            message.setKeys("time-key-" + i);
            producer.send(message);
        }
        long end = System.currentTimeMillis() + 60_000;
        Thread.sleep(500);
        MQAdminImpl admin =
                new MQAdminImpl(producer.getDefaultMQProducerImpl().getMqClientFactory());
        QueryResult result = admin.queryMessage(topic, "", 16, begin, end);
        int count = result.getMessageList() == null ? 0 : result.getMessageList().size();
        String keys = "";
        if (count > 0) {
            MessageExt first = result.getMessageList().get(0);
            keys = first.getKeys() == null ? "" : first.getKeys();
        }
        System.out.println("QUERY_TIME_RESULT count=" + count + " firstKey=" + keys);
        producer.shutdown();
    }
}
