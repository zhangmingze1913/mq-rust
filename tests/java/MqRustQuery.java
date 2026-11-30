import org.apache.rocketmq.client.QueryResult;
import org.apache.rocketmq.client.impl.MQAdminImpl;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.message.MessageExt;

/** End-to-end check for Remoting QUERY_MESSAGE (request code 12). */
public class MqRustQuery {
    public static void main(String[] args) throws Exception {
        String namesrv = args.length > 0 ? args[0] : "mq-ns:9877";
        String topic = args.length > 1 ? args[1] : "QUERY_TEST";
        String key = args.length > 2 ? args[2] : "query-key-1";
        DefaultMQProducer producer = new DefaultMQProducer("query_producer");
        producer.setNamesrvAddr(namesrv);
        producer.start();
        Message message = new Message(topic, "tagA", ("value-" + key).getBytes());
        message.setKeys(key);
        producer.send(message);
        Thread.sleep(1000);
        MQAdminImpl admin =
                new MQAdminImpl(producer.getDefaultMQProducerImpl().getMqClientFactory());
        QueryResult result = admin.queryMessage(topic, key, 16, 0, Long.MAX_VALUE);
        int count = result.getMessageList() == null ? 0 : result.getMessageList().size();
        String firstKey = "";
        if (count > 0) {
            MessageExt first = result.getMessageList().get(0);
            firstKey = first.getKeys() == null ? "" : first.getKeys();
        }
        System.out.println("QUERY_RESULT count=" + count + " firstKey=" + firstKey);
        producer.shutdown();
    }
}
