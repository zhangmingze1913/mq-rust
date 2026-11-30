import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.rocketmq.client.impl.MQClientAPIImpl;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.protocol.header.QueryMessageRequestHeader;
import org.apache.rocketmq.remoting.InvokeCallback;
import org.apache.rocketmq.remoting.netty.ResponseFuture;
import org.apache.rocketmq.remoting.protocol.RemotingCommand;

/** Per-broker QUERY_MESSAGE probe, bypassing MQAdminImpl aggregation. */
public class MqRustAdminDebug {
    public static void main(String[] args) throws Exception {
        String namesrv = args.length > 0 ? args[0] : "mq-ns:9877";
        String topic = args.length > 1 ? args[1] : "ADMIN_DEBUG";
        DefaultMQProducer producer = new DefaultMQProducer("admin_debug_producer");
        producer.setNamesrvAddr(namesrv);
        producer.start();
        for (int i = 0; i < 3; i++) {
            Message message = new Message(topic, "tagA", ("v" + i).getBytes());
            message.setKeys("k" + i);
            producer.send(message);
        }
        Thread.sleep(500);
        MQClientAPIImpl api =
                producer.getDefaultMQProducerImpl().getMqClientFactory().getMQClientAPIImpl();
        String[] brokers = {"mq-broker-1:10921", "mq-broker-2:10921", "mq-broker-3:10921"};
        CountDownLatch latch = new CountDownLatch(brokers.length);
        AtomicInteger ok = new AtomicInteger();
        long now = System.currentTimeMillis();
        for (String broker : brokers) {
            QueryMessageRequestHeader header = new QueryMessageRequestHeader();
            header.setTopic(topic);
            header.setKey("");
            header.setMaxNum(16);
            header.setBeginTimestamp(now - 600000);
            header.setEndTimestamp(now + 600000);
            api.queryMessage(broker, header, 3000, new InvokeCallback() {
                @Override
                public void operationComplete(ResponseFuture future) {
                    RemotingCommand response = future.getResponseCommand();
                    int bodyLen = response == null || response.getBody() == null
                            ? -1 : response.getBody().length;
                    System.out.println("ADMIN_DEBUG broker=" + broker
                            + " code=" + (response == null ? "null" : response.getCode())
                            + " bodyLen=" + bodyLen);
                    if (response != null && response.getCode() == 0) {
                        ok.incrementAndGet();
                    }
                    latch.countDown();
                }
            }, false);
        }
        latch.await();
        System.out.println("ADMIN_DEBUG ok=" + ok.get());
        producer.shutdown();
    }
}
