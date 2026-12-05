package dev.mqrust;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import org.apache.rocketmq.common.message.MessageDecoder;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.common.protocol.RequestCode;
import org.apache.rocketmq.common.protocol.header.PullMessageRequestHeader;
import org.apache.rocketmq.remoting.RemotingClient;
import org.apache.rocketmq.remoting.netty.NettyClientConfig;
import org.apache.rocketmq.remoting.netty.NettyRemotingClient;
import org.apache.rocketmq.remoting.protocol.RemotingCommand;

/**
 * R667: pull messages straight from a broker with the official 4.9.8 remoting
 * client, without a nameserver. Used to verify that data imported from a real
 * 4.9.8 commitlog is readable by the 4.9.8 SDK after mq-rust starts on it.
 */
public class RawPullSmoke {
    public static void main(String[] args) throws Exception {
        String broker = args[0];
        String topic = args[1];
        int queues = args.length > 2 ? Integer.parseInt(args[2]) : 4;

        Set<String> bodies = new TreeSet<>();
        RemotingClient client = new NettyRemotingClient(new NettyClientConfig());
        client.start();
        try {
            for (int queueId = 0; queueId < queues; queueId++) {
                PullMessageRequestHeader header = new PullMessageRequestHeader();
                header.setConsumerGroup("sdk4-import-consumer");
                header.setTopic(topic);
                header.setQueueId(queueId);
                header.setQueueOffset(0L);
                header.setMaxMsgNums(32);
                header.setSysFlag(0);
                header.setCommitOffset(0L);
                header.setSuspendTimeoutMillis(1000L);
                header.setSubscription("*");
                header.setSubVersion(System.currentTimeMillis());
                header.setExpressionType("TAG");

                RemotingCommand request = RemotingCommand.createRequestCommand(RequestCode.PULL_MESSAGE, header);
                RemotingCommand response = client.invokeSync(broker, request, 5000);
                if (response.getCode() != 0) {
                    System.out.println("PULL_CODE queue=" + queueId + " code=" + response.getCode()
                            + " remark=" + response.getRemark());
                    continue;
                }
                byte[] body = response.getBody();
                if (body == null) {
                    continue;
                }
                List<MessageExt> messages = MessageDecoder.decodes(ByteBuffer.wrap(body));
                for (MessageExt message : messages) {
                    String text = new String(message.getBody());
                    System.out.println("PULLED " + text);
                    bodies.add(text);
                }
            }
        } finally {
            client.shutdown();
        }
        if (bodies.size() < 3) {
            System.err.println("RAW_PULL_FAIL sized=" + bodies);
            System.exit(1);
        }
        System.out.println("RAW_PULL_SMOKE_OK bodies=" + bodies);
    }
}
