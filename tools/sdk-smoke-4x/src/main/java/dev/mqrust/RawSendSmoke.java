package dev.mqrust;

import org.apache.rocketmq.common.protocol.RequestCode;
import org.apache.rocketmq.common.protocol.header.SendMessageRequestHeader;
import org.apache.rocketmq.remoting.RemotingClient;
import org.apache.rocketmq.remoting.netty.NettyClientConfig;
import org.apache.rocketmq.remoting.netty.NettyRemotingClient;
import org.apache.rocketmq.remoting.protocol.RemotingCommand;

/**
 * R670: send one message straight to a broker with the official 4.9.8 remoting
 * client (no nameserver), used to verify Raft replication across a 3-node
 * cluster.
 */
public class RawSendSmoke {
    public static void main(String[] args) throws Exception {
        String broker = args[0];
        String topic = args[1];
        String body = args.length > 2 ? args[2] : "raft-body";

        RemotingClient client = new NettyRemotingClient(new NettyClientConfig());
        client.start();
        try {
            SendMessageRequestHeader header = new SendMessageRequestHeader();
            header.setProducerGroup("raft-producer");
            header.setTopic(topic);
            header.setDefaultTopicQueueNums(1);
            header.setQueueId(0);
            header.setSysFlag(0);
            header.setBornTimestamp(System.currentTimeMillis());
            header.setFlag(0);
            header.setProperties("");
            header.setReconsumeTimes(0);
            header.setUnitMode(false);
            header.setBatch(false);

            RemotingCommand request = RemotingCommand.createRequestCommand(RequestCode.SEND_MESSAGE, header);
            request.setBody(body.getBytes());
            RemotingCommand response = client.invokeSync(broker, request, 10000);
            String remark = response.getRemark() == null ? "" : response.getRemark();
            System.out.println("RAW_SEND code=" + response.getCode() + " remark=" + remark);
            if (response.getCode() != 0) {
                System.err.println("RAW_SEND_FAIL code=" + response.getCode() + " remark=" + remark);
                System.exit(1);
            }
        } finally {
            client.shutdown();
        }
        System.out.println("RAW_SEND_SMOKE_OK");
    }
}
