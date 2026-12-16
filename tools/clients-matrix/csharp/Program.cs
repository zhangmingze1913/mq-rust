using System.Diagnostics;
using System.Text;
using Org.Apache.Rocketmq;

static string Env(string key, string fallback)
{
    var value = Environment.GetEnvironmentVariable(key);
    return string.IsNullOrEmpty(value) ? fallback : value;
}

var endpoints = Environment.GetEnvironmentVariable("ROCKETMQ_ENDPOINT");
if (string.IsNullOrEmpty(endpoints))
{
    Console.WriteLine("ROCKETMQ_ENDPOINT is required");
    return 2;
}
var topic = Env("TOPIC", "clients-cs-topic");
var group = Env("GROUP", "clients-cs-group");
var count = int.Parse(Env("COUNT", "100"));

var clientConfig = new ClientConfig.Builder()
    .SetEndpoints(endpoints)
    .Build();

var producer = await new Producer.Builder()
    .SetTopics(topic)
    .SetClientConfig(clientConfig)
    .Build();
var watch = Stopwatch.StartNew();
for (var i = 0; i < count; i++)
{
    var message = new Message.Builder()
        .SetTopic(topic)
        .SetBody(Encoding.UTF8.GetBytes($"cs-{i}"))
        .SetTag("cs-smoke")
        .Build();
    await producer.Send(message);
}
watch.Stop();
var elapsed = Math.Max(1, watch.ElapsedMilliseconds);
Console.WriteLine(
    $"CSHARP_SEND ok={count} failed=0 ms={elapsed} tps={(count * 1000L) / elapsed}");
await producer.DisposeAsync();

var subscription = new Dictionary<string, FilterExpression>
{
    { topic, new FilterExpression("*") },
};
var consumer = await new SimpleConsumer.Builder()
    .SetClientConfig(clientConfig)
    .SetConsumerGroup(group)
    .SetAwaitDuration(TimeSpan.FromSeconds(5))
    .SetSubscriptionExpression(subscription)
    .Build();

var seen = new HashSet<string>();
var got = 0;
var deadline = DateTime.UtcNow.AddSeconds(30);
while (got < count && DateTime.UtcNow < deadline)
{
    var messageViews = await consumer.Receive(16, TimeSpan.FromSeconds(20));
    foreach (var messageView in messageViews)
    {
        seen.Add(Encoding.UTF8.GetString(messageView.Body));
        await consumer.Ack(messageView);
        got++;
    }
}
await consumer.DisposeAsync();
Console.WriteLine($"CSHARP_RECV got={got} unique={seen.Count} expected={count}");
return got >= count && seen.Count >= count ? 0 : 1;
