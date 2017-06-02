See also https://github.com/edenhill/librdkafka/blob/master/INTRODUCTION.md and https://github.com/edenhill/librdkafka/wiki.

### Something strange is going on, how do I find out what Confluent.Kafka is doing?

Set the `debug` config option to get detailed log information about internals.
See https://github.com/edenhill/librdkafka/blob/master/CONFIGURATION.md for all supported values.

```csharp
var config = new Dictionary<string,object>(
{
    ["debug"] = "all",
    ["bootstrap.servers"] = brokerList,
}
using (Producer producer = new Producer(config))
{...
```

### Why am I getting low throughput when awaiting Produce()?

This is caused by roundtrip latency. If you wait for every message to be delivered and acknowledged before sending the next one, throughput will be low.

The trick is to not immediately await each send individually but to have many produce requests in flight simultaneously. librdkafka will then batch up your messages and send them in bulk for you.

See [SimpleProducer/Program.cs](https://github.com/confluentinc/confluent-kafka-dotnet/blob/master/examples/SimpleProducer/Program.cs) for an example of how to use e.g. `ContinueWith` to avoid the roundtrip latency.

### How can I control where a consumer starts?

When using a balanced consumer with `Subscribe` you can override the committed offsets in the OnPartitionsAssigned event, by modifying the default partition assignment before passing it to `Assign`.

By modifying the Offset you can start from a specific offset, the beginning/end of the partition or the last committed offset.

For example, to start from the beginning:
```csharp
consumer.OnPartitionsAssigned += (obj, partitions) => {
    Console.WriteLine($"Assigned partitions: [{string.Join(", ", partitions)}], member id: {consumer.MemberId}");
    var fromBeginning = partitions.Select(p => new TopicPartitionOffset(p.Topic, p.Partition, Offset.Beginning)).ToList();
    Console.WriteLine($"Updated assignment: [{string.Join(", ", fromBeginning)}]");
    consumer.Assign(fromBeginning);
};
```

### How can I detect that all brokers are down?

Subscribe to the `OnError` event on the `Consumer`/`Producer`, which will fire `ErrorCode.Local_AllBrokersDown`.

### How can I fix `HRESULT:0x8007007E` exception during LibRdKafka initialization on production server?

This should be fix in Confluent.Kafka > 0.9.5
If you still have an issue, you should install [Visual C++ 2013 Redistributable Packages](https://www.microsoft.com/en-US/download/details.aspx?id=40784)