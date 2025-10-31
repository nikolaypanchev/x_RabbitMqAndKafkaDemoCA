using Confluent.Kafka;

var cfg = KafkaCfg.Parse(args);

var consumerConfig = new ConsumerConfig
{
    BootstrapServers = cfg.Bootstrap,
    GroupId = cfg.Group,
    AutoOffsetReset = AutoOffsetReset.Earliest,
    EnableAutoCommit = true
};

using var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();
consumer.Subscribe(cfg.Topic);

Console.WriteLine($"[Kafka Consumer] Subscribed to '{cfg.Topic}' on {cfg.Bootstrap} as group '{cfg.Group}'. Ctrl+C to exit.");
Console.CancelKeyPress += (_, e) => { e.Cancel = true; };

try
{
    while (true)
    {
        var cr = consumer.Consume(TimeSpan.FromMilliseconds(250));
        if (cr is null) continue;
        Console.WriteLine($"[Kafka Consumer] {cr.TopicPartitionOffset} | key={cr.Message.Key} | {cr.Message.Value}");
    }
}
catch (OperationCanceledException) { }
finally
{
    consumer.Close();
}

internal record KafkaCfg(string Bootstrap, string Topic, string Group)
{
    public static KafkaCfg Parse(string[] args)
    {
        string bootstrap = Env("KAFKA_BOOTSTRAP", "localhost:9092");
        string topic = "demo-topic";
        string group = "demo-group";
        for (int i = 0; i < args.Length; i++)
        {
            switch (args[i])
            {
                case "--bootstrap": bootstrap = args[++i]; break;
                case "--topic": topic = args[++i]; break;
                case "--group": group = args[++i]; break;
            }
        }
        return new KafkaCfg(bootstrap, topic, group);
    }
    private static string Env(string key, string fallback) => Environment.GetEnvironmentVariable(key) ?? fallback;
}
