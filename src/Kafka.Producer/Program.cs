using Confluent.Kafka;

internal class Program
{
    private static async Task Main(string[] args)
    {
        var cfg = KafkaCfg.Parse(args);

        var producerConfig = new ProducerConfig
        {
            BootstrapServers = cfg.Bootstrap,
            Acks = Acks.All,
            EnableIdempotence = true,
            LingerMs = 5,
            BatchSize = 32_768,
        };

        using var producer = new ProducerBuilder<string, string>(producerConfig).Build();

        if (!string.IsNullOrWhiteSpace(cfg.SingleMessage))
        {
            var dr = await producer.ProduceAsync(cfg.Topic, new Message<string, string> { Key = Guid.NewGuid().ToString(), Value = cfg.SingleMessage });
            Console.WriteLine($"[Kafka Producer] Delivered to {dr.TopicPartitionOffset}");
            return;
        }

        for (int i = 1; i <= cfg.Count; i++)
        {
            var payload = System.Text.Json.JsonSerializer.Serialize(new { id = i, message = $"Kafka event #{i}", createdUtc = DateTime.UtcNow });
            var msg = new Message<string, string> { Key = i.ToString(), Value = payload };
            var dr = await producer.ProduceAsync(cfg.Topic, msg);
            Console.WriteLine($"[Kafka Producer] Delivered: {dr.TopicPartitionOffset} -> {payload}");
            await Task.Delay(cfg.DelayMs);
        }

        producer.Flush(TimeSpan.FromSeconds(5));
        Console.WriteLine("[Kafka Producer] Done.");
    }
}

internal record KafkaCfg(string Bootstrap, string Topic, int Count, int DelayMs, string? SingleMessage)
{
    public static KafkaCfg Parse(string[] args)
    {
        string bootstrap = Env("KAFKA_BOOTSTRAP", "localhost:9092");
        string topic = "demo-topic";
        int count = 10;
        int delayMs = 200;
        string? single = null;
        for (int i = 0; i < args.Length; i++)
        {
            switch (args[i])
            {
                case "--bootstrap": bootstrap = args[++i]; break;
                case "--topic": topic = args[++i]; break;
                case "--count": count = int.Parse(args[++i]); break;
                case "--delay-ms": delayMs = int.Parse(args[++i]); break;
                case "--message": single = args[++i]; break;
            }
        }
        return new KafkaCfg(bootstrap, topic, count, delayMs, single);
    }
    private static string Env(string key, string fallback) => Environment.GetEnvironmentVariable(key) ?? fallback;
}