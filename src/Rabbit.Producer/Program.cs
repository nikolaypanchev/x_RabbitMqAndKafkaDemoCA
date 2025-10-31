using RabbitMQ.Client;
using System.Text;

var cfg = RabbitCfg.Parse(args);
var factory = new ConnectionFactory
{
    HostName = cfg.Host,
    UserName = cfg.User,
    Password = cfg.Pass,
    VirtualHost = cfg.VHost,
    Port = cfg.Port
};

Console.WriteLine($"[Rabbit Producer] Connecting to amqp://{cfg.User}@{cfg.Host}:{cfg.Port}{cfg.VHost} ...");

using var conn = factory.CreateConnection();
using var ch = conn.CreateModel();

ch.QueueDeclare(queue: cfg.Queue, durable: true, exclusive: false, autoDelete: false, arguments: null);

var props = ch.CreateBasicProperties();
props.Persistent = true;

if (!string.IsNullOrWhiteSpace(cfg.SingleMessage))
{
    var body = Encoding.UTF8.GetBytes(cfg.SingleMessage);
    ch.BasicPublish("", cfg.Queue, props, body);
    Console.WriteLine($"[Rabbit Producer] Sent 1 message to '{cfg.Queue}'");
    return;
}

for (int i = 1; i <= cfg.Count; i++)
{
    var payload = System.Text.Json.JsonSerializer.Serialize(new { id = i, message = $"Rabbit message #{i}", createdUtc = DateTime.UtcNow });
    var body = Encoding.UTF8.GetBytes(payload);
    ch.BasicPublish("", cfg.Queue, props, body);
    Console.WriteLine($"[Rabbit Producer] Sent: {payload}");
    await Task.Delay(cfg.DelayMs);
}

internal record RabbitCfg(string Host, int Port, string User, string Pass, string VHost, string Queue, int Count, int DelayMs, string? SingleMessage)
{
    public static RabbitCfg Parse(string[] args)
    {
        string host = Env("RABBIT_HOST", "localhost");
        string user = Env("RABBIT_USER", "guest");
        string pass = Env("RABBIT_PASS", "guest");
        string vhost = Env("RABBIT_VHOST", "/");
        int port = int.TryParse(Env("RABBIT_PORT", "5672"), out var p) ? p : 5672;

        string queue = "demo-queue";
        int count = 10;
        int delayMs = 200;
        string? single = null;

        for (int i = 0; i < args.Length; i++)
        {
            switch (args[i])
            {
                case "--host": host = args[++i]; break;
                case "--port": port = int.Parse(args[++i]); break;
                case "--user": user = args[++i]; break;
                case "--pass": pass = args[++i]; break;
                case "--vhost": vhost = args[++i]; break;
                case "--queue": queue = args[++i]; break;
                case "--count": count = int.Parse(args[++i]); break;
                case "--delay-ms": delayMs = int.Parse(args[++i]); break;
                case "--message": single = args[++i]; break;
            }
        }
        return new RabbitCfg(host, port, user, pass, vhost, queue, count, delayMs, single);
    }
    private static string Env(string key, string fallback) => Environment.GetEnvironmentVariable(key) ?? fallback;
}
