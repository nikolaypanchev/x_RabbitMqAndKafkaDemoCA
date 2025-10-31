using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

var cfg = RabbitCfg.Parse(args);
var factory = new ConnectionFactory
{
    HostName = cfg.Host,
    UserName = cfg.User,
    Password = cfg.Pass,
    VirtualHost = cfg.VHost,
    Port = cfg.Port,
    DispatchConsumersAsync = true
};

Console.WriteLine($"[Rabbit Consumer] Connecting to amqp://{cfg.User}@{cfg.Host}:{cfg.Port}{cfg.VHost} ...");

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

using var conn = factory.CreateConnection();
using var ch = conn.CreateModel();
ch.QueueDeclare(queue: cfg.Queue, durable: true, exclusive: false, autoDelete: false, arguments: null);
ch.BasicQos(0, cfg.Prefetch, false);

var consumer = new AsyncEventingBasicConsumer(ch);
consumer.Received += async (_, ea) =>
{
    var text = Encoding.UTF8.GetString(ea.Body.ToArray());
    Console.WriteLine($"[Rabbit Consumer] Received: {text}");
    await Task.Delay(50);
    if (!cfg.AutoAck) ch.BasicAck(ea.DeliveryTag, multiple: false);
};

var tag = ch.BasicConsume(cfg.Queue, autoAck: cfg.AutoAck, consumer: consumer);
Console.WriteLine("[Rabbit Consumer] Waiting. Ctrl+C to exit.");

try
{
    while (!cts.IsCancellationRequested) await Task.Delay(200, cts.Token);
}
catch (TaskCanceledException) { }
finally
{
    try { ch.BasicCancel(tag); } catch { }
}

internal record RabbitCfg(string Host, int Port, string User, string Pass, string VHost, string Queue, ushort Prefetch, bool AutoAck)
{
    public static RabbitCfg Parse(string[] args)
    {
        string host = Env("RABBIT_HOST", "localhost");
        string user = Env("RABBIT_USER", "guest");
        string pass = Env("RABBIT_PASS", "guest");
        string vhost = Env("RABBIT_VHOST", "/");
        int port = int.TryParse(Env("RABBIT_PORT", "5672"), out var p) ? p : 5672;
        string queue = "demo-queue";
        ushort prefetch = 10;
        bool autoAck = false;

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
                case "--prefetch": prefetch = ushort.Parse(args[++i]); break;
                case "--auto-ack": autoAck = true; break;
            }
        }
        return new RabbitCfg(host, port, user, pass, vhost, queue, prefetch, autoAck);
    }
    private static string Env(string key, string fallback) => Environment.GetEnvironmentVariable(key) ?? fallback;
}
