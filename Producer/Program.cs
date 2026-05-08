using Confluent.Kafka;
using System.Text.Json;

var config = new ProducerConfig
{
    BootstrapServers = "127.0.0.1:9092"
};

using var producer = new ProducerBuilder<Null, string>(config).Build();

Console.WriteLine("Sending events to Kafka...");

var random = new Random();

while (true)
{
    var userEvent = new
    {
        user_id = random.Next(1, 100),
        event_type = random.Next(0, 2) == 0 ? "login" : "logout",
        timestamp = DateTime.UtcNow
    };

    var message = JsonSerializer.Serialize(userEvent);

    await producer.ProduceAsync(
        "user-events",
        new Message<Null, string> { Value = message });

    Console.WriteLine($"Sent: {message}");

    await Task.Delay(2000);
}
