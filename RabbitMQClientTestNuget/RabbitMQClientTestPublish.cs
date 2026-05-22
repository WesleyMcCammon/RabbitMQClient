using RabbitMQClient;

namespace RabbitMQClientTest;

public class RabbitMQClientTestPublish
{
    public async Task TestPublishAsync()
    {
        var publisher = new RabbitMQPublish(
            hostName: "localhost",
            port: 5672,
            userName: "guest",
            password: "guest");
        await publisher.ConnectAsync();
        var message = new { Text = $"Hello, RabbitMQ! {DateTime.Now}" };
        await publisher.PublishAsync("test_queue", message);
        Console.WriteLine("Message published successfully.");
    }
}
