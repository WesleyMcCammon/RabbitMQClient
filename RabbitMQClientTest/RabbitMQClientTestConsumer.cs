using RabbitMQClient;

namespace RabbitMQClientTest;

public  class RabbitMQClientTestConsumer
{
    public async Task TestConsumeAsync()
    {
        var consumer = new RabbitMQConsumer(
            hostName: "localhost",
            port: 5672,
            userName: "guest",
            password: "guest",
            queueName: "test_queue");
        consumer.MessageReceived += message =>
        {
            Console.WriteLine($"Received message: {message}");
        };
        await consumer.StartAsync();
        Console.WriteLine("Consumer started. Press Enter to exit.");
        Console.ReadLine();
    }
}
