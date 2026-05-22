using RabbitMQClient;
using RabbitMQClientTest;

Console.WriteLine("Hello, World!");
new RabbitMQClientTestPublish().TestPublishAsync().GetAwaiter().GetResult();
new RabbitMQClientTestConsumer().TestConsumeAsync().GetAwaiter().GetResult();

Console.ReadKey();