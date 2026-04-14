using System.Threading.Channels;

namespace Realtime.Api;

public class OrderProducerService(ChannelWriter<OrderPlacement> channelWriter, ILogger<OrderProducerService> logger) : BackgroundService
{
    private static readonly string[] CustomerNames =
        { "Customer 1", "Customer 2", "Customer 3", "Customer 4", "Customer 5", "Customer 6", "Customer 7" };
    
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        
        var random = new Random();
        var orderCount = 1;

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var order = new OrderPlacement(
                    OrderId: $"ORD-{orderCount++:D6}",
                    CustomerName: CustomerNames[random.Next(CustomerNames.Length)],
                    Amount: Math.Round((decimal)random.NextDouble() * 1000 + 10, 2),
                    Timestamp: DateTime.UtcNow
                );
            
                await channelWriter.WriteAsync(order, stoppingToken);
                
                logger.LogInformation("Order Placed: {OrderId} for {CustomerName}", order.OrderId,  order.CustomerName);
                
                await Task.Delay(TimeSpan.FromSeconds(random.Next(3,5)), stoppingToken);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }
    }
}