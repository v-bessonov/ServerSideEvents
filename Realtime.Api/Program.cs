using System.Net.ServerSentEvents;
using System.Threading.Channels;
using Microsoft.AspNetCore.Mvc;
using Realtime.Api;

var builder = WebApplication.CreateBuilder(args);

// Add services to the container.
// Learn more about configuring OpenAPI at https://aka.ms/aspnet/openapi
builder.Services.AddOpenApi();

builder.Services.AddCors();

var channel = Channel.CreateUnbounded<OrderPlacement>();
builder.Services.AddSingleton(channel.Reader);
builder.Services.AddSingleton(channel.Writer);

builder.Services.AddSingleton<OrderEventBuffer>();

builder.Services.AddHostedService<OrderProducerService>();

var app = builder.Build();

// Configure the HTTP request pipeline.
if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
}

app.UseHttpsRedirection();

app.UseCors(p => p.AllowAnyOrigin().AllowAnyMethod().AllowAnyHeader());

var summaries = new[]
{
    "Freezing", "Bracing", "Chilly", "Cool", "Mild", "Warm", "Balmy", "Hot", "Sweltering", "Scorching"
};

app.MapGet("/weatherforecast", () =>
    {
        var forecast = Enumerable.Range(1, 5).Select(index =>
                new WeatherForecast
                (
                    DateOnly.FromDateTime(DateTime.Now.AddDays(index)),
                    Random.Shared.Next(-20, 55),
                    summaries[Random.Shared.Next(summaries.Length)]
                ))
            .ToArray();
        return forecast;
    })
    .WithName("GetWeatherForecast");

app.MapGet("/orders/realtime",
    (ChannelReader<OrderPlacement> channelReader, CancellationToken ct) =>
        Results.ServerSentEvents(channelReader.ReadAllAsync(ct), "orders"));

app.MapGet("/orders/realtime/with-events", (ChannelReader<OrderPlacement> channelReader, OrderEventBuffer eventBuffer,
    [FromHeader(Name = "Last-Event-ID")] string? lastEventId, CancellationToken ct) =>
    {
        async IAsyncEnumerable<SseItem<OrderPlacement>> StreamEvents()
        {
            if (!string.IsNullOrWhiteSpace(lastEventId))
            {
                var missedEvents = eventBuffer.GetEventsAfter(lastEventId);
                foreach (var missedEvent in missedEvents)
                {
                    yield return missedEvent;
                }
            }
            
            await foreach (var order in channelReader.ReadAllAsync(ct))
            {
                var sseItem = eventBuffer.Add(order);
                yield return sseItem;
            }
        }
        return TypedResults.ServerSentEvents(StreamEvents(), "orders");
    });

app.Run();

record WeatherForecast(DateOnly Date, int TemperatureC, string? Summary)
{
    public int TemperatureF => 32 + (int)(TemperatureC / 0.5556);
}