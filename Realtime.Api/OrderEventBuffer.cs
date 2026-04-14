using System.Collections.Concurrent;
using System.Net.ServerSentEvents;

namespace Realtime.Api;

public class OrderEventBuffer(int maxBufferSize = 100)
{
    private static readonly ConcurrentQueue<SseItem<OrderPlacement>> _buffer = new();
    private long _nextEventId = 1;

    public SseItem<OrderPlacement> Add(OrderPlacement order)
    {
        var eventId = Interlocked.Increment(ref _nextEventId) - 1;
        var sseItem = new SseItem<OrderPlacement>(order)
        {
            EventId = eventId.ToString()
        };
        
        _buffer.Enqueue(sseItem);

        while (_buffer.Count > maxBufferSize)
        {
            _buffer.TryDequeue(out _);
        }
        
        return sseItem;
    }


    public IEnumerable<SseItem<OrderPlacement>> GetEventsAfter(string? lastEventId)
    {
        foreach (var item in _buffer)
        {
            if (!string.IsNullOrEmpty(lastEventId) && Convert.ToInt64(item.EventId) > Convert.ToInt64(lastEventId))
            {
                yield return item;
            }
        }
    }
}