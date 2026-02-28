using System.Buffers;
using System.Buffers.Binary;
using System.IO.Pipelines;
using System.Threading.Channels;

namespace PipelinesChannelDemo;

internal static class Program
{
    // A simple decoded message model (what we put into Channel)
    private sealed record Message(int Id, string Text);

    public static async Task Main()
    {
        Console.WriteLine("=== Pipelines + Channel demo ===");
        Console.WriteLine("Goal: Pipe handles bytes + framing; Channel handles message queue + workers.\n");

        // 1) Create a Pipe (this simulates a network stream: producer writes bytes, consumer reads bytes)
        var pipe = new Pipe();

        // 2) Create a bounded Channel for decoded messages (backpressure!)
        var channel = Channel.CreateBounded<Message>(new BoundedChannelOptions(capacity: 16)
        {
            SingleWriter = true,    // our read-loop is a single writer to Channel
            SingleReader = false,   // we will run multiple workers
            FullMode = BoundedChannelFullMode.Wait
        });

        using var cts = new CancellationTokenSource();

        // 3) Start:
        //    - Byte producer: writes framed bytes into PipeWriter (simulated socket)
        //    - Pipe reader: reads bytes from PipeReader, splits frames, decodes Message, pushes to Channel
        //    - Workers: read Message from Channel and process (pretend: DB / ACK / business logic)
        var producerTask = SimulateNetworkProducerAsync(pipe.Writer, cts.Token);
        var pipeReaderTask = ReadPipeAndEnqueueMessagesAsync(pipe.Reader, channel.Writer, cts.Token);
        var workersTask = StartWorkersAsync(channel.Reader, workerCount: 2, HandleMessageAsync, cts.Token);

        // Wait for pipeline to finish
        await Task.WhenAll(producerTask, pipeReaderTask, workersTask);

        Console.WriteLine("\nAll done.");
        Console.WriteLine("Tip: change capacity/workerCount, or add delays, to see backpressure behavior.");
    }

    // -----------------------------
    // Producer: writes bytes into PipeWriter (like NetworkStream->PipeWriter)
    // Frame format: [4 bytes length][4 bytes messageId][UTF8 text bytes]
    // length = 4 + textByteCount (i.e., payload length after the length-prefix)
    // -----------------------------
    private static async Task SimulateNetworkProducerAsync(PipeWriter writer, CancellationToken ct)
    {
        try
        {
            for (int i = 1; i <= 20; i++)
            {
                string text = $"Hello #{i} at {DateTime.Now:HH:mm:ss.fff}";
                WriteFrame(writer, messageId: i, text);

                // Flush so the reader can see data (like sending packets)
                var result = await writer.FlushAsync(ct);
                if (result.IsCompleted)
                    break;

                // Make the "network" a bit bursty (sometimes fast, sometimes slow)
                await Task.Delay(i % 5 == 0 ? 200 : 30, ct);
            }
        }
        finally
        {
            // Tell reader: no more bytes
            await writer.CompleteAsync();
        }
    }

    private static void WriteFrame(PipeWriter writer, int messageId, string text)
    {
        byte[] textBytes = System.Text.Encoding.UTF8.GetBytes(text);

        // payload = [messageId(4)][textBytes]
        int payloadLen = 4 + textBytes.Length;

        // total = [len(4)][payload]
        Span<byte> header = writer.GetSpan(8); // 4 + 4
        BinaryPrimitives.WriteInt32BigEndian(header.Slice(0, 4), payloadLen);
        BinaryPrimitives.WriteInt32BigEndian(header.Slice(4, 4), messageId);
        writer.Advance(8);

        // write text bytes
        writer.Write(textBytes);
    }

    // -----------------------------
    // Pipe Reader: reads bytes, extracts frames, decodes to Message, pushes to Channel
    // -----------------------------
    private static async Task ReadPipeAndEnqueueMessagesAsync(
        PipeReader reader,
        ChannelWriter<Message> writer,
        CancellationToken ct)
    {
        try
        {
            while (true)
            {
                ReadResult result = await reader.ReadAsync(ct);
                ReadOnlySequence<byte> buffer = result.Buffer;

                while (TryReadFrame(ref buffer, out var msg))
                {
                    // IMPORTANT: do NOT do heavy work here.
                    // Just enqueue to Channel; workers will process it.
                    await writer.WriteAsync(msg, ct);
                }

                // We consumed 'buffer' up to its current start
                reader.AdvanceTo(buffer.Start, buffer.End);

                if (result.IsCompleted)
                    break;
            }
        }
        catch (OperationCanceledException)
        {
            // normal shutdown
        }
        finally
        {
            writer.TryComplete();
            await reader.CompleteAsync();
        }
    }

    private static bool TryReadFrame(ref ReadOnlySequence<byte> buffer, out Message msg)
    {
        msg = default!;

        // Need at least 4 bytes for length prefix
        if (buffer.Length < 4) return false;

        var sr = new SequenceReader<byte>(buffer);

        // Read length (big-endian)
        if (!sr.TryReadBigEndian(out int payloadLen)) return false;

        long totalLen = 4L + payloadLen;
        if (buffer.Length < totalLen) return false; // frame not complete yet

        // Read messageId (next 4 bytes)
        if (!sr.TryReadBigEndian(out int messageId)) return false;

        int textLen = payloadLen - 4;
        if (textLen < 0) return false;

        // sr.Position now points to text start
        ReadOnlySequence<byte> textSeq = buffer.Slice(sr.Position, textLen);

        // For simplicity we copy once here; that's fine for most apps.
        string text = System.Text.Encoding.UTF8.GetString(textSeq.ToArray());

        msg = new Message(messageId, text);

        // Move buffer forward past this frame
        buffer = buffer.Slice(totalLen);
        return true;
    }

    // -----------------------------
    // Workers: read messages from Channel and do heavy work
    // -----------------------------
    private static Task StartWorkersAsync(
        ChannelReader<Message> reader,
        int workerCount,
        Func<Message, Task> handler,
        CancellationToken ct)
    {
        var tasks = new List<Task>(workerCount);
        for (int i = 0; i < workerCount; i++)
        {
            int workerId = i + 1;
            tasks.Add(Task.Run(async () =>
            {
                await foreach (var msg in reader.ReadAllAsync(ct))
                {
                    Console.WriteLine($"[Worker {workerId}] got message {msg.Id}");
                    await handler(msg);
                }
            }, ct));
        }
        return Task.WhenAll(tasks);
    }

    private static async Task HandleMessageAsync(Message msg)
    {
        // Simulate "business logic": parse, DB write, send ACK, etc.
        // Put your real work here.
        await Task.Delay(80);

        Console.WriteLine($"           processed: {msg.Id} => \"{msg.Text}\"");
    }
}
