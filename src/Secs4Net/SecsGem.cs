using CommunityToolkit.HighPerformance.Buffers;
using Microsoft.Extensions.Options;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Threading.Channels;

namespace Secs4Net;

public interface ISecsGem
{
    ushort DeviceId { get; }

    /// <summary>
    /// Get primary messages from async-stream
    /// </summary>
    /// <param name="cancellation"></param>
    IAsyncEnumerable<PrimaryMessageWrapper> GetPrimaryMessageAsync(CancellationToken cancellation = default);

    /// <summary>
    /// Send a message to device asynchronously and get reply message.
    /// </summary>
    /// <param name="message">primary message</param>
    /// <returns>Secondary message, or null if <paramref name="message" />'s <see cref="SecsMessage.ReplyExpected"/> is <see langword="false" /> </returns>
    Task<SecsMessage> SendAsync(SecsMessage message, CancellationToken cancellation = default);
}

public sealed class SecsGem : ISecsGem, IDisposable
{
    private const int DisposalNotStarted = 0;
    private const int DisposalComplete = 1;
    private int _disposeStage;
    private readonly ISecsGemLogger _logger;
    private readonly ISecsConnection _hsmsConnector;

    public ushort DeviceId { get; }
    public int T3 { get; }

    private readonly Channel<PrimaryMessageWrapper> _primaryMessageChannel = Channel
        .CreateUnbounded<PrimaryMessageWrapper>(new UnboundedChannelOptions
        {
            SingleReader = false,
            SingleWriter = true,
            AllowSynchronousContinuations = false,
        });

    private sealed record PendingTransaction(
        MessageHeader SentHeader, CancellationToken LinkToken, string? MessageName, Action? ReplyMatched)
    {
        public TaskCompletionSource<SecsMessage> Completion { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public CancellationTokenRegistration CancelOn(CancellationToken token)
            => token.UnsafeRegister(Cancel, Completion);

        public Timer StartTimer(int milliseconds)
            => new(Expire, Completion, milliseconds, Timeout.Infinite);

        private static void Cancel(object? state, CancellationToken token)
        {
            var completion = (TaskCompletionSource<SecsMessage>)state!;
            completion.TrySetCanceled(token);
        }

        private static void Expire(object? state)
        {
            var completion = (TaskCompletionSource<SecsMessage>)state!;
            completion.TrySetException(new TimeoutException());
        }
    }

    private readonly ConcurrentDictionary<int, PendingTransaction> _replyExpectedMessages = new();
    private readonly CancellationTokenSource _lifetime = new();
    private readonly CancellationToken _stopping;
    private int _recentlyMaxEncodedByteLength;

    private readonly record struct SentDataMessage(SecsMessage Reply, long ReceiveSequenceBeforeFinalWrite);

    public SecsGem(IOptions<SecsGemOptions> secsGemOptions, ISecsConnection hsmsConnector, ISecsGemLogger logger)
    {
        var options = secsGemOptions.Value;
        DeviceId = options.DeviceId;
        T3 = options.T3;
        _recentlyMaxEncodedByteLength = options.EncodeBufferInitialSize;

        _hsmsConnector = hsmsConnector;
        _logger = logger;

        _stopping = _lifetime.Token;
        Task.Run(async () =>
        {
            try
            {
                await foreach (var message in _hsmsConnector.GetDataMessages(_stopping).ConfigureAwait(false))
                {
                    await ProcessDataMessageAsync(message, _stopping).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (_stopping.IsCancellationRequested)
            {
            }
            finally
            {
                _primaryMessageChannel.Writer.TryComplete();
            }
        });
    }

    /// <summary>
    /// Optional admission check for Stream 9, including automatic S9F1. Runs under the
    /// connection send lock immediately before writing. Must not block or mutate the message.
    /// Returning false cancels the send without closing the connection.
    /// </summary>
    public Func<SecsMessage, bool>? CanWriteStream9 { get; init; }

    private Action? GetWriteCheck(SecsMessage message)
    {
        if (message.S != 9 || CanWriteStream9 is null)
        {
            return null;
        }

        return () =>
        {
            if (!CanWriteStream9(message))
            {
                throw new OperationCanceledException("Stream 9 send suppressed before writing.");
            }
        };
    }

    internal async Task<SecsMessage> SendDataMessageAsync(
        SecsMessage message,
        int id,
        CancellationToken cancellation,
        CancellationToken linkToken,
        Action? replyMatched = null)
    {
        var sent = await SendDataMessageCoreAsync(message, id, cancellation, linkToken, replyMatched).ConfigureAwait(false);
        return sent.Reply;
    }

    internal async Task<long> SendReplyMessageAsync(
        SecsMessage message,
        int id,
        CancellationToken cancellation,
        CancellationToken linkToken)
    {
        var sent = await SendDataMessageCoreAsync(message, id, cancellation, linkToken).ConfigureAwait(false);
        return sent.ReceiveSequenceBeforeFinalWrite;
    }

    private async Task<SentDataMessage> SendDataMessageCoreAsync(
        SecsMessage message,
        int id,
        CancellationToken cancellation,
        CancellationToken linkToken,
        Action? replyMatched = null)
    {
        linkToken.ThrowIfCancellationRequested();
        cancellation.ThrowIfCancellationRequested();
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposeStage) == DisposalComplete, this);

        PendingTransaction? pending = null;
        CancellationTokenRegistration lost = default, cancelled = default, stopped = default;
        long receiveSequenceBeforeFinalWrite;
        try
        {
            using (var buffer = new ArrayPoolBufferWriter<byte>(initialCapacity: _recentlyMaxEncodedByteLength))
            {
                EncodeMessage(message, id, DeviceId, buffer);
                var sentHeader = MemoryMarshal.Read<MessageHeader>(buffer.WrittenSpan[sizeof(int)..]);
                if (sentHeader.ReplyExpected)
                {
                    var transaction = new PendingTransaction(sentHeader, linkToken, message.Name, replyMatched);
                    lost = transaction.CancelOn(linkToken);
                    cancelled = transaction.CancelOn(cancellation);
                    stopped = transaction.CancelOn(_stopping);
                    if (!_replyExpectedMessages.TryAdd(id, transaction))
                    {
                        throw new SecsException($"Transaction 0x{id:X8} is already open.");
                    }

                    pending = transaction;
                    _stopping.ThrowIfCancellationRequested();
                }

                try
                {
                    var beforeWrite = GetWriteCheck(message);
                    receiveSequenceBeforeFinalWrite = await _hsmsConnector
                        .SendOnLinkAsync(buffer.WrittenMemory, linkToken, cancellation, beforeWrite)
                        .ConfigureAwait(false);
                }
                catch when (pending is not null)
                {
                    // A peer can have received the entire primary before the local write completes.
                    if (pending.Completion.TrySetCanceled() || pending.Completion.Task.IsCanceled)
                    {
                        throw;
                    }

                    var matchedReply = await pending.Completion.Task.ConfigureAwait(false);
                    return new SentDataMessage(matchedReply, 0);
                }
                if (buffer.WrittenCount > _recentlyMaxEncodedByteLength)
                {
                    _recentlyMaxEncodedByteLength = buffer.WrittenCount;
                }
            }

            // E37 §9.4.1.2: start T3 after the write. All outcomes compete for the same
            // completion, so cancellation cannot overtake a reply awaiting its continuation.
            using var timer = pending?.StartTimer(T3);
            try
            {
                _logger.MessageOut(message, id);
            }
            catch (Exception ex)
            {
                Trace.TraceError($"MessageOut failed after sending 0x{id:X8}: {ex}");
            }

            if (pending is null)
            {
                return new SentDataMessage(null!, receiveSequenceBeforeFinalWrite);
            }

            try
            {
                var reply = await pending.Completion.Task.ConfigureAwait(false);
                return new SentDataMessage(reply, receiveSequenceBeforeFinalWrite);
            }
            catch (TaskCanceledException ex)
            {
                throw new OperationCanceledException(ex.CancellationToken);
            }
            catch (TimeoutException)
            {
                _logger.Error($"T3 Timeout[id=0x{id:X8}]: {T3 / 1000} sec.");
                throw new SecsTransactionTimeoutException(message, pending.SentHeader, Resources.T3Timeout);
            }
        }
        finally
        {
            // E37 §8.2.6.8: the peer can independently use the same System Bytes.
            if (pending is not null)
            {
                _replyExpectedMessages.TryRemove(id, out _);
            }

            lost.Dispose();
            cancelled.Dispose();
            stopped.Dispose();
        }
    }

    public async Task<SecsMessage> SendAsync(SecsMessage message, CancellationToken cancellation = default)
    {
        if (!_hsmsConnector.TryGetSelectedLinkToken(out var linkToken))
        {
            throw new SecsException("Device is not selected");
        }

        try
        {
            return await SendDataMessageAsync(message, MessageIdGenerator.NewId(), cancellation, linkToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException ex) when (ex.CancellationToken == linkToken)
        {
            throw new SocketException((int)SocketError.ConnectionReset);
        }
    }

    /// <summary>
    /// Sends a message only on the HSMS connection identified by <paramref name="linkToken"/>.
    /// If that connection has closed or is no longer active, the send is rejected without writing
    /// to any replacement connection (SEMI E37 §§6.5, 8.2.6.8, 9.4.1).
    /// For a W=1 transaction, <paramref name="replyMatched"/> signals a matched reply
    /// (including an abort or Stream 9 error) before the next primary can be published.
    /// It runs on the receive loop and must not block or depend on the send continuation.
    /// </summary>
    public Task<SecsMessage> SendOnLinkAsync(
        SecsMessage message,
        CancellationToken linkToken,
        CancellationToken cancellation = default,
        Action? replyMatched = null)
    {
        if (!linkToken.CanBeCanceled)
        {
            throw new ArgumentException(
                "A link token from HsmsConnection.LinkToken or a received SecsMessage.LinkToken is required.",
                nameof(linkToken));
        }

        return SendDataMessageAsync(message, MessageIdGenerator.NewId(), cancellation, linkToken, replyMatched);
    }

    public IAsyncEnumerable<PrimaryMessageWrapper> GetPrimaryMessageAsync(CancellationToken cancellation = default)
        => _primaryMessageChannel.Reader.ReadAllAsync(cancellation);

    private async Task ProcessDataMessageAsync(DecodedMessage received, CancellationToken cancellation)
    {
        var header = received.Header;
        var msg = new SecsMessage(header.S, header.F, header.ReplyExpected)
        {
            ReceivedHeader = header,
            ReceivedMessageLength = received.MessageLength,
            ReceiveSequence = received.ReceiveSequence,
            LinkToken = received.LinkToken,
            SecsItem = received.RootItem,
        };

        var delivered = false;
        try
        {
            _logger.MessageIn(msg, header.Id);
            // SEMI E37.1 §8.1: an unrecognized Device ID is not a bad header; it is answered with S9F1
            // (SEMI E5 §10.13). An S9F1 is never answered with another one, and only on the originating link.
            if (header.DeviceId != DeviceId && !IsUnrecognizedDeviceIdError(header))
            {
                _logger.Warning("Received Unrecognized Device Id Message");
                ReadOnlySpan<byte> headerBytes = header;
                using var s9f1 = new SecsMessage(9, 1, replyExpected: false)
                {
                    Name = "Unrecognized Device Id",
                    SecsItem = Item.B([.. headerBytes]),
                };
                try
                {
                    await SendDataMessageAsync(s9f1, MessageIdGenerator.NewId(), cancellation, received.LinkToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    // The link closed, the stack stopped or the application suppressed this notice.
                }
                return;
            }

            if (header.S != 9 && header.F % 2 != 0)
            {
                var wrapper = new PrimaryMessageWrapper(this, msg, header.Id);
                await _primaryMessageChannel.Writer.WriteAsync(wrapper, cancellation).ConfigureAwait(false);
                delivered = true;
                return;
            }

            var pending = MatchReply(received);
            if (pending is null)
            {
                _logger.Warning($"Unmatched S{header.S}F{header.F} [0x{header.Id:X8}].");
                return;
            }

            msg.Name = pending.MessageName;
            delivered = HandleReplyMessage(pending.Completion, msg);
            if (delivered)
            {
                pending.ReplyMatched?.Invoke();
            }
        }
        catch (OperationCanceledException) when (received.LinkToken.IsCancellationRequested)
        {
            return;
        }
        catch (Exception ex)
        {
            if (cancellation.IsCancellationRequested)
            {
                return;
            }
            _logger.Error("Unhandled exception occurred when processing data message", msg, ex);
        }
        finally
        {
            if (!delivered)
            {
                msg.Dispose();
            }
        }
    }

    private PendingTransaction? MatchReply(DecodedMessage received)
    {
        var header = received.Header;
        if (header.ReplyExpected)
        {
            return null;
        }

        if (header.S == 9 && header.F != 0)
        {
            return MatchStream9Error(received);
        }

        // SEMI E37 §9.4.1: match the originating session, stream, function and System Bytes.
        if (!_replyExpectedMessages.TryGetValue(header.Id, out var pending) || pending.LinkToken != received.LinkToken)
        {
            return null;
        }

        var sent = pending.SentHeader;
        var sameSessionAndStream = header.DeviceId == sent.DeviceId && header.S == sent.S;
        var isReplyOrAbort = header.F == sent.F + 1 || header.F == 0;
        return sameSessionAndStream && isReplyOrAbort ? pending : null;
    }

    private PendingTransaction? MatchStream9Error(DecodedMessage received)
    {
        // SEMI E37 §9.4.2.1 and E5 §10.13: MHEAD/SHEAD identifies the transaction, not the outer header.
        if (received.Header.F is not (1 or 3 or 5 or 7 or 9 or 11) ||
            received.RootItem is not { Format: SecsFormat.Binary, Count: 10 } item)
        {
            return null;
        }

        var reference = item.GetMemory<byte>().Span;
        var id = BinaryPrimitives.ReadInt32BigEndian(reference[6..]);
        if (!_replyExpectedMessages.TryGetValue(id, out var pending) || pending.LinkToken != received.LinkToken)
        {
            return null;
        }

        var sent = pending.SentHeader;
        return reference.SequenceEqual(sent) ? pending : null;
    }

    private static bool IsUnrecognizedDeviceIdError(MessageHeader header)
        => header.S == 9 && header.F == 1;

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposeStage, DisposalComplete) != DisposalNotStarted)
        {
            throw new ObjectDisposedException(nameof(SecsGem));
        }

        // A concurrent sender can still link the captured token. The source owns no timer or wait handle.
        _lifetime.Cancel();
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static MessageHeader CreateHeader(SecsMessage msg, int id, ushort deviceId)
    {
        return new MessageHeader
        {
            DeviceId = deviceId,
            ReplyExpected = msg.ReplyExpected,
            S = msg.S,
            F = msg.F,
            MessageType = MessageType.DataMessage,
            Id = id
        };
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static void EncodeMessage(SecsMessage msg, int id, ushort deviceId, ArrayPoolBufferWriter<byte> buffer)
    {
        var header = CreateHeader(msg, id, deviceId);
        buffer.GetSpan(14);
        // reserve 4 byte for total length
        buffer.Advance(sizeof(int));
        buffer.Write(header);
        msg.SecsItem?.EncodeTo(buffer);

        var lengthBytes = MemoryMarshal.CreateSpan(ref MemoryMarshal.GetReference(buffer.WrittenSpan), 4);
        BinaryPrimitives.WriteInt32BigEndian(lengthBytes, buffer.WrittenCount - sizeof(int));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool HandleReplyMessage(TaskCompletionSource<SecsMessage> source, SecsMessage secondaryMessage)
    {
        if (secondaryMessage.F == 0)
        {
            return source.TrySetException(new SecsException(secondaryMessage, Resources.SxF0));
        }

        if (secondaryMessage.S != 9)
        {
            return source.TrySetResult(secondaryMessage);
        }

        var error = secondaryMessage.F switch
        {
            1 => Resources.S9F1,
            3 => Resources.S9F3,
            5 => Resources.S9F5,
            7 => Resources.S9F7,
            9 => Resources.S9F9,
            11 => Resources.S9F11,
            _ => Resources.S9Fy,
        };
        return source.TrySetException(new SecsException(secondaryMessage, error));
    }
}
