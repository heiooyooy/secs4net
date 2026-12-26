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

    private readonly ConcurrentDictionary<int, (string? messageName, TaskCompletionSource<SecsMessage> completeSource)> _replyExpectedMessages = new();
    private readonly CancellationTokenSource _cancellationSourceForDataMessageProcessing = new();
    private int _recentlyMaxEncodedByteLength;

    public SecsGem(IOptions<SecsGemOptions> secsGemOptions, ISecsConnection hsmsConnector, ISecsGemLogger logger)
    {
        var options = secsGemOptions.Value;
        DeviceId = options.DeviceId;
        T3 = options.T3;
        _recentlyMaxEncodedByteLength = options.EncodeBufferInitialSize;

        _hsmsConnector = hsmsConnector;
        _logger = logger;

        Task.Run(async () =>
        {
            var cancellationToken = _cancellationSourceForDataMessageProcessing.Token;
            await foreach (var message in _hsmsConnector.GetDataMessages(cancellationToken).WithCancellation(cancellationToken).ConfigureAwait(false))
            {
                await ProcessDataMessageAsync(message, cancellationToken).ConfigureAwait(continueOnCapturedContext: false);
            }
        });
    }

    internal async Task<SecsMessage> SendDataMessageAsync(
        SecsMessage message,
        int id,
        CancellationToken cancellation,
        CancellationToken linkToken = default)
    {
        var isLinkScoped = linkToken.CanBeCanceled;
        if (isLinkScoped)
        {
            linkToken.ThrowIfCancellationRequested();
        }
        else if (_hsmsConnector.State != ConnectionState.Selected)
        {
            throw new SecsException("Device is not selected");
        }

        cancellation.ThrowIfCancellationRequested();

        var token = new TaskCompletionSource<SecsMessage>();
        if (message.ReplyExpected)
        {
            _replyExpectedMessages[id] = (message.Name, token);
        }

        try
        {
            using (var buffer = new ArrayPoolBufferWriter<byte>(initialCapacity: _recentlyMaxEncodedByteLength))
            {
                EncodeMessage(message, id, DeviceId, buffer);
                if (isLinkScoped)
                {
                    await _hsmsConnector.SendOnLinkAsync(buffer.WrittenMemory, linkToken, cancellation).ConfigureAwait(false);
                }
                else
                {
                    await _hsmsConnector.SendAsync(buffer.WrittenMemory, cancellation).ConfigureAwait(false);
                }

                if (buffer.WrittenCount > _recentlyMaxEncodedByteLength)
                {
                    _recentlyMaxEncodedByteLength = buffer.WrittenCount;
                }
            }

            _logger.MessageOut(message, id);

            if (!message.ReplyExpected)
            {
                return null!;
            }

            if (isLinkScoped)
            {
                using var linked = CancellationTokenSource.CreateLinkedTokenSource(linkToken, cancellation);
                try
                {
                    return await token.Task.WaitAsync(TimeSpan.FromMilliseconds(T3), linked.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (linkToken.IsCancellationRequested)
                {
                    throw new OperationCanceledException(linkToken);
                }
                catch (OperationCanceledException) when (cancellation.IsCancellationRequested)
                {
                    throw new OperationCanceledException(cancellation);
                }
            }

            return await token.Task.WaitAsync(TimeSpan.FromMilliseconds(T3), cancellation).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            _logger.Error($"T3 Timeout[id=0x{id:X8}]: {T3 / 1000} sec.");
            throw new SecsTransactionTimeoutException(message, CreateHeader(message, id, DeviceId), Resources.T3Timeout);
        }
        finally
        {
            _replyExpectedMessages.TryRemove(id, out _);
        }
    }

    public Task<SecsMessage> SendAsync(SecsMessage message, CancellationToken cancellation = default)
        => SendDataMessageAsync(message, MessageIdGenerator.NewId(), cancellation);

    /// <summary>
    /// Sends a message only on the HSMS connection identified by <paramref name="linkToken"/>.
    /// If that connection has closed or is no longer active, the send is rejected without writing
    /// to any replacement connection (SEMI E37 §§6.5, 8.2.6.8, 9.4.1).
    /// </summary>
    public Task<SecsMessage> SendOnLinkAsync(
        SecsMessage message,
        CancellationToken linkToken,
        CancellationToken cancellation = default)
    {
        if (!linkToken.CanBeCanceled)
        {
            throw new ArgumentException(
                "A link token from HsmsConnection.LinkToken or a received SecsMessage.LinkToken is required.",
                nameof(linkToken));
        }

        return SendDataMessageAsync(message, MessageIdGenerator.NewId(), cancellation, linkToken);
    }

    public IAsyncEnumerable<PrimaryMessageWrapper> GetPrimaryMessageAsync(CancellationToken cancellation = default)
        => _primaryMessageChannel.Reader.ReadAllAsync(cancellation);

    private async Task ProcessDataMessageAsync(DecodedMessage received, CancellationToken cancellation)
    {
        var header = received.Header;
        var rootItem = received.RootItem;
        var msg = new SecsMessage(header.S, header.F, header.ReplyExpected)
        {
            ReceivedHeader = header,
            LinkToken = received.LinkToken,
            SecsItem = rootItem,
        };

        try
        {
            // SEMI E37.1 §8.1: an unrecognized Device ID is not a bad header; it is answered with S9F1
            // (SEMI E5 §10.13). An S9F1 is never answered with another one, and only on the originating link.
            if (header.DeviceId != DeviceId && !IsUnrecognizedDeviceIdError(header))
            {
                _logger.MessageIn(msg, header.Id);
                _logger.Warning("Received Unrecognized Device Id Message");
                ReadOnlySpan<byte> headerBytes = header;
                using var s9f1 = new SecsMessage(9, 1, replyExpected: false)
                {
                    Name = "Unrecognized Device Id",
                    SecsItem = Item.B([.. headerBytes]),
                };
                await SendDataMessageAsync(s9f1, MessageIdGenerator.NewId(), cancellation, received.LinkToken).ConfigureAwait(false);
                return;
            }

            var id = header.Id;
            if (header.F % 2 != 0)
            {
                if (header.S != 9)
                {
                    //Primary message
                    _logger.MessageIn(msg, header.Id);
                    await _primaryMessageChannel.Writer.WriteAsync(new PrimaryMessageWrapper(this, msg, id), cancellation).ConfigureAwait(false);
                    return;
                }
                // Error message
                if (rootItem is { Format: not (SecsFormat.List or SecsFormat.ASCII or SecsFormat.JIS8) } dataItem
                    && dataItem.GetMemory<byte>() is { Length: >= 10 } headerBytes)
                {
                    id = BinaryPrimitives.ReadInt32BigEndian(headerBytes.Span.Slice(6, 4));
                }
                else
                {
                    _logger.Warning("Received S9Fy message without primary message's header bytes.");
                }
            }

            // Secondary message
            _logger.MessageIn(msg, id);
            if (_replyExpectedMessages.TryGetValue(id, out var token))
            {
                msg.Name = token.messageName;
                HandleReplyMessage(token.completeSource, msg);
            }
            else
            {
                _logger.Warning($"Received unexpected secondary message[0x{id:X8}]. Maybe T3 timeout.");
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
    }

    private static bool IsUnrecognizedDeviceIdError(MessageHeader header)
        => header.S == 9 && header.F == 1;

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposeStage, DisposalComplete) != DisposalNotStarted)
        {
            throw new ObjectDisposedException(nameof(SecsGem));
        }

        _cancellationSourceForDataMessageProcessing.Cancel();
        _cancellationSourceForDataMessageProcessing.Dispose();
        _replyExpectedMessages.Clear();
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
    private static void HandleReplyMessage(TaskCompletionSource<SecsMessage> source, SecsMessage secondaryMessage)
    {
        if (secondaryMessage.F == 0)
        {
            source.TrySetException(new SecsException(secondaryMessage, Resources.SxF0));
            return;
        }

        if (secondaryMessage.S == 9)
        {
            switch (secondaryMessage.F)
            {
                case 1:
                    source.TrySetException(new SecsException(secondaryMessage, Resources.S9F1));
                    break;
                case 3:
                    source.TrySetException(new SecsException(secondaryMessage, Resources.S9F3));
                    break;
                case 5:
                    source.TrySetException(new SecsException(secondaryMessage, Resources.S9F5));
                    break;
                case 7:
                    source.TrySetException(new SecsException(secondaryMessage, Resources.S9F7));
                    break;
                case 9:
                    source.TrySetException(new SecsException(secondaryMessage, Resources.S9F9));
                    break;
                case 11:
                    source.TrySetException(new SecsException(secondaryMessage, Resources.S9F11));
                    break;
                case 13:
                    source.TrySetException(new SecsException(secondaryMessage, Resources.S9F13));
                    break;
                default:
                    source.TrySetException(new SecsException(secondaryMessage, Resources.S9Fy));
                    break;
            }
            return;
        }

        source.TrySetResult(secondaryMessage);
    }
}
