using System;
using System.Collections.Generic;
using System.IO.Pipelines;
using System.Net;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;

namespace Secs4Net;

public sealed class PipeConnection : ISecsConnection
{
    private readonly SemaphoreSlim _sendLock = new(initialCount: 1);
    private readonly PipeDecoder _decoder;
    private readonly PipeWriter _output;
    private readonly CancellationTokenSource _link = new();
    private long _receiveSequence;

    public CancellationToken LinkToken => _link.Token;

    public PipeConnection(PipeReader decoderReader, PipeWriter decoderInput)
    {
        _decoder = new PipeDecoder(decoderReader, 5000);
        _output = decoderInput;
    }

    public void Start(CancellationToken cancellation) { }

    bool ISecsConnection.TryGetSelectedLinkToken(out CancellationToken linkToken)
    {
        linkToken = LinkToken;
        return !linkToken.IsCancellationRequested;
    }

    async Task<long> ISecsConnection.SendOnLinkAsync(ReadOnlyMemory<byte> source, CancellationToken linkToken, CancellationToken cancellation, Action? beforeWrite)
    {
        if (linkToken != LinkToken)
        {
            throw new SecsException("Wrong pipe link.");
        }

        linkToken.ThrowIfCancellationRequested();
        await _sendLock.WaitAsync(cancellation).ConfigureAwait(false);
        try
        {
            beforeWrite?.Invoke();

            var receiveSequenceBeforeWrite = Interlocked.Read(ref _receiveSequence);
            _ = await _output.WriteAsync(source, cancellation).ConfigureAwait(false);
            return receiveSequenceBeforeWrite;
        }
        finally
        {
            _sendLock.Release();
        }
    }

    async IAsyncEnumerable<DecodedMessage> ISecsConnection.GetDataMessages([EnumeratorCancellation] CancellationToken cancellation)
    {
        while (await _decoder.ReadMessageAsync(cancellation).ConfigureAwait(false) is { } message)
        {
            var receiveSequence = Interlocked.Increment(ref _receiveSequence);
            yield return message with { LinkToken = LinkToken, ReceiveSequence = receiveSequence };
        }
    }

    bool ISecsConnection.LinkTestEnabled { get; set; }
    public ConnectionState State { get; } = ConnectionState.Selected;
    bool ISecsConnection.IsActive { get; }
    IPAddress ISecsConnection.IpAddress { get; } = IPAddress.Any;
    int ISecsConnection.Port { get; }
    string ISecsConnection.DeviceIpAddress { get; } = string.Empty;
    void ISecsConnection.Reconnect() => _link.Cancel();
    event EventHandler<ConnectionState>? ISecsConnection.ConnectionChanged { add { } remove { } }
}
