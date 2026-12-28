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

    async Task ISecsConnection.SendOnLinkAsync(ReadOnlyMemory<byte> source, CancellationToken linkToken, CancellationToken cancellation, Action? beforeWrite)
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

            _ = await _output.WriteAsync(source, cancellation).ConfigureAwait(false);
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
            yield return message with { LinkToken = LinkToken };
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
