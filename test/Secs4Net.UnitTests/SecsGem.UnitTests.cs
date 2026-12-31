using CommunityToolkit.HighPerformance.Buffers;
using FluentAssertions;
using Microsoft.Extensions.Options;
using NSubstitute;
using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.IO.Pipelines;
using System.Linq;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace Secs4Net.UnitTests;

public class SecsGemUnitTests
{
    private readonly PipeWriter _toActive;
    private readonly PipeConnection _pipeConnection1;
    private readonly PipeConnection _pipeConnection2;
    private static readonly IOptions<SecsGemOptions> OptionsActive = Options.Create(new SecsGemOptions
    {
        IsActive = true,
        DeviceId = 0,
        T3 = 60000,
    });

    private static readonly IOptions<SecsGemOptions> OptionsPassive = Options.Create(new SecsGemOptions
    {
        IsActive = false,
        DeviceId = 0,
        T3 = 60000,
    });

    public SecsGemUnitTests()
    {
        var pipe1 = new Pipe(new PipeOptions(useSynchronizationContext: false));
        var pipe2 = new Pipe(new PipeOptions(useSynchronizationContext: false));
        _toActive = pipe1.Writer;
        _pipeConnection1 = new PipeConnection(decoderReader: pipe1.Reader, decoderInput: pipe2.Writer);
        _pipeConnection2 = new PipeConnection(decoderReader: pipe2.Reader, decoderInput: pipe1.Writer);
    }

    [Fact]
    public async Task SecsGem_SendAsync_And_Return_Secondary_Message()
    {
        var options = Options.Create(new SecsGemOptions
        {
            SocketReceiveBufferSize = 32,
            DeviceId = 0,
        });
        using var secsGem1 = new SecsGem(options, _pipeConnection1, Substitute.For<ISecsGemLogger>());
        var logger = Substitute.For<ISecsGemLogger>();
        logger.When(x => x.MessageOut(Arg.Any<SecsMessage>(), Arg.Any<int>()))
            .Do(_ => throw new InvalidOperationException("Log failed"));
        using var secsGem2 = new SecsGem(options, _pipeConnection2, logger);

        var ping = new SecsMessage(s: 1, f: 13)
        {
            SecsItem = A("Ping"),
        };

        var pong = new SecsMessage(s: 1, f: 14, replyExpected: false)
        {
            SecsItem = A("Pong"),
        };

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var sending = secsGem1.SendAsync(ping, cts.Token);
        var msg = await secsGem2.GetPrimaryMessageAsync(cts.Token).FirstAsync(cts.Token);
        msg.PrimaryMessage.Should().BeEquivalentTo(ping);
        Assert.True(await msg.TryReplyAsync(pong, cts.Token));
        Assert.Same(pong, msg.SecondaryMessage);
        Assert.False(await msg.TryReplyAsync(pong, cts.Token));

        using var reply = await sending;
        reply.Should().NotBeNull().And.BeEquivalentTo(pong);
    }

    [Fact]
    public async Task SecsGem_SendAsync_With_Different_Device_Id()
    {
        var options1 = Options.Create(new SecsGemOptions
        {
            SocketReceiveBufferSize = 32,
            DeviceId = 0,
        });
        var options2 = Options.Create(new SecsGemOptions
        {
            SocketReceiveBufferSize = 32,
            DeviceId = 1,
        });
        using var secsGem1 = new SecsGem(options1, _pipeConnection1, Substitute.For<ISecsGemLogger>());
        using var secsGem2 = new SecsGem(options2, _pipeConnection2, Substitute.For<ISecsGemLogger>());

        var ping = new SecsMessage(s: 1, f: 13)
        {
            SecsItem = A("Ping"),
        };

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        Func<Task> sendAsync = () => secsGem1.SendAsync(ping, cts.Token);
        var error = await sendAsync.Should().ThrowAsync<SecsException>().WithMessage(Resources.S9F1);
        using var reply = error.Which.SecsMessage;
        Assert.Equal(1, reply!.ReceivedHeader!.Value.DeviceId);
        Assert.Equal(SecsFormat.Binary, reply.SecsItem!.Format);
        Assert.Equal(10, reply.SecsItem.Count);
    }

    [Fact]
    public async Task SecsGem_SendAsync_With_T3_Timeout()
    {
        var options1 = Options.Create(new SecsGemOptions
        {
            SocketReceiveBufferSize = 32,
            DeviceId = 0,
            T3 = 500,
        });
        using var secsGem1 = new SecsGem(options1, _pipeConnection1, Substitute.For<ISecsGemLogger>());
        using var ping = new SecsMessage(1, 13) { SecsItem = A("Ping") };
        Func<Task> sendAsync = () => secsGem1.SendAsync(ping);
        var error = await sendAsync.Should().ThrowAsync<SecsTransactionTimeoutException>().WithMessage(Resources.T3Timeout);
        Assert.Same(ping, error.Which.SecsMessage);
        Assert.Equal(ping.F, error.Which.Header.F);
        Assert.True(error.Which.Header.ReplyExpected);
    }

    [Fact]
    public async Task UnmatchedRepliesAndErrorsLeaveTheTransactionOpen()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        using var gem = new SecsGem(OptionsActive, _pipeConnection1, Substitute.For<ISecsGemLogger>());
        ISecsConnection peer = _pipeConnection2;
        await using var frames = peer.GetDataMessages(cts.Token).GetAsyncEnumerator();
        using var request = new SecsMessage(6, 11);
        var sending = gem.SendAsync(request, cts.Token);
        Assert.True(await frames.MoveNextAsync());
        var sent = frames.Current.Header;
        var id = sent.Id;
        byte[] mhead = [.. sent];
        var wrongHeader = mhead.ToArray();
        wrongHeader[3] = 1;

        async Task SendFrame(SecsMessage message, ushort deviceId = 0)
        {
            using var buffer = new ArrayPoolBufferWriter<byte>();
            SecsGem.EncodeMessage(message, id, deviceId, buffer);
            await _toActive.WriteAsync(buffer.WrittenMemory, cts.Token);
        }

        await SendFrame(new SecsMessage(5, 12, false));
        await SendFrame(new SecsMessage(6, 14, false));
        await SendFrame(new SecsMessage(6, 12, true));
        await SendFrame(new SecsMessage(9, 5, false) { SecsItem = B(wrongHeader) });
        await SendFrame(new SecsMessage(9, 1, false) { SecsItem = B(wrongHeader) }, deviceId: 1);
        await SendFrame(new SecsMessage(9, 3, false) { SecsItem = B(mhead) }, deviceId: 1);
        await SendFrame(new SecsMessage(9, 13, false) { SecsItem = L(A("S6F12"), A("ID")) });
        await SendFrame(new SecsMessage(6, 12, false) { SecsItem = B(0) });

        Assert.True(await frames.MoveNextAsync());
        var error = frames.Current.Header;
        Assert.Equal(9, error.S);
        Assert.Equal(1, error.F);
        Assert.False(error.ReplyExpected);
        Assert.NotEqual(id, error.Id);
        using var body = frames.Current.RootItem;
        var rejected = new MessageHeader { DeviceId = 1, S = 9, F = 3, Id = id };
        byte[] expectedMhead = [.. rejected];
        Assert.Equal(expectedMhead, body!.GetMemory<byte>().ToArray());

        using var reply = await sending;
        Assert.Equal(6, reply.S);
        Assert.Equal(12, reply.F);
        Assert.False(reply.ReplyExpected);
        Assert.Equal(0, reply.SecsItem!.FirstValue<byte>());
    }

    [Fact]
    public async Task ConcurrentTransactionsAcceptRepliesInReverseOrder()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        using var gem = new SecsGem(OptionsActive, _pipeConnection1, Substitute.For<ISecsGemLogger>());
        using var peer = new SecsGem(OptionsPassive, _pipeConnection2, Substitute.For<ISecsGemLogger>());
        await using var incoming = peer.GetPrimaryMessageAsync(cts.Token).GetAsyncEnumerator();
        var first = gem.SendAsync(new SecsMessage(1, 1), cts.Token);
        var second = gem.SendAsync(new SecsMessage(1, 1), cts.Token);
        Assert.True(await incoming.MoveNextAsync());
        var firstRequest = incoming.Current;
        Assert.True(await incoming.MoveNextAsync());
        var secondRequest = incoming.Current;

        await secondRequest.TryReplyAsync(new SecsMessage(1, 2) { SecsItem = A("second") }, cts.Token);
        using var secondReply = await second;
        Assert.Equal("second", secondReply.SecsItem!.GetString());
        await firstRequest.TryReplyAsync(new SecsMessage(1, 2) { SecsItem = A("first") }, cts.Token);
        using var firstReply = await first;
        Assert.Equal("first", firstReply.SecsItem!.GetString());
    }

    [Fact]
    public async Task AbortAndReferencedStream9ErrorEndTheirTransactions()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        using var gem = new SecsGem(OptionsActive, _pipeConnection1, Substitute.For<ISecsGemLogger>());
        using var peer = new SecsGem(OptionsPassive, _pipeConnection2, Substitute.For<ISecsGemLogger>());
        await using var incoming = peer.GetPrimaryMessageAsync(cts.Token).GetAsyncEnumerator();
        var aborted = gem.SendAsync(new SecsMessage(1, 1), cts.Token);
        Assert.True(await incoming.MoveNextAsync());
        await incoming.Current.TryReplyAsync(new SecsMessage(1, 0), cts.Token);
        var abort = await Assert.ThrowsAsync<SecsException>(() => aborted);
        Assert.Equal(Resources.SxF0, abort.Message);

        var rejected = gem.SendAsync(new SecsMessage(1, 1), cts.Token);
        Assert.True(await incoming.MoveNextAsync());
        var header = incoming.Current.PrimaryMessage.ReceivedHeader!.Value;
        var error = new SecsMessage(9, 9, false) { SecsItem = B([.. header]) };
        await incoming.Current.TryReplyAsync(error, cts.Token);
        var failure = await Assert.ThrowsAsync<SecsException>(() => rejected);
        Assert.Equal(Resources.S9F9, failure.Message);
    }

    [Fact]
    public async Task LinkClosureEndsBothKindsOfPendingSendBeforeT3()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        using var gem = new SecsGem(OptionsActive, _pipeConnection1, Substitute.For<ISecsGemLogger>());
        using var peer = new SecsGem(OptionsPassive, _pipeConnection2, Substitute.For<ISecsGemLogger>());
        await using var incoming = peer.GetPrimaryMessageAsync(cts.Token).GetAsyncEnumerator();
        var link = _pipeConnection1.LinkToken;
        var ordinary = gem.SendAsync(new SecsMessage(1, 1), cts.Token);
        var scoped = gem.SendOnLinkAsync(new SecsMessage(1, 1), link, cts.Token);
        Assert.True(await incoming.MoveNextAsync());
        Assert.True(await incoming.MoveNextAsync());
        ((ISecsConnection)_pipeConnection1).Reconnect();
        var reset = await Assert.ThrowsAsync<SocketException>(() => ordinary);
        Assert.Equal(SocketError.ConnectionReset, reset.SocketErrorCode);
        var cancelled = await Assert.ThrowsAsync<OperationCanceledException>(() => scoped);
        Assert.Equal(link, cancelled.CancellationToken);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task MatchedReplySurvivesImmediateCancellation(bool abort, bool closeLink)
    {
        using var budget = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        using var caller = new CancellationTokenSource();
        using var gem = new SecsGem(OptionsActive, _pipeConnection1, Substitute.For<ISecsGemLogger>());
        using var peer = new SecsGem(OptionsPassive, _pipeConnection2, Substitute.For<ISecsGemLogger>());
        ISecsConnection connection = _pipeConnection1;
        Action cancel = closeLink ? connection.Reconnect : caller.Cancel;
        using var request = new SecsMessage(6, 11);
        var sending = gem.SendOnLinkAsync(request, _pipeConnection1.LinkToken, caller.Token, cancel);
        var incoming = await peer.GetPrimaryMessageAsync(budget.Token).FirstAsync(budget.Token);
        using var primary = incoming.PrimaryMessage;
        using var answer = abort ? new SecsMessage(6, 0) : new SecsMessage(6, 12) { SecsItem = B(0) };
        Assert.True(await incoming.TryReplyAsync(answer, budget.Token));

        if (abort)
        {
            var failure = await Assert.ThrowsAsync<SecsException>(() => sending.WaitAsync(budget.Token));
            using var rejection = failure.SecsMessage;
            Assert.Equal(Resources.SxF0, failure.Message);
        }
        else
        {
            using var reply = await sending.WaitAsync(budget.Token);
            Assert.Equal(12, reply.F);
            Assert.Equal(0, reply.SecsItem!.FirstValue<byte>());
        }
    }

    [Fact]
    public async Task OnlyTheWinningReplySignalsBeforeTheFollowingPrimary()
    {
        using var budget = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        using var gem = new SecsGem(OptionsActive, _pipeConnection1, Substitute.For<ISecsGemLogger>());
        ISecsConnection peer = _pipeConnection2;
        await using var frames = peer.GetDataMessages(budget.Token).GetAsyncEnumerator();
        using var request = new SecsMessage(1, 13);
        var matched = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var sending = gem.SendOnLinkAsync(request, _pipeConnection1.LinkToken, budget.Token, matched.SetResult);
        Assert.True(await frames.MoveNextAsync());
        var id = frames.Current.Header.Id;
        await using var received = gem.GetPrimaryMessageAsync(budget.Token).GetAsyncEnumerator();

        async Task<long> SendReplyAndQuery(int systemBytes)
        {
            using var replyFrame = new ArrayPoolBufferWriter<byte>();
            using var queryFrame = new ArrayPoolBufferWriter<byte>();
            using var ack = new SecsMessage(1, 14, false) { SecsItem = L(B(0), L()) };
            using var query = new SecsMessage(1, 3);
            SecsGem.EncodeMessage(ack, systemBytes, 0, replyFrame);
            SecsGem.EncodeMessage(query, 42, 0, queryFrame);
            byte[] coalesced = [.. replyFrame.WrittenSpan, .. queryFrame.WrittenSpan];
            await _toActive.WriteAsync(coalesced, budget.Token);
            Assert.True(await received.MoveNextAsync());
            using var primary = received.Current.PrimaryMessage;
            Assert.Equal(3, primary.F);
            return primary.ReceiveSequence;
        }

        var before = await SendReplyAndQuery(id + 1);
        Assert.False(matched.Task.IsCompleted);
        var after = await SendReplyAndQuery(id);
        Assert.True(matched.Task.IsCompletedSuccessfully);
        using var reply = await sending.WaitAsync(budget.Token);
        Assert.Equal(14, reply.F);
        Assert.True(before < reply.ReceiveSequence && reply.ReceiveSequence < after);
    }

    [Fact]
    public async Task ReceivedLengthIncludesTheOriginalItemHeader()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        using var gem = new SecsGem(OptionsActive, _pipeConnection1, Substitute.For<ISecsGemLogger>());
        await using var incoming = gem.GetPrimaryMessageAsync(cts.Token).GetAsyncEnumerator();
        Assert.Null(new SecsMessage(1, 1).ReceivedMessageLength);
        byte[] frames = [
            0, 0, 0, 10, 0, 0, 0x81, 1, 0, 0, 0, 0, 0, 1,
            0, 0, 0, 13, 0, 0, 0x81, 3, 0, 0, 0, 0, 0, 2, 2, 0, 0
        ];
        await _toActive.WriteAsync(frames, cts.Token);
        Assert.True(await incoming.MoveNextAsync());
        Assert.Equal(10u, incoming.Current.PrimaryMessage.ReceivedMessageLength);
        Assert.True(await incoming.MoveNextAsync());
        Assert.Equal(13u, incoming.Current.PrimaryMessage.ReceivedMessageLength);
    }

    [Fact]
    public async Task TrySendReplyAsyncReportsDataAlreadyQueuedInConnectionChannel()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var blockerEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseBlocker = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var logger = Substitute.For<ISecsGemLogger>();
        logger.When(x => x.MessageIn(Arg.Is<SecsMessage>(m => m.S == 1 && m.F == 1), Arg.Any<int>()))
            .Do(_ =>
            {
                blockerEntered.TrySetResult();
                releaseBlocker.Task.Wait(cts.Token);
            });

        var port = GetAvailablePort();
        var options = Options.Create(new SecsGemOptions
        {
            IsActive = false,
            IpAddress = "127.0.0.1",
            Port = port,
            DeviceId = 0,
            T3 = 10000,
        });
        await using var connection = new HsmsConnection(options, logger);
        using var gem = new SecsGem(options, connection, logger);
        using var peer = new TcpClient();
        try
        {
            await SelectAsync(connection, peer, cts.Token);
            var stream = peer.GetStream();
            await using var incoming = gem.GetPrimaryMessageAsync(cts.Token).GetAsyncEnumerator();

            await stream.WriteAsync(EncodeDataFrame(new SecsMessage(1, 13), id: 1), cts.Token);
            Assert.True(await incoming.MoveNextAsync());
            var s1f13 = incoming.Current;
            Assert.Equal(1, s1f13.PrimaryMessage.ReceiveSequence);

            // S1F1 stalls SecsGem.ProcessDataMessageAsync; Linktest.req proves HsmsConnection.ReceiveAsync
            // already decoded and sequenced S1F3 into _dataMessageChannel ahead of the Linktest reply.
            byte[] linktest = [0, 0, 0, 10, 0xff, 0xff, 0, 0, 0, 5, 0, 0, 0, 99];
            byte[] batch = [
                .. EncodeDataFrame(new SecsMessage(1, 1), id: 2),
                .. EncodeDataFrame(new SecsMessage(1, 3), id: 3),
                .. linktest,
            ];
            await stream.WriteAsync(batch, cts.Token);
            await blockerEntered.Task.WaitAsync(cts.Token);
            var linktestReply = new byte[14];
            await stream.ReadExactlyAsync(linktestReply, cts.Token);
            Assert.Equal(6, linktestReply[9]);

            using var reply = new SecsMessage(1, 14, false) { SecsItem = L(B(0), L()) };
            var first = await s1f13.TrySendReplyAsync(reply, cts.Token);
            Assert.True(first.Sent);
            Assert.Equal(3, first.ReceiveSequenceBeforeFinalWrite);

            var duplicate = await s1f13.TrySendReplyAsync(reply, cts.Token);
            Assert.False(duplicate.Sent);
            Assert.Equal(0, duplicate.ReceiveSequenceBeforeFinalWrite);

            releaseBlocker.TrySetResult();
            Assert.True(await incoming.MoveNextAsync());
            Assert.Equal(2, incoming.Current.PrimaryMessage.ReceiveSequence);
            Assert.True(await incoming.MoveNextAsync());
            Assert.Equal(3, incoming.Current.PrimaryMessage.ReceiveSequence);
        }
        finally
        {
            releaseBlocker.TrySetResult();
        }
    }

    [Fact]
    public async Task ReceiveSequenceResetsOnReplacementTcpConnection()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var port = GetAvailablePort();
        var options = Options.Create(new SecsGemOptions
        {
            IsActive = false,
            IpAddress = "127.0.0.1",
            Port = port,
            DeviceId = 0,
            T3 = 10000,
        });
        await using var connection = new HsmsConnection(options, Substitute.For<ISecsGemLogger>());
        using var gem = new SecsGem(options, connection, Substitute.For<ISecsGemLogger>());
        await using var incoming = gem.GetPrimaryMessageAsync(cts.Token).GetAsyncEnumerator();

        var firstSelected = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var dropped = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondSelected = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var selectedCount = 0;
        connection.ConnectionChanged += (_, state) =>
        {
            if (state == ConnectionState.Selected)
            {
                if (Interlocked.Increment(ref selectedCount) == 1) firstSelected.TrySetResult();
                else secondSelected.TrySetResult();
            }
            else if (state == ConnectionState.Retry)
            {
                dropped.TrySetResult();
            }
        };
        connection.Start(cts.Token);

        using (var firstPeer = new TcpClient())
        {
            await SelectExistingConnectionAsync(firstPeer, connection, firstSelected.Task, cts.Token);
            var stream = firstPeer.GetStream();
            byte[] frames = [.. EncodeDataFrame(new SecsMessage(1, 1), 1), .. EncodeDataFrame(new SecsMessage(1, 1), 2)];
            await stream.WriteAsync(frames, cts.Token);
            Assert.True(await incoming.MoveNextAsync());
            Assert.Equal(1, incoming.Current.PrimaryMessage.ReceiveSequence);
            Assert.True(await incoming.MoveNextAsync());
            Assert.Equal(2, incoming.Current.PrimaryMessage.ReceiveSequence);
        }

        await dropped.Task.WaitAsync(cts.Token);

        using var secondPeer = new TcpClient();
        await SelectExistingConnectionAsync(secondPeer, connection, secondSelected.Task, cts.Token);
        await secondPeer.GetStream().WriteAsync(EncodeDataFrame(new SecsMessage(1, 1), 3), cts.Token);
        Assert.True(await incoming.MoveNextAsync());
        Assert.Equal(1, incoming.Current.PrimaryMessage.ReceiveSequence);
    }

    [Fact]
    public async Task TrySendReplyAsyncPreservesFinalWriteReceiveSequenceFromConnection()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var connection = new MultiWriteSequenceConnection();
        using var gem = new SecsGem(OptionsPassive, connection, Substitute.For<ISecsGemLogger>());
        await using var incoming = gem.GetPrimaryMessageAsync(cts.Token).GetAsyncEnumerator();

        connection.EnqueuePrimary(new MessageHeader { DeviceId = 0, S = 1, F = 13, ReplyExpected = true, Id = 7 });
        Assert.True(await incoming.MoveNextAsync());
        var wrapper = incoming.Current;
        Assert.Equal(1, wrapper.PrimaryMessage.ReceiveSequence);

        // Simulate a frame arriving between chunk 1 and chunk 2 of the reply write.
        connection.OnBeforeSecondChunk = () =>
            connection.EnqueuePrimary(new MessageHeader { DeviceId = 0, S = 1, F = 3, ReplyExpected = true, Id = 8 });

        using var reply = new SecsMessage(1, 14, false) { SecsItem = L(B(0), L()) };
        var result = await wrapper.TrySendReplyAsync(reply, cts.Token);
        Assert.True(result.Sent);
        Assert.Equal(2, result.ReceiveSequenceBeforeFinalWrite);

        Assert.True(await incoming.MoveNextAsync());
        Assert.Equal(2, incoming.Current.PrimaryMessage.ReceiveSequence);
    }

    private static byte[] EncodeDataFrame(SecsMessage message, int id)
    {
        using var buffer = new ArrayPoolBufferWriter<byte>();
        SecsGem.EncodeMessage(message, id, deviceId: 0, buffer);
        return buffer.WrittenSpan.ToArray();
    }

    private static int GetAvailablePort()
    {
        using var listener = new TcpListener(System.Net.IPAddress.Loopback, 0);
        listener.Start();
        return ((System.Net.IPEndPoint)listener.LocalEndpoint).Port;
    }

    private static async Task SelectExistingConnectionAsync(
        TcpClient peer,
        HsmsConnection connection,
        Task selectedTask,
        CancellationToken cancellation)
    {
        await peer.ConnectAsync(connection.IpAddress, connection.Port, cancellation);
        var stream = peer.GetStream();
        byte[] select = [0, 0, 0, 10, 0xff, 0xff, 0, 0, 0, 1, 0, 0, 0, 1];
        await stream.WriteAsync(select, cancellation);
        var response = new byte[14];
        await stream.ReadExactlyAsync(response, cancellation);
        Assert.Equal(2, response[9]);
        await selectedTask.WaitAsync(cancellation);
    }

    private sealed class MultiWriteSequenceConnection : ISecsConnection
    {
        private readonly System.Threading.Channels.Channel<DecodedMessage> _inbound =
            System.Threading.Channels.Channel.CreateUnbounded<DecodedMessage>();
        private readonly CancellationTokenSource _link = new();
        private long _receiveSequence;

        public Action? OnBeforeSecondChunk { get; set; }

        public void EnqueuePrimary(MessageHeader header)
        {
            var seq = Interlocked.Increment(ref _receiveSequence);
            _inbound.Writer.TryWrite(new DecodedMessage(header, null, 10, _link.Token, seq));
        }

        bool ISecsConnection.TryGetSelectedLinkToken(out CancellationToken linkToken)
        {
            linkToken = _link.Token;
            return !linkToken.IsCancellationRequested;
        }

        Task<long> ISecsConnection.SendOnLinkAsync(
            ReadOnlyMemory<byte> buffer,
            CancellationToken linkToken,
            CancellationToken cancellationToken,
            Action? beforeWrite)
        {
            beforeWrite?.Invoke();
            // Simulate chunk 1 sample, mid-frame arrival, and chunk 2 (final) sample.
            _ = Interlocked.Read(ref _receiveSequence);
            OnBeforeSecondChunk?.Invoke();
            var finalSample = Interlocked.Read(ref _receiveSequence);
            return Task.FromResult(finalSample);
        }

        IAsyncEnumerable<DecodedMessage> ISecsConnection.GetDataMessages(CancellationToken cancellation)
            => _inbound.Reader.ReadAllAsync(cancellation);

        public event EventHandler<ConnectionState>? ConnectionChanged { add { } remove { } }
        public ConnectionState State => ConnectionState.Selected;
        public bool IsActive => false;
        public System.Net.IPAddress IpAddress => System.Net.IPAddress.Loopback;
        public int Port => 0;
        public string DeviceIpAddress => string.Empty;
        public bool LinkTestEnabled { get; set; }
        public void Start(CancellationToken cancellation) { }
        public void Reconnect() => _link.Cancel();
    }

    [Fact]
    public async Task DisposingSecsGemEndsIdleReaderAndPendingTransaction()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var gem = new SecsGem(OptionsActive, _pipeConnection1, Substitute.For<ISecsGemLogger>());
        using var peer = new SecsGem(OptionsPassive, _pipeConnection2, Substitute.For<ISecsGemLogger>());
        await using var incoming = gem.GetPrimaryMessageAsync().GetAsyncEnumerator();
        var reading = incoming.MoveNextAsync().AsTask();
        var sending = gem.SendAsync(new SecsMessage(1, 1));
        try
        {
            await peer.GetPrimaryMessageAsync(cts.Token).FirstAsync(cts.Token);
        }
        finally
        {
            gem.Dispose();
        }

        Assert.False(await reading.WaitAsync(cts.Token));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => sending.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.False(_pipeConnection1.LinkToken.IsCancellationRequested);
    }

    [Fact]
    public async Task SecsGem_PipeConnection_SendAsync_With_A_Large_Number_Of_Messages_At_Once()
    {
        using var cts = new CancellationTokenSource();
        await SendAsyncManyMessagesAtOnce(_pipeConnection1, _pipeConnection2, cts.Token);
    }

    [Fact]
    public async Task SecsGem_HsmsConnection_SendAsync_With_A_Large_Number_Of_Messages_At_Once()
    {
        await using var connection1 = new HsmsConnection(OptionsActive, Substitute.For<ISecsGemLogger>());
        await using var connection2 = new HsmsConnection(OptionsPassive, Substitute.For<ISecsGemLogger>());
        using var cts = new CancellationTokenSource();

        connection1.Start(cts.Token);
        connection2.Start(cts.Token);

        var selected = SpinWait.SpinUntil(
            () => connection1.State is ConnectionState.Selected && connection2.State is ConnectionState.Selected,
            TimeSpan.FromSeconds(5));
        Assert.True(selected);

        await SendAsyncManyMessagesAtOnce(connection1, connection2, cts.Token);
    }

    private static async Task SelectAsync(HsmsConnection connection, TcpClient peer, CancellationToken cancellation)
    {
        var selected = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        connection.ConnectionChanged += (_, state) =>
        {
            if (state == ConnectionState.Selected)
            {
                selected.TrySetResult();
            }
        };
        connection.Start(cancellation);
        await peer.ConnectAsync(connection.IpAddress, connection.Port, cancellation);
        var stream = peer.GetStream();
        byte[] select = [0, 0, 0, 10, 0xff, 0xff, 0, 0, 0, 1, 0, 0, 0, 1];
        await stream.WriteAsync(select, cancellation);
        var response = new byte[14];
        await stream.ReadExactlyAsync(response, cancellation);
        Assert.Equal(2, response[9]);
        await selected.Task.WaitAsync(cancellation);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SeparateEndsTheStreamWithoutAResponse(bool peerInitiates)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var logger = Substitute.For<ISecsGemLogger>();
        await using var connection = new HsmsConnection(OptionsPassive, logger);
        using var peer = new TcpClient();
        await SelectAsync(connection, peer, cts.Token);
        var stream = peer.GetStream();
        byte[] separate = [0, 0, 0, 10, 0xff, 0xff, 0, 0, 0, 9, 0, 0, 0, 2];
        if (peerInitiates)
        {
            await stream.WriteAsync(separate, cts.Token);
        }
        else
        {
            var first = connection.DisposeAsync().AsTask();
            var second = connection.DisposeAsync().AsTask();
            await Task.WhenAll(first, second).WaitAsync(cts.Token);
            var frame = new byte[14];
            await stream.ReadExactlyAsync(frame, cts.Token);
            Assert.Equal(separate[..10], frame[..10]);
        }

        Assert.Equal(0, await stream.ReadAsync(new byte[1], cts.Token));
        logger.Received().Info(Arg.Is<string>(m => m.StartsWith("Closing HSMS connection:")));
        logger.DidNotReceive().Error(Arg.Any<string>());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task UnexpectedClosePreservesDiagnosticSeverity(bool protocolViolation)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var logger = Substitute.For<ISecsGemLogger>();
        await using var connection = new HsmsConnection(OptionsPassive, logger);
        using var peer = new TcpClient();
        await SelectAsync(connection, peer, cts.Token);
        var stream = peer.GetStream();
        if (protocolViolation)
        {
            // A second Select.req in SELECTED violates E37.1 §7.1.1.
            byte[] select = [0, 0, 0, 10, 0xff, 0xff, 0, 0, 0, 1, 0, 0, 0, 2];
            await stream.WriteAsync(select, cts.Token);
        }
        else
        {
            peer.Client.Shutdown(SocketShutdown.Send);
        }

        Assert.Equal(0, await stream.ReadAsync(new byte[1], cts.Token));
        if (protocolViolation)
            logger.Received().Error(Arg.Is<string>(m => m.Contains("Select.req")));
        else
            logger.Received().Warning(Arg.Is<string>(m => m.Contains("TCP/IP")));
    }

    [Fact]
    public async Task QueuedDataCannotPassSeparateDuringShutdown()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var logger = Substitute.For<ISecsGemLogger>();
        await using var connection = new HsmsConnection(OptionsPassive, logger);
        using var gem = new SecsGem(OptionsPassive, connection, logger);
        using var peer = new TcpClient { ReceiveBufferSize = 4096 };
        await SelectAsync(connection, peer, cts.Token);
        var stream = peer.GetStream();
        var link = connection.LinkToken;

        // Prime the Windows send queue so the next frame holds the write lock until reads resume.
        using var prime = new SecsMessage(6, 11, false) { SecsItem = B(new byte[512 * 1024]) };
        await gem.SendOnLinkAsync(prime, link, cts.Token);
        var prefix = new byte[78];
        await stream.ReadExactlyAsync(prefix, cts.Token);
        var unread = sizeof(int) + BinaryPrimitives.ReadInt32BigEndian(prefix) - prefix.Length;
        var chunk = new byte[1024 * 1024];
        var chunks = Enumerable.Range(0, 16).Select(_ => B(chunk)).ToArray();
        using var large = new SecsMessage(6, 11, false) { SecsItem = L(chunks) };
        using var small = new SecsMessage(1, 1, false);
        var writing = gem.SendOnLinkAsync(large, link, cts.Token);
        var queued = gem.SendOnLinkAsync(small, link, cts.Token);
        Assert.False(writing.IsCompleted);
        Assert.False(queued.IsCompleted);

        var stopping = connection.DisposeAsync().AsTask();
        using var received = new MemoryStream();
        await stream.CopyToAsync(received, cts.Token);
        await stopping.WaitAsync(cts.Token);
        var cancelled = await Assert.ThrowsAsync<OperationCanceledException>(() => queued.WaitAsync(cts.Token));
        Assert.Equal(link, cancelled.CancellationToken);
        Assert.True(link.IsCancellationRequested);

        var frame = received.GetBuffer().AsMemory(unread, (int)received.Length - unread);
        try
        {
            await writing.WaitAsync(cts.Token);
        }
        catch (OperationCanceledException ex) when (ex.CancellationToken == link)
        {
            // TCP can deliver all bytes already submitted, even if the send was cancelled.
            if (frame.Length >= 14)
            {
                var id = BinaryPrimitives.ReadInt32BigEndian(frame.Span[10..]);
                using var expected = new ArrayPoolBufferWriter<byte>();
                SecsGem.EncodeMessage(large, id, gem.DeviceId, expected);
                Assert.True(expected.WrittenSpan.StartsWith(frame.Span));
            }
            return;
        }

        Assert.Equal(6, frame.Span[6]);
        Assert.Equal(11, frame.Span[7]);
        var length = sizeof(int) + BinaryPrimitives.ReadInt32BigEndian(frame.Span);
        Assert.Equal(length + 14, frame.Length);
        byte[] separateHeader = [0, 0, 0, 10, 0xff, 0xff, 0, 0, 0, 9];
        Assert.Equal(separateHeader, frame.Slice(length, 10).ToArray());
    }

    private static async Task SendAsyncManyMessagesAtOnce(ISecsConnection connection1, ISecsConnection connection2, CancellationToken cancellation)
    {
        using var secsGem1 = new SecsGem(OptionsActive, connection1, Substitute.For<ISecsGemLogger>());
        using var secsGem2 = new SecsGem(OptionsPassive, connection2, Substitute.For<ISecsGemLogger>());

        _ = Task.Run(async () =>
        {
            var pong = new SecsMessage(s: 1, f: 14, replyExpected: false)
            {
                SecsItem = A("Pong"),
            };

            await foreach (var a in secsGem2.GetPrimaryMessageAsync(cancellation))
            {
                await a.TryReplyAsync(pong);
            }
        });

        Func<Task> sendAsync = async () =>
        {
            var ping = new SecsMessage(s: 1, f: 13)
            {
                SecsItem = A("Ping"),
            };

            var sendCount = 100;
            var totalTasks = new List<Task<SecsMessage>>(capacity: sendCount);
            for (var g = 0; g < sendCount; g++)
            {
                totalTasks.Add(secsGem1.SendAsync(ping, cancellation));
            }
            var results = await Task.WhenAll(totalTasks.ToArray());
            results.Should().HaveCount(sendCount);
        };

        await sendAsync.Should().NotThrowAsync();
    }
}
