using CommunityToolkit.HighPerformance.Buffers;
using FluentAssertions;
using System;
using System.Buffers;
using System.IO.Pipelines;
using System.Linq;
using System.Threading.Tasks;
using Xunit;

namespace Secs4Net.UnitTests;

public class PipeDecoderUnitTests
{
    private readonly SecsMessage message = new(s: 1, f: 2, replyExpected: false)
    {
        SecsItem =
        L(
            L(),
            U1(122, 34),
            U2(34531, 23123),
            U4(2123513, 52451141),
            F4(23123.21323f, 2324.221f),
            A("A string"),
            J("sdsad"),
            F8(231.00002321d, 0.2913212312d),
            L(
                U1(122, 34),
                U2(34531, 23123),
                U4(2123513, 52451141),
                F4(23123.21323f, 2324.221f),
                Boolean(true, false, false, true),
                B(0x1C, 0x01, 0xFF),
                L(
                    A("A string"),
                    J("sdsad"),
                    Boolean(true, false, false, true),
                    B(0x1C, 0x01, 0xFF)),
                F8(231.00002321d, 0.2913212312d)))
    };

    [Fact]
    public void Message_Equals_Should_Be_True()
    {
        var subject = new SecsMessage(s: 1, f: 2, replyExpected: false)
        {
            SecsItem =
                L(
                    L(),
                    U1(122, 34),
                    U2(34531, 23123),
                    U4(2123513, 52451141),
                    F4(23123.21323f, 2324.221f),
                    A("A string"),
                    J("sdsad"),
                    F8(231.00002321d, 0.2913212312d),
                    L(
                        U1(122, 34),
                        U2(34531, 23123),
                        U4(2123513, 52451141),
                        F4(23123.21323f, 2324.221f),
                        Boolean(true, false, false, true),
                        B(0x1C, 0x01, 0xFF),
                        L(
                            A("A string"),
                            J("sdsad"),
                            Boolean(true, false, false, true),
                            B(0x1C, 0x01, 0xFF)),
                        F8(231.00002321d, 0.2913212312d)))
        };

        subject.Should().BeEquivalentTo(message);
    }

    [Fact]
    public async Task Message_Can_Decode_From_Full_Buffer()
    {
        var messageIds = Enumerable.Range(start: 10001, count: 4).ToArray();
        var encodedBytes = EncodeMessages(messageIds);

        var pipe = new Pipe();
        var decoder = new PipeDecoder(pipe.Reader, 5000);
        await pipe.Writer.WriteAsync(encodedBytes);
        await pipe.Writer.CompleteAsync();
        await CheckMessagesAsync(decoder, messageIds);
    }

    [Fact]
    public async Task Message_Can_Decode_From_Chunked_Sequence()
    {
        var messageIds = Enumerable.Range(start: 10001, count: 4).ToArray();
        var encodedBytes = EncodeMessages(messageIds);

        var pipe = new Pipe();
        var decoder = new PipeDecoder(pipe.Reader, 5000);
        var reading = CheckMessagesAsync(decoder, messageIds);
        foreach (var chunk in new ChunkedReadOnlyMemory<byte>(encodedBytes, size: 23))
        {
            await pipe.Writer.WriteAsync(chunk);
            await Task.Yield();
        }

        await pipe.Writer.CompleteAsync();
        await reading;
    }

    private ReadOnlyMemory<byte> EncodeMessages(int[] messageIds)
    {
        var frames = new ArrayBufferWriter<byte>();
        foreach (var id in messageIds)
        {
            using var buffer = new ArrayPoolBufferWriter<byte>();
            SecsGem.EncodeMessage(message, id, deviceId: 0, buffer);
            frames.Write(buffer.WrittenSpan);
        }

        return frames.WrittenMemory;
    }

    private async Task CheckMessagesAsync(PipeDecoder decoder, int[] messageIds)
    {
        foreach (var id in messageIds)
        {
            var decoded = await decoder.ReadMessageAsync(default);
            Assert.True(decoded.HasValue);
            var header = decoded.Value.Header;
            header.Id.Should().Be(id);
            using var actual = new SecsMessage(header.S, header.F, header.ReplyExpected)
            {
                SecsItem = decoded.Value.RootItem,
            };
            actual.Should().BeEquivalentTo(message);
        }
    }
}
