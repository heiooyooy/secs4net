namespace Secs4Net;

public sealed class SecsMessage : IDisposable
{
    public override string ToString() => $"'S{S}F{F}' {(ReplyExpected ? "W" : string.Empty)} {Name ?? string.Empty}";

    /// <summary>
    /// message stream number
    /// </summary>
    public byte S { get; }

    /// <summary>
    /// message function number
    /// </summary>
    public byte F { get; }

    /// <summary>
    /// expect reply message
    /// </summary>
    public bool ReplyExpected { get; internal set; }

    /// <summary>Original HSMS header for a received message, including its system bytes.</summary>
    public MessageHeader? ReceivedHeader { get; init; }

    /// <summary>HSMS Message Length in bytes (header and text), or null for a locally created message.</summary>
    public uint? ReceivedMessageLength { get; internal init; }

    /// <summary>Receive order within the originating HSMS connection. Zero for locally created messages.</summary>
    public long ReceiveSequence { get; internal init; }

    /// <summary>Cancelled when the TCP connection that received this message closes.</summary>
    public CancellationToken LinkToken { get; init; }

    public string? Name { get; set; }

    /// <summary>
    /// the root item of message
    /// </summary>
    public Item? SecsItem { get; set; }

    /// <summary>
    /// constructor of SecsMessage
    /// </summary>
    /// <param name="s">message stream number</param>
    /// <param name="f">message function number</param>
    /// <param name="replyExpected">expect reply message</param>
    public SecsMessage(byte s, byte f, bool replyExpected = true)
    {
        if (s > 0b0111_1111)
        {
            throw new ArgumentOutOfRangeException(nameof(s), s, Resources.SecsMessageStreamNumberMustLessThan127);
        }

        S = s;
        F = f;
        ReplyExpected = replyExpected;
    }

    public void Dispose()
    {
        SecsItem?.Dispose();
    }
}
