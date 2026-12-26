namespace Secs4Net;

public sealed class PrimaryMessageWrapper
{
    private readonly SemaphoreSlim _semaphoreSlim = new(initialCount: 1);
    private readonly WeakReference<SecsGem> _secsGem;
    private volatile SecsMessage? _secondaryMessage;
    public SecsMessage PrimaryMessage { get; }
    public int Id { get; }
    public SecsMessage? SecondaryMessage => _secondaryMessage;

    internal PrimaryMessageWrapper(SecsGem secsGem, SecsMessage primaryMessage, int id)
    {
        _secsGem = new WeakReference<SecsGem>(secsGem);
        PrimaryMessage = primaryMessage;
        Id = id;
    }

    /// <summary>
    /// Sends <paramref name="replyMessage"/> as this transaction's secondary on the originating HSMS
    /// connection (SEMI E37 §§6.5, 8.2.6.8, 9.4.1). If the message has already replied, returns
    /// <see langword="false"/>. If the originating connection has closed, throws
    /// <see cref="OperationCanceledException"/> with <see cref="SecsMessage.LinkToken"/>.
    /// </summary>
    /// <param name="replyMessage">Reply S9F7 if parameter is null</param>
    /// <returns>true, if reply success.</returns>
    public async Task<bool> TryReplyAsync(SecsMessage? replyMessage = null, CancellationToken cancellation = default)
    {
        if (!PrimaryMessage.ReplyExpected)
        {
            throw new SecsException("The message does not need to reply");
        }

        var linkToken = PrimaryMessage.LinkToken;
        if (linkToken.CanBeCanceled && _secondaryMessage is null)
        {
            linkToken.ThrowIfCancellationRequested();
        }

        await _semaphoreSlim.WaitAsync(cancellation).ConfigureAwait(false);
        try
        {
            if (_secondaryMessage is not null)
            {
                return false;
            }

            if (linkToken.CanBeCanceled)
            {
                linkToken.ThrowIfCancellationRequested();
            }

            if (!_secsGem.TryGetTarget(out var secsGem))
            {
                throw new SecsException("Hsms connector loss, the message has no chance to reply via the ReplyAsync method");
            }

            if (replyMessage is null)
            {
                replyMessage = new SecsMessage(9, 7, replyExpected: false)
                {
                    Name = "Unknown Message",
                    SecsItem = Item.B([.. new MessageHeader
                    {
                        DeviceId = secsGem.DeviceId,
                        ReplyExpected = PrimaryMessage.ReplyExpected,
                        S = PrimaryMessage.S,
                        F = PrimaryMessage.F,
                        MessageType = MessageType.DataMessage,
                        Id = Id
                    }]),
                };
            }
            else
            {
                replyMessage.ReplyExpected = false;
            }

            int id = replyMessage.S == 9 ? MessageIdGenerator.NewId() : Id;
            await secsGem.SendDataMessageAsync(replyMessage, id, cancellation, linkToken).ConfigureAwait(false);
            _secondaryMessage = replyMessage;
            return true;
        }
        finally
        {
            _semaphoreSlim.Release();
        }
    }

    public override string ToString() => PrimaryMessage.ToString();
}
