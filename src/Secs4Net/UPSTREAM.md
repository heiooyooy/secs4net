# Secs4Net — HSMS-SS revision for ALE_SecsGem

This is the HSMS-SS revision of [heiooyooy/secs4net](https://github.com/heiooyooy/secs4net), a fork of
[mkjeff/secs4net](https://github.com/mkjeff/secs4net). The package metadata identifies the exact
source commit. The changes started from upstream commit
`6f540a7540fc7a531d1d526c04375f4b05a7641f`, the commit recorded in the official Secs4Net 3.1.0 NuGet
package. Local changes cover `src/Secs4Net` and
`test/Secs4Net.UnitTests`.

This is not an official Secs4Net release. The package keeps the `Secs4Net` id and assembly version
3.1.0.0 so that Secs4Net.Json and Secs4Net.Sml bind to it, and takes a fourth version part above
3.1.0 so NuGet never resolves the unmodified 3.1.0 in its place. `Secs4Net.csproj` sets that version
itself, overriding the upstream `Directory.Build.props`.

## Why

ALE_SecsGem must conform to SEMI E37 (HSMS) and E37.1 (HSMS-SS). Upstream 3.1.0 does not:

| Upstream 3.1.0 | Requirement |
|---|---|
| T8 never enforced (timer calls commented out in `PipeDecoder`) | E37 §9.2.3.1; E37.1 Tables 1/2 |
| Select.req in SELECTED answered with status 0 | E37.1 §7.1.1, §7.7 |
| Data and Linktest.req accepted in NOT SELECTED | E37.1 Table 1 #4, §7.4 |
| PType, SType, Session ID and control length never checked; control message with text decoded as data | E37 §8.3, §9.3.3.1; E37.1 §7.5, §8.1–§8.3 |
| Deselect.req ignored | E37.1 §7.3, §7.7 |
| Non-zero Select.rsp only logged; reconnect after a drop without T5 | E37.1 Table 2 #4; E37 §9.2.1.1 |

`ISecsConnection`'s transport members are `internal`, so a conforming connection cannot be supplied
from outside the assembly; the change has to live here.

## What changed

### 3.1.0.12

- Log peer Separate.req and local disposal at Info, and TCP EOF without Separate.req at Warning.
  Protocol errors, timeouts and I/O failures remain errors. Only diagnostic severity changed.
  Connection teardown still follows E37.1 section 7.6.

### 3.1.0.11

- `SecsMessage.ReceiveSequence` is now assigned per TCP connection inside `HsmsConnection` as soon
  as a data frame is decoded and verified in SELECTED, before entering the internal data-message
  channel.
- `HsmsConnection` samples the link's latest `ReceiveSequence` immediately before each
  `Socket.SendAsync` call while writing a frame, and `PrimaryMessageWrapper.TrySendReplyAsync`
  returns a `ReplySendResult` containing both `Sent` and `ReceiveSequenceBeforeFinalWrite` (the
  sample taken immediately before the final socket write of the frame). `TryReplyAsync` remains
  unchanged as a thin wrapper. This lets consumers exclude inbound messages already received before
  the final write of a reply (including across internal channel backlog or partial writes), while
  still admitting messages sent by the peer upon receiving that reply. Events racing inside the
  final `Socket.SendAsync` call itself remain indistinguishable at the socket API boundary.

### 3.1.0.10

- Optional `SecsGem.CanWriteStream9` applies to Stream 9 including automatic S9F1.
  The connection checks it under the send lock before starting the frame. A denied send
  is cancelled without writing, logging MessageOut or interrupting TCP. The callback
  must only read published state and must never block.

### 3.1.0.9

- A matched reply, T3 expiry and cancellation resolve one transaction exactly once (E37 §9.4.1).
  A later link loss cannot replace a matched acknowledgement or rejection while the sender resumes.
- The optional `SendOnLinkAsync` match notification runs before publication of the next inbound
  primary. It lets a consumer order admission after its own processing of the reply while
  the receive loop continues to correlate other transactions. `SecsMessage.ReceiveSequence`
  distinguishes earlier messages still in the queue from messages received after that reply.

### 3.1.0.8

- `SendAsync` selects one TCP link before encoding. Data writes check the selected link under the
  send lock. A lost link cancels explicit sends with the original token and ends ordinary sends
  with `SocketError.ConnectionReset`. Disposing `SecsGem` ends its readers and pending reply waits.
- Only the sender of a W=1 primary owns its pending entry. A reply to a peer using the same System
  Bytes leaves that entry intact (E37 §8.2.6.8). Replies must match the link, session, stream,
  function and System Bytes with W=0 (E37 §§8.3.3.3, 9.4.1). S9F1/F3/F5/F7/F9/F11 must reference
  the exact sent header in MHEAD or SHEAD (E37 §9.4.2.1, E5 §10.13). The fork also accepts a
  matching S9F1 from a peer configured with a different Device ID.
- A `MessageOut` logging failure after a write does not trigger a second reply.
  `SecsMessage.ReceivedMessageLength` preserves the received header and text length in bytes
  (E37 §§8.2.3–4) and is null for locally created messages.
- Shutdown blocks further ordinary writes. Waiting for the send lock and writing Separate share
  a one-second internal budget. The link closes immediately after Separate or on failure
  (E37.1 §§7.3, 7.6). TCP may still deliver bytes already submitted when a send is cancelled.
- Decoding normalizes every nonzero Boolean byte to true and rejects a List before allocating
  its elements if fewer than two bytes per child remain (E5 §§9.2–9.3).

### Earlier HSMS-SS changes

Protocol behavior (`HsmsConnection.cs`, `PipeDecoder.cs`):

- One TCP/IP connection at a time, run by a single loop; every message of a connection is handled in
  arrival order, control messages inline before the next message is read. A data message right behind
  a Select is therefore never seen as NOT SELECTED.
- Reject is not supported (E37.1 §5.1). Every case that would call for it and every HSMS-SS
  restriction violation closes the TCP/IP connection (E37.1 §7.5, §7.7): PType ≠ 0, an SType not
  defined by HSMS, Message Length < 10, a control message with text, a control Session ID other than
  0xFFFF, non-zero control header bytes, a data Session ID with its high-order bit set, a data message
  or Linktest.req in NOT SELECTED, Select.req in SELECTED or at the active entity, Deselect.req/.rsp, a
  response with no open transaction of its kind, and a received Reject.req.
- T8 bounds every read inside a message; T7 closes a connection not SELECTED in time; T6 closes on an
  unanswered Select.req or Linktest.req. Separate.req received closes; disposal in SELECTED sends
  Separate.req first.
- Active mode: non-zero SelectStatus closes the connection, and every connect after the first waits T5.
- Passive mode: the listener is not accepted from while a connection is open (E37 §9.2.4.1.1, third option).
- Messages are framed by Message Length; the text is decoded once complete and must fill the length exactly.
- A frame write that fails part way closes the connection so a later frame cannot follow the fragment.

Other:

- Received primary and secondary messages expose the original ReceivedHeader and the TCP
  connection's LinkToken, captured before channel delivery. HsmsConnection.LinkToken exposes
  the same lifetime to senders. This lets applications scope deferred errors to their link
  and copy MHEAD without relying on logging callbacks (E37 §§6.5, 9.4.2.1).
- `PrimaryMessageWrapper.TryReplyAsync`, `SecsGem`'s automatic `S9F1` reply for an unrecognized
  Device ID, and `SecsGem.SendOnLinkAsync` bind sends atomically to the originating `HsmsLink`
  identified by `LinkToken` (E37 §§6.5, 8.2.6.8, 9.4.1). A send whose link has closed or been
  replaced never writes onto a replacement connection and cancels with the originating `LinkToken`
  (both before and during socket writes). `SecsGem.SendDataMessageAsync` no longer calls
  `ISecsConnection.Reconnect()` on `SocketException` because `HsmsConnection` already closes the
  exact failing link; this avoids tearing down a replacement connection after a stale send error.

- `Item.DecodeFromFullBuffer` stops at 256 nested List levels (`Item.MaxListNestingDepth`). Decoding
  recurses per level, so a deeper text would otherwise end the process with a stack overflow; the
  failure closes the connection like any other invalid text. SEMI E5 sets no nesting maximum.
- `Item.DecodeFromFullBuffer` fails an item header whose format byte declares zero length bytes
  (SEMI E5 §9.2.1: illegal, produces an error); upstream decoded it as an empty item.
- `SecsGem`: T3 expiry throws `SecsTransactionTimeoutException` (a `TimeoutException`) carrying the primary
  message and the header it was sent with, so the equipment can answer with S9F9, whose text is that
  header (E5 §10.13, E30 §7.10.3.2). Upstream threw a `SecsException` without the System Bytes, which
  could not be told apart from an SxF0 or S9Fx reply.
- `SecsGem`: the S9F1 guard for an unrecognized Device ID now exempts only S9F1 itself (upstream
  exempted every message with F = 1 or S = 9).
- `PipeDecoder` is internal; `ISecsConnection.GetDataMessages` yields `DecodedMessage`. Header
  checks read the raw bytes that 3.1.0's
  `MessageHeader` (an inline array) holds.

## Updating upstream

Watch upstream releases on GitHub (Watch → Custom → Releases), or compare at any time:

```powershell
git fetch upstream
git log hsms-ss..upstream/base --oneline     # upstream commits not merged yet
git diff hsms-ss...upstream/base -- src/Secs4Net
```

To take a new upstream release:

1. Fast-forward the mirror: `git switch base; git merge --ff-only upstream/base; git push origin base`.
2. Merge it: `git switch hsms-ss; git merge base`. Upstream changes to files not listed above merge
   directly. For `HsmsConnection.cs`, `PipeDecoder.cs`, `ISecsConnection.cs`, `SecsGem.cs` and `Item.Decode.cs`, resolve
   conflicts against the behavior described here, and update this file.
3. Set `<Version>` and `<AssemblyVersion>` in `Secs4Net.csproj` from the new upstream version (for
   upstream 3.2.0: 3.2.0.1 and 3.2.0.0). The upstream version in `Directory.Build.props` does not
   reach the package, because the project file overrides it.
4. Run the upstream tests (`test/Secs4Net.UnitTests`), then pack.

## Packing

```powershell
./pack.ps1 -CopyTo D:\Atomwork_SVN\Turbo_ALE\Beta_Maintrunk\ALE_SecsGem\Packaging\LocalPackages
./pack.ps1 -CopyTo <feed folder>   # copy into another folder feed
./pack.ps1 -CopyTo ''              # pack only
```

`pack.ps1` always packs into this repository's `LocalPackages` folder (ignored by git). It then copies
the package into the folder specified by `-CopyTo` when that folder exists. Use the explicit
`ALE_SecsGem/Packaging/LocalPackages` path above for the current ALE_SecsGem feed.
It refuses to overwrite a package of the same version that already exists there with different
content (`-Force` overrides), because consumers keep the version they restored first.
Bump `<Version>` in `Secs4Net.csproj` on every change before packing: NuGet caches a package by id +
version, so a re-packed version is ignored in favour of the cached copy. Then raise the `Secs4Net`
`PackageReference` in `ALE_SECSGEM.csproj` to the new version, and commit the new `.nupkg` with it.
