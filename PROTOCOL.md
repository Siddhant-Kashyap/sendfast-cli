# sendFast protocol

This is the wire protocol spoken by the sendFast web app and the `sendfast` CLI.
Any client that implements it can exchange files with both.

There are three layers:

1. **Signaling**: JSON over WebSocket, to meet in a room and exchange WebRTC offers and answers.
2. **Link**: one WebRTC peer connection with five pre-negotiated data channels.
3. **Transfer**: JSON control messages plus binary chunks.

The server only ever sees layer 1. File data goes directly between the peers,
or through a TURN relay when no direct path exists. The relay forwards
DTLS-encrypted bytes that it cannot read.

## 1. Signaling

Connect to `wss://<server>/ws`. Each frame is one JSON object.

| Direction | Message | Meaning |
|---|---|---|
| → | `{"type":"create","peer":ID}` | create a room |
| → | `{"type":"join","code":CODE,"peer":ID}` | join a room |
| → | `{"type":"join","code":CODE,"peer":ID,"create":true}` | rejoin after a reconnect (recreates the room if it vanished) |
| → | `{"type":"signal","data":{…}}` | relay `data` to the other peer |
| ← | `{"type":"created","code":CODE}` | room created |
| ← | `{"type":"joined","code":CODE,"peer":OTHER?}` | joined; `peer` is set when someone is already there |
| ← | `{"type":"peer-joined","peer":ID}` / `{"type":"peer-left","peer":ID}` | the other peer arrived or left |
| ← | `{"type":"signal","data":{…}}` | relayed from the other peer |
| ← | `{"type":"error","error":TEXT}` | e.g. room not found, room full, rate limited |

- `ID` is 24 random hex characters, generated once per process or page load.
  Reconnecting with the same `ID` replaces the stale socket.
- Room codes are 6 characters from `ABCDEFGHJKMNPQRSTUVWXYZ23456789`.
- A room holds two peers.

`GET https://<server>/api/ice` returns `{"iceServers":[{"urls":[…],"username":…,"credential":…}]}`.
It contains STUN servers and short-lived TURN credentials.

### Signal payloads (`data`)

| Payload | Sent by | Meaning |
|---|---|---|
| `{"sid":S,"sdp":{"type":"offer"\|"answer","sdp":…}}` | either | session description for session `S` |
| `{"sid":S,"candidate":{candidate,sdpMid,sdpMLineIndex,usernameFragment}\|null}` | either | trickle ICE; `null` means end of candidates |
| `{"need":true}` | non-initiator | "please (re)start a session" |
| `{"restart":S}` | non-initiator | "please ICE-restart session `S`" |

**Roles.** The peer whose `ID` sorts lower (string comparison) is the
*initiator* and always creates offers. Each new offer has a fresh random `sid`.
Messages for any other `sid` are ignored.

**ICE restart.** If an offer arrives with the *current* `sid` on an established
connection, it is an ICE restart: answer it on the same connection. The data
channels survive.

**Recovery.** When the connection state becomes `disconnected` or `failed`:
1. After 1.5 s, the initiator ICE-restarts. The non-initiator sends
   `{"restart":S}` instead. This repeats every 6 s.
2. After 25 s still down, the connection is dropped and a new session is
   negotiated (`need` / new offer).

## 2. Link

Data channels are created on both sides with `negotiated: true` and fixed ids.

| id | label | options | content |
|---|---|---|---|
| 0 | `control` | ordered, reliable | JSON text |
| 1–4 | `data-0` … `data-3` | **unordered**, reliable | binary chunks |

The link is ready when all five channels are open.

## 3. Transfer

### Control messages (channel 0, JSON)

| Message | Direction | Meaning |
|---|---|---|
| `{"t":"offer","id","name","size","mime","chunk"}` | sender → receiver | offer a file; `chunk` is the payload size per data message |
| `{"t":"accept","id"}` / `{"t":"reject","id"}` | receiver → sender | answer the offer |
| `{"t":"ack","id","bytes"}` | receiver → sender | bytes durably written so far; used for flow control |
| `{"t":"probe","id"}` | sender → receiver | after a reconnect: "where were we?" |
| `{"t":"resume","id","missing":[[from,to),…],"bytes"}` | receiver → sender | chunk index ranges still needed |
| `{"t":"done","id"}` | receiver → sender | file complete and closed |
| `{"t":"cancel","id"}` | either | stop this transfer |
| `{"t":"hello","kind","name"}` | either, on each new link | who is on this end; `kind` is `browser`, `cli` or `agent` (optional, informational) |

- `id` is a random non-zero uint32 and identifies one transfer in either direction.
- Unknown `t` values must be ignored.
- `name` is chosen by the sender and may contain `/` for files in a folder.
  Receivers must sanitise it. The CLI maps it to a path that can never leave
  the output folder.

### Data messages (channels 1–4, binary)

```
[u32 id][u32 chunk index][payload]        big-endian, 8-byte header
```

- The payload of chunk `i` belongs at byte offset `i × chunk`.
- Chunks are spread over the four channels and can arrive in any order.
- `chunk` = min(256 KiB, the remote's SCTP max message size) − 8.

### Flow

1. The sender sends `offer` and waits for `accept` or `reject`.
2. After `accept`, the sender streams all chunks, never running more than
   128 MiB ahead of the last `ack`.
3. The receiver sends `ack` every 32 MiB or every 1 s, whichever comes first,
   and `done` after the file is complete and closed.
4. **Resume.** After a new link comes up:
   - The sender `probe`s every unfinished transfer.
   - The receiver answers with `resume` (missing ranges), `done`, or `cancel`.
   - The sender re-sends only the missing chunks.
   - An `offer` that is received again is answered with the same
     `accept` or `reject`.

Files go one at a time, in either direction, on the same link.
