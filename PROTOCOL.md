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
| → | `{"type":"linked","ms":3200,"route":"lan"}` | optional: the direct link is up, after `ms`, over `lan`, `internet` or `relay`. Only for the server's connection log. An older server answers "unknown message type", which can be ignored |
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

## 4. Teams

A team is a full mesh of up to 8 members. It needs nothing new from the server.

**Lobby.** The team code is an ordinary room. The *host* (lowest `order`, then
lowest `id`, among reachable members) waits in it and meets one newcomer at a
time. Others get "room is full" and retry. If the host is unreachable for 15 s,
the next member joins the room with `create:true`. Two hosts who meet compare
`order`, and the higher one leaves. Control messages on the lobby link:

| Message | Direction | Meaning |
|---|---|---|
| `{"t":"team-hello","role":"join","id","name","commit","nonce"?}` | newcomer → host | asks to join; repeated every second until answered; `nonce` only once the host's is known |
| `{"t":"team-hello","role":"host","id","name","order","nonce"?}` | host → newcomer | this is a team; `nonce` is sent once `commit` was received |
| `{"t":"team-welcome","order","members":[{"id","name","order","secret"}]}` | host → newcomer | approved; one 32-byte base64 `secret` per member |
| `{"t":"team-reject","reason"}` | host → newcomer | turned away |

**Matching number.** Nonces are 32 random bytes and
`commit = SHA-256("sendfast-team-commit|" + newcomer nonce)`. The host checks it
when the nonce is revealed. Both sides then show six digits: the first 8 bytes
(big-endian) mod 1,000,000 of the SHA-256 of `"sendfast-team-number"` followed by,
for the host and then the newcomer: DTLS certificate SHA-256 (lowercase hex), `id`,
`name`, nonce, each prefixed with its length as a big-endian u32. A request and
its approval are only valid on the link they were made on.

The host also sends `{id,name,order,secret}` of the newcomer to each member (kind `member` below).

**Member links.** Each two members share a secret `S` and use their team ids as peer ids.

- They meet in the room whose code is the first 6 bytes of `HMAC-SHA256(S, "room")`,
  each mod 31, mapped to the room code alphabet. Both join with `create:true`,
  and leave when the link is up.
- Signal payloads are wrapped as `{"d":base64(payload),"m":base64(mac)}` with
  `mac = HMAC-SHA256(S, "signal|" + senderId + "|" + payload)`. Payloads with a
  wrong MAC are ignored. This authenticates the DTLS fingerprints in the SDP.

**Frames** on the control channel of a member link:
`{"t":"team","seq":N,"ack":M,"kind":K,"data":…}`. `seq` counts from 1 in each
direction and continues over reconnects. `ack` is the last frame received in
order; a frame without `seq` is only an ack. Frames received out of order are
dropped, and unacknowledged ones are sent again.

| `kind` | `data` |
|---|---|
| `msg` | `{"text","all"}` |
| `status` | `{"task","files","progress","updated"}` |
| `member` | `{"id","name","order","secret"}` of a newly approved member |
| `leave` | none |

Members trust each other: any member can introduce another one.
