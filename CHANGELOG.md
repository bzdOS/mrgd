# Changelog

## 0.1.3

**This is a security fix: update at once.**

Nodes of one cluster still trust each other: do not share a cluster with a node
you do not control.

Changes of behaviour:

- Nodes with a hub mirror (`MATRIX_HS_HUBD_HUB_DIR`): `/_mrgd/hub_state` and
  `/_mrgd/hub_sync` answer operators only, and are closed while no operator is
  named. Name them before you update, comma separated, as full user ids:
  `MATRIX_HS_HUBD_OPERATORS=@alice:example.org,@bob:example.org`, then restart
  the node.
- A redaction applies to events of the room it is sent to, and `/messages` shows
  it in older history too.
- Typing notices and read receipts come only from rooms the user has joined; a
  private read receipt goes to its author only.
- `/messages` returns at most 1000 events per page.
- `createRoom` for a room that exists is refused (`M_ROOM_IN_USE`) unless its
  creator asks, and so is a room alias that is taken.
- `keys/claim` needs an access token.
- `keys/signatures/upload` takes only the sender's own signatures.
- A `device_id` with `|`, with control characters or longer than 255 bytes is
  refused. A session whose `device_id` has `|` has to log in again.
- Thumbnails are never larger than the original, nor than 2048 pixels a side.
  An image over 16384 pixels a side, or one that needs more than 256 MiB to
  decode, gets no thumbnail.
- An event from another node goes only into the room it belongs to.
- A node drops old events only by its own limit
  (`MATRIX_HS_ROOMLOG_MAX_EVENTS`); what a peer dropped no longer removes them
  here.
- Files with room secrets are created readable by their owner only and are
  replaced whole.
- Long or unusual names are handled without errors, and a request that fails
  inside the server no longer breaks the ones after it.
- Links in the hub repository are not followed, neither when it is written nor
  when it is read.
- Deeply nested JSON is refused. Libraries with known flaws are updated.
- A downloaded file never runs in a browser as a page of the server: only
  pictures, video and sound are shown in place, the rest is saved.
- Reading media needs no token yet, under `/_matrix/client/v1/media` too:
  players of released clients send none. It will be asked for later.
- A few thumbnails are made at a time, and none of an image over 32 MiB or
  50 megapixels.
- Journals and data directories are for the server's own account only
  (directories 0700, files 0600); what is already there is closed at start.
  What cannot be closed is counted in the log and does not stop the start.
- A first start without the data directory keeps its signing key; a node that
  cannot keep the key does not start, instead of taking a new one.
- A push gateway is dialled only over http or https, without following
  redirects, and not at a loopback, private or link-local address. A gateway of
  your own at such an address is named in `MATRIX_HS_PUSH_ALLOW_HOSTS`
  (`host` or `host:port`, comma-separated).
- A hub repository whose files have other than ordinary names (`..`, a slash or
  a backslash in a name, a spelling of `.git`) is refused as a whole, and
  nothing on disk is changed. A project slug must be such a name too.
- A hub package writes only in the actions its built-in plugin declares as
  writing.
- A hub first loaded without its history now takes one commit in each exchange
  and puts small pack files together.
- A hub restored from a copy, or joined again under its name, is taken by the
  repository again instead of being refused for good.
- For plugin authors: `hub_task_cards(room, {"stage", "branch"})` and
  `hub_task_card(id, keys)` put the named fields the core does not know under
  `extra` while the task is open; without keys a card has none. Within bounds,
  what was written last stays. A card also carries `review` while a project has
  not yet agreed.
- What was read on one device is read on the user's others at once: receipts, the
  fully-read marker (now in `/sync` and `GET .../account_data/m.fully_read`),
  typing, account data and tags take a place in the sync stream. They wake a
  waiting `/sync`, move its token and are told once, not repeated in every
  answer. The end of typing and the removal of the last tag are told too.
  `PUT .../account_data/m.fully_read` is refused: use `/read_markers`.

## 0.1.2

**Update at once.** This is a security fix for 0.1.0 and 0.1.1: the permission
checks in rooms are fixed.

Nodes of one cluster trust each other. Do not share a cluster with a node you do
not control.

Changes of behaviour:

- In direct chats made by 0.1.0 or 0.1.1 the other person has level 0: they can
  send and redact their own messages, but no longer rename the room, pin, turn
  encryption on or invite. The one who made the chat can give them those rights
  by raising their level to 50 ("Moderator" in Element). New
  `trusted_private_chat` rooms give both sides 100.
- Inviting needs the room's `invite` level, which is 50 in rooms made by this
  server: ordinary members cannot invite.
- State that ordinary members set, such as call membership, needs 50 as well,
  unless the room's power levels say otherwise. `createRoom` now takes
  `power_level_content_override`.
- The username `hubd` belongs to the hub bridge and cannot be registered. To see
  whether somebody registered it before, run
  `grep -c '"localpart":"hubd"' "$MATRIX_HS_DATA_DIR/accounts.jsonl"`; anything
  but `0` is such an account. To shut it out, stop the server, add the line
  `{"localpart":"hubd","deactivated":true}` to `account_state.jsonl` in the same
  directory and start it again.

## 0.1.1

- Loading a room journal at start takes time in proportion to its length, not to
  its square; `/sync` and `/messages` render only the events they return.
- An event stored without signing data no longer leaves the events after it
  unsigned on the next start (past 1 MiB of records), which other nodes
  refused.
- A restart no longer loses what a client was told is saved: account data
  (including the encryption recovery key and direct-chat list), room tags, read
  receipts and markers, cross-signing keys and signatures, room reports, and
  devices that logged in without encryption keys (their tokens kept working but
  they could not be listed or signed out). Devices lost that way before appear
  again as soon as they are used. State saved by 0.1.0 in memory only is not
  recovered: clients set it again.
- After a server restart a client that keeps its sync token gets what it has not
  had yet; before, it got nothing new until it logged in again. A to-device
  message (end-to-end keys travel in them) stays until the client's next request
  confirms it (a token now names the node that issued it, so a client that moves
  between nodes acknowledges nothing by another node's token), and `/sync` no
  longer hands out a message twice when it arrives
  while the answer is being built.
- A message sent again because its answer got lost is no longer posted twice,
  also after a server restart; the sending device sees its transaction id.
- Security: changing the password now logs out every other session, unless the
  client sends `"logout_devices": false`.
- Notifications survive a server restart. Each belongs to the session that set
  it: it ends with a logout, a removed device or a password change made from
  another session.
- A journal left with an unfinished line by a failed write no longer swallows the
  record written after it.
- A node that missed a message no longer falls silently behind: it asks the
  other nodes for it until it has it, and the hub status lists what it waits
  for.
- Security: one one-time registration token could open several accounts when
  registrations arrived at the same time; it now opens one.
- Deactivating an account now lasts: it survives a restart, ends every session,
  keeps the name taken and asks for the password.
- Tokens revoked by logging out everywhere stay revoked after a restart.
- A data file that exists but cannot be read now stops the start, naming the
  file: the server no longer runs without the accounts, keys, key backup,
  aliases or invites in it, or writes over them. An unreadable media file only
  gets a log line.
- State files are replaced only after the new content is written and synced.
- When the disk takes no more, nothing is confirmed that a restart would lose:
  a change that cannot be written is refused (507, or 500) and not applied. A
  room event that was already taken in stays in memory and is written as soon as
  there is room; until then changes get 507, reads work, nothing is taken from
  other nodes, and the repeat of a request succeeds by itself afterwards. A
  logout takes effect at once even when it cannot be saved.
- A half-written `pending_invites.json` left by 0.1.0 is set aside instead of
  stopping the start.
- Plugins can read the hub's resource cards with `hub_resources`: names, kinds
  and the links between them.
- The status of a joined hub says how it is reached: `"transport"` is `"disk"`
  or `"ssh"`.

## 0.1.0

The first tagged release. mrgd is a message and state bus between your own
machines, and a small Matrix homeserver through which you look at it.

### What you get

- **A homeserver for your own use.** Ordinary Matrix clients can register, log
  in, chat, send files, use end-to-end encryption with cross-signing and key
  backup, report messages and remove their devices.
- **Several nodes, no leader.** With the `cluster` feature every node accepts
  writes. A node that was off or cut off catches up when it returns, and media
  uploaded on one node can be read from another.
- **Links that survive filtering.** Nodes can reach each other over a LAN, an
  ssh tunnel or an obfuscated transport.
- **A socket for agents.** One account per tenant, each worker a device, no
  passwords.
- **A shared hub for people and agents.** Projects, tasks and journals of a
  [hubd](https://github.com/bzdOS/hubd) hub travel between machines. An
  application can embed the hub, keep it in a git repository and sync it over
  ssh without any external program. A device can also take the hub from a node
  with a one-time invite.
- **Plugins in a sandbox.** Lua with limits on memory and processor time. The
  hub plugin lives in [hubd](https://github.com/bzdOS/hubd), directory
  `plugin/`, and is attached at run time: an application passes it when it opens
  the hub, the server loads it from `MATRIX_HS_SCRIPTS_DIR`.

### Changed since the last public sync

- In the `cluster` build, registration was open when no token file was set. It
  is now closed; whoever relied on it sets
  `MATRIX_HS_REGISTRATION_TOKEN_FILE`, or, for tests on a loopback listener,
  `MATRIX_HS_REGISTRATION=open`. The embedded C entry point follows the same
  rule.

### Limits

- No Matrix federation and no Matrix state resolution: conflicting room state is
  settled by the latest write, checked against power levels.
- Only the parts of the client API that real clients were seen to use.
- A room keeps 10000 events by default.
- No prebuilt binaries: build from source.
- Before 1.0, the wire format and the data layout may change.
