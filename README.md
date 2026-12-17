# overleaf_bridge

A bridge between Emacs and Overleaf. Emacs speaks the emacs-collab protocol
(`emacs-collab.el/PROTOCOL.md`, version 0) to this program over stdio; the
program speaks Overleaf's real-time protocol (socket.io 0.9 plus REST) to the
server. GPL-3.0-or-later; see NOTICE for the MIT-licensed prior art.

    overleaf_bridge            # real Overleaf
    overleaf_bridge --test     # in-process fake Overleaf, for the conformance suite
    overleaf_bridge --hooks    # real Overleaf, plus x-test-text/-pending/-drop (integration tests)
                                   # (--test also: x-test-remote-file {path, text|b64, op?:"delete"}, a file change by the service)

`open.params`: `{server, project_id | project_name, mirror_dir?}`.
`open.credentials`: `{method:"password", email, password}` or
`{method:"cookie", cookie_name?, cookie}`. Nothing is read from disk. Missing or
rejected credentials give `need_auth`. Overleaf.com (cookie login) is
implemented but untested.

## Files: the `upload` capability

Capabilities: `cursors`, `files`, `binary`, `upload`. Emacs may send, for any
path, `{"t":"file","op":"create"|"change","path":P,"text":S}` or `...,"b64":B`
(standard base64; exactly one of the two). The bridge answers
`{"t":"file_event","op":"create"|"change","path":P}` or
`{"t":"error","code":"file_failed","message":...,"path":P}`.

- `create` with text makes a doc (REST, then the text is typed in as OT; text
  over 1.5 MiB, or a failed doc create, goes through upload). `create` with
  `b64` uploads: `POST /project/:id/upload?folder_id=<folder>`, multipart
  `qqfile` (filename = basename) and `name`, with `X-Csrf-Token` and the
  session cookie. Overleaf decides doc or file itself; both answers
  (`entity_type`) are handled. Missing folders are created first.
- `change` is for a file that is not attached. A doc gets a line-level diff
  against the bridge's copy, sent as one ordinary OT update; the `file_event`
  follows when Overleaf acknowledges it (immediately if nothing differs). A
  binary file is re-uploaded under the same name, which replaces it.
- `create` on an existing path is a `change`; `change` on a missing path is a
  `create`; `op` in the answer says which happened.
- The bridge never rewrites the mirror file Emacs sent (a missing or empty one
  is filled in), except to write a merge. Remote changes of unattached files
  still reach the mirror, subject to no-clobber (below).
### Safe working-tree sync (`base`, `sha1`)

Emacs tracks, per unattached path, a *base*: the lowercase hex sha1 of the
content it and the bridge last agreed on (what the bridge last wrote into the
mirror, or last accepted from Emacs). The bridge keeps the same record and a
ring of the last 8 texts per path.

- `file {op:"change"|"create", path, text|b64, base?}`. Text with a `base`
  found in the ring (or equal to the current text) is rebased: the bridge
  diffs base->new and base->current, transforms with the service's edit first
  (PROTOCOL.md section 4 tie rule), applies the result to the current text and
  sends it. The merge is written into the mirror (forced; Emacs just sent its
  content) when remote edits were folded in. Answer:
  `file_event {op:"change", path, sha1:<hex of the merged text>, merged:true|false}`
  (`merged` only appears when a `base` was sent). A `base` that is not in the
  ring: `error {code:"conflict", path}`; nothing is written. No `base`: plain
  overwrite by diff, as before.
- Binary with a `base`: re-uploaded only if the service's current sha1 equals
  it, otherwise `error {code:"conflict"}`, the mirror is untouched and the
  service's version is kept in memory. When the mirror path is gone (Emacs
  moved its copy aside), the bridge writes the service's version and sends
  `file_event {op:"create", path, sha1}`.
- `file {op:"delete", path, base}`: deleted if the service's content has that
  sha1; otherwise `error {code:"conflict"}`, the service's version is written
  back into the mirror and `file_event {op:"create", path, sha1}` follows.
- No clobber: a remote change of an unattached path is written into the mirror
  only if the mirror file still has the base sha1 (or equals the new content).
  Otherwise it is not written and the bridge sends `file_event {op:"change",
  path, held:true}`; Emacs then sends its change with the base, which merges. A
  remote delete of a locally changed file is not applied: `file_event
  {op:"delete", path, held:true}` (Emacs re-creates it). A symlink in the
  mirror is never written through (`held:true`).
- `file {op:"restore", path}`: write the service's current content of an existing
  path into the mirror (Emacs deleted it locally) and answer `file_event
  {op:"create", path, sha1}`.
- Every `create`/`change` `file_event` carries `sha1`, except `held` ones.
  Attached docs are buffers: none of this applies to them.

- Files over 50 MiB, a file attached in Emacs, or both/neither of
  `text`/`b64` give `file_failed`.

Live checks against a real Overleaf CE: `OLB_PROJECT=<scratch project id> python3 tests/live_ce.py`
(needs `.test-credentials`; a second bridge process plays the other client).

## Layout

- `src/core.rs`: the synchronous state machine (emacs-collab sync, per-doc
  Overleaf OT client, mirror, file tree, reconnect). Talks to the network only
  through `NetCmd`/`NetEvent` (`src/net.rs`).
- `src/real.rs`, `src/sio.rs`: login, REST, socket.io 0.9 codec and client.
- `src/fake.rs`: the fake Overleaf behind the same trait (sharejs-text-ot or
  history-ot; `params.fake_history`).
- `src/ot.rs`: TextOperation (code points), UTF-16/ShareJS/history-ot conversions.
- `examples/integration.rs`: end-to-end test against a real CE
  (`OLB_INTEGRATION=1 cargo run --example integration`, optional `OLB_HISTORY=1` with `OLB_SSH_HOST` set to the ssh host running the Overleaf containers).
  Needs `.test-credentials` (JSON `{server,email,password}`, git-ignored).

## Tests

    cargo test
    python3 ../emacs-collab.el/conformance/run.py --bridge "$PWD/target/debug/overleaf_bridge"
