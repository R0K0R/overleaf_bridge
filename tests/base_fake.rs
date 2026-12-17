//! Safe working-tree sync: `base` on file change/delete, merging, no-clobber,
//! conflicts (PROTOCOL.md section 6.1), against the fake server.
use overleaf_bridge::core::Bridge;
use overleaf_bridge::fake::FakeServer;
use overleaf_bridge::net::NetEvent;
use overleaf_bridge::ot;
use overleaf_bridge::sha1;
use overleaf_bridge::Backend;
use serde_json::{json, Value};
use std::path::PathBuf;
use std::time::{Duration, Instant};
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver};

const A: &str = "one\ntwo\nthree\nfour\nfive\n";
const PNG: &[u8] = b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR\xff\xfe\x00binary";

struct H {
    b: Bridge,
    s: FakeServer,
    rx: UnboundedReceiver<NetEvent>,
    out: Vec<Value>,
    dir: PathBuf,
}

fn b64(data: &[u8]) -> String {
    const T: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut s = String::new();
    for c in data.chunks(3) {
        let n = (c[0] as u32) << 16 | (*c.get(1).unwrap_or(&0) as u32) << 8 | *c.get(2).unwrap_or(&0) as u32;
        for i in 0..4 {
            if i <= c.len() {
                s.push(T[(n >> (18 - 6 * i) & 63) as usize] as char);
            } else {
                s.push('=');
            }
        }
    }
    s
}
fn sha(b: &[u8]) -> String {
    sha1::hex(b)
}

impl H {
    fn new() -> H {
        static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        let dir = std::env::temp_dir().join(format!(
            "olb-base-{}-{}",
            std::process::id(),
            N.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("a.tex"), A).unwrap();
        std::fs::write(dir.join("old.png"), PNG).unwrap();
        let (tx, rx) = unbounded_channel();
        let mut h = H {
            b: Bridge::new(true),
            s: FakeServer::new(tx),
            rx,
            out: vec![],
            dir: dir.clone(),
        };
        h.emacs(json!({"t":"hello","client":"t","version":0}));
        h.emacs(json!({"t":"open","params":{"mirror_dir":dir}}));
        assert!(h.out.iter().any(|m| m["t"] == "ready"), "{:?}", h.out);
        h.out.clear();
        h
    }
    fn settle(&mut self) {
        loop {
            let cmds = std::mem::take(&mut self.b.net_out);
            let had = !cmds.is_empty();
            for c in cmds {
                self.s.send(c);
            }
            let mut any = false;
            while let Ok(ev) = self.rx.try_recv() {
                self.b.handle_net(ev);
                any = true;
            }
            if !had && !any && self.b.net_out.is_empty() {
                break;
            }
        }
        self.out.append(&mut self.b.emacs_out);
    }
    fn emacs(&mut self, m: Value) {
        self.b.handle_emacs(m);
        self.settle();
    }
    fn tick(&mut self) {
        self.b.tick(Instant::now() + Duration::from_secs(1));
        self.settle();
    }
    /// Past the window in which a remote removal waits for a re-add.
    fn tick_late(&mut self) {
        self.b.tick(Instant::now() + Duration::from_secs(5));
        self.settle();
    }
    fn events(&self, t: &str) -> Vec<Value> {
        self.out.iter().filter(|m| m["t"] == t).cloned().collect()
    }
    fn fe(&self, op: &str, path: &str) -> Vec<Value> {
        self.events("file_event")
            .into_iter()
            .filter(|m| m["op"] == op && m["path"] == path)
            .collect()
    }
    fn read(&self, p: &str) -> Vec<u8> {
        std::fs::read(self.dir.join(p)).unwrap()
    }
    fn write(&self, p: &str, d: &[u8]) {
        std::fs::write(self.dir.join(p), d).unwrap();
    }
    fn doc(&self, name: &str) -> String {
        self.s.doc_text(&self.s.doc_id_by_name(name).unwrap()).unwrap()
    }
    /// A remote edit inserting `ins` at char `at`.
    fn remote_insert(&mut self, name: &str, at: usize, ins: &str) {
        let id = self.s.doc_id_by_name(name).unwrap();
        let len = self.doc(name).chars().count();
        self.s.other_edit(&id, ot::from_change(len, at, 0, ins).unwrap()).unwrap();
        self.settle();
    }
}

#[test]
fn change_with_base_merges_remote_edits() {
    let mut h = H::new();
    // the service gets an edit at line 5 ...
    h.remote_insert("a.tex", A.chars().count() - 1, "!");
    h.tick();
    assert_eq!(h.doc("a.tex"), "one\ntwo\nthree\nfour\nfive!\n");
    h.out.clear();
    // ... while Emacs, still on the old base, edited line 2 and saved
    let local = "one\nTWO\nthree\nfour\nfive\n";
    h.write("a.tex", local.as_bytes());
    // (the mirror holds the remote write only if Emacs had not saved first;
    // here Emacs saved before the bridge wrote, so the write was held)
    h.emacs(json!({"t":"file","op":"change","path":"a.tex","text":local,"base":sha(A.as_bytes())}));
    let merged = "one\nTWO\nthree\nfour\nfive!\n";
    assert_eq!(h.doc("a.tex"), merged);
    let ev = h.fe("change", "a.tex");
    assert_eq!(ev.len(), 1, "{:?}", h.out);
    assert_eq!(ev[0]["merged"], true);
    assert_eq!(ev[0]["sha1"], sha(merged.as_bytes()));
    assert_eq!(h.read("a.tex"), merged.as_bytes());
    assert!(h.events("error").is_empty(), "{:?}", h.out);
}

#[test]
fn remote_change_while_local_differs_is_held_then_merged_same_line() {
    let mut h = H::new();
    let local = "one\ntwo and local\nthree\nfour\nfive\n";
    h.write("a.tex", local.as_bytes()); // unsent local edit
    h.remote_insert("a.tex", 7, " and remote"); // after "one\ntwo"
    h.tick();
    assert_eq!(h.doc("a.tex"), "one\ntwo and remote\nthree\nfour\nfive\n");
    assert_eq!(h.read("a.tex"), local.as_bytes(), "never clobbered");
    let ev = h.fe("change", "a.tex");
    assert_eq!(ev.len(), 1, "{:?}", h.out);
    assert_eq!(ev[0]["held"], true);
    assert!(ev[0].get("sha1").is_none());
    // Emacs now sends its change on the old base: both edits end up in the doc
    h.out.clear();
    h.emacs(json!({"t":"file","op":"change","path":"a.tex","text":local,"base":sha(A.as_bytes())}));
    let d = h.doc("a.tex");
    assert!(d.contains("and remote") && d.contains("and local"), "{d:?}");
    assert_eq!(h.read("a.tex"), d.as_bytes());
    let ev = h.fe("change", "a.tex");
    assert_eq!(ev[0]["merged"], true);
    assert_eq!(ev[0]["sha1"], sha(d.as_bytes()));
}

#[test]
fn stale_base_within_the_ring_still_merges() {
    let mut h = H::new();
    // three remote edits are written into the mirror: base moves on, the ring keeps the old ones
    for i in 0..3 {
        h.remote_insert("a.tex", 0, &format!("r{i}\n"));
        h.tick();
    }
    let cur = h.doc("a.tex");
    assert_eq!(h.read("a.tex"), cur.as_bytes());
    h.out.clear();
    // Emacs edits on top of the very first version
    let local = A.replace("five", "FIVE");
    h.write("a.tex", local.as_bytes());
    h.emacs(json!({"t":"file","op":"change","path":"a.tex","text":local,"base":sha(A.as_bytes())}));
    assert_eq!(h.doc("a.tex"), format!("r2\nr1\nr0\n{}", local));
    assert_eq!(h.fe("change", "a.tex")[0]["merged"], true);
    assert!(h.events("error").is_empty(), "{:?}", h.out);
}

#[test]
fn unknown_base_is_a_conflict() {
    let mut h = H::new();
    h.write("a.tex", b"mine\n");
    h.emacs(json!({"t":"file","op":"change","path":"a.tex","text":"mine\n","base":sha(b"never seen")}));
    let errs = h.events("error");
    assert_eq!(errs.len(), 1, "{:?}", h.out);
    assert_eq!(errs[0]["code"], "conflict");
    assert_eq!(errs[0]["path"], "a.tex");
    assert_eq!(h.doc("a.tex"), A, "service untouched");
    assert_eq!(h.read("a.tex"), b"mine\n", "mirror untouched");
    // Emacs moves its copy away: the service's version comes back
    std::fs::rename(h.dir.join("a.tex"), h.dir.join("a.conflict.tex")).unwrap();
    h.out.clear();
    h.tick();
    assert_eq!(h.read("a.tex"), A.as_bytes());
    let ev = h.fe("create", "a.tex");
    assert_eq!(ev.len(), 1, "{:?}", h.out);
    assert_eq!(ev[0]["sha1"], sha(A.as_bytes()));
}

#[test]
fn binary_change_with_matching_base_uploads_and_reports_sha1() {
    let mut h = H::new();
    let new: Vec<u8> = (0..=255u8).collect();
    h.write("old.png", &new);
    h.emacs(json!({"t":"file","op":"change","path":"old.png","b64":b64(&new),"base":sha(PNG)}));
    assert!(h.events("error").is_empty(), "{:?}", h.out);
    let ev = h.fe("change", "old.png");
    assert_eq!(ev.len(), 1);
    assert_eq!(ev[0]["sha1"], sha(&new));
    assert_eq!(h.s.file_bytes(&h.s.file_id_by_name("old.png").unwrap()).unwrap(), new);
}

#[test]
fn binary_conflict_then_local_copy_moved_restores_remote() {
    let mut h = H::new();
    // the service replaced the image; Emacs has unsent edits of its own
    let theirs = b"\x89PNG-theirs\0".to_vec();
    let mine = b"\x89PNG-mine\0".to_vec();
    h.write("old.png", &mine);
    h.s.other_replace_file("old.png", &theirs);
    h.settle();
    h.tick();
    // no clobber: the mirror still has Emacs's bytes, Emacs is told it was held
    assert_eq!(h.read("old.png"), mine);
    let held = h.fe("change", "old.png");
    assert!(held.iter().any(|e| e["held"] == true), "{:?}", h.out);
    h.out.clear();
    h.emacs(json!({"t":"file","op":"change","path":"old.png","b64":b64(&mine),"base":sha(PNG)}));
    let errs = h.events("error");
    assert_eq!(errs.len(), 1, "{:?}", h.out);
    assert_eq!(errs[0]["code"], "conflict");
    assert_eq!(h.read("old.png"), mine, "mirror untouched");
    assert_eq!(h.s.file_bytes(&h.s.file_id_by_name("old.png").unwrap()).unwrap(), theirs);
    // Emacs saves a conflict copy and removes the original: the remote version is rewritten
    std::fs::rename(h.dir.join("old.png"), h.dir.join("old.conflict.png")).unwrap();
    h.out.clear();
    h.tick();
    assert_eq!(h.read("old.png"), theirs);
    let ev = h.fe("create", "old.png");
    assert_eq!(ev.len(), 1, "{:?}", h.out);
    assert_eq!(ev[0]["sha1"], sha(&theirs));
}

#[test]
fn remote_delete_while_local_changed_is_held() {
    let mut h = H::new();
    h.write("a.tex", b"local work\n");
    let id = h.s.doc_id_by_name("a.tex").unwrap();
    h.s.other_delete(&id);
    h.settle();
    assert!(h.fe("delete", "a.tex").is_empty(), "held back while a replace is possible");
    h.tick_late();
    assert_eq!(h.read("a.tex"), b"local work\n", "kept");
    let ev = h.fe("delete", "a.tex");
    assert_eq!(ev.len(), 1);
    assert_eq!(ev[0]["held"], true);
    // an unchanged file is deleted as usual
    h.out.clear();
    let id = h.s.file_id_by_name("old.png").unwrap();
    h.s.other_delete(&id);
    h.settle();
    h.tick_late();
    assert!(!h.dir.join("old.png").exists());
    let ev = h.fe("delete", "old.png");
    assert_eq!(ev.len(), 1);
    assert!(ev[0].get("held").is_none());
}

#[test]
fn delete_with_matching_base_deletes() {
    let mut h = H::new();
    std::fs::remove_file(h.dir.join("a.tex")).unwrap();
    h.emacs(json!({"t":"file","op":"delete","path":"a.tex","base":sha(A.as_bytes())}));
    assert!(h.s.doc_id_by_name("a.tex").is_none());
    assert!(h.events("error").is_empty(), "{:?}", h.out);
    assert_eq!(h.fe("delete", "a.tex").len(), 1);
}

#[test]
fn delete_with_base_mismatch_conflicts_and_restores_text() {
    let mut h = H::new();
    h.remote_insert("a.tex", 0, "REMOTE\n");
    h.tick();
    std::fs::remove_file(h.dir.join("a.tex")).unwrap(); // Emacs deleted it
    h.out.clear();
    h.emacs(json!({"t":"file","op":"delete","path":"a.tex","base":sha(A.as_bytes())}));
    let errs = h.events("error");
    assert_eq!(errs.len(), 1, "{:?}", h.out);
    assert_eq!(errs[0]["code"], "conflict");
    assert!(h.s.doc_id_by_name("a.tex").is_some(), "service keeps the file");
    let cur = format!("REMOTE\n{A}");
    assert_eq!(h.read("a.tex"), cur.as_bytes());
    let ev = h.fe("create", "a.tex");
    assert_eq!(ev.len(), 1);
    assert_eq!(ev[0]["sha1"], sha(cur.as_bytes()));
}

#[test]
fn delete_with_base_mismatch_conflicts_and_restores_binary() {
    let mut h = H::new();
    let theirs = b"\x89PNG-theirs\0".to_vec();
    h.s.other_replace_file("old.png", &theirs);
    h.settle();
    h.tick();
    std::fs::remove_file(h.dir.join("old.png")).unwrap();
    h.out.clear();
    h.emacs(json!({"t":"file","op":"delete","path":"old.png","base":sha(PNG)}));
    assert_eq!(h.events("error")[0]["code"], "conflict", "{:?}", h.out);
    assert!(h.s.file_id_by_name("old.png").is_some());
    assert_eq!(h.read("old.png"), theirs);
    assert_eq!(h.fe("create", "old.png")[0]["sha1"], sha(&theirs));
}

#[test]
fn every_create_and_change_event_carries_sha1() {
    let mut h = H::new();
    h.emacs(json!({"t":"file","op":"create","path":"n.tex","text":"hello\n"}));
    h.emacs(json!({"t":"file","op":"create","path":"p.png","b64":b64(PNG)}));
    h.emacs(json!({"t":"file","op":"change","path":"n.tex","text":"hello\nworld\n"}));
    h.remote_insert("a.tex", 0, "X");
    h.tick();
    let evs = h.events("file_event");
    assert!(evs.len() >= 4);
    for e in evs.iter().filter(|e| e["op"] == "create" || e["op"] == "change") {
        assert!(e["sha1"].is_string() || e["held"] == true, "{e}");
    }
    assert_eq!(h.fe("create", "n.tex")[0]["sha1"], sha(b"hello\n"));
    assert_eq!(h.fe("change", "n.tex")[0]["sha1"], sha(b"hello\nworld\n"));
    assert_eq!(h.fe("create", "p.png")[0]["sha1"], sha(PNG));
}

#[test]
#[cfg(unix)]
fn symlinked_mirror_path_is_never_written_through() {
    let mut h = H::new();
    let target = h.dir.parent().unwrap().join(format!("olb-target-{}", std::process::id()));
    std::fs::write(&target, A).unwrap();
    std::fs::remove_file(h.dir.join("a.tex")).unwrap();
    std::os::unix::fs::symlink(&target, h.dir.join("a.tex")).unwrap();
    h.remote_insert("a.tex", 0, "X");
    h.tick();
    assert_eq!(std::fs::read(&target).unwrap(), A.as_bytes());
    assert!(std::fs::symlink_metadata(h.dir.join("a.tex")).unwrap().file_type().is_symlink());
    let ev = h.fe("change", "a.tex");
    assert!(ev.iter().any(|e| e["held"] == true), "{:?}", h.out);
    let _ = std::fs::remove_file(&target);
}

#[test]
fn restore_rewrites_a_locally_deleted_file() {
    let mut h = H::new();
    std::fs::remove_file(h.dir.join("a.tex")).unwrap();
    std::fs::remove_file(h.dir.join("old.png")).unwrap();
    h.emacs(json!({"t":"file","op":"restore","path":"a.tex"}));
    h.emacs(json!({"t":"file","op":"restore","path":"old.png"}));
    assert_eq!(h.read("a.tex"), A.as_bytes());
    assert_eq!(h.read("old.png"), PNG);
    assert_eq!(h.fe("create", "a.tex")[0]["sha1"], sha(A.as_bytes()));
    assert_eq!(h.fe("create", "old.png")[0]["sha1"], sha(PNG));
}

#[test]
fn replace_of_a_binary_with_local_change_is_held_not_deleted() {
    let mut h = H::new();
    let theirs = b"\x89PNG-theirs\0".to_vec();
    let mine = b"\x89PNG-mine\0".to_vec();
    h.write("old.png", &mine);
    h.s.other_replace_file("old.png", &theirs);
    h.settle();
    h.tick_late();
    assert!(h.fe("delete", "old.png").is_empty(), "a replace is no delete: {:?}", h.out);
    assert_eq!(h.read("old.png"), mine, "local bytes kept");
    let ev = h.fe("change", "old.png");
    assert!(ev.iter().any(|e| e["held"] == true), "{:?}", h.out);
    h.out.clear();
    h.emacs(json!({"t":"file","op":"change","path":"old.png","b64":b64(&mine),"base":sha(PNG)}));
    let errs = h.events("error");
    assert_eq!(errs.len(), 1, "{:?}", h.out);
    assert_eq!(errs[0]["code"], "conflict");
    assert_eq!(h.s.file_bytes(&h.s.file_id_by_name("old.png").unwrap()).unwrap(), theirs);
}

#[test]
fn replace_of_an_unchanged_binary_writes_it_and_reports_change() {
    let mut h = H::new();
    let theirs = b"\x89PNG-theirs\0".to_vec();
    h.s.other_replace_file("old.png", &theirs);
    h.settle();
    h.tick_late();
    assert!(h.fe("delete", "old.png").is_empty(), "{:?}", h.out);
    assert!(h.fe("create", "old.png").is_empty(), "{:?}", h.out);
    assert_eq!(h.read("old.png"), theirs);
    let ev = h.fe("change", "old.png");
    assert_eq!(ev.len(), 1, "{:?}", h.out);
    assert_eq!(ev[0]["sha1"], sha(&theirs));
}

#[test]
fn emacs_change_during_a_held_removal_waits_for_the_replace() {
    let mut h = H::new();
    let theirs = b"\x89PNG-theirs\0".to_vec();
    let mine = b"\x89PNG-mine\0".to_vec();
    h.write("old.png", &mine);
    let id = h.s.file_id_by_name("old.png").unwrap();
    h.s.other_delete(&id);
    h.settle();
    // Emacs's own change arrives while the removal is held: it must not
    // upload over what the service is about to have
    h.emacs(json!({"t":"file","op":"change","path":"old.png","b64":b64(&mine),"base":sha(PNG)}));
    assert!(h.s.uploads.is_empty(), "no upload yet");
    h.s.other_replace_file("old.png", &theirs);
    h.settle();
    assert!(h.s.uploads.is_empty(), "never uploaded: {:?}", h.s.uploads.len());
    assert_eq!(h.events("error").iter().filter(|e| e["code"] == "conflict").count(), 1, "{:?}", h.out);
    assert_eq!(h.s.file_bytes(&h.s.file_id_by_name("old.png").unwrap()).unwrap(), theirs);
}

#[test]
fn a_real_delete_still_arrives_after_the_window() {
    let mut h = H::new();
    let id = h.s.file_id_by_name("old.png").unwrap();
    h.s.other_delete(&id);
    h.settle();
    assert!(h.fe("delete", "old.png").is_empty());
    h.tick_late();
    assert_eq!(h.fe("delete", "old.png").len(), 1);
}
