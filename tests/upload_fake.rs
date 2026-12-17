//! `file create` (text or b64) and `file change` of unattached files, against
//! the fake server; plus the shape of the real multipart upload request.
use overleaf_bridge::core::Bridge;
use overleaf_bridge::fake::FakeServer;
use overleaf_bridge::net::NetEvent;
use overleaf_bridge::ot;
use overleaf_bridge::Backend;
use serde_json::{json, Value};
use std::path::PathBuf;
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver};

const PNG: &[u8] = b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR\xff\xfe\x00binary";

struct H {
    b: Bridge,
    s: FakeServer,
    rx: UnboundedReceiver<NetEvent>,
    out: Vec<Value>,
    dir: PathBuf,
}

fn b64(data: &[u8]) -> String {
    const A: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut s = String::new();
    for c in data.chunks(3) {
        let n = (c[0] as u32) << 16 | (*c.get(1).unwrap_or(&0) as u32) << 8 | *c.get(2).unwrap_or(&0) as u32;
        for i in 0..4 {
            if i <= c.len() {
                s.push(A[(n >> (18 - 6 * i) & 63) as usize] as char);
            } else {
                s.push('=');
            }
        }
    }
    s
}

impl H {
    fn new() -> H {
        static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        let dir = std::env::temp_dir().join(format!(
            "olb-up-{}-{}",
            std::process::id(),
            N.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("a.tex"), "one\ntwo\nthree\nfour\nfive\n").unwrap();
        std::fs::write(dir.join("old.png"), PNG).unwrap();
        let (tx, rx) = unbounded_channel();
        let mut h = H {
            b: Bridge::new(true),
            s: FakeServer::new(tx),
            rx,
            out: vec![],
            dir: dir.clone(),
        };
        let m = json!({"t":"hello","client":"t","version":0});
        h.emacs(m);
        assert!(h.out.iter().any(|m| m["t"] == "hello" && m["capabilities"].as_array().unwrap().contains(&json!("upload"))));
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
    fn events(&self, t: &str) -> Vec<Value> {
        self.out.iter().filter(|m| m["t"] == t).cloned().collect()
    }
    fn file_events(&self, op: &str, path: &str) -> usize {
        self.events("file_event")
            .iter()
            .filter(|m| m["op"] == op && m["path"] == path)
            .count()
    }
    fn read(&self, p: &str) -> Vec<u8> {
        std::fs::read(self.dir.join(p)).unwrap()
    }
    fn doc(&self, name: &str) -> String {
        self.s.doc_text(&self.s.doc_id_by_name(name).unwrap()).unwrap()
    }
}

#[test]
fn create_b64_binary_uploads_into_new_folder() {
    let mut h = H::new();
    // Emacs wrote the file to the mirror itself
    std::fs::create_dir_all(h.dir.join("figs")).unwrap();
    std::fs::write(h.dir.join("figs/p.png"), PNG).unwrap();
    h.emacs(json!({"t":"file","op":"create","path":"figs/p.png","b64":b64(PNG)}));
    assert_eq!(h.s.uploads.len(), 1);
    assert_eq!(h.s.uploads[0].1, "p.png");
    let id = h.s.file_id_by_name("p.png").expect("file in the tree");
    assert_eq!(h.s.file_bytes(&id).unwrap(), PNG);
    assert_eq!(h.file_events("create", "figs/p.png"), 1, "{:?}", h.out);
    assert!(h.events("error").is_empty(), "{:?}", h.out);
    assert_eq!(h.read("figs/p.png"), PNG);
    // the bridge knows it: a later change finds the same entity
    h.emacs(json!({"t":"file","op":"change","path":"figs/p.png","b64":b64(b"xx\0yy")}));
    assert_eq!(h.file_events("change", "figs/p.png"), 1);
}

#[test]
fn create_b64_with_text_extension_becomes_a_doc() {
    let mut h = H::new();
    h.emacs(json!({"t":"file","op":"create","path":"n.tex","b64":b64("héllo\n".as_bytes())}));
    assert_eq!(h.doc("n.tex"), "héllo\n");
    assert_eq!(h.file_events("create", "n.tex"), 1, "{:?}", h.out);
    // a doc entity: Emacs can attach it
    h.emacs(json!({"t":"attach","path":"n.tex"}));
    assert_eq!(h.events("doc").len(), 1);
    assert_eq!(h.events("doc")[0]["text"], "héllo\n");
}

#[test]
fn create_text_makes_a_doc_and_leaves_the_mirror_alone() {
    let mut h = H::new();
    std::fs::write(h.dir.join("c.tex"), "EMACS-CONTENT").unwrap();
    h.emacs(json!({"t":"file","op":"create","path":"c.tex","text":"EMACS-CONTENT"}));
    assert_eq!(h.doc("c.tex"), "EMACS-CONTENT");
    assert!(h.s.uploads.is_empty());
    assert_eq!(h.read("c.tex"), b"EMACS-CONTENT");
    assert_eq!(h.file_events("create", "c.tex"), 1);
    assert_eq!(h.file_events("change", "c.tex"), 0, "{:?}", h.out);
}

#[test]
fn create_huge_text_is_uploaded() {
    let mut h = H::new();
    let big = "x".repeat(1600 * 1024);
    h.emacs(json!({"t":"file","op":"create","path":"big.tex","text":big}));
    assert_eq!(h.s.uploads.len(), 1);
    assert_eq!(h.doc("big.tex").len(), big.len());
    assert_eq!(h.file_events("create", "big.tex"), 1);
}

#[test]
fn change_text_sends_an_ot_diff() {
    let mut h = H::new();
    let id = h.s.doc_id_by_name("a.tex").unwrap();
    let v0 = h.s.doc_version(&id);
    std::fs::write(h.dir.join("a.tex"), "one\nTWO\nthree\nfour\nFIVE!\n").unwrap();
    h.emacs(json!({"t":"file","op":"change","path":"a.tex","text":"one\nTWO\nthree\nfour\nFIVE!\n"}));
    assert_eq!(h.doc("a.tex"), "one\nTWO\nthree\nfour\nFIVE!\n");
    assert_eq!(h.s.doc_version(&id), v0 + 1, "one update");
    assert_eq!(h.file_events("change", "a.tex"), 1, "{:?}", h.out);
    assert_eq!(h.read("a.tex"), b"one\nTWO\nthree\nfour\nFIVE!\n", "mirror must not be rewritten");
    assert!(h.events("error").is_empty());
    // a concurrent remote edit in the untouched middle merges in and still
    // reaches the mirror
    h.out.clear();
    let len = h.doc("a.tex").chars().count();
    let at = "one\nTWO\nthree\n".chars().count();
    h.s.other_edit(&id, ot::from_change(len, at, 0, "REMOTE\n").unwrap()).unwrap();
    h.settle();
    h.b.tick(std::time::Instant::now() + std::time::Duration::from_secs(1));
    h.settle();
    assert_eq!(
        String::from_utf8(h.read("a.tex")).unwrap(),
        "one\nTWO\nthree\nREMOTE\nfour\nFIVE!\n"
    );
    assert!(h.file_events("change", "a.tex") >= 1);
}

#[test]
fn change_text_keeps_remote_edits_between_hunks() {
    let mut h = H::new();
    let id = h.s.doc_id_by_name("a.tex").unwrap();
    h.s.hold_acks = true;
    h.emacs(json!({"t":"file","op":"change","path":"a.tex","text":"ONE\ntwo\nthree\nfour\nFIVE\n"}));
    assert_eq!(h.file_events("change", "a.tex"), 0, "no event before the ack");
    let len = h.doc("a.tex").chars().count();
    h.s.other_edit(&id, ot::from_change(len, 8, 0, "MID\n").unwrap()).unwrap();
    h.s.hold_acks = false;
    h.s.release_held();
    h.settle();
    assert_eq!(h.doc("a.tex"), "ONE\ntwo\nMID\nthree\nfour\nFIVE\n");
    assert!(h.file_events("change", "a.tex") >= 1);
}

#[test]
fn change_binary_replaces_the_file() {
    let mut h = H::new();
    let old = h.s.file_id_by_name("old.png").unwrap();
    let new_bytes: Vec<u8> = (0..=255u8).collect();
    std::fs::write(h.dir.join("old.png"), &new_bytes).unwrap();
    h.emacs(json!({"t":"file","op":"change","path":"old.png","b64":b64(&new_bytes)}));
    let id = h.s.file_id_by_name("old.png").unwrap();
    assert_ne!(id, old, "Overleaf replaces the entity");
    assert_eq!(h.s.file_bytes(&id).unwrap(), new_bytes);
    assert_eq!(h.file_events("change", "old.png"), 1, "{:?}", h.out);
    assert_eq!(h.file_events("delete", "old.png"), 0, "{:?}", h.out);
    assert_eq!(h.file_events("create", "old.png"), 0, "{:?}", h.out);
    assert_eq!(h.read("old.png"), new_bytes);
    assert!(h.events("error").is_empty());
    // the bridge tracks the new entity: deleting by path works
    h.emacs(json!({"t":"file","op":"delete","path":"old.png"}));
    assert!(h.s.file_id_by_name("old.png").is_none());
}

#[test]
fn create_of_existing_path_is_a_change() {
    let mut h = H::new();
    h.emacs(json!({"t":"file","op":"create","path":"a.tex","text":"new\n"}));
    assert_eq!(h.doc("a.tex"), "new\n");
    assert_eq!(h.file_events("change", "a.tex"), 1);
    assert_eq!(h.file_events("create", "a.tex"), 0);
    assert!(h.events("error").is_empty(), "{:?}", h.out);
    h.emacs(json!({"t":"file","op":"create","path":"old.png","b64":b64(b"\0new")}));
    assert_eq!(h.s.file_bytes(&h.s.file_id_by_name("old.png").unwrap()).unwrap(), b"\0new");
    assert_eq!(h.file_events("change", "old.png"), 1);
}

#[test]
fn unchanged_content_is_a_noop_but_answered() {
    let mut h = H::new();
    let id = h.s.doc_id_by_name("a.tex").unwrap();
    let v0 = h.s.doc_version(&id);
    h.emacs(json!({"t":"file","op":"change","path":"a.tex","text":"one\ntwo\nthree\nfour\nfive\n"}));
    assert_eq!(h.s.doc_version(&id), v0);
    assert_eq!(h.file_events("change", "a.tex"), 1);
}

#[test]
fn bad_requests_fail_with_file_failed() {
    let mut h = H::new();
    h.emacs(json!({"t":"file","op":"change","path":"a.tex"}));
    h.emacs(json!({"t":"file","op":"create","path":"z.bin","text":"a","b64":"AA=="}));
    h.emacs(json!({"t":"file","op":"create","path":"z.bin","b64":"!!!"}));
    let errs = h.events("error");
    assert_eq!(errs.len(), 3, "{:?}", h.out);
    assert!(errs.iter().all(|e| e["code"] == "file_failed"));
    // an attached file is refused
    h.out.clear();
    h.emacs(json!({"t":"attach","path":"a.tex"}));
    h.emacs(json!({"t":"file","op":"change","path":"a.tex","text":"x"}));
    assert_eq!(h.events("error").len(), 1);
}

#[test]
fn too_large_is_refused() {
    let mut h = H::new();
    let big = vec![7u8; 51 * 1024 * 1024];
    h.emacs(json!({"t":"file","op":"create","path":"huge.bin","b64":b64(&big)}));
    let errs = h.events("error");
    assert_eq!(errs.len(), 1, "{:?}", errs);
    assert_eq!(errs[0]["code"], "file_failed");
    assert!(h.s.uploads.is_empty());
}

#[test]
fn diff_is_correct_on_random_texts() {
    use rand::{Rng, SeedableRng};
    let mut r = rand::rngs::StdRng::seed_from_u64(7);
    for _ in 0..500 {
        let mk = |r: &mut rand::rngs::StdRng| -> Vec<char> {
            (0..r.gen_range(0..40)).map(|_| ['a', 'b', '\n', 'é'][r.gen_range(0..4)]).collect()
        };
        let (a, b) = (mk(&mut r), mk(&mut r));
        let op = ot::diff(&a, &b);
        assert_eq!(ot::apply(&a, &op).unwrap(), b, "{a:?} -> {b:?}");
    }
}

#[tokio::test]
async fn multipart_upload_request_shape() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    let srv = tokio::spawn(async move {
        let (mut s, _) = l.accept().await.unwrap();
        let mut buf = vec![];
        let mut tmp = [0u8; 8192];
        loop {
            let n = s.read(&mut tmp).await.unwrap();
            buf.extend_from_slice(&tmp[..n]);
            let h = String::from_utf8_lossy(&buf).to_string();
            if let Some(i) = h.find("\r\n\r\n") {
                let cl: usize = h[..i]
                    .lines()
                    .find_map(|l| l.to_ascii_lowercase().strip_prefix("content-length:").map(|v| v.trim().parse().unwrap()))
                    .unwrap();
                if buf.len() >= i + 4 + cl {
                    break;
                }
            }
        }
        let body = br#"{"success":true,"entity_id":"abc","entity_type":"file"}"#;
        let _ = s
            .write_all(format!("HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n", body.len()).as_bytes())
            .await;
        let _ = s.write_all(body).await;
        buf
    });
    let http = reqwest::Client::new();
    let path = overleaf_bridge::real::upload_path("PROJ", "FOLDER");
    let url = url::Url::parse(&format!("http://127.0.0.1:{port}")).unwrap().join(&path).unwrap();
    let r = overleaf_bridge::real::upload_request(&http, url, "CSRFTOK", "sid=COOKIE", "p.png", PNG.to_vec())
        .await
        .unwrap();
    assert_eq!(r["entity_id"], "abc");
    let raw = srv.await.unwrap();
    let text = String::from_utf8_lossy(&raw).to_string();
    let lower = text.to_ascii_lowercase();
    assert!(text.starts_with("POST /project/PROJ/upload?folder_id=FOLDER HTTP/1.1"), "{text}");
    assert!(lower.contains("x-csrf-token: csrftok"));
    assert!(text.contains("cookie: sid=COOKIE") || lower.contains("cookie: sid=cookie"));
    assert!(lower.contains("content-type: multipart/form-data; boundary="));
    assert!(text.contains("name=\"qqfile\"; filename=\"p.png\""), "{text}");
    assert!(text.contains("name=\"name\"\r\n\r\np.png\r\n"), "{text}");
    assert!(raw.windows(PNG.len()).any(|w| w == PNG), "file bytes verbatim");
}

#[test]
fn attach_right_after_create_waits_for_the_join() {
    let mut h = H::new();
    std::fs::write(h.dir.join("chap.tex"), "chapter text\n").unwrap();
    h.b.handle_emacs(json!({"t":"file","op":"create","path":"chap.tex","text":"chapter text\n"}));
    // run the exchange but withhold every doc join, until Emacs has its create event
    let mut held = vec![];
    for _ in 0..50 {
        for c in std::mem::take(&mut h.b.net_out) {
            if matches!(c, overleaf_bridge::net::NetCmd::JoinDoc { .. }) {
                held.push(c);
            } else {
                h.s.send(c);
            }
        }
        while let Ok(ev) = h.rx.try_recv() {
            h.b.handle_net(ev);
        }
        if h.b.emacs_out.iter().any(|m| m["op"] == "create") {
            break;
        }
    }
    for c in std::mem::take(&mut h.b.net_out) {
        if matches!(c, overleaf_bridge::net::NetCmd::JoinDoc { .. }) {
            held.push(c);
        } else {
            h.s.send(c);
        }
    }
    assert!(!held.is_empty(), "the join is pending");
    h.b.handle_emacs(json!({"t":"attach","path":"chap.tex"}));
    assert!(h.b.emacs_out.iter().all(|m| m["t"] != "error"), "{:?}", h.b.emacs_out);
    for c in held {
        h.s.send(c);
    }
    h.settle();
    assert!(h.events("error").is_empty(), "{:?}", h.out);
    let docs = h.events("doc");
    assert_eq!(docs.len(), 1, "{:?}", h.out);
    assert_eq!(docs[0]["text"], "chapter text\n");
}

#[test]
fn attach_of_a_missing_path_still_fails() {
    let mut h = H::new();
    h.emacs(json!({"t":"attach","path":"nope.tex"}));
    assert_eq!(h.events("error")[0]["code"], "attach_failed");
}
