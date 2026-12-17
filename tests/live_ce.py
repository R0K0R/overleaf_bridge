#!/usr/bin/env python3
"""Live test of the working-tree sync against a real Overleaf CE (needs .test-credentials,
JSON {server,email,password}, and an empty scratch project id in OLB_PROJECT):

  OLB_PROJECT=<id> python3 tests/live_ce.py [target/debug/overleaf_bridge]

A second bridge process plays "another client" (it edits attached docs, uploads, deletes).
"""
import base64, hashlib, json, os, queue, shutil, subprocess, sys, tempfile, threading, time

BIN = sys.argv[1] if len(sys.argv) > 1 else "target/debug/overleaf_bridge"
CREDS = json.load(open(".test-credentials"))
PID = os.environ["OLB_PROJECT"]


def sha1(b):
    return hashlib.sha1(b if isinstance(b, bytes) else b.encode()).hexdigest()


class Em:
    def __init__(self, name):
        self.name = name
        self.dir = tempfile.mkdtemp(prefix="olb-live-")
        self.p = subprocess.Popen([BIN], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        self.q, self.log = queue.Queue(), []
        threading.Thread(target=self._read, daemon=True).start()
        self.send({"t": "hello", "client": name, "version": 0})
        self.wait(lambda m: m["t"] == "hello")
        self.send({"t": "open", "params": {"server": CREDS["server"], "project_id": PID, "mirror_dir": self.dir},
                   "credentials": {"method": "password", "email": CREDS["email"], "password": CREDS["password"]}})
        self.wait(lambda m: m["t"] == "ready", 60)

    def _read(self):
        for line in self.p.stdout:
            m = json.loads(line)
            self.log.append(m)
            self.q.put(m)

    def send(self, m):
        self.p.stdin.write((json.dumps(m) + "\n").encode())
        self.p.stdin.flush()

    def wait(self, pred, timeout=20):
        end = time.time() + timeout
        while True:
            try:
                m = self.q.get(timeout=max(0.05, end - time.time()))
            except queue.Empty:
                m = None
            if m and pred(m):
                return m
            if time.time() > end:
                brief = [(x.get("op") or x["t"], x.get("path"), x.get("held"), (x.get("sha1") or "")[:6]) for x in self.log[-14:]]
                raise AssertionError(f"[{self.name}] timeout; last {brief}")

    def ev(self, op, path, **kw):
        return self.wait(lambda m: m["t"] == "file_event" and m["op"] == op and m["path"] == path
                         and all(m.get(k) == v for k, v in kw.items()))

    def put(self, path, data):
        f = os.path.join(self.dir, path)
        os.makedirs(os.path.dirname(f), exist_ok=True)
        open(f, "wb").write(data if isinstance(data, bytes) else data.encode())

    def get(self, path):
        return open(os.path.join(self.dir, path), "rb").read()

    def until(self, cond, what, timeout=20):
        end = time.time() + timeout
        while time.time() < end:
            try:
                if cond():
                    return
            except OSError:
                pass
            time.sleep(0.1)
        raise AssertionError("timeout: " + what)


def b64(b):
    return base64.b64encode(b).decode()


def ok(n):
    print("PASS", n, flush=True)


me, other = Em("me"), Em("other")
try:
    # 1. PNG upload round trip: the other client downloads it and compares
    png = b"\x89PNG\r\n\x1a\n" + bytes(range(256)) * 8 + b"\x00IEND"
    me.put("figs/p.png", png)
    me.send({"t": "file", "op": "create", "path": "figs/p.png", "b64": b64(png)})
    m = me.ev("create", "figs/p.png")
    assert m["sha1"] == sha1(png)
    other.ev("create", "figs/p.png")
    other.until(lambda: os.path.exists(os.path.join(other.dir, "figs/p.png")) and
                hashlib.sha256(other.get("figs/p.png")).digest() == hashlib.sha256(png).digest(), "png downloaded by the other client")
    ok("PNG upload (b64) round trip: other client downloaded identical bytes (sha256)")

    # 2. .tex create -> doc (attachable)
    tex = "line one\nline two\nline three\n"
    me.put("note.tex", tex)
    me.send({"t": "file", "op": "create", "path": "note.tex", "text": tex})
    m = me.ev("create", "note.tex")
    assert m["sha1"] == sha1(tex)
    other.ev("create", "note.tex")
    other.ev("change", "note.tex", sha1=sha1(tex))
    other.send({"t": "attach", "path": "note.tex"})
    d = other.wait(lambda m: m["t"] == "doc" and m["path"] == "note.tex")
    assert d["text"] == tex, d
    ok(".tex create makes an editable doc (other client attaches and sees the text)")

    # 3. text change with base while the other client edits
    local = "line one\nline TWO\nline three\n"
    me.put("note.tex", local)                          # unsent local edit
    other.send({"t": "edit", "path": "note.tex", "seq": 1, "seen": 0, "op": [len("line one"), " (other)", len(tex) - len("line one")]})
    me.ev("change", "note.tex", held=True)
    assert me.get("note.tex").decode() == local, "clobbered"
    me.send({"t": "file", "op": "change", "path": "note.tex", "text": local, "base": sha1(tex)})
    m = me.wait(lambda m: m["t"] == "file_event" and m["op"] == "change" and m["path"] == "note.tex" and "held" not in m)
    want = "line one (other)\nline TWO\nline three\n"
    assert m["merged"] is True and m["sha1"] == sha1(want), m
    assert me.get("note.tex").decode() == want
    other.until(lambda: any(x["t"] == "remote" for x in other.log), "other client receives the merge")
    other.send({"t": "detach", "path": "note.tex"})
    other.until(lambda: other.get("note.tex").decode() == want, "other mirror has both edits")
    ok("text change with base while another client edits: held (no clobber), then merged; both edits on server and in both mirrors")

    # 4. binary re-upload replaces the same-name file
    png2 = b"\x89PNG-two\x00" * 20
    me.put("figs/p.png", png2)
    me.send({"t": "file", "op": "change", "path": "figs/p.png", "b64": b64(png2), "base": sha1(png)})
    m = me.ev("change", "figs/p.png")
    assert m["sha1"] == sha1(png2) and not [x for x in me.log if x["t"] == "error"], me.log[-4:]
    other.until(lambda: other.get("figs/p.png") == png2, "other client sees the replacement")
    ok("binary re-upload replaces the same-name file (no duplicate_file_name)")

    # 5. binary conflict: the other client replaced it meanwhile
    png3 = b"\x89PNG-three\x00" * 20
    png4 = b"\x89PNG-four\x00" * 20
    other.put("figs/p.png", png3)
    other.send({"t": "file", "op": "change", "path": "figs/p.png", "b64": b64(png3), "base": sha1(png2)})
    other.ev("change", "figs/p.png")
    me.put("figs/p.png", png4)
    me.ev("change", "figs/p.png", held=True)
    me.send({"t": "file", "op": "change", "path": "figs/p.png", "b64": b64(png4), "base": sha1(png2)})
    e = me.wait(lambda m: m["t"] == "error" and m.get("path") == "figs/p.png")
    assert e["code"] == "conflict"
    assert me.get("figs/p.png") == png4
    os.rename(os.path.join(me.dir, "figs/p.png"), os.path.join(me.dir, "figs/p.conflict.png"))
    m = me.ev("create", "figs/p.png")
    assert m["sha1"] == sha1(png3) and me.get("figs/p.png") == png3
    ok("binary conflict: error, mirror untouched, then the service version is written back after the local copy moved")

    # 6. delete with base; conflict
    me.put("d.tex", "gone\n")
    me.send({"t": "file", "op": "create", "path": "d.tex", "text": "gone\n"})
    me.ev("create", "d.tex")
    other.ev("create", "d.tex")
    other.ev("change", "d.tex", sha1=sha1("gone\n"))
    other.send({"t": "attach", "path": "d.tex"})
    other.wait(lambda m: m["t"] == "doc" and m["path"] == "d.tex")
    other.send({"t": "edit", "path": "d.tex", "seq": 1, "seen": 0, "op": [5, "+svc\n"]})
    me.until(lambda: False if True else 0, "x", 0.01) if False else None
    time.sleep(1.5)
    other.send({"t": "detach", "path": "d.tex"})
    me.until(lambda: me.get("d.tex").decode() == "gone\n+svc\n", "svc edit mirrored")
    os.unlink(os.path.join(me.dir, "d.tex"))
    me.send({"t": "file", "op": "delete", "path": "d.tex", "base": sha1("gone\n")})
    e = me.wait(lambda m: m["t"] == "error" and m.get("path") == "d.tex")
    assert e["code"] == "conflict"
    m = me.ev("create", "d.tex")
    assert m["sha1"] == sha1("gone\n+svc\n") and me.get("d.tex").decode() == "gone\n+svc\n"
    os.unlink(os.path.join(me.dir, "d.tex"))
    me.send({"t": "file", "op": "delete", "path": "d.tex", "base": m["sha1"]})
    me.ev("delete", "d.tex")
    other.ev("delete", "d.tex")
    ok("delete with base: mismatch is a conflict that restores the doc; match deletes (the other client sees it)")

    # 7. remote edit reaches the mirror (unattached); remote delete over local edit is held
    me.put("h.tex", "h\n")
    me.send({"t": "file", "op": "create", "path": "h.tex", "text": "h\n"})
    me.ev("create", "h.tex")
    other.ev("create", "h.tex")
    other.ev("change", "h.tex", sha1=sha1("h\n"))
    other.send({"t": "attach", "path": "h.tex"})
    other.wait(lambda m: m["t"] == "doc" and m["path"] == "h.tex")
    other.send({"t": "edit", "path": "h.tex", "seq": 1, "seen": 0, "op": [2, "remote\n"]})
    m = me.ev("change", "h.tex", sha1=sha1("h\nremote\n"))
    me.until(lambda: me.get("h.tex").decode() == "h\nremote\n", "remote edit in the mirror")
    other.send({"t": "detach", "path": "h.tex"})
    ok("remote edit reaches the mirror with sha1")
    me.put("h.tex", "h\nremote\nlocal\n")
    other.send({"t": "file", "op": "delete", "path": "h.tex"})
    m = me.ev("delete", "h.tex")
    assert m.get("held") is True and me.get("h.tex").decode() == "h\nremote\nlocal\n"
    me.send({"t": "file", "op": "create", "path": "h.tex", "text": "h\nremote\nlocal\n"})
    me.ev("create", "h.tex", sha1=sha1("h\nremote\nlocal\n"))
    ok("remote delete over a local edit is held; Emacs re-creates the file")
    print("all live scenarios passed")
finally:
    for e in (me, other):
        try:
            e.p.stdin.close()
            e.p.wait(5)
        except Exception:
            e.p.kill()
        shutil.rmtree(e.dir, ignore_errors=True)
