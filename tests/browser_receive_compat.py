"""Firefox/WebKit ordinary receive/Save compatibility on a real engine.

Real same-origin modules/CSP, WebSocket room entry, actual receive controller
and actual download. Synthetic peer/frames only; not WebRTC or mobile proof.
Force the native file-picker API absent to test the explicit fallback path.
"""
import hashlib
import json
import os
import sys
import uuid
from pathlib import Path
from playwright.sync_api import sync_playwright

BASE = os.getenv("LAN_ROOM_TEST_URL", "http://127.0.0.1:8765")
ENGINE = sys.argv[1]
assert ENGINE in {"firefox", "webkit", "chromium"}
FIXTURES = [
    ("compat-empty.bin", 0),
    ("compat-small.bin", 5),
    ("compat-large.bin", 8 * 1024 * 1024 + 19),
]
INSTRUMENT = """
window.__compatPickerBefore=typeof window.showSaveFilePicker;
Object.defineProperty(window,'showSaveFilePicker',{value:undefined,configurable:true});
window.__compatStage=fixtures=>{
  const peer={id:'compat-source',name:'Fixture',verified:true,ready:true,generation:'fixture',
    attemptHistory:[],startedAt:Date.now(),pc:{connectionState:'connected',iceConnectionState:'connected',
      close(){}},channel:{readyState:'open',ordered:true,bufferedAmount:0}};
  const offerId='compat-offer';
  const files=fixtures.map(([name,size,digest],i)=>({id:String(i),name,size,digest}));
  const deliver=msg=>receiveChannel(peer,JSON.stringify(msg));
  const controls=[];
  peer.channel.send=data=>{
    const msg=JSON.parse(data);controls.push(msg.kind);
    if(msg.kind!=='request-file')return;
    const f=files.find(f=>f.id===msg.fileId);
    queueMicrotask(async()=>{
      await deliver({kind:'file-request-ack',offerId,fileId:f.id});
      await deliver({kind:'file-start',offerId,fileId:f.id,size:f.size});
      for(let offset=0;offset<f.size;offset+=CHUNK_SIZE){
        const bytes=new Uint8Array(Math.min(CHUNK_SIZE,f.size-offset)).fill(83);
        if(offset+bytes.length===f.size)bytes[bytes.length-1]=123;
        handleBinary(peer,bytes.buffer);
      }
      await deliver({kind:'file-end',offerId,fileId:f.id,sha256:f.digest});
    });
  };
  state.peers.set(peer.id,peer);
  void deliver({kind:'file-list',offerId,files});
  window.__compatResult=()=>({picker:typeof window.showSaveFilePicker,
    controls, jobs:state.jobs.map(j=>({size:j.size,received:j.received,status:j.status,
      blobSize:j.blob?.size,streamMode:!!j.streamMode,chunks:j.chunks.length})),
    signal:state.ws?.readyState===WebSocket.OPEN});
};
"""


def inject(route):
    response = route.fetch()
    route.fulfill(response=response, body=response.body().decode("utf-8") + INSTRUMENT)


with sync_playwright() as p:
    browser = getattr(p, ENGINE).launch(headless=True)
    context = browser.new_context(accept_downloads=True)
    context.route("**/static/app.js", inject)
    page = context.new_page()
    errors = []
    page.on("pageerror", lambda err: errors.append(str(err)))
    page.goto(BASE + "/?qa=1")
    icon_asset = page.request.get(BASE + "/static/lucide.svg")
    assert icon_asset.ok and "image/svg+xml" in icon_asset.headers["content-type"]
    assert 'id="file-down"' in icon_asset.text()
    license_asset = page.request.get(BASE + "/static/lucide-LICENSE.txt")
    assert license_asset.ok and "Lucide Icons and Contributors" in license_asset.text()
    page.wait_for_function("""() => {
      const icon = document.querySelector('#home-language svg[data-lucide="globe"] use');
      if (!icon) return false;
      const box = icon.getBBox();
      return box.width > 0 && box.height > 0;
    }""")
    page.wait_for_function("typeof window.__compatStage === 'function'")
    page.locator("#room-code-input").fill("COMP" + uuid.uuid4().hex[:10].upper())
    page.locator("#enter-room").click()
    page.locator("#room-screen").wait_for(state="visible")
    rows = []
    for name, size in FIXTURES:
        payload = (b"S" * (size - 1) + b"{") if size else b""
        rows.append([name, size, hashlib.sha256(payload).hexdigest()])
    page.evaluate("rows=>window.__compatStage(rows)", rows)
    page.wait_for_function("""() => {
      const icons = [...document.querySelectorAll('#incoming-requests svg[data-lucide="file-down"] use')];
      return icons.length === 3 && icons.every(icon => {
        const box = icon.getBBox();
        return box.width > 0 && box.height > 0;
      });
    }""")
    print("PASS: local official Lucide icons render under the production CSP")
    assert page.get_by_role("button", name="检测流式支持", exact=True).count() == 0
    assert page.get_by_role("button", name="接收并保存（测试）", exact=True).count() == 0
    for name, size, expected in rows:
        row = page.locator("#incoming-requests .file-row").filter(has_text=name)
        row.get_by_role("button", name="接收", exact=True).click()
        link = row.locator("a.download-link")
        with page.expect_download(timeout=30000) as info:
            link.click(timeout=30000)
        download = info.value
        assert download.suggested_filename == name, download.suggested_filename
        saved = Path(download.path())
        assert saved.stat().st_size == size and hashlib.sha256(saved.read_bytes()).hexdigest() == expected
    result = page.evaluate("window.__compatResult()")
    assert result["picker"] == "undefined" and result["signal"], result
    assert result["controls"].count("request-file") == len(rows), result
    assert not any(kind.startswith("stream-") for kind in result["controls"]), result
    assert all(job["received"] == job["size"] == job["blobSize"] and
               job["status"] == "校验通过，点击保存" and not job["streamMode"] and not job["chunks"]
               for job in result["jobs"]), result
    assert len(result["jobs"]) == len(rows) and not errors, (result, errors)
    print("BROWSER_COMPAT_BASELINE", json.dumps({"engine": ENGINE, "version": browser.version,
          "nativePickerBeforeFixture": page.evaluate("window.__compatPickerBefore"),
          "bytes": [row[1] for row in rows], "actualDownloads": len(rows),
          "scope": "real browser, synthetic peer/frames, no physical transport"}, ensure_ascii=False))
    print("PASS: ordinary Receive and actual Save for empty, small and >8 MiB files with picker unavailable")
    context.close()
    browser.close()
