"""Real Chromium transactional writer prototype. OPFS fixture only.

No picker, no real P2P, no production route or persistent application storage.
Run against the local test server. Serve the prototype via a test-only route.
"""
import hashlib
import os
from pathlib import Path
from playwright.sync_api import sync_playwright

BASE = os.getenv("LAN_ROOM_TEST_URL", "http://127.0.0.1:8765")
MODULE = Path(__file__).resolve().parents[1] / "public/stream-receive.js"
size = 8 * 1024 * 1024 + 19
expected = hashlib.sha256(b"S" * (size - 1) + b"{").hexdigest()

with sync_playwright() as p:
    browser = p.chromium.launch(headless=True)
    context = browser.new_context()
    page = context.new_page()
    # Explicitly verify the prototype is not exposed by the application.
    assert page.request.get(BASE + "/static/stream-receive.js").status == 404
    page.route("**/static/stream-receive.js",
               lambda route: route.fulfill(status=200, content_type="text/javascript",
                                            body=MODULE.read_text()))
    page.goto(BASE)
    result = page.evaluate("""async ({size, expected}) => {
      const {createStreamReceiver, STREAM_CHUNK_BYTES:chunk, STREAM_WINDOW_BYTES:windowBytes}
        = await import('/static/stream-receive.js');
      const root = await navigator.storage.getDirectory();
      const name = 'lan-room-stream-test.bin';
      const file = await root.getFileHandle(name,{create:true});
      const seed = await file.createWritable({keepExistingData:false});
      await seed.write('original'); await seed.close();
      const original = async () => (await file.getFile()).text();
      const run = async (mode) => {
        const writer = await file.createWritable({keepExistingData:false,mode:'exclusive'});
        const receiver = createStreamReceiver({size,writable:writer});
        let offset=0;
        while(offset<size){
          const len=Math.min(chunk,size-offset);
          const until=performance.now()+30000;
          while(receiver.credit<len){
            if(receiver.phase!=='receiving'||performance.now()>until) throw Error('credit stalled');
            await new Promise(resolve=>setTimeout(resolve,0));
          }
          const bytes=new Uint8Array(len).fill(83);
          if(offset+len===size)bytes[len-1]=123;
          if(!receiver.push(bytes.buffer))throw Error('unexpected rejection');
          offset+=len;
          if(mode==='cancel'&&offset>=windowBytes){
            const done=await receiver.cancel();
            return {done,preserved:(await original())==='original'};
          }
        }
        // The old file must not change until verified close.
        const preservedBefore=(await original())==='original';
        const done=await receiver.finish(mode==='bad'?'0'.repeat(64):expected);
        if(mode==='bad')return {done,preservedBefore,preserved:(await original())==='original'};
        const saved=await file.getFile();
        const digest=Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256',await saved.arrayBuffer())),
          n=>n.toString(16).padStart(2,'0')).join('');
        return {done,preservedBefore,bytes:saved.size,digest};
      };
      try {
        const cancelled=await run('cancel');
        const bad=await run('bad');
        const good=await run('good');
        return {cancelled,bad,good,windowBytes};
      } finally { await root.removeEntry(name); }
    }""", {"size": size, "expected": expected})
    assert result["cancelled"]["done"]["status"] == "cancelled", result
    assert result["cancelled"]["done"]["cleanupError"] is None, result
    assert result["cancelled"]["preserved"], result
    assert result["bad"]["done"]["status"] == "failed", result
    assert result["bad"]["done"]["cleanupError"] is None, result
    assert result["bad"]["preservedBefore"] and result["bad"]["preserved"], result
    assert result["good"]["done"]["status"] == "saved", result
    assert result["good"]["preservedBefore"], result
    assert result["good"]["bytes"] == size and result["good"]["digest"] == expected, result
    assert result["good"]["done"]["peakPending"] <= result["windowBytes"], result
    print("PASS: Chromium OPFS transactional write preserves original on cancel/bad digest, commits correct bytes")
    print("STREAM_BROWSER_BASELINE", result)
    print("LIMIT: test-only OPFS, not local file-picker permission or physical P2P proof")
    context.close()
    browser.close()
