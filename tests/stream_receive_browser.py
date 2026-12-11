"""Real Chromium transactional writer prototype. OPFS fixture only.

No native picker, no real P2P or persistent application storage.
Run against the local test server using the shipped same-origin module.
"""
import hashlib
import os
from pathlib import Path
from playwright.sync_api import sync_playwright

BASE = os.getenv("LAN_ROOM_TEST_URL", "http://127.0.0.1:8765")
size = 8 * 1024 * 1024 + 19
expected = hashlib.sha256(b"S" * (size - 1) + b"{").hexdigest()

with sync_playwright() as p:
    browser = p.chromium.launch(headless=True)
    context = browser.new_context()
    page = context.new_page()
    assert page.request.get(BASE + "/static/stream-receive.js").status == 200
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

    # Exercise the actual QA UI, receive controller, and an actual Chromium
    # writable in a separate isolated page. The picker and sender transport
    # are simulated; this is not permission UI or real network acceptance.
    def inject_stream_fixture(route):
        response = route.fetch()
        instrumentation = """
window.__streamFixtureSetup = async ({size, expected}) => {
  const root = await navigator.storage.getDirectory();
  const file = await root.getFileHandle('qa-controller-fixture.bin',{create:true});
  const seed = await file.createWritable({keepExistingData:false});
  await seed.write('old'); await seed.close();
  let pickerCalls=0, openOptions=null, sent=0, written=0, scope=null, ended=false;
  window.showSaveFilePicker=async () => {
    pickerCalls++;
    return {createWritable:options=>{openOptions=options;return file.createWritable(options);}};
  };
  const peer={id:'fixture-peer',name:'Fixture',verified:true,ready:true,generation:'test-gen',
    pc:{connectionState:'connected',iceConnectionState:'connected'},
    channel:{readyState:'open',ordered:true,bufferedAmount:0}};
  const deliver=message=>receiveChannel(peer,JSON.stringify(message));
  function pump(){
    if(!scope||ended)return;
    while(sent<size){
      const len=Math.min(STREAM_CHUNK_BYTES,size-sent);
      if(sent-written+len>STREAM_WINDOW_BYTES)return;
      const bytes=new Uint8Array(len).fill(83);
      if(sent+len===size)bytes[len-1]=123;
      sent+=len;
      handleBinary(peer,encodeStreamFrame(scope.attempt,bytes.buffer));
    }
    ended=true;
    void deliver({kind:'stream-end',...scope,sha256:expected});
  }
  peer.channel.send=data=>{
    const msg=JSON.parse(data);
    if(msg.kind==='stream-hello')queueMicrotask(()=>deliver({kind:'stream-capability',
      version:STREAM_VERSION,chunkBytes:STREAM_CHUNK_BYTES,windowBytes:STREAM_WINDOW_BYTES,
      headerBytes:STREAM_HEADER_BYTES}));
    else if(msg.kind==='stream-request') {
      scope={version:msg.version,attempt:msg.attempt,offerId:msg.offerId,fileId:msg.fileId};
      queueMicrotask(async()=>{
        await deliver({kind:'stream-request-ack',...scope});
        await deliver({kind:'stream-start',...scope,size});
        pump();
      });
    } else if(msg.kind==='stream-credit'){written=msg.written;queueMicrotask(pump);}
  };
  state.code='5832';state.generation='test-generation';state.peers.set(peer.id,peer);
  state.offers.set('fixture-peer:fixture-offer',{peerId:peer.id,offerId:'fixture-offer',
    files:[{id:'fixture-file',name:'streamed.bin',size,status:'pending'}]});
  showRoom(true);renderRoomFiles();
  window.__streamFixtureResult=async()=>{
    const saved=await file.getFile();
    const digest=Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256',await saved.arrayBuffer())),
      n=>n.toString(16).padStart(2,'0')).join('');
    const job=state.jobs[0];
    return {digest,bytes:saved.size,pickerCalls,openOptions,streamSaved:job.streamSaved,
      chunks:job.chunks.length,url:job.url,active:Boolean(state.active)};
  };
  window.__streamFixtureCleanup=()=>root.removeEntry('qa-controller-fixture.bin');
};
"""
        route.fulfill(response=response, body=response.body().decode("utf-8") + instrumentation)

    qa = context.new_page()
    errors = []
    qa.on("pageerror", lambda err: errors.append(str(err)))
    qa.route("**/static/app.js", inject_stream_fixture)
    qa.goto(BASE + "/?qa=1")
    qa.wait_for_function("typeof window.__streamFixtureSetup === 'function'")
    qa.evaluate("args => window.__streamFixtureSetup(args)", {"size": size, "expected": expected})
    qa.get_by_role("button", name="检测流式支持", exact=True).click()
    qa.get_by_role("button", name="接收并保存（测试）", exact=True).click()
    qa.get_by_text("校验通过，已保存到设备", exact=False).wait_for(timeout=30000)
    actual = qa.evaluate("() => window.__streamFixtureResult()")
    assert actual == {"digest": expected, "bytes": size, "pickerCalls": 1,
                      "openOptions": {"keepExistingData": False, "mode": "exclusive"},
                      "streamSaved": True, "chunks": 0, "url": None, "active": False}, actual
    assert qa.locator("#incoming-requests a.download-link").count() == 0
    assert not errors, errors
    qa.evaluate("() => window.__streamFixtureCleanup()")
    qa.close()
    print("PASS: Chromium actual QA receive UI and controller commit OPFS fixture after simulated picker and ordered frames")
    print("LIMIT: mocked picker and sender, no native permission dialog or real WebRTC")

    context.close()
    browser.close()
