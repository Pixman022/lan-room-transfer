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
      // Real Chromium writer and old target; inject only the error
      // at the application writer boundary, not a genuine OS disk-full
      // or permission dialog. Confirm native abort preserves the target.
      const failedWrite = async (mode) => {
        const native = await file.createWritable({keepExistingData:false,mode:'exclusive'});
        let writes=0,closeCalls=0,abortCalls=0;
        const writer={
          async write(bytes){
            if(mode==='quota' && writes===1) throw new DOMException('private-path-fixture','QuotaExceededError');
            await native.write(bytes); writes++;
          },
          async close(){
            closeCalls++;
            if(mode==='commit-permission') throw new DOMException('private-path-fixture','NotAllowedError');
            await native.close();
          },
          async abort(){ abortCalls++; await native.abort(); }
        };
        const bytes=new Uint8Array(2*chunk).fill(81);
        const hash=Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256',bytes)),
          n=>n.toString(16).padStart(2,'0')).join('');
        const receiver=createStreamReceiver({size:bytes.length,writable:writer});
        if(!receiver.push(bytes.subarray(0,chunk)) || !receiver.push(bytes.subarray(chunk)))
          throw Error('fixture push unexpectedly rejected');
        const done=await receiver.finish(hash);
        return {done,preserved:(await original())==='original',writes,closeCalls,abortCalls};
      };
      try {
        const cancelled=await run('cancel');
        const bad=await run('bad');
        const quota=await failedWrite('quota');
        const permission=await failedWrite('commit-permission');
        const good=await run('good');
        return {cancelled,bad,quota,permission,good,windowBytes};
      } finally { await root.removeEntry(name); }
    }""", {"size": size, "expected": expected})
    assert result["cancelled"]["done"]["status"] == "cancelled", result
    assert result["cancelled"]["done"]["cleanupError"] is None, result
    assert result["cancelled"]["preserved"], result
    assert result["bad"]["done"]["status"] == "failed", result
    assert result["bad"]["done"]["cleanupError"] is None, result
    assert result["bad"]["preservedBefore"] and result["bad"]["preserved"], result
    for key, stage, code, writes, close_calls in [
        ("quota", "write", "storage-quota", 1, 0),
        ("permission", "commit", "storage-permission", 2, 1),
    ]:
        fault = result[key]
        done = fault["done"]
        assert done["status"] == "failed", fault
        assert done["failure"] == {"stage": stage, "code": code}, fault
        assert done["cleanupState"] == "confirmed" and done["cleanupError"] is None, fault
        assert done["cleanupFailureCode"] is None and fault["preserved"], fault
        assert fault["writes"] == writes and fault["closeCalls"] == close_calls and fault["abortCalls"] == 1, fault
        assert done["written"] == writes * 16384, fault
        assert "private-path-fixture" not in str(fault), fault
    print("PASS: real OPFS writer preserves old target after injected quota and commit-permission failures")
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
window.__streamFixtureSetup = async ({size, expected, delegate=false}) => {
  const root = await navigator.storage.getDirectory();
  const file = await root.getFileHandle('qa-controller-fixture.bin',{create:true});
  const seed = await file.createWritable({keepExistingData:false});
  await seed.write('old'); await seed.close();
  let pickerCalls=0, openOptions=null, sent=0, written=0, scope=null, ended=false, held=delegate;
  window.showSaveFilePicker=async () => {
    pickerCalls++;
    return {createWritable:options=>{openOptions=options;return file.createWritable(options);}};
  };
  const peer={id:'fixture-peer',name:'Fixture',verified:true,ready:true,generation:'test-gen',
    streamChannelId:'fixture-channel',attemptHistory:[],startedAt:Date.now(),pc:{connectionState:'connected',iceConnectionState:'connected'},
    channel:{readyState:'open',ordered:true,bufferedAmount:0}};
  const deliver=message=>receiveChannel(peer,JSON.stringify(message));
  function pump(){
    if(!scope||ended||held)return;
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
  if(delegate){
    currentRoomExitRevision=readRoomExitRevision(state.code);
    if(!await acquireRoomTab(state.code))throw Error('fixture owner lock unavailable');
    state.ws={readyState:WebSocket.OPEN};
    await startOwnerRoomChannel(state.code);
    window.__streamFixtureRelease=()=>{held=false;pump();};
  }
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
window.__streamMirrorSetup=async()=>{
  const root=await navigator.storage.getDirectory();
  const handle=await root.getFileHandle('qa-controller-fixture.bin');
  window.__mirrorPickerCalls=0;
  // Return an actual cloneable OPFS handle. The native permission dialog
  // is deliberately not claimed by this automated fixture.
  window.showSaveFilePicker=async()=>{window.__mirrorPickerCalls++;return handle;};
  currentRoomExitRevision=readRoomExitRevision('5832');
  await openMirroredRoom('5832');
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
    qa.locator(".transfer-status.saved").filter(has_text="已保存").wait_for(timeout=30000)
    actual = qa.evaluate("() => window.__streamFixtureResult()")
    assert actual == {"digest": expected, "bytes": size, "pickerCalls": 1,
                      "openOptions": {"keepExistingData": False, "mode": "exclusive"},
                      "streamSaved": True, "chunks": 0, "url": None, "active": False}, actual
    assert qa.locator("#incoming-requests a.download-link").count() == 0
    # Streamed saves have no Blob URL; the same panel action must still
    # expose record cleanup without a per-file button.
    assert qa.locator("#incoming-requests").get_by_role("button", name="清除记录", exact=True).count() == 0
    assert qa.locator("#incoming-requests").get_by_role("button", name="清理缓存", exact=True).count() == 0
    clear_cache = qa.locator("#clear-download-cache")
    assert clear_cache.is_visible()
    clear_cache.click()
    qa.locator("#action-confirm-accept").click()
    qa.locator("#incoming-requests .job-row").wait_for(state="detached")
    assert qa.locator("#incoming-requests .job-row").count() == 0
    assert qa.locator("#incoming-requests").get_by_role("button", name="接收", exact=True).count() == 1
    retained = qa.evaluate("""async () => {
      const root = await navigator.storage.getDirectory();
      const file = await (await root.getFileHandle('qa-controller-fixture.bin')).getFile();
      const hash = Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256', await file.arrayBuffer())),
        n=>n.toString(16).padStart(2,'0')).join('');
      return {bytes:file.size,digest:hash};
    }""")
    assert retained == {"bytes": size, "digest": expected}, retained
    print("PASS: clearing streamed receive history leaves verified actual OPFS file intact")
    assert not errors, errors
    qa.evaluate("() => window.__streamFixtureCleanup()")
    qa.close()
    print("PASS: Chromium actual QA receive UI and controller commit OPFS fixture after simulated picker and ordered frames")
    print("LIMIT: mocked picker and sender, no native permission dialog or real WebRTC")


    owner = context.new_page()
    mirror = context.new_page()
    for tab in (owner, mirror):
        tab.on("pageerror", lambda err: errors.append(str(err)))
        tab.route("**/static/app.js", inject_stream_fixture)
        tab.goto(BASE + "/?qa=1")
        tab.wait_for_function("typeof window.__streamFixtureSetup === 'function'")
    owner.evaluate("args => window.__streamFixtureSetup(args)", {"size": size, "expected": expected, "delegate": True})
    mirror.evaluate("() => window.__streamMirrorSetup()")
    mirror.get_by_role("button", name="检测流式支持", exact=True).click()
    mirror.get_by_role("button", name="接收并保存（测试）", exact=True).click()
    owner.get_by_text("传输中", exact=False).wait_for(timeout=15000)
    assert mirror.evaluate("window.__mirrorPickerCalls") == 1
    # Closing the selecting tab must not stop the current transport owner's
    # open writer. No new picker or cross-tab file-byte stream is needed.
    mirror.close()
    owner.evaluate("() => window.__streamFixtureRelease()")
    owner.locator(".transfer-status.saved").filter(has_text="已保存").wait_for(timeout=30000)
    delegated = owner.evaluate("() => window.__streamFixtureResult()")
    assert delegated["digest"] == expected and delegated["bytes"] == size, delegated
    assert delegated["pickerCalls"] == 0 and delegated["streamSaved"], delegated
    assert delegated["chunks"] == 0 and delegated["url"] is None and not delegated["active"], delegated
    assert not errors, errors
    owner.evaluate("() => window.__streamFixtureCleanup()")
    owner.close()
    print("PASS: Chromium same-origin real OPFS handle delegation from QA mirror, selecting tab close, verified commit")
    print("LIMIT: simulated native picker and sender; actual external-file permission still requires field test")

    context.close()
    browser.close()
