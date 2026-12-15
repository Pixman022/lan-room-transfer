"""Native browser RTC transport tests, on a single CI host.

The isolated data-plane test uses real RTCPeerConnection/RTCDataChannel,
production framing/credit/checksum/writer modules, and a disposable OPFS
file. It deliberately does NOT represent a product-authorized network path.
The separate full-app attempt never replaces stats, readiness or route
checks. A policy-blocked same-host run remains BLOCKED, not a LAN pass.
"""
import hashlib
import json
import os
import time
import uuid
from pathlib import Path
from playwright.sync_api import sync_playwright, TimeoutError as PlaywrightTimeout

BASE = os.getenv("LAN_ROOM_TEST_URL", "http://127.0.0.1:8765")
SIZE = 33 * 1024 * 1024 + 19
EXPECTED = hashlib.sha256(b"S" * (SIZE - 1) + b"{").hexdigest()

DATA_PLANE = """async ({size, expected}) => {
  const {encodeStreamFrame,decodeStreamFrame,createStreamSendWindow,
    STREAM_CHUNK_BYTES:C,STREAM_WINDOW_BYTES:W,STREAM_HEADER_BYTES:H}
    = await import('/static/stream-protocol.js');
  const {createStreamReceiver}=await import('/static/stream-receive.js');
  const {createIncrementalSha256}=await import('/static/checksum.js');
  const {inspectSelectedPath}=await import('/static/route-policy.js');
  const a=new RTCPeerConnection({iceServers:[]});
  const b=new RTCPeerConnection({iceServers:[]});
  const outgoing=a.createDataChannel('rtc-test',{ordered:true});
  let incoming, receiver, error=null, frames=0;
  const root=await navigator.storage.getDirectory();
  const name='rtc-native-fixture.bin';
  const file=await root.getFileHandle(name,{create:true});
  const sleep=ms=>new Promise(resolve=>setTimeout(resolve,ms));
  async function until(check, label, ms=30000){
    const end=performance.now()+ms;
    while(!check()){
      if(error)throw error;
      if(performance.now()>end)throw Error(label+' timed out');
      await sleep(10);
    }
    if(error)throw error;
  }
  const sender=createStreamSendWindow(size);
  const sha=createIncrementalSha256();
  try {
    const writer=await file.createWritable({keepExistingData:false,mode:'exclusive'});
    receiver=createStreamReceiver({size,writable:writer,onWritten:written=>{
      incoming.send(JSON.stringify({kind:'credit',attempt:1,written}));
    }});
    outgoing.onmessage=event=>{
      try{
        const msg=JSON.parse(event.data);
        if(msg.kind!=='credit'||msg.attempt!==1||!sender.acknowledge(msg.written))
          throw Error('invalid native-channel credit');
      }catch(err){error=err;}
    };
    b.ondatachannel=event=>{
      incoming=event.channel;
      incoming.binaryType='arraybuffer';
      incoming.onmessage=event=>{
        try{
          if(typeof event.data==='string'){
            const msg=JSON.parse(event.data);
            if(msg.kind!=='end'||msg.attempt!==1)throw Error('invalid native-channel terminal');
            void receiver.finish(msg.sha256);
          } else {
            const payload=decodeStreamFrame(event.data,1);
            if(!payload||!receiver.push(payload))throw Error('native frame rejected');
            frames++;
          }
        }catch(err){error=err;void receiver.cancel();}
      };
    };
    // Non-trickle negotiation of real browser candidates. No STUN/TURN.
    await a.setLocalDescription(await a.createOffer());
    await until(()=>a.iceGatheringState==='complete','offer ICE gathering');
    await b.setRemoteDescription(a.localDescription);
    await b.setLocalDescription(await b.createAnswer());
    await until(()=>b.iceGatheringState==='complete','answer ICE gathering');
    await a.setRemoteDescription(b.localDescription);
    await until(()=>outgoing.readyState==='open'&&incoming?.readyState==='open','native data channel');
    if(!(outgoing instanceof RTCDataChannel)||!(incoming instanceof RTCDataChannel)||
      !outgoing.ordered||!incoming.ordered)throw Error('not an ordered native RTC channel');
    const routeA=await inspectSelectedPath(a,{channelOpen:true});
    const routeB=await inspectSelectedPath(b,{channelOpen:true});
    const started=performance.now();
    for(let offset=0;offset<size;offset+=C){
      const len=Math.min(C,size-offset);
      await until(()=>sender.credit>=len&&outgoing.bufferedAmount+len+H<=W,'native send credit');
      const bytes=new Uint8Array(len).fill(83);
      if(offset+len===size)bytes[len-1]=123;
      sha.update(bytes);
      sender.recordSent(len);
      outgoing.send(encodeStreamFrame(1,bytes.buffer));
    }
    if(sha.hex()!==expected)throw Error('sender digest mismatch');
    outgoing.send(JSON.stringify({kind:'end',attempt:1,sha256:expected}));
    await until(()=>receiver.phase==='saved'||receiver.phase==='failed'||receiver.phase==='cancelled',
      'verified native write',60000);
    const done=await receiver.result;
    if(done.status!=='saved')throw Error('native writer did not commit: '+done.reason);
    const saved=await file.getFile();
    const actual=Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256',await saved.arrayBuffer())),
      n=>n.toString(16).padStart(2,'0')).join('');
    if(error)throw error;
    return {bytes:saved.size,digest:actual,frames,peakPending:done.peakPending,
      written:done.written,elapsedMs:Math.round(performance.now()-started),
      native:true,ordered:true,routeCodes:[routeA.code,routeB.code],
      scope:'same-host native RTC + production stream helpers; not application path approval'};
  } finally {
    if(receiver)await receiver.cancel();
    a.close();b.close();
    await root.removeEntry(name);
  }
}"""

# Only observe production controller state. The mock file picker returns an
# actual browser OPFS handle; no mutation of RTC, stats, readiness or route.
INSTRUMENT = """
window.__rtcEvidence=()=>({
  peers:[...state.peers.values()].map(p=>({
    ready:p.ready,verified:p.verified,remoteReady:p.remoteReady,
    connection:p.pc.connectionState,ice:p.pc.iceConnectionState,
    channel:p.channel?.readyState||'none',
    native:p.pc instanceof RTCPeerConnection && p.channel instanceof RTCDataChannel,
    route:p.routeInfo?.code||'unavailable',attempt:p.attempt
  })),
  signal:state.ws?.readyState===WebSocket.OPEN,
  jobs:state.jobs.length,offers:state.offers.size
});
window.__rtcPickerFixture=async()=>{
  const root=await navigator.storage.getDirectory();
  const name='rtc-app-fixture.bin';
  const handle=await root.getFileHandle(name,{create:true});
  window.showSaveFilePicker=async()=>handle;
  renderRoomFiles();
  window.__rtcSaved=async()=>{
    const saved=await handle.getFile();
    const job=state.jobs.find(j=>j.streamSaved);
    return {bytes:saved.size,
      digest:Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256',await saved.arrayBuffer())),
        n=>n.toString(16).padStart(2,'0')).join(''),
      saved:!!job?.streamSaved,metrics:job?.streamMetrics||null,url:job?.url||null};
  };
  window.__rtcRemove=()=>root.removeEntry(name);
};
"""


def inject_observation(route):
    response = route.fetch()
    route.fulfill(response=response, body=response.body().decode("utf-8") + INSTRUMENT)


def app_attempt(browser):
    contexts = [browser.new_context(accept_downloads=True) for _ in range(2)]
    pages = []
    errors = []
    try:
        for context in contexts:
            context.route("**/static/app.js", inject_observation)
            page = context.new_page()
            page.on("pageerror", lambda err: errors.append(str(err)))
            page.goto(BASE + "/?qa=1")
            page.wait_for_function("typeof window.__rtcEvidence === 'function'")
            pages.append(page)
        a, b = pages
        code = "RTC" + uuid.uuid4().hex[:10].upper()
        for page in pages:
            page.locator("#room-code-input").fill(code)
            page.locator("#enter-room").click()
            try:
                page.locator("#room-screen").wait_for(state="visible", timeout=15000)
            except PlaywrightTimeout as exc:
                print("APP_RTC_ENTRY_FAILED", json.dumps({
                    "feedback": page.locator("#feedback").inner_text(),
                    "state": page.evaluate("window.__rtcEvidence()"),
                    "pageErrors": errors,
                }, ensure_ascii=False))
                raise AssertionError("actual application did not enter test room") from exc
        for page in pages:
            page.wait_for_function("window.__rtcEvidence().peers.length===1")
        deadline = time.monotonic() + 45
        while True:
            evidence = [page.evaluate("window.__rtcEvidence()") for page in pages]
            if all(row["peers"][0]["ready"] for row in evidence):
                break
            if time.monotonic() >= deadline:
                assert all(row["signal"] and not row["jobs"] for row in evidence), evidence
                assert not errors, errors
                print("APP_RTC_BLOCKED", json.dumps(evidence, ensure_ascii=False))
                print("BLOCKED: actual same-host application path did not become ready; no production policy override and no payload claim")
                return "blocked"
            a.wait_for_timeout(200)
        assert all(row["peers"][0]["native"] and row["peers"][0]["verified"] and
                   row["peers"][0]["remoteReady"] for row in evidence), evidence
        print("APP_RTC_READY", json.dumps(evidence, ensure_ascii=False))
        payload = b"S" * (8 * 1024 * 1024 + 18) + b"{"
        expected = hashlib.sha256(payload).hexdigest()
        a.locator("#send-files").set_input_files([
            {"name": "native-stream.bin", "mimeType": "application/octet-stream", "buffer": payload},
            {"name": "native-normal.txt", "mimeType": "text/plain", "buffer": b"native normal"},
        ])
        b.evaluate("window.__rtcPickerFixture()")
        b.locator("#incoming-requests").get_by_text("native-stream.bin", exact=True).wait_for()
        stream_row = b.locator("#incoming-requests .file-row").filter(has_text="native-stream.bin")
        stream_row.get_by_role("button", name="检测流式支持", exact=True).click()
        stream_row.get_by_role("button", name="接收并保存（测试）", exact=True).click()
        stream_row.locator(".transfer-status.saved").filter(has_text="已保存").wait_for(timeout=90000)
        result = b.evaluate("window.__rtcSaved()")
        assert result["saved"] and result["bytes"] == len(payload) and result["digest"] == expected, result
        assert result["url"] is None and result["metrics"]["peakPendingBytes"] <= 512 * 1024, result
        b.evaluate("window.__rtcRemove()")
        normal = b.locator("#incoming-requests .file-row").filter(has_text="native-normal.txt")
        normal.get_by_role("button", name="接收", exact=True).click()
        link = normal.locator("a.download-link")
        with b.expect_download(timeout=30000) as info:
            link.click(timeout=30000)
        assert Path(info.value.path()).read_bytes() == b"native normal"
        assert not errors, errors
        print("PASS: actual app signalling, verified native RTC, streamed OPFS commit and normal download", json.dumps(result))
        return "passed"
    finally:
        for context in contexts:
            context.close()


with sync_playwright() as p:
    browser = p.chromium.launch(headless=True)
    context = browser.new_context()
    page = context.new_page()
    page.goto(BASE)
    result = page.evaluate(DATA_PLANE, {"size": SIZE, "expected": EXPECTED})
    assert result["bytes"] == result["written"] == SIZE and result["digest"] == EXPECTED, result
    assert result["frames"] == (SIZE + 16383) // 16384 and result["peakPending"] <= 512 * 1024, result
    assert result["native"] and result["ordered"], result
    print("NATIVE_RTC_BASELINE", json.dumps(result))
    print("PASS: native Chromium RTCDataChannel transfers actual framed bytes to verified OPFS file")
    context.close()
    print("APP_RTC_RESULT", app_attempt(browser))
    browser.close()
