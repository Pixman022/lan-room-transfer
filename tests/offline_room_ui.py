"""Offline DOM test for room-wide ephemeral file sharing (no real WebRTC)."""
from pathlib import Path
import os
import re
import json
from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parents[1]
modules = ['device-name.js', 'room-code.js', 'route-policy.js', 'checksum.js', 'stream-protocol.js', 'stream-receive.js']
# Use the exact vendored implementation in the offline classic-script harness.
vendor_dir = ROOT / 'public' / 'vendor' / 'js-sha256'
vendor = (vendor_dir / 'shared.mjs').read_text() + '\n' + (vendor_dir / 'core.mjs').read_text()
vendor = re.sub(r'(?m)^import .*;\n|^export (?:\{.*\}|default .*);\n?', '', vendor)
vendor = re.sub(r'(?m)^export (?=var )', '', vendor)
code = 'const sha256 = (() => {\n' + vendor + '\nreturn sha256;\n})();\n'
code += '\n'.join(re.sub(r'(?m)^import .*;\n|^export \{.*\};\n?|\bexport (?=(?:const|function|async function)\b)', '',
                        (ROOT / 'public' / module).read_text()) for module in modules)
app = '\n'.join(line for line in (ROOT / 'public/app.js').read_text().splitlines()
                if not line.startswith('import '))
code += '\n' + app + '\nwindow.__demo = {state, showRoom, renderPeers, renderRoomFiles, '
code += 'syncSharedOffers, receiveChannel, handleServer, shareFiles, withdrawSharedFile, orderedMessageHandler, createPeer};'
html = (ROOT / 'public/index.html').read_text()
css = (ROOT / 'public/styles.css').read_text()
lucide_sprite = (ROOT / 'public/lucide.svg').read_text()
def serve_icons(route):
    route.fulfill(status=200, content_type='image/svg+xml', body=lucide_sprite)

def assert_visible_lucide_icons(page):
    # Check actual geometry, not merely the presence of a placeholder.
    page.wait_for_function("""() => {
      const icons = [...document.querySelectorAll('svg[data-lucide]')].filter(svg =>
        svg.getClientRects().length > 0 && getComputedStyle(svg).visibility !== 'hidden');
      return icons.length > 0 && icons.every(svg => {
        const use = svg.querySelector('use');
        if (!use || use.getAttribute('href') !== '/static/lucide.svg#' + svg.dataset.lucide) return false;
        const box = use.getBBox();
        return box.width > 0 && box.height > 0;
      });
    }""")
html = html.replace('<link rel="stylesheet" href="/static/styles.css" />', '<style>' + css + '</style>')
html = html.replace('<script type="module" src="/static/app.js"></script>', '')
html = html.replace('</body>', '<script>\n' +
                    'window.__messages = [];\n' +
                    'if (!crypto.randomUUID) crypto.randomUUID = () => "test-" + Math.random();\n' + code + '\n</script></body>')

def assert_receive_review(browser, width, height, label):
    page = browser.new_page(viewport={'width': width, 'height': height}, accept_downloads=True)
    errors = []
    page.on('pageerror', lambda exc: errors.append(str(exc)))
    page.route('https://samewave.test/', lambda route: route.fulfill(status=200, content_type='text/html', body=html))
    page.route('https://samewave.test/api/**', lambda route: route.abort())
    page.route('https://samewave.test/static/lucide.svg', serve_icons)
    page.goto('https://samewave.test/')
    page.evaluate("""() => {
        const d = window.__demo;
        d.state.code = 'REVIEW';
        setRoomCodeDisplay(d.state.code);
        d.state.generation = 'fixture';
        d.state.ws = {readyState:WebSocket.OPEN,send(){}};
        window.reviewPeer = (id, name) => {
            const peer = {id,name,ready:true,verified:true,attemptHistory:[],pc:{},
                channel:{readyState:'open',send(data){window.__messages.push({id,packet:JSON.parse(data)})}}};
            d.state.peers.set(id,peer);
            return peer;
        };
        window.reviewOffer = (id, offerId, files) => {
            const rows = files.map(([id,name,size]) => ({id,name,size,status:'pending'}));
            d.state.offers.set(id+':'+offerId,{peerId:id,offerId,files:rows});
            d.renderRoomFiles();
        };
        window.reviewStart = () => {
            const job = d.state.active, peer = d.state.peers.get(job.peerId);
            return d.receiveChannel(peer, JSON.stringify({kind:'file-start',
                fileId:job.fileId,offerId:job.offerId,size:job.size}));
        };
        window.reviewFinish = async value => {
            const job = d.state.active, peer = d.state.peers.get(job.peerId);
            const bytes = new TextEncoder().encode(value);
            await window.reviewStart();
            handleBinary(peer,bytes.buffer);
            const sha256 = await sha256Hex(new Blob([bytes]));
            await d.receiveChannel(peer, JSON.stringify({kind:'file-end',
                fileId:job.fileId,offerId:job.offerId,sha256}));
        };
        d.showRoom(true);
        window.reviewPeer('first','Blue Finch');
        window.reviewPeer('second','Red Fox');
        renderPeers();
        window.reviewOffer('first','first-offer', [['a1','video.bin',65536],['a2','archive.zip',32768],['a3','image.webp',16384]]);
        window.reviewOffer('second','second-offer', [['b1','a.txt',3],['b2','a.txt',3]]);
    }""")
    if width <= 860:
        page.locator('#receive-tab').click()
    incoming = page.locator('#incoming-requests')
    summary = page.locator('#receive-tab-status')
    assert summary.is_visible()
    assert summary.evaluate("node => node.parentElement.id") == ('file-tabs' if width <= 860 else 'receive-panel')
    assert summary.get_attribute('role') == 'status'

    # A canceled row's Retry follows readiness even when the catalog is kept
    # across a transient disconnect and its duplicate replay is ignored.
    page.evaluate("""() => {
        window.reviewPeer('cancelled-peer','Yellow Finch');
        state.jobs.push({peerId:'cancelled-peer',offerId:'cancelled-offer',fileId:'cancelled-a',
            name:'cancelled.bin',size:19,received:0,cancelled:true,url:null,status:'已取消'});
        window.reviewOffer('cancelled-peer','cancelled-offer',[['cancelled-a','cancelled.bin',19]]);
        window.cancelledCatalog=state.offers.get('cancelled-peer:cancelled-offer');
        renderPeers();
    }""")
    cancelled_row = incoming.locator('.file-row').filter(has_text='cancelled.bin')
    cancelled_retry = cancelled_row.get_by_role('button', name='重试', exact=True)
    assert cancelled_retry.is_enabled()
    cancelled_retry.focus()
    page.evaluate("""() => {
        window.cancelledRetryFocus=document.activeElement;
        const peer=state.peers.get('cancelled-peer');
        peer.ready=false;
        suspendReceivesForSignalRecovery(peer);
        renderPeers();
    }""")
    assert cancelled_retry.count() == 0
    assert page.evaluate("!window.cancelledRetryFocus.isConnected && document.activeElement===document.body")
    page.keyboard.press('Enter')
    assert page.evaluate("!window.__messages.some(m => m.packet.fileId==='cancelled-a')")
    page.evaluate("""async () => {
        const peer=state.peers.get('cancelled-peer');
        peer.ready=true;
        renderPeers();
        await receiveChannel(peer,JSON.stringify({kind:'file-list',offerId:'cancelled-offer',
            files:[{id:'cancelled-a',name:'cancelled.bin',size:19}]}));
    }""")
    assert page.evaluate("state.offers.get('cancelled-peer:cancelled-offer')===window.cancelledCatalog")
    assert cancelled_retry.is_enabled()
    assert page.evaluate("document.activeElement===document.body")
    cancelled_retry.focus()
    page.evaluate("window.cancelledRetryFocus=document.activeElement; renderRoomFiles()")
    assert page.evaluate("window.cancelledRetryFocus===document.activeElement && window.cancelledRetryFocus.isConnected")
    page.keyboard.press('Enter')
    assert page.evaluate("""window.__messages.filter(m => m.id==='cancelled-peer'
        && m.packet.kind==='request-file' && m.packet.offerId==='cancelled-offer'
        && m.packet.fileId==='cancelled-a').length===1""")
    page.evaluate("""() => {
        clearTimeout(state.active.timer);
        state.active=null;
        state.jobs=[];
        state.offers.delete('cancelled-peer:cancelled-offer');
        state.peers.delete('cancelled-peer');
        window.__messages=window.__messages.filter(m => m.id!=='cancelled-peer');
        renderPeers(); renderRoomFiles();
    }""")

    incoming.get_by_role('button', name='接收全部 (3)', exact=True).click()
    assert summary.inner_text() == '2 待接收 · 1 等待发送方 · 2 排队中'
    page.evaluate('window.reviewStart()')
    assert summary.inner_text() == '2 待接收 · 1 正在接收 · 2 排队中'
    assert page.locator('#receive-wake-status').count() == 0
    assert page.get_by_text('请保持屏幕开启', exact=True).count() == 0
    page.locator('#room-language').click()
    assert summary.inner_text() == '2 to receive · 1 receiving · 2 queued'
    assert page.get_by_text('Keep the screen on', exact=True).count() == 0
    page.locator('#room-language').click()
    first_progress = incoming.get_by_role('progressbar').first
    first_cancel = incoming.get_by_role('button', name='取消', exact=True).first
    # Receive byte/rate ticks should not cause device-status announcements.
    page.evaluate("""() => {
        const node=document.getElementById('peer-live-status');
        window.peerByteUpdates=0;
        new MutationObserver(() => window.peerByteUpdates++)
          .observe(node,{childList:true,characterData:true,subtree:true});
    }""")
    page.evaluate("handleBinary(state.peers.get('first'), new ArrayBuffer(16384))")
    page.wait_for_function("document.querySelector('#incoming-requests [role=progressbar]').getAttribute('aria-valuenow') === '25'")
    first_cancel.focus()
    page.evaluate("window.focusedReceiveAction = document.activeElement; handleBinary(state.peers.get('first'), new ArrayBuffer(16384))")
    page.wait_for_function("document.querySelector('#incoming-requests [role=progressbar]').getAttribute('aria-valuenow') === '50'")
    assert first_progress.get_attribute('aria-valuenow') == '50'
    assert page.evaluate('window.peerByteUpdates') == 0
    assert page.evaluate("document.activeElement===window.focusedReceiveAction && window.focusedReceiveAction.isConnected")

    page.evaluate("""() => {
        const peer=state.peers.get('first');
        peer.ready=false;
        suspendReceivesForSignalRecovery(peer);
        renderPeers();
    }""")
    assert summary.inner_text() == '2 待接收 · 3 等待重连'
    incoming.get_by_role('button', name='接收全部 (2)', exact=True).click()
    assert summary.inner_text() == '1 等待发送方 · 1 排队中 · 3 等待重连'
    page.evaluate("window.reviewFinish('one')")
    page.evaluate("window.reviewFinish('two')")
    assert summary.inner_text() == '3 等待重连 · 2 可保存'
    saves = incoming.get_by_role('link', name='保存', exact=True)
    assert saves.count() == 2
    assert all(saves.nth(i).get_attribute('download') == 'a.txt' for i in (0, 1))
    saves.nth(1).focus()
    page.evaluate("""() => {
        window.focusedReceiveAction = document.activeElement;
        // Reconciliation can replace every job object, as a follower tab does.
        state.jobs = state.jobs.map(job => ({...job}));
        const offer = state.offers.get('second:second-offer');
        offer.files.reverse();
        renderRoomFiles();
    }""")
    assert page.evaluate("document.activeElement===window.focusedReceiveAction && window.focusedReceiveAction.isConnected")
    with page.expect_download() as downloaded:
        page.keyboard.press('Enter')
    assert downloaded.value.suggested_filename == 'a.txt'
    assert Path(downloaded.value.path()).read_bytes() == b'two'
    assert incoming.get_by_role('link', name='保存', exact=True).count() == 2
    page.evaluate("""() => {
        const old = state.jobs.find(job => job.fileId==='b2');
        forgetReceiveRecord(old, '已释放下载缓存');
    }""")
    assert page.evaluate("!window.focusedReceiveAction.isConnected && document.activeElement===document.body")
    assert incoming.get_by_role('link', name='保存', exact=True).count() == 1

    # A real Enter after re-render invokes the current job's Cancel, once.
    page.evaluate("""() => {
        window.reviewPeer('third','Green Bear');
        renderPeers();
        window.reviewOffer('third','third-offer',[['c1','poster.png',65536]]);
    }""")
    third = incoming.get_by_text('poster.png', exact=True).locator('../..')
    third.get_by_role('button',name='接收',exact=True).click()
    page.evaluate('window.reviewStart()')
    screenshots = os.getenv('SAMEWAVE_RECEIVE_SCREENSHOTS')
    if screenshots and label in ('mobile','desktop'):
        page.evaluate("""() => {
            if (toastTimer !== null) {clearTimeout(toastTimer); toastTimer=null;}
            document.getElementById('toast').hidden=true;
            handleBinary(state.peers.get('third'),new ArrayBuffer(16384));
            window.scrollTo(0,0);
        }""")
        page.wait_for_function("document.querySelector('#incoming-requests [role=progressbar]').getAttribute('aria-valuenow') === '25'")
        Path(screenshots).mkdir(parents=True,exist_ok=True)
        page.screenshot(path=str(Path(screenshots) / f'receive-{label}.png'), full_page=True)
    third.get_by_role('button',name='取消',exact=True).focus()
    page.evaluate("""() => {
        window.focusedReceiveAction = document.activeElement;
        const previous = state.active;
        state.active = {...previous};
        state.jobs = state.jobs.map(job => job===previous ? state.active : job);
        renderRoomFiles();
    }""")
    assert page.evaluate("document.activeElement===window.focusedReceiveAction && window.focusedReceiveAction.isConnected")
    page.keyboard.press('Enter')
    assert page.evaluate("""window.__messages.filter(m => m.packet.kind==='cancel-file' && m.packet.fileId==='c1').length === 1"""), (
        page.evaluate("""() => ({messages:window.__messages,
            focus:document.activeElement.outerHTML.slice(0,300),
            status:state.active?.status,
            active:state.active?.fileId})"""),errors)
    assert not page.evaluate("window.focusedReceiveAction.isConnected")

    clear = page.locator('#clear-download-cache')
    message = page.locator('#action-confirm-message')
    clear.click()
    assert '清理后，不能再从本页下载这些副本。若对方已撤回文件，需请对方重新分享。' in message.inner_text()
    assert '已保存到设备的文件和正在接收的任务不受影响。' in message.inner_text()
    page.locator('#action-confirm-cancel').click()
    page.locator('#room-language').click()
    assert '3 waiting to reconnect' in summary.inner_text()
    assert '1 ready to save' in summary.inner_text()
    page.evaluate("""() => {
        state.jobs.push({peerId:'third',offerId:'retry',fileId:'retry',name:'retry.txt',size:3,
            recovering:true,cancelled:false,url:null,status:'恢复传输受阻，1 秒后自动重试（1/3）'});
        renderRoomFiles();
    }""")
    assert '3 waiting to reconnect · 1 waiting to retry' in summary.inner_text()
    clear.click()
    assert 'you can no longer download these copies' in message.inner_text()
    assert 'ask them to share it again' in message.inner_text()
    page.locator('#action-confirm-cancel').click()
    page.evaluate("""() => {
        forgetReceiveRecord(state.jobs.find(job => job.fileId==='b1'),'已释放下载缓存');
        state.jobs.push({peerId:'third',offerId:'old',fileId:'uncertain',name:'fixture.log',size:3,
            cancelled:false,url:null,status:'失败：未确认写入清理，请检查目标文件'});
        renderRoomFiles();
    }""")
    clear.click()
    assert 'Some write cleanup results are unconfirmed' in message.inner_text()
    assert 'Clear finished receive records?' in message.inner_text()
    assert 'download these copies' not in message.inner_text()
    page.locator('#action-confirm-cancel').click()
    page.evaluate("""() => {
        state.jobs.push({peerId:'retry-remote',offerId:'retry-test',fileId:'rr',name:'retry-check.bin',
            size:5,received:0,cancelled:false,url:null,status:'失败：传输停滞超时'});
        renderRoomFiles();
    }""")
    retry_row = incoming.locator('.file-row').filter(has_text='retry-check.bin')
    retry = retry_row.get_by_role('button', name='Retry', exact=True)
    assert 'Sending device offline' in retry_row.inner_text()
    assert retry.count() == 0
    page.locator('#room-language').click()
    assert '发送设备已离线，重新连接后可再次接收' in retry_row.inner_text()
    page.locator('#room-language').click()
    page.evaluate("""() => {
        const peer = window.reviewPeer('retry-remote','Retry Sender');
        peer.receiveDrain={failed:false};
        window.reviewOffer('retry-remote','retry-test',[['rr','retry-check.bin',5]]);
    }""")
    assert 'Retry unavailable' in retry_row.inner_text()
    assert retry.count() == 0
    page.evaluate("state.peers.get('retry-remote').receiveDrain.failed=true; renderPeers()")
    assert 'Pair again' in retry_row.inner_text()
    assert retry.count() == 0
    page.evaluate("delete state.peers.get('retry-remote').receiveDrain; renderPeers()")
    assert retry.is_enabled()
    retry.focus()
    page.evaluate("window.focusedRetry=document.activeElement; renderRoomFiles()")
    assert page.evaluate('document.activeElement===window.focusedRetry && window.focusedRetry.isConnected')
    page.evaluate("state.active=null; state.queue=[]")
    page.keyboard.press('Enter')
    assert page.evaluate("""window.__messages.filter(m => m.packet.kind==='request-file'
        && m.packet.fileId==='rr').length === 1""")
    assert page.evaluate('document.documentElement.scrollWidth === innerWidth')
    assert not errors, errors
    page.close()
    print(f'PASS receive review {label}: zh/en summary, focus, same-name download, cleanup', flush=True)



def assert_peer_live_status(browser):
    page = browser.new_page(viewport={'width':1300,'height':900})
    errors = []
    page.on('pageerror', lambda exc: errors.append(str(exc)))
    page.route('https://samewave.test/', lambda route: route.fulfill(status=200, content_type='text/html', body=html))
    page.route('https://samewave.test/api/**', lambda route: route.abort())
    page.route('https://samewave.test/static/lucide.svg', serve_icons)
    page.goto('https://samewave.test/')
    page.evaluate("""() => {
        state.code='A11Y'; state.generation='fixture';
        state.ws={readyState:WebSocket.OPEN,send(){}};
        state.peers.set('a',{id:'a',name:'Blue Moon',ready:true,attemptHistory:[],pc:{}});
        state.peers.set('b',{id:'b',name:'Red Fox',ready:false,connectTimer:1,attemptHistory:[],pc:{}});
        showRoom(true); renderPeers();
    }""")
    status = page.locator('#peer-live-status')
    assert status.count() == 1, 'device status changes need a stable live status region'
    assert status.get_attribute('role') == 'status'
    assert status.get_attribute('aria-live') == 'polite'
    assert status.get_attribute('aria-atomic') == 'true'
    assert status.inner_text() == '2 台：Blue Moon，可直传；Red Fox，连接中'
    # Real Chromium AX tree exposes the status and live properties, even
    # though the region is visually hidden and the peer rows can collapse.
    cdp = page.context.new_cdp_session(page)
    root_id = cdp.send('DOM.getDocument')['root']['nodeId']
    node_id = cdp.send('DOM.querySelector', {'nodeId':root_id,'selector':'#peer-live-status'})['nodeId']
    def assert_ax():
        nodes = cdp.send('Accessibility.getPartialAXTree', {'nodeId':node_id,'fetchRelatives':True})['nodes']
        node = next(n for n in nodes if n.get('role',{}).get('value') == 'status')
        props = {v['name']: v['value']['value'] for v in node['properties']}
        assert not node['ignored'] and props['live'] == 'polite' and props['atomic'] is True
    assert_ax()
    page.evaluate("""() => {
        const node=document.getElementById('peer-live-status');
        window.peerLiveChanges=[];
        new MutationObserver(() => window.peerLiveChanges.push(node.textContent))
          .observe(node,{childList:true,characterData:true,subtree:true});
    }""")
    toggle=page.locator('#toggle-peer-list')
    toggle.click()
    assert page.locator('#peer-list').is_hidden()
    assert_ax()
    page.evaluate("window.focusedPeerControl=document.activeElement; renderPeers(); renderPeers(); renderRoomFiles()")
    assert page.evaluate("window.peerLiveChanges.length") == 0
    assert page.evaluate("document.activeElement===window.focusedPeerControl")
    # Overall header remains unready, but one peer transitions independently.
    page.evaluate("state.peers.get('b').reason='重新连接'; renderPeers()")
    assert status.inner_text() == '2 台：Blue Moon，可直传；Red Fox，重新连接中'
    page.evaluate("state.peers.get('b').ready=true; renderPeers()")
    assert status.inner_text() == '2 台：Blue Moon，可直传；Red Fox，可直传'
    page.evaluate("state.peers.get('b').ready=false; state.peers.get('b').reason='直连多次尝试未成功'; renderPeers()")
    assert status.inner_text() == '2 台：Blue Moon，可直传；Red Fox，暂不可直传'
    assert page.evaluate("window.peerLiveChanges.length") == 3
    assert page.evaluate("document.activeElement===window.focusedPeerControl")
    assert page.locator('#toast').is_hidden()
    page.locator('#room-language').click()
    assert status.inner_text() == '2 devices: Blue Moon, Ready; Red Fox, Transfer unavailable'
    page.evaluate("state.ws=null; state.generation=''; renderPeers()")
    assert status.inner_text() == 'Device status unconfirmed'
    page.evaluate("state.ws={readyState:WebSocket.OPEN,send(){}};state.generation='fixture';state.peers.delete('b');renderPeers()")
    assert status.inner_text() == '1 device: Blue Moon, Ready'
    page.evaluate("state.peers.clear();renderPeers()")
    assert status.inner_text() == 'Waiting for devices'
    assert status.inner_text() == page.locator('#connection-status').inner_text()
    page.evaluate("showRoom(false);renderPeers()")
    assert status.inner_text() == ''
    assert not errors, errors
    page.close()
    print('PASS peer live status: accessible tree, zh/en, stable mutations, collapsed list, focus, departure', flush=True)


with sync_playwright() as playwright:
    binary = os.getenv('CHROMIUM_BINARY')
    options = {'headless': True}
    if binary:
        options['executable_path'] = binary
    browser = playwright.chromium.launch(**options)
    assert_peer_live_status(browser)
    if os.getenv('SAMEWAVE_PEER_A11Y_ONLY'):
        browser.close()
        raise SystemExit(0)
    for width, height, label in [(1300, 900, 'desktop'), (390, 844, 'mobile'), (320, 720, 'narrow-mobile')]:
        assert_receive_review(browser, width, height, label)
    if os.getenv('SAMEWAVE_RECEIVE_REVIEW_ONLY'):
        browser.close()
        raise SystemExit(0)
    for width, height, label in [(1300, 900, 'desktop'), (390, 844, 'mobile'), (320, 720, 'narrow-mobile')]:
        page = browser.new_page(viewport={'width': width, 'height': height}, device_scale_factor=1)
        errors = []
        page.on('pageerror', lambda exc: errors.append(str(exc)))
        # Give the offline document a real, intercepted HTTPS origin so the
        # invite-link handler can be tested without any external network.
        page.route('https://samewave.test/', lambda route: route.fulfill(status=200, content_type='text/html', body=html))
        page.route('https://samewave.test/api/**', lambda route: route.abort())
        page.route('https://samewave.test/static/lucide.svg', serve_icons)
        page.goto('https://samewave.test/')
        assert_visible_lucide_icons(page)
        # The homepage is the viewport, not an inset rounded presentation card.
        def assert_full_bleed_home():
            bounds = page.locator('main.app-shell').bounding_box()
            assert bounds and abs(bounds['x']) < 1 and abs(bounds['y']) < 1
            assert abs(bounds['width'] - width) < 1 and bounds['height'] >= height - 1
            assert page.locator('main.app-shell').evaluate("""node => {
                const s = getComputedStyle(node);
                return s.borderRadius === '0px' && s.borderTopWidth === '0px' &&
                       s.boxShadow === 'none' && document.documentElement.scrollWidth === innerWidth;
            }"""), 'homepage must have no outer card or horizontal overflow'
        assert_full_bleed_home()
        footer = page.locator('#safety-footer')
        assert footer.is_visible()
        assert footer.inner_text() == '为保护隐私，请仅向可信设备分享配对码。'
        assert footer.evaluate("""node => {
            const range = document.createRange();
            range.selectNodeContents(node);
            return getComputedStyle(node).fontSize === '11px' &&
                range.getClientRects().length === 1 &&
                node.getBoundingClientRect().top >= document.querySelector('#enter-room').getBoundingClientRect().bottom;
        }""")
        # The device is an unboxed row; the pairing code has a borderless translucent surface.
        avatar = page.locator('#home-device-avatar').bounding_box()
        device = page.locator('.entry-device').bounding_box()
        name = page.locator('.entry-device .device-name-line').bounding_box()
        editor = page.locator('.room-code-editor').bounding_box()
        code_label = page.locator('.entry-room-code label').bounding_box()
        enter = page.locator('#enter-room').bounding_box()
        intro = page.locator('.home-intro').bounding_box()
        assert avatar and device and name and editor and code_label and enter and intro
        assert abs(avatar['height'] - device['height']) <= 2
        assert device['height'] <= editor['height'] * 0.75
        assert page.locator('.entry-device').evaluate("node => { const s = getComputedStyle(node); return s.backgroundColor === 'rgba(0, 0, 0, 0)' && s.borderTopWidth === '0px' && s.boxShadow === 'none'; }")
        def assert_code_surface():
            assert page.locator('.room-code-editor').evaluate("node => { const s = getComputedStyle(node); return s.borderTopWidth === '0px' && s.backgroundColor.endsWith(', 0.5)'); }")
        assert_code_surface()
        assert 16 <= page.locator('#home-device-label').evaluate('node => parseFloat(getComputedStyle(node).fontSize)') <= 18
        assert page.locator('#edit-home-device-name svg').evaluate('node => parseFloat(getComputedStyle(node).width)') == 18
        # Keep the approved responsive typography independent of code length.
        def assert_home_typography():
            narrow = width <= 760
            expected_title = (min(34, max(30, width * .082)) if narrow
                              else min(48, max(37, width * .034)))
            title_size = page.locator('.home-intro h1').evaluate(
                'node => parseFloat(getComputedStyle(node).fontSize)')
            subtitle_size = page.locator('.home-intro p').evaluate(
                'node => parseFloat(getComputedStyle(node).fontSize)')
            assert abs(title_size - expected_title) < .1, (label, title_size, expected_title)
            assert subtitle_size == (15 if narrow else 17), (label, subtitle_size)
            assert page.locator('#enter-room').evaluate("""node => {
                const r = node.getBoundingClientRect();
                return r.top >= 0 && r.bottom <= innerHeight + 1;
            }"""), 'pairing button should remain in the first viewport'
        assert_home_typography()
        assert page.locator('.home-intro h1').inner_text() == '轻松连接，自在分享'
        assert page.locator('.home-intro p').inner_text() == '仅适用于局域网文件互传，输入相同配对码即可分享，无需安装应用。'
        assert page.locator('.orbit-planet').evaluate_all('(nodes) => nodes.every(n => parseFloat(getComputedStyle(n).width) <= parseFloat(getComputedStyle(document.querySelector("#home-device-avatar")).width))')
        assert abs(avatar['x'] - device['x']) <= 2
        assert avatar['x'] + avatar['width'] <= name['x']
        assert abs(avatar['y'] + avatar['height']/2 - name['y'] - name['height']/2) <= 2
        assert intro['y'] + intro['height'] + 20 <= device['y']
        assert device['y'] + device['height'] <= editor['y']
        assert editor['y'] + editor['height'] <= code_label['y']
        assert code_label['y'] + code_label['height'] <= enter['y']
        assert enter['x'] >= 0 and enter['x'] + enter['width'] <= width
        assert page.locator('.entry-device-chip, .device-pill').count() == 0
        assert page.locator('.entry-room-code label').inner_text() == '配对码'
        assert page.locator('.entry-room-code #regenerate-code').count() == 1
        assert page.locator('#connection-status').is_hidden()
        assert page.locator('.orbit-track').count() == 5
        core = page.locator('.orbit-core').bounding_box()
        inner = page.locator('.orbit-inner').bounding_box()
        assert core and inner
        assert 29 <= (inner['width'] - core['width']) / 2 <= 49
        assert abs(inner['x'] + inner['width']/2 - core['x'] - core['width']/2) < 1
        assert abs(inner['y'] + inner['height']/2 - core['y'] - core['height']/2) < 1
        assert page.locator('.orbit-inner .orbit-planet').evaluate('node => parseFloat(getComputedStyle(node).width) / 2') < (inner['width'] - core['width']) / 2
        # Preserve the inner and outer rings; successive radial gaps increase smoothly.
        diameters = [page.locator('.orbit-' + ring).bounding_box()['width'] for ring in ['inner', 'near', 'middle', 'wide', 'outer']]
        span = diameters[-1] - diameters[0]
        assert span > 0
        ratios = [(b - a) / span for a, b in zip(diameters, diameters[1:])]
        assert all(abs(actual - expected) < .005 for actual, expected in zip(ratios, [.16, .22, .28, .34])), ratios
        assert page.locator('.orbit-halo').evaluate("node => getComputedStyle(node).animationName") == 'home-breathe'
        page.locator('#home-help').click()
        assert page.locator('#home-guide').is_visible()
        assert page.locator('#home-guide li').count() == 3
        assert page.locator('#home-guide li strong').first.inner_text() == '连接同一局域网'
        assert page.locator('#guide-safety-title').inner_text() == '安全与隐私'
        assert page.locator('.orbit-guide-note p').count() == 1
        assert page.locator('.orbit-guide-note p').inner_text() == '文件通过设备间的加密连接直传，不经服务器中转。请使用可信的局域网，只向你信任的人分享配对码。'
        assert page.locator('.guide-warning-icon').is_visible()
        assert page.locator('.orbit-guide-note').evaluate("el => getComputedStyle(el).backgroundColor") == 'rgb(250, 241, 223)'
        page.keyboard.press('Escape')
        assert page.locator('#home-guide').is_hidden()
        page.locator('#home-language').click()
        assert page.locator('.entry-room-code label').inner_text() == 'Pairing code'
        assert page.locator('.home-intro h1').inner_text() == 'Connect. Share. Effortlessly.'
        assert page.locator('.home-intro p').inner_text() == 'For local network file sharing only. Use the same pairing code to share files. No app installation needed.'
        assert page.locator('#entry-button-label').inner_text() == 'Start pairing'
        assert_home_typography()
        assert footer.inner_text() == 'For privacy, share codes only with trusted devices.'
        assert footer.evaluate("node => { const r = document.createRange(); r.selectNodeContents(node); return r.getClientRects().length === 1; }")
        page.locator('#home-help').click()
        assert page.locator('#home-guide-title').inner_text() == 'How to use'
        assert page.locator('#home-guide li strong').first.inner_text() == 'Connect to the same local network'
        assert page.locator('#guide-safety-title').inner_text() == 'Security and privacy'
        assert 'over an encrypted connection, without a server relay.' in page.locator('.orbit-guide-note').inner_text()
        assert 'Use a trusted local network and share pairing codes only with people you trust.' in page.locator('.orbit-guide-note').inner_text()
        page.locator('#home-guide-close').click()
        page.locator('#home-language').click()
        light_core = page.locator('.orbit-core').evaluate('node => getComputedStyle(node).backgroundImage')
        page.locator('#home-theme').click()
        assert page.locator('html').get_attribute('data-home-theme') == 'dark'
        assert_full_bleed_home()
        assert_code_surface()
        assert page.locator('.orbit-core').evaluate('node => getComputedStyle(node).backgroundImage') != light_core
        assert_home_typography()
        assert abs(page.locator('.orbit-core').bounding_box()['width'] - core['width']) < 1
        page.screenshot(path=str(ROOT / 'docs' / f'{label}-home-dark.png'), full_page=True)
        page.locator('#home-theme').click()
        assert page.locator('.orbit-core').evaluate('node => getComputedStyle(node).backgroundImage') == light_core
        assert page.locator('html').get_attribute('data-home-theme') == 'light'
        assert re.fullmatch(r'\d{4}', page.locator('#room-code-input').input_value())
        assert page.locator('#device-name').count() == 0
        assert page.locator('#room-device-name').count() == 0
        assert re.fullmatch(r'(Blue|Amber|Coral|Silver|Violet|Mint|Peach|Rose|Golden|Indigo|Sky|Teal) (Moon|Star|Comet|Planet|Nova|Cloud|Nebula|Meteor|Halo|Dawn|Dusk|Ray)', page.locator('#home-device-label').inner_text())
        initial_avatar = page.locator('#home-device-avatar').evaluate('node => getComputedStyle(node).backgroundImage')
        assert 'radial-gradient' in initial_avatar
        assert page.locator('#home-device-avatar').inner_text() == ''
        # A randomly assigned default can already be "Coral Fox". In that
        # case make one real edit first, so the toast assertion is deterministic.
        if page.locator('#home-device-label').inner_text() == 'Coral Fox':
            page.locator('#edit-home-device-name').click()
            page.locator('#home-device-label').fill('Amber Bear')
            page.locator('#home-device-label').press('Enter')
        page.locator('#edit-home-device-name').click()
        assert page.locator('#home-device-label').get_attribute('contenteditable') == 'plaintext-only'
        page.locator('#home-device-label').fill('Coral Fox')
        page.locator('#home-device-label').press('Enter')
        assert page.locator('#home-device-label').inner_text() == 'Coral Fox'
        assert page.locator('#home-device-label').get_attribute('contenteditable') == 'false'
        assert page.locator('#home-device-avatar').inner_text() == ''
        renamed_avatar = page.locator('#home-device-avatar').evaluate('node => getComputedStyle(node).backgroundImage')
        assert page.locator('#my-device-avatar').evaluate('node => getComputedStyle(node).backgroundImage') == renamed_avatar
        page.locator('#toast').wait_for(state='visible', timeout=2000)
        assert page.locator('#toast-message').inner_text() == '设备名称已修改'
        assert page.locator('#toast').get_attribute('role') == 'status'
        bounds = page.locator('#toast').bounding_box()
        assert bounds and bounds['x'] >= 0 and bounds['x'] + bounds['width'] <= width
        def assert_toast_clears_footer():
            assert page.locator('#toast').is_visible()
            assert page.evaluate("""() => {
                const notice = document.querySelector('#toast').getBoundingClientRect();
                const footer = document.querySelector('#safety-footer').getBoundingClientRect();
                return notice.bottom <= footer.top + 1;
            }"""), 'toast must not obscure the safety footer'
        assert_toast_clears_footer()
        # Enter-room progress lives inside the button and prevents double entry.
        page.evaluate('setEntryLoading(true)')
        assert page.locator('#enter-room').is_disabled()
        assert page.locator('#entry-loading-icon').is_visible()
        assert page.locator('#entry-button-label').inner_text() == '正在配对…'
        assert page.locator('#entry-button-arrow').count() == 0
        page.evaluate('setEntryLoading(false)')
        assert page.locator('#enter-room').is_enabled()
        assert page.locator('#entry-loading-icon').is_hidden()
        assert page.locator('#entry-button-label').inner_text() == '开始配对'
        # Validation is a localized, temporary toast, not a page-level error.
        page.locator('#edit-home-device-name').click()
        page.locator('#home-device-label').fill('')
        page.locator('#home-device-label').press('Enter')
        assert page.locator('#home-device-label').inner_text() == 'Coral Fox'
        assert page.locator('#toast-message').inner_text() == '设备名称需要为 1–40 个字符'
        assert page.locator('#toast').get_attribute('data-tone') == 'error'
        assert page.locator('#feedback').is_hidden()
        page.locator('#home-language').click()
        assert page.locator('#toast-message').inner_text() == 'Device names must contain 1–40 characters.'
        page.locator('#home-language').click()
        assert page.locator('#toast-message').inner_text() == '设备名称需要为 1–40 个字符'
        page.locator('#toast').wait_for(state='hidden', timeout=5000)
        assert page.locator('#toast-message').inner_text() == ''
        page.locator('#room-code-input').fill('12')
        page.locator('#room-code-input').press('Enter')
        assert page.locator('#pairing-code-error').is_visible()
        assert page.locator('#room-code-input').get_attribute('aria-invalid') == 'true'
        assert page.locator('#pairing-code-error').inner_text() == '请输入 4–16 位字母或数字'
        page.locator('#room-code-input').fill('5832')
        assert page.locator('#pairing-code-error').is_hidden()
        assert page.locator('#feedback').is_hidden()
        # Pairing progress remains in the Enter button.
        page.evaluate("feedback('正在配对…')")
        assert page.locator('#feedback').is_hidden()
        assert page.locator('.prototype-note').count() == 0
        assert page.locator('.prototype-chip').count() == 0
        page.evaluate("feedback('')")
        assert page.locator('#feedback').is_hidden()
        # Header status uses distinct offline/waiting/ready color dots.
        status_colors = page.evaluate('''() => {
            const status = document.getElementById('connection-status');
            const color = () => getComputedStyle(status, '::before').backgroundColor;
            status.dataset.state = 'offline';
            const offline = color();
            status.dataset.state = 'waiting';
            const waiting = color();
            status.dataset.state = 'ready';
            const ready = color();
            status.dataset.state = 'offline';
            return [offline, waiting, ready];
        }''')
        assert len(set(status_colors)) == 3, f'connection dot colors indistinguishable: {status_colors}'
        # Measure the actual font, not just the input box. Uppercase W/M are
        # wider than a digit in proportional fonts, so check worst-case codes.
        def assert_code_input_fits():
            for value in ['5832', 'WWWW', 'WWWWWWWWW', 'WWWWWWWWWWWWWWWW', 'HOME2026']:
                page.locator('#room-code-input').fill(value)
                assert page.locator('#room-code-input').evaluate("""node => {
                    const s = getComputedStyle(node);
                    const ctx = document.createElement('canvas').getContext('2d');
                    ctx.font = s.fontWeight + ' ' + s.fontSize + ' ' + s.fontFamily;
                    const spacing = parseFloat(s.letterSpacing) || 0;
                    return ctx.measureText(node.value).width + spacing * node.value.length <= node.clientWidth + 1;
                }"""), f'{label}: input clips {value}'
                assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
        # Exercise every language/theme combination, not just the default pair.
        for theme in ['light', 'dark']:
            assert page.locator('html').get_attribute('data-home-theme') == theme
            for lang, label_text in [('zh-CN', '配对码'), ('en', 'Pairing code')]:
                assert page.locator('html').get_attribute('lang') == lang
                assert page.locator('.entry-room-code label').inner_text() == label_text
                assert_code_input_fits()
                page.locator('#home-language').click()
            page.locator('#home-theme').click()
        page.locator('#room-code-input').blur()
        page.evaluate("if (toastTimer !== null) { clearTimeout(toastTimer); toastTimer = null; document.getElementById('toast').hidden = true; }")
        page.screenshot(path=str(ROOT / 'docs' / f'{label}-static.png'), full_page=True)

        page.evaluate('''() => {
            const d = window.__demo;
            d.state.code = 'HOME2026';
            d.showRoom(true);
            setRoomCodeDisplay('HOME2026');
            document.getElementById('my-device-label').textContent = 'Coral Fox';
            d.renderPeers();
        }''')
        # Only an ongoing state (or an actionable invite fallback) may stay.
        page.evaluate("feedback('正在恢复连接…')")
        assert page.locator('#feedback').is_hidden()
        page.evaluate("feedback('连接中断，将在 2 秒后自动恢复…', true)")
        assert page.locator('#feedback').is_visible()
        assert '2 秒' in page.locator('#feedback').inner_text()
        page.evaluate("feedback('')")
        assert page.locator('#feedback').is_hidden()
        # Keep only the invite-link action; the full code is selectable text.
        assert page.locator('#copy-code').count() == 0
        assert page.locator('.room-title-line button').count() == 1
        assert page.locator('.room-title-line #copy-room-link').count() == 1
        assert page.locator('#copy-room-link').get_attribute('aria-label') == '复制邀请链接'
        assert page.locator('#copy-room-link').is_visible()
        assert page.locator('.room-title-line .chip').count() == 0
        assert page.locator('.room-actions #copy-room-link').count() == 0
        code_number = page.locator('#room-name').bounding_box()
        code_label = page.locator('.room-heading-copy > .tiny-label').bounding_box()
        assert code_number and code_label and code_label['y'] >= code_number['y'] + code_number['height']
        assert page.locator('.room-heading-copy > .tiny-label').inner_text() == '配对码'
        assert page.locator('#room-name').evaluate('node => parseFloat(getComputedStyle(node).fontSize)') >= (22 if width <= 600 else 30)
        assert page.locator('.room-heading-copy > .tiny-label').evaluate('node => getComputedStyle(node).fontSize') == '11px'
        # A previous click can leave the pointer over the drop zone on a narrow screen.
        # Check the resting style rather than the intentionally tinted hover style.
        page.mouse.move(0, 0)
        # The background transition takes 150ms even after hover has ended.
        page.wait_for_function("getComputedStyle(document.getElementById('drop-zone')).backgroundColor === 'rgba(0, 0, 0, 0)'", timeout=2000)
        assert page.locator('.drop-symbol').evaluate('node => getComputedStyle(node).backgroundImage') == 'none'
        assert page.locator('.drop-symbol').evaluate('node => getComputedStyle(node).backgroundColor') == 'rgba(128, 128, 128, 0.12)'
        assert page.locator('.room-actions button').count() == 1
        assert page.locator('.room-actions button').inner_text() == '退出'
        assert page.locator('.site-header .brand').inner_text() == 'Samewave'
        assert page.locator('.room-heading #my-device-avatar').is_visible()
        assert page.locator('.peer-panel #my-device-avatar').count() == 0
        assert page.locator('.peer-panel h2').inner_text() == '设备'
        assert page.locator('.peer-panel h3').count() == 0
        assert page.locator('.upload-panel h2').inner_text() == '我的分享'
        assert page.locator('.room-right > .panel').nth(1).locator('h2').inner_text() == '接收文件'
        assert page.locator('#peer-list .empty').inner_text() == '连接恢复后将显示设备'
        page.evaluate("""() => {
            const d = window.__demo;
            d.state.ws = {readyState: WebSocket.OPEN, send(){}};
            d.state.generation = 'empty-room-test';
            d.renderPeers();
        }""")
        assert page.locator('#peer-list .empty').inner_text() == '请在其他设备输入相同配对码'
        assert page.locator('#connection-status').inner_text() == '等待其他设备'
        page.evaluate("window.__demo.state.ws = null; window.__demo.state.generation = ''; window.__demo.renderPeers()")
        assert page.locator('#peer-list .device-group').count() == 0
        assert footer.is_visible()
        assert footer.inner_text() == '为保护隐私，请仅向可信设备分享配对码。'
        assert footer.evaluate("node => node.getBoundingClientRect().top >= document.querySelector('.room-grid').getBoundingClientRect().bottom - 1")
        def assert_room_heading(viewport_width, value):
            page.evaluate("(code) => setRoomCodeDisplay(code)", value)
            heading = page.locator('.room-heading').bounding_box()
            identity = page.locator('.room-heading .identity-strip').bounding_box()
            code = page.locator('.room-heading-copy').bounding_box()
            exit_action = page.locator('.room-actions').bounding_box()
            assert heading and identity and code and exit_action
            assert abs(code['x'] + code['width'] / 2 - viewport_width / 2) <= 2
            compact = viewport_width <= 600 or (viewport_width <= 860 and len(value) > 4)
            if compact:
                assert identity['x'] + identity['width'] <= exit_action['x'] + 1
                assert abs(identity['y'] + identity['height']/2 - exit_action['y'] - exit_action['height']/2) <= 2
                assert code['y'] >= max(identity['y']+identity['height'], exit_action['y']+exit_action['height'])
            else:
                assert identity['x'] + identity['width'] <= code['x'] + 1
                assert code['x'] + code['width'] <= exit_action['x'] + 1
                assert abs(identity['y'] + identity['height']/2 - code['y'] - code['height']/2) <= 2
                assert abs(exit_action['y'] + exit_action['height']/2 - code['y'] - code['height']/2) <= 2
            assert page.locator('#room-name').evaluate("""node => {
                const range = document.createRange();
                range.selectNodeContents(node);
                const text = range.getBoundingClientRect();
                const pill = node.closest('.room-title-line').getBoundingClientRect();
                const copy = document.querySelector('#copy-room-link').getBoundingClientRect();
                return range.getClientRects().length === 1 && text.left >= pill.left - 1 &&
                    text.right <= copy.left + 1 && copy.right <= pill.right + 1;
            }"""), f'{viewport_width}px: room code not completely visible: {value}'
            assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
            if viewport_width <= 600:
                assert page.locator('#my-device-label').evaluate("""node => {
                    const avatar = document.getElementById('my-device-avatar').getBoundingClientRect();
                    const name = node.getBoundingClientRect();
                    const range = document.createRange(); range.selectNodeContents(node);
                    return range.getClientRects().length === 1 &&
                        name.left >= avatar.right - 1 && name.top < avatar.bottom &&
                        node.scrollWidth <= node.clientWidth + 1;
                }"""), f'{viewport_width}px: ordinary device name must remain readable'
        for code_value in ['5832', 'HOME2026', 'WWWWWWWWWWWWWWWW']:
            assert_room_heading(width, code_value)
        if width > 860:
            for extra_width in [360, 480, 600, 601, 768, 860, 861, 1024, 1600]:
                page.set_viewport_size({'width': extra_width, 'height': height})
                for code_value in ['5832', 'HOME2026', 'WWWWWWWWWWWWWWWW']:
                    assert_room_heading(extra_width, code_value)
            page.set_viewport_size({'width': width, 'height': height})
        assert_room_heading(width, 'HOME2026')
        assert page.locator('#my-device-avatar').evaluate("node => getComputedStyle(node).fontSize === '0px' && getComputedStyle(node).backgroundImage.includes('radial-gradient')")
        avatar_size = '24px' if width <= 370 else '26px' if width <= 600 else '48px'
        assert page.locator('#my-device-avatar').evaluate("node => getComputedStyle(node).width") == avatar_size
        assert page.locator('#my-device-avatar').evaluate("node => getComputedStyle(node).height") == avatar_size
        avatar_box = page.locator('#my-device-avatar').bounding_box()
        name_box = page.locator('#my-device-label').bounding_box()
        assert avatar_box and name_box
        assert name_box['x'] >= avatar_box['x'] + avatar_box['width'] - 1
        assert name_box['y'] + name_box['height']/2 <= avatar_box['y'] + avatar_box['height'] + 1
        assert page.locator('#room-screen .identity-strip').evaluate("node => getComputedStyle(node, '::before').content === 'none'")
        assert page.locator('#room-screen .room-grid').evaluate("node => getComputedStyle(node).gridTemplateColumns.split(' ').length") == 1
        # The peer rail spans the workspace. Desktop panes sit side by side;
        # compact layouts share one tab bar and only one visible panel.
        def assert_workspace_geometry(viewport_width):
            page.wait_for_function("() => document.getElementById('file-tabs').hidden === (innerWidth > 860)")
            shell = page.locator('main.app-shell').bounding_box()
            devices = page.locator('.peer-panel').bounding_box()
            files = page.locator('.room-right').bounding_box()
            assert shell and devices and files
            assert abs(shell['width'] - min(viewport_width, 1280)) <= 1
            assert abs(devices['width'] - files['width']) <= 1
            assert files['y'] >= devices['y'] + devices['height']
            if viewport_width > 860:
                upload = page.locator('#share-panel').bounding_box()
                incoming = page.locator('#receive-panel').bounding_box()
                drop = page.locator('#drop-zone').bounding_box()
                assert upload and incoming and drop
                assert abs(upload['y'] - incoming['y']) <= 1
                assert abs(upload['height'] - incoming['height']) <= 1
                assert abs(incoming['x'] - upload['x'] - upload['width'] - 16) <= 1
                assert incoming['width'] > upload['width']
                assert abs(drop['height'] - 156) <= 1
                assert page.locator('#drop-zone').evaluate("node => getComputedStyle(node).borderStyle") == 'dashed'
            else:
                assert page.locator('#file-tabs').is_visible()
                assert page.locator('#share-panel').is_visible()
                assert page.locator('#receive-panel').is_hidden()
                assert page.locator('#share-tab').get_attribute('aria-selected') == 'true'
                page.locator('#share-tab').press('ArrowRight')
                assert page.locator('#receive-panel').is_visible()
                assert page.locator('#share-panel').is_hidden()
                assert page.locator('#receive-tab').get_attribute('aria-selected') == 'true'
                page.locator('#receive-tab').press('ArrowLeft')
                assert page.locator('#share-panel').is_visible()
                assert page.locator('#receive-panel').is_hidden()
            assert page.locator('#drop-zone').evaluate("node => getComputedStyle(node).flexDirection") == 'column'
            assert page.locator('#sent-files').evaluate("node => node.previousElementSibling.id") == 'shared-availability'
            assert page.locator('#shared-availability').is_hidden()
            assert page.evaluate('document.documentElement.scrollWidth <= window.innerWidth')
        assert_workspace_geometry(width)
        if width > 860:
            for wide in [861, 1024, 1600]:
                page.set_viewport_size({'width': wide, 'height': 1000})
                assert_workspace_geometry(wide)
            page.set_viewport_size({'width': 768, 'height': height})
            assert_workspace_geometry(768)
            page.set_viewport_size({'width': width, 'height': height})
            assert_workspace_geometry(width)
        assert page.locator('#room-theme').is_visible()
        assert page.locator('#room-language').is_visible()
        assert page.locator('#room-help').is_visible()
        assert page.locator('.prototype-chip').count() == 0
        page.locator('#room-help').click()
        assert page.locator('#home-guide li strong').first.inner_text() == '连接同一局域网'
        page.locator('#home-guide-close').click()
        page.locator('#room-language').click()
        assert page.locator('html').get_attribute('lang') == 'en'
        assert page.locator('.room-heading-copy > .tiny-label').inner_text() == 'Pairing code'
        assert page.locator('.peer-panel h2').inner_text() == 'Devices'
        assert page.locator('.peer-panel h3').count() == 0
        assert footer.inner_text() == 'For privacy, share codes only with trusted devices.'
        assert footer.evaluate("node => { const r = document.createRange(); r.selectNodeContents(node); return r.getClientRects().length === 1; }")
        assert page.locator('.upload-panel h2').inner_text() == 'My shared files'
        assert page.locator('.room-right > .panel').nth(1).locator('h2').inner_text() == 'Receive files'
        assert page.locator('#drop-zone strong').inner_text() == 'Drag files here'
        assert page.locator('#leave-room').inner_text() == 'Exit'
        assert page.locator('#peer-list .empty').inner_text() == 'Devices will appear when connected'
        assert page.locator('#incoming-requests .empty').inner_text() == 'No files yet'
        assert page.locator('#connection-status').inner_text() == 'Reconnecting'
        assert_room_heading(width, 'WWWWWWWWWWWWWWWW')
        assert_room_heading(width, 'HOME2026')
        assert page.locator('#room-theme').get_attribute('aria-label') == 'Switch to dark mode'
        assert page.evaluate("localStorage.getItem('orbit-pair-language')") == 'en'
        assert page.evaluate('document.documentElement.scrollWidth <= window.innerWidth')
        page.locator('#room-help').click()
        assert page.locator('#home-guide li strong').first.inner_text() == 'Connect to the same local network'
        page.locator('#home-guide-close').click()
        page.locator('#room-language').click()
        assert page.locator('html').get_attribute('lang') == 'zh-CN'
        assert page.locator('.room-heading-copy > .tiny-label').inner_text() == '配对码'
        page.locator('#room-theme').click()
        assert page.locator('html').get_attribute('data-home-theme') == 'dark'
        assert page.locator('body').evaluate("node => getComputedStyle(node).colorScheme") == 'dark'
        assert page.locator('body').evaluate("node => getComputedStyle(node).backgroundColor") == 'rgb(23, 23, 28)'
        assert_room_heading(width, 'WWWWWWWWWWWWWWWW')
        assert_room_heading(width, 'HOME2026')
        assert page.locator('.drop-symbol').evaluate('node => getComputedStyle(node).backgroundImage') == 'none'
        assert page.locator('.drop-symbol').evaluate('node => getComputedStyle(node).backgroundColor') == 'rgba(128, 128, 128, 0.12)'
        assert page.evaluate('document.documentElement.scrollWidth <= window.innerWidth')
        page.screenshot(path=str(ROOT / 'docs' / f'room-{label}-dark.png'), full_page=True)
        # English and dark theme together must preserve the same layout.
        page.locator('#room-language').click()
        assert page.locator('html').get_attribute('lang') == 'en'
        assert page.locator('html').get_attribute('data-home-theme') == 'dark'
        assert page.locator('.room-heading-copy > .tiny-label').inner_text() == 'Pairing code'
        assert page.locator('#leave-room').inner_text() == 'Exit'
        assert page.locator('#room-theme').get_attribute('aria-label') == 'Switch to light mode'
        assert footer.inner_text() == 'For privacy, share codes only with trusted devices.'
        assert footer.evaluate("node => { const r = document.createRange(); r.selectNodeContents(node); return r.getClientRects().length === 1; }")
        for code_value in ['5832', 'HOME2026', 'WWWWWWWWWWWWWWWW']:
            assert_room_heading(width, code_value)
        assert_room_heading(width, 'HOME2026')
        assert_workspace_geometry(width)
        page.locator('#room-language').click()
        page.locator('#room-theme').click()
        assert page.locator('html').get_attribute('data-home-theme') == 'light'
        page.evaluate('''() => {
            Object.defineProperty(navigator, 'clipboard', {
                configurable: true,
                value: {writeText: async text => { window.__copiedRoom = text; }}
            });
        }''')
        page.locator('#copy-room-link').click()
        page.wait_for_function("document.getElementById('toast-message').textContent === '邀请链接已复制'")
        assert page.evaluate('window.__copiedRoom') == 'https://samewave.test/#room=HOME2026'
        assert page.locator('#toast').is_visible()
        assert page.locator('#room-toast-slot > #toast').count() == 1
        assert page.evaluate("document.querySelector('#toast').getBoundingClientRect().bottom <= document.querySelector('.room-heading').getBoundingClientRect().top + 1")
        footer.scroll_into_view_if_needed()
        assert_toast_clears_footer()
        page.evaluate('window.scrollTo(0, 0)')
        assert page.locator('#peer-list .device-row').count() == 0
        assert page.locator('#drop-target').count() == 0
        assert page.locator('#peer-list button').count() == 0
        # Regression: async SDP processing must finish before later ICE candidates.
        assert page.evaluate('''async () => {
            const observed = [];
            const dispatch = window.__demo.orderedMessageHandler(async message => {
                observed.push('begin-' + message);
                if (message === 'offer') await new Promise(resolve => setTimeout(resolve, 30));
                observed.push('end-' + message);
            }, error => { throw error; });
            await Promise.all([dispatch('offer'), dispatch('candidate')]);
            return observed.join(',');
        }''') == 'begin-offer,end-offer,begin-candidate,end-candidate'
        # Regression: local ICE can appear synchronously inside setLocalDescription.
        # SDP must be relayed before the buffered ICE candidate.
        assert page.evaluate('''async () => {
            const old = window.RTCPeerConnection;
            const log = [];
            class FakePC {
                constructor() { this.connectionState='new'; this.iceConnectionState='new'; }
                createDataChannel() { return {readyState:'connecting'}; }
                createOffer() { return Promise.resolve({type:'offer',sdp:'sdp'}); }
                async setLocalDescription(offer) {
                    this.localDescription=offer;
                    const candidate={candidate:'candidate:1 1 udp 1 192.168.1.2 999 typ host',
                        toJSON(){return {candidate:this.candidate,sdpMid:'0',sdpMLineIndex:0}}};
                    this.onicecandidate({candidate});
                }
                close() { this.connectionState='closed'; }
            }
            window.RTCPeerConnection = FakePC;
            window.__demo.state.ws={readyState:WebSocket.OPEN,send:payload=>log.push(JSON.parse(payload))};
            try {
                const peer=await window.__demo.createPeer('ice-order-test','P',true,'mock-session');
                clearTimeout(peer.connectTimer); peer.pc.close();
                window.__demo.state.peers.delete(peer.id);
                return log.map(x=>x.signal.type).join(',');
            } finally {
                window.RTCPeerConnection=old;
                window.__demo.state.ws=null;
            }
        }''') == 'offer,candidate'
        # A signal from an already-removed session cannot recreate a ghost peer.
        assert page.evaluate('''async () => {
            const d = window.__demo;
            const absent = !d.state.peers.has('stale-peer');
            await d.handleServer({
                type:'signal', from:'stale-peer', fromGeneration:'previous',
                signal:{type:'offer',sdp:'old-sdp'},
            });
            return absent && !d.state.peers.has('stale-peer');
        }''')
        # A visual-only room mock has no actual WebSocket session; it must
        # not claim that the live room is connected.
        assert page.locator('#connection-status').inner_text() == '正在恢复连接'
        assert page.locator('#connection-status').get_attribute('data-state') == 'waiting'
        assert page.locator('#toggle-diagnostics').count() == 1
        assert page.locator('#qa-enable').count() == 0
        assert page.locator('#qa-panel').is_hidden()
        # A file can be shared before another device arrives.
        with page.expect_file_chooser() as chooser:
            page.locator('#drop-zone').click()
        chooser.value.set_files({'name': 'first.txt', 'mimeType': 'text/plain', 'buffer': b'hello'})
        assert page.evaluate('window.__demo.state.ownOffers.length') == 1
        assert page.evaluate('window.__messages.length') == 0
        assert page.locator('#sent-files .file-row').count() == 1
        assert page.locator('#sent-files .file-row button').inner_text() == '撤回'
        assert page.locator('#shared-availability').inner_text() == '连接恢复后可接收'
        assert page.locator('#drop-zone').get_attribute('data-compact') == 'true'
        assert page.locator('#drop-zone strong').inner_text() == ('添加文件' if width <= 860 else '拖放文件到这里')
        assert page.locator('#drop-zone').bounding_box()['height'] < 100
        if width <= 860:
            assert page.locator('#drop-zone').bounding_box()['height'] >= 44
        else:
            assert page.locator('#drop-zone').evaluate("node => getComputedStyle(node).borderStyle") == 'dashed'
            assert page.locator('#drop-zone .drop-detail').is_visible()
        assert '已分享' not in page.locator('#sent-files .file-row').inner_text()
        assert page.locator('#shared-count').inner_text() == '1 个文件'

        # Verify all ready devices get the existing catalog, but unready ones do not.
        page.evaluate('''() => {
            const d = window.__demo;
            for (const [id, name, ready] of [['peer-1','Amber Bear',true],
                                             ['peer-2','Silver Otter',true],
                                             ['peer-3','Sky Owl',false]]) {
                const peer = {id, name, ready, reason:'等待局域网连接',
                    attempt:1, stage:'mock-ready', attemptHistory:[], startedAt:Date.now(),
                    readyAt:ready ? Date.now() : null,
                    sending:new Map(), syncedOffers:new Set(), pc:{close(){}},
                    channel:{readyState:'open', send: data =>
                        window.__messages.push({id, packet:JSON.parse(data)})}};
                d.state.peers.set(id, peer);
                d.syncSharedOffers(peer);
            }
            d.renderPeers();
        }''')
        assert page.evaluate('window.__messages.length') == 2
        assert page.evaluate('window.__messages.every(m => m.packet.kind === "file-list")')
        # A previous websocket incarnation cannot disconnect a newer one.
        assert page.evaluate('''async () => {
            const d = window.__demo;
            const peer = d.state.peers.get('peer-2');
            peer.generation = 'current-session';
            await d.handleServer({type:'peer-offline',id:'peer-2',generation:'old-session'});
            await d.handleServer({type:'peer-unavailable',id:'peer-2',generation:'old-session'});
            return d.state.peers.get('peer-2') === peer;
        }''')
        assert page.locator('#peer-list .device-row').count() == 3
        assert page.locator('#peer-list .peer-shield-button:disabled').count() == 3
        # Fake ready peers do not override the intentionally missing WebSocket:
        # a room cannot claim full connectivity with signalling disconnected.
        assert page.locator('#connection-status').inner_text() == '正在恢复连接'
        assert page.locator('#connection-status').get_attribute('data-state') == 'waiting'
        assert page.locator('#shared-availability').inner_text() == '连接恢复后可接收'
        assert page.locator('#device-count').inner_text() == '—'
        assert page.locator('#peer-list .device-status.ready').count() == 0
        assert page.locator('#peer-list .device-status.unknown').count() == 3
        device_order = page.locator('#peer-list .device-row strong').all_inner_texts()
        if width <= 860:
            assert page.locator('#peer-list').is_hidden()
            assert page.locator('#peer-summary').is_visible()
            assert '状态待确认' in page.locator('#peer-summary').inner_text()
            assert page.locator('#toggle-peer-list').get_attribute('aria-expanded') == 'false'
            page.locator('#toggle-peer-list').click()
        assert page.locator('#peer-list').is_visible()
        assert page.locator('#toggle-peer-list').get_attribute('aria-expanded') == 'true'
        # Simulate live signaling: statuses update without reordering devices.
        # No change to the actual connection controller or the existing test transport.
        page.evaluate("""() => {
            const d = window.__demo;
            d.state.ws = {readyState: WebSocket.OPEN, send(){}};
            d.state.generation = 'grouping-test';
            d.renderPeers();
        }""")
        assert page.locator('#peer-list .device-status.ready').count() == 2
        assert page.locator('#peer-list .device-status.waiting').count() == 1
        assert page.locator('#peer-list .device-row').filter(has_text='Sky Owl').locator('.device-status.waiting').count() == 1
        assert page.locator('#peer-list .device-row strong').all_inner_texts() == device_order
        assert page.locator('#device-count').inner_text() == '3 台'
        assert page.locator('#shared-availability').is_hidden()
        assert page.locator('#peer-list .peer-shield-button:enabled').count() == 3
        shield_button=page.locator('#peer-list .peer-shield-button').first
        assert shield_button.bounding_box()["width"]>=44 and shield_button.bounding_box()["height"]>=44
        shield_button.focus()
        page.evaluate("state.shielded.add('peer-2');renderPeers()")
        assert page.locator('#peer-list .device-status').filter(has_text='已屏蔽').count()==1
        assert page.locator('#peer-list .peer-shield-button').filter(has_text='解除屏蔽').count()==1
        assert page.evaluate("document.activeElement?.dataset?.shieldPeer") == 'peer-1'
        assert '已屏蔽' in page.locator('#peer-live-status').text_content()
        page.evaluate("state.shielded.clear();renderPeers()")
        assert page.locator('#peer-list .device-status.ready').count()==2
        # Failure remains separate from active connection attempts. The
        # presentation must not alter the peer's canonical ready flag.
        page.evaluate("""() => {
            const peer = window.__demo.state.peers.get('peer-3');
            peer.reason = '直连多次尝试未成功：请检查设备网络或防火墙';
            peer.exhaustedAt = Date.now();
            window.__demo.renderPeers();
        }""")
        assert page.locator('#peer-list .device-status.failed').inner_text() == '暂不可直传'
        assert page.evaluate("window.__demo.state.peers.get('peer-3').ready") is False
        page.locator('#toggle-peer-list').click()
        assert page.locator('#peer-list').is_hidden()
        assert '1 台暂不可直传' in page.locator('#peer-summary').inner_text()
        page.evaluate("state.peers.get('peer-3').reason='路径检查失败：fixture'; renderPeers()")
        assert '1 台直连检查未通过' in page.locator('#peer-summary').inner_text()
        page.evaluate("state.peers.get('peer-3').reason='直连多次尝试未成功：请检查设备网络或防火墙'; renderPeers()")
        page.locator('#toggle-peer-list').click()
        assert page.locator('#peer-list').is_visible()
        page.locator('#room-language').click()
        assert page.locator('.peer-panel h2').inner_text() == 'Devices'
        assert page.locator('#peer-list .device-status.failed').inner_text() == 'Transfer unavailable'
        page.locator('#room-language').click()
        page.evaluate("""() => {
            const peer = window.__demo.state.peers.get('peer-3');
            peer.exhaustedAt = null;
            peer.reason = '等待局域网连接';
            peer.connectTimer = 123456;
            window.__demo.renderPeers();
        }""")
        assert page.locator('#peer-list .device-status.waiting').inner_text() == '连接中'
        page.evaluate("window.__demo.state.peers.get('peer-3').connectTimer = null; window.__demo.state.peers.get('peer-3').ready = true; window.__demo.renderPeers()")
        assert page.locator('#peer-list .device-status.ready').count() == 3
        assert page.locator('#peer-list .device-row strong').all_inner_texts() == device_order
        assert page.locator('#peer-list .device-group').count() == 0
        page.evaluate("""() => {
            const d = window.__demo;
            d.state.peers.get('peer-3').ready = false;
            d.state.ws = null; d.state.generation = '';
            d.renderPeers();
        }""")
        assert page.locator('#peer-list .device-status.ready').count() == 0
        assert page.locator('#peer-list .device-status.unknown').count() == 3
        page.locator('#toggle-diagnostics').click()
        assert page.locator('#diagnostics-panel').is_visible()
        # Ordinary diagnostics show a compact localized summary, not ICE
        # jargon. Detailed redacted data remains available via Copy.
        summary = page.locator('#diagnostics-content').inner_text()
        assert 3 <= page.locator('#diagnostics-content .diagnostic-line').count() <= 5
        assert '设备在线状态待确认' in summary
        assert '协商记录：' not in summary and '文件请求 发/收' not in summary
        assert page.locator('#copy-diagnostics').inner_text() == '复制诊断'
        # A real browser download from the normal, redacted diagnostics action
        # when clipboard permission is denied. Only synthetic fixtures here.
        page.evaluate("""() => Object.defineProperty(navigator, 'clipboard', {
            configurable:true, value:{writeText:async()=>{throw Error('clipboard blocked')}}
        })""")
        with page.expect_download(timeout=10000) as diagnostic:
            page.locator('#copy-diagnostics').click()
        assert diagnostic.value.suggested_filename == 'samewave-ice-diagnostics.json'
        report = json.loads(Path(diagnostic.value.path()).read_text(encoding='utf-8'))
        assert 'peerCount' in report
        assert 'fullDebug' not in report and 'events' not in report and 'room' not in report
        assert page.evaluate('document.documentElement.scrollWidth <= window.innerWidth')
        page.locator('#toggle-diagnostics').click()
        assert page.locator('#diagnostics-panel').is_hidden()
        assert page.locator('#peer-list .device-icon').first.inner_text() == ''
        assert page.locator('#peer-list .device-icon').first.evaluate("node => node.style.backgroundImage === (() => { const el = document.createElement('div'); el.style.backgroundImage = deviceAvatar('Amber Bear'); return el.style.backgroundImage; })()")
        assert page.locator('#peer-list .device-icon').evaluate_all("nodes => nodes.every(n => getComputedStyle(n).backgroundImage.includes('radial-gradient'))")
        peer_size = '28px' if width <= 370 else '30px' if width <= 600 else '36px' if width > 860 else '40px'
        assert page.locator('#peer-list .device-icon').evaluate_all(f"nodes => nodes.every(node => getComputedStyle(node).width === '{peer_size}' && getComputedStyle(node).height === '{peer_size}')")
        if width <= 600:
            assert page.locator('#peer-list .device-row').evaluate_all("""nodes => nodes.every(row => {
                const avatar = row.querySelector('.device-icon').getBoundingClientRect();
                const name = row.querySelector('strong').getBoundingClientRect();
                return getComputedStyle(row).flexDirection === 'row' &&
                    row.querySelector('strong').scrollWidth <= row.querySelector('strong').clientWidth + 1 &&
                    name.left >= avatar.right - 1 && name.top < avatar.bottom;
            })""")
        page.evaluate("shareFiles(Array.from({length:21},()=>({size:1,name:'test.txt'})))")
        assert page.locator('#toast-message').inner_text() == '一次请选择 1–20 个文件'
        assert page.locator('#feedback').is_hidden()
        page.locator('#edit-device-name').click()
        assert page.locator('#my-device-label').get_attribute('contenteditable') == 'plaintext-only'
        page.locator('#my-device-label').fill('Not saved')
        page.locator('#my-device-label').press('Escape')
        assert page.locator('#my-device-label').inner_text() == 'Coral Fox'
        page.locator('#edit-device-name').click()
        page.locator('#my-device-label').fill('Peach Panda')
        page.locator('#my-device-label').press('Enter')
        assert page.locator('#my-device-label').inner_text() == 'Peach Panda'
        assert page.locator('#toast-message').inner_text() == '设备名称已修改'
        assert page.locator('#toast').is_visible()
        assert page.locator('#home-device-label').inner_text() == 'Peach Panda'
        assert page.locator('#my-device-avatar').inner_text() == ''
        assert page.locator('#my-device-avatar').evaluate('node => node.style.backgroundImage') == page.locator('#home-device-avatar').evaluate('node => node.style.backgroundImage')
        assert page.locator('#my-device-avatar').evaluate("node => node.style.backgroundImage === (() => { const el = document.createElement('div'); el.style.backgroundImage = deviceAvatar('Peach Panda'); return el.style.backgroundImage; })()")

        # New uploads are announced to *all* connected devices, without a recipient selector.
        page.evaluate('''() => {
            const transfer = new DataTransfer();
            transfer.items.add(new File(['dropped'], 'second.txt', {type:'text/plain'}));
            document.getElementById('drop-zone').dispatchEvent(new DragEvent('drop', {
                bubbles:true, cancelable:true, dataTransfer:transfer,
            }));
        }''')
        assert page.evaluate('window.__messages.length') == 4
        assert page.evaluate('window.__messages.slice(2).every(m => m.packet.files[0].name === "second.txt")')
        assert page.locator('#sent-files .file-row').count() == 2
        # A later arriving verified device sees both batches, via P2P metadata sync.
        page.evaluate('''() => {
            const d = window.__demo;
            const id = 'peer-4';
            const peer = {id, name:'Violet Wolf', ready:true, syncedOffers:new Set(),
                attempt:1, stage:'mock-ready', attemptHistory:[], startedAt:Date.now(), readyAt:Date.now(),
                sending:new Map(), pc:{close(){}}, channel:{readyState:'open', send: data =>
                window.__messages.push({id, packet:JSON.parse(data)})}};
            d.state.peers.set(id, peer); d.syncSharedOffers(peer); d.renderPeers();
        }''')
        assert page.evaluate('window.__messages.length') == 6
        assert page.evaluate('window.__messages.slice(-2).every(m => m.id === "peer-4")')

        # Incoming room-wide file lists keep the individual / receive-all queue UX.
        page.evaluate('''async () => {
            const d = window.__demo;
            await d.receiveChannel(d.state.peers.get('peer-1'), JSON.stringify({
                kind:'file-list', offerId:'received', files:[
                    {id:'file-a', name:'Design.pdf', size:278312},
                    {id:'file-b', name:'Photo.png', size:92345}
                ]}));
        }''')
        assert page.locator('#transfer-jobs').count() == 0
        assert page.locator('#incoming-requests .file-row').count() == 2
        assert page.locator('.request .file-row button').count() == 2
        assert page.locator('.request-footer button').inner_text() == '接收全部 (2)'
        if width <= 860:
            assert page.locator('#receive-tab-count').inner_text() == '2'
            assert '2 待接收' in page.locator('#receive-tab-status').inner_text()
            assert page.locator('#share-panel').is_visible()
            assert page.locator('#receive-panel').is_hidden()
            page.screenshot(path=str(ROOT / 'docs' / f'room-{label}-share-tab-static.png'), full_page=True)
            page.locator('#receive-tab').click()
            assert page.locator('#receive-panel').is_visible()
            assert page.locator('#share-panel').is_hidden()
        if width <= 600:
            assert page.locator('.request .file-row').evaluate_all("""rows => rows.every(row => {
                const info = row.querySelector('.item-info').getBoundingClientRect();
                const button = row.querySelector('button').getBoundingClientRect();
                return button.width >= 44 && button.height >= 44 && button.left >= info.right - 1 &&
                    Math.abs(button.top + button.height/2 - info.top - info.height/2) <= 2;
            })"""), 'single receive actions must stay beside the file information'

        # Separate file-list batches from the same true peer are ONE device
        # group. A different peer with exactly the same name stays distinct.
        page.evaluate('''async () => {
            const d = window.__demo;
            await d.receiveChannel(d.state.peers.get('peer-1'), JSON.stringify({
                kind:'file-list', offerId:'another-batch',
                files:[{id:'file-c',name:'Archive.zip',size:54321}],
            }));
        }''')
        assert page.locator('#incoming-requests > .request').count() == 1
        assert page.locator('#incoming-requests > .request .file-row').count() == 3
        assert page.locator('#incoming-requests .request-head small').inner_text() == '3 个文件'
        assert page.locator('.request-footer button').inner_text() == '接收全部 (3)'
        page.locator('.request-footer button').click()
        assert page.evaluate('window.__demo.state.jobs.length') == 3
        assert page.evaluate('''() => window.__demo.state.jobs.map(j => j.offerId)''') == [
            'received','received','another-batch'
        ], 'Receive All must keep each file original offer ID'
        assert page.evaluate('window.__demo.state.queue.length') == 2
        # Return to the clean two-file baseline for the existing queue test.
        page.evaluate('''() => {
            const d = window.__demo;
            for (const job of d.state.jobs) if (job.timer) clearTimeout(job.timer);
            d.state.active = null; d.state.queue = []; d.state.jobs = [];
            for (const offer of d.state.offers.values()) {
                for (const file of offer.files) file.status = 'pending';
            }
            d.renderRoomFiles();
        }''')

        page.evaluate('''async () => {
            const d = window.__demo;
            d.state.peers.get('peer-2').name = d.state.peers.get('peer-1').name;
            await d.receiveChannel(d.state.peers.get('peer-2'), JSON.stringify({
                kind:'file-list', offerId:'distinct-peer',
                files:[{id:'file-z',name:'Other.bin',size:42}],
            }));
        }''')
        assert page.locator('#incoming-requests > .request').count() == 2
        assert page.locator('#incoming-requests > .request').first.locator('.file-row').count() == 3
        assert page.locator('#incoming-requests > .request').nth(1).locator('.file-row').count() == 1
        assert page.locator('#incoming-requests .request-head strong').nth(0).inner_text() != (
            page.locator('#incoming-requests .request-head strong').nth(1).inner_text())
        assert page.locator('#request-count').inner_text() == '4 个文件'
        page.screenshot(path=str(ROOT / 'docs' / f'room-{label}-grouped-files.png'), full_page=True)
        page.evaluate('''() => {
            const d = window.__demo;
            d.state.offers.delete('peer-1:another-batch');
            d.state.offers.delete('peer-2:distinct-peer');
            d.state.peers.get('peer-2').name = 'Silver Otter';
            d.renderRoomFiles();
        }''')
        assert page.locator('#incoming-requests .file-row').count() == 2
        if width <= 860:
            # Default compact presentation for the busy workspace, without
            # removing device details or any file actions from the controller.
            if page.locator('#peer-list').is_visible():
                page.locator('#toggle-peer-list').click()
            page.evaluate("if (toastTimer !== null) { clearTimeout(toastTimer); toastTimer = null; document.getElementById('toast').hidden = true; } window.scrollTo(0,0)")
            first = page.locator('#incoming-requests .file-row').first.bounding_box()
            page.screenshot(path=str(ROOT / 'docs' / f'room-{label}-compact-static.png'), full_page=True)
            assert first and first['y'] + first['height'] <= height, (label, 'first receive action must be reachable in the initial viewport', first, height)
            page.locator('#toggle-peer-list').click()
        page.screenshot(path=str(ROOT / 'docs' / f'room-{label}-static.png'), full_page=True)
        page.locator('.request .file-row button').first.click()
        assert page.evaluate('window.__demo.state.jobs.length') == 1
        assert page.locator('#incoming-requests .file-row').count() == 2
        assert page.locator('#incoming-requests .job-row').count() == 1
        assert page.locator('#incoming-requests .job-row button').inner_text() == '取消'
        assert page.locator('.request-footer button').count() == 0
        page.locator('#incoming-requests').get_by_role('button', name='接收', exact=True).click()
        assert page.evaluate('window.__demo.state.jobs.length') == 2
        assert page.evaluate('window.__demo.state.queue.length') == 1
        assert page.locator('#incoming-requests .file-row').count() == 2
        assert page.locator('#incoming-requests .job-row').count() == 2
        assert page.locator('.request input[type=checkbox]').count() == 0

        # The same entry shows live progress, then a Save action without duplication.
        page.evaluate('''() => {
            const d = window.__demo;
            const job = d.state.jobs[0];
            job.status = '传输中';
            d.state.active = job;
            job.received = 0;
            resetReceiveRate(job, performance.now()-1000);
            job.received = job.size / 2;
            recordReceiveProgress(job);
            d.renderRoomFiles();
        }''')
        assert '传输中' in page.locator('#incoming-requests .job-row').first.inner_text()
        assert page.locator('#incoming-requests .job-row .progress > div').first.get_attribute('style') == 'width: 50%;'
        progress = page.locator('#incoming-requests .job-row [role="progressbar"]').first
        assert progress.get_attribute('aria-label') == '接收进度'
        assert progress.get_attribute('aria-valuenow') == '50'
        if width <= 860:
            job_snapshot = page.evaluate("JSON.stringify(state.jobs.map(j=>[j.fileId,j.status,j.received]))")
            page.locator('#share-tab').click()
            assert page.locator('#receive-panel').is_hidden()
            assert page.locator('#receive-tab-status').inner_text() == '1 正在接收 · 1 排队中'
            assert page.evaluate("JSON.stringify(state.jobs.map(j=>[j.fileId,j.status,j.received]))") == job_snapshot
            page.locator('#receive-tab').click()
            assert page.locator('#incoming-requests [role=progressbar]').first.get_attribute('aria-valuenow') == '50'
        for icon_selector, name in [('#sent-files .file-icon', 'file-up'), ('#incoming-requests .file-icon', 'file-down')]:
            icons = page.locator(icon_selector)
            assert icons.count() > 0
            assert icons.evaluate_all("""(nodes, name) => nodes.every(n =>
                n.getAttribute('aria-hidden') === 'true' &&
                n.querySelector('svg').dataset.lucide === name &&
                n.querySelector('svg use').getAttribute('href') === '/static/lucide.svg#' + name &&
                getComputedStyle(n.querySelector('svg')).width === '20px')""", name)
        assert_visible_lucide_icons(page)
        assert '/s · 剩余约 ' in page.locator('#incoming-requests .job-row .transfer-rate').first.inner_text()
        assert page.locator('#incoming-requests .job-row .transfer-rate').count() == 1
        # A live language switch re-renders the UI, but never rewrites file
        # names, transfer status, queue identity, byte counts or pairing code.
        snapshot = page.evaluate("JSON.stringify(window.__demo.state.jobs.map(j => [j.fileId,j.status,j.received]))")
        page.locator('#room-language').click()
        assert 'Receiving' in page.locator('#incoming-requests .job-row').first.inner_text()
        assert page.locator('#incoming-requests .job-row [role="progressbar"]').first.get_attribute('aria-label') == 'Receive progress'
        assert '/s · About ' in page.locator('#incoming-requests .job-row .transfer-rate').first.inner_text()
        assert page.locator('#incoming-requests .job-row button').first.inner_text() == 'Cancel'
        assert page.locator('#sent-files .file-row button').first.inner_text() == 'Withdraw'
        assert page.locator('#shared-count').inner_text() == '2 files'
        assert page.locator('#request-count').inner_text() == '2 files'
        assert page.locator('#incoming-requests .job-row .item-info strong').first.inner_text() == 'Design.pdf'
        assert page.evaluate("JSON.stringify(window.__demo.state.jobs.map(j => [j.fileId,j.status,j.received]))") == snapshot
        assert page.evaluate('document.documentElement.scrollWidth <= window.innerWidth')
        page.locator('#room-language').click()
        assert '传输中' in page.locator('#incoming-requests .job-row').first.inner_text()
        assert page.evaluate("JSON.stringify(window.__demo.state.jobs.map(j => [j.fileId,j.status,j.received]))") == snapshot
        page.evaluate('''() => {
            const d = window.__demo;
            const job = d.state.jobs[0];
            job.received = job.size;
            job.status = '校验通过，点击保存';
            job.url = 'blob:test-received';
            d.state.active = null;
            d.state.offers.get('peer-1:received').files.find(f => f.id === job.fileId).status = 'complete';
            d.renderRoomFiles();
        }''')
        assert page.locator('#incoming-requests .file-row').count() == 2
        assert page.locator('#incoming-requests a.download-link[download="Design.pdf"]').count() == 1
        assert page.locator('#incoming-requests .transfer-rate').count() == 0
        assert page.locator('#incoming-requests .job-row [role="progressbar"]').count() == 0
        assert '可保存' in page.locator('#incoming-requests .job-row').first.inner_text()
        save_link = page.locator('#incoming-requests a.download-link[download="Design.pdf"]')
        assert save_link.evaluate("node => getComputedStyle(node).backgroundColor") == page.locator('.primary').first.evaluate("node => getComputedStyle(node).backgroundColor")
        clear_button = page.get_by_role('button', name='清理缓存', exact=True)
        assert clear_button.count() == 1
        assert clear_button.evaluate("node => node.id === 'clear-download-cache' && node.previousElementSibling.id === 'incoming-requests'")
        # One unobtrusive bottom-right control, outside the list scroll area.
        assert clear_button.evaluate("""node => {
            const list = node.previousElementSibling.getBoundingClientRect();
            const button = node.getBoundingClientRect();
            const panel = node.parentElement.getBoundingClientRect();
            return button.top >= list.bottom - 1 && button.right <= panel.right &&
                button.left >= list.left + list.width / 2;
        }""")
        assert clear_button.bounding_box()['height'] >= (44 if width <= 860 else 36)
        assert page.locator('#receive-panel .section-heading #clear-download-cache').count() == 0
        assert page.locator('#incoming-requests').get_by_role('button', name='清理缓存', exact=True).count() == 0
        assert page.evaluate('document.documentElement.scrollWidth <= window.innerWidth')
        assert save_link.bounding_box()['height'] >= (44 if width <= 600 else 36)
        page.keyboard.press('Tab')
        save_link.focus()
        assert save_link.evaluate("node => node.matches(':focus-visible') && getComputedStyle(node).outlineStyle === 'solid'")
        save_link.blur()

        # The next file can fail and expose Retry in its original row.
        page.evaluate('''() => {
            const d = window.__demo;
            const job = d.state.jobs[1];
            d.state.queue = d.state.queue.filter(item => item !== job);
            job.status = '失败：模拟连接中断';
            d.state.offers.get('peer-1:received').files.find(f => f.id === job.fileId).status = 'failed';
            d.renderRoomFiles();
        }''')
        retry = page.locator('#incoming-requests').get_by_role('button', name='重试', exact=True)
        assert retry.count() == 1
        assert page.locator('#incoming-requests .transfer-status.failed').count() == 1
        # Both kinds of finished receive use the same panel action;
        # individual rows never expose a cache/record cleanup action.
        assert page.locator('#incoming-requests').get_by_role('button', name='清除记录', exact=True).count() == 0
        assert page.locator('#incoming-requests').get_by_role('button', name='清理缓存', exact=True).count() == 0
        clear_button.click()
        assert page.locator('#action-confirmation').is_visible()
        assert page.locator('#action-confirm-title').inner_text() == '清理缓存'
        assert '已结束的记录' in page.locator('#action-confirm-message').inner_text()
        page.locator('#action-confirm-cancel').click()
        assert page.evaluate('window.__demo.state.jobs.length') == 2
        clear_button.click()
        page.locator('#action-confirm-accept').click()
        page.wait_for_function('window.__demo.state.jobs.length === 0')
        assert page.locator('#request-count').inner_text() == '2 个文件'
        assert clear_button.is_hidden()
        assert page.locator('#incoming-requests a.download-link').count() == 0
        assert page.locator('#incoming-requests').get_by_role('button', name='接收', exact=True).count() == 2
        # Re-stage a verified receive and a queued/active receive for the
        # separate withdrawal and retained-history layout regressions below.
        page.locator('#incoming-requests').get_by_role('button', name='接收', exact=True).first.click()
        page.evaluate('''() => {
            const d = window.__demo;
            const job = d.state.jobs[0];
            clearTimeout(job.timer);
            job.timer = null;
            job.received = job.size;
            job.status = '校验通过，点击保存';
            job.url = 'blob:test-received';
            d.state.active = null;
            d.state.offers.get('peer-1:received').files.find(f => f.id === job.fileId).status = 'complete';
            d.renderRoomFiles();
        }''')
        page.locator('#incoming-requests').get_by_role('button', name='接收', exact=True).click()
        assert page.evaluate('window.__demo.state.jobs.length') == 2
        assert page.locator('#incoming-requests .job-row').count() == 2

        # Withdrawal propagates to every connected device without affecting other files.
        if width <= 860:
            page.locator('#share-tab').click()
            assert '可保存' in page.locator('#receive-tab-status').inner_text()
        page.locator('#sent-files .file-row button').first.click()
        assert page.locator('#sent-files .file-row').count() == 1
        assert page.evaluate('window.__messages.filter(m => m.packet.kind === "file-withdraw").length') == 3
        if width <= 860:
            page.locator('#receive-tab').click()
        # Withdraw just the completed share. Keep the local download in
        # the same ordinary source group as the other live receive.
        page.evaluate('withdrawPeerFile("peer-1","received",state.jobs.find(job => job.url).fileId)')
        incoming = page.locator('#incoming-requests')
        assert incoming.locator('.request').count() == 1
        assert incoming.locator('.file-row').count() == 2
        assert incoming.locator('a.download-link[download="Design.pdf"]').count() == 1
        assert page.locator('#request-count').inner_text() == '2 个文件'
        assert incoming.locator('.history-group,.disclosure-button').count() == 0
        assert '接收记录' not in incoming.inner_text()
        # Reannounce the same source file. The retained job is attached
        # to it exactly once, rather than producing a duplicate row.
        page.evaluate("""() => {
            const job = state.jobs.find(job => job.url);
            const offer = state.offers.get('peer-1:received');
            offer.files.push({id:job.fileId,name:job.name,size:job.size,status:'complete'});
            renderRoomFiles();
        }""")
        assert incoming.locator('.request').count() == 1
        assert incoming.locator('.file-row').count() == 2
        assert incoming.locator('a.download-link[download="Design.pdf"]').count() == 1
        # The offline uploader's unreceived offers disappear, but local
        # jobs stay in the same ordinary list, without a history section.
        page.evaluate('''async () => {
            const d = window.__demo;
            await d.handleServer({type:'peer-offline', id:'peer-1'});
        }''')
        assert incoming.locator('.request').count() == 1
        assert '已离线设备' in incoming.locator('.request-head').inner_text()
        assert '接收记录' not in incoming.inner_text()
        assert incoming.locator('.file-row').count() == 2
        assert incoming.locator('a.download-link[download="Design.pdf"]').is_visible()
        assert page.locator('#request-count').inner_text() == '2 个文件'
        page.screenshot(path=str(ROOT / 'docs' / f'room-{label}-queue-static.png'), full_page=True)
        assert page.evaluate('state.jobs.some(job => job.recovering)')
        incoming.get_by_role('button', name='取消', exact=True).click()
        assert not page.evaluate('state.jobs.some(job => job.recovering)')
        assert incoming.locator('.history-group,.disclosure-button').count() == 0
        page.evaluate('renderRoomFiles()')
        assert incoming.locator('a.download-link[download="Design.pdf"]').is_visible()
        # Long device and file names must wrap, rather than create horizontal overflow.
        page.evaluate("""() => {
            state.peers.get('peer-2').name = 'W'.repeat(40);
            document.getElementById('my-device-label').textContent = 'W'.repeat(40);
            state.jobs.find(job => job.url).name = 'W'.repeat(180)+'.pdf';
            renderPeers(); renderRoomFiles();
        }""")
        assert page.locator('#peer-list .item-info strong').evaluate_all("nodes => nodes.every(n => n.scrollWidth <= n.clientWidth + 1)")
        assert page.locator('#incoming-requests .item-info strong').evaluate_all("nodes => nodes.every(n => n.scrollWidth <= n.clientWidth + 1)")
        assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
        assert page.evaluate('document.documentElement.scrollWidth <= window.innerWidth'), f'{label} horizontal overflow'
        if width > 860:
            # Many shared/remote files must not push the neighboring pane or
            # drag target below the viewport. Only the lists scroll.
            page.evaluate("""() => {
                for(let batch=0;batch<2;batch++) {
                    const offerId='layout-many-'+batch;
                    state.ownOffers.push({offerId,files:Array.from({length:20},(_,i)=>({id:'layout-own-'+batch+'-'+i,name:'Shared-'+(batch*20+i)+'.zip',size:1024}))});
                    state.offers.set('peer-2:'+offerId,{peerId:'peer-2',offerId,files:Array.from({length:20},(_,i)=>({id:'layout-remote-'+batch+'-'+i,name:'Remote-'+(batch*20+i)+'.zip',size:1024,status:'pending'}))});
                }
                renderSentFiles(); renderRoomFiles();
                window.scrollTo(0,0);
            }""")
            assert page.evaluate("""() => {
                const share = document.getElementById('sent-files'), receive = document.getElementById('incoming-requests');
                return share.scrollHeight > share.clientHeight && receive.scrollHeight > receive.clientHeight;
            }""")
            assert page.evaluate("""() => {
                const share = document.getElementById('sent-files'), receive = document.getElementById('incoming-requests');
                const drop = document.getElementById('drop-zone'), panel = document.getElementById('receive-panel');
                const y = panel.getBoundingClientRect().top, dropY = drop.getBoundingClientRect().top;
                share.scrollTop = share.scrollHeight;
                return share.scrollTop > 0 && receive.scrollTop === 0 &&
                    panel.getBoundingClientRect().top === y && drop.getBoundingClientRect().top === dropY && y < innerHeight;
            }""")
            page.evaluate("document.getElementById('sent-files').scrollTop = 0")
            page.screenshot(path=str(ROOT / 'docs' / 'room-desktop-many-files-static.png'), full_page=True)
            # Exercise the actual drag/drop event on an already populated pane.
            page.evaluate("""() => {
                const dt = new DataTransfer();
                dt.items.add(new File(['dragged'], 'layout-drag.txt', {type:'text/plain'}));
                document.getElementById('drop-zone').dispatchEvent(new DragEvent('drop',{bubbles:true,cancelable:true,dataTransfer:dt}));
            }""")
            page.locator('#sent-files').get_by_text('layout-drag.txt',exact=True).wait_for(state='attached')
            assert page.locator('#sent-files').get_by_text('layout-drag.txt',exact=True).count() == 1
        assert not errors, errors
        print(f'PASS: {label} room broadcast, late join sync, withdrawal, receive queue, rename, no overflow')
        page.close()
    for touch_width in [320, 390]:
        touch = browser.new_page(viewport={'width':touch_width,'height':844}, is_mobile=True, has_touch=True)
        touch.route('https://samewave.test/', lambda route: route.fulfill(status=200, content_type='text/html', body=html))
        touch.route('https://samewave.test/api/**', lambda route: route.abort())
        touch.route('https://samewave.test/static/lucide.svg', serve_icons)
        touch.goto('https://samewave.test/')
        assert_visible_lucide_icons(touch)
        assert touch.evaluate("matchMedia('(hover:none) and (pointer:coarse)').matches")
        def assert_touch_controls(ids):
            for control_id in ids:
                bounds = touch.locator('#' + control_id).bounding_box()
                assert bounds and bounds['width'] >= 44 and bounds['height'] >= 44, (touch_width, control_id, bounds)
                assert bounds['x'] >= 0 and bounds['x'] + bounds['width'] <= touch_width + 1
        assert_touch_controls(['home-help','home-language','home-theme','edit-home-device-name','regenerate-code'])
        touch.evaluate("state.code = '5832'; showRoom(true); setRoomCodeDisplay('5832'); renderPeers()")
        assert_touch_controls(['room-help','room-language','room-theme','edit-device-name','copy-room-link','leave-room','toggle-diagnostics'])
        assert_touch_controls(['share-tab','receive-tab'])
        assert touch.locator('#share-panel').is_visible()
        assert touch.locator('#receive-panel').is_hidden()
        assert touch.locator('#drop-zone strong').inner_text() == '选择文件'
        assert touch.locator('#drop-zone .drop-detail').inner_text() == '可一次选择多个文件'
        touch.locator('#room-language').click()
        assert touch.locator('#drop-zone strong').inner_text() == 'Choose files'
        assert touch.locator('#drop-zone .drop-detail').inner_text() == 'Select one or more files'
        touch.locator('#room-theme').click()
        assert touch.locator('#drop-zone strong').inner_text() == 'Choose files'
        assert_touch_controls(['room-help','room-language','room-theme','edit-device-name','copy-room-link','leave-room','toggle-diagnostics'])
        touch.evaluate("setRoomCodeDisplay('WWWWWWWWWWWWWWWW')")
        assert touch.evaluate('document.documentElement.scrollWidth <= innerWidth')
        touch.screenshot(path=str(ROOT / 'docs' / f'room-touch-{touch_width}-static.png'), full_page=True)
        touch.locator('#receive-tab').click()
        assert touch.locator('#receive-panel').is_visible()
        assert touch.locator('#share-panel').is_hidden()
        assert touch.evaluate('document.documentElement.scrollWidth <= innerWidth')
        touch.close()
    # Simulate a short viewport (keyboard-like height) and landscape. This is
    # not a native mobile keyboard test, but all entry controls must be scrollable.
    for vw, vh in [(390, 360), (844, 390), (1024, 600)]:
        short = browser.new_page(viewport={'width':vw,'height':vh}, has_touch=True)
        short.route('https://samewave.test/', lambda route: route.fulfill(status=200, content_type='text/html', body=html))
        short.route('https://samewave.test/api/**', lambda route: route.abort())
        short.route('https://samewave.test/static/lucide.svg', serve_icons)
        short.goto('https://samewave.test/')
        for lang in ['zh','en']:
            short.locator('#room-code-input').fill('WWWWWWWWWWWWWWWW')
            short.locator('#room-code-input').focus()
            short.locator('#enter-room').scroll_into_view_if_needed()
            bounds = short.locator('#enter-room').bounding_box()
            assert bounds and bounds['y'] >= -1 and bounds['y'] + bounds['height'] <= vh + 1
            assert short.evaluate('document.documentElement.scrollWidth <= innerWidth')
            short.locator('#home-language').click()
        short.close()
    browser.close()
