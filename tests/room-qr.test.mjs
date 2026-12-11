import test from 'node:test';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { qrcode } from '../public/vendor/qrcode-generator/qrcode.mjs';
import { createRoomShareLink } from '../public/room-code.js';

test('QR encoder and license match pinned upstream blobs',()=>{
  for(const [name,sha] of [
    ['qrcode.mjs','444522524987df3a4e37c2a5150dc5c8a052bd44'],
    ['LICENSE.txt','150770c0fc2994865ccdbef6662735cc083e780d'],
  ]){
    const b=readFileSync(new URL('../public/vendor/qrcode-generator/'+name,import.meta.url));
    const hash=createHash('sha1').update('blob '+b.length+'\0').update(b).digest('hex');
    assert.equal(hash,sha,name);
  }
});

test('local QR encodes supported short and maximum-length room links',()=>{
  for(const code of ['0007','ABCDEFGHIJKLMNOP']){
    const link=createRoomShareLink('https://lan-room-transfer.onrender.com',code);
    const qr=qrcode(0,'M');
    qr.addData(link,'Byte');qr.make();
    assert.ok(qr.getModuleCount()>=21);
    assert.match(qr.createDataURL(6,24),/^data:image\/gif;base64,[A-Za-z0-9+/]+=*$/);
  }
});
