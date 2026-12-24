import { inspectSelectedPath, isHostCandidateLine } from './route-policy.js';
import { sha256Hex, isSha256Hex, verifySha256, WEBCRYPTO_BLOB_LIMIT, createIncrementalSha256, snapshotSha256Hex } from './checksum.js';
import { STREAM_VERSION, STREAM_RESUME_VERSION, STREAM_CHUNK_BYTES, STREAM_WINDOW_BYTES, STREAM_HEADER_BYTES, validStreamAttempt, sameStreamAttempt, encodeStreamFrame, decodeStreamFrame, createStreamSendWindow } from './stream-protocol.js';
import { createStreamReceiver, streamStorageErrorCode } from './stream-receive.js';
import { DEVICE_NAME_KEY, deviceAvatar, generateDeviceName, getOrCreateDeviceName } from './device-name.js';
import { generateRandomRoomCode, normalizeRoomCode, createRoomShareLink, parseRoomShareHash } from './room-code.js';

// Research prototype only. Browser APIs cannot reliably prove the OS routing path.
// Advisory only: the receiver still buffers complete files in browser memory.
const LARGE_FILE_WARNING_BYTES = 32 * 1024 * 1024;
const CHUNK_SIZE = 16 * 1024;
const RECEIVE_SEGMENT_FRAMES = 64; // At most 1 MiB of raw frames per Blob.
const PATH_CHECK_CHUNKS = 16;
// Read at most one path-check interval at a time, but keep the wire
// frames at 16 KiB. QA stream reads also respect granted writer credit.
const ORDINARY_READ_BATCH_BYTES = CHUNK_SIZE * PATH_CHECK_CHUNKS;
// Cumulative credits for completed disk writes. Four frames per message
// under load, with prompt feedback whenever a slow writer makes progress.
const STREAM_CREDIT_BATCH_BYTES = 4 * STREAM_CHUNK_BYTES;
const STREAM_CREDIT_MAX_SILENCE_MS = 250;
const ORDINARY_SEND_BUFFER_MAX = 512 * 1024;
const ORDINARY_SEND_BUFFER_LOW = 384 * 1024;
const MAX_FILES = 20;
const PEER_CONNECT_TIMEOUT_MS = 15000;
const PEER_PRIMARY_ATTEMPTS = 2;
const PEER_MAX_ATTEMPTS = 4;
const READY_REANNOUNCE_MAX = 2;
const READY_REANNOUNCE_DELAY_MS = 5000;
const READY_PATH_RECHECK_MAX = 3;
// Only receives resumed after a tab takeover get a bounded, P2P-only retry.
const HANDOFF_RECEIVE_RETRY_DELAYS_MS = [2000, 5000];
const PEER_RECEIVE_RECOVERY_MAX = 3;
const PEER_RECEIVE_RECOVERY_MS = 90000;
const RECEIVE_DRAIN_RETRY_MS = 5000;
const RECEIVE_DRAIN_MAX = 3;
const RESUME_VERSION = 1;
const RESUME_PREFIX_TIMEOUT_MS = 90000;
// Large stream prefixes still require a fresh, complete source scan. Allow
// bounded extra verification time only with scoped, monotonic scan progress.
const STREAM_PREFIX_PROGRESS_MIN_BYTES = 64 * 1024 * 1024;
const STREAM_PREFIX_PROGRESS_STEP_BYTES = 16 * 1024 * 1024;
const STREAM_PREFIX_PROGRESS_INTERVAL_MS = 1000;
const STREAM_PREFIX_PROGRESS_GRACE_MS = 30000;
const STREAM_PREFIX_EXTRA_MAX_MS = 300000;
const STREAM_PREFIX_BUDGET_BYTES_PER_SECOND = 8 * 1024 * 1024;
const RECONNECT_MAX_DELAY_MS = 15000;
const SIGNAL_KEEPALIVE_MS = 20000;
let reconnectTimer = null;
let reconnectAttempts = 0;
let signalKeepaliveTimer = null, signalKeepaliveRecheckTimer = null;
let signalRecover = null;
let signalKeepalivePending = null;
let signalKeepaliveSequence = 0;
let signalKeepaliveSentAt = null, signalLastAckAt = null;
let signalKeepaliveSentMono = null, signalKeepaliveTickAt = null, signalKeepaliveRetry = null;
const signalHealth = { sent: 0, acksReceived: 0, timeouts: 0, disconnects: 0, reconnectsScheduled: 0,
  firstMisses: 0, retryProbes: 0, recoveredAfterMiss: 0, lastAckRttMs: null, maxAckRttMs: null,
  maxWatchdogDelayMs: 0, lastDisconnect: null, lastDisconnectDetail: null };
// This short, tab-local event order is safer than sharing full debug logs.
// In particular, it distinguishes a new "created" room from "resumed" after
// an idle disconnect without exposing room/session identifiers or IPs.
const signalHistory = [];
// Keep completed connection summaries, not old peers, file metadata or bytes.
const closedTransferHistory = [];
function streamSendSnapshot(peer) {
  const token = [...(peer.sending?.values() || [])].find(t => t.stream?.window);
  if (!token) return peer.lastStreamSend || null;
  const stream = token.stream, window = stream.window;
  return {
    phase:stream.phase, sentBytes:window.sent, acknowledgedBytes:window.written,
    outstandingBytes:window.sent-window.written, creditBytes:window.credit,
    bufferedBytes:Math.max(0,Number(token.channel?.bufferedAmount)||0),
    sourceReadBytes:stream.sourceReadBytes, maxReadBytes:stream.maxReadBytes,
    capacityWaits:stream.capacityWaits, lastWaitKind:stream.lastWaitKind,
    maxCapacityWaitMs:Math.max(stream.maxCapacityWaitMs,
      stream.waitStartedAt === null ? 0 : Math.max(0,Math.round(performance.now()-stream.waitStartedAt))),
    failureCode:stream.failureCode,
  };
}
function rememberClosedTransfer(peer, cause) {
  const events = peer.transferEvents || {};
  const streamSend = streamSendSnapshot(peer);
  if (!streamSend && !Object.keys(events).some(key => ['stream-request:sent','stream-request:received','request-file:sent','request-file:received',
    'file-start:sent','file-start:received','file-end:sent','end-verified',
    'sender-failed','route-check-retried','route-check-failed','binary-ignored'].includes(key))) return;
  closedTransferHistory.push({
    cause, attempt: peer.attempt,
    requestsSent: events['request-file:sent'] || 0,
    requestsReceived: events['request-file:received'] || 0,
    endsSent: events['file-end:sent'] || 0,
    endsVerified: events['end-verified'] || 0,
    errorsSent: events['file-error:sent'] || 0,
    errorsReceived: events['file-error:received'] || 0,
    pathRechecksRetried: events['route-check-retried'] || 0,
    pathRecheckScheduledMs: peer.routeRecheckScheduledMs || 0,
    pathRechecksRecovered: events['route-check-recovered'] || 0,
    pathRechecksFailed: events['route-check-failed'] || 0,
    lastFailedPath: peer.lastFailedPath || null,
    binaryIgnored: events['binary-ignored'] || 0,
    ...(streamSend ? {streamSend} : {}),
    ...(events['stream-stall-reconnect'] ? {streamStallReconnects:events['stream-stall-reconnect']} : {}),
    ...(events['drain-reconnect'] ? {
      drainReconnects: events['drain-reconnect'],
      drainRequestsSent: events['file-drain-request:sent'] || 0,
    } : {}),
    ...(events['file-drain-ack:received'] ? {
      drainAcksReceived: events['file-drain-ack:received'],
      drainAckDisposition: drainAckDispositionSnapshot(peer),
    } : {}),
  });
  if (closedTransferHistory.length > 6) closedTransferHistory.shift();
}
function noteSignalTransition(event, value) {
  const entering = event === 'entry';
  const allowed = entering ? ['created', 'resumed', 'joined']
    : ['socket-close', 'keepalive-timeout', 'keepalive-send-failed'];
  const safeValue = allowed.includes(value) ? value : 'other';
  const last = signalHistory[signalHistory.length - 1];
  // While offline, repeated failed WebSockets can otherwise evict the
  // useful created/resumed events from this short redacted history.
  if (!entering && last?.event === 'disconnect' && last.value === safeValue) {
    last.count = (last.count || 1) + 1;
    return;
  }
  signalHistory.push({
    event: entering ? 'entry' : 'disconnect',
    value: safeValue,
  });
  if (signalHistory.length > 12) signalHistory.shift();
}
const TRANSFER_IDLE_MS = 30000;
const FULL_DEBUG = /(?:^|[?&])debug=1(?:&|$)/.test(location.search || '');
const QA_MODE = /(?:^|[?&])qa=1(?:&|$)/.test(location.search || '');
const QA_START_DELAY_MS = 6000;
let qaArmed = null;
let qaTimer = null;
let qaTriggerAt = null;
let qaLastOutcome = '未开始';
let qaStatusMessage = '请选择文件，准备同步接收';
const debugStartedAt = Date.now();
const debugEvents = [];
const $ = id => document.getElementById(id);
let homeEnglish = false;
let peerListChoice = null, fileTab = 'share';
let lastFeedbackText = '', lastToastText = '';
// Presentation only. Keep protocol values and receive-job statuses canonical
// so language changes never change retry, recovery or mirror behavior.
const englishMessages = {
  "配对码必须是 4–16 位字母或数字": "Enter a 4–16 character alphanumeric pairing code.",
  "配对码需要 4–16 位字母或数字": "Enter a 4–16 character alphanumeric pairing code.",
  "配对设备已达到上限": "The device limit has been reached.",
  "配对操作过于频繁": "Too many pairing attempts. Try again later.",
  "原配对已结束": "The previous connection has ended.",
  "请先断开当前配对": "Disconnect before pairing again.",
  "尚未完成配对": "Pairing is not complete.",
  "设备名称需要为 1–40 个字符": "Device names must contain 1–40 characters.",
  "设备名称长度应为 1–40 字符": "Device names must contain 1–40 characters.",
  "设备名称无效": "Invalid device name.",
  "正在配对…": "Pairing…",
  "已断开配对，请重新连接": "Disconnected. Please pair again.",
  "未知错误": "An unknown error occurred.",
  "无法连接房间，请重试": "Could not connect. Please try again.",
  "会话无法恢复": "The session could not be restored.",
  "请求过于频繁，请稍后重试": "Too many requests. Try again later.",
  "连接请求过于频繁，请稍后重试": "Too many connection requests. Try again later.",
  "四位随机码已用完": "All four-digit codes are in use.",
  "连接正在恢复，请稍后重试": "Reconnecting. Please try again shortly.",
  "配对信息已同步": "Pairing information synchronized.",
  "已断开配对": "Disconnected",
  "自动恢复失败，请重新配对": "Could not reconnect. Please pair again.",
  "正在恢复连接…": "Reconnecting…",
  "当前浏览器不支持配对页面同步，请使用另一标签页": "This browser cannot synchronize pairing across tabs. Use another tab.",
  "暂时无法同步，请重新配对": "Could not synchronize. Please pair again.",
  "正在同步配对信息…": "Synchronizing pairing information…",
  "未连接": "Disconnected",
  "配对同步中断": "Pairing synchronization interrupted",
  "正在恢复连接": "Reconnecting",
  "已配对": "Paired",
  "等待其他设备": "Waiting for devices",
  "文件直连就绪": "Direct transfer ready",
  "部分设备可直传": "Some devices ready",
  "直连未就绪": "Direct connection not ready",
  "配对同步中断，暂时无法修改设备名称": "Cannot rename while pairing synchronization is interrupted.",
  "设备名称已修改": "Device name updated",
  "协调服务暂不可用，正在等待恢复…": "Pairing service temporarily unavailable. Reconnecting…",
  "无法连接协调服务，请检查地址与网络": "Could not reach the pairing service. Check the address and network.",
  "原配对已结束，已使用原配对码建立新连接，正在重新建立 P2P 直连": "Previous connection ended. Establishing a new connection with the same pairing code…",
  "连接已恢复，正在重建 P2P 直连": "Connection restored. Re-establishing direct connections…",
  "已配对，等待设备 P2P 直连": "Paired. Waiting for direct connections.",
  "目标设备连接已失效，已清理旧会话": "The device disconnected. Its previous session has been cleared.",
  "重新协商失败": "Could not reconnect to the device.",
  "反向协商失败": "Could not reconnect to the device.",
  "可直传": "Ready",
  "直连检查未通过": "Direct connection check failed",
  "直连暂不可用": "Direct connection unavailable",
  "正在恢复直连": "Reconnecting",
  "等待直连": "Waiting for direct connection",
  "正在建立直连": "Connecting",
  "在线状态待确认": "Online status unconfirmed",
  "暂无已连接设备": "No connected devices",
  "请在其他设备输入相同配对码": "Enter the same pairing code on another device.",
  "已分享": "Shared",
  "等待配对连接": "Waiting for pairing",
  "等待设备直连": "Waiting for direct connections",
  "移除": "Remove",
  "撤回": "Withdraw",
  "可保存": "Ready to save",
  "请选择文件，准备同步接收": "Choose a file to prepare synchronized receiving.",
  "当前没有可准备的文件或设备直连未就绪": "No file available, or the device is not ready.",
  "本机已准备接收。请继续准备另外两台设备，最后只在 A 点击“同步开始”。": "This device is ready. Prepare the other two, then start only on A.",
  "已取消准备，不会自动接收文件": "Preparation cancelled. No automatic receive will start.",
  "目标文件或安全连接已改变，没有自动开始传输": "The file or verified connection changed. Transfer was not started.",
  "已同时发起接收；进度在下方共享文件列表，结束后复制普通诊断。": "Receive started together. Check progress below and copy standard diagnostics when complete.",
  "已收到同步开始通知，6 秒后自动发起接收。请保持页面前台。": "Start notice received. Receiving begins in 6 seconds. Keep this page in the foreground.",
  "需要三台设备均完成配对且直连就绪": "All three devices must be paired and ready for direct transfer.",
  "部分同步通知未发出，本轮结果无效；请检查三台设备连接": "Some start notices failed. This run is invalid; check all three connections.",
  "接收": "Receive",
  "保存": "Save",
  "清理缓存": "Clear cache",
  "取消": "Cancel",
  "重试": "Retry",
  "已保存": "Saved",
  "已加入队列": "Queued",
  "已接收": "Received",
  "接收失败": "Receive failed",
  "暂无文件": "No files yet",
  "已离线设备": "Offline device",
  "已撤回或离线的文件": "Withdrawn or offline files",
  "检测流式支持": "Check streaming support",
  "接收并保存（测试）": "Receive and save (test)",
  "重新选择保存位置": "Choose another save location",
  "排队中": "Queued",
  "等待发送端": "Waiting for sender",
  "发送端已响应，等待文件启动": "Sender responded. Waiting for transfer.",
  "传输中": "Receiving",
  "校验中": "Verifying",
  "校验通过，点击保存": "Verified. Ready to save.",
  "校验通过，已保存到设备": "Verified and saved",
  "正在取消": "Cancelling",
  "已取消": "Cancelled",
  "已撤回": "Withdrawn",
  "发送设备已离线": "Sender is offline",
  "等待连接恢复后重新接收": "Waiting to reconnect and receive again",
  "等待连接恢复后继续接收": "Waiting to reconnect and resume",
  "正在验证已接收的数据": "Verifying received data",
  "正在从断点继续接收": "Resuming from the last received byte",
  "对端不支持断点续传，正在从头接收": "Peer does not support resume; receiving from the beginning.",
  "失败：已接收数据与原文件不一致，请手动重试": "Failed: received data does not match the source. Retry manually.",
  "失败：续传确认无效，请重新配对": "Failed: invalid resume confirmation. Pair again.",
  "失败：连接恢复超时，请手动重试": "Failed: recovery timed out. Retry manually.",
  "失败：连接多次中断，请手动重试": "Failed: repeated interruptions. Retry manually.",
  "失败：旧传输未确认结束，请重新配对": "Failed: previous transfer not confirmed stopped. Pair again.",
  "正在提交文件": "Saving file",
  "正在终止流式接收": "Stopping streaming receive",
  "文件提交或清理结果尚未确认": "File save or cleanup not confirmed",
  "原配对已结束，请重新选择接收": "Previous connection ended. Select Receive again.",
  "流式接收中断，请检查目标文件并重新选择保存位置": "Streaming receive interrupted. Check the destination and choose a save location again.",
  "原下载数据不可用": "Previous download data unavailable",
  "文件通道已断开": "File channel disconnected",
  "文件通道错误": "File channel error",
  "设备连接中断": "Device disconnected",
  "文件校验初始化失败": "Could not initialize file verification",
  "传输停滞超时": "Transfer timed out",
  "文件大小不匹配": "File size mismatch",
  "发送端缺少有效校验值，请双方刷新后重试": "Sender lacks a valid checksum. Refresh both devices and retry.",
  "文件校验超时": "Verification timed out",
  "文件 SHA-256 校验失败，已丢弃数据": "SHA-256 verification failed. Data discarded.",
  "文件校验失败": "File verification failed",
  "无法缓存文件，已停止接收": "Could not buffer the file. Receiving stopped.",
  "发送方读取失败": "Sender could not read the file",
  "数据块超过允许大小": "Invalid data chunk size",
  "设备直连状态已改变，已停止发送": "Direct connection changed. Transfer stopped.",
  "设备连接断开": "Device disconnected",
  "连接断开": "Connection lost",
  "原文件已不可用，请重新选择发送": "Original file unavailable. Share it again.",
  "上一笔传输尚未结束，请稍后重试": "Previous transfer still in progress. Try again shortly.",
  "等待发送端超时": "Sender response timed out",
  "发送端已响应，但未开始发送": "Sender responded but did not start transfer",
  "文件请求发送失败": "Could not send file request",
  "设备暂不可用": "Device temporarily unavailable",
  "连接或文件来源已变化，请手动重试": "Connection or source changed. Retry manually.",
  "连接已中断": "Connection interrupted",
  "未确认写入清理，请检查目标文件": "Cleanup not confirmed. Check the destination file.",
  "文件 SHA-256 或大小校验失败": "Checksum or file size verification failed",
  "流式写入失败": "Streaming write failed",
  "目标存储空间或配额不足，请释放空间后重试": "Not enough storage space or quota. Free space and retry.",
  "存储空间或浏览器配额不足，请检查可用空间或更换保存位置。": "Not enough storage space or browser quota. Check available space or choose another save location.",
  "无法写入所选文件，请检查保存位置或重新选择。": "Couldn’t write to the selected file. Check the destination or choose another location.",
  "无法确认未完成的数据已清除，请先检查目标文件。": "Couldn’t confirm incomplete data was cleared. Check the destination file first.",
  "目标文件写入权限不足，请重新选择保存位置": "Destination write permission denied. Choose another location.",
  "目标文件已不可用，请重新选择保存位置": "Destination unavailable. Choose another location.",
  "目标文件不可修改或被占用，请重新选择保存位置": "Destination may be read-only or locked. Choose another location.",
  "目标文件写入被浏览器中止，请重新选择保存位置": "The browser aborted the destination write. Choose another location.",
  "文件提交失败，请检查目标文件后重试": "File commit failed. Check the destination before retrying.",
  "无法打开流式保存文件，请检查保存位置后重试": "Could not open the destination file. Check the location and retry.",
  "流式传输超时，请重新连接设备": "Streaming timed out. Reconnect the device.",
  "流式写入超时": "Streaming write timed out",
  "连接中断，请重新选择保存位置": "Connection interrupted. Choose a save location again.",
  "已释放下载缓存": "Download cache cleared",
  "已清除接收记录": "Receive record cleared",
  "请重新选择流式保存位置": "Choose a save location again.",
  "该文件已被撤回，无法重试": "This file was withdrawn and cannot be retried.",
  "请先完成配对": "Pair your devices first.",
  "一次请选择 1–20 个文件": "Choose 1–20 files at a time.",
  "文件大小无效": "Invalid file size.",
  "大文件已加入共享列表；传输可能因浏览器内存不足而失败": "Large files shared. Transfer may fail if browser memory is insufficient.",
  "文件已加入共享列表": "Files added to shared list.",
  "正在检查重复文件…": "Checking for duplicate files…",
  "文件已分享，无需重复添加": "These files are already shared.",
  "无法分享文件，请重试": "Could not share files. Try again.",
  "文件已分享，等待设备直连": "Files shared. Waiting for direct connections.",
  "邀请链接已复制": "Invite link copied",
  "无法生成邀请链接": "Could not create an invite link.",
  "暂时无法获取新配对码": "Could not generate a new pairing code.",
  "复制完整诊断": "Copy full diagnostics",
  "复制诊断": "Copy diagnostics",
  "标签页同步中断，连接状态待确认": "Tab synchronization interrupted. Connection unconfirmed.",
  "设备在线状态待确认": "Device online status unconfirmed",
  "如遇连接或接收问题，可复制脱敏诊断。": "If pairing or receiving fails, copy the privacy-filtered diagnostics.",
  "完整调试报告含配对凭据、网络地址及文件名，请勿公开分享。": "Full debug reports include pairing credentials, network addresses and file names. Do not share publicly.",
  "诊断已复制": "Diagnostics copied",
  "复制受限，已尝试下载完整诊断 JSON": "Clipboard unavailable. Attempted to download full diagnostics JSON.",
  "复制受限，已尝试下载脱敏诊断 JSON": "Clipboard unavailable. Attempted to download privacy-filtered diagnostics JSON.",
  "无法复制或下载，请截图诊断区域": "Could not copy or download. Take a screenshot of the diagnostics.",
  "暂时无进度": "No recent progress",
  "等待进度同步": "Waiting for progress synchronization",
  "正在估算速度…": "Estimating speed…",
  "空文件（0 B）可能无法在部分设备保存；校验通过不代表已保存到本地": "Empty files (0 B) may not save on some devices. Verification does not mean the file is saved locally.",
  "当前有文件正在传输，退出将中断此任务。确定退出？": "A file is being transferred. Exiting will interrupt it. Exit anyway?",
  "完整调试报告含配对凭据、网络地址及文件名。请勿公开分享。确定复制或下载？": "The full debug report includes pairing credentials, network addresses and file names. Do not share publicly. Copy or download it?",
  "已发送流式能力检测，请确认发送端也开启验收模式": "Streaming support check sent. Enable QA mode on the sender as well.",
  "流式能力检测失败": "Streaming support check failed.",
  "无法打开流式保存文件，请检查权限或选择普通接收": "Could not open the destination file. Check permissions or use ordinary Receive.",
  "改用普通接收": "Use ordinary Receive instead",
  "将从头接收，可能占用更多内存。": "Starts from the beginning and may use more memory.",
  "无法确认写入清理，请检查目标文件": "Cleanup could not be confirmed. Check the destination file.",
  "文件来源或接收队列已改变，请重新选择": "The source or receive queue changed. Select the file again.",
  "已发送保存请求，请查看接收状态": "Save request sent. Check receive status.",
  "无法传递或打开保存授权，请重新选择保存位置": "Could not transfer or open save permission. Choose a save location again.",
  "保存请求已失效，请重新选择保存位置": "Save request expired. Choose a save location again.",
  "当前浏览器未授予跨标签写入权限，请重新选择或在传输标签页接收": "Cross-tab write access denied. Choose again or receive in the transfer tab.",
  "无法验证跨标签写入权限，请重新选择保存位置": "Could not verify cross-tab write access. Choose a save location again.",
  "操作失败，请重试": "Something went wrong. Try again.",
  "无法完成配对，请检查网络后重试": "Could not pair. Check your network and try again.",
  "配对请求无效，请刷新后重试": "Invalid pairing request. Refresh and try again.",
  "连接处理失败，请检查网络后重试": "Connection failed. Check your network and try again.",
  "对端支持流式接收，可选择接收并保存": "The other device supports streaming. Choose Receive and save.",
  "无法自动复制，请手动复制邀请链接": "Could not copy automatically. Copy the invite link manually.",
  "无效的网站地址": "Invalid website address.",
  "流式请求发送失败": "Could not send streaming request",
  "流式文件启动信息不匹配": "Streaming file start information did not match",
  "发送端流式传输失败": "Sender streaming transfer failed",
  "流式数据块或写入额度无效": "Invalid streaming data or write allowance",
  "写入确认发送失败": "Could not acknowledge written data",
  "标签页关闭，请检查目标文件": "Tab closed. Check the destination file.",
  "等待接收端写入额度超时": "Receiver write allowance timed out",
  "文件数据块大小不匹配": "File chunk size mismatch",
  "传输未完成，请重试": "Transfer could not complete. Try again.",
  "文件已移除": "File removed",
  "无法连接，请重试": "Could not connect. Please try again."
};
const tr = (zh, en) => homeEnglish ? en : zh;
// Keep messages language-neutral in snapshots; normalize known translated
// text from earlier tabs as well. File and device names are not translated.
const chineseMessages = Object.fromEntries(Object.entries(englishMessages).reverse().map(([zh,en]) => [en,zh]));
function canonicalUiText(text) {
  const value = String(text ?? '');
  if (Object.hasOwn(chineseMessages, value)) return chineseMessages[value];
  if (value.startsWith('Invite link: ')) return '邀请链接：' + value.slice('Invite link: '.length);
  if (value.startsWith('Failed: ')) return '失败：' + canonicalUiText(value.slice('Failed: '.length));
  return value;
}
function uiText(text) {
  const value = canonicalUiText(text);
  if (value.startsWith('失败：')) {
    const reason = canonicalUiText(value.slice(3));
    const known = Object.hasOwn(englishMessages, reason) ? reason
      : reason.startsWith('文件校验失败：') ? '文件校验失败'
      : reason.includes('路径检查失败') ? '直连检查未通过'
      : '传输未完成，请重试';
    return tr('失败：' + known, 'Failed: ' + englishMessages[known]);
  }
  if (!homeEnglish) return value;
  if (Object.hasOwn(englishMessages, value)) return englishMessages[value];
  let match;
  if ((match = /^已添加 (\d+) 个文件(?:，跳过 (\d+) 个重复文件)?(；部分文件无法确认是否重复，已保留)?(；大文件传输可能因浏览器内存不足而失败)?$/.exec(value))) {
    const added = Number(match[1]), skipped = Number(match[2] || 0);
    return 'Added ' + added + ' file' + (added === 1 ? '' : 's') +
      (skipped ? ', skipped ' + skipped + ' duplicate' + (skipped === 1 ? '' : 's') : '') + '.' +
      (match[3] ? ' Some duplicates could not be verified; files were kept.' : '') +
      (match[4] ? ' Large transfers may exceed browser memory.' : '');
  }
  if ((match = /^连接中断，将在 (\d+) 秒后自动恢复…$/.exec(value))) return `Connection interrupted. Reconnecting in ${match[1]} s…`;
  if ((match = /^连接已恢复，正在重新接收 (\d+) 个未完成文件$/.exec(value))) return `Connection restored. Receiving ${match[1]} unfinished files again.`;
  if ((match = /^(.*) 分享了 (\d+) 个文件$/.exec(value))) return `${match[1]} shared ${match[2]} file(s).`;
  if ((match = /^邀请链接：(.*)$/.exec(value))) return `Invite link: ${match[1]}`;
  if ((match = /^恢复传输受阻，(\d+) 秒后自动重试（(\d+\/\d+)）$/.exec(value))) return `Receive interrupted. Retrying in ${match[1]} s (${match[2]})`;
  if (value.startsWith('连接处理失败：')) return 'Connection failed. Check the network and try again.';
  return value;
}
const fileCountText = n => tr(`${n} 个文件`, `${n} file${n === 1 ? '' : 's'}`);

// Debug is deliberately explicit: logs contain room codes, credentials,
// unredacted SDP/ICE candidates, browser-visible IPs and file names.
// Data stays in this browser's DevTools; never relay logs to the server.
function trace(event, data = {}) {
  if (!FULL_DEBUG) return;
  const elapsedMs = Date.now() - debugStartedAt;
  debugEvents.push({ elapsedMs, event, data });
  if (debugEvents.length > 300) debugEvents.shift();
  console.log(`[Samewave debug +${elapsedMs}ms] ${event}`, data);
}
function debugSend(ws, message) {
  trace('websocket.send', message);
  ws.send(JSON.stringify(message));
}
function tracePeer(peer, event, detail = {}) {
  if (!FULL_DEBUG) return;
  trace(event, {
    peerId: peer.id, deviceName: peer.name, generation: peer.generation,
    initiator: peer.initiator, attempt: peer.attempt, stage: peer.stage,
    connectionState: peer.pc.connectionState,
    iceConnectionState: peer.pc.iceConnectionState,
    signalingState: peer.pc.signalingState,
    iceGatheringState: peer.pc.iceGatheringState,
    channelState: peer.channel?.readyState ?? 'none', ...detail,
  });
}
async function traceStats(peer, event) {
  if (!FULL_DEBUG) return;
  try {
    const stats = await peer.pc.getStats();
    // Include all browser-exposed ICE candidate addresses and pair fields.
    tracePeer(peer, event, { stats: Array.from(stats.values(), item => ({ ...item })) });
  } catch (error) {
    tracePeer(peer, `${event}.error`, { error: String(error) });
  }
}
if (FULL_DEBUG) {
  trace('enabled', {
    url: location.href, userAgent: navigator.userAgent,
    note: 'Contains credentials, file names, full SDP/ICE and browser-visible IPs; do not publish raw logs.',
  });
}
const state = {
  ws: null, code: '', id: '', token: '', generation: '', leaving: false, peers: new Map(),
  outbound: new Map(), ownOffers: [], offers: new Map(), jobs: [], queue: [], active: null,
  signalErrors: 0, lastSignalError: '', lastRoomEntry: null,
};

// Serialize file selections at the transport owner, including mirrored tabs.
// Hashes are local File-object cache entries, never part of a file catalog.
let shareQueue = Promise.resolve();
let shareEpoch = 0;
const shareDigests = new WeakMap();
function invalidatePendingShares() {
  shareEpoch += 1;
  shareQueue = Promise.resolve();
}
let currentDeviceName;
const localRoomTabId = crypto.randomUUID();
// A room belongs to one active tab per browser profile/origin. Hold the lock
// across WebSocket reconnects; never use a display name or IP as identity.
let roomTabLease = null;
let currentRoomExitRevision = null;
// A deliberate Leave ends every tab of this room in the current browser
// profile; closing a tab never changes this revision.
function roomExitKey(code) { return `lan-room-group-exit:${code}`; }
function readRoomExitRevision(code) {
  try { return window.localStorage.getItem(roomExitKey(code)) || ''; }
  catch { return ''; }
}
function acquireRoomTab(code) {
  if (roomTabLease?.code === code || !navigator.locks?.request) return Promise.resolve(true);
  return new Promise(resolve => {
    navigator.locks.request(`lan-room:${code}`, { ifAvailable: true }, lock => {
      if (!lock) { resolve(false); return; }
      return new Promise(release => {
        roomTabLease = { code, release };
        resolve(true);
      });
    }).catch(error => {
      trace('room.tab.lock.failed', { error: String(error) });
      resolve(false);
    });
  });
}
function releaseRoomTab(notifyChanging = true) {
  invalidatePendingShares();
  closeOwnerRoomChannel(notifyChanging);
  const lease = roomTabLease;
  roomTabLease = null;
  lease?.release();
}

// Browser-profile tabs share ONE WebSocket/P2P controller for each room.
// Followers receive only room UI metadata over BroadcastChannel (never
// credentials, SDP/ICE or cloud file bytes) and forward explicit UI actions.
let ownerRoomChannel = null;
let mirroredRoom = null;
let roomMirrorUpdateTimer = null;
function roomChannelName(code) { return `lan-room-view:${code}`; }
function streamSaveChannelName(code, tabId) { return `lan-room-save:${code}:${tabId}`; }

function closeOwnerRoomChannel(notifyChanging = true) {
  if (!ownerRoomChannel) return;
  const owner = ownerRoomChannel;
  ownerRoomChannel = null;
  clearInterval(owner.heartbeat);
  if (roomMirrorUpdateTimer !== null) clearTimeout(roomMirrorUpdateTimer);
  roomMirrorUpdateTimer = null;
  // The current transport tab is leaving. Another live tab will acquire its
  // Web Lock; this is NOT an instruction for the other tabs to leave.
  if (notifyChanging) owner.channel.postMessage({ type: 'owner-changing', code: owner.code });
  owner.channel.close();
  owner.saveChannel?.close();
}
function roomViewSnapshot() {
  return {
    code: state.code, name: deviceName(), transportTabId: localRoomTabId,
    connected: state.ws?.readyState === WebSocket.OPEN && Boolean(state.generation),
    roomEntry: state.lastRoomEntry,
    ...(QA_MODE && ownerRoomChannel?.saveChannel ? {
      streamDelegation:true, streamPickerRevision,
      streamPickerBusy:streamPickerPending || Boolean(streamWriterSession)
    } : {}),
    peers: [...state.peers.values()].map(peer => ({
      id: peer.id, name: peer.name, ready: peer.ready, reason: peer.reason,
      receiveRetryGate: ownerReceiveRetryGate(peer),
      ...(QA_MODE && ownerRoomChannel?.saveChannel && peer.ready && peer.verified && !peer.receiveDrain &&
          peer.channel?.ordered === true && peer.channel.readyState === 'open' && peer.streamChannelId ?
        {streamChannelId:peer.streamChannelId, streamReceiveVersion:peer.streamReceiveVersion || 0,
          streamProbePhase:peer.streamProbe?.phase || null} : {}),
    })),
    ownOffers: state.ownOffers.map(offer => ({
      offerId: offer.offerId, ownerTabId: offer.ownerTabId,
      files: offer.files.map(file => ({ ...file })),
    })),
    offers: [...state.offers.values()].map(offer => ({
      peerId: offer.peerId, offerId: offer.offerId,
      files: offer.files.map(file => ({ ...file })),
    })),
    jobs: state.jobs.map(job => ({
      peerId: job.peerId, offerId: job.offerId, fileId: job.fileId,
      name: job.name, size: job.size, received: job.received,
      status: job.status, url: job.url || null, cancelled: job.cancelled,
      active: state.active === job, queued: state.queue.includes(job),
      recovering: job.recovering === true,
      peerRecoveryCount: job.peerRecoveryCount || 0,
      ...(showsReceiveRate(job) ? {transferRate:receiveRateSnapshot(job)} : {}),
      ...(job.streamMode ? {streamMode:true, streamSaved:job.streamSaved === true,
        streamCleanupUncertain:streamCleanupNeedsCheck(job)} : {}),
    })),
    diagnostics: diagnosticsSnapshot(),
    feedback: lastFeedbackText,
    feedbackError: $('feedback').classList.contains('error'),
  };
}
function roomJobKey(job) {
  return `${job.peerId}:${job.offerId}:${job.fileId}`;
}
// Share browser-local File/Blob handles separately from frequent status
// snapshots. No bytes or credentials go to the signalling server.
function broadcastRoomHandoff(releasedJobKey = null) {
  if (!ownerRoomChannel || mirroredRoom || state.code !== ownerRoomChannel.code) return;
  ownerRoomChannel.channel.postMessage({
    type: 'handoff',
    code: state.code,
    session: state.id && state.token ? { id: state.id, token: state.token } : null,
    transportTabId: localRoomTabId,
    sources: [...state.outbound].map(([offerId, files]) => ({
      offerId, files: [...files].map(([fileId, file]) => ({ fileId, file })),
    })),
    // Keep the source handles and their visible file metadata together.
    // The regular UI snapshot is coalesced, so an owner leaving immediately
    // after Share must not leave a follower with files but no file-list entry.
    ownOffers: state.ownOffers.map(offer => ({
      offerId: offer.offerId, ownerTabId: offer.ownerTabId,
      files: offer.files.map(file => ({ ...file })),
    })),
    releasedJobKey,
    saved: state.jobs.filter(job => job.blob && job.url).map(job => ({
      key: roomJobKey(job), blob: job.blob,
    })),
  });
}
function broadcastRoomView() {
  if (!ownerRoomChannel || mirroredRoom || state.code !== ownerRoomChannel.code) return;
  ownerRoomChannel.channel.postMessage({ type: 'snapshot', view: roomViewSnapshot() });
}
function scheduleRoomView() {
  if (!ownerRoomChannel || mirroredRoom || roomMirrorUpdateTimer !== null) return;
  roomMirrorUpdateTimer = setTimeout(() => {
    roomMirrorUpdateTimer = null;
    broadcastRoomView();
  }, 120);
}
function mirrorActionsUnavailable() {
  return Boolean(mirroredRoom?.stale);
}
function updateMirrorControls() {
  const unavailable = mirrorActionsUnavailable();
  $('drop-zone').disabled = unavailable;
  $('send-files').disabled = unavailable;
  $('edit-device-name').disabled = unavailable;
}
function sendMirrorAction(action) {
  if (!mirroredRoom) return;
  if (mirrorActionsUnavailable()) {
    notify('连接正在恢复，请稍后重试', 'error');
    return;
  }
  mirroredRoom.channel.postMessage({ type: 'action', tabId: localRoomTabId, action });
}
function updateMirrorResources(mirror, message) {
  mirror.session = message.session || null;
  mirror.transportTabId = message.transportTabId || mirror.transportTabId;
  mirror.sources = new Map((message.sources || []).map(offer => [
    offer.offerId, new Map(offer.files.map(item => [item.fileId, item.file])),
  ]));
  if (Array.isArray(message.ownOffers)) {
    mirror.sharedOffers = message.ownOffers.map(offer => ({
      offerId: offer.offerId, ownerTabId: offer.ownerTabId,
      files: offer.files.map(file => ({ ...file })),
    }));
  }
  // The saved list is a complete inventory, not an append-only stream.
  // Revoke local object URLs for downloads the owning tab has released.
  if (Array.isArray(message.saved)) {
    const retained = new Set(message.saved.map(item => item.key));
    for (const [key, url] of mirror.savedUrls) {
      if (!retained.has(key)) {
        URL.revokeObjectURL(url);
        mirror.savedUrls.delete(key);
        mirror.savedBlobs.delete(key);
      }
    }
  }
  if (typeof message.releasedJobKey === 'string') {
    const key = message.releasedJobKey;
    const url = mirror.savedUrls.get(key);
    if (url) URL.revokeObjectURL(url);
    mirror.savedUrls.delete(key);
    mirror.savedBlobs.delete(key);
    // Apply the release before the next coalesced UI snapshot. In particular,
    // taking over immediately must not restore the cleared receive record.
    const releaseFrom = (jobs, offers) => {
      const released = jobs.find(job => roomJobKey(job) === key);
      if (!released) return jobs;
      const offer = offers.find(item => item.peerId === released.peerId &&
        item.offerId === released.offerId);
      const file = offer?.files.find(item => item.id === released.fileId &&
        item.name === released.name && item.size === released.size);
      if (file) file.status = 'pending';
      return jobs.filter(job => job !== released);
    };
    if (mirror.view) mirror.view.jobs = releaseFrom(mirror.view.jobs, mirror.view.offers || []);
    state.jobs = releaseFrom(state.jobs, [...state.offers.values()]);
    if (state.active && !state.jobs.includes(state.active)) state.active = null;
    state.queue = state.queue.filter(job => state.jobs.includes(job));
  }
  for (const item of message.saved || []) {
    if (!(item.blob instanceof Blob)) continue;
    mirror.savedBlobs.set(item.key, item.blob);
    if (!mirror.savedUrls.has(item.key)) {
      mirror.savedUrls.set(item.key, URL.createObjectURL(item.blob));
    }
  }
  if (mirror.view) {
    if (mirror.sharedOffers) {
      mirror.view.ownOffers = mirror.sharedOffers;
      state.ownOffers = mirror.sharedOffers;
      renderSentFiles();
    }
    for (const job of state.jobs) {
      const url = mirror.savedUrls.get(roomJobKey(job));
      if (url) job.url = url;
    }
    renderRoomFiles();
  }
}
function applyMirroredView(view) {
  if (!mirroredRoom || view.code !== mirroredRoom.code) return;
  const mirror = mirroredRoom;
  mirror.view = view;
  if (view.transportTabId && view.transportTabId !== mirror.transportTabId) mirror.streamOwnerChanging = false;
  mirror.transportTabId = view.transportTabId || mirror.transportTabId;
  mirror.lastUpdate = Date.now();
  mirror.stale = false;
  state.code = view.code;
  state.lastRoomEntry = view.roomEntry;
  state.generation = view.connected ? 'mirrored' : '';
  state.peers = new Map(view.peers.map(peer => [peer.id, peer]));
  state.ownOffers = mirror.sharedOffers || view.ownOffers;
  state.offers = new Map(view.offers.map(offer => [`${offer.peerId}:${offer.offerId}`, offer]));
  state.jobs = view.jobs.map(job => ({ ...job, chunks: [],
    url: mirror.savedUrls.get(roomJobKey(job)) || job.url }));
  state.active = state.jobs.find(job => job.active) || null;
  state.queue = state.jobs.filter(job => job.queued);
  currentDeviceName = view.name;
  if ($('my-device-label').contentEditable !== 'plaintext-only') updateDeviceAvatar();
  setRoomCodeDisplay(view.code);
  $('room-code-input').value = view.code;
  showRoom(true);
  renderPeers();
  renderSentFiles();
  renderRoomFiles();
  renderDiagnostics();
  updateMirrorControls();
  $('qa-panel').hidden = true;
  feedback(view.feedback || '', view.feedbackError);
}
function closeMirroredRoom() {
  if (!mirroredRoom) return;
  const mirror = mirroredRoom;
  mirror.takeoverAbort?.abort();
  if (mirror.entryTimeout) clearTimeout(mirror.entryTimeout);
  mirror.entryResolve?.();
  clearInterval(mirror.watchdog);
  mirror.channel.close();
  for (const url of mirror.savedUrls?.values() || []) URL.revokeObjectURL(url);
  try { sessionStorage.removeItem('lan-room-mirror-code'); }
  catch { /* Storage may be blocked. */ }
  $('qa-panel').hidden = !QA_MODE;
  mirroredRoom = null;
  state.code = ''; state.generation = ''; state.lastRoomEntry = null;
  state.id = ''; state.token = '';
  state.peers.clear(); state.ownOffers = []; state.offers.clear();
  state.jobs = []; state.queue = []; state.active = null;
  showRoom(false);
  renderPeers(); renderSentFiles(); renderRoomFiles();
  updateMirrorControls();
}
// Every follower queues for the room-specific Web Lock. The browser grants it
// to exactly one surviving tab when the old controller leaves/closes.
function awaitRoomTakeover(mirror) {
  if (!navigator.locks?.request || !window.BroadcastChannel) return;
  const abort = new AbortController();
  mirror.takeoverAbort = abort;
  navigator.locks.request(`lan-room:${mirror.code}`, { signal: abort.signal }, lock => {
    if (!lock || mirroredRoom !== mirror) return;
    // An explicit group exit may have happened before this lock callback.
    // Prevent the waiting tab from resurrecting that exited room.
    if (readRoomExitRevision(mirror.code) !== mirror.exitRevision) {
      closeMirroredRoom();
      currentRoomExitRevision = null;
      feedback(''); notify('已断开配对');
      return;
    }
    return new Promise(release => {
      roomTabLease = { code: mirror.code, release };
      promoteMirroredRoom(mirror);
    });
  }).catch(error => {
    if (error?.name !== 'AbortError') {
      trace('room.tab.takeover.failed', { error: String(error) });
      if (mirroredRoom === mirror) notify('自动恢复失败，请重新配对', 'error');
    }
  });
}
function promoteMirroredRoom(mirror) {
  if (mirroredRoom !== mirror || !mirror.view) {
    // Without a previously received room snapshot, keep the known code and
    // enter afresh instead of claiming stale file/session state.
    mirror.view ??= { code: mirror.code, name: deviceName(),
      roomEntry: null, ownOffers: [], offers: [], jobs: [] };
  }
  clearInterval(mirror.watchdog);
  if (mirror.entryTimeout) clearTimeout(mirror.entryTimeout);
  mirror.entryResolve?.();
  mirror.channel.close();
  mirroredRoom = null;
  const view = mirror.view;
  state.code = mirror.code;
  state.id = mirror.session?.id || '';
  state.token = mirror.session?.token || '';
  state.generation = '';
  state.lastRoomEntry = view.roomEntry;
  state.peers = new Map();
  state.offers = new Map();
  // All tabs represent one logical device. File/Blob handles already cloned
  // to this surviving tab remain device-owned regardless of which tab picked
  // the file, even when that original selecting tab closed.
  state.ownOffers = (mirror.sharedOffers || view.ownOffers).filter(offer => {
    const files = mirror.sources.get(offer.offerId);
    offer.files = offer.files.filter(file => files?.has(file.id));
    return offer.files.length;
  });
  state.outbound = new Map([...mirror.sources].filter(([offerId]) =>
    state.ownOffers.some(offer => offer.offerId === offerId)));
  state.jobs = view.jobs.map(job => {
    // An authorized handle is delegated once to the current transport tab.
    // Its open writer is never transferred or restarted by takeover.
    // A takeover never converts a streamed receive into an automatic Blob retry.
    if (job.streamMode) return { ...job, url:null, chunks:[], active:false, queued:false,
      recovering:false, streamSession:null, status:job.streamSaved ? job.status :
        job.cancelled ? '已取消' : '失败：流式接收中断，请检查目标文件并重新选择保存位置' };
    const key = roomJobKey(job);
    const blob = mirror.savedBlobs.get(key);
    const url = mirror.savedUrls.get(key) || null;
    const recovering = !url && !job.cancelled && (job.active || job.queued ||
      job.recovering || job.status === '传输中' || job.status === '校验中');
    const missingSavedFile = !url && Boolean(job.url);
    return { ...job, blob: blob || null, url, chunks: [], active: false, queued: false,
      recovering: Boolean(recovering),
      received: recovering ? 0 : job.received,
      status: recovering ? '等待连接恢复后重新接收' :
        missingSavedFile ? '失败：原下载数据不可用' : job.status };
  });
  state.queue = [];
  state.active = null;
  state.leaving = false;
  try { sessionStorage.removeItem('lan-room-mirror-code'); }
  catch { /* Storage may be blocked. */ }
  updateMirrorControls();
  $('qa-panel').hidden = !QA_MODE;
  showRoom(true);
  setRoomCodeDisplay(mirror.code);
  renderPeers(); renderSentFiles(); renderRoomFiles();
  startOwnerRoomChannel(mirror.code);
  feedback('正在恢复连接…');
  connect({ type: 'enter', code: mirror.code, name: deviceName(),
    ...(state.id && state.token ? { id: state.id, token: state.token } : {}) });
}
async function openMirroredRoom(code) {
  if (!window.BroadcastChannel) {
    setEntryLoading(false);
    notify('当前浏览器不支持配对页面同步，请使用另一标签页', 'error');
    return;
  }
  const channel = new BroadcastChannel(roomChannelName(code));
  try { sessionStorage.setItem('lan-room-mirror-code', code); }
  catch { /* This tab can still mirror without stored room-code prefill. */ }
  const mirror = { code, channel, view: null, session: null, transportTabId: null,
    exitRevision: currentRoomExitRevision, sources: new Map(),
    savedBlobs: new Map(), savedUrls: new Map(), lastUpdate: Date.now(),
    stale: false, takeoverAbort: null, watchdog: null };
  mirroredRoom = mirror;
  mirror.watchdog = setInterval(() => {
    if (mirroredRoom !== mirror || !mirror.view ||
        mirror.stale || Date.now() - mirror.lastUpdate < 30000) return;
    mirror.stale = true;
    mirror.view.connected = false;
    state.generation = '';
    renderPeers(); renderRoomFiles(); updateMirrorControls();
    feedback('正在恢复连接…');
  }, 5000);
  // Start lock waiting immediately, even before the first snapshot: this
  // also covers the first tab closing during the second tab's entry.
  awaitRoomTakeover(mirror);
  let connected = false;
  await new Promise(resolve => {
    mirror.entryResolve = resolve;
    mirror.entryTimeout = setTimeout(() => {
      if (!connected && mirroredRoom === mirror) {
        closeMirroredRoom();
        setEntryLoading(false);
        notify('暂时无法同步，请重新配对', 'error');
      }
      resolve();
    }, 6000);
    channel.onmessage = ({ data }) => {
      if (mirroredRoom !== mirror) return;
      if (data.type === 'snapshot' && data.view?.code === code) {
        if (!connected) { connected = true; clearTimeout(mirror.entryTimeout); resolve(); }
        applyMirroredView(data.view);
      } else if (data.type === 'notice' && data.code === code && connected &&
          typeof data.message === 'string' && ['success','info','warning','error'].includes(data.tone)) {
        showToast(data.message, data.tone);
      } else if (data.type === 'handoff' && data.code === code) {
        updateMirrorResources(mirror, data);
      } else if (data.type === 'pending' && data.code === code) {
        if (!connected) {
          connected = true; clearTimeout(mirror.entryTimeout); resolve();
          state.code = code; showRoom(true);
          setRoomCodeDisplay(code);
          feedback('正在同步配对信息…');
        }
      } else if (data.type === 'owner-changing' && data.code === code) {
        mirror.streamOwnerChanging = true;
        renderRoomFiles();
        feedback('正在恢复连接…');
      } else if (data.type === 'leave-all' && data.code === code) {
        leaveRoomLocally();
      }
    };
    channel.postMessage({ type: 'hello' });
  });
}
function handleMirroredAction(action, tabId) {
  if (!action || !ownerRoomChannel || !state.code || state.code !== ownerRoomChannel.code) return;
  const offer = state.offers.get(`${action.peerId}:${action.offerId}`);
  const file = offer?.files.find(item => item.id === action.fileId);
  const job = state.jobs.find(item => item.peerId === action.peerId &&
    item.offerId === action.offerId && item.fileId === action.fileId);
  switch (action.kind) {
    case 'rename': saveDeviceName(action.name); break;
    case 'share': if (Array.isArray(action.files)) shareFiles(action.files, tabId); break;
    case 'withdraw': withdrawSharedFile(action.offerId, action.fileId); break;
    case 'accept': if (offer && file && state.peers.get(offer.peerId)?.ready) acceptFile(offer, file); break;
    case 'stream-detect':
      if (action.ownerTabId === localRoomTabId && offer &&
          streamPeer(offer)?.streamChannelId === action.streamChannelId) detectStreamCapability(offer);
      break;
    case 'cancel': if (job) cancelJob(job); break;
    case 'retry': if (job) retryJob(job); break;
    case 'release-download': if (job) releaseDownloadCache(job); break;
    case 'clear-receive-record': if (job) clearReceiveRecord(job); break;
  }
}
async function startOwnerRoomChannel(code) {
  if (!window.BroadcastChannel) return;
  closeOwnerRoomChannel();
  const channel = new BroadcastChannel(roomChannelName(code));
  const owner = { code, channel, heartbeat: null, saveChannel:null };
  ownerRoomChannel = owner;
  // File handles are not sent on the room-wide snapshot/action channel.
  // This short-lived delegation endpoint is scoped to the current owner
  // tab. Same-origin pages share the existing local trust boundary.
  try {
    owner.saveChannel = new BroadcastChannel(streamSaveChannelName(code, localRoomTabId));
    owner.saveChannel.onmessage = ({data}) => { void acceptDelegatedStreamSave(owner,data); };
  } catch { /* Normal room operation does not require delegation. */ }
  owner.heartbeat = setInterval(broadcastRoomView, 4000);
  channel.onmessage = ({ data }) => {
    if (data?.type === 'hello') {
      if (state.code === code) {
        // A tab becomes visibly joined only after its takeover credentials
        // and local File handles have been enqueued first on this channel.
        broadcastRoomHandoff();
        broadcastRoomView();
      } else {
        channel.postMessage({ type: 'pending', code });
      }
    } else if (data?.type === 'action') {
      handleMirroredAction(data.action, data.tabId);
    } else if (data?.type === 'leave-all' && data.code === code) {
      leaveRoomLocally();
    }
  };
}
try { currentDeviceName = getOrCreateDeviceName(window.localStorage); }
catch { currentDeviceName = generateDeviceName(); }

const elem = (tag, className = '', content = '') => {
  const e = document.createElement(tag);
  if (className) e.className = className;
  if (content !== '') e.textContent = content;
  return e;
};
function addButton(parent, text, action, cls = 'secondary small-button') {
  const button = elem('button', cls, uiText(text));
  button.type = 'button';
  button.addEventListener('click', action);
  parent.append(button);
  return button;
}
const humanSize = bytes => bytes < 1024 ? `${bytes} B` : bytes < 1048576
  ? `${(bytes / 1024).toFixed(1)} KB` : bytes < 1073741824
    ? `${(bytes / 1048576).toFixed(1)} MB` : `${(bytes / 1073741824).toFixed(2)} GB`;
// UI-only receive rate. One meter per attempt; use a monotonic clock and
// count accepted Blob bytes or completed stream writes, never queued bytes.
// No wire protocol, transfer deadlines or persistence changes.
const RECEIVE_RATE_SAMPLE_MS = 500;
const RECEIVE_RATE_STALL_MS = 2500;
const receiveRateMeters = new WeakMap();
let receiveRateTimer = null, receiveRateLabel = null;
// Accepted bytes, checksum and the watchdog still update on every frame.
// Bound only ordinary progress presentation; state transitions render immediately.
// Progress is presentation-only; four updates per second are sufficient
// for bytes/percentage and leave more main-thread time for RTC and heartbeat.
const RECEIVE_PROGRESS_RENDER_MS = 250;
let receiveProgressRenderTimer = null, lastReceiveRenderAt = -Infinity;
function renderReceiveProgress(job) {
  const remaining = RECEIVE_PROGRESS_RENDER_MS - (performance.now() - lastReceiveRenderAt);
  if (remaining <= 0) {
    renderRoomFiles();
    return;
  }
  if (receiveProgressRenderTimer !== null) return;
  receiveProgressRenderTimer = setTimeout(() => {
    receiveProgressRenderTimer = null;
    if (state.active === job && job.status === '传输中' && !job.cancelled) renderRoomFiles();
  }, Math.ceil(remaining));
}

function resetReceiveRate(job, now = performance.now()) {
  receiveRateMeters.set(job, {sampleAt:now, sampleBytes:job.received,
    lastAt:now, lastBytes:job.received, rate:0});
}
function recordReceiveProgress(job, now = performance.now()) {
  const meter = receiveRateMeters.get(job);
  if (!meter || job.received < meter.lastBytes || now - meter.lastAt >= RECEIVE_RATE_STALL_MS) {
    resetReceiveRate(job,now);
    return;
  }
  if (job.received <= meter.lastBytes) return;
  meter.lastAt = now;
  meter.lastBytes = job.received;
  const elapsed = now - meter.sampleAt;
  if (elapsed < RECEIVE_RATE_SAMPLE_MS) return;
  const instant = (job.received - meter.sampleBytes) * 1000 / elapsed;
  // Smooth short bursts; after a stall, the new sample starts fresh.
  meter.rate = meter.rate > 0 ? meter.rate * 0.65 + instant * 0.35 : instant;
  meter.sampleAt = now;
  meter.sampleBytes = job.received;
}
function showsReceiveRate(job) {
  return state.active === job && job.status === '传输中' && !job.cancelled &&
    !job.recovering && job.size > 0 && job.received < job.size;
}
function receiveRateSnapshot(job, now = performance.now()) {
  if (!showsReceiveRate(job)) return null;
  if (mirroredRoom) {
    // Mirror displays owner's sample, not a second rate based on delayed
    // snapshots. Expire it when the owner stops updating.
    if (mirroredRoom.stale || Date.now() - mirroredRoom.lastUpdate >= 3500) return null;
    return job.transferRate || null;
  }
  const meter = receiveRateMeters.get(job);
  if (!meter) return null;
  const stalled = now - meter.lastAt >= RECEIVE_RATE_STALL_MS;
  return {bytesPerSecond:stalled ? 0 : meter.rate, stalled};
}
function receiveEtaText(seconds) {
  if (seconds > 86400) return tr('超过 24 小时', 'over 24 h');
  if (seconds >= 3600) {
    const minutes = Math.ceil(seconds / 60);
    return tr(`${Math.floor(minutes / 60)} 小时 ${minutes % 60} 分钟`, `${Math.floor(minutes / 60)} h ${minutes % 60} min`);
  }
  if (seconds >= 60) return tr(`${Math.floor(seconds / 60)} 分 ${seconds % 60} 秒`, `${Math.floor(seconds / 60)} min ${seconds % 60} s`);
  return tr(`${seconds} 秒`, `${seconds} s`);
}
function receiveRateText(job) {
  if (!showsReceiveRate(job)) return '';
  const sample = receiveRateSnapshot(job);
  if (sample?.stalled) return uiText('暂时无进度');
  const rate = sample?.bytesPerSecond;
  if (!Number.isFinite(rate) || rate < 1) return uiText(mirroredRoom && !sample ? '等待进度同步' : '正在估算速度…');
  const seconds = Math.max(1, Math.ceil((job.size - job.received) / rate));
  return `${job.streamMode ? tr('写入 ', 'Writing ') : ''}${humanSize(Math.round(rate))}/s · ${tr('剩余约 ', 'About ')}${receiveEtaText(seconds)}${tr('', ' left')}`;
}
function stopReceiveRateTicker() {
  if (receiveRateTimer !== null) clearInterval(receiveRateTimer);
  receiveRateTimer = null;
  receiveRateLabel = null;
}
function syncReceiveRateTicker() {
  if (!receiveRateLabel) { stopReceiveRateTicker(); return; }
  if (receiveRateTimer !== null) return;
  receiveRateTimer = setInterval(() => {
    const label = receiveRateLabel;
    if (!label || !showsReceiveRate(label.job)) {
      if (label) label.node.textContent = '';
      stopReceiveRateTicker();
      return;
    }
    // Only update the rate text on idle ticks, not the whole file list.
    label.node.textContent = receiveRateText(label.job);
    scheduleRoomView();
  },1000);
}

function pairingSignalMessage(text) {
  const labels = {
    '房间码必须是 4–16 位字母或数字':'配对码必须是 4–16 位字母或数字',
    '房间在线设备已达到上限':'配对设备已达到上限',
    '房间已关闭':'原配对已结束',
    '请先离开当前房间':'请先断开当前配对',
    '房间操作过于频繁':'配对操作过于频繁',
    '尚未加入房间':'尚未完成配对',
  };
  const value = canonicalUiText(text);
  if (Object.hasOwn(labels, value)) return labels[value];
  if (Object.hasOwn(englishMessages, value)) return value;
  return '配对请求无效，请刷新后重试';
}
// Reserve page feedback for ongoing reconnection and the manually copyable
// invitation URL. One-shot events use the single replaceable toast.
function paintFeedback() {
  // The overall connection indicator already reports simple reconnecting.
  // Preserve actionable invite fallbacks, countdowns and error details.
  const duplicate = !$('room-screen').hidden && lastFeedbackText === '正在恢复连接…';
  $('feedback').textContent = duplicate ? '' : uiText(lastFeedbackText);
}
function feedback(text, error = false) {
  lastFeedbackText = canonicalUiText(text);
  paintFeedback();
  $('feedback').className = error ? 'feedback error' : 'feedback';
  scheduleRoomView();
}
let toastTimer = null;
function showToast(message, tone = 'success') {
  if (toastTimer !== null) clearTimeout(toastTimer);
  lastToastText = canonicalUiText(message);
  const toast = $('toast');
  toast.dataset.tone = tone;
  toast.setAttribute('aria-live', tone === 'error' ? 'assertive' : 'polite');
  $('toast-icon').replaceChildren(lucideIcon(tone === 'success' ? 'check' :
    tone === 'info' ? 'info' : tone === 'error' ? 'circle-x' : 'triangle-exclamation-point', 16));
  $('toast-message').textContent = uiText(lastToastText);
  toast.hidden = false;
  toastTimer = setTimeout(() => {
    toast.hidden = true;
    lastToastText = '';
    $('toast-message').textContent = '';
    toastTimer = null;
  }, tone === 'success' ? 2400 : tone === 'warning' ? 5000 : 3600);
}
// Send a transient notice only once to other tabs of this device rather
// than repeating it in every heartbeat snapshot.
function notify(message, tone = 'info') {
  const text = canonicalUiText(message);
  showToast(text, tone);
  if (ownerRoomChannel && !mirroredRoom && state.code === ownerRoomChannel.code) {
    ownerRoomChannel.channel.postMessage({type:'notice', code:state.code, message:text, tone});
  }
}
function setEntryLoading(loading) {
  $('enter-room').disabled = loading;
  $('enter-room').setAttribute('aria-busy', String(loading));
  $('entry-loading-icon').hidden = !loading;
  $('entry-button-label').textContent = homeEnglish ? (loading ? 'Pairing…' : 'Start pairing') : (loading ? '正在配对…' : '开始配对');
}
function showRoom(visible) {
  if (!visible) stopReceiveRateTicker();
  $('room-screen').hidden = !visible;
  $('home-screen').hidden = visible;
  $(visible ? 'room-toast-slot' : 'home-toast-slot').append($('toast'));
  if (!visible) { peerListChoice = null; fileTab = 'share'; }
  syncFileTabs();
  if (!visible && $('action-confirmation').open) $('action-confirmation').close('cancel');
  paintFeedback();
  if (visible) setEntryLoading(false);
  else sizeHomeCode();
  if (document.documentElement) document.documentElement.lang = homeEnglish ? 'en' : 'zh-CN';
  updateConnectionSummary();
}
// Presence is confirmed by room signalling, not by a cached P2P flag.
function roomPresenceConfirmed() {
  return Boolean(!mirrorActionsUnavailable() && state.generation &&
    (mirroredRoom ? mirroredRoom.view?.connected : state.ws?.readyState === WebSocket.OPEN));
}
function updateConnectionSummary() {
  const status = $('connection-status');
  if ($('room-screen').hidden) {
    status.textContent = uiText('未连接');
    status.dataset.state = 'offline';
    return;
  }
  if (mirrorActionsUnavailable()) {
    status.textContent = uiText('配对同步中断');
    status.dataset.state = 'offline';
    return;
  }
  if (!roomPresenceConfirmed()) {
    status.textContent = uiText('正在恢复连接');
    status.dataset.state = 'waiting';
    return;
  }
  const peers = [...state.peers.values()];
  const ready = peers.filter(peer => peer.ready).length;
  status.textContent = uiText(!peers.length ? '等待其他设备'
    : ready === peers.length ? '文件直连就绪'
      : ready ? '部分设备可直传' : '直连未就绪');
  status.dataset.state = !peers.length ? 'room' : ready === peers.length ? 'ready' : 'waiting';
}
function sendSignal(to, signal) {
  const peer = state.peers.get(to);
  if (peer?.generation && state.ws?.readyState === WebSocket.OPEN) {
    debugSend(state.ws, { type: 'signal', to, toGeneration: peer.generation, signal });
  } else {
    trace('signal.skipped', { to, signal, peerGeneration: peer?.generation, websocketState: state.ws?.readyState });
  }
}
// Privacy-reduced counters expose control-flow failures without file IDs,
// names, room codes, candidate addresses or packet payloads.
const TRANSFER_CONTROLS = new Set(['request-file', 'file-request-ack', 'file-start', 'file-end', 'file-error',
  'cancel-file', 'file-canceled', 'file-drain-request', 'file-drain-ack', 'route-proof-request', 'route-proof',
  'file-list', 'file-list-request', 'stream-hello', 'stream-capability', 'stream-request',
  'stream-request-ack', 'stream-prefix-progress', 'stream-start', 'stream-credit', 'stream-cancel', 'stream-canceled', 'stream-end', 'stream-error']);
function countTransfer(peer, event) {
  if (!peer) return;
  peer.transferEvents ??= {};
  peer.transferEvents[event] = (peer.transferEvents[event] || 0) + 1;
  peer.lastTransferEvent = event;
}
// Separate classified outcomes from the raw packet counter and lastEvent.
// Keep only bounded, fixed categories; never retain the ACK nonce here.
function noteDrainAckDisposition(peer, key) {
  const counts = peer.drainAckDisposition ??= {};
  counts[key] = Math.min(65535, (counts[key] || 0) + 1);
}
function drainAckDispositionSnapshot(peer) {
  const counts = peer.drainAckDisposition;
  return {
    accepted: counts?.accepted || 0,
    notReady: counts?.notReady || 0,
    staleOrMismatched: counts?.staleOrMismatched || 0,
    deadlineExpired: counts?.deadlineExpired || 0,
    noActiveDrain: counts?.noActiveDrain || 0,
  };
}
function sendPeer(peer, control) {
  if (!peer?.ready || peer.channel?.readyState !== 'open') {
    if (TRANSFER_CONTROLS.has(control.kind)) countTransfer(peer, 'send-unavailable');
    return false;
  }
  tracePeer(peer, 'datachannel.send', { control });
  try {
    peer.channel.send(JSON.stringify(control));
    if (TRANSFER_CONTROLS.has(control.kind)) countTransfer(peer, control.kind + ':sent');
    return true;
  } catch (err) {
    countTransfer(peer, 'send-error');
    tracePeer(peer, 'datachannel.send.failed', { kind: control.kind, error: String(err) });
    return false;
  }
}
function deviceName() { return currentDeviceName; }
function paintDeviceAvatar(node, name) {
  node.style.backgroundImage = deviceAvatar(name);
}
function updateDeviceAvatar() {
  paintDeviceAvatar($('home-device-avatar'), deviceName());
  $('home-device-label').textContent = deviceName();
  paintDeviceAvatar($('my-device-avatar'), deviceName());
  $('my-device-label').textContent = deviceName();
  $('my-device-label').title = deviceName();
}
function saveDeviceName(rawName) {
  if (mirrorActionsUnavailable()) {
    notify('配对同步中断，暂时无法修改设备名称', 'error');
    return null;
  }
  const name = String(rawName ?? '').replace(/\s+/g, ' ').trim();
  if (!name || name.length > 40) {
    notify('设备名称需要为 1–40 个字符', 'error');
    return null;
  }
  const changed = name !== currentDeviceName;
  currentDeviceName = name;
  updateDeviceAvatar();
  if (changed) {
    try { window.localStorage.setItem(DEVICE_NAME_KEY, name); }
    catch { /* Private mode may deny storage. */ }
    if (mirroredRoom) sendMirrorAction({ kind: 'rename', name });
    else if (state.code && state.ws?.readyState === WebSocket.OPEN) {
      debugSend(state.ws, { type: 'rename', name });
    }
    renderPeers();
    renderRoomFiles();
  }
  return name;
}
function beginDeviceNameEdit(labelId) {
  const label = $(labelId);
  if (label.contentEditable === 'plaintext-only') return;
  label.contentEditable = 'plaintext-only';
  label.setAttribute('role', 'textbox');
  label.setAttribute('aria-label', tr('编辑设备名称，回车保存，Esc 取消', 'Edit device name, Enter to save, Escape to cancel'));
  label.focus();
  const range = document.createRange?.();
  const selection = window.getSelection?.();
  if (range && selection) {
    range.selectNodeContents(label);
    selection.removeAllRanges();
    selection.addRange(range);
  }
}
function finishDeviceNameEdit(labelId, cancel = false) {
  const label = $(labelId);
  if (label.contentEditable !== 'plaintext-only') return;
  const nextName = label.textContent;
  label.contentEditable = 'false';
  label.removeAttribute('role');
  label.removeAttribute('aria-label');
  const previousName = deviceName();
  if (!cancel && saveDeviceName(nextName) && deviceName() !== previousName) {
    showToast('设备名称已修改');
  }
  updateDeviceAvatar();
}
// Storage is optional. Keep this tab's latest session (or deliberate
// forget) authoritative even when the browser refuses writes/removals.
let roomSessionOverride;
function rememberRoom() {
  roomSessionOverride = { code: state.code, id: state.id, token: state.token };
  try { sessionStorage.setItem('lan-room-session', JSON.stringify(roomSessionOverride)); }
  catch { /* The active room can continue without persistent session data. */ }
}
function forgetRoom() {
  roomSessionOverride = null;
  try { sessionStorage.removeItem('lan-room-session'); }
  catch { /* Never block explicit Leave on browser storage. */ }
}
function remembered() {
  if (roomSessionOverride !== undefined) return roomSessionOverride;
  try {
    const value = JSON.parse(sessionStorage.getItem('lan-room-session') || 'null');
    if (value === null) return null;
    // Only the current server session shape may be sent for restoration.
    // Older or malformed records must not turn a fresh entry into an error.
    const credential = text => typeof text === 'string' && text.length > 0 &&
      text.length <= 128 && !/[^A-Za-z0-9_-]/.test(text);
    if (typeof value?.code === 'string' &&
        value.code === normalizeRoomCode(value.code) &&
        credential(value.id) && credential(value.token)) {
      return { code: value.code, id: value.id, token: value.token };
    }
  } catch { /* Malformed JSON or blocked storage. */ }
  forgetRoom();
  return null;
}
// WebSocket preserves message arrival order; await each SDP/ICE operation in that order.
// Async event listeners without a queue race setRemoteDescription and ICE candidates.
function orderedMessageHandler(handler, reportError) {
  let pending = Promise.resolve();
  return message => {
    pending = pending.then(() => handler(message)).catch(reportError);
    return pending;
  };
}
function recordSignalError(message) {
  trace('signaling.error', { message });
  state.signalErrors += 1;
  // Browser exception text can contain addresses, SDP or session data.
  // Keep the event count, not the arbitrary message, in ordinary reports.
  state.lastSignalError = '信令处理失败';
  renderDiagnostics();
}
function stopReconnect() {
  if (reconnectTimer !== null) clearTimeout(reconnectTimer);
  reconnectTimer = null;
}
function stopSignalKeepalive() {
  if (signalKeepaliveTimer !== null) clearInterval(signalKeepaliveTimer);
  signalKeepaliveTimer = null;
  if (signalKeepaliveRecheckTimer !== null) clearTimeout(signalKeepaliveRecheckTimer);
  signalKeepaliveRecheckTimer = null;
  signalKeepalivePending = null;
  signalKeepaliveSentAt = null;
  signalKeepaliveSentMono = null;
  signalKeepaliveTickAt = null;
  signalKeepaliveRetry = null;
  signalLastAckAt = null;
}
// Browser JavaScript cannot observe native WebSocket ping/pong frames. An
// application-level ack makes even a silent one-member room observable.
function startSignalKeepalive(ws, onLost) {
  stopSignalKeepalive();
  signalKeepaliveTickAt = performance.now();
  const tick = (intervalTick = true) => {
    if (state.ws !== ws || state.leaving) return;
    if (signalKeepaliveRecheckTimer !== null) clearTimeout(signalKeepaliveRecheckTimer);
    signalKeepaliveRecheckTimer = null;
    const now = performance.now();
    if (intervalTick) {
      signalHealth.maxWatchdogDelayMs = Math.max(signalHealth.maxWatchdogDelayMs,
        Math.round(Math.max(0, now - signalKeepaliveTickAt - SIGNAL_KEEPALIVE_MS)));
      signalKeepaliveTickAt = now;
    }
    if (ws.readyState !== WebSocket.OPEN) {
      onLost('socket-close');
      try { ws.close(); } catch { /* Already unusable. */ }
      return;
    }
    // A delayed timer must not shorten a newly sent probe's full response
    // window. Keep the original connection and all existing P2P gates on
    // the first miss; a second independent probe confirms a silent loss.
    if (signalKeepalivePending !== null) {
      const remaining = SIGNAL_KEEPALIVE_MS - (now - signalKeepaliveSentMono);
      if (remaining > 0) {
        // setInterval can fire fractionally before the real send deadline.
        // Recheck at the deadline instead of adding an entire extra interval.
        signalKeepaliveRecheckTimer = setTimeout(() => tick(false), Math.ceil(remaining));
        return;
      }
      if (signalKeepaliveRetry !== null) {
        signalHealth.timeouts += 1;
        signalHealth.lastDisconnect = 'keepalive-timeout';
        trace('websocket.keepalive.timeout', { pending: signalKeepalivePending, confirmed: true });
        onLost('keepalive-timeout');
        try { ws.close(); } catch { /* Already unusable. */ }
        return;
      }
      signalHealth.firstMisses += 1;
      signalKeepaliveRetry = { seq: signalKeepalivePending, sentMono: signalKeepaliveSentMono };
      trace('websocket.keepalive.confirming', { pending: signalKeepalivePending });
    }
    const seq = ++signalKeepaliveSequence;
    try {
      ws.send(JSON.stringify({ type: 'keepalive', seq }));
      signalHealth.sent += 1;
      if (signalKeepaliveRetry !== null) signalHealth.retryProbes += 1;
      signalKeepalivePending = seq;
      signalKeepaliveSentAt = Date.now();
      signalKeepaliveSentMono = performance.now();
      trace('websocket.keepalive.sent', { seq, retry: signalKeepaliveRetry !== null });
      renderDiagnostics();
    } catch (error) {
      signalHealth.timeouts += 1;
      signalHealth.lastDisconnect = 'keepalive-send-failed';
      trace('websocket.keepalive.send-failed', { error: String(error) });
      onLost('keepalive-send-failed');
      try { ws.close(); } catch { /* Already unusable. */ }
    }
  };
  signalKeepaliveTimer = setInterval(tick, SIGNAL_KEEPALIVE_MS);
}
function scheduleReconnect(action) {
  if (state.leaving || reconnectTimer !== null || !(state.code || action.code)) return;
  const seconds = Math.min(RECONNECT_MAX_DELAY_MS, 1000 * (2 ** Math.min(reconnectAttempts, 4))) / 1000;
  reconnectAttempts += 1;
  signalHealth.reconnectsScheduled += 1;
  trace('websocket.reconnect.scheduled', { delaySeconds: seconds, action, currentRoom: state.code });
  feedback(`连接中断，将在 ${seconds} 秒后自动恢复…`, true);
  reconnectTimer = setTimeout(() => {
    reconnectTimer = null;
    if (state.leaving || state.ws) return;
    connect({
      type: 'enter', code: state.code || action.code, name: deviceName(),
      ...(state.id && state.token ? { id: state.id, token: state.token } : {}),
    });
  }, seconds * 1000);
}
function connect(action) {
  if (state.ws && state.ws.readyState < WebSocket.CLOSING) return;
  stopReconnect();
  if (!state.code) setEntryLoading(true);
  feedback(state.code ? '正在恢复连接…' : '正在配对…');
  state.leaving = false;
  const scheme = location.protocol === 'https:' ? 'wss' : 'ws';
  const ws = new WebSocket(`${scheme}://${location.host}/ws`);
  state.ws = ws;
  trace('websocket.created', { url: ws.url, action, reconnectAttempts });
  const onDisconnected = (reason = 'socket-close', event = null) => {
    if (state.ws !== ws) return;
    // Close reason strings can contain arbitrary server text. Keep only
    // known close codes and coarse local timing/visibility information.
    signalHealth.lastDisconnectDetail = {
      cause: reason,
      closeCode: event ? ([1000,1001,1002,1003,1005,1006,1007,1008,1009,1010,1011,1012,1013,1014,1015,4001].includes(event.code)
        ? event.code : 'other') : null,
      wasClean: typeof event?.wasClean === 'boolean' ? event.wasClean : null,
      visibility: ['visible','hidden'].includes(document.visibilityState) ? document.visibilityState : 'unknown',
      secondsSinceAck: signalLastAckAt === null ? null : Math.max(0, Math.round((Date.now() - signalLastAckAt) / 1000)),
      pendingSeconds: signalKeepaliveSentAt === null ? null : Math.max(0, Math.round((Date.now() - signalKeepaliveSentAt) / 1000)),
      confirmationPending: signalKeepaliveRetry !== null,
      firstProbeSeconds: signalKeepaliveRetry === null ? null : Math.max(0, Math.round((performance.now() - signalKeepaliveRetry.sentMono) / 1000)),
    };
    stopSignalKeepalive();
    signalRecover = null;
    if (reason !== 'keepalive-timeout' && reason !== 'keepalive-send-failed') {
      signalHealth.lastDisconnect = reason;
    }
    signalHealth.disconnects += 1;
    noteSignalTransition('disconnect', reason);
    state.ws = null;
    qaCancelPlan();
    const wasJoined = Boolean(state.code);
    if (!wasJoined) setEntryLoading(false);
    state.generation = '';
    const oldPeers = [...state.peers.values()];
    state.peers.clear();
    for (const peer of oldPeers) {
      rememberClosedTransfer(peer, 'signal-lost');
      clearTimeout(peer.connectTimer);
      clearTimeout(peer.receiveDrain?.timer);
      clearStreamProbe(peer);
      peer.pc.close();
    }
    // Confirmed socket loss requires a fresh server generation. Keep
    // receive intent and only eligible, digest-checked resume prefixes;
    // never reuse old peers or obsolete send permissions. The first missed
    // heartbeat never reaches this teardown path.
    suspendReceivesForSignalRecovery();
    state.offers.clear();
    if (!state.leaving && (wasJoined || action.code)) {
      // Keep locally staged File objects; renewed peers receive their catalog.
      showRoom(wasJoined);
      scheduleReconnect(action);
    } else {
      releaseRoomTab();
      showRoom(false);
      state.code = ''; state.ownOffers = []; state.outbound.clear();
    }
    renderPeers(); renderRoomFiles(); renderSentFiles();
  };
  signalRecover = onDisconnected;
  ws.addEventListener('open', () => {
    trace('websocket.open', { action });
    if (state.ws === ws) debugSend(ws, action);
  });
  const reportMessageError = err => {
    trace('websocket.message.handler.error', { error: String(err), stack: err?.stack });
    recordSignalError(err.message);
    notify('连接处理失败，请检查网络后重试', 'error');
  };
  const processMessage = orderedMessageHandler(
    msg => state.ws === ws ? handleServer(msg) : undefined,
    reportMessageError,
  );
  ws.addEventListener('message', event => {
    let msg;
    try { msg = JSON.parse(event.data); }
    catch { return; }
    trace('websocket.receive', msg);
    // Liveness acknowledgments need no SDP/ICE ordering. Never leave a
    // valid ack waiting behind an asynchronous createOffer/setRemoteDescription.
    // The current-socket check still rejects old sockets after reconnect.
    if (msg?.type === 'keepalive-ack') {
      if (state.ws === ws) void handleServer(msg).catch(reportMessageError);
      return;
    }
    void processMessage(msg);
  });
  ws.addEventListener('close', event => {
    trace('websocket.close', { code: event.code, reason: event.reason, wasClean: event.wasClean });
    onDisconnected('socket-close', event);
  });
  ws.addEventListener('error', event => {
    trace('websocket.error', { type: event.type, readyState: ws.readyState });
    if (state.code) feedback('协调服务暂不可用，正在等待恢复…', true);
    else notify('无法连接协调服务，请检查地址与网络', 'error');
  });
}
async function handleServer(msg) {
  switch (msg.type) {
    case 'keepalive-ack':
      if (signalKeepalivePending !== null && state.ws?.readyState === WebSocket.OPEN &&
          (msg.seq === signalKeepalivePending || (signalKeepaliveRetry !== null && msg.seq === signalKeepaliveRetry.seq))) {
        // Either matching probe on this same socket confirms liveness. A
        // late original ACK must not be discarded just because we retried.
        const sentMono = msg.seq === signalKeepalivePending ? signalKeepaliveSentMono
          : signalKeepaliveRetry.sentMono;
        const rtt = Math.max(0, Math.round(performance.now() - sentMono));
        signalHealth.lastAckRttMs = rtt;
        signalHealth.maxAckRttMs = Math.max(signalHealth.maxAckRttMs ?? 0, rtt);
        if (signalKeepaliveRetry !== null) signalHealth.recoveredAfterMiss += 1;
        signalKeepaliveRetry = null;
        signalKeepalivePending = null;
        signalKeepaliveSentAt = null;
        signalKeepaliveSentMono = null;
        signalLastAckAt = Date.now();
        signalHealth.acksReceived += 1;
        trace('websocket.keepalive.ack', { seq: msg.seq, rttMs: rtt });
        renderDiagnostics();
      }
      break;
    case 'error':
      recordSignalError(msg.message);
      notify(pairingSignalMessage(msg.message || '未知错误'), 'error');
      // On reconnect, the prior room code remains set but welcome has not
      // arrived yet. Close the rejected socket so the retry loop can continue.
      if (!state.generation && state.ws) {
        if (!state.code) state.leaving = true;
        state.ws.close();
      }
      break;
    case 'welcome': {
      const restored = Boolean(state.code);
      const rememberedSession = remembered();
      const previousId = state.code === msg.code && state.id ? state.id
        : rememberedSession?.code === msg.code ? rememberedSession.id : null;
      state.lastRoomEntry = msg.created === true ? 'created'
        : previousId && previousId === msg.id ? 'resumed' : 'joined';
      // A freshly created room has no previous sending member or catalog.
      // Do not make an old remote receive appear indefinitely recoverable.
      if (restored && msg.created === true) {
        for (const job of state.jobs) {
          if (!job.recovering && !job.streamSession?.resumePending) continue;
          if (job.streamSession) {
            stopStreamReceive(job,'失败：原配对已结束，请重新选择接收',true);
            continue;
          }
          clearTimeout(job.handoffRetryTimer);
          job.handoffRetryTimer = null;
          job.recovering = false;
          discardReceivePrefix(job);
          job.received = 0;
          job.status = '失败：原配对已结束，请重新选择接收';
          noteRecoveryTerminal(job);
        }
      }
      stopReconnect();
      reconnectAttempts = 0;
      state.code = msg.code; state.id = msg.id; state.token = msg.token; state.generation = msg.generation;
      noteSignalTransition('entry', state.lastRoomEntry);
      trace('room.joined', { roomCode: state.code, id: state.id, token: state.token,
        generation: state.generation, peers: msg.peers, resumed: restored });
      rememberRoom(); showRoom(true); setRoomCodeDisplay(msg.code);
      broadcastRoomHandoff();
      $('room-code-input').value = msg.code;
      if (state.ws && signalRecover) startSignalKeepalive(state.ws, signalRecover);
      // Resume may restore a server-side name from before the last local edit.
      if (msg.name !== currentDeviceName) {
        state.ws?.send(JSON.stringify({ type: 'rename', name: currentDeviceName }));
      }
      feedback('');
      if (restored) notify(msg.created === true
        ? '原配对已结束，已使用原配对码建立新连接，正在重新建立 P2P 直连'
        : '连接已恢复，正在重建 P2P 直连');
      for (const other of msg.peers) await createPeer(other.id, other.name, true, other.generation);
      renderPeers(); renderRoomFiles(); renderSentFiles(); break;
    }
    case 'peer-online':
      if (msg.id !== state.id) await createPeer(msg.id, msg.name, false, msg.generation);
      renderPeers(); break;
    case 'peer-offline':
      dropPeer(msg.id, msg.generation);
      break;
    case 'peer-unavailable':
      if (dropPeer(msg.id, msg.generation)) notify('目标设备连接已失效，已清理旧会话');
      break;
    case 'peer-name': {
      const peer = state.peers.get(msg.id);
      if (peer) { peer.name = msg.name; renderPeers(); renderRoomFiles(); }
      break;
    }
    case 'signal':
      await handleSignal(msg.from, msg.fromGeneration, msg.signal); break;
    default: break;
  }
}

function dropPeer(id, generation, {render = true} = {}) {
  const peer = state.peers.get(id);
  if (!peer || (generation && peer.generation !== generation)) return false;
  tracePeer(peer, 'peer.dropped');
  rememberClosedTransfer(peer, 'peer-removed');
  if (qaArmed?.peerId === id) qaCancelPlan();
  clearTimeout(peer.connectTimer);
  clearTimeout(peer.receiveDrain?.timer);
  clearStreamProbe(peer);
  peer.ready = false;
  suspendReceivesForSignalRecovery(peer, true);
  state.peers.delete(id);
  peer.pc.close();
  discardPeerOffers(id);
  if (render) { renderPeers(); renderRoomFiles(); }
  return true;
}
// Keep only bounded, redacted per-attempt outcomes. Browser IPs, SDP,
// credentials and file metadata must never enter ordinary diagnostics.
function iceAttemptSnapshot(peer, outcome) {
  return {
    attempt: peer.attempt,
    role: peer.initiator ? 'offerer' : 'answerer',
    outcome,
    durationSeconds: Math.max(0, Math.round(
      ((peer.readyAt ?? peer.exhaustedAt ?? Date.now()) - peer.startedAt) / 1000)),
    stage: peer.stage,
    ice: peer.pc.iceConnectionState,
    connection: peer.pc.connectionState,
    channel: peer.channel?.readyState ?? 'none',
    candidatesSent: peer.candidateCount || 0,
    candidatesReceived: peer.remoteCandidateCount || 0,
    retryTrigger: peer.retryTrigger ?? null,
  };
}
function schedulePeerTimeout(peer, delay = PEER_CONNECT_TIMEOUT_MS) {
  clearTimeout(peer.connectTimer);
  tracePeer(peer, 'peer.connect.timeout.scheduled', { delayMs: delay });
  peer.connectTimer = setTimeout(() => {
    tracePeer(peer, 'peer.connect.timeout.fired', { delayMs: delay });
    void traceStats(peer, 'peer.connect.timeout.stats');
    if (state.peers.get(peer.id) !== peer || peer.ready ||
        peer.pc.connectionState === 'closed' ||
        state.ws?.readyState !== WebSocket.OPEN) return;
    if (peer.channel?.readyState === 'open' && peer.pc.connectionState === 'connected' &&
        peer.pc.iceConnectionState !== 'failed') {
      // RTC transport is healthy; a missing app-level ready must not trigger
      // ICE renegotiation, but must not appear to be a completed transfer path.
      if (!peer.verified || (peer.readyAt !== null && !peer.ready)) {
        // An open RTC channel is not proof of a verified file path. The
        // initial poll (or recovery check) may still be running. Once it
        // finishes, retry only a transient denial, not an unsafe verdict.
        if (peer.initialPathPolling || peer.recoveryCheckInFlight) return;
        if (peer.readyPathRetryable && peer.readyPathRechecks < READY_PATH_RECHECK_MAX) {
          peer.readyPathRechecks += 1;
          peer.reason = '正在检查 P2P 连接';
          const check = peer.verified
            ? restorePeerAfterTransientDisconnect(peer) : verifyPeerPath(peer);
          void check.catch(err => {
            tracePeer(peer, 'webrtc.route.recheck.failed', { error: String(err) });
            peer.readyPathRetryable = false;
          }).finally(() => {
            if (state.peers.get(peer.id) !== peer || peer.ready ||
                peer.channel?.readyState !== 'open' || peer.pc.connectionState !== 'connected') return;
            if (peer.verified && peer.readyAt === null && !peer.remoteReady) {
              schedulePeerTimeout(peer, READY_REANNOUNCE_DELAY_MS);
            } else if (peer.readyPathRetryable && peer.readyPathRechecks < READY_PATH_RECHECK_MAX) {
              schedulePeerTimeout(peer, READY_REANNOUNCE_DELAY_MS);
            } else {
              peer.reason = '拒绝传输：当前路径未通过安全验证';
              renderPeers();
            }
          });
          renderPeers();
        }
        return;
      }
      if (peer.verified && !peer.remoteReady) {
        peer.reason = '文件通道已打开，但尚未收到对端的安全路径确认';
        tracePeer(peer, 'datachannel.ready.timeout', {
          localReadySent: peer.localReadySent, remoteReady: peer.remoteReady,
        });
        // Recover a missed application ready without restarting healthy ICE.
        // Re-attest the CURRENT selected path before each bounded P2P control.
        if (peer.readyRetryAttempts < READY_REANNOUNCE_MAX) {
          peer.readyRetryAttempts += 1;
          void reannounceVerifiedReady(peer, true).finally(() => {
            if (state.peers.get(peer.id) === peer && !peer.remoteReady &&
                peer.channel?.readyState === 'open' &&
                peer.pc.connectionState === 'connected' &&
                peer.readyRetryAttempts < READY_REANNOUNCE_MAX) {
              schedulePeerTimeout(peer, READY_REANNOUNCE_DELAY_MS);
            }
          });
        }
        renderPeers();
      }
      return;
    }
    peer.retryTrigger = peer.pc.iceConnectionState === 'failed' ? 'ice-failed'
      : peer.pc.connectionState === 'failed' ? 'transport-failed'
      : peer.pc.connectionState === 'disconnected' ? 'transport-disconnected'
      : 'timeout';
    if (peer.initiator && peer.attempt < PEER_MAX_ATTEMPTS &&
        peer.attempt !== PEER_PRIMARY_ATTEMPTS) {
      tracePeer(peer, 'peer.renegotiate.initiator', { nextAttempt: peer.attempt + 1 });
      peer.reason = '正在重新协商直连';
      renderPeers();
      void createPeer(peer.id, peer.name, true, peer.generation, peer.attempt + 1, true)
        .catch(err => { recordSignalError(err.message); notify('重新协商失败', 'error'); });
    } else if (peer.initiator && peer.attempt === PEER_PRIMARY_ATTEMPTS) {
      // After two normal attempts, let the original answerer offer.
      // Keep two bounded attempts for each direction rather than waiting for
      // three failures to try the path already seen working on real devices.
      tracePeer(peer, 'peer.renegotiate.reverse-role.request');
      void createPeer(peer.id, peer.name, false, peer.generation, PEER_PRIMARY_ATTEMPTS + 1, true)
        .then(next => {
          if (!next || state.peers.get(peer.id) !== next) return;
          next.reason = '正在尝试由对端发起直连';
          sendSignal(next.id, { type: 'retry', attempt: PEER_PRIMARY_ATTEMPTS + 1 });
          renderPeers();
        })
        .catch(err => { recordSignalError(err.message); notify('反向协商失败', 'error'); });
    } else if (!peer.initiator && peer.attempt > 0 &&
               peer.attempt < PEER_MAX_ATTEMPTS &&
               peer.attempt !== PEER_PRIMARY_ATTEMPTS &&
               peer.retryRequests < 1) {
      peer.retryRequests += 1;
      tracePeer(peer, 'peer.renegotiate.responder.request');
      peer.reason = '已请求对方重新协商';
      sendSignal(peer.id, { type: 'retry', attempt: peer.attempt });
      schedulePeerTimeout(peer);
      renderPeers();
    } else {
      peer.exhaustedAt ??= Date.now();
      peer.reason = '直连多次尝试未成功：请检查设备网络或防火墙';
      renderPeers();
    }
  }, delay);
}
async function createPeer(id, name, initiator, generation, attempt = initiator ? 1 : 0, force = false) {
  if (!generation) return null;
  const previous = state.peers.get(id);
  if (previous?.generation === generation && !force) return previous;
  // Preserve timing across ICE retries, but start a new measurement after a
  // previously successful connection has to be rebuilt.
  const sameUnreadySequence = previous?.generation === generation && !previous.readyAt;
  const firstAttemptStartedAt = sameUnreadySequence
    ? (previous.firstAttemptStartedAt ?? previous.startedAt ?? Date.now()) : Date.now();
  const attemptHistory = sameUnreadySequence
    ? [...(previous.attemptHistory || []),
        ...(previous.attempt > 0 ? [iceAttemptSnapshot(previous, 'replaced')] : [])].slice(-3)
    : [];
  // Retain the last fixed-code path failure across attempts of this same
  // peer generation, even if a once-ready connection has been replaced.
  const replacing = previous?.generation === generation;
  const lastFailedPath = replacing ? previous.lastFailedPath ?? null : null;
  if (previous) dropPeer(id, previous.generation, {render: !replacing});
  let pc;
  try {
    pc = new RTCPeerConnection({ iceServers: [], iceTransportPolicy: 'all' });
  } catch (error) {
    // The old path has already been revoked. Do not leave a stale ready row.
    if (replacing) { renderPeers(); renderRoomFiles(); }
    throw error;
  }
  const peer = { id, name, generation, initiator, attempt, retryRequests: 0,
    pc, channel: null, verified: false, remoteReady: false, remoteHostPairVerified: false, localReadySent: false,
    readyRetryAttempts: 0, readyRetriesSent: 0, readyEchoesSent: 0, readyEchoAnswered: false,
    ready: false, reason: replacing ? '正在重新协商直连' : '正在建立连接',
    candidates: [], sending: new Map(), syncedOffers: new Set(),
    catalogRequested: false, catalogReplayDone: false,
    catalogRefreshSeq: 0, lastCatalogRefreshSeq: 0, recoveryCheckInFlight: false,
    routeInfo: null, lastFailedPath,
    initialPathPolling: false, readyPathRechecks: 0, readyPathRetryable: false,
    lastReadyPathEvidence: null,
    stage: initiator ? 'preparing-offer' : 'waiting-offer', localSdpSent: false,
    localCandidates: [], candidateCount: 0, acceptedCandidates: 0, rejectedCandidates: 0,
    startedAt: Date.now(), firstAttemptStartedAt, readyAt: null, connectTimer: null,
    attemptHistory, retryTrigger: null, exhaustedAt: null };
  state.peers.set(id, peer);
  // Publish the replacement, not a false offline transition in the same generation.
  // Its new connection is unverified; normal verification still gates file actions.
  if (replacing) { renderPeers(); renderRoomFiles(); }
  tracePeer(peer, 'peer.created', { force, previousAttempt: previous?.attempt });
  pc.onsignalingstatechange = () => tracePeer(peer, 'webrtc.signalingstatechange');
  pc.onicegatheringstatechange = () => tracePeer(peer, 'webrtc.icegatheringstatechange');
  pc.onicecandidateerror = event => tracePeer(peer, 'webrtc.icecandidateerror', {
    address: event.address, port: event.port, url: event.url,
    errorCode: event.errorCode, errorText: event.errorText,
  });
  // A stuck ICE negotiation must actually create a fresh connection attempt,
  // rather than only replacing the text with a timeout warning.
  schedulePeerTimeout(peer);
  pc.onicecandidate = event => {
    tracePeer(peer, 'webrtc.icecandidate', {
      candidate: event.candidate?.toJSON?.() ?? null,
    });
    if (!event.candidate || state.peers.get(id) !== peer) return;
    const candidate = event.candidate.toJSON();
    // Only private-path host candidates and ICE end-of-candidates signaling.
    // No STUN/TURN; selected host candidates still pass the restricted P2P policy.
    if (candidate.candidate !== '' && !isHostCandidateLine(candidate.candidate)) {
      tracePeer(peer, 'webrtc.candidate.filtered', { candidate });
      return;
    }
    if (candidate.candidate !== '') peer.candidateCount += 1;
    // A candidate can be emitted during setLocalDescription, before SDP is sent.
    // Buffer locally until offer/answer has been delivered in signaling order.
    if (peer.localSdpSent) sendSignal(id, { type: 'candidate', attempt: peer.attempt, candidate });
    else peer.localCandidates.push(candidate);
  };
  pc.onconnectionstatechange = () => {
    tracePeer(peer, 'webrtc.connectionstatechange');
    void traceStats(peer, 'webrtc.connectionstatechange.stats');
    if (state.peers.get(id) !== peer) return;
    if (['failed', 'closed', 'disconnected'].includes(pc.connectionState)) {
      peer.ready = false;
      peer.reason = `连接状态：${pc.connectionState}`;
      suspendReceivesForSignalRecovery(peer);
      if (pc.connectionState !== 'closed') schedulePeerTimeout(peer, 5000);
    } else if (pc.connectionState === 'connected' && !peer.ready) {
      peer.reason = '正在检查 P2P 连接';
      void restorePeerAfterTransientDisconnect(peer);
    }
    renderPeers();
  };
  pc.oniceconnectionstatechange = () => {
    tracePeer(peer, 'webrtc.iceconnectionstatechange');
    void traceStats(peer, 'webrtc.iceconnectionstatechange.stats');
    if (state.peers.get(id) !== peer) return;
    if (pc.iceConnectionState === 'failed') {
      peer.ready = false;
      peer.reason = 'ICE 检查失败，准备重新协商';
      suspendReceivesForSignalRecovery(peer);
      schedulePeerTimeout(peer, 2500);
    } else if (['connected', 'completed'].includes(pc.iceConnectionState) &&
               pc.connectionState === 'connected' && !peer.ready) {
      void restorePeerAfterTransientDisconnect(peer);
    }
    renderPeers();
  };
  pc.ondatachannel = event => {
    tracePeer(peer, 'webrtc.datachannel.created', { label: event.channel.label });
    attachChannel(peer, event.channel);
  };
  if (initiator) {
    attachChannel(peer, pc.createDataChannel('room-files', { ordered: true }));
    tracePeer(peer, 'webrtc.createOffer.start');
    const offer = await pc.createOffer();
    tracePeer(peer, 'webrtc.createOffer.done', { offer });
    await pc.setLocalDescription(offer);
    tracePeer(peer, 'webrtc.setLocalDescription.done', { localDescription: pc.localDescription });
    sendLocalDescription(peer, 'offer');
  }
  return peer;
}

function sendLocalDescription(peer, type) {
  tracePeer(peer, 'webrtc.sendLocalDescription', { type, localDescription: peer.pc.localDescription,
    queuedCandidates: peer.localCandidates });
  if (state.peers.get(peer.id) !== peer) return;
  sendSignal(peer.id, { type, attempt: peer.attempt, sdp: peer.pc.localDescription.sdp });
  peer.stage = `${type}-sent`;
  peer.localSdpSent = true;
  for (const candidate of peer.localCandidates.splice(0)) {
    sendSignal(peer.id, { type: 'candidate', attempt: peer.attempt, candidate });
  }
}
async function handleSignal(id, fromGeneration, signal) {
  trace('webrtc.handleSignal', { from: id, fromGeneration, signal });
  if (!signal || !['offer', 'answer', 'candidate', 'retry'].includes(signal.type) ||
      !Number.isInteger(signal.attempt) || signal.attempt < 0 ||
      signal.attempt > PEER_MAX_ATTEMPTS) return;
  // Both the member generation and the ICE attempt must match. Old trickled
  // candidates cannot affect a newly constructed RTCPeerConnection.
  let peer = state.peers.get(id);
  if (!peer || peer.generation !== fromGeneration) {
    trace('webrtc.signal.ignored.generation', { from: id, fromGeneration,
      knownGeneration: peer?.generation, signal });
    return;
  }
  if (signal.type === 'retry') {
    if (!peer.initiator && signal.attempt === PEER_PRIMARY_ATTEMPTS + 1 &&
        peer.attempt <= PEER_PRIMARY_ATTEMPTS) {
      // A same-generation explicit role swap is a newer attempt, just like
      // an incoming newer offer. The other endpoint already replaced its
      // old PC. Do not deadlock on our old ready state or a missed offer 2.
      // The new connection still starts unverified and must pass every gate.
      tracePeer(peer, 'peer.renegotiate.reverse-role.accept');
      await createPeer(id, peer.name, true, peer.generation, PEER_PRIMARY_ATTEMPTS + 1, true);
    } else if (peer.initiator && !peer.ready && signal.attempt === peer.attempt &&
               !(peer.channel?.readyState === 'open' && peer.pc.connectionState === 'connected') &&
               peer.attempt < PEER_MAX_ATTEMPTS &&
               peer.attempt !== PEER_PRIMARY_ATTEMPTS) {
      await createPeer(id, peer.name, true, peer.generation, peer.attempt + 1, true);
    }
    return;
  }
  if (signal.type === 'offer') {
    if (peer.initiator || signal.attempt < 1 || signal.attempt < peer.attempt) return;
    if (signal.attempt > peer.attempt) {
      if (peer.attempt === 0 && !peer.pc.remoteDescription) {
        peer.attempt = signal.attempt;
      } else {
        peer = await createPeer(id, peer.name, false, peer.generation, signal.attempt, true);
      }
    } else if (peer.pc.remoteDescription) {
      return; // duplicate offer for the current attempt
    }
    peer.stage = 'offer-received';
    tracePeer(peer, 'webrtc.setRemoteDescription.offer.start', { sdp: signal.sdp });
    await peer.pc.setRemoteDescription({ type: 'offer', sdp: signal.sdp });
    tracePeer(peer, 'webrtc.setRemoteDescription.offer.done', { remoteDescription: peer.pc.remoteDescription });
    await flushCandidates(peer);
    const answer = await peer.pc.createAnswer();
    tracePeer(peer, 'webrtc.createAnswer.done', { answer });
    await peer.pc.setLocalDescription(answer);
    tracePeer(peer, 'webrtc.setLocalDescription.answer.done', { localDescription: peer.pc.localDescription });
    sendLocalDescription(peer, 'answer');
  } else if (signal.attempt === peer.attempt && signal.type === 'answer') {
    if (!peer.initiator || peer.pc.remoteDescription) return;
    peer.stage = 'answer-received';
    tracePeer(peer, 'webrtc.setRemoteDescription.answer.start', { sdp: signal.sdp });
    await peer.pc.setRemoteDescription({ type: 'answer', sdp: signal.sdp });
    tracePeer(peer, 'webrtc.setRemoteDescription.answer.done', { remoteDescription: peer.pc.remoteDescription });
    await flushCandidates(peer);
  } else if (signal.attempt === peer.attempt && signal.candidate &&
             typeof signal.candidate.candidate === 'string' &&
             (signal.candidate.candidate === '' || isHostCandidateLine(signal.candidate.candidate))) {
    if (signal.candidate.candidate !== '') peer.remoteCandidateCount = (peer.remoteCandidateCount || 0) + 1;
    if (peer.pc.remoteDescription) {
      await addRemoteCandidate(peer, signal.candidate, 'webrtc.addIceCandidate.done');
    } else {
      tracePeer(peer, 'webrtc.addIceCandidate.queued', { candidate: signal.candidate });
      peer.candidates.push(signal.candidate);
    }
  }
}
async function addRemoteCandidate(peer, candidate, eventName) {
  try {
    await peer.pc.addIceCandidate(candidate);
    if (candidate.candidate) peer.acceptedCandidates += 1;
    tracePeer(peer, eventName, { candidate });
  } catch (err) {
    peer.rejectedCandidates += 1;
    tracePeer(peer, 'webrtc.addIceCandidate.failed', { candidate, error: String(err) });
    throw err;
  }
}
async function flushCandidates(peer) {
  for (const candidate of peer.candidates.splice(0)) {
    await addRemoteCandidate(peer, candidate, 'webrtc.addIceCandidate.flushed');
  }
}

function inspectPeerPath(peer) {
  return inspectSelectedPath(peer.pc, {
    remoteReady: peer.remoteReady,
    remoteHostPairVerified: peer.remoteHostPairVerified,
    channelOpen: peer.channel?.readyState === 'open',
  });
}
// Store the current verdict, not a prior allowed route after a failed check.
// The retry decision changes scheduling only; approval always comes from
// inspectSelectedPath. Known unsafe candidates never gain transfer permission.
function recordReadyPathVerdict(peer, verdict) {
  peer.routeInfo = {
    code: verdict.code ?? 'stats-error',
    localAddressKind: verdict.localAddressKind ?? 'unavailable',
    remoteAddressKind: verdict.remoteAddressKind ?? 'unavailable',
    localCandidateType: verdict.localCandidateType ?? 'unavailable',
    remoteCandidateType: verdict.remoteCandidateType ?? 'unavailable',
  };
  const evidence = verdict.pairEvidence;
  const safeKinds = ['mdns', 'hidden', 'redacted', 'private-ipv4'];
  peer.lastReadyPathEvidence = verdict.allowed ? null : verdict.reflexiveEvidence || evidence || null;
  peer.readyPathRetryable = !verdict.allowed && (
    ['stats-unavailable', 'stats-error'].includes(peer.routeInfo.code) ||
    (peer.routeInfo.code === 'pair-unavailable' &&
      (['selected-record-missing', 'selection-not-reported', 'selected-record-incomplete'].includes(evidence?.kind) ||
       (evidence?.kind === 'selected-pair-not-succeeded' && evidence.pairState === 'in-progress' &&
        evidence.nominated !== 'no'))) ||
    (peer.routeInfo.code === 'prflx-unverified' &&
      safeKinds.includes(verdict.localAddressKind) && safeKinds.includes(verdict.remoteAddressKind))
  );
}
// A transient RTC disconnect revokes transfer readiness. A healthy transport
// alone cannot restore it: re-attest the CURRENT selected path first, then
// refresh both catalogs because file-list controls may have been dropped while
// either endpoint was temporarily not ready. No ICE renegotiation or file bytes.
async function restorePeerAfterTransientDisconnect(peer) {
  const eligible = () => state.peers.get(peer.id) === peer && !peer.ready &&
    peer.readyAt !== null && peer.verified && peer.localReadySent && peer.remoteReady &&
    peer.channel?.readyState === 'open' && peer.pc.connectionState === 'connected' &&
    ['connected', 'completed'].includes(peer.pc.iceConnectionState);
  if (!eligible() || peer.recoveryCheckInFlight) return;
  peer.recoveryCheckInFlight = true;
  try {
    let verdict;
    try { verdict = await inspectPeerPath(peer); }
    catch { verdict = { allowed: false, reason: '当前路径检查失败', code: 'stats-error' }; }
    if (!eligible()) return;
    recordReadyPathVerdict(peer, verdict);
    if (!verdict?.allowed) {
      if (peer.readyPathRetryable && peer.readyPathRechecks < READY_PATH_RECHECK_MAX) {
        peer.reason = '正在检查 P2P 连接';
        schedulePeerTimeout(peer, READY_REANNOUNCE_DELAY_MS);
      } else {
        peer.reason = `拒绝传输：${verdict?.reason || '当前路径未通过安全验证'}`;
      }
      renderPeers();
      return;
    }
    peer.ready = true;
    noteRecoveryPeerReady(peer);
    peer.readyPathRechecks = 0;
    peer.reason = '文件直连就绪';
    clearTimeout(peer.connectTimer);
    // An authorized drain ACK may have been stranded when the old send
    // finished while this endpoint was temporarily not ready.
    finishSendDrain(peer);
    // Metadata is safe to replay on a freshly re-verified P2P connection.
    // Recipients deduplicate by offerId; refresh requests are sequenced.
    peer.syncedOffers.clear();
    syncSharedOffers(peer);
    if (peer.receiveDrain) beginReceiveDrain(peer);
    else requestSharedOffers(peer, true);
    renderPeers();
  } finally {
    peer.recoveryCheckInFlight = false;
  }
}
async function verifyPeerPath(peer) {
  let verdict;
  try { verdict = await inspectPeerPath(peer); }
  catch (err) { verdict = { allowed: false, reason: `路径检查失败：${err.message}` }; }
  if (state.peers.get(peer.id) !== peer || peer.channel?.readyState !== 'open') return false;
  if (peer.verified) return true;
  tracePeer(peer, 'webrtc.route.verdict', { verdict });
  recordReadyPathVerdict(peer, verdict);
  peer.reason = peer.readyPathRetryable ? '正在检查 P2P 连接' : verdict.reason;
  if (verdict.allowed) {
    tracePeer(peer, 'datachannel.send.ready');
    // The limited masked host/prflx exception requires a verified host/host
    // declaration; legacy ready packets never qualify for that exception.
    try {
      peer.channel.send(JSON.stringify(verdict.hostHostVerified
        ? { kind: 'ready', hostHostVerified: true } : { kind: 'ready' }));
    } catch (err) {
      tracePeer(peer, 'datachannel.send.ready.failed', { error: String(err) });
      peer.readyPathRetryable = true;
      peer.reason = '正在检查 P2P 连接';
      renderPeers();
      return false;
    }
    peer.verified = true;
    peer.readyPathRechecks = 0;
    peer.localReadySent = true;
    peer.ready = peer.remoteReady;
    peer.reason = peer.ready ? '文件直连就绪' : '文件通道已打开，等待对端完成安全路径验证';
    if (peer.ready) {
      peer.readyAt ??= Date.now();
      noteRecoveryPeerReady(peer);
      clearTimeout(peer.connectTimer);
    }
    syncSharedOffers(peer);
    requestSharedOffers(peer);
  }
  renderPeers();
  return peer.verified;
}
// A ready packet is only reannounced over the existing DataChannel after
// freshly verifying the currently selected P2P path. It never unlocks a file
// transfer; the opposite endpoint must still supply its own ready packet.
async function reannounceVerifiedReady(peer, requestReciprocal) {
  if (state.peers.get(peer.id) !== peer || !peer.verified || !peer.localReadySent ||
      peer.channel?.readyState !== 'open' || peer.pc.connectionState !== 'connected' ||
      peer.pc.iceConnectionState === 'failed' || (requestReciprocal && peer.remoteReady)) return false;
  let verdict;
  try { verdict = await inspectPeerPath(peer); }
  catch { return false; }
  if (!verdict?.allowed || state.peers.get(peer.id) !== peer ||
      peer.channel?.readyState !== 'open' || peer.pc.connectionState !== 'connected' ||
      peer.pc.iceConnectionState === 'failed' || (requestReciprocal && peer.remoteReady)) return false;
  try {
    peer.channel.send(JSON.stringify({
      kind: 'ready',
      ...(verdict.hostHostVerified ? { hostHostVerified: true } : {}),
      ...(requestReciprocal ? { requestReciprocal: true } : {}),
    }));
    if (requestReciprocal) peer.readyRetriesSent += 1;
    else peer.readyEchoesSent += 1;
    tracePeer(peer, 'datachannel.ready.reannounced', { requestReciprocal });
    return true;
  } catch (err) {
    tracePeer(peer, 'datachannel.ready.reannounce.failed', { error: String(err) });
    return false;
  }
}
function attachChannel(peer, channel) {
  // Each peer connection has exactly one ordered file channel. A second
  // remote channel must not inherit the verified route or stream sequence.
  if (peer.channel) {
    if (peer.channel !== channel) {
      try { channel.close(); } catch { /* Reject the extra channel. */ }
    }
    return;
  }
  peer.channel = channel;
  // Capability and attempt sequence are scoped to this channel.
  peer.streamVersion = 0;
  clearStreamProbe(peer);
  peer.streamHelloRequested = false;
  peer.lastStreamAttempt = 0;
  peer.streamReceiveVersion = 0;
  peer.streamResumeVersion = 0;
  peer.streamChannelId = crypto.randomUUID();
  peer.nextReceiveAttempt = 0;
  channel.binaryType = 'arraybuffer';
  // Wake the ordinary sender as soon as there is useful buffer headroom.
  // Both ordinary and experimental streaming sends can wake on this event.
  channel.bufferedAmountLowThreshold = ORDINARY_SEND_BUFFER_LOW;
  channel.onmessage = event => {
    if (state.peers.get(peer.id) === peer && peer.channel === channel) receiveChannel(peer, event.data);
  };
  tracePeer(peer, 'datachannel.attached', { label: channel.label, ordered: channel.ordered });
  channel.onclose = () => {
    tracePeer(peer, 'datachannel.close');
    if (state.peers.get(peer.id) !== peer) return;
    const hadProbe = clearStreamProbe(peer);
    peer.ready = false; peer.reason = '文件通道已断开';
    suspendReceivesForSignalRecovery(peer);
    schedulePeerTimeout(peer, 5000); renderPeers();
    if (hadProbe) renderRoomFiles();
  };
  channel.onerror = event => {
    tracePeer(peer, 'datachannel.error', { eventType: event?.type });
    if (state.peers.get(peer.id) !== peer) return;
    const hadProbe = clearStreamProbe(peer);
    peer.ready = false; peer.reason = '文件通道错误';
    suspendReceivesForSignalRecovery(peer);
    schedulePeerTimeout(peer, 5000); renderPeers();
    if (hadProbe) renderRoomFiles();
  };
  channel.onopen = async () => {
    tracePeer(peer, 'datachannel.open');
    void traceStats(peer, 'datachannel.open.stats');
    if (state.peers.get(peer.id) !== peer) return;
    if (peer.initialPathPolling) return;
    peer.initialPathPolling = true;
    try {
      for (let count = 0; count < 20 && channel.readyState === 'open' &&
           state.peers.get(peer.id) === peer; count += 1) {
        if (await verifyPeerPath(peer)) return;
        await new Promise(resolve => setTimeout(resolve, 600));
      }
      if (state.peers.get(peer.id) !== peer || peer.verified || channel.readyState !== 'open') return;
      peer.ready = false;
      if (peer.readyPathRetryable && peer.readyPathRechecks < READY_PATH_RECHECK_MAX &&
          peer.pc.connectionState === 'connected') {
        peer.reason = '正在检查 P2P 连接';
        schedulePeerTimeout(peer, READY_REANNOUNCE_DELAY_MS);
      } else {
        peer.reason = `拒绝传输：${peer.reason}`;
      }
      renderPeers();
    } finally {
      peer.initialPathPolling = false;
    }
  };
}

async function receiveChannel(peer, data) {
  if (typeof data !== 'string') {
    handleBinary(peer, data);
    return;
  }
  let msg;
  try { msg = JSON.parse(data); }
  catch { return; }
  // JSON syntax alone does not establish a valid P2P control envelope.
  if (!msg || typeof msg !== 'object' || Array.isArray(msg) ||
      typeof msg.kind !== 'string') return;
  tracePeer(peer, 'datachannel.receive', { message: msg });
  if (TRANSFER_CONTROLS.has(msg.kind)) countTransfer(peer, msg.kind + ':received');
  if (msg.kind === 'ready') {
    // A duplicate remote ready cannot override a revoked local transfer gate.
    // Previously-ready links must re-attest the CURRENT selected path.
    const needsRecoveryCheck = peer.readyAt !== null && !peer.ready;
    peer.remoteReady = true;
    peer.remoteHostPairVerified = msg.hostHostVerified === true;
    peer.ready = peer.verified && !needsRecoveryCheck;
    if (peer.ready) peer.readyAt ??= Date.now();
    tracePeer(peer, 'datachannel.ready.received', {
      localReadySent: peer.localReadySent, localRouteVerified: peer.verified,
      remoteHostPairVerified: peer.remoteHostPairVerified,
    });
    // A host/prflx exception requires this peer's ready. Re-check immediately
    // even if the regular onopen polling window has already elapsed.
    if (!peer.verified && peer.channel?.readyState === 'open') {
      void verifyPeerPath(peer);
    } else if (needsRecoveryCheck) {
      void restorePeerAfterTransientDisconnect(peer);
    } else if (msg.requestReciprocal === true && peer.localReadySent &&
               !peer.readyEchoAnswered) {
      // A peer may have missed our initial ready. Reply at most once, after
      // freshly checking our selected path; never echo an echo.
      peer.readyEchoAnswered = true;
      void reannounceVerifiedReady(peer, false);
    }
    if (peer.ready) {
      noteRecoveryPeerReady(peer);
      peer.reason = '文件直连就绪';
      clearTimeout(peer.connectTimer);
    }
    syncSharedOffers(peer);
    requestSharedOffers(peer);
    renderPeers();
    return;
  }
  if (!peer.ready) {
    if (msg.kind === 'file-list') {
      countTransfer(peer, 'catalog-ignored-unready');
      noteRecoveryCatalogBlocked(peer, msg, 'peer-unready');
    }
    if (msg.kind === 'file-drain-ack') noteDrainAckDisposition(peer, 'notReady');
    if (TRANSFER_CONTROLS.has(msg.kind)) countTransfer(peer, 'control-ignored-unready');
    return;
  }
  if (msg.kind === 'route-proof-request') {
    // Re-attest only the CURRENT selected host/host pair. The peer's earlier
    // ready message may predate ICE nomination; never echo cached approval.
    let hostHostVerified = false;
    try {
      const verdict = await inspectPeerPath(peer);
      hostHostVerified = verdict.allowed === true && verdict.hostHostVerified === true;
    } catch { /* A missing or unsafe selected path cannot be attested. */ }
    if (state.peers.get(peer.id) === peer && peer.ready) {
      sendPeer(peer, { kind: 'route-proof', hostHostVerified });
    }
  } else if (msg.kind === 'route-proof') {
    peer.remoteHostPairVerified = msg.hostHostVerified === true;
  } else if (msg.kind === 'qa-start') {
    // Only a locally armed QA page can react. This encrypted P2P control
    // carries no file selection, bytes, room credentials or signaling data.
    if (QA_MODE && msg.delayMs === QA_START_DELAY_MS) qaScheduleStart();
  } else if (msg.kind === 'file-list-request') {
    // The legacy first-ready request is replayed once. Subsequent requests
    // are permitted only with a strictly increasing per-peer recovery sequence.
    // Duplicate packets cannot repeatedly amplify catalog announcements.
    if (msg.refreshSeq !== undefined) {
      if (!Number.isSafeInteger(msg.refreshSeq) || msg.refreshSeq < 1 ||
          msg.refreshSeq <= peer.lastCatalogRefreshSeq) return;
      peer.lastCatalogRefreshSeq = msg.refreshSeq;
      countTransfer(peer, 'catalog-refresh-request:received');
    } else {
      if (peer.catalogReplayDone) return;
      peer.catalogReplayDone = true;
    }
    peer.syncedOffers.clear();
    syncSharedOffers(peer);
  } else if (msg.kind === 'file-drain-request') {
    // The request affects only sends to this peer. Ordered ACK is emitted
    // after the previous ordinary sender has unwound, never before its
    // final bytes. Do not abort a separately authorized QA disk stream.
    if (typeof msg.nonce !== 'string' || !/^[A-Za-z0-9_-]{1,128}$/.test(msg.nonce) ||
        [...peer.sending.values()].some(token => token.stream)) return;
    peer.sendDrainNonce = msg.nonce;
    for (const token of peer.sending.values()) token.cancel();
    finishSendDrain(peer);
  } else if (msg.kind === 'file-drain-ack') {
    const drain = peer.receiveDrain;
    if (!drain || drain.failed || !drain.nonce || msg.nonce !== drain.nonce) {
      noteDrainAckDisposition(peer, !drain ? 'noActiveDrain'
        : drain.deadlineExpired && drain.nonce && msg.nonce === drain.nonce
          ? 'deadlineExpired' : 'staleOrMismatched');
      return;
    }
    noteDrainAckDisposition(peer, 'accepted');
    clearTimeout(drain.timer);
    peer.receiveDrain = null;
    requestSharedOffers(peer, true);
  } else if (msg.kind === 'file-list') {
    if (peer.receiveDrain) {
      noteRecoveryCatalogBlocked(peer, msg, 'drain-pending');
      return;
    }
    if (typeof msg.offerId !== 'string' || !Array.isArray(msg.files) || msg.files.length > MAX_FILES ||
        msg.files.some(f => !f || typeof f !== 'object' || Array.isArray(f) ||
          typeof f.id !== 'string' || typeof f.name !== 'string' ||
          f.name.length > 255 || !Number.isSafeInteger(f.size) || f.size < 0) ||
        new Set(msg.files.map(f => f.id)).size !== msg.files.length) {
      noteRecoveryCatalogBlocked(peer, msg, 'invalid-catalog');
      return;
    }
    const key = `${peer.id}:${msg.offerId}`;
    if (state.offers.has(key)) {
      noteRecoveryCatalogBlocked(peer, msg, 'duplicate-catalog');
      return;
    }
    const offer = { peerId: peer.id, offerId: msg.offerId,
      resumeVersion: msg.resumeVersion === RESUME_VERSION && peer.channel?.ordered !== false ? RESUME_VERSION : 0,
      files: msg.files.map(f => ({ id: f.id, name: f.name, size: f.size, status: 'pending' })) };
    // An interrupted disk transfer needs a new explicit destination; don't
    // turn a reannounced offer into an automatic or Receive All Blob request.
    for (const file of offer.files) {
      const old = state.jobs.find(job => job.peerId === peer.id &&
        job.offerId === offer.offerId && job.fileId === file.id && job.name === file.name && job.size === file.size);
      if (old?.streamMode) file.status = old.streamSaved ? 'complete' : old.streamSession ? 'queued' : 'failed';
      else if (old?.url) file.status = 'complete';
      else if (old && !old.recovering && (old.cancelled || old.status.startsWith('失败') ||
          ['已取消','已撤回','发送设备已离线'].includes(old.status)))
        file.status = 'failed';
    }
    state.offers.set(key, offer);
    noteRecoveryCatalog(offer);
    renderRoomFiles();
    notify(`${peerDisplayName(peer)} 分享了 ${msg.files.length} 个文件`);
    // Only the original matching catalog on a verified, drained/new
    // channel may restore receive intent. A live page may retain a prefix;
    // a replacement tab never claims bytes it did not retain.
    tryResumeStream();
    restartHandoffReceives(offer);
  } else if (msg.kind === 'file-withdraw') {
    if (typeof msg.offerId === 'string' && typeof msg.fileId === 'string') {
      withdrawPeerFile(peer.id, msg.offerId, msg.fileId);
    }
  } else if (msg.kind === 'stream-hello') {
    // Only explicit QA-mode negotiation enables this sender experiment.
    // Legacy clients never receive unsolicited capability or framed bytes.
    if (QA_MODE && peer.verified && state.peers.get(peer.id) === peer &&
        peer.channel?.ordered === true && msg.version === STREAM_VERSION && !peer.streamVersion) {
      if (sendPeer(peer, { kind: 'stream-capability', version: STREAM_VERSION,
          chunkBytes: STREAM_CHUNK_BYTES, windowBytes: STREAM_WINDOW_BYTES,
          headerBytes: STREAM_HEADER_BYTES, resumeVersion:STREAM_RESUME_VERSION })) peer.streamVersion = STREAM_VERSION;
    }
  } else if (msg.kind === 'stream-capability') {
    if (QA_MODE && peer.streamHelloRequested && !peer.streamReceiveVersion && peer.verified &&
        peer.channel?.ordered === true && peer.channel.readyState === 'open' &&
        state.peers.get(peer.id) === peer && msg.version === STREAM_VERSION &&
        msg.chunkBytes === STREAM_CHUNK_BYTES && msg.windowBytes === STREAM_WINDOW_BYTES &&
        msg.headerBytes === STREAM_HEADER_BYTES) {
      clearStreamProbe(peer);
      peer.streamReceiveVersion = STREAM_VERSION;
      peer.streamResumeVersion = msg.resumeVersion === STREAM_RESUME_VERSION ? STREAM_RESUME_VERSION : 0;
      tryResumeStream();
      renderRoomFiles();
      notify('对端支持流式接收，可选择接收并保存');
    }
  } else if (['stream-request-ack', 'stream-prefix-progress', 'stream-start', 'stream-end', 'stream-error', 'stream-canceled'].includes(msg.kind)) {
    handleStreamReceiveControl(peer, msg);
  } else if (msg.kind === 'stream-request') {
    if (!QA_MODE || !peer.verified || peer.streamVersion !== STREAM_VERSION ||
        msg.version !== STREAM_VERSION || !validStreamAttempt(msg.attempt) ||
        msg.attempt <= peer.lastStreamAttempt || typeof msg.offerId !== 'string' ||
        typeof msg.fileId !== 'string') return;
    peer.lastStreamAttempt = msg.attempt;
    void startSendingFile(peer, msg);
  } else if (msg.kind === 'stream-credit' || msg.kind === 'stream-cancel') {
    const sending = peer.sending.get(msg.fileId);
    if (sending?.stream && sending.channel === peer.channel && sameStreamAttempt(msg, sending.stream)) {
      if (msg.kind === 'stream-cancel') sending.cancel();
      else if (!sending.stream.window.acknowledge(msg.written)) countTransfer(peer, 'stream-credit-rejected');
      else sending.stream.wake?.();
    }
  } else if (msg.kind === 'request-file') {
    void startSendingFile(peer, msg);
  } else if (state.active?.streamSession && state.active.peerId === peer.id &&
      ['file-request-ack','file-start','file-end','file-error','file-canceled'].includes(msg.kind)) {
    // Ordinary controls must not complete/cancel a negotiated stream.
    return;
  } else if (['file-request-ack','file-start','file-end','file-error','file-canceled'].includes(msg.kind) &&
      !matchesReceiveAttempt(state.active, peer, msg)) {
    return;
  } else if (msg.kind === 'file-request-ack') {
    const job = state.active;
    if (job && job.peerId === peer.id && job.offerId === msg.offerId &&
        job.fileId === msg.fileId && job.status === '等待发送端') {
      job.status = '发送端已响应，等待文件启动';
      armJobTimer(job, job.resumeAttempt ? RESUME_PREFIX_TIMEOUT_MS : 20000, '发送端已响应，但未开始发送');
      renderRoomFiles();
    }
  } else if (msg.kind === 'cancel-file') {
    const sending = peer.sending.get(msg.fileId);
    // A delayed legacy cancel must not stop a different streamed attempt.
    if (sending?.stream || (sending && (sending.resumeAttempt || msg.resumeAttempt) &&
        (sending.resumeAttempt !== msg.resumeAttempt || msg.resumeVersion !== RESUME_VERSION))) return;
    if (sending) sending.cancel();
    else sendPeer(peer, { kind: 'file-canceled', fileId: msg.fileId,
      ...(msg.resumeVersion === RESUME_VERSION ? {resumeVersion: RESUME_VERSION,
        resumeAttempt: msg.resumeAttempt, offerId: msg.offerId} : {}) });
  } else if (msg.kind === 'file-start') {
    const job = state.active;
    if (!job || job.peerId !== peer.id || job.fileId !== msg.fileId || job.offerId !== msg.offerId || msg.size !== job.size) {
      countTransfer(peer, 'start-ignored-mismatch');
      return;
    }
    // A file-start already in transit must not undo a user's cancellation.
    if (job.cancelled || !['等待发送端','发送端已响应，等待文件启动'].includes(job.status)) return;
    job.verification = null;
    const resume = job.resumeAttempt;
    if (resume && (!resume.requested || msg.offset !== resume.offset ||
        job.received !== resume.offset || msg.prefixSha256 !== resume.digest || !canRetainReceivePrefix(job))) {
      // Fail closed on a bad offset/proof. Do not admit further raw sends
      // on this channel until re-pairing establishes a fresh boundary.
      peer.receiveDrain = {failed:true};
      failActive('续传确认无效，请重新配对');
      return;
    }
    // Preserve the exact incremental state for the retained large prefix.
    // New receives initialize synchronously before any following raw frame.
    try {
      if (!resume) {
        job.received = 0; job.chunks = [];
        job.receiveHash = job.size > WEBCRYPTO_BLOB_LIMIT ? createIncrementalSha256() : null;
      }
    } catch (err) {
      failActive('文件校验初始化失败'); return;
    }
    if (resume) {
      job.resumedBytes = resume.offset;
      job.resumeCount = (job.resumeCount || 0) + 1;
      notify('正在从断点继续接收');
    }
    job.status = '传输中';
    resetReceiveRate(job);
    armJobTimer(job, TRANSFER_IDLE_MS, '传输停滞超时'); renderRoomFiles();
  } else if (msg.kind === 'file-end') {
    const job = state.active;
    if (!job || job.peerId !== peer.id || job.fileId !== msg.fileId ||
        job.offerId !== msg.offerId) {
      countTransfer(peer, 'end-ignored');
      return;
    }
    // The sender may have completed before it received cancel-file. With an
    // ordered DataChannel, file-end safely terminates that cancelled stream.
    if (job.cancelled) { finishJob('已取消'); return; }
    if (job.status !== '传输中') {
      countTransfer(peer, 'end-ignored');
      return;
    }
    if (job.received !== job.size) {
      countTransfer(peer, 'end-size-mismatch');
      failActive('文件大小不匹配'); return;
    }
    if (!isSha256Hex(msg.sha256)) {
      countTransfer(peer, 'end-invalid-digest');
      failActive('发送端缺少有效校验值，请双方刷新后重试'); return;
    }
    job.status = '校验中';
    const verification = {};
    job.verification = verification;
    // A retry can reuse the same job object before a previous digest settles.
    // Only the current verification may complete or fail that attempt.
    const isCurrentVerification = () => state.active === job &&
      job.verification === verification && job.status === '校验中' && !job.cancelled;
    armJobTimer(job, TRANSFER_IDLE_MS, '文件校验超时');
    renderRoomFiles();
    try {
      // Large files hash exactly the accepted binary buffers in arrival
      // order. Reject corrupt data before allocating the completed Blob.
      const large = job.size > WEBCRYPTO_BLOB_LIMIT;
      if (large && (!job.receiveHash || job.receiveHash.hex() !== msg.sha256)) {
        countTransfer(peer, 'end-checksum-mismatch');
        failActive('文件 SHA-256 校验失败，已丢弃数据'); return;
      }
      const blob = new Blob(job.chunks);
      // The Blob now owns the received contents; do not also retain chunks.
      job.chunks = [];
      if (blob.size !== job.size) {
        countTransfer(peer, 'end-size-mismatch');
        failActive('文件大小不匹配'); return;
      }
      const verified = large || await verifySha256(blob, msg.sha256, isCurrentVerification);
      if (!isCurrentVerification()) return;
      if (!verified) {
        countTransfer(peer, 'end-checksum-mismatch');
        failActive('文件 SHA-256 校验失败，已丢弃数据'); return;
      }
      job.url = URL.createObjectURL(blob);
      job.blob = blob;
      broadcastRoomHandoff();
      countTransfer(peer, 'end-verified');
      finishJob('校验通过，点击保存');
    } catch (err) {
      if (isCurrentVerification()) {
        countTransfer(peer, 'end-checksum-error');
        failActive(`文件校验失败：${err.message}`);
      }
    }
  } else if (msg.kind === 'file-canceled') {
    const job = state.active;
    if (job?.peerId === peer.id && job.fileId === msg.fileId && job.cancelled) {
      finishJob('已取消');
    }
  } else if (msg.kind === 'file-error') {
    const job = state.active;
    if (job?.peerId === peer.id && job.fileId === msg.fileId) {
      if (job.cancelled) finishJob('已取消');
      else if (msg.message === '传输停滞超时' && recoverStalledReceive(job, peer, 'sender')) return;
      else failActive(msg.message || '发送方读取失败');
    } else countTransfer(peer, 'error-ignored-mismatch');
  }
}
// Keep completed segments and a short tail in the same list so existing
// cancel, retry and teardown paths release both. Only copy the new tail.
// Blob storage still grows with file size until the download is cleared.
function appendLargeReceiveFrame(parts, data) {
  parts.push(data);
  const start = parts.length - RECEIVE_SEGMENT_FRAMES;
  if (start < 0 || !(parts[start] instanceof ArrayBuffer)) return;
  const segment = new Blob(parts.slice(start));
  parts.splice(start, RECEIVE_SEGMENT_FRAMES, segment);
}

function handleBinary(peer, data) {
  const job = state.active;
  if (job?.streamSession) {
    if (job.streamSession.peer === peer) handleStreamReceiveBinary(job, data);
    return;
  }
  if (!peer.ready || !job || job.peerId !== peer.id || job.status !== '传输中' || !(data instanceof ArrayBuffer)) {
    if (data instanceof ArrayBuffer) {
      const reason = !peer.ready ? 'not-ready' : !job ? 'no-active-job'
        : job.peerId !== peer.id ? 'different-peer' : 'not-receiving';
      countTransfer(peer, 'binary-ignored:' + reason);
      countTransfer(peer, 'binary-ignored');
    }
    return;
  }
  // Ordinary zero-byte files use file-start/file-end with no payload.
  // Empty frames are not progress: do not retain buffers or renew the idle timer.
  if (data.byteLength === 0) return;
  if (data.byteLength > CHUNK_SIZE || job.received + data.byteLength > job.size) { failActive('数据块超过允许大小'); return; }
  if (!job.cancelled) {
    if (job.size > WEBCRYPTO_BLOB_LIMIT) {
      try {
        if (!job.receiveHash) throw new Error('missing receive hash');
        job.receiveHash.update(new Uint8Array(data));
      } catch (err) {
        failActive('文件校验失败'); return;
      }
      try {
        appendLargeReceiveFrame(job.chunks, data);
      } catch {
        // Keep the ordered channel occupied until the old send terminates.
        cancelJob(job);
        showToast('无法缓存文件，已停止接收', 'error');
        return;
      }
    } else {
      job.chunks.push(data);
    }
  }
  if (QA_MODE && data.byteLength > 0) {
    if (job.wireFirstByteAt === undefined) job.wireFirstByteAt = Date.now();
    job.wireLastByteAt = Date.now();
  }
  job.received += data.byteLength;
  if (!job.cancelled && data.byteLength > 0) recordReceiveProgress(job);
  armJobTimer(job, TRANSFER_IDLE_MS, '传输停滞超时');
  renderReceiveProgress(job);
}

// During a transfer, a browser can briefly omit its selected ICE pair from
// getStats(). Pause all file bytes and re-check, but NEVER retry an explicit
// unsafe-route verdict or use a previous approval as permission to continue.
class StreamCapacityTimeout extends Error {
  constructor(kind) {
    super(kind === 'buffer' ? '等待网络缓冲区超时' :
      kind === 'credit-and-buffer' ? '等待接收端写入额度超时（网络缓冲区亦满）' : '等待接收端写入额度超时');
    this.kind = kind;
  }
}
class TransferPathCheckError extends Error {
  constructor(phase, code, settling) {
    super(`${phase}路径检查失败（${code}）`);
    this.settling = settling;
  }
}
async function requireTransferPath(peer, token, phase) {
  const transient = new Set(['pair-unavailable', 'stats-unavailable', 'stats-error']);
  const safeKinds = new Set(['mdns', 'hidden', 'redacted', 'private-ipv4']);
  let code = 'stats-error';
  let settling = false;
  let proofRequested = false;
  // Sample missing selection records and nominated host/host pairs still
  // settling sooner. Allow at most 2 s of scheduled waits per checkpoint;
  // every retry still requires a fresh approved pair. Failed, un-nominated
  // and otherwise explicitly unsuccessful pairs retain the ordinary limit.
  const quickRecheckDelays = [25, 75, 150, 250, 250, 250, 500, 500];
  let scheduledWaitMs = 0;
  for (let retry = 0; retry <= 8; retry += 1) {
    if (token.cancelled) return false;
    if (!peer.ready || peer.channel?.readyState !== 'open' ||
        peer.pc.connectionState !== 'connected' ||
        !['connected', 'completed'].includes(peer.pc.iceConnectionState)) {
      throw new Error('设备直连状态已改变，已停止发送');
    }
    let verdict;
    try { verdict = await inspectPeerPath(peer); }
    catch { verdict = { allowed: false, code: 'stats-error' }; }
    if (token.cancelled) return false;
    if (!peer.ready || peer.channel?.readyState !== 'open' ||
        peer.pc.connectionState !== 'connected' ||
        !['connected', 'completed'].includes(peer.pc.iceConnectionState)) {
      throw new Error('设备直连状态已改变，已停止发送');
    }
    if (verdict.allowed) {
      if (retry > 0) countTransfer(peer, 'route-check-recovered');
      return true;
    }
    code = verdict.code || 'stats-error';
    peer.lastRouteCheckCode = code;
    peer.lastRouteCheckEvidence = verdict.reflexiveEvidence || verdict.pairEvidence || null;
    // A selected host/prflx pair may be temporarily unverified while browser
    // stats settle or a reciprocal host/host attestation is being refreshed.
    // Recheck with bytes PAUSED; never treat an unsafe or unverified verdict
    // as permission to continue.
    const evidence = verdict.reflexiveEvidence;
    const safeReflexive = code === 'prflx-unverified' && evidence &&
      safeKinds.has(evidence.localAddressKind) && safeKinds.has(evidence.remoteAddressKind);
    if (safeReflexive && !proofRequested && !peer.remoteHostPairVerified) {
      proofRequested = sendPeer(peer, { kind: 'route-proof-request' });
    }
    const settlingAttestedPair = safeReflexive && evidence.pairState === 'in-progress' &&
      evidence.nominated === 'yes' && evidence.selectedByTransport &&
      evidence.remoteReady && evidence.remoteHostPairVerified && evidence.channelOpen &&
      ['mdns', 'hidden', 'redacted'].includes(evidence.localAddressKind) &&
      ['mdns', 'hidden', 'redacted'].includes(evidence.remoteAddressKind);
    settling = settlingAttestedPair;
    const missingSelection = code === 'pair-unavailable' &&
      ['selected-record-missing', 'selection-not-reported', 'selected-record-incomplete'].includes(verdict.pairEvidence?.kind);
    // Field report: a connected, previously verified channel's actual
    // selected, nominated host/host pair temporarily reports in-progress.
    // The route policy already checked the candidate types and addresses;
    // this branch changes retry timing only, never the approval verdict.
    const selectedPair = verdict.pairEvidence;
    const settlingHostPair = code === 'pair-unavailable' &&
      selectedPair?.kind === 'selected-pair-not-succeeded' &&
      selectedPair.selectedByTransport && selectedPair.nominated === 'yes' &&
      selectedPair.pairState === 'in-progress' &&
      verdict.localCandidateType === 'host' && verdict.remoteCandidateType === 'host' &&
      safeKinds.has(verdict.localAddressKind) && safeKinds.has(verdict.remoteAddressKind) &&
      peer.verified && peer.remoteReady && peer.localReadySent;
    const quickRecheck = missingSelection || settlingHostPair;
    const retryLimit = quickRecheck || settlingAttestedPair ? 8 : 2;
    if ((!transient.has(code) && !safeReflexive) || retry >= retryLimit || scheduledWaitMs >= 2000) break;
    const delay = Math.min(quickRecheck ? quickRecheckDelays[retry] : 250, 2000 - scheduledWaitMs);
    scheduledWaitMs += delay;
    peer.routeRecheckScheduledMs = (peer.routeRecheckScheduledMs || 0) + delay;
    countTransfer(peer, 'route-check-retried');
    await new Promise(resolve => setTimeout(resolve, delay));
  }
  countTransfer(peer, 'route-check-failed');
  peer.lastFailedPath = { attempt: peer.attempt, code,
    evidence: peer.lastRouteCheckEvidence || null };
  throw new TransferPathCheckError(phase, code, settling);
}

async function startSendingFile(peer, request) {
  const offer = state.outbound.get(request.offerId);
  const file = offer?.get(request.fileId);
  const stream = request.kind === 'stream-request';
  const channel = peer.channel;
  const resume = !stream && request.resumeVersion === RESUME_VERSION;
  const streamResume = stream && request.resumeVersion === STREAM_RESUME_VERSION;
  const resumeAttempt = resume ? request.resumeAttempt : null;
  const offsetStart = resume || streamResume ? request.offset : 0;
  const scope = { offerId: request.offerId, fileId: request.fileId, attempt: request.attempt };
  const sendControl = (kind, fields) => {
    if (stream && (state.peers.get(peer.id) !== peer || peer.channel !== channel)) return false;
    return sendPeer(peer, stream ? { kind: kind.replace('file-', 'stream-'),
      version: STREAM_VERSION, ...scope, ...fields } : { kind, ...fields,
      ...(resume ? {resumeVersion: RESUME_VERSION, resumeAttempt, offerId: request.offerId} : {}) });
  };
  tracePeer(peer, 'file.send.request', { request, fileName: file?.name,
    fileSize: file?.size });
  if (!file || !peer.ready) {
    countTransfer(peer, !file ? 'source-unavailable' : 'sender-not-ready');
    sendControl('file-error', { fileId: request.fileId, message: '原文件已不可用，请重新选择发送' });
    return;
  }
  if (!stream && (request.resumeVersion !== undefined || request.resumeAttempt !== undefined ||
      request.offset !== undefined || request.prefixSha256 !== undefined) &&
      (!resume || channel?.ordered === false || typeof resumeAttempt !== 'string' ||
       !/^[A-Za-z0-9_-]{1,128}$/.test(resumeAttempt) ||
       !validResumeOffset(offsetStart, file.size) || !isSha256Hex(request.prefixSha256))) {
    sendControl('file-error', {fileId: request.fileId, message:'续传确认无效，请重新配对'});
    return;
  }
  if (stream && (request.resumeVersion !== undefined || request.offset !== undefined ||
      request.prefixSha256 !== undefined || request.resumeAttempt !== undefined) &&
      (!streamResume || channel?.ordered !== true || request.resumeAttempt !== undefined ||
       !(offsetStart === 0 || validResumeOffset(offsetStart,file.size)) || !isSha256Hex(request.prefixSha256))) {
    sendControl('file-error', {fileId:request.fileId, message:'续传确认无效，请重新配对'});
    return;
  }
  // One outgoing file per ordered DataChannel. Ordinary frames have no
  // file identifier: a receiver that timed out can request another file
  // before the old sender unwinds, and overlapping raw frames are ambiguous.
  // Other peers and the opposite transfer direction remain independent.
  if (peer.sending.size || peer.sendDrainNonce) {
    countTransfer(peer, 'duplicate-request-ignored');
    sendControl('file-error', { fileId: request.fileId,
      message: '上一笔传输尚未结束，请稍后重试' });
    return;
  }
  const token = { cancelled: false, sentPayload: false, cancel() {
    this.cancelled = true;
    this.stream?.wake?.();
  }, channel, resumeAttempt,
    stream: stream ? { ...scope, window: createStreamSendWindow(file.size,offsetStart), wake:null,
      phase:'path-check', payloadSent:false, sourceReadBytes:0, maxReadBytes:0, capacityWaits:0,
      lastWaitKind:null, maxCapacityWaitMs:0, waitStartedAt:null, failureCode:null } : null };
  peer.sending.set(request.fileId, token);
  const isCurrentSend = () => !token.cancelled && state.peers.get(peer.id) === peer &&
    peer.ready && peer.channel === channel && channel?.readyState === 'open' &&
    peer.pc.connectionState === 'connected' &&
    ['connected', 'completed'].includes(peer.pc.iceConnectionState);
  // A slow receiver cannot cause unbounded reads or network buffering.
  // Wake on actual completed-write credit or low network buffer. Keep the
  // bounded poll fallback for a missed event, channel change or deadline.
  async function waitForStreamCapacity(bytes) {
    const tx = token.stream;
    let waited = false, startedWall = null;
    try {
      while (!token.cancelled && (tx.window.credit < bytes ||
          channel.bufferedAmount + bytes + STREAM_HEADER_BYTES > STREAM_WINDOW_BYTES)) {
        if (!isCurrentSend()) throw Error('设备直连状态已改变，已停止发送');
        const creditBlocked = tx.window.credit < bytes;
        const bufferBlocked = channel.bufferedAmount + bytes + STREAM_HEADER_BYTES > STREAM_WINDOW_BYTES;
        tx.lastWaitKind = creditBlocked && bufferBlocked ? 'credit-and-buffer' : creditBlocked ? 'credit' : 'buffer';
        if (!waited) {
          waited = true;
          tx.phase = 'capacity-wait';
          tx.capacityWaits += 1;
          tx.waitStartedAt = performance.now();
          startedWall = Date.now();
        }
        // Preserve the wall-clock bound after device sleep; the monotonic
        // clock also prevents a backwards wall-clock adjustment extending it.
        if (performance.now() - tx.waitStartedAt >= TRANSFER_IDLE_MS ||
            Date.now() - startedWall >= TRANSFER_IDLE_MS)
          throw new StreamCapacityTimeout(tx.lastWaitKind);
        await new Promise(resolve => {
          const wake = () => {
            clearTimeout(timer);
            channel.removeEventListener?.('bufferedamountlow', wake);
            if (tx.wake === wake) tx.wake = null;
            resolve();
          };
          const timer = setTimeout(wake, 45);
          tx.wake = wake;
          if (typeof channel.removeEventListener === 'function')
            channel.addEventListener?.('bufferedamountlow', wake);
        });
      }
      return waited;
    } finally {
      if (waited) {
        tx.maxCapacityWaitMs = Math.max(tx.maxCapacityWaitMs, Math.max(0,
          Math.round(performance.now()-tx.waitStartedAt),Date.now()-startedWall));
        tx.waitStartedAt = null;
      }
    }
  }
  const streamPhase = phase => { if (token.stream) token.stream.phase = phase; };
  const noteSourceRead = bytes => {
    if (!token.stream) return;
    token.stream.sourceReadBytes += bytes;
    token.stream.maxReadBytes = Math.max(token.stream.maxReadBytes,bytes);
  };
  // Confirm that the sender received the request before checking browser
  // stats or reading the file; this separates signaling from sender stalls.
  if (!sendControl('file-request-ack', { offerId: request.offerId, fileId: request.fileId })) {
    peer.sending.delete(request.fileId);
    return;
  }
  try {
    // For large files hash exactly the same chunks that are sent, rather
    // than rereading the entire source after the last chunk. Small files
    // keep the fast native WebCrypto path.
    const incremental = stream || file.size > WEBCRYPTO_BLOB_LIMIT ? createIncrementalSha256() : null;
    if (state.peers.get(peer.id) !== peer) return;
    if (!await requireTransferPath(peer, token, '文件启动前')) {
      sendControl('file-canceled', { fileId: request.fileId });
      return;
    }
    if (resume || streamResume) {
      // Verify the actual retained prefix against the original source,
      // using bounded local reads. For a large file also seed the full
      // incremental hash, so file-end still covers every byte.
      // One incremental state is sufficient for both the prefix proof and
      // final full-file hash. Snapshot without finalizing, including on the
      // ordinary large-file path that previously hashed each prefix twice.
      streamPhase('prefix-scan');
      const prefix = incremental || createIncrementalSha256();
      const reportPrefix = streamResume && request.prefixProgress === 1 &&
        offsetStart >= STREAM_PREFIX_PROGRESS_MIN_BYTES;
      let reported = 0, reportAt = -Infinity;
      for (let pos = 0; pos < offsetStart; pos += ORDINARY_READ_BATCH_BYTES) {
        if (!isCurrentSend()) throw Error('设备直连状态已改变，已停止发送');
        const end = Math.min(offsetStart, pos + ORDINARY_READ_BATCH_BYTES);
        const bytes = await file.slice(pos, end).arrayBuffer();
        if (!isCurrentSend() || state.outbound.get(request.offerId)?.get(request.fileId) !== file)
          throw Error('设备直连状态已改变，已停止发送');
        if (bytes.byteLength !== end - pos) throw Error('文件数据块大小不匹配');
        noteSourceRead(bytes.byteLength);
        const view = new Uint8Array(bytes);
        prefix.update(view);
        if (reportPrefix && end - reported >= STREAM_PREFIX_PROGRESS_STEP_BYTES &&
            performance.now() - reportAt >= STREAM_PREFIX_PROGRESS_INTERVAL_MS && end < offsetStart) {
          if (!sendControl('file-prefix-progress', {scannedBytes:end}))
            throw Error('设备连接断开');
          reported = end;
          reportAt = performance.now();
        }
      }
      if ((incremental ? snapshotSha256Hex(prefix) : prefix.hex()) !== request.prefixSha256) throw Error('已接收数据与原文件不一致，请手动重试');
      if (!isCurrentSend() || state.outbound.get(request.offerId)?.get(request.fileId) !== file)
        throw Error('设备直连状态已改变，已停止发送');
      streamPhase('path-check');
      if (!await requireTransferPath(peer, token, '文件启动前')) {
        sendControl('file-canceled', {fileId:request.fileId});
        return;
      }
    }
    streamPhase('start');
    if (!sendControl('file-start', { offerId: request.offerId, fileId: request.fileId, size: file.size,
        ...(resume || streamResume ? {offset:offsetStart,prefixSha256:request.prefixSha256} : {}),
        ...(streamResume ? {resumeVersion:STREAM_RESUME_VERSION} : {}) })) throw new Error('设备连接断开');
    let readBatch = null, streamReadStart = 0;
    for (let offset = offsetStart, block = 0; offset < file.size; offset += CHUNK_SIZE, block += 1) {
      if (token.cancelled) break;
      const length = Math.min(CHUNK_SIZE, file.size - offset);
      const batchStart = block % PATH_CHECK_CHUNKS === 0;
      const waited = stream && await waitForStreamCapacity(length);
      if (token.cancelled) break;
      if (batchStart || waited) {
        streamPhase('path-check');
        if (!await requireTransferPath(peer, token, '传输途中')) break;
      }
      if (!isCurrentSend()) throw Error('设备直连状态已改变，已停止发送');
      let chunk;
      if (stream) {
        if (!readBatch || offset >= streamReadStart + readBatch.byteLength || batchStart) {
          // Batch only already-granted credit, and never read ahead of the
          // next mandatory path check. Keep at most 256 KiB of source data.
          readBatch = null;
          streamReadStart = offset;
          const remainingInInterval = (PATH_CHECK_CHUNKS - block % PATH_CHECK_CHUNKS) * CHUNK_SIZE;
          const end = offset + Math.min(file.size - offset, remainingInInterval, token.stream.window.credit);
          streamPhase('source-read');
          readBatch = await file.slice(offset, end).arrayBuffer();
          if (token.cancelled) break;
          if (!isCurrentSend()) throw Error('设备直连状态已改变，已停止发送');
          if (readBatch.byteLength !== end - offset) throw Error('文件数据块大小不匹配');
          noteSourceRead(readBatch.byteLength);
        }
        const start = offset - streamReadStart;
        chunk = start === 0 && length === readBatch.byteLength
          ? readBatch : readBatch.slice(start, start + length);
      } else {
        // Do not prefetch the next batch before its fresh path approval.
        // Keep only one bounded read buffer, including a partial final batch.
        if (batchStart) {
          readBatch = null;
          const end = Math.min(file.size, offset + ORDINARY_READ_BATCH_BYTES);
          readBatch = await file.slice(offset, end).arrayBuffer();
          if (token.cancelled) break;
          if (!isCurrentSend()) throw Error('设备直连状态已改变，已停止发送');
          if (readBatch.byteLength !== end - offset) throw Error('文件数据块大小不匹配');
        }
        const start = (offset - offsetStart) % ORDINARY_READ_BATCH_BYTES;
        chunk = start === 0 && length === readBatch.byteLength
          ? readBatch : readBatch.slice(start, start + length);
      }
      if (stream) {
        // Other control packets may have used buffer space while reading.
        if (await waitForStreamCapacity(length)) {
          streamPhase('path-check');
          if (!await requireTransferPath(peer, token, '传输途中')) break;
        }
      }
      let bufferWaitDeadline = null;
      while (!stream && channel.bufferedAmount + length > ORDINARY_SEND_BUFFER_MAX && !token.cancelled) {
        if (!isCurrentSend()) throw new Error('设备直连状态已改变，已停止发送');
        // A connected channel can remain full indefinitely. Bound the time
        // waiting for the next frame's headroom, just like other stalls.
        bufferWaitDeadline ??= performance.now() + TRANSFER_IDLE_MS;
        if (performance.now() >= bufferWaitDeadline) throw new Error('传输停滞超时');
        // Refill promptly on the native low-water event instead of always
        // sleeping 45 ms. The bounded fallback also covers missed events,
        // cancellation and browsers which do not expose EventTarget here.
        await new Promise(resolve => {
          const wake = () => {
            clearTimeout(timer);
            channel.removeEventListener?.('bufferedamountlow', wake);
            resolve();
          };
          const timer = setTimeout(wake, 45);
          if (typeof channel.removeEventListener === 'function')
            channel.addEventListener?.('bufferedamountlow', wake);
        });
      }
      if (token.cancelled) break;
      if (!isCurrentSend()) throw new Error('设备直连状态已改变，已停止发送');
      if (chunk.byteLength !== Math.min(CHUNK_SIZE, file.size - offset)) throw new Error('文件数据块大小不匹配');
      if (incremental) incremental.update(new Uint8Array(chunk));
      if (stream) {
        streamPhase('sending');
        const frame = encodeStreamFrame(request.attempt, chunk);
        token.stream.window.recordSent(chunk.byteLength);
        channel.send(frame);
        token.stream.payloadSent = true;
      } else {
        peer.channel.send(chunk);
        token.sentPayload = true;
      }
    }
    if (token.cancelled) {
      streamPhase('cancelled');
      sendControl('file-canceled', { fileId: request.fileId });
    } else {
      streamPhase('ending');
      // The digest stays on the P2P channel; never sent to the public signalling server.
      const sha256 = incremental ? incremental.hex() : await sha256Hex(file, isCurrentSend);
      if (token.cancelled) sendControl('file-canceled', { fileId: request.fileId });
      else {
        if (!isCurrentSend()) throw new Error('设备直连状态已改变，已停止发送');
        const ended = sendControl('file-end', { offerId: request.offerId, fileId: request.fileId, sha256 });
        if (stream && !ended) throw Error('设备连接断开');
        streamPhase('end-sent');
      }
    }
  } catch (err) {
    // Only local typed transient failures can request a verified restart.
    // A prefix mismatch, unsafe path or read error is never retryable.
    const retryCode = stream && token.stream.payloadSent ?
      err instanceof StreamCapacityTimeout ? 'capacity-timeout' :
      err instanceof TransferPathCheckError && err.settling ? 'path-settling' : null : null;
    if (token.stream) {
      token.stream.failureCode = token.cancelled ? null : retryCode ||
        (err instanceof StreamCapacityTimeout ? 'capacity-timeout' :
         err instanceof TransferPathCheckError ? 'path-check-failed' :
         token.stream.phase === 'source-read' || token.stream.phase === 'prefix-scan' ? 'source-read-or-prefix' :
         !isCurrentSend() ? 'transport-interrupted' : 'send-error');
      streamPhase(token.cancelled ? 'cancelled' : 'failed');
    }
    if (state.peers.get(peer.id) !== peer) return;
    if (token.cancelled) sendControl('file-canceled', { fileId: request.fileId });
    else if (!(err instanceof TransferPathCheckError && err.settling &&
      token.sentPayload && recoverSendAfterPathSettling(peer, channel, token))) {
      countTransfer(peer, 'sender-failed');
      sendControl('file-error', { fileId: request.fileId, message: String(err.message).slice(0, 160),
        ...(retryCode ? {retryCode} : {}) });
    }
  } finally {
    if (token.stream) {
      if (token.cancelled) streamPhase('cancelled');
      peer.lastStreamSend = streamSendSnapshot(peer);
    }
    peer.sending.delete(request.fileId);
    finishSendDrain(peer);
  }
}

// An attested, selected, masked pair may stay in-progress beyond the
// short recheck window. Never treat that verdict as allowed. Give this
// peer's ordinary transfers the existing bounded, freshly verified
// reconnection path instead of issuing a terminal file error over the old
// channel. Raw binary frames have no attempt ID; don't reuse that channel.
function recoverSendAfterPathSettling(peer, channel, token) {
  return !token.stream && !token.cancelled &&
    replaceOrdinaryChannel(peer, channel, 'route-check-reconnect');
}

function replaceOrdinaryChannel(peer, channel, event) {
  if (state.peers.get(peer.id) !== peer ||
      state.leaving || !peer.ready || !peer.verified || !peer.localReadySent ||
      !peer.remoteReady || peer.readyAt == null || peer.channel !== channel ||
      channel?.ordered !== true || channel.readyState !== 'open' ||
      state.ws?.readyState !== WebSocket.OPEN ||
      !Number.isInteger(peer.attempt) || peer.attempt < 1 || peer.attempt >= PEER_MAX_ATTEMPTS ||
      (state.active?.peerId === peer.id && state.active.streamMode)) return false;
  try { channel.close(); } catch { return false; }
  countTransfer(peer, event);
  // onclose runs asynchronously. Stop immediately so no send or new job
  // enters the closing channel; the peer's onclose also retains its prefix.
  peer.ready = false;
  peer.reason = '正在恢复直连';
  suspendReceivesForSignalRecovery(peer);
  schedulePeerTimeout(peer, 5000);
  renderPeers();
  return true;
}

function finishSendDrain(peer) {
  if (!peer.sendDrainNonce || peer.sending.size ||
      state.peers.get(peer.id) !== peer || !peer.ready) return;
  if (sendPeer(peer, { kind: 'file-drain-ack', nonce: peer.sendDrainNonce })) peer.sendDrainNonce = null;
}

// QA-only direct-to-file receive. A selected handle may be delegated once
// to the current owner; no persistence, snapshot or writable transfer.
// The ordinary Receive / Receive All path stays unchanged.
let streamPickerPending = false;
let streamPickerRevision = 0;
let streamPickerLifecycle = 0;
let streamWriterSession = null;
let lastStreamOpenFailure = null;
const streamOrdinaryRetryOrigins = new WeakMap();
const STREAM_PROBE_WAIT_MS = 5000;
function streamPeer(offer) {
  const peer = offer && state.peers.get(offer.peerId);
  return QA_MODE && !mirroredRoom && !state.leaving && peer?.ready && peer.verified && !peer.receiveDrain &&
    peer.channel?.ordered === true && peer.channel.readyState === 'open' ? peer : null;
}
function streamUiPeer(offer) {
  if (!mirroredRoom) return streamPeer(offer);
  const peer = offer && state.peers.get(offer.peerId);
  return QA_MODE && !mirroredRoom.stale && !mirroredRoom.streamOwnerChanging &&
    state.generation && mirroredRoom.view?.streamDelegation &&
    peer?.ready && peer.streamChannelId ? peer : null;
}
function clearStreamProbe(peer) {
  const probe = peer.streamProbe;
  if (probe?.timer != null) clearTimeout(probe.timer);
  peer.streamProbe = null;
  return Boolean(probe);
}
function streamProbePhase(peer) {
  return mirroredRoom ? peer?.streamProbePhase : peer?.streamProbe?.phase;
}
function addStreamProbeButton(actions, offer, peer) {
  const phase = streamProbePhase(peer);
  const label = phase === 'checking' ? tr('检测中…', 'Checking…') :
    phase === 'unconfirmed' ? tr('重新检测', 'Check again') : uiText('检测流式支持');
  const button = addButton(actions,label,()=>detectStreamCapability(offer),'secondary small-button');
  button.disabled = phase === 'checking';
}
function detectStreamCapability(offer) {
  if (typeof window.showSaveFilePicker !== 'function') return;
  if (mirroredRoom) {
    const peer = streamUiPeer(offer);
    if (peer && streamProbePhase(peer) !== 'checking' && !peer.streamReceiveVersion) {
      sendMirrorAction({kind:'stream-detect', ownerTabId:mirroredRoom.transportTabId,
        peerId:offer.peerId,offerId:offer.offerId,streamChannelId:peer.streamChannelId});
    }
    return;
  }
  const peer = streamPeer(offer);
  if (!peer || peer.streamReceiveVersion || streamProbePhase(peer) === 'checking' ||
      state.offers.get(`${offer.peerId}:${offer.offerId}`) !== offer) return;
  const previousRequest = peer.streamHelloRequested;
  const probe = {phase:'checking', timer:null};
  const channel = peer.channel;
  peer.streamProbe = probe;
  peer.streamHelloRequested = true;
  if (!sendPeer(peer, {kind:'stream-hello', version:STREAM_VERSION})) {
    peer.streamHelloRequested = previousRequest;
    probe.phase = 'unconfirmed';
  } else if (peer.streamProbe === probe) {
    probe.timer = setTimeout(() => {
      if (peer.streamProbe !== probe) return;
      probe.timer = null;
      if (streamPeer(offer) !== peer || peer.channel !== channel || peer.streamReceiveVersion) {
        clearStreamProbe(peer);
        renderRoomFiles();
        return;
      }
      // A missed reply does not prove the peer lacks support. Retain the
      // outstanding hello flag so a valid late reply on this channel wins.
      probe.phase = 'unconfirmed';
      renderRoomFiles();
    },STREAM_PROBE_WAIT_MS);
  }
  renderRoomFiles();
}
function streamTarget(offer, file) {
  const peer = streamPeer(offer);
  if (!peer || peer.streamReceiveVersion !== STREAM_VERSION || streamWriterSession || state.active || state.queue.length ||
      state.offers.get(`${offer.peerId}:${offer.offerId}`) !== offer ||
      !offer.files.includes(file) || !Number.isSafeInteger(file.size) || file.size < 0) return null;
  const old = state.jobs.find(job => job.peerId === offer.peerId &&
    job.offerId === offer.offerId && job.fileId === file.id);
  if (old && (!old.streamMode || old.streamSaved || old.streamSession || old.name !== file.name ||
      old.size !== file.size)) return null;
  if (!old && file.status !== 'pending') return null;
  return {peer, old};
}
// Mirrors replace their view objects every snapshot. Compare stable
// file/owner/channel metadata rather than holding a stale object reference.
function mirrorStreamTicket(offer, file) {
  const mirror = mirroredRoom, peer = streamUiPeer(offer);
  if (!mirror || !peer || peer.streamReceiveVersion !== STREAM_VERSION ||
      !mirror.transportTabId || !Number.isSafeInteger(mirror.view?.streamPickerRevision) ||
      mirror.view.streamPickerBusy || state.active || state.queue.length ||
      !Number.isSafeInteger(file.size) || file.size < 0) return null;
  const liveOffer = state.offers.get(`${offer.peerId}:${offer.offerId}`);
  const liveFile = liveOffer?.files.find(f=>f.id===file.id && f.name===file.name && f.size===file.size);
  if (!liveFile) return null;
  const old = state.jobs.find(j=>j.peerId===offer.peerId && j.offerId===offer.offerId && j.fileId===file.id);
  if (old ? (!old.streamMode || old.streamSaved || old.name!==file.name || old.size!==file.size ||
      (!old.cancelled && !old.status.startsWith('失败'))) : liveFile.status!=='pending') return null;
  return {code:state.code, ownerTabId:mirror.transportTabId, revision:mirror.view.streamPickerRevision,
    channelId:peer.streamChannelId, exitRevision:readRoomExitRevision(state.code),
    peerId:offer.peerId,offerId:offer.offerId,fileId:file.id,name:file.name,size:file.size};
}
function streamPickerDisabled(offer,file) {
  return streamPickerPending || !(mirroredRoom ? mirrorStreamTicket(offer,file) : streamTarget(offer,file));
}
function setStreamPickerPending(value) {
  streamPickerPending = value;
  if (value && !mirroredRoom) { streamPickerRevision++; lastStreamOpenFailure = null; }
  renderRoomFiles();
  broadcastRoomView();
}
// Use the same fixed error taxonomy for opening, writing and committing.
// Unknown exceptions are deliberately generic: browsers do not always
// distinguish quota, OS errors and permission revocation.
function streamStorageMessage(code, stage) {
  return ({
    'storage-quota':'存储空间或浏览器配额不足，请检查可用空间或更换保存位置。',
    'storage-permission':'目标文件写入权限不足，请重新选择保存位置',
    'storage-missing':'目标文件已不可用，请重新选择保存位置',
    'storage-locked':'目标文件不可修改或被占用，请重新选择保存位置',
    'storage-aborted':'目标文件写入被浏览器中止，请重新选择保存位置',
  })[code] || (stage === 'open' ? '无法打开流式保存文件，请检查保存位置后重试' :
    stage === 'commit' ? '文件提交失败，请检查目标文件后重试' : '无法写入所选文件，请检查保存位置或重新选择。');
}
function streamLocalFailureMessage(failure) {
  if (!failure) return null;
  if (failure.stage === 'write' || failure.stage === 'commit') return streamStorageMessage(failure.code,failure.stage);
  return failure.code === 'checksum-or-size' ? '文件 SHA-256 或大小校验失败' :
    failure.code === 'invalid-frame' ? '流式数据块或写入额度无效' : '流式写入失败';
}
async function openStreamWriter(handle, offer, file, current) {
  let writable;
  try {
    if (!current()) return false;
    writable = await handle.createWritable({keepExistingData:false, mode:'exclusive'});
    if (current() && startStreamReceive(offer,file,writable)) return true;
  } catch (err) {
    if (!writable) {
      if (current()) {
        const code = streamStorageErrorCode(err);
        lastStreamOpenFailure = {stage:'open',code};
        notify(streamStorageMessage(code,'open'), 'error');
      }
      return false;
    }
  }
  if (writable) {
    try { await writable.abort(); }
    catch (err) {
      lastStreamOpenFailure = {stage:'cleanup',code:streamStorageErrorCode(err)};
      notify('无法确认未完成的数据已清除，请先检查目标文件。', 'error'); return false;
    }
  }
  notify('文件来源或接收队列已改变，请重新选择', 'error');
  return false;
}
async function chooseStreamFile(offer, file) {
  if (streamPickerDisabled(offer,file) || typeof window.showSaveFilePicker !== 'function') return;
  const mirror = mirroredRoom;
  const ticket = mirror ? mirrorStreamTicket(offer,file) : null;
  const target = mirror ? null : streamTarget(offer,file);
  const room = state.code, exitRevision = readRoomExitRevision(room), lifecycle = streamPickerLifecycle;
  setStreamPickerPending(true);
  try {
    // Native picker runs in the initiating click (including a mirror tab).
    const suggestedName = file.name.replace(/[<>:"/\\|?*\x00-\x1f]/g,'_').replace(/[. ]+$/,'') || 'received-file';
    const handle = await window.showSaveFilePicker({suggestedName});
    const current = () => streamPickerLifecycle === lifecycle && state.code === room &&
      readRoomExitRevision(room) === exitRevision && mirroredRoom === mirror;
    if (!current()) return;
    if (mirror) {
      const fresh = mirrorStreamTicket(offer,file);
      if (!fresh || Object.keys(ticket).some(key=>ticket[key]!==fresh[key])) {
        notify('文件来源或接收队列已改变，请重新选择', 'error'); return;
      }
      if (!handle || handle.kind !== 'file') throw Error('invalid file handle');
      // A one-shot same-origin structured clone, not a snapshot, IndexedDB
      // entry or a network message. Only the addressed owner subscribes.
      const channel = new BroadcastChannel(streamSaveChannelName(ticket.code,ticket.ownerTabId));
      try { channel.postMessage({kind:'stream-save',...ticket,handle}); }
      finally { channel.close(); }
      notify('已发送保存请求，请查看接收状态');
    } else {
      await openStreamWriter(handle,offer,file,()=>current() && streamTarget(offer,file)?.peer===target.peer);
    }
  } catch (err) {
    if (err?.name !== 'AbortError') notify('无法传递或打开保存授权，请重新选择保存位置', 'error');
  } finally {
    setStreamPickerPending(false);
  }
}
async function acceptDelegatedStreamSave(owner, message) {
  if (!QA_MODE || mirroredRoom || !message || message.kind !== 'stream-save' ||
      ownerRoomChannel !== owner || message.ownerTabId !== localRoomTabId ||
      message.code !== state.code || owner.code !== state.code) return;
  const offer = state.offers.get(`${message.peerId}:${message.offerId}`);
  const file = offer?.files.find(f=>f.id===message.fileId && f.name===message.name && f.size===message.size);
  const target = file && streamTarget(offer,file);
  const handle = message.handle;
  if (!target || streamPickerPending || message.revision !== streamPickerRevision ||
      target.peer.streamChannelId !== message.channelId ||
      message.exitRevision !== readRoomExitRevision(owner.code) ||
      !handle || handle.kind !== 'file' || typeof handle.queryPermission !== 'function' ||
      typeof handle.createWritable !== 'function') {
    notify('保存请求已失效，请重新选择保存位置', 'error');
    broadcastRoomView(); return;
  }
  // Consume the revision before any await. Competing tabs and replays
  // cannot open a second writer from the same snapshot.
  const lifecycle = streamPickerLifecycle;
  setStreamPickerPending(true);
  const current = () => ownerRoomChannel===owner && streamPickerLifecycle===lifecycle &&
    readRoomExitRevision(owner.code)===message.exitRevision &&
    streamTarget(offer,file)?.peer===target.peer && target.peer.streamChannelId===message.channelId;
  try {
    // Never request permission from a background tab, and never silently
    // use a different save mode. The initiating tab supplied the grant.
    if (await handle.queryPermission({mode:'readwrite'}) !== 'granted') {
      if (current()) {
        lastStreamOpenFailure = {stage:'permission',code:'storage-permission'};
        notify('当前浏览器未授予跨标签写入权限，请重新选择或在传输标签页接收', 'error');
      }
      return;
    }
    if (!current()) { notify('保存请求已失效，请重新选择保存位置', 'error'); return; }
    await openStreamWriter(handle,offer,file,current);
  } catch (err) {
    if (current()) {
      lastStreamOpenFailure = {stage:'permission',code:streamStorageErrorCode(err)};
      notify('无法验证跨标签写入权限，请重新选择保存位置', 'error');
    }
  } finally {
    setStreamPickerPending(false);
  }
}
function streamControl(session, kind, fields = {}) {
  return state.peers.get(session.peer.id) === session.peer &&
    session.peer.channel === session.channel &&
    sendPeer(session.peer, {kind, version:STREAM_VERSION, ...session.scope, ...fields});
}
function noteStreamStall(s, origin, kind) {
  const {accepted,written,pendingBytes} = s.receiver.stats;
  const evidence = {origin,kind,acceptedBytes:accepted,writtenBytes:written,pendingBytes};
  if (['terminal-barrier','abort-pending','commit-pending'].includes(kind)) {
    s.lastCleanupWait = evidence;
  } else s.lastStall = evidence;
}
function streamReceiveStallKind(job,s) {
  if (s.stopStatus && !s.terminal) return 'terminal-barrier';
  if (s.receiver.phase === 'committing') return 'commit-pending';
  if (s.receiver.phase === 'aborting') return 'abort-pending';
  if (s.receiver.stats.pendingBytes > 0) return 'writer-pending';
  if (!s.started) return 'awaiting-start';
  return s.receiver.stats.written === job.size ? 'awaiting-end' : 'transport-idle';
}
function recoverStalledStream(job, origin, kind) {
  const s = job.streamSession, peer = s?.peer;
  if (!s || state.active !== job || s.stopStatus || s.terminal || !s.started ||
      !s.resumeSupported || s.receiver.phase !== 'receiving' || s.receiver.stats.pendingBytes !== 0 ||
      job.recovering || s.resumePending || state.leaving ||
      (job.peerRecoveryCount || 0) >= PEER_RECEIVE_RECOVERY_MAX ||
      state.peers.get(peer.id) !== peer || peer.channel !== s.channel ||
      !peer.ready || !peer.verified || !peer.localReadySent || !peer.remoteReady || peer.readyAt == null ||
      peer.receiveDrain || peer.sending.size || s.channel?.ordered !== true || s.channel.readyState !== 'open' ||
      state.ws?.readyState !== WebSocket.OPEN ||
      !Number.isInteger(peer.attempt) || peer.attempt < 1 || peer.attempt >= PEER_MAX_ATTEMPTS ||
      peer.pc.connectionState !== 'connected' || !['connected','completed'].includes(peer.pc.iceConnectionState)) return false;
  // No local writes are stuck and no opposite-direction job is interrupted.
  // Retire the old channel; all resumed bytes require fresh route approval,
  // a matching catalog, prefix digest and the original authorized writer.
  job.lastStallOrigin = origin;
  job.stallRecoveryCount = (job.stallRecoveryCount || 0) + 1;
  countTransfer(peer,'stream-stall-reconnect');
  peer.ready = false;
  peer.reason = '正在恢复直连';
  suspendReceivesForSignalRecovery(peer);
  if (state.peers.get(peer.id) === peer && job.recovering) schedulePeerTimeout(peer,5000);
  renderPeers();
  return true;
}
function armStreamReceiveTimer(job, delay = TRANSFER_IDLE_MS) {
  const s = job.streamSession;
  if (!s || state.active !== job) return;
  clearTimeout(job.timer);
  job.timer = setTimeout(() => {
    if (state.active !== job || job.streamSession !== s) return;
    job.timer = null;
    const kind = streamReceiveStallKind(job,s);
    noteStreamStall(s,'receiver',kind);
    if (!s.terminal) {
      if (!s.stopStatus) {
        if (['transport-idle','awaiting-end'].includes(kind) && recoverStalledStream(job,'receiver',kind)) return;
        // Local writer stalls and ineligible transports are not solved by
        // reconnecting. Request an ordered terminal and try native abort.
        stopStreamReceive(job,kind === 'writer-pending' ? '失败：流式写入超时' :
          '失败：流式传输超时，请重新连接设备');
        return;
      }
      // No terminal barrier even after cancel: never feed late framed bytes
      // into a subsequent ordinary receive.
      s.terminal = true;
      if (state.peers.get(s.peer.id) === s.peer) dropPeer(s.peer.id, s.peer.generation);
      stopStreamReceive(job, s.stopStatus, true);
    } else if (s.receiver.phase === 'committing' || s.receiver.phase === 'aborting') {
      job.status = '文件提交或清理结果尚未确认';
      renderRoomFiles();
    } else stopStreamReceive(job, '失败：流式写入超时', true);
  }, delay);
}
function finishStreamReceive(job) {
  const s = job.streamSession;
  if (!s?.terminal || !s.done) return;
  clearTimeout(job.timer);
  job.timer = null;
  job.streamSession = null;
  job.recovering = false;
  // A native close already in progress can succeed even after cancellation.
  job.streamSaved = s.done.status === 'saved';
  job.streamMetrics = streamOutcomeSnapshot(s);
  job.cancelled = s.done.status === 'cancelled' && s.stopStatus === '已取消' &&
    s.done.cleanupState === 'confirmed';
  const cause = s.done.failure;
  // Cancellation during a native close does not change the actual close
  // result: surface a commit failure, or success if close really succeeded.
  const actualFailure = streamLocalFailureMessage(cause);
  job.status = job.streamSaved ? '校验通过，已保存到设备' :
    s.done.cleanupState === 'unconfirmed' ? '失败：无法确认未完成的数据已清除，请先检查目标文件。' :
    actualFailure ? '失败：'+actualFailure : s.stopStatus || '失败：流式写入失败';
  if (job.streamSaved) job.received = job.size;
  if (!state.jobs.includes(job)) return;
  const offer = state.offers.get(`${job.peerId}:${job.offerId}`);
  const file = offer?.files.find(f => f.id === job.fileId && f.name === job.name && f.size === job.size);
  if (file) file.status = job.streamSaved ? 'complete' : 'failed';
  const wasActive = state.active === job;
  if (wasActive) state.active = null;
  renderRoomFiles();
  broadcastRoomView();
  if (wasActive && !state.leaving) queueMicrotask(startNext);
}
function stopStreamReceive(job, status, terminal = false) {
  const s = job?.streamSession;
  if (!s) return;
  if (terminal || state.peers.get(s.peer.id) !== s.peer ||
      s.peer.channel !== s.channel || s.channel.readyState === 'closed') s.terminal = true;
  s.stopStatus ??= status;
  if (job.recovering || s.resumePending) {
    clearTimeout(job.timer);
    job.timer = null;
  }
  job.recovering = false;
  s.checkpoint = s.resumePending = null;
  if (!s.terminal && !s.cancelSent) {
    s.cancelSent = true;
    streamControl(s, 'stream-cancel');
  }
  if (!s.done) {
    job.status = s.receiver.phase === 'committing' ? '正在提交文件' : '正在终止流式接收';
    void s.receiver.cancel();
  }
  if (state.active === job && !job.timer) armStreamReceiveTimer(job);
  finishStreamReceive(job);
  if (state.jobs.includes(job)) renderRoomFiles();
}
function startStreamReceive(offer, file, writable) {
  const target = streamTarget(offer, file);
  if (!target) return false;
  const {peer, old} = target;
  const attempt = (peer.nextReceiveAttempt || 0) + 1;
  if (!validStreamAttempt(attempt)) return false;
  const job = old || {peerId:peer.id, offerId:offer.offerId, fileId:file.id,
    name:file.name, size:file.size, chunks:[], url:null};
  const scope = {attempt, offerId:offer.offerId, fileId:file.id};
  const s = {peer, channel:peer.channel, scope, terminal:false, started:false,
    done:null, stopStatus:null, cancelSent:false, receiver:null, creditWritten:0, creditAt:performance.now(),
    resumeSupported:peer.streamResumeVersion === STREAM_RESUME_VERSION,
    checkpoint:null, resumePending:null, recoveryUntil:null, recoveryBaseUntil:null,
    prefixHardUntil:null, prefixScannedBytes:0, prefixProgressAt:-Infinity, prefixProgressAllowed:false,
    prefixExtensionMs:0, recoveryStage:null, checkpointBytes:null, lastStall:null, lastCleanupWait:null};
  s.receiver = createStreamReceiver({size:file.size,writable,onFailure:failure=>{
    if (job.streamSession !== s) return;
    stopStreamReceive(job,'失败：'+streamLocalFailureMessage(failure));
  },onWritten:written=>{
    if (state.active !== job || job.streamSession !== s || s.stopStatus) return;
    job.received = written;
    if (job.recovering) { renderReceiveProgress(job); return; }
    if (job.status === '传输中') recordReceiveProgress(job);
    const now = performance.now();
    if (!s.terminal && (written === job.size ||
        written - s.creditWritten >= STREAM_CREDIT_BATCH_BYTES ||
        now - s.creditAt >= STREAM_CREDIT_MAX_SILENCE_MS)) {
      if (!streamControl(s,'stream-credit',{written})) {
        stopStreamReceive(job,'失败：写入确认发送失败'); return;
      }
      s.creditWritten = written;
      s.creditAt = now;
    }
    armStreamReceiveTimer(job);
    renderReceiveProgress(job);
  }});
  peer.nextReceiveAttempt = attempt;
  streamWriterSession = s;
  Object.assign(job,{streamMode:true, streamSaved:false, streamSession:s, streamMetrics:null,
    received:0, cancelled:false, recovering:false, status:'等待发送端', chunks:[], url:null,
    peerRecoveryCount:0,resumedBytes:0,resumeCount:0,stallRecoveryCount:0,lastStallOrigin:null});
  if (!old) state.jobs.push(job);
  streamOrdinaryRetryOrigins.set(job, {offer, file});
  file.status = 'queued';
  state.active = job;
  void s.receiver.result.then(done => {
    if (streamWriterSession === s) streamWriterSession = null;
    if (job.streamSession !== s) return;
    s.done = done;
    if (!s.terminal) stopStreamReceive(job, done.status === 'failed' ?
      '失败：流式写入失败' : '已取消');
    else finishStreamReceive(job);
    if (state.code && !state.jobs.includes(job)) { renderRoomFiles(); broadcastRoomView(); }
  });
  armStreamReceiveTimer(job,20000);
  if (!streamControl(s,'stream-request')) stopStreamReceive(job,'失败：流式请求发送失败');
  renderRoomFiles();
  broadcastRoomView();
  return true; // ownership of writable transferred, including failed sends
}
function handleStreamReceiveControl(peer, msg) {
  const job = state.active, s = job?.streamSession;
  if (!s || s.peer !== peer || s.channel !== peer.channel || s.terminal ||
      !sameStreamAttempt(msg,s.scope)) return;
  if (msg.kind === 'stream-request-ack') {
    if (!s.started && !s.stopStatus) {
      job.status = '发送端已响应，等待文件启动';
      if (!s.resumePending) armStreamReceiveTimer(job,20000);
      renderRoomFiles();
    }
  } else if (msg.kind === 'stream-prefix-progress') {
    // This is a sender report, not proof of the prefix. Never start data or
    // commit based on it. Older peers ignore the opt-in request field.
    const now = Date.now(), scanned = msg.scannedBytes;
    if (s.stopStatus || s.started || !s.resumePending || !s.prefixProgressAllowed ||
        now >= s.recoveryUntil || !Number.isSafeInteger(scanned) ||
        scanned >= s.resumePending.offset || scanned % ORDINARY_READ_BATCH_BYTES !== 0 ||
        scanned - s.prefixScannedBytes < STREAM_PREFIX_PROGRESS_STEP_BYTES ||
        performance.now() - s.prefixProgressAt < STREAM_PREFIX_PROGRESS_INTERVAL_MS / 2) return;
    s.prefixProgressAt = performance.now();
    s.prefixScannedBytes = scanned;
    const until = Math.min(s.prefixHardUntil, now + STREAM_PREFIX_PROGRESS_GRACE_MS);
    if (until > s.recoveryUntil) {
      s.recoveryUntil = until;
      s.prefixExtensionMs = until - s.recoveryBaseUntil;
      armStreamRecoveryTimer(job);
    }
    renderRoomFiles();
  } else if (msg.kind === 'stream-start') {
    if (s.stopStatus) return;
    if (s.started || msg.size !== job.size) {
      stopStreamReceive(job,'失败：流式文件启动信息不匹配'); return;
    }
    if (s.resumePending) {
      const checkpoint = s.resumePending;
      if (Date.now() >= s.recoveryUntil) {
        stopStreamReceive(job,'失败：连接恢复超时，请手动重试'); return;
      }
      if (msg.resumeVersion !== STREAM_RESUME_VERSION || msg.offset !== checkpoint.offset ||
          msg.prefixSha256 !== checkpoint.prefixSha256 || !s.receiver.resume()) {
        stopStreamReceive(job,'失败：续传确认无效，请重新配对'); return;
      }
      job.resumedBytes = checkpoint.offset;
      job.resumeCount += 1;
      s.recoveryStage = 'resumed';
      s.resumePending = s.checkpoint = s.recoveryUntil = s.recoveryBaseUntil = null;
      s.prefixProgressAllowed = false;
      s.prefixHardUntil = null;
    } else if (msg.offset !== undefined || msg.prefixSha256 !== undefined || msg.resumeVersion !== undefined) {
      stopStreamReceive(job,'失败：流式文件启动信息不匹配'); return;
    }
    s.started = true;
    job.status = '传输中';
    resetReceiveRate(job);
    armStreamReceiveTimer(job);
    renderRoomFiles();
  } else {
    if (msg.kind === 'stream-error' && !s.stopStatus &&
        ['capacity-timeout','path-settling'].includes(msg.retryCode)) {
      const kind = msg.retryCode;
      noteStreamStall(s,'sender',kind);
      if (recoverStalledStream(job,'sender',kind)) return;
    }
    // Ordered terminal control is the barrier before ordinary receives.
    s.terminal = true;
    if (msg.kind === 'stream-end' && s.started && !s.stopStatus) {
      job.status = '校验中';
      armStreamReceiveTimer(job);
      renderRoomFiles();
      void s.receiver.finish(msg.sha256);
    } else stopStreamReceive(job,s.stopStatus ||
      (msg.kind === 'stream-canceled' ? '已取消' :
        msg.message === '已接收数据与原文件不一致，请手动重试' && s.resumePending ?
          '失败：已接收数据与原文件不一致，请手动重试' : '失败：发送端流式传输失败'),true);
    finishStreamReceive(job);
  }
}
function handleStreamReceiveBinary(job,data) {
  const s = job.streamSession;
  if (s.terminal || s.stopStatus) return;
  const payload = s.started && s.peer.ready ? decodeStreamFrame(data,s.scope.attempt) : null;
  if (!payload || !s.receiver.push(payload)) {
    stopStreamReceive(job,'失败：流式数据块或写入额度无效'); return;
  }
  armStreamReceiveTimer(job);
}

// After an interrupted receive on a surviving raw ordered channel, the
// receiver needs an explicit end-of-old-send barrier. A new peer connection
// has no old bytes; a replayed catalog alone is NOT such a barrier.
function beginReceiveDrain(peer) {
  const drain = peer.receiveDrain;
  if (!drain || drain.failed || !peer.ready) return;
  clearTimeout(drain.timer);
  const nonce = crypto.randomUUID();
  drain.nonce = nonce;
  drain.tries = 0;
  const attempt = () => {
    if (state.peers.get(peer.id) !== peer || peer.receiveDrain !== drain ||
        drain.nonce !== nonce || !peer.ready) return;
    if (drain.tries >= RECEIVE_DRAIN_MAX) {
      drain.failed = true;
      drain.deadlineExpired = true;
      drain.timer = null;
      // A still-open stalled channel may never deliver the ordered ACK.
      // Never reuse it. Preserve the existing recovery deadline and queue
      // only if a fresh, independently verified connection can be attempted.
      const stalled = drain.stalledJob;
      drain.stalledJob = null;
      if (stalled?.recovering && !stalled.cancelled &&
          state.jobs.includes(stalled) && stalled.peerId === peer.id &&
          Date.now() < stalled.peerRecoveryUntil && !peer.sending.size &&
          replaceOrdinaryChannel(peer, peer.channel, 'drain-reconnect')) return;
      for (const job of state.jobs) {
        if (job.peerId !== peer.id || !job.recovering) continue;
        clearTimeout(job.handoffRetryTimer);
        job.handoffRetryTimer = null;
        job.recovering = false;
        discardReceivePrefix(job);
        job.received = 0;
        job.status = '失败：旧传输未确认结束，请重新配对';
        noteRecoveryTerminal(job);
      }
      renderRoomFiles();
      return;
    }
    drain.tries += 1;
    sendPeer(peer, { kind: 'file-drain-request', nonce });
    drain.timer = setTimeout(attempt, RECEIVE_DRAIN_RETRY_MS);
  };
  attempt();
}
// Ordinary, local diagnostics only. Keep one fixed-size trace per receive
// job, out of handoff/wire payloads. Export coarse elapsed time, never clocks,
// identities, file metadata, hashes or exception/candidate text.
const receiveRecoveryEvidence = new WeakMap();
function recoveryElapsedMs(trace) {
  return Math.min(300000, Math.floor(Math.max(0, performance.now() - trace.started) / 100) * 100);
}
function noteRecoveryPeerReady(peer) {
  const job = state.active, stream = job?.streamSession;
  if (job?.recovering && stream?.recoveryStage === 'waiting-peer' && stream.checkpoint &&
      peer.id === job.peerId && peer !== stream.peer && peer.channel !== stream.channel && streamPeer({peerId:peer.id})) {
    stream.recoveryStage = 'waiting-catalog';
  }
  for (const job of state.jobs) {
    const trace = receiveRecoveryEvidence.get(job);
    if (job.peerId === peer.id && trace &&
        (!trace.terminal || trace.terminal.reason === 'recovery-timeout')) {
      trace.readyMs ??= recoveryElapsedMs(trace);
    }
  }
}
function noteRecoveryBlocked(job, reason) {
  const trace = receiveRecoveryEvidence.get(job);
  if (trace && !trace.terminal) trace.lastBlocked = { reason, elapsedMs: recoveryElapsedMs(trace) };
}
function noteRecoveryCatalogBlocked(peer, msg, reason) {
  if (typeof msg.offerId !== 'string') return; // Cannot associate an invalid identity with a job.
  for (const job of state.jobs) {
    if (job.recovering && job.peerId === peer.id && job.offerId === msg.offerId) {
      noteRecoveryBlocked(job, reason);
    }
  }
}
function noteRecoveryCatalog(offer) {
  for (const job of state.jobs) {
    const trace = receiveRecoveryEvidence.get(job);
    if (!trace || (!job.recovering && trace.terminal?.reason !== 'recovery-timeout')) continue;
    if (job.offerId !== offer.offerId) {
      if (job.peerId === offer.peerId && job.recovering) noteRecoveryBlocked(job, 'different-offer');
      continue;
    }
    if (!offer.files.some(item => item.id === job.fileId && item.name === job.name && item.size === job.size)) {
      if (job.peerId === offer.peerId && job.recovering) noteRecoveryBlocked(job, 'file-not-matched');
      continue;
    }
    trace.readyMs ??= recoveryElapsedMs(trace);
    trace.matchingCatalogMs ??= recoveryElapsedMs(trace);
  }
}
function noteRecoveryRequest(job) {
  const trace = receiveRecoveryEvidence.get(job);
  if (trace) trace.requestEnqueuedMs ??= recoveryElapsedMs(trace);
}
function noteRecoveryTerminal(job) {
  const trace = receiveRecoveryEvidence.get(job);
  if (!trace || trace.terminal) return;
  const failure = receiveFailureCode(job);
  const reason = job.url ? 'verified' : failure ||
    (job.status === '已取消' ? 'cancelled' : job.status === '已撤回' ? 'withdrawn' : null);
  if (reason) trace.terminal = { reason, elapsedMs: recoveryElapsedMs(trace) };
}
function recoveryEvidenceSnapshot(job) {
  const trace = receiveRecoveryEvidence.get(job);
  if (!trace) return null;
  return {
    readyMs: trace.readyMs ?? null,
    matchingCatalogMs: trace.matchingCatalogMs ?? null,
    requestEnqueuedMs: trace.requestEnqueuedMs ?? null,
    lastBlocked: trace.lastBlocked ? { ...trace.lastBlocked } : null,
    terminal: trace.terminal ? { ...trace.terminal } : null,
  };
}

function expirePeerRecovery(job) {
  clearTimeout(job.handoffRetryTimer);
  job.handoffRetryTimer = null;
  job.recovering = false;
  discardReceivePrefix(job);
  job.received = 0;
  job.status = '失败：连接恢复超时，请手动重试';
  noteRecoveryTerminal(job);
}
function armPeerRecoveryWait(job) {
  job.peerRecoveryUntil ??= Date.now() + PEER_RECEIVE_RECOVERY_MS;
  clearTimeout(job.handoffRetryTimer);
  job.handoffRetryTimer = setTimeout(() => {
    job.handoffRetryTimer = null;
    if (!job.recovering || job.cancelled || job.url || !state.jobs.includes(job)) return;
    expirePeerRecovery(job);
    renderRoomFiles();
  }, Math.max(0, job.peerRecoveryUntil - Date.now()));
}
// Ordinary resume controls are scoped to one request. Raw frames remain
// untagged: only a fresh channel or the existing ordered drain barrier
// permits a new attempt. Legacy requests keep their original wire format.
function validResumeOffset(offset, size) {
  return Number.isSafeInteger(offset) && offset > 0 && offset <= size &&
    (offset === size || offset % CHUNK_SIZE === 0);
}
function canRetainReceivePrefix(job) {
  return Boolean(job.resumeEligible && !job.cancelled && !job.url &&
    validResumeOffset(job.received, job.size) && Array.isArray(job.chunks) &&
    job.chunks.reduce((total, part) => {
      if (part instanceof ArrayBuffer && part.byteLength > 0) return total + part.byteLength;
      if (job.size > WEBCRYPTO_BLOB_LIMIT && part instanceof Blob && part.size > 0) return total + part.size;
      return NaN;
    }, 0) === job.received &&
    (job.size <= WEBCRYPTO_BLOB_LIMIT || job.receiveHash));
}
function discardReceivePrefix(job) {
  job.chunks = [];
  job.receiveHash = null;
  job.resumeEligible = false;
  job.resumeAttempt = null;
}
function matchesReceiveAttempt(job, peer, msg) {
  // Keep legacy handling (including ignored-message counters) unchanged.
  const attempt = job?.resumeAttempt;
  if (!attempt) return msg.resumeAttempt === undefined && msg.resumeVersion === undefined;
  return job.peerId === peer.id && job.fileId === msg.fileId && attempt.requested &&
    msg.resumeVersion === RESUME_VERSION &&
    msg.resumeAttempt === attempt.id && msg.offerId === job.offerId;
}
// A checkpoint belongs to the same live, authorized transaction. Never
// persist it, transfer the writer to another tab, or reuse its old channel.
function armStreamRecoveryTimer(job) {
  const s = job.streamSession;
  clearTimeout(job.timer);
  job.timer = setTimeout(() => {
    if (state.active !== job || job.streamSession !== s || !(job.recovering || s.resumePending)) return;
    job.timer = null;
    stopStreamReceive(job,'失败：连接恢复超时，请手动重试',s.terminal);
  },Math.max(0,s.recoveryUntil-Date.now()));
}
function trySuspendStream(job, onlyPeer, closing) {
  const s = job.streamSession;
  if (!s?.resumeSupported || s.stopStatus || state.active !== job || state.leaving) return false;
  if (job.recovering) return true;
  // Once a valid end has been received the local transaction can finish
  // without the sender; no new stream request should be made.
  if (s.terminal || !['receiving','paused'].includes(s.receiver.phase)) return false;
  if ((job.peerRecoveryCount || 0) >= PEER_RECEIVE_RECOVERY_MAX) return false;
  job.peerRecoveryCount += 1;
  job.recovering = true;
  job.status = '等待连接恢复后继续接收';
  s.terminal = true;
  s.started = false;
  s.checkpoint = s.resumePending = null;
  s.recoveryStage = 'draining';
  s.checkpointBytes = null;
  // Extra time belongs only to the current prefix scan. Reconnection cannot
  // restart that allowance or extend the original connection budget.
  s.recoveryBaseUntil ??= Date.now()+PEER_RECEIVE_RECOVERY_MS;
  s.recoveryUntil = s.recoveryBaseUntil;
  s.prefixHardUntil = null;
  s.prefixProgressAllowed = false;
  s.prefixScannedBytes = 0;
  s.prefixProgressAt = -Infinity;
  s.prefixExtensionMs = 0;
  armStreamRecoveryTimer(job);
  // If ICE merely disconnected while the ordered channel survived, force
  // that channel out of service. A resume always needs a new verified one.
  if (onlyPeer && !closing && s.channel.readyState === 'open') {
    try { s.channel.close(); } catch {
      stopStreamReceive(job,'失败：连接中断，请重新选择保存位置',true);
      // The close failed; the still-open channel must not later be marked
      // ready and expose old frames to a new receive.
      if (state.peers.get(s.peer.id) === s.peer) dropPeer(s.peer.id,s.peer.generation);
      return true;
    }
  }
  void s.receiver.pause().then(checkpoint => {
    if (state.active !== job || job.streamSession !== s || !job.recovering) return;
    if (!checkpoint) { stopStreamReceive(job,'失败：流式写入失败',true); return; }
    s.checkpoint = checkpoint;
    s.checkpointBytes = checkpoint.offset;
    s.recoveryStage = 'waiting-peer';
    job.received = checkpoint.offset;
    renderRoomFiles();
    broadcastRoomView();
    tryResumeStream();
  });
  return true;
}
function tryResumeStream() {
  const job = state.active, s = job?.streamSession;
  if (!s || !job.recovering || s.stopStatus || !s.checkpoint) return;
  if (Date.now() >= s.recoveryUntil) {
    stopStreamReceive(job,'失败：连接恢复超时，请手动重试',true); return;
  }
  const offer = state.offers.get(`${job.peerId}:${job.offerId}`);
  const peer = streamPeer({peerId:job.peerId});
  if (!peer || peer === s.peer || peer.channel === s.channel || peer.id !== job.peerId) {
    s.recoveryStage = 'waiting-peer'; return;
  }
  const file = offer?.files.find(f=>f.id===job.fileId && f.name===job.name && f.size===job.size);
  if (!file || !['pending','queued'].includes(file.status)) {
    s.recoveryStage = 'waiting-catalog'; return;
  }
  if (peer.streamReceiveVersion !== STREAM_VERSION) {
    s.recoveryStage = 'waiting-capability';
    if (!peer.streamHelloRequested) {
      peer.streamHelloRequested = true;
      if (!sendPeer(peer,{kind:'stream-hello',version:STREAM_VERSION}))
        stopStreamReceive(job,'失败：流式请求发送失败',true);
    }
    return;
  }
  if (peer.streamResumeVersion !== STREAM_RESUME_VERSION) {
    s.recoveryStage = 'unsupported';
    stopStreamReceive(job,'失败：连接中断，请重新选择保存位置',true); return;
  }
  const attempt = peer.nextReceiveAttempt+1;
  if (!validStreamAttempt(attempt)) {
    stopStreamReceive(job,'失败：流式请求发送失败',true); return;
  }
  peer.nextReceiveAttempt = attempt;
  s.peer = peer;
  s.channel = peer.channel;
  s.scope = {attempt,offerId:job.offerId,fileId:job.fileId};
  s.resumePending = s.checkpoint;
  s.recoveryStage = 'verifying-prefix';
  s.terminal = s.started = s.cancelSent = false;
  s.creditWritten = s.checkpoint.offset;
  s.creditAt = performance.now();
  job.recovering = false;
  job.status = '等待发送端';
  file.status = 'queued';
  // An ACK alone is not recovery. Only a matched large prefix is eligible
  // for the separate, hard-capped verification allowance on this channel.
  s.prefixProgressAllowed = s.checkpoint.offset >= STREAM_PREFIX_PROGRESS_MIN_BYTES;
  s.prefixHardUntil = s.recoveryBaseUntil + Math.min(STREAM_PREFIX_EXTRA_MAX_MS,
    Math.ceil(s.checkpoint.offset / STREAM_PREFIX_BUDGET_BYTES_PER_SECOND) * 1000);
  if (!streamControl(s,'stream-request',{resumeVersion:STREAM_RESUME_VERSION,...s.checkpoint,
      ...(s.prefixProgressAllowed ? {prefixProgress:1} : {})}))
    stopStreamReceive(job,'失败：流式请求发送失败');
  renderRoomFiles();
  broadcastRoomView();
}
function suspendReceivesForSignalRecovery(onlyPeer = null, closing = false) {
  const matches = job => !onlyPeer || job?.peerId === onlyPeer.id;
  const queued = new Set(state.queue);
  const active = state.active;
  let affected = false;
  // Retain receive intent for this peer only; unrelated devices continue.
  // Stop accepting raw frames until a new channel or an ordered drain ACK.
  if (onlyPeer?.receiveDrain) {
    clearTimeout(onlyPeer.receiveDrain.timer);
    onlyPeer.receiveDrain.nonce = null;
  }
  if (onlyPeer && !closing && active && matches(active) && !active.streamMode &&
      !active.url) onlyPeer.receiveDrain ??= { nonce: null, timer: null, tries: 0, failed: false };
  for (const job of state.jobs) {
    if (!matches(job) || (active !== job && !queued.has(job) && !job.recovering)) continue;
    affected = true;
    if (job.streamMode) {
      if (trySuspendStream(job,onlyPeer,closing)) continue;
      if (job.streamSession?.terminal && ['draining','committing'].includes(job.streamSession.receiver.phase))
        continue;
      if (job.timer) clearTimeout(job.timer);
      job.timer = null;
      job.recovering = false;
      stopStreamReceive(job,job.peerRecoveryCount >= PEER_RECEIVE_RECOVERY_MAX ?
        '失败：连接多次中断，请手动重试' : '失败：连接中断，请重新选择保存位置',true);
      continue;
    }
    if (job.timer) clearTimeout(job.timer);
    job.timer = null;
    if (job.handoffRetryTimer) clearTimeout(job.handoffRetryTimer);
    job.handoffRetryTimer = null;
    job.verification = null;
    const retain = canRetainReceivePrefix(job);
    job.resumeAttempt = null;
    if (!retain) discardReceivePrefix(job);
    if (job.cancelled) {
      job.recovering = false;
      job.status = '已取消';
      noteRecoveryTerminal(job);
      continue;
    }
    if (job.url) continue;
    const matchable = typeof job.offerId === 'string' &&
      typeof job.fileId === 'string' && typeof job.name === 'string' &&
      Number.isSafeInteger(job.size) && job.size >= 0;
    // Charge only the interrupted active attempt, including a zero-byte
    // attempt. A queued job (even one retaining an earlier prefix) has
    // not begun another attempt and must not inherit the active file's
    // failure budget when its peer disconnects or is replaced.
    if (active === job && !job.recovering)
      job.peerRecoveryCount = (job.peerRecoveryCount || 0) + 1;
    if (matchable && !receiveRecoveryEvidence.has(job)) {
      receiveRecoveryEvidence.set(job, { started: performance.now() });
    }
    const exhausted = (job.peerRecoveryCount || 0) > PEER_RECEIVE_RECOVERY_MAX;
    job.recovering = matchable && !exhausted;
    if (!retain || !job.recovering) {
      discardReceivePrefix(job);
      job.received = 0;
    }
    job.status = exhausted ? '失败：连接多次中断，请手动重试'
      : matchable ? retain ? '等待连接恢复后继续接收' : '等待连接恢复后重新接收' : '失败：连接已中断';
    // Every suspended receive needs a bounded wait for its original
    // source, including zero-byte prefixes and still-queued jobs. Repeated
    // reconnect attempts while waiting must not extend that deadline.
    if (job.recovering) armPeerRecoveryWait(job);
    else noteRecoveryTerminal(job);
  }
  if (matches(active) && !(active?.streamSession && !active.streamSession.stopStatus)) state.active = null;
  state.queue = state.queue.filter(job => !matches(job));
  if (onlyPeer && affected) {
    for (const [key, offer] of state.offers) {
      if (offer.peerId === onlyPeer.id) state.offers.delete(key);
    }
    renderRoomFiles();
    queueMicrotask(startNext);
  }
}
function restartHandoffReceives(offer) {
  const peer = state.peers.get(offer.peerId);
  if (!peer?.ready || peer.receiveDrain) return;
  let restored = 0, expired = 0;
  for (const job of state.jobs) {
    if (job.streamMode || !job.recovering || job.cancelled || job.url ||
        job.offerId !== offer.offerId) continue;
    // File IDs are random per offer; also compare metadata so a new,
    // unrelated file can never silently replace the intended download.
    const file = offer.files.find(item => item.id === job.fileId &&
      item.name === job.name && item.size === job.size);
    if (!file) continue;
    if (file.status !== 'pending') {
      noteRecoveryBlocked(job, 'file-not-pending');
      continue;
    }
    job.peerId = offer.peerId;
    // A foregrounded browser can dispatch catalog replay before a delayed
    // recovery timer. Do not auto-request after the original wait expired.
    if (job.peerRecoveryUntil != null && Date.now() >= job.peerRecoveryUntil) {
      noteRecoveryBlocked(job, 'deadline-passed');
      expirePeerRecovery(job);
      file.status = 'failed';
      expired += 1;
      continue;
    }
    const retain = canRetainReceivePrefix(job);
    if (!retain || offer.resumeVersion !== RESUME_VERSION) {
      discardReceivePrefix(job);
      job.received = 0;
      if (retain) notify('对端不支持断点续传，正在从头接收');
    }
    job.cancelled = false;
    job.recovering = false;
    clearTimeout(job.handoffRetryTimer);
    job.handoffRetryTimer = null;
    // A peer-recovery wait is distinct from a replacement-tab handoff,
    // even when this queued job has not spent an actual attempt yet.
    // Do not inherit generic timeout retries that lack an ordered drain.
    job.fromHandoff = job.peerRecoveryUntil == null && !job.peerRecoveryCount;
    job.peerRecoveryUntil = null;
    job.handoffRetryCount = 0;
    job.status = '排队中';
    file.status = 'queued';
    state.queue.push(job);
    restored += 1;
  }
  if (restored) {
    notify(`连接已恢复，正在重新接收 ${restored} 个未完成文件`);
    renderRoomFiles();
    startNext();
  } else if (expired) renderRoomFiles();
}
function acceptFile(offer, file) {
  if (state.jobs.some(job => job.streamMode && job.peerId === offer.peerId &&
      job.offerId === offer.offerId && job.fileId === file.id)) return;
  if (mirroredRoom) {
    if (file.status === 'pending') sendMirrorAction({
      kind: 'accept', peerId: offer.peerId, offerId: offer.offerId, fileId: file.id,
    });
    return;
  }
  if (file.status !== 'pending') return;
  file.status = 'queued';
  const job = { peerId: offer.peerId, offerId: offer.offerId, fileId: file.id,
    name: file.name, size: file.size, received: 0, chunks: [], status: '排队中', url: null, cancelled: false };
  state.jobs.push(job);
  state.queue.push(job);
  renderRoomFiles(); startNext();
}
function startNext() {
  if (state.active || state.queue.length === 0) return;
  const job = state.queue.shift();
  const peer = state.peers.get(job.peerId);
  if (!peer?.ready || peer.receiveDrain) {
    discardReceivePrefix(job);
    job.status = peer?.receiveDrain ? '失败：旧传输未确认结束，请重新配对' : '失败：设备暂不可用';
    noteRecoveryBlocked(job, peer?.receiveDrain ? 'drain-pending' : 'peer-unready');
    noteRecoveryTerminal(job);
    renderRoomFiles(); startNext(); return;
  }
  state.active = job;
  const offer = state.offers.get(`${job.peerId}:${job.offerId}`);
  if (canRetainReceivePrefix(job) && offer?.resumeVersion === RESUME_VERSION) {
    void requestResumedFile(job, peer);
    return;
  }
  discardReceivePrefix(job);
  job.received = 0;
  job.resumeEligible = offer?.resumeVersion === RESUME_VERSION;
  job.status = '等待发送端';
  armJobTimer(job, 20000, '等待发送端超时');
  if (!sendPeer(peer, { kind: 'request-file', offerId: job.offerId, fileId: job.fileId })) {
    failActive('文件请求发送失败');
    return;
  }
  noteRecoveryRequest(job);
  renderRoomFiles();
}
async function requestResumedFile(job, peer) {
  const attempt = {id:crypto.randomUUID(),offset:job.received,requested:false,digest:null};
  job.resumeAttempt = attempt;
  const current = () => state.active === job && job.resumeAttempt === attempt &&
    !job.cancelled && state.peers.get(peer.id) === peer && peer.ready && !peer.receiveDrain;
  job.status = '正在验证已接收的数据';
  armJobTimer(job, RESUME_PREFIX_TIMEOUT_MS, '文件校验超时');
  renderRoomFiles();
  try {
    attempt.digest = await sha256Hex(new Blob(job.chunks), current);
    if (!current()) return;
    job.status = '等待发送端';
    attempt.requested = true;
    armJobTimer(job, 20000, '等待发送端超时');
    if (!sendPeer(peer, {kind:'request-file',offerId:job.offerId,fileId:job.fileId,
        resumeVersion:RESUME_VERSION,resumeAttempt:attempt.id,offset:attempt.offset,prefixSha256:attempt.digest})) {
      failActive('文件请求发送失败');
      return;
    }
    noteRecoveryRequest(job);
    renderRoomFiles();
  } catch {
    if (current()) failActive('文件校验失败');
  }
}
// A suspended phone can leave RTC looking connected while ordinary file
// progress stops. Reuse the bounded, freshly verified recovery path;
// never request more raw bytes until the old ordered send has drained.
function recoverStalledReceive(job, peer, origin) {
  if (state.active !== job || job.cancelled || job.streamMode ||
      job.status !== '传输中') return false;
  job.lastStallOrigin = origin;
  if (!job.resumeEligible || !peer?.ready || !peer.verified ||
      !peer.localReadySent || !peer.remoteReady || peer.readyAt == null ||
      peer.receiveDrain || peer.channel?.ordered !== true ||
      peer.channel.readyState !== 'open' || peer.pc.connectionState !== 'connected' ||
      !['connected','completed'].includes(peer.pc.iceConnectionState)) return false;
  job.stallRecoveryCount = (job.stallRecoveryCount || 0) + 1;
  // Revoke readiness before the new check, even though ICE reports healthy.
  // The existing recovery code retains only a valid in-page prefix, clears
  // the old catalog, and keeps queued/complete jobs safe. Its drain ACK and
  // freshly replayed catalog gate all subsequent requests.
  peer.ready = false;
  peer.reason = '正在检查 P2P 连接';
  suspendReceivesForSignalRecovery(peer);
  if (peer.receiveDrain && job.recovering) peer.receiveDrain.stalledJob = job;
  void restorePeerAfterTransientDisconnect(peer);
  return true;
}
function armJobTimer(job, delay, reason) {
  if (job.timer) clearTimeout(job.timer);
  job.timer = setTimeout(() => {
    if (state.active !== job) return;
    const peer = state.peers.get(job.peerId);
    if (reason === '传输停滞超时' && recoverStalledReceive(job, peer, 'receiver')) return;
    if (peer && !job.streamMode && (!peer.ready || peer.channel?.readyState !== 'open' ||
        ['failed','closed','disconnected'].includes(peer.pc?.connectionState) ||
        peer.pc?.iceConnectionState === 'failed')) {
      suspendReceivesForSignalRecovery(peer);
    } else {
      // A timed-out resumed raw send may still be unwinding. Require
      // re-pairing rather than risk accepting its tail as the next file.
      if (job.resumeAttempt?.requested && peer) peer.receiveDrain = {failed:true};
      failActive(reason);
    }
  }, delay);
}
// A just-promoted receiver may ask for a file while its old sender task is
// still unwinding, or while a verified P2P path's stats are briefly settling.
// Retry only known transient failures, and always re-request the exact same
// announced file via the normal ready-gated P2P sender and SHA-256 checks.
function transientHandoffFailure(status) {
  return new Set([
    '失败：上一笔传输尚未结束，请稍后重试',
    '失败：等待发送端超时',
    '失败：发送端已响应，但未开始发送',
    '失败：传输停滞超时',
    '失败：文件请求发送失败',
    '失败：设备连接断开',
    '失败：连接断开',
    '失败：设备直连状态已改变，已停止发送',
  ]).has(status) ||
    /路径检查失败（(?:pair-unavailable|stats-unavailable|stats-error)）$/.test(status);
}
function scheduleHandoffRetry(job, status, file) {
  const attempt = job.handoffRetryCount || 0;
  const peer = state.peers.get(job.peerId);
  if (!job.fromHandoff || job.cancelled || job.url || !transientHandoffFailure(status) ||
      attempt >= HANDOFF_RECEIVE_RETRY_DELAYS_MS.length || !peer?.ready ||
      peer.channel?.readyState !== 'open' || !file ||
      file.name !== job.name || file.size !== job.size) return false;
  const delay = HANDOFF_RECEIVE_RETRY_DELAYS_MS[attempt];
  job.handoffRetryCount = attempt + 1;
  job.recovering = true;
  job.received = 0;
  job.chunks = [];
  job.status = `恢复传输受阻，${delay / 1000} 秒后自动重试（${attempt + 1}/${HANDOFF_RECEIVE_RETRY_DELAYS_MS.length}）`;
  file.status = 'queued';
  job.handoffRetryTimer = setTimeout(() => {
    job.handoffRetryTimer = null;
    if (state.leaving || !job.recovering || job.cancelled || job.url) return;
    const currentPeer = state.peers.get(job.peerId);
    const offer = state.offers.get(`${job.peerId}:${job.offerId}`);
    const currentFile = offer?.files.find(item => item.id === job.fileId &&
      item.name === job.name && item.size === job.size);
    if (!currentPeer?.ready || currentPeer.channel?.readyState !== 'open' ||
        !currentFile) {
      job.recovering = false;
      job.status = '失败：连接或文件来源已变化，请手动重试';
      if (currentFile) currentFile.status = 'failed';
      renderRoomFiles();
      return;
    }
    job.recovering = false;
    job.status = '排队中';
    currentFile.status = 'queued';
    state.queue.push(job);
    renderRoomFiles();
    startNext();
  }, delay);
  return true;
}
function finishJob(status) {
  const job = state.active;
  if (!job) return;
  if (job.streamSession) { stopStreamReceive(job,status); return; }
  if (job.timer) clearTimeout(job.timer);
  job.timer = null;
  job.verification = null;
  job.receiveHash = null;
  const offer = state.offers.get(`${job.peerId}:${job.offerId}`);
  const file = offer?.files.find(f => f.id === job.fileId);
  if (scheduleHandoffRetry(job, status, file)) {
    state.active = null;
    renderRoomFiles();
    queueMicrotask(startNext);
    return;
  }
  job.status = status;
  noteRecoveryTerminal(job);
  if (file) file.status = status === '校验通过，点击保存' ? 'complete' : 'failed';
  discardReceivePrefix(job);
  state.active = null;
  renderRoomFiles();
  queueMicrotask(startNext);
}
function failActive(reason) { if (state.active) finishJob(`失败：${reason}`); }
function cancelJob(job) {
  if (mirroredRoom) {
    sendMirrorAction({ kind: 'cancel', peerId: job.peerId, offerId: job.offerId, fileId: job.fileId });
    return;
  }
  if (job.streamSession) { stopStreamReceive(job,'已取消'); return; }
  if (job.recovering) {
    if (job.handoffRetryTimer) clearTimeout(job.handoffRetryTimer);
    job.handoffRetryTimer = null;
    job.recovering = false;
    job.cancelled = true;
    discardReceivePrefix(job);
    job.status = '已取消';
    noteRecoveryTerminal(job);
    renderRoomFiles();
    return;
  }
  if (state.active === job) {
    if (job.cancelled) return;
    job.cancelled = true;
    job.receiveHash = null;
    job.chunks = [];
    if (job.resumeAttempt && !job.resumeAttempt.requested) {
      finishJob('已取消');
      return;
    }
    if (job.status === '校验中') {
      // file-end has already arrived; no sender acknowledgement is needed.
      finishJob('已取消');
      return;
    }
    state.peers.get(job.peerId) && sendPeer(state.peers.get(job.peerId), { kind: 'cancel-file', fileId: job.fileId,
      ...(job.resumeAttempt ? {resumeVersion:RESUME_VERSION,resumeAttempt:job.resumeAttempt.id,offerId:job.offerId} : {}) });
    job.status = '正在取消';
    renderRoomFiles();
  } else if (state.queue.includes(job)) {
    state.queue.splice(state.queue.indexOf(job), 1);
    discardReceivePrefix(job);
    job.status = '已取消';
    noteRecoveryTerminal(job);
    const offer = state.offers.get(`${job.peerId}:${job.offerId}`);
    const file = offer?.files.find(f => f.id === job.fileId);
    if (file) file.status = 'failed';
    renderRoomFiles();
  }
}
// Clear only terminal, settled receive records. In particular a stream's
// pending native writer/cleanup must not be discarded just because its
// active queue slot was released during signal recovery.
function settledReceiveRecord(job) {
  return state.jobs.includes(job) && state.active !== job && !state.queue.includes(job) &&
    !job.recovering && !job.streamSession && !job.verification && !job.handoffRetryTimer;
}
function canClearReceiveRecord(job) {
  return settledReceiveRecord(job) && !job.url && (job.streamSaved === true ||
    job.status.startsWith('失败') || ['已取消','已撤回','发送设备已离线'].includes(job.status));
}
function canRetryStreamAsOrdinary(job, offer, file) {
  const origin = streamOrdinaryRetryOrigins.get(job), metrics = job.streamMetrics;
  return Boolean(job.streamMode && !job.streamSaved && !job.url && !job.cancelled &&
    job.status.startsWith('失败') && settledReceiveRecord(job) &&
    metrics?.localFailure?.stage === 'write' && metrics.cleanupState === 'confirmed' &&
    metrics.channelBarrierPending === false &&
    !streamPickerPending && !streamWriterSession && state.code && streamPeer(offer) &&
    origin?.offer === offer && origin.file === file &&
    state.offers.get(`${job.peerId}:${job.offerId}`) === offer &&
    offer.files.includes(file) && file.status === 'failed' &&
    file.id === job.fileId && file.name === job.name && file.size === job.size);
}
function retryStreamAsOrdinary(job, offer, file) {
  // Recheck on click: the previous render cannot authorize a changed channel or offer.
  if (!canRetryStreamAsOrdinary(job, offer, file)) { renderRoomFiles(); return; }
  // Replace only this settled stream record. Do not preserve its partial bytes
  // or its writer state, and do not release any other verified copy.
  state.jobs.splice(state.jobs.indexOf(job), 1);
  file.status = 'pending';
  acceptFile(offer, file);
}
function forgetReceiveRecord(job, message) {
  // No access to the destination filesystem. Only browser-local receive
  // data and metadata are released. The sender's share stays available.
  if (job.url) URL.revokeObjectURL(job.url);
  job.url = null;
  job.blob = null;
  job.chunks = [];
  state.jobs = state.jobs.filter(item => item !== job);
  const offer = state.offers.get(`${job.peerId}:${job.offerId}`);
  const file = offer?.files.find(item => item.id === job.fileId &&
    item.name === job.name && item.size === job.size);
  if (file) file.status = 'pending';
  notify(message, 'success');
  // Immediate release notification also protects a follower taking over
  // before it receives the next normal snapshot.
  broadcastRoomHandoff(roomJobKey(job));
  broadcastRoomView();
  renderRoomFiles();
}
// Never infer that clicking a browser download link successfully saved it.
function releaseDownloadCache(job) {
  if (!settledReceiveRecord(job) || !job.url) return;
  if (mirroredRoom) {
    sendMirrorAction({ kind: 'release-download', peerId: job.peerId,
      offerId: job.offerId, fileId: job.fileId });
    return;
  }
  forgetReceiveRecord(job, '已释放下载缓存');
}
// One panel action for completed downloads and terminal receive records.
// Capture only the records present when confirmation opens.
function canClearReceiveCache(job) {
  return (settledReceiveRecord(job) && !!job.url) || canClearReceiveRecord(job);
}
function streamCleanupNeedsCheck(job) {
  if (!job.streamMode || job.streamSaved === true) return false;
  if (job.streamMetrics?.cleanupUncertain === true ||
      job.streamMetrics?.cleanupState === 'unconfirmed') return true;
  if (job.streamMetrics?.cleanupState === 'confirmed') return false;
  if (job.streamSession) return true;
  // Old mirrored snapshots lack a rollback outcome. Do not assume incomplete
  // writes were cleared, even if the terminal status uses different wording.
  return job.streamCleanupUncertain !== false;
}
async function confirmClearDownloadCaches() {
  const code = state.code, revision = currentRoomExitRevision, mirror = mirroredRoom;
  const targets = state.jobs.filter(canClearReceiveCache)
    .map(job => ({job, key:roomJobKey(job), status:job.status, url:job.url,
      cleanupUncertain:streamCleanupNeedsCheck(job)}));
  if (!targets.length || mirrorActionsUnavailable()) return;
  const hasCopies = targets.some(({url}) => !!url);
  const warning = [
    targets.some(target => target.cleanupUncertain)
      ? uiText('无法确认未完成的数据已清除，请先检查目标文件。') : '',
    hasCopies ? tr('清理接收缓存及已结束的记录？', 'Clear receive caches and finished records?')
      : tr('清理已结束的记录？', 'Clear finished receive records?'),
    hasCopies ? tr('清理后，不能再从本页下载这些副本。若对方已撤回文件，需请对方重新分享。',
      'After clearing, you can no longer download these copies from this page. If the sender withdrew a file, ask them to share it again.') : '',
    tr('已保存到设备的文件和正在接收的任务不受影响。',
      'Files saved to your device and ongoing receives are not affected.'),
  ].filter(Boolean).join(homeEnglish ? ' ' : '');
  if (!await confirmAction(tr('清理缓存','Clear cache'), warning,
      tr('清理缓存','Clear cache'))) return;
  if (state.code !== code || currentRoomExitRevision !== revision ||
      mirroredRoom !== mirror || mirrorActionsUnavailable()) return;
  for (const target of targets) {
    const current = mirror ? state.jobs.find(job => roomJobKey(job) === target.key &&
      job.name === target.job.name && job.size === target.job.size) : target.job;
    if (!current || current.url !== target.url || current.status !== target.status ||
        (!target.cleanupUncertain && streamCleanupNeedsCheck(current)) ||
        !canClearReceiveCache(current)) continue;
    if (current.url) releaseDownloadCache(current);
    else clearReceiveRecord(current);
  }
}
function clearReceiveRecord(job) {
  if (!canClearReceiveRecord(job)) return;
  if (mirroredRoom) {
    sendMirrorAction({kind:'clear-receive-record', peerId:job.peerId,
      offerId:job.offerId,fileId:job.fileId});
    return;
  }
  forgetReceiveRecord(job, '已清除接收记录');
}
function ownerReceiveRetryGate(peer) {
  if (peer.receiveDrain?.failed) return 'pair-again';
  if (peer.ready && !peer.receiveDrain) return 'ready';
  if (peer.exhaustedAt || /^拒绝传输|^直连多次尝试未成功/.test(peer.reason || '')) return 'unavailable';
  return 'waiting';
}
function receiveRetryGate(peer) {
  if (!peer) return 'offline';
  if (!mirroredRoom) return ownerReceiveRetryGate(peer);
  return mirrorActionsUnavailable() ? 'waiting' : peer.receiveRetryGate ?? 'waiting';
}
function originalRetryFile(job) {
  return state.offers.get(`${job.peerId}:${job.offerId}`)?.files.find(f =>
    f.id === job.fileId && f.name === job.name && f.size === job.size);
}
function retryJob(job) {
  if (job.streamMode) { notify('请重新选择流式保存位置', 'error'); return; }
  if ((!job.status.startsWith('失败') && job.status !== '已取消') ||
      job.url || job.recovering || state.active === job || state.queue.includes(job)) return;
  // A mirrored tap may arrive after the owner lost its verified path.
  // Recheck before changing any local queue or file state.
  if (receiveRetryGate(state.peers.get(job.peerId)) !== 'ready') {
    renderRoomFiles();
    return;
  }
  // A new catalog entry with different source details requires explicit Receive.
  const file = originalRetryFile(job);
  if (mirroredRoom) {
    if (file) sendMirrorAction({ kind: 'retry', peerId: job.peerId, offerId: job.offerId, fileId: job.fileId });
    return;
  }
  if (!file) {
    job.status = '已撤回';
    notify('该文件已被撤回，无法重试', 'error');
    renderRoomFiles();
    return;
  }
  discardReceivePrefix(job);
  job.received = 0; job.cancelled = false; job.status = '排队中';
  job.resumedBytes = 0; job.resumeCount = 0;
  job.fromHandoff = false; // A manual retry is an independent user action.
  receiveRecoveryEvidence.delete(job);
  job.peerRecoveryCount = 0;
  job.peerRecoveryUntil = null;
  job.stallRecoveryCount = 0;
  job.lastStallOrigin = null;
  file.status = 'queued';
  state.queue.push(job); renderRoomFiles(); startNext();
}

// Deliberately opt-in diagnostic helper for one operator testing three devices.
// The selected remote file never leaves this browser; only an empty P2P start
// notice is sent on already verified peer channels. No cloud coordination.
function qaFileChoices() {
  if (!QA_MODE) return [];
  const choices = [];
  for (const [key, offer] of state.offers) {
    const peer = state.peers.get(offer.peerId);
    if (!peer?.ready) continue;
    for (const file of offer.files) {
      if (file.status === 'pending') {
        choices.push({ key: `${key}:${file.id}`, offer, file, peer });
      }
    }
  }
  return choices;
}
function qaArmedTarget() {
  if (!QA_MODE || !qaArmed || qaArmed.code !== state.code ||
      state.ws?.readyState !== WebSocket.OPEN || !state.generation ||
      state.active || state.queue.length) return null;
  const choice = qaFileChoices().find(item => item.key === qaArmed.key);
  return choice?.peer.generation === qaArmed.generation ? choice : null;
}
function setQaStatus(message) {
  qaStatusMessage = message;
  $('qa-status').textContent = uiText(message);
}
function qaRender() {
  if (!QA_MODE) return;
  $('qa-status').textContent = uiText(qaStatusMessage);
  const select = $('qa-file');
  const previous = select.value;
  const choices = qaFileChoices();
  select.replaceChildren();
  for (const item of choices) {
    const option = elem('option', '', `${peerDisplayName(item.peer)} · ${item.file.name} (${humanSize(item.file.size)})`);
    option.value = item.key;
    select.append(option);
  }
  select.value = choices.some(item => item.key === previous)
    ? previous : choices[0]?.key || '';
  select.disabled = Boolean(qaArmed) || qaTimer !== null || !choices.length;
  $('qa-arm').disabled = !choices.length || Boolean(qaArmed) ||
    qaTimer !== null || Boolean(state.active) || state.queue.length > 0;
  $('qa-start').disabled = !qaArmedTarget() || qaTimer !== null ||
    state.peers.size < 2 || [...state.peers.values()].some(peer => !peer.ready);
  $('qa-cancel').disabled = !qaArmed && qaTimer === null;
}
function qaArmSelected() {
  if (!QA_MODE || qaTimer !== null || qaArmed) return false;
  const item = qaFileChoices().find(choice => choice.key === $('qa-file').value);
  if (!item || state.active || state.queue.length || !state.generation) {
    setQaStatus('当前没有可准备的文件或设备直连未就绪');
    return false;
  }
  qaArmed = { key: item.key, peerId: item.offer.peerId,
    generation: item.peer.generation, code: state.code };
  qaLastOutcome = '已准备';
  setQaStatus('本机已准备接收。请继续准备另外两台设备，最后只在 A 点击“同步开始”。');
  qaRender();
  return true;
}
function qaCancelPlan() {
  if (!QA_MODE) return;
  if (qaTimer !== null) clearTimeout(qaTimer);
  qaTimer = null;
  qaArmed = null;
  qaLastOutcome = '已取消';
  setQaStatus('已取消准备，不会自动接收文件');
  qaRender();
}
function qaScheduleStart() {
  if (!QA_MODE || qaTimer !== null || !qaArmedTarget()) return false;
  qaTriggerAt = Date.now();
  qaLastOutcome = '倒计时';
  qaTimer = setTimeout(() => {
    qaTimer = null;
    const item = qaArmedTarget();
    qaArmed = null;
    if (!item) {
      qaLastOutcome = '已跳过：文件或连接不再可用';
      setQaStatus('目标文件或安全连接已改变，没有自动开始传输');
      qaRender();
      return;
    }
    // Use the same normal receive queue, sender path gate and SHA-256 logic.
    acceptFile(item.offer, item.file);
    const job = state.jobs.at(-1);
    if (job && job.offerId === item.offer.offerId && job.fileId === item.file.id) {
      job.qaTriggerAt = qaTriggerAt;
    }
    qaLastOutcome = '已发起接收';
    setQaStatus('已同时发起接收；进度在下方共享文件列表，结束后复制普通诊断。');
    qaRender();
  }, QA_START_DELAY_MS);
  setQaStatus('已收到同步开始通知，6 秒后自动发起接收。请保持页面前台。');
  qaRender();
  return true;
}
function qaStartAll() {
  if (!QA_MODE || qaTimer !== null || !qaArmedTarget()) return false;
  const peers = [...state.peers.values()];
  if (peers.length < 2 || peers.some(peer => !peer.ready ||
      peer.channel?.readyState !== 'open')) {
    setQaStatus('需要三台设备均完成配对且直连就绪');
    qaRender();
    return false;
  }
  // A single click on the coordinator sends a tiny notice over its already
  // verified P2P links. An unarmed/normal client will always ignore it.
  const sent = peers.every(peer => sendPeer(peer, {
    kind: 'qa-start', delayMs: QA_START_DELAY_MS,
  }));
  if (!sent) {
    setQaStatus('部分同步通知未发出，本轮结果无效；请检查三台设备连接');
    return false;
  }
  return qaScheduleStart();
}

// Each receiver asks for the current file catalog once it has independently
// verified the P2P link. Early announcements may have been ignored before then.
function requestSharedOffers(peer, refresh = false) {
  if (!peer?.ready || (peer.catalogRequested && !refresh)) return;
  const nextSeq = peer.catalogRefreshSeq + 1;
  const request = refresh
    ? { kind: 'file-list-request', refreshSeq: nextSeq }
    : { kind: 'file-list-request' };
  if (sendPeer(peer, request)) {
    peer.catalogRequested = true;
    if (refresh) {
      peer.catalogRefreshSeq = nextSeq;
      countTransfer(peer, 'catalog-refresh-request:sent');
    }
  }
}
// File objects remain in the uploader's browser; the signalling server stores none.
// Each verified peer gets the current room file catalog, including later joiners.
function syncSharedOffers(peer) {
  if (!peer?.ready) return;
  for (const offer of state.ownOffers) {
    if (peer.syncedOffers.has(offer.offerId)) continue;
    if (sendPeer(peer, { kind: 'file-list', offerId: offer.offerId, files: offer.files,
        resumeVersion: RESUME_VERSION })) {
      peer.syncedOffers.add(offer.offerId);
    }
  }
}
function shareFiles(files, ownerTabId = localRoomTabId) {
  if (!state.code) { notify('请先完成配对', 'error'); return; }
  if (!files.length || files.length > MAX_FILES) { notify('一次请选择 1–20 个文件', 'error'); return; }
  if (files.some(file => !Number.isSafeInteger(file.size) || file.size < 0)) {
    notify('文件大小无效', 'error'); return;
  }
  if (mirroredRoom) {
    sendMirrorAction({ kind: 'share', files });
    return;
  }
  const code = state.code, epoch = shareEpoch, owner = ownerRoomChannel, lease = roomTabLease;
  const isCurrent = () => state.code === code && shareEpoch === epoch && !state.leaving &&
    !mirroredRoom && ownerRoomChannel === owner && roomTabLease === lease;
  shareQueue = shareQueue.then(() => addDistinctSharedFiles(files, ownerTabId, isCurrent)).catch(err => {
    if (!isCurrent()) return;
    trace('file.share.failed', { error: String(err) });
    notify('无法分享文件，请重试', 'error');
  });
  return shareQueue;
}
async function shareDigest(file, isCurrent) {
  if (shareDigests.has(file)) return shareDigests.get(file);
  const hash = await sha256Hex(file, isCurrent);
  if (isCurrent()) shareDigests.set(file, hash);
  return hash;
}
async function addDistinctSharedFiles(files, ownerTabId, isCurrent) {
  if (!isCurrent()) return;
  const accepted = [];
  let skipped = 0, uncertain = false, checking = false;
  trace('file.share.selection', { files: files.map(file => ({
    name: file.name, size: file.size, type: file.type, lastModified: file.lastModified,
  })) });
  for (const file of files) {
    if (!isCurrent()) return;
    // Only same name AND size can be an exact duplicate. Modification time
    // is not identity; different names intentionally remain separate.
    const candidates = [];
    for (const offer of state.ownOffers) {
      for (const item of offer.files) {
        if (item.name !== file.name || item.size !== file.size) continue;
        const source = state.outbound.get(offer.offerId)?.get(item.id);
        if (source) candidates.push({ source, offerId: offer.offerId, fileId: item.id });
      }
    }
    for (const source of accepted) {
      if (source.name === file.name && source.size === file.size) candidates.push({ source });
    }
    let duplicate = false, unreadable = false;
    if (candidates.length && !checking) {
      checking = true;
      notify('正在检查重复文件…', 'info');
    }
    for (const candidate of candidates) {
      let matches;
      try {
        matches = candidate.source === file ||
          await shareDigest(candidate.source, isCurrent) === await shareDigest(file, isCurrent);
      } catch {
        if (!isCurrent()) return;
        unreadable = true;
        continue;
      }
      if (!isCurrent()) return;
      // The user may withdraw the old share while its hash is in flight.
      // Only skip if that exact source is still on the current shelf.
      if (matches && (!candidate.offerId ||
          state.outbound.get(candidate.offerId)?.get(candidate.fileId) === candidate.source)) {
        duplicate = true;
        break;
      }
    }
    if (duplicate) skipped += 1;
    else {
      accepted.push(file);
      uncertain ||= unreadable;
    }
  }
  if (!isCurrent()) return;
  if (!accepted.length) {
    notify('文件已分享，无需重复添加', 'info');
    return;
  }
  const offerId = crypto.randomUUID();
  const fileMap = new Map();
  const metadata = accepted.map(file => {
    const id = crypto.randomUUID(); fileMap.set(id, file);
    return { id, name: file.name, size: file.size };
  });
  state.outbound.set(offerId, fileMap);
  // Remember the selecting tab for diagnostics, not as file lifetime ownership.
  state.ownOffers.push({ offerId, ownerTabId, files: metadata });
  broadcastRoomHandoff();
  for (const peer of state.peers.values()) syncSharedOffers(peer);
  renderSentFiles();
  const ready = [...state.peers.values()].filter(peer => peer.ready).length;
  const large = accepted.some(file => file.size > LARGE_FILE_WARNING_BYTES);
  if (skipped || uncertain) {
    notify('已添加 ' + accepted.length + ' 个文件' + (skipped ? '，跳过 ' + skipped + ' 个重复文件' : '') +
      (uncertain ? '；部分文件无法确认是否重复，已保留' : '') +
      (large ? '；大文件传输可能因浏览器内存不足而失败' : ''),
      large || uncertain ? 'warning' : 'success');
  } else {
    notify(large ? '大文件已加入共享列表；传输可能因浏览器内存不足而失败'
      : ready ? '文件已加入共享列表' : '文件已分享，等待设备直连', large ? 'warning' : 'success');
  }
}
function withdrawSharedFile(offerId, fileId) {
  if (mirroredRoom) {
    sendMirrorAction({ kind: 'withdraw', offerId, fileId });
    return;
  }
  const offer = state.ownOffers.find(item => item.offerId === offerId);
  if (!offer || !offer.files.some(file => file.id === fileId)) return;
  offer.files = offer.files.filter(file => file.id !== fileId);
  const fileMap = state.outbound.get(offerId);
  fileMap?.delete(fileId);
  for (const peer of state.peers.values()) {
    peer.sending.get(fileId)?.cancel();
    sendPeer(peer, { kind: 'file-withdraw', offerId, fileId });
  }
  if (!offer.files.length) {
    state.ownOffers = state.ownOffers.filter(item => item !== offer);
    state.outbound.delete(offerId);
  }
  broadcastRoomHandoff();
  renderSentFiles();
}
function withdrawPeerFile(peerId, offerId, fileId) {
  const key = `${peerId}:${offerId}`;
  const offer = state.offers.get(key);
  if (offer) {
    offer.files = offer.files.filter(file => file.id !== fileId);
    if (!offer.files.length) state.offers.delete(key);
  }
  if (state.active?.peerId === peerId && state.active?.offerId === offerId &&
      state.active?.fileId === fileId) finishJob('已撤回');
  for (const job of state.jobs) {
    if (job.peerId === peerId && job.offerId === offerId && job.fileId === fileId && !job.url && !job.streamMode) {
      if (job.handoffRetryTimer) clearTimeout(job.handoffRetryTimer);
      job.handoffRetryTimer = null;
      job.recovering = false;
      discardReceivePrefix(job);
      job.status = '已撤回';
      noteRecoveryTerminal(job);
    }
  }
  state.queue = state.queue.filter(job => !(job.peerId === peerId && job.offerId === offerId && job.fileId === fileId));
  renderRoomFiles();
}
function discardPeerOffers(peerId) {
  for (const [key, offer] of state.offers) {
    if (offer.peerId === peerId) state.offers.delete(key);
  }
  for (const job of state.queue.filter(job => job.peerId === peerId)) job.status = '发送设备已离线';
  state.queue = state.queue.filter(job => job.peerId !== peerId);
}
function peerDisplayName(peer) {
  const sameName = (deviceName() === peer.name ? 1 : 0) +
    [...state.peers.values()].filter(other => other.name === peer.name).length;
  // Names are editable labels, not unique IDs. Use a short, stable session
  // discriminator only when the same name is shown more than once.
  return sameName > 1 ? `${peer.name} · ${peer.id.slice(-4)}` : peer.name;
}
// Fixed, user-facing readiness labels; never echo browser exception text
// or candidate addresses in ordinary diagnostics or the peer subtitle.
function peerReadinessText(peer) {
  if (peer.ready) return '可直传';
  const reason = String(peer.reason || '');
  if (reason.startsWith('拒绝传输') || reason.startsWith('路径检查失败')) return '直连检查未通过';
  if (peer.exhaustedAt || reason.startsWith('直连多次尝试未成功')) return '直连暂不可用';
  if (peer.readyAt != null || /重新协商|已断开|重新连接/.test(reason)) return '正在恢复直连';
  return peer.connectTimer != null ? '正在建立直连' : '等待直连';
}
function syncPeerDisclosure() {
  const peers = [...state.peers.values()];
  const present = roomPresenceConfirmed();
  const narrow = window.matchMedia?.('(max-width: 860px)')?.matches;
  const compact = peers.length > (narrow ? 2 : 5);
  const expanded = peers.length === 0 || (peerListChoice ?? !compact);
  const summary = $('peer-summary'), button = $('toggle-peer-list');
  $('peer-disclosure').hidden = expanded;
  button.hidden = peers.length === 0;
  $('peer-list').hidden = !expanded;
  summary.hidden = expanded;
  button.setAttribute('aria-expanded', String(expanded));
  const toggleLabel = expanded ? tr('收起','Collapse') : tr('展开','Expand');
  $('peer-toggle-label').textContent = toggleLabel;
  button.setAttribute('aria-label', expanded ? tr('收起设备列表','Collapse device list') : tr('展开设备列表','Expand device list'));
  button.title = toggleLabel;
  summary.replaceChildren();
  if (expanded) return;
  const avatars = elem('div','peer-preview');
  avatars.setAttribute('aria-hidden','true');
  for (const peer of peers.slice(0,4)) {
    const avatar = elem('span','peer-preview-avatar');
    paintDeviceAvatar(avatar, peer.name);
    avatars.append(avatar);
  }
  if (peers.length > 4) avatars.append(elem('span','peer-preview-extra',`+${peers.length-4}`));
  const ready = present ? peers.filter(peer => peer.ready).length : 0;
  const blocked = present ? peers.filter(peer => peerReadinessText(peer) === '直连检查未通过').length : 0;
  const failed = present ? peers.filter(peer => peerReadinessText(peer) === '直连暂不可用').length : 0;
  const waiting = peers.length - ready - blocked - failed;
  const parts = present ? [
    ready ? tr(`${ready} 台可直传`,`${ready} ready`) : '',
    waiting ? tr(`${waiting} 台未就绪`,`${waiting} waiting`) : '',
    blocked ? tr(`${blocked} 台直连检查未通过`,`${blocked} failed direct connection check`) : '',
    failed ? tr(`${failed} 台暂不可直传`,`${failed} transfer unavailable`) : '',
  ].filter(Boolean) : [tr('状态待确认','Status unconfirmed')];
  summary.append(avatars, elem('span',blocked || failed ? 'peer-summary-status failed' : 'peer-summary-status',parts.join(' · ')));
}
$('toggle-peer-list').addEventListener('click', () => {
  peerListChoice = $('peer-list').hidden;
  syncPeerDisclosure();
});
window.matchMedia?.('(max-width: 860px)')?.addEventListener?.('change',syncPeerDisclosure);
let renderedReceiveRetryGates = '';
function renderPeers() {
  scheduleRoomView();
  const gates = JSON.stringify([...state.peers].map(([id, peer]) => [id, receiveRetryGate(peer)]));
  if (gates !== renderedReceiveRetryGates) {
    renderedReceiveRetryGates = gates;
    if (state.jobs.some(job => !job.streamMode &&
        (job.status.startsWith('失败') || job.status === '已取消')) ||
        (QA_MODE && [...state.peers.values()].some(peer => peer.streamProbe))) renderRoomFiles();
  }
  const list = $('peer-list');
  list.replaceChildren();
  const peers = [...state.peers.values()];
  const present = roomPresenceConfirmed();
  // The header reports overall connectivity; rows report each device.
  // Keep insertion order so a readiness change never moves a device.
  $('device-count').textContent = present
    ? tr(`${peers.length} 台`, `${peers.length} device${peers.length === 1 ? '' : 's'}`)
    : '—';
  if (!peers.length) {
    list.append(elem('p', 'empty', present
      ? uiText('请在其他设备输入相同配对码')
      : tr('连接恢复后将显示设备', 'Devices will appear when connected')));
  }
  for (const peer of peers) {
    const row = elem('div', 'device-row');
    const avatar = elem('div', 'device-icon');
    avatar.setAttribute('aria-hidden', 'true');
    paintDeviceAvatar(avatar, peer.name);
    row.append(avatar);
    const info = elem('div', 'item-info');
    const nameLabel = elem('strong', '', peerDisplayName(peer));
    nameLabel.title = nameLabel.textContent;
    info.append(nameLabel);
    row.append(info);
    const connected = present && peer.ready;
    const status = !present ? '在线状态待确认' : peerReadinessText(peer);
    const tone = connected ? 'ready' : !present ? 'unknown'
      : ['直连检查未通过', '直连暂不可用'].includes(status) ? 'failed' : 'waiting';
    const displayStatus = ({
      '正在建立直连':tr('连接中','Connecting'),
      '等待直连':tr('等待连接','Waiting'),
      '正在恢复直连':tr('重新连接中','Reconnecting'),
      '直连暂不可用':tr('暂不可直传','Transfer unavailable'),
      '在线状态待确认':tr('状态待确认','Unconfirmed'),
    })[status] || uiText(status);
    row.append(elem('span', 'device-status ' + tone, displayStatus));
    list.append(row);
  }
  syncPeerDisclosure();
  updateConnectionSummary();
  renderDiagnostics();
  renderSentFiles();
  qaRender();
}
function streamOutcomeSnapshot(s) {
  const stats = s.done || s.receiver.stats;
  return {
    acceptedBytes:stats.accepted,
    writtenBytes:stats.written,
    pendingBytes:s.done ? 0 : stats.pendingBytes,
    peakPendingBytes:stats.peakPending,
    writeCalls:stats.writeCalls ?? null,
    maxWriteBytes:stats.maxWriteBytes ?? null,
    stagingCapacityBytes:stats.stagingCapacityBytes ?? null,
    stagingOwnedBytes:stats.stagingOwnedBytes ?? null,
    writerPhase:s.done?.status || s.receiver.phase,
    saved:s.done?.status === 'saved',
    localFailure:stats.failure ? {...stats.failure} : null,
    cleanupState:stats.cleanupState,
    cleanupFailureCode:stats.cleanupFailureCode,
    cleanupUncertain:stats.cleanupState === 'unconfirmed',
    channelBarrierPending:Boolean(s.stopStatus && !s.terminal),
    ...(s.lastStall ? {lastStall:{...s.lastStall}} : {}),
    ...(s.lastCleanupWait ? {lastCleanupWait:{...s.lastCleanupWait}} : {}),
    ...(s.recoveryStage ? {recovery:{
      stage:s.recoveryStage,checkpointBytes:s.checkpointBytes,
      // Remote-reported scan progress, not a verified digest.
      senderReportedScanBytes:s.prefixScannedBytes,
      prefixExtensionMs:s.prefixExtensionMs,
      remainingMs:!s.stopStatus && !s.done && s.recoveryUntil !== null ?
        Math.min(PEER_RECEIVE_RECOVERY_MS+STREAM_PREFIX_EXTRA_MAX_MS,
          Math.max(0,s.recoveryUntil-Date.now())) : null,
    }} : {}),
  };
}
// Ordinary diagnostics never echo a sender-supplied error string or file
// metadata. Use fixed codes to distinguish post-file-end failure stages.
function receiveFailureCode(job) {
  const status = String(job.status || '');
  if (!status.startsWith('失败')) return null;
  if (job.streamMode) {
    if (job.streamMetrics?.cleanupUncertain) return 'stream-cleanup-unconfirmed';
    if (job.streamMetrics?.localFailure) return job.streamMetrics.localFailure.code;
    const code = ({
      '失败：流式传输超时，请重新连接设备':'stream-transfer-timeout',
      '失败：流式写入超时':'stream-write-timeout',
      '失败：流式文件启动信息不匹配':'stream-start-invalid',
      '失败：发送端流式传输失败':'stream-sender-failed',
      '失败：流式数据块或写入额度无效':'invalid-frame',
      '失败：流式请求发送失败':'request-failed',
      '失败：写入确认发送失败':'stream-credit-send-failed',
      '失败：文件 SHA-256 或大小校验失败':'checksum-or-size',
    })[status];
    if (code) return code;
  }
  if (status.includes('文件大小不匹配')) return 'size-mismatch';
  if (status.includes('文件 SHA-256 校验失败')) return 'checksum-mismatch';
  if (status.includes('发送端缺少有效校验值')) return 'invalid-digest';
  if (status.includes('文件校验超时')) return 'checksum-timeout';
  if (status.includes('文件校验失败')) return 'checksum-error';
  if (status.includes('传输停滞超时')) return 'transfer-timeout';
  if (status.includes('等待发送端超时')) return 'sender-timeout';
  if (status.includes('上一笔传输尚未结束')) return 'sender-busy';
  if (status.startsWith('失败：文件启动前路径检查失败（') ||
      status.startsWith('失败：传输途中路径检查失败（')) return 'path-check-failed';
  if (['失败：设备直连状态已改变，已停止发送', '失败：设备连接中断',
    '失败：发送设备已离线', '失败：连接已中断', '失败：连接断开',
    '失败：设备连接断开', '失败：设备暂不可用',
    '失败：连接中断，请重新选择保存位置'].includes(status)) return 'transport-interrupted';
  if (status === '失败：原配对已结束，请重新选择接收') return 'pairing-ended';
  if (status === '失败：连接恢复超时，请手动重试') return 'recovery-timeout';
  if (status === '失败：已接收数据与原文件不一致，请手动重试') return 'resume-prefix-mismatch';
  if (status === '失败：续传确认无效，请重新配对') return 'resume-invalid-confirmation';
  if (status === '失败：连接多次中断，请手动重试') return 'recovery-exhausted';
  if (status === '失败：旧传输未确认结束，请重新配对') return 'recovery-drain-timeout';
  if (status === '失败：发送端已响应，但未开始发送') return 'file-start-timeout';
  if (status === '失败：文件请求发送失败') return 'request-failed';
  if (status === '失败：文件校验初始化失败') return 'checksum-error';
  if (status === '失败：数据块超过允许大小') return 'invalid-chunk';
  return 'other-failure';
}
// Sender file-error text is untrusted. Preserve only exact, fixed route
// verdict codes, never arbitrary reason text, filenames or addresses.
function receivePathFailure(job) {
  const match = /^失败：(文件启动前|传输途中)路径检查失败（([a-z-]+)）$/.exec(String(job.status || ''));
  if (!match) return {checkpoint:'unknown', code:'unknown'};
  const allowed = ['pair-unavailable','stats-unavailable','stats-error','prflx-unverified',
    'non-host','ipv6-unsupported','unsupported-address','subnet-mismatch','same-address'];
  return {
    checkpoint:match[1] === '文件启动前' ? 'before-start' : 'mid-transfer',
    code:allowed.includes(match[2]) ? match[2] : 'unknown',
  };
}
function receiveJobOutcome(job) {
  const status = String(job.status || '');
  const failure = receiveFailureCode(job);
  const recovery = recoveryEvidenceSnapshot(job);
  return {
    phase: job.streamSaved ? 'saved' : job.url ? 'verified' : failure ? 'failed'
      : job.cancelled || status === '已取消' ? 'cancelled'
      : status === '已撤回' ? 'withdrawn' : status === '发送设备已离线' ? 'offline'
      : job.recovering ? 'recovering'
      : status === '校验中' ? 'checking'
      : status === '传输中' ? 'receiving' : 'waiting',
    failure,
    ...(failure === 'path-check-failed' ? {pathFailure:receivePathFailure(job)} : {}),
    receivedAllBytes: job.received === job.size,
    saveReady: Boolean(job.url),
    autoRetries: job.handoffRetryCount || 0,
    connectionRestarts: job.peerRecoveryCount || 0,
    stallRecoveries: job.stallRecoveryCount || 0,
    lastStallOrigin: ['sender','receiver'].includes(job.lastStallOrigin) ? job.lastStallOrigin : null,
    resumedBytes: job.resumedBytes || 0,
    resumeCount: job.resumeCount || 0,
    ...(recovery ? { recovery } : {}),
    ...(job.streamMode ? {stream:job.streamMetrics || (job.streamSession ?
      streamOutcomeSnapshot(job.streamSession) : {
        writtenBytes:job.received, peakPendingBytes:null,
        saved:job.streamSaved===true, cleanupUncertain:false,
      })} : {}),
  };
}
// Keep a complete six-file recovery run visible without exporting file identities.
const RECEIVE_DIAGNOSTIC_LIMIT = 6;
function diagnosticsSnapshot() {
  if (mirroredRoom?.view?.diagnostics) {
    const summary = {...mirroredRoom.view.diagnostics};
    // QA timing details are local opt-in, even if a normal tab mirrors a
    // QA-enabled transport owner.
    if (!QA_MODE) delete summary.qa;
    if (mirrorActionsUnavailable()) summary.signal = 'unknown';
    summary.receiveWakeLock = receiveWakeSnapshot();
    return summary;
  }
  return {
    signal: state.ws?.readyState === WebSocket.OPEN ? 'connected' : 'disconnected',
    signalErrors: state.signalErrors,
    lastSignalError: state.lastSignalError,
    signalKeepalive: {
      sent: signalHealth.sent, acksReceived: signalHealth.acksReceived,
      timeouts: signalHealth.timeouts, pending: signalKeepalivePending !== null,
      retryPending: signalKeepaliveRetry !== null,
      firstMisses: signalHealth.firstMisses, retryProbes: signalHealth.retryProbes,
      recoveredAfterMiss: signalHealth.recoveredAfterMiss,
      lastAckRttMs: signalHealth.lastAckRttMs, maxAckRttMs: signalHealth.maxAckRttMs,
      maxWatchdogDelayMs: signalHealth.maxWatchdogDelayMs,
      disconnects: signalHealth.disconnects, reconnectsScheduled: signalHealth.reconnectsScheduled,
      lastDisconnect: signalHealth.lastDisconnect,
      lastDisconnectDetail: signalHealth.lastDisconnectDetail,
    },
    peerCount: state.peers.size,
    roomEntry: state.lastRoomEntry,
    signalHistory: signalHistory.slice(),
    closedTransferHistory: closedTransferHistory.slice(),
    localSharedFiles: state.ownOffers.reduce((n, offer) => n + offer.files.length, 0),
    visibleRemoteFiles: [...state.offers.values()].reduce((n, offer) => n + offer.files.length, 0),
    receiveWakeLock: receiveWakeSnapshot(),
    receive: {
      totalJobs: state.jobs.length,
      omittedJobs: Math.max(0, state.jobs.length - RECEIVE_DIAGNOSTIC_LIMIT),
      recent: state.jobs.slice(-RECEIVE_DIAGNOSTIC_LIMIT).map(receiveJobOutcome),
    },
    ...(QA_MODE ? { qa: {
      enabled: true, armed: Boolean(qaArmed), countdownPending: qaTimer !== null,
      triggered: qaTriggerAt !== null, lastOutcome: qaLastOutcome,
      streamOpenFailure:lastStreamOpenFailure,
      // Relative time to the locally received P2P start notification;
      // filename, member ID, room code and address are intentionally omitted.
      receiveWindows: state.jobs.filter(job => job.qaTriggerAt !== undefined).slice(-6).map(job => ({
        sizeBytes: job.size, status: receiveJobOutcome(job).phase,
        failure: receiveFailureCode(job),
        firstByteAfterTriggerMs: job.wireFirstByteAt === undefined ? null
          : job.wireFirstByteAt - job.qaTriggerAt,
        lastByteAfterTriggerMs: job.wireLastByteAt === undefined ? null
          : job.wireLastByteAt - job.qaTriggerAt,
      })),
    }} : {}),
    peers: [...state.peers.values()].map((peer, index) => ({
      device: index + 1,
      connection: peer.pc?.connectionState ?? 'unknown',
      ice: peer.pc?.iceConnectionState ?? 'unknown',
      channel: peer.channel?.readyState ?? 'none',
      routeVerified: Boolean(peer.verified),
      localReadySent: Boolean(peer.localReadySent),
      peerVerified: Boolean(peer.remoteReady),
      readyRetryAttempts: peer.readyRetryAttempts || 0,
      readyRetriesSent: peer.readyRetriesSent || 0,
      readyEchoesSent: peer.readyEchoesSent || 0,
      remoteHostPairVerified: Boolean(peer.remoteHostPairVerified),
      route: peer.routeInfo,
      readyPathRechecks: peer.readyPathRechecks || 0,
      readyPathRetryable: Boolean(peer.readyPathRetryable),
      lastReadyPathEvidence: peer.lastReadyPathEvidence || null,
      stage: peer.stage || 'unknown',
      attempt: peer.attempt,
      signalingState: peer.pc?.signalingState ?? 'unknown',
      iceGathering: peer.pc?.iceGatheringState ?? 'unknown',
      localDescriptionSet: Boolean(peer.pc?.localDescription),
      remoteDescriptionSet: Boolean(peer.pc?.remoteDescription),
      elapsedSeconds: Math.floor((Date.now() - (peer.startedAt ?? Date.now())) / 1000),
      // From the first RTC peer attempt to P2P-ready; unlike elapsedSeconds,
      // this includes ICE retries and freezes when the handshake completes.
      setupElapsedSeconds: Math.max(0, Math.round(
        ((peer.readyAt ?? Date.now()) - (peer.firstAttemptStartedAt ?? peer.startedAt ?? Date.now())) / 1000)),
      timeToReadySeconds: peer.readyAt === null || peer.readyAt === undefined ? null
        : Math.max(0, Math.round((peer.readyAt - peer.firstAttemptStartedAt) / 1000)),
      iceAttempts: [...peer.attemptHistory, iceAttemptSnapshot(peer,
        peer.ready ? 'ready' : peer.exhaustedAt ? 'exhausted' : 'in-progress')],
      candidatesSent: peer.candidateCount || 0,
      candidatesReceived: peer.remoteCandidateCount || 0,
      canTransfer: Boolean(peer.ready),
      transfer: {
        requestsSent: peer.transferEvents?.['request-file:sent'] || 0,
        requestsReceived: peer.transferEvents?.['request-file:received'] || 0,
        acksSent: peer.transferEvents?.['file-request-ack:sent'] || 0,
        acksReceived: peer.transferEvents?.['file-request-ack:received'] || 0,
        startsSent: peer.transferEvents?.['file-start:sent'] || 0,
        startsReceived: peer.transferEvents?.['file-start:received'] || 0,
        errorsSent: peer.transferEvents?.['file-error:sent'] || 0,
        errorsReceived: peer.transferEvents?.['file-error:received'] || 0,
        sendUnavailable: peer.transferEvents?.['send-unavailable'] || 0,
        sendErrors: peer.transferEvents?.['send-error'] || 0,
        ignoredBeforeReady: peer.transferEvents?.['control-ignored-unready'] || 0,
        duplicateRequests: peer.transferEvents?.['duplicate-request-ignored'] || 0,
        sourceUnavailable: peer.transferEvents?.['source-unavailable'] || 0,
        senderFailures: peer.transferEvents?.['sender-failed'] || 0,
        cancelsSent: peer.transferEvents?.['cancel-file:sent'] || 0,
        cancelsReceived: peer.transferEvents?.['cancel-file:received'] || 0,
        cancelAcksSent: peer.transferEvents?.['file-canceled:sent'] || 0,
        cancelAcksReceived: peer.transferEvents?.['file-canceled:received'] || 0,
        pathRechecksRetried: peer.transferEvents?.['route-check-retried'] || 0,
        pathRecheckScheduledMs: peer.routeRecheckScheduledMs || 0,
        pathRechecksRecovered: peer.transferEvents?.['route-check-recovered'] || 0,
        pathRechecksFailed: peer.transferEvents?.['route-check-failed'] || 0,
        lastPathRecheckCode: peer.lastRouteCheckCode || null,
        lastPathRecheckEvidence: peer.lastRouteCheckEvidence || null,
        lastFailedPath: peer.lastFailedPath || null,
        pathProofRequestsSent: peer.transferEvents?.['route-proof-request:sent'] || 0,
        pathProofRepliesReceived: peer.transferEvents?.['route-proof:received'] || 0,
        catalogsSent: peer.transferEvents?.['file-list:sent'] || 0,
        catalogsReceived: peer.transferEvents?.['file-list:received'] || 0,
        catalogsIgnoredBeforeReady: peer.transferEvents?.['catalog-ignored-unready'] || 0,
        catalogRefreshRequestsSent: peer.transferEvents?.['catalog-refresh-request:sent'] || 0,
        catalogRefreshRequestsReceived: peer.transferEvents?.['catalog-refresh-request:received'] || 0,
        drainRequestsSent: peer.transferEvents?.['file-drain-request:sent'] || 0,
        drainAcksReceived: peer.transferEvents?.['file-drain-ack:received'] || 0,
        drainAckDisposition: drainAckDispositionSnapshot(peer),
        drainPending: Boolean(peer.receiveDrain && !peer.receiveDrain.failed),
        drainFailed: Boolean(peer.receiveDrain?.failed),
        catalogRequestsSent: peer.transferEvents?.['file-list-request:sent'] || 0,
        catalogRequestsReceived: peer.transferEvents?.['file-list-request:received'] || 0,
        ignoredStarts: peer.transferEvents?.['start-ignored-mismatch'] || 0,
        ignoredErrors: peer.transferEvents?.['error-ignored-mismatch'] || 0,
        endsReceived: peer.transferEvents?.['file-end:received'] || 0,
        endsIgnored: peer.transferEvents?.['end-ignored'] || 0,
        endsSizeMismatch: peer.transferEvents?.['end-size-mismatch'] || 0,
        endsChecksumMismatch: peer.transferEvents?.['end-checksum-mismatch'] || 0,
        endsVerified: peer.transferEvents?.['end-verified'] || 0,
        endsChecksumError: peer.transferEvents?.['end-checksum-error'] || 0,
        binaryIgnored: peer.transferEvents?.['binary-ignored'] || 0,
        binaryIgnoredReasons: {
          notReady: peer.transferEvents?.['binary-ignored:not-ready'] || 0,
          noActiveJob: peer.transferEvents?.['binary-ignored:no-active-job'] || 0,
          differentPeer: peer.transferEvents?.['binary-ignored:different-peer'] || 0,
          notReceiving: peer.transferEvents?.['binary-ignored:not-receiving'] || 0,
        },
        lastEvent: peer.lastTransferEvent || 'none',
        ...(streamSendSnapshot(peer) ? {streamSend:streamSendSnapshot(peer)} : {}),
        ...(peer.transferEvents?.['stream-stall-reconnect'] ? {streamStallReconnects:peer.transferEvents['stream-stall-reconnect']} : {}),
        activeReceiveStage: state.active?.peerId !== peer.id ? null
          : state.active.status === '等待发送端' ? 'awaiting-response'
          : state.active.status === '发送端已响应，等待文件启动' ? 'awaiting-file-start'
          : state.active.status === '传输中' ? 'receiving'
          : 'other',
      },
      // Fixed status, not arbitrary exception/error text. Structured route
      // codes and ICE counters above retain the troubleshooting evidence.
      reason: peerReadinessText(peer),
    })),
  };
}
// Diagnostic evidence only: a successful addIceCandidate() can still leave ICE
// without a usable or browser-reported candidate pair, especially with mDNS.
function diagnoseIce(peer, stats) {
  const remoteLines = (peer.pc.remoteDescription?.sdp || '').split(/\r?\n/)
    .filter(line => line.startsWith('a=candidate:'));
  const localLines = (peer.pc.localDescription?.sdp || '').split(/\r?\n/)
    .filter(line => line.startsWith('a=candidate:'));
  const mdns = lines => lines.filter(line => /\.local(?=\s|$)/i.test(line)).length;
  const pairs = stats.filter(item => item.type === 'candidate-pair');
  const remoteStats = stats.filter(item => item.type === 'remote-candidate');
  const counts = pairs.reduce((total, pair) => {
    for (const key of ['requestsSent', 'requestsReceived', 'responsesSent', 'responsesReceived']) {
      if (typeof pair[key] === 'number') total[key] += pair[key];
    }
    return total;
  }, { requestsSent: 0, requestsReceived: 0, responsesSent: 0, responsesReceived: 0 });
  const iceState = peer.pc.iceConnectionState;
  let code = 'insufficient-evidence';
  let interpretation = 'ICE 统计不足，需结合另一端的相同轮次诊断';
  if (iceState === 'connected' || iceState === 'completed') {
    code = 'ice-connected';
    interpretation = 'ICE 已建立连接，下一步检查路径验证与 DataChannel';
  } else if (pairs.some(pair => typeof pair.responsesReceived === 'number') &&
             counts.requestsSent > 0 && counts.responsesReceived === 0) {
    code = 'checks-without-response';
    interpretation = '浏览器报告已经发送 ICE 检查，但未报告收到响应；检查网络隔离、UDP 或对端状态';
  } else if (pairs.length === 0 && (peer.acceptedCandidates || 0) > 0 &&
             remoteStats.length === 0 && mdns(remoteLines) > 0) {
    code = 'mdns-resolution-or-candidate-pair-suspected';
    interpretation = '已接收 .local 主机候选，但浏览器未报告远端候选或候选连接对；优先排查 mDNS 解析及网络接口策略（不能据此断定解析失败）';
  } else if (pairs.length === 0 && (peer.remoteCandidateCount || 0) > 0) {
    code = 'no-candidate-pair-reported';
    interpretation = '已收到 ICE 候选，但浏览器未报告连接对；不代表绝对没有执行 ICE 检查';
  } else if (pairs.length > 0) {
    code = 'candidate-pair-reported';
    interpretation = '浏览器报告了候选连接对；根据状态和检查计数继续判断';
  }
  return {
    code, interpretation, iceState,
    localCandidateLines: localLines.length,
    remoteCandidateLines: remoteLines.length,
    localMdnsLines: mdns(localLines),
    remoteMdnsLines: mdns(remoteLines),
    candidatesAcceptedByApi: peer.acceptedCandidates || 0,
    candidatesRejectedByApi: peer.rejectedCandidates || 0,
    remoteCandidateStatsReported: remoteStats.length,
    candidatePairsReported: pairs.length,
    reportedCheckCounters: counts,
    caveat: '浏览器可能隐藏 ICE 地址或省略统计；addIceCandidate 成功不保证地址已解析或网络可达。',
  };
}
// Full evidence is intentionally opt-in. Normal copy diagnostics remain redacted.
async function buildDiagnosticsReport() {
  const summary = diagnosticsSnapshot();
  if (mirroredRoom) return summary;
  if (!FULL_DEBUG) {
    // Include ICE evidence without exposing raw SDP, IP addresses or room credentials.
    const peers = await Promise.all([...state.peers.values()].map(async (peer, index) => {
      let iceDiagnosis;
      try {
        iceDiagnosis = diagnoseIce(peer, [...(await peer.pc.getStats()).values()]);
      } catch {
        iceDiagnosis = {
          code: 'stats-unavailable',
          interpretation: '浏览器未返回 ICE 连接统计，需检查另一端设备',
        };
      }
      return { ...summary.peers[index], iceDiagnosis };
    }));
    return { ...summary, peers };
  }
  const detailedPeers = await Promise.all([...state.peers.values()].map(async (peer, index) => {
    let stats = [];
    let statsError = null;
    try {
      const report = await peer.pc.getStats();
      stats = [...report.values()].map(item => ({ ...item }));
    } catch (error) {
      statsError = String(error);
    }
    const candidates = type => stats.filter(item => item.type === type);
    const pairs = candidates('candidate-pair').map(pair => ({
      id: pair.id, state: pair.state, nominated: pair.nominated, selected: pair.selected,
      localCandidateId: pair.localCandidateId, remoteCandidateId: pair.remoteCandidateId,
      requestsSent: pair.requestsSent, requestsReceived: pair.requestsReceived,
      responsesSent: pair.responsesSent, responsesReceived: pair.responsesReceived,
      bytesSent: pair.bytesSent, bytesReceived: pair.bytesReceived,
    }));
    return {
      device: index + 1, id: peer.id, name: peer.name, generation: peer.generation,
      initiator: peer.initiator, attempt: peer.attempt, stage: peer.stage,
      handshake: {
        localPathVerified: peer.verified, localReadySent: peer.localReadySent,
        remoteReadyReceived: peer.remoteReady,
        remoteHostPairVerified: peer.remoteHostPairVerified, transferReady: peer.ready,
      },
      localDescription: peer.pc.localDescription?.toJSON?.() ?? peer.pc.localDescription ?? null,
      remoteDescription: peer.pc.remoteDescription?.toJSON?.() ?? peer.pc.remoteDescription ?? null,
      receivedCandidates: peer.remoteCandidateCount || 0,
      acceptedCandidates: peer.acceptedCandidates || 0,
      rejectedCandidates: peer.rejectedCandidates || 0,
      queuedRemoteCandidates: peer.candidates,
      pendingLocalCandidates: peer.localCandidates,
      iceSummary: {
        localCandidates: candidates('local-candidate'),
        remoteCandidates: candidates('remote-candidate'),
        candidatePairs: pairs,
        transports: candidates('transport'),
      },
      statsError,
      iceDiagnosis: diagnoseIce(peer, stats),
      stats,
    };
  }));
  return {
    ...summary,
    fullDebug: true,
    capturedAt: new Date().toISOString(),
    userAgent: navigator.userAgent,
    room: { code: state.code, id: state.id, name: deviceName(), token: state.token, generation: state.generation },
    detailedPeers,
    events: debugEvents.slice(),
  };
}
function renderDiagnostics() {
  scheduleRoomView();
  const panel = $('diagnostics-panel');
  if (panel.hidden) return;
  const data = diagnosticsSnapshot();
  const root = $('diagnostics-content');
  root.replaceChildren();
  const current = roomPresenceConfirmed();
  const full = FULL_DEBUG && !mirroredRoom;
  $('copy-diagnostics').textContent = uiText(full ? '复制完整诊断' : '复制诊断');
  if (mirrorActionsUnavailable()) {
    root.append(elem('p','diagnostic-line',uiText('标签页同步中断，连接状态待确认')));
  }
  const roomEntry = tr(({created:'已创建',joined:'已加入',resumed:'已恢复'})[data.roomEntry] || '未进入',
    ({created:'Created',joined:'Joined',resumed:'Restored'})[data.roomEntry] || 'Not paired');
  const connection = data.signal === 'unknown' ? tr('待确认','Unconfirmed') : current ? tr('已连接','Connected') : tr('未就绪','Not ready');
  root.append(elem('p','diagnostic-line', tr(`配对连接：${connection} · 配对状态：${roomEntry}`, `Connection: ${connection} · Pairing: ${roomEntry}`)));
  const direct = data.peers.filter(peer=>peer.canTransfer).length;
  root.append(elem('p','diagnostic-line',current
    ? tr(`在线设备：${data.peerCount} 台 · 可直传：${direct} 台`, `Online: ${data.peerCount} · Ready: ${direct}`)
    : uiText('设备在线状态待确认')));
  if (data.signalKeepalive.retryPending) {
    root.append(elem('p','diagnostic-line',tr('正在二次确认信令连接；已验证直连不受影响。','Rechecking signaling; verified direct connections remain available.')));
  }
  if (data.signalKeepalive.firstMisses) {
    root.append(elem('p','diagnostic-line',tr(
      `心跳延迟：${data.signalKeepalive.firstMisses} 次 · 二次确认恢复：${data.signalKeepalive.recoveredAfterMiss} 次`,
      `Delayed heartbeats: ${data.signalKeepalive.firstMisses} · Recovered on recheck: ${data.signalKeepalive.recoveredAfterMiss}`)));
  }
  if (data.signalErrors || data.signalKeepalive.timeouts) {
    root.append(elem('p','diagnostic-line',tr(`连接异常：${data.signalErrors} 次 · 心跳超时：${data.signalKeepalive.timeouts} 次`, `Connection errors: ${data.signalErrors} · Timeouts: ${data.signalKeepalive.timeouts}`)));
  }
  root.append(elem('p','diagnostic-line',uiText(full
    ? '完整调试报告含配对凭据、网络地址及文件名，请勿公开分享。'
    : '如遇连接或接收问题，可复制脱敏诊断。')));
  if (!QA_MODE && !FULL_DEBUG) return;
  root.append(elem('p', 'diagnostic-line',
    tr(`信令：${data.signal} · 配对状态：${roomEntry} · 心跳响应 ${data.signalKeepalive.acksReceived}/${data.signalKeepalive.sent} · 超时 ${data.signalKeepalive.timeouts} · 断开 ${data.signalKeepalive.disconnects} · 自动重连 ${data.signalKeepalive.reconnectsScheduled}`,
      `Signaling: ${data.signal} · Pairing: ${roomEntry} · Heartbeat ${data.signalKeepalive.acksReceived}/${data.signalKeepalive.sent} · Timeouts ${data.signalKeepalive.timeouts} · Disconnects ${data.signalKeepalive.disconnects} · Reconnects ${data.signalKeepalive.reconnectsScheduled}`)));
  if (data.signalErrors) {
    root.append(elem('p', 'diagnostic-line',
      tr(`信令错误：${data.signalErrors} · ${data.lastSignalError}`, `Signaling errors: ${data.signalErrors}`)));
  }
  for (const peer of data.peers) {
    const line = elem('p', 'diagnostic-line');
    line.append(elem('strong', '', tr(`设备 ${peer.device}  `,`Device ${peer.device}  `)));
    line.append(document.createTextNode(`${peer.connection} / ${peer.ice} / ${peer.channel} · ${peer.stage} · ${uiText(peer.reason || '等待直连')}`));
    root.append(line);
    if (peer.route) {
      root.append(elem('p', 'diagnostic-line', tr(`路径：${peer.route.code}（本地 ${peer.route.localAddressKind} / 远端 ${peer.route.remoteAddressKind}）`,
        `Path: ${peer.route.code} (local ${peer.route.localAddressKind} / remote ${peer.route.remoteAddressKind})`)));
    }
    root.append(elem('p', 'diagnostic-line',
      tr(`第 ${peer.attempt} 次协商 · 累计 ${peer.setupElapsedSeconds} 秒 · ${peer.timeToReadySeconds === null ? '尚未就绪' : `首次就绪耗时 ${peer.timeToReadySeconds} 秒`}`,
        `Attempt ${peer.attempt} · ${peer.setupElapsedSeconds} s elapsed · ${peer.timeToReadySeconds === null ? 'Not ready' : `Ready after ${peer.timeToReadySeconds} s`}`)));
    root.append(elem('p', 'diagnostic-line',
      tr('协商记录：','Attempts: ') + peer.iceAttempts.map(a => `#${a.attempt} ${a.role} ${a.ice}/${a.outcome}`).join(' → ')));
    root.append(elem('p', 'diagnostic-line',
      tr(`文件请求 发/收 ${peer.transfer.requestsSent}/${peer.transfer.requestsReceived} · 确认 发/收 ${peer.transfer.acksSent}/${peer.transfer.acksReceived} · 启动 发/收 ${peer.transfer.startsSent}/${peer.transfer.startsReceived} · 最近 ${peer.transfer.lastEvent}`,
        `Requests sent/received ${peer.transfer.requestsSent}/${peer.transfer.requestsReceived} · ACK ${peer.transfer.acksSent}/${peer.transfer.acksReceived} · Starts ${peer.transfer.startsSent}/${peer.transfer.startsReceived} · Last ${peer.transfer.lastEvent}`)));
  }
}
$('toggle-diagnostics').addEventListener('click', () => {
  const panel = $('diagnostics-panel');
  panel.hidden = !panel.hidden;
  $('toggle-diagnostics').setAttribute('aria-expanded', String(!panel.hidden));
  renderDiagnostics();
});
$('copy-diagnostics').addEventListener('click', async () => {
  const reportData = await buildDiagnosticsReport();
  const full = reportData.fullDebug === true;
  if (full && !await confirmAction(tr('完整诊断','Full diagnostics'),
      '完整调试报告含配对凭据、网络地址及文件名。请勿公开分享。确定复制或下载？',
      tr('继续','Continue'))) return;
  const report = JSON.stringify(reportData, null, 2);
  try { await navigator.clipboard.writeText(report); showToast('诊断已复制'); }
  catch {
    // Mobile Firefox may reject clipboard access. Both report modes can be
    // downloaded locally without sending diagnostics through signaling.
    try {
      const url = URL.createObjectURL(new Blob([report], { type: 'application/json' }));
      const link = document.createElement('a');
      link.href = url;
      link.download = full ? 'samewave-ice-debug.json' : 'samewave-ice-diagnostics.json';
      link.click();
      setTimeout(() => URL.revokeObjectURL(url), 1000);
      notify(full ? '复制受限，已尝试下载完整诊断 JSON' : '复制受限，已尝试下载脱敏诊断 JSON', 'warning');
    } catch { notify('无法复制或下载，请截图诊断区域', 'error'); }
  }
});
// All functional icons reference the locally vendored official Lucide sprite.
function lucideIcon(name, size = 24) {
  const ns = 'http://www.w3.org/2000/svg';
  const svg = document.createElementNS(ns, 'svg');
  for (const [key, value] of Object.entries({'data-lucide':name, width:String(size), height:String(size),
    viewBox:'0 0 24 24', fill:'none', stroke:'currentColor', 'stroke-width':'2',
    'stroke-linecap':'round', 'stroke-linejoin':'round', 'aria-hidden':'true'})) {
    svg.setAttribute(key, value);
  }
  const use = document.createElementNS(ns, 'use');
  use.setAttribute('href', '/static/lucide.svg#' + name);
  svg.append(use);
  return svg;
}
function fileDirectionIcon(direction) {
  const icon = elem('span', 'file-icon');
  icon.setAttribute('aria-hidden', 'true');
  icon.append(lucideIcon(direction === 'up' ? 'file-up' : 'file-down', 20));
  return icon;
}
// Both file panels use the same controller and DOM at every width. Tabs
// only change visibility; receiving, wake locks and mirrored views continue.
function syncFileTabs() {
  const narrow = Boolean(window.matchMedia?.('(max-width: 860px)')?.matches);
  const tabs = $('file-tabs'), summary = $('receive-tab-status');
  tabs.hidden = !narrow;
  // Move the existing status, not a second live region. Keep it accessible
  // above the list on desktop and beside the file tabs on mobile.
  if (summary.parentElement) {
    if (narrow && summary.parentElement !== tabs) tabs.append(summary);
    else if (!narrow && summary.parentElement === tabs) $('incoming-requests').before(summary);
  }
  for (const name of ['share', 'receive']) {
    const tab = $(name + '-tab'), panel = $(name + '-panel');
    const selected = fileTab === name;
    tab.setAttribute('aria-selected', String(selected));
    tab.tabIndex = selected ? 0 : -1;
    panel.hidden = narrow && !selected;
    if (narrow) {
      panel.setAttribute('role', 'tabpanel');
      panel.setAttribute('aria-labelledby', name + '-tab');
    } else {
      panel.removeAttribute('role');
      panel.setAttribute('aria-labelledby', name + '-panel-title');
    }
  }
}
function selectFileTab(name) {
  fileTab = name;
  syncFileTabs();
}
for (const name of ['share', 'receive']) {
  const tab = $(name + '-tab');
  tab.addEventListener('click', () => selectFileTab(name));
  tab.addEventListener('keydown', event => {
    if (!['ArrowLeft','ArrowRight','Home','End'].includes(event.key)) return;
    event.preventDefault();
    const next = event.key === 'Home' ? 'share' : event.key === 'End' ? 'receive'
      : name === 'share' ? 'receive' : 'share';
    selectFileTab(next);
    $(next + '-tab').focus();
  });
}
window.matchMedia?.('(max-width: 860px)')?.addEventListener?.('change', syncFileTabs);
function renderSentFiles() {
  scheduleRoomView();
  const container = $('sent-files');
  container.replaceChildren();
  const shared = state.ownOffers.flatMap(offer => offer.files.map(file => ({ ...file, offerId: offer.offerId })));
  $('shared-count').textContent = fileCountText(shared.length);
  $('share-tab-count').textContent = String(shared.length);
  container.hidden = shared.length === 0;
  $('drop-zone').dataset.compact = String(shared.length > 0);
  const present = roomPresenceConfirmed();
  const readyCount = [...state.peers.values()].filter(peer => peer.ready).length;
  const availability = $('shared-availability');
  availability.hidden = !shared.length || (present && readyCount > 0);
  availability.textContent = !present ? tr('连接恢复后可接收','Available after reconnecting')
    : tr('等待设备连接后可接收','Available when devices connect');
  for (const file of shared.slice().reverse()) {
    const line = elem('div', 'file-row');
    line.append(fileDirectionIcon('up'));
    const info = elem('div', 'item-info');
    info.append(elem('strong', '', file.name), elem('span', '', humanSize(file.size)));
    line.append(info);
    const button = addButton(line, '撤回',
      () => withdrawSharedFile(file.offerId, file.id), 'quiet-button small-button');
    button.disabled = mirrorActionsUnavailable();
    container.append(line);
  }
}
// Screen Wake Lock is a best-effort foreground convenience, not a
// background execution guarantee. Scope it to the current receive task.
// Never retry continuously after OS denial/release or keep the screen on
// while merely paired, waiting for reconnection, or after explicit Leave.
let receiveWakeSentinel = null, receiveWakePending = false;
let receiveWakeWanted = false, receiveWakeAttempted = false, receiveWakeEpoch = 0;
let receiveWakePageHidden = false;
function receiveWakeSnapshot() {
  return {
    supported: typeof navigator.wakeLock?.request === 'function',
    requested: receiveWakeWanted && receiveWakeAttempted,
    active: Boolean(receiveWakeSentinel && !receiveWakeSentinel.released),
  };
}
function syncReceiveWakeLock() {
  const wanted = !receiveWakePageHidden && document.visibilityState === 'visible' &&
    Boolean(state.code && !state.leaving && state.active &&
      !state.active.cancelled && !state.active.recovering && !state.active.url &&
      !state.active.streamSession?.stopStatus &&
      !mirrorActionsUnavailable());
  if (wanted !== receiveWakeWanted) {
    receiveWakeWanted = wanted;
    receiveWakeEpoch += 1;
    receiveWakeAttempted = false;
  }
  if (!wanted && receiveWakeSentinel) {
    const old = receiveWakeSentinel;
    receiveWakeSentinel = null;
    void old.release().catch(() => {});
  }
  if (!wanted || receiveWakeSentinel || receiveWakePending ||
      receiveWakeAttempted || !navigator.wakeLock?.request) return;
  receiveWakeAttempted = true;
  receiveWakePending = true;
  const epoch = receiveWakeEpoch;
  void (async () => {
    try {
      const lock = await navigator.wakeLock.request('screen');
      // A delayed permission response must not keep a completed,
      // cancelled, hidden or replaced receive awake.
      if (!receiveWakeWanted || epoch !== receiveWakeEpoch || lock.released) {
        if (!lock.released) await lock.release();
        return;
      }
      receiveWakeSentinel = lock;
      lock.addEventListener('release', () => {
        if (receiveWakeSentinel !== lock) return;
        receiveWakeSentinel = null;
      });
    } catch { /* Unsupported, denied or low battery: file receive still works. */ }
    finally {
      receiveWakePending = false;
      if (epoch !== receiveWakeEpoch) syncReceiveWakeLock();
    }
  })();
}
document.addEventListener?.('visibilitychange', syncReceiveWakeLock);

// Use a native accessible dialog with the same visual treatment as Help.
// Older environments without showModal retain their native confirmation.
async function confirmAction(title, message, actionLabel) {
  const dialog = $('action-confirmation');
  if (typeof dialog.showModal !== 'function') return confirm(uiText(message));
  if (dialog.open) return false;
  $('action-confirm-title').textContent = title;
  $('action-confirm-message').textContent = uiText(message);
  $('action-confirm-accept').textContent = actionLabel;
  $('action-confirm-cancel').textContent = tr('取消','Cancel');
  dialog.returnValue = '';
  return new Promise(resolve => {
    dialog.addEventListener('close', () => resolve(dialog.returnValue === 'confirm'), {once:true});
    dialog.showModal();
  });
}
const receiveActionKeys = new WeakMap();
function replaceReceiveRows(root, rows, focused, next) {
  if (!focused || !next || next.disabled) {
    root.replaceChildren(...rows);
    return;
  }
  // Keep the focused action and its ancestors connected. Replacing and
  // refocusing a control would still announce it on every progress paint.
  const scrollTop = root.scrollTop;
  if (focused.tagName === 'A') {
    if (focused.href !== next.href) focused.href = next.href;
    if (focused.download !== next.download) focused.download = next.download;
  } else {
    // A follower tab's next snapshot may contain a new object for the same job.
    focused.onclick = next.onclick;
  }
  if (focused.textContent !== next.textContent) focused.textContent = next.textContent;
  for (let current = focused; current !== root;) {
    const parent = current.parentNode, nextParent = next.parentNode;
    const siblings = nextParent ? [...nextParent.childNodes] : rows;
    const index = siblings.indexOf(next);
    for (const sibling of [...parent.childNodes]) if (sibling !== current) sibling.remove();
    current.before(...siblings.slice(0, index));
    current.after(...siblings.slice(index + 1));
    current = parent;
    next = nextParent;
  }
  root.scrollTop = scrollTop;
}
function renderRoomFiles() {
  syncReceiveWakeLock();
  if (receiveProgressRenderTimer !== null) clearTimeout(receiveProgressRenderTimer);
  receiveProgressRenderTimer = null;
  lastReceiveRenderAt = performance.now();
  scheduleRoomView();
  receiveRateLabel = null;
  const root = $('incoming-requests');
  const activeElement = document.activeElement;
  const focusedKey = activeElement && receiveActionKeys.get(activeElement);
  const focused = focusedKey && root.contains(activeElement) ? activeElement : null;
  let nextFocused = null;
  const rows = [];
  function trackReceiveAction(node, job, action) {
    const key = JSON.stringify([state.code, job.peerId, job.offerId, job.fileId, action]);
    receiveActionKeys.set(node, key);
    if (focused && key === focusedKey) nextFocused = node;
  }
  const offers = [...state.offers.values()];
  const jobsByFile = new Map(state.jobs.map(job =>
    [`${job.peerId}:${job.offerId}:${job.fileId}`, job]));
  const shownJobs = new Set();
  let receiveCount = 0, pendingCount = 0;

  function appendFileRow(container, file, offer, job, groupActions) {
    const row = elem('div', job ? 'file-row job-row' : 'file-row');
    row.append(fileDirectionIcon('down'));
    const info = elem('div', 'item-info');
    info.append(elem('strong', '', file.name));
    const ordinaryFailed = job && !job.streamMode && job.status.startsWith('失败');
    const retryGate = job && !job.streamMode ? receiveRetryGate(state.peers.get(job.peerId)) : null;
    const retryAvailable = retryGate === 'ready' && Boolean(offer && originalRetryFile(job));
    const streamOrdinaryRetryAvailable = job?.streamMode && offer && canRetryStreamAsOrdinary(job, offer, file);
    if (job) {
      const tone = job.status.startsWith('失败') ? ' failed' : job.streamSaved ? ' saved' : '';
      const showProgress = !job.cancelled && !job.url && !job.streamSaved &&
        (job.status === '传输中' || (job.recovering && job.received > 0) ||
          ['正在验证已接收的数据','正在从断点继续接收'].includes(job.status));
      const status = job.url ? '可保存' : job.streamSaved ? '已保存' : job.status;
      const size = showProgress ? `${humanSize(job.received)} / ${humanSize(job.size)}` : humanSize(job.size);
      let statusText = uiText(status);
      if (ordinaryFailed && !job.url && !retryAvailable) {
        if (retryGate === 'offline') statusText = tr('发送设备已离线，重新连接后可再次接收',
          'Sending device offline. Reconnect to receive again.');
        else if (retryGate === 'pair-again') statusText = tr('上次传输未确认结束，请重新配对',
          'The previous transfer did not finish. Pair again.');
        else if (retryGate === 'unavailable') statusText = tr('直连暂不可用，请重新配对',
          'Direct connection unavailable. Pair again.');
        else if (retryGate === 'waiting') statusText = tr('暂无法重试，等待直连就绪',
          'Retry unavailable until the devices reconnect.');
        else statusText = tr('原文件暂不可用，请发送端重新分享',
          'Original file unavailable. Ask the sender to share it again.');
      }
      info.append(elem('span', 'transfer-status' + tone, `${statusText} · ${size}`));
      if (streamOrdinaryRetryAvailable) {
        info.append(elem('span', '', uiText('将从头接收，可能占用更多内存。')));
      }
      if (showProgress) {
        const progress = elem('div', 'progress');
        const percent = job.size ? Math.min(100, job.received / job.size * 100) : 0;
        progress.setAttribute('role', 'progressbar');
        progress.setAttribute('aria-label', tr('接收进度', 'Receive progress'));
        progress.setAttribute('aria-valuemin', '0');
        progress.setAttribute('aria-valuemax', '100');
        progress.setAttribute('aria-valuenow', String(Math.round(percent)));
        const bar = elem('div');
        bar.style.width = `${percent}%`;
        progress.append(bar);
        info.append(progress);
      }
      if (showsReceiveRate(job)) {
        const rate = elem('span','transfer-rate',receiveRateText(job));
        info.append(rate);
        receiveRateLabel = {job,node:rate};
      }
      if (job.url && job.size === 0) {
        info.append(elem('span', '', uiText('空文件（0 B）可能无法在部分设备保存；校验通过不代表已保存到本地')));
      }
    } else {
      info.append(elem('span', '', humanSize(file.size)));
    }
    row.append(info);
    const actions = elem('div', 'job-actions');
    if (!job && file.status === 'pending') {
      const button = addButton(actions, '接收', () => acceptFile(offer, file));
      button.disabled = mirrorActionsUnavailable() || !state.peers.get(offer.peerId)?.ready;
      if (!button.disabled) groupActions.ordinary = true;
      if (offer && streamUiPeer(offer) && typeof window.showSaveFilePicker === 'function') {
        const peer = state.peers.get(offer.peerId);
        if (peer.streamReceiveVersion === STREAM_VERSION) {
          const stream = addButton(actions,'接收并保存（测试）',()=>chooseStreamFile(offer,file),'secondary small-button');
          stream.disabled = streamPickerDisabled(offer,file);
        } else {
          addStreamProbeButton(actions, offer, peer);
          groupActions.probe = true;
        }
      }
    } else if (job?.streamSaved) {
      // Confirmed save is already described in the row; only record cleanup remains.
    } else if (job?.url) {
      const link = elem('a', 'download-link', uiText('保存'));
      link.href = job.url;
      link.download = job.name;
      trackReceiveAction(link, job, 'save');
      actions.append(link);
    } else if (job && (job.recovering || state.active === job || state.queue.includes(job))) {
      if (!job.cancelled && !job.streamSession?.stopStatus) {
        const button = elem('button', 'secondary small-button', uiText('取消'));
        button.type = 'button';
        button.onclick = () => cancelJob(job);
        button.disabled = mirrorActionsUnavailable();
        trackReceiveAction(button, job, 'cancel');
        actions.append(button);
      }
    } else if (job && offer && (job.status.startsWith('失败') || job.status === '已取消')) {
      if (job.streamMode) {
        if (offer && streamUiPeer(offer) && typeof window.showSaveFilePicker === 'function') {
          const peer = state.peers.get(offer.peerId);
          if (peer.streamReceiveVersion === STREAM_VERSION) {
            const button = addButton(actions,'重新选择保存位置',()=>chooseStreamFile(offer,file),'secondary small-button');
            button.disabled = streamPickerDisabled(offer,file);
          } else {
            addStreamProbeButton(actions, offer, peer);
            groupActions.probe = true;
          }
        }
        if (streamOrdinaryRetryAvailable) {
          groupActions.ordinary = true;
          const button = addButton(actions,'改用普通接收',()=>retryStreamAsOrdinary(job,offer,file),'secondary small-button');
          trackReceiveAction(button, job, 'retry-ordinary');
        }
      } else if (retryAvailable) {
        const button = elem('button', 'secondary small-button', uiText('重试'));
        button.type = 'button';
        button.onclick = () => retryJob(job);
        trackReceiveAction(button, job, 'retry');
        actions.append(button);
      }
    } else if (!job) {
      actions.append(elem('span', file.status === 'complete' ? 'chip ready' : file.status === 'failed' ? 'chip failed' : 'chip',
        uiText(({ queued: '已加入队列', complete: '已接收', failed: '接收失败' })[file.status] || file.status)));
    }
    row.append(actions);
    container.append(row);
  }

  // All current offers and retained local receive jobs use the same
  // source-device grouping. A withdrawn/offline source must never hide
  // a completed cache or recovering receive, or create a history list.
  const entriesByPeer = new Map();
  const entriesFor = peerId => {
    if (!entriesByPeer.has(peerId)) entriesByPeer.set(peerId, []);
    return entriesByPeer.get(peerId);
  };
  for (const offer of offers) {
    const entries = entriesFor(offer.peerId);
    for (const file of offer.files) {
      const job = jobsByFile.get(`${offer.peerId}:${offer.offerId}:${file.id}`);
      if (job) shownJobs.add(job);
      entries.push({offer, file, job});
    }
  }
  for (const job of state.jobs) {
    if (!shownJobs.has(job)) entriesFor(job.peerId).push({offer:null, file:job, job});
  }
  for (const [peerId, entries] of entriesByPeer) {
    const peer = state.peers.get(peerId);
    const group = elem('div', 'request');
    const top = elem('div', 'request-head');
    top.append(elem('strong', '', peer ? peerDisplayName(peer) : uiText('已离线设备')),
      elem('small', '', fileCountText(entries.length)));
    group.append(top);
    const groupActions = {probe:false, ordinary:false};
    for (const {offer, file, job} of entries) {
      appendFileRow(group, file, offer, job, groupActions);
      receiveCount += 1;
    }
    if (groupActions.probe && streamProbePhase(peer) === 'unconfirmed') {
      const hint = elem('div', 'item-info stream-probe-feedback');
      hint.append(elem('span', '', groupActions.ordinary ?
        tr('未确认对端支持流式接收，可使用普通接收。', 'Couldn’t confirm streaming support. You can still use Receive.') :
        tr('未确认对端支持流式接收。', 'Couldn’t confirm streaming support.')));
      group.append(hint);
    }
    // Retained jobs are not live shares and cannot join Receive all.
    const pending = entries.filter(({offer, file}) => offer && file.status === 'pending');
    pendingCount += pending.length;
    if (pending.length > 1) {
      const foot = elem('div', 'request-footer');
      const button = addButton(foot, tr(`接收全部 (${pending.length})`, `Receive all (${pending.length})`),
        () => pending.forEach(({ offer, file }) => acceptFile(offer, file)),
        'primary small-button');
      button.disabled = mirrorActionsUnavailable() || !peer?.ready;
      group.append(foot);
    }
    rows.push(group);
  }

  $('request-count').textContent = fileCountText(receiveCount);
  const clearCache = $('clear-download-cache');
  clearCache.hidden = !state.jobs.some(canClearReceiveCache);
  clearCache.disabled = mirrorActionsUnavailable();
  $('receive-tab-count').textContent = String(receiveCount);
  const counts = {receiving:0, waiting:0, queued:0, reconnecting:0, retrying:0, verifying:0, saving:0};
  const queued = new Set(state.queue);
  for (const job of state.jobs) {
    if (job.url) counts.saving += 1;
    else if (job.cancelled) continue;
    else if (job.recovering) {
      if (job.status.startsWith('恢复传输受阻，')) counts.retrying += 1;
      else counts.reconnecting += 1;
    } else if (queued.has(job)) counts.queued += 1;
    else if (state.active === job) {
      if (job.status === '传输中') counts.receiving += 1;
      else if (['等待发送端','发送端已响应，等待文件启动'].includes(job.status)) counts.waiting += 1;
      else if (['校验中','正在验证已接收的数据'].includes(job.status)) counts.verifying += 1;
    }
  }
  const {receiving, waiting, queued:queuedCount, reconnecting, retrying, verifying, saving} = counts;
  const parts = [
    pendingCount ? tr(`${pendingCount} 待接收`, `${pendingCount} to receive`) : '',
    receiving ? tr(`${receiving} 正在接收`, `${receiving} receiving`) : '',
    waiting ? tr(`${waiting} 等待发送方`, `${waiting} waiting for sender`) : '',
    queuedCount ? tr(`${queuedCount} 排队中`, `${queuedCount} queued`) : '',
    reconnecting ? tr(`${reconnecting} 等待重连`, `${reconnecting} waiting to reconnect`) : '',
    retrying ? tr(`${retrying} 等待重试`, `${retrying} waiting to retry`) : '',
    verifying ? tr(`${verifying} 校验中`, `${verifying} verifying`) : '',
    saving ? tr(`${saving} 可保存`, `${saving} ready to save`) : '',
  ].filter(Boolean);
  const summary = $('receive-tab-status');
  const status = parts.join(' · ');
  if (summary.textContent !== status) summary.textContent = status;
  summary.hidden = !status;
  if (!receiveCount) rows.push(elem('p', 'empty', uiText('暂无文件')));
  replaceReceiveRows(root, rows, focused, nextFocused);
  syncReceiveRateTicker();
  qaRender();
}

$('clear-download-cache').onclick = () => { void confirmClearDownloadCaches(); };
$('qa-panel').hidden = !QA_MODE;
$('qa-arm').onclick = qaArmSelected;
$('qa-start').onclick = qaStartAll;
$('qa-cancel').onclick = qaCancelPlan;
if (QA_MODE) qaRender();

updateDeviceAvatar();
for (const [buttonId, labelId, avatarId] of [
  ['edit-home-device-name', 'home-device-label', 'home-device-avatar'],
  ['edit-device-name', 'my-device-label', 'my-device-avatar'],
]) {
  const label = $(labelId);
  $(buttonId).onclick = () => beginDeviceNameEdit(labelId);
  label.addEventListener('keydown', event => {
    if (event.key === 'Enter') {
      event.preventDefault();
      finishDeviceNameEdit(labelId);
      label.blur();
    } else if (event.key === 'Escape') {
      event.preventDefault();
      finishDeviceNameEdit(labelId, true);
      label.blur();
    }
  });
  label.addEventListener('beforeinput', event => {
    if (event.inputType === 'insertParagraph' || event.inputType === 'insertLineBreak') event.preventDefault();
  });
  label.addEventListener('input', () => {
    paintDeviceAvatar($(avatarId), label.textContent.trim() || deviceName());
  });
  label.addEventListener('blur', () => finishDeviceNameEdit(labelId));
}
// Long and alphabetic codes need predictable glyph widths, including W/M.
function sizeHomeCode() {
  const input = $('room-code-input');
  const value = String(input.value || '');
  input.dataset.wideCode = String(value.length > 4 || /[A-Z]/i.test(value));
  input.dataset.extendedCode = String(value.length > 9);
  input.style.width = Math.max(4.35, value.length + .65) + 'ch';
}
function setRoomCodeDisplay(code) {
  const label = $('room-name');
  const value = String(code || '');
  label.textContent = value;
  label.dataset.wideCode = String(value.length > 4 || /[A-Z]/i.test(value));
  label.dataset.longCode = String(value.length > 4);
  label.dataset.extendedCode = String(value.length > 9);
}
const codeInput = $('room-code-input');
function setCodeError(invalid) {
  $('pairing-code-error').hidden = !invalid;
  codeInput.setAttribute('aria-invalid', String(invalid));
}
let codeInputRevision = 0;
async function suggestCode() {
  const current = codeInput.value, revision = codeInputRevision;
  try {
    const response = await fetch('/api/suggest-code', { cache: 'no-store' });
    if (!response.ok) throw new Error('暂时无法获取新配对码');
    const { code } = await response.json();
    if (codeInputRevision === revision && codeInput.value === current) { codeInput.value = normalizeRoomCode(code); sizeHomeCode(); }
  } catch { /* Keep the locally generated four-digit fallback. */ }
}
const priorSession = remembered();
let priorMirrorCode = null;
try {
  const stored = sessionStorage.getItem('lan-room-mirror-code');
  if (stored !== null) {
    if (typeof stored === 'string' && stored === normalizeRoomCode(stored)) priorMirrorCode = stored;
    else sessionStorage.removeItem('lan-room-mirror-code');
  }
} catch {
  try { sessionStorage.removeItem('lan-room-mirror-code'); }
  catch { /* Storage may be blocked. */ }
}
const sharedCode = parseRoomShareHash(location.hash);
if (sharedCode) {
  codeInput.value = sharedCode;
} else if (priorSession?.code && /^[A-Z0-9]{4,16}$/.test(priorSession.code)) {
  codeInput.value = priorSession.code;
} else if (priorMirrorCode && /^[A-Z0-9]{4,16}$/.test(priorMirrorCode)) {
  codeInput.value = priorMirrorCode;
} else {
  codeInput.value = generateRandomRoomCode();
  suggestCode();
}
sizeHomeCode();
// Consume only a recognized invitation when the user edits or enters.
// A fragment-only navigation on the home page may fill the input, but
// never opens a socket or switches an already active room.
function clearRoomShareHash() {
  if (!parseRoomShareHash(location.hash)) return;
  try { history.replaceState(history.state, '', location.pathname + location.search); }
  catch { /* The room entry still works if history is unavailable. */ }
}
window.addEventListener('hashchange', () => {
  const code = parseRoomShareHash(location.hash);
  if (code && !state.code && !ownerRoomChannel && !mirroredRoom && !$('enter-room').disabled) {
    setCodeError(false);
    codeInputRevision++;
    codeInput.value = code;
    sizeHomeCode();
  }
});
$('regenerate-code').onclick = () => {
  setCodeError(false);
  codeInputRevision++;
  clearRoomShareHash();
  codeInput.value = generateRandomRoomCode();
  sizeHomeCode();
  suggestCode();
};
codeInput.oninput = event => {
  setCodeError(false);
  codeInputRevision++;
  clearRoomShareHash();
  event.target.value = event.target.value.toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 16);
  sizeHomeCode();
};
codeInput.addEventListener('keydown', event => {
  if (event.key !== 'Enter' || event.isComposing) return;
  event.preventDefault();
  if (!$('enter-room').disabled) void $('enter-room').onclick();
});
$('enter-room').onclick = async () => {
  if ($('enter-room').disabled) return;
  let code;
  try { code = normalizeRoomCode(codeInput.value); }
  catch {
    setCodeError(true);
    codeInput.focus();
    return;
  }
  setCodeError(false);
  try {
    codeInputRevision++;
    clearRoomShareHash();
    currentRoomExitRevision = readRoomExitRevision(code);
    setEntryLoading(true);
    const acquired = await acquireRoomTab(code);
    if (readRoomExitRevision(code) !== currentRoomExitRevision) {
      if (acquired) releaseRoomTab(false);
      currentRoomExitRevision = null;
      setEntryLoading(false);
      feedback(''); notify('已断开配对，请重新连接');
      return;
    }
    if (!acquired) {
      await openMirroredRoom(code);
      return;
    }
    startOwnerRoomChannel(code);
    const action = { type: 'enter', code, name: deviceName() };
    const session = remembered();
    if (session?.code === code) { action.id = session.id; action.token = session.token; }
    connect(action);
  } catch (e) {
    releaseRoomTab();
    setEntryLoading(false);
    feedback('');
    const message = canonicalUiText(e?.message);
    notify(Object.hasOwn(englishMessages, message) ? message : '无法完成配对，请检查网络后重试', 'error');
  }
};
function leaveRoomLocally() {
  if (mirroredRoom) {
    closeMirroredRoom();
    currentRoomExitRevision = null;
    feedback(''); notify('已断开配对');
    return;
  }
  if (!state.code && !ownerRoomChannel) return;
  state.leaving = true;
  lastStreamOpenFailure = null;
  stopReconnect();
  stopSignalKeepalive();
  signalRecover = null;
  qaCancelPlan();
  reconnectAttempts = 0;
  forgetRoom();
  for (const job of state.jobs) {
    if (job.streamSession) stopStreamReceive(job,'失败：已断开配对',true);
    if (job.timer) clearTimeout(job.timer);
    if (job.handoffRetryTimer) clearTimeout(job.handoffRetryTimer);
    job.timer = null;
    job.handoffRetryTimer = null;
    job.verification = null;
    job.receiveHash = null;
    job.chunks = [];
    if (job.url) URL.revokeObjectURL(job.url);
    job.url = null;
    job.blob = null;
  }
  state.jobs = []; state.queue = []; state.active = null; state.offers.clear(); state.outbound.clear();
  state.ownOffers = [];
  state.ws?.close(); state.ws = null;
  // No automatic takeover on an explicit Leave; every mirror is exiting.
  releaseRoomTab(false);
  for (const peer of state.peers.values()) {
    clearTimeout(peer.connectTimer);
    clearTimeout(peer.receiveDrain?.timer);
    clearStreamProbe(peer);
    peer.pc.close();
  }
  state.peers.clear();
  state.code = ''; state.id = ''; state.token = '';
  state.generation = ''; state.lastRoomEntry = null;
  closedTransferHistory.length = 0;
  currentRoomExitRevision = null;
  setEntryLoading(false);
  showRoom(false); syncReceiveWakeLock(); renderPeers(); renderSentFiles(); feedback(''); notify('已断开配对');
}
async function leaveRoomEverywhere() {
  const code = mirroredRoom?.code || state.code;
  if (!code) return;
  const revision = currentRoomExitRevision;
  if (state.active && !await confirmAction(tr('退出配对','Exit pairing'),
      '当前有文件正在传输，退出将中断此任务。确定退出？', tr('退出','Exit'))) return;
  if ((mirroredRoom?.code || state.code) !== code || currentRoomExitRevision !== revision) return;
  // Persistent room-scoped revision closes tabs delayed by background
  // throttling and prevents their queued Web Lock from reviving this room.
  try { window.localStorage.setItem(roomExitKey(code), crypto.randomUUID()); }
  catch { /* BroadcastChannel still reaches active tabs. */ }
  (mirroredRoom?.channel || ownerRoomChannel?.channel)?.postMessage({
    type: 'leave-all', code,
  });
  leaveRoomLocally();
}
$('leave-room').onclick = leaveRoomEverywhere;
window.addEventListener('storage', event => {
  const code = mirroredRoom?.code || state.code;
  if (code && event.key === roomExitKey(code) &&
      event.newValue !== null && event.newValue !== currentRoomExitRevision) {
    leaveRoomLocally();
  }
});
$('copy-room-link').onclick = async () => {
  if (!state.code) return;
  let link;
  try { link = createRoomShareLink(location.origin, state.code); }
  catch { notify('无法生成邀请链接', 'error'); return; }
  try {
    await navigator.clipboard.writeText(link);
    if (lastFeedbackText.startsWith('邀请链接：')) feedback('');
    showToast('邀请链接已复制');
  } catch {
    feedback(`邀请链接：${link}`);
    showToast('无法自动复制，请手动复制邀请链接', 'warning');
  }
};
$('drop-zone').addEventListener('click', () => {
  const picker = $('send-files');
  picker.value = '';
  picker.click();
});
const dropZone = $('drop-zone');
dropZone.addEventListener('dragover', event => {
  if (!event.dataTransfer?.types.includes('Files')) return;
  event.preventDefault();
  dropZone.classList.add('is-dragover');
});
dropZone.addEventListener('dragleave', () => dropZone.classList.remove('is-dragover'));
dropZone.addEventListener('drop', event => {
  event.preventDefault();
  dropZone.classList.remove('is-dragover');
  const files = [...(event.dataTransfer?.files ?? [])];
  if (files.length) shareFiles(files);
});
$('send-files').addEventListener('change', event => {
  const files = [...event.target.files];
  event.target.value = '';
  if (files.length) shareFiles(files);
});
window.addEventListener('beforeunload', event => {
  if (state.active) { event.preventDefault(); event.returnValue = ''; }
});
window.addEventListener('pageshow', event => {
  receiveWakePageHidden = false;
  syncReceiveWakeLock();
  if (event.persisted && state.active) renderRoomFiles();
});
window.addEventListener('pagehide', () => {
  receiveWakePageHidden = true;
  syncReceiveWakeLock();
  // Uncommitted comparisons do not transfer ownership to another tab.
  invalidatePendingShares();
  stopReceiveRateTicker();
  // A tab/window close does not remove the logical device's shared files.
  // The controller republishes its existing File handles to surviving tabs
  // before its Web Lock is released; a mirror simply closes.
  // A pending picker/permission promise may return after BFCache restore.
  // Its old gesture must not start a new transfer after pagehide.
  streamPickerLifecycle++;
  // pagehide may enter the back-forward cache: it is not proof the old
  // DataChannel is gone. Keep the terminal barrier even when suspended.
  if (!mirroredRoom && state.active?.streamSession) {
    stopStreamReceive(state.active,'失败：标签页关闭，请检查目标文件');
  }
  if (!mirroredRoom && ownerRoomChannel) {
    broadcastRoomHandoff();
    broadcastRoomView();
  }
});


// Presentation controls; real pairing and transport remain in the controller above.
if (document.documentElement && typeof document.querySelectorAll === 'function') {
  const root = document.documentElement;
  const guide = $('home-guide');
  try {
    homeEnglish = window.localStorage.getItem('orbit-pair-language') === 'en';
    root.dataset.homeTheme = window.localStorage.getItem('orbit-pair-theme') === 'dark' ? 'dark' : 'light';
  } catch { root.dataset.homeTheme = 'light'; }
  const texts = [...document.querySelectorAll('[data-home-en]')].map(node => [node, node.textContent, node.dataset.homeEn]);
  const aria = [...document.querySelectorAll('[data-home-aria-en]')].map(node => [node, node.getAttribute('aria-label'), node.dataset.homeAriaEn]);
  const hints = [...document.querySelectorAll('[data-home-title-en]')].map(node => [node, node.title, node.dataset.homeTitleEn]);
  const applyHomePresentation = () => {
    for (const [node, zh, en] of texts) node.textContent = homeEnglish ? en : zh;
    for (const [node, zh, en] of aria) {
      node.setAttribute('aria-label', homeEnglish ? en : zh);
      if (node.tagName === 'BUTTON') node.title = homeEnglish ? en : zh;
    }
    for (const [node, zh, en] of hints) node.title = homeEnglish ? en : zh;
    const langLabel = homeEnglish ? '切换为中文' : 'Switch to English';
    const dark = root.dataset.homeTheme === 'dark';
    const themeLabel = homeEnglish ? (dark ? 'Switch to light mode' : 'Switch to dark mode') : (dark ? '切换浅色模式' : '切换深色模式');
    for (const id of ['home-language', 'room-language']) {
      $(id).setAttribute('aria-label', langLabel); $(id).title = langLabel;
    }
    for (const id of ['home-theme', 'room-theme']) {
      $(id).setAttribute('aria-label', themeLabel); $(id).title = themeLabel;
    }
    root.lang = homeEnglish ? 'en' : 'zh-CN';
    document.title = homeEnglish ? 'Samewave — Local network file sharing' : 'Samewave — 局域网文件互传';
    setEntryLoading(Boolean($('enter-room').disabled));
  };
  const refreshLocalizedWorkspace = () => {
    paintFeedback();
    $('toast-message').textContent = uiText(lastToastText);
    updateConnectionSummary();
    if (!$('room-screen').hidden) {
      renderPeers();
      renderRoomFiles();
    }
  };
  const toggleLanguage = () => {
    homeEnglish = !homeEnglish;
    try { window.localStorage.setItem('orbit-pair-language', homeEnglish ? 'en' : 'zh'); } catch {}
    applyHomePresentation();
    refreshLocalizedWorkspace();
  };
  $('home-language').onclick = toggleLanguage;
  $('room-language').onclick = toggleLanguage;
  const toggleTheme = () => {
    root.dataset.homeTheme = root.dataset.homeTheme === 'dark' ? 'light' : 'dark';
    try { window.localStorage.setItem('orbit-pair-theme', root.dataset.homeTheme); } catch {}
    applyHomePresentation();
  };
  $('home-theme').onclick = toggleTheme;
  $('room-theme').onclick = toggleTheme;
  const openGuide = () => { if (!guide.open) guide.showModal(); };
  $('home-help').onclick = openGuide;
  $('room-help').onclick = openGuide;
  $('home-guide-close').onclick = () => guide.close();
  guide.addEventListener('click', event => {
    if (event.target !== guide) return;
    const rect = guide.getBoundingClientRect();
    if (event.clientX < rect.left || event.clientX > rect.right || event.clientY < rect.top || event.clientY > rect.bottom) guide.close();
  });
  applyHomePresentation();
  refreshLocalizedWorkspace();
}
