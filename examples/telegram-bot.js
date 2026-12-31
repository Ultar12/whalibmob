'use strict';

// Multi-account Telegram controller for whalibmob primary (mobile) sessions.
//
// grammY and dotenv are installed with the package dependencies.
//
// Environment:
//   TELEGRAM_BOT_TOKEN=<token from BotFather>
//   TELEGRAM_ADMIN_CHAT_ID=<Telegram user/chat ID allowed to control the bot>
// Optional:
//   WA_SESSION_DIR=~/.waSession
//   WA_CODE_METHOD=sms                 # sms, voice, or wa_old
//   WA_DISPLAY_NAME=My Telegram Bot
//
// Commands:
//   <number>                           request registration code automatically
//   Send a .txt/.csv file              load numbers into memory and login one by one
//   /login <number>                    same as sending the number
//   /verify <number> <code>            verify and connect as the primary device
//   /connect <number>                  reconnect a saved primary session
//   /resume                            resume the paused file batch queue
//   /batch-status                      show progress of the loaded file batch
//   /batch-clear                       cancel and clear the loaded file batch
//   /pair <number> <code>              approve a companion's Web pairing code
//   /pair-requests <number>            list pending companion link requests
//   /accounts                          list accounts connected in this process
//   /status [number]                   show primary session/link status
//   /stop <number>                     disconnect that primary client
//
// Keep the session directory private and persistent. Companion approvals from
// this bot do not send message history. The Telegram handler forwards incoming
// text messages to the configured admin chat. Never commit real tokens.

require('dotenv').config();
const os = require('node:os');
const path = require('node:path');
const fs = require('node:fs');
const crypto = require('node:crypto');
const http = require('node:http');
const { Bot } = require('grammy');
const { createKeyedTaskQueue } = require('./registration-queue');
const {
  WhalibmobClient,
  createNewStore,
  loadStore,
  saveStore,
  requestSmsCode,
  verifyCode,
  storeFileFor,
} = require('..');
const LinkCommands = require('../lib/cli/linkCommands');

const token = process.env.TELEGRAM_BOT_TOKEN;
const adminChatId = String(process.env.TELEGRAM_ADMIN_CHAT_ID || '');
const sessionDir = process.env.WA_SESSION_DIR
  ? path.resolve(process.env.WA_SESSION_DIR.replace(/^~(?=$|\/)/, os.homedir()))
  : path.join(os.homedir(), '.waSession');
const codeMethod = String(process.env.WA_CODE_METHOD || 'sms').trim().toLowerCase();

if (!token) throw new Error('Set TELEGRAM_BOT_TOKEN in the environment or a local .env file.');
if (!/^-?\d+$/.test(adminChatId)) {
  throw new Error('Set TELEGRAM_ADMIN_CHAT_ID to the Telegram user/chat ID allowed to control this bot.');
}
if (!['sms', 'voice', 'wa_old'].includes(codeMethod)) {
  throw new Error('WA_CODE_METHOD must be sms, voice, or wa_old.');
}

fs.mkdirSync(sessionDir, { recursive: true, mode: 0o700 });

const bot = new Bot(token);
const clients = new Map();
const connected = new Set();
const pendingCodeReplies = new Map();
const pendingPairReplies = new Map();
const pendingPairApprovals = new Map();

// In-memory state for sequential file batch logins
const batchState = {
  queue: [],
  total: 0,
  processed: 0,
  failed: 0,
  running: false,
  paused: false,
  pausedPhone: null,
  fileName: null,
  lastResult: null,
  progressMessage: null,
};

function authorized(ctx) {
  return String(ctx.chat?.id ?? '') === adminChatId;
}

function notify(text) {
  return bot.api.sendMessage(adminChatId, text);
}

async function answerCallbackBestEffort(ctx, text) {
  try {
    await ctx.answerCallbackQuery({ text });
  } catch (error) {
    const detail = String(error?.description || error?.message || error);
    if (/query is too old|response timeout expired|query ID is invalid/i.test(detail)) return false;
    throw error;
  }
  return true;
}

async function replyOrEdit(ctx, progressMessage, text) {
  if (progressMessage) {
    try {
      return await ctx.api.editMessageText(ctx.chat.id, progressMessage.message_id, text);
    } catch (error) {
      const detail = String(error?.description || error?.message || error);
      if (/message is not modified/i.test(detail)) return progressMessage;
      throw error;
    }
  }
  return ctx.reply(text);
}

async function updateBatchProgress(ctx, text) {
  if (batchState.progressMessage) {
    try {
      await ctx.api.editMessageText(ctx.chat.id, batchState.progressMessage.message_id, text);
      return batchState.progressMessage;
    } catch (error) {
      const detail = String(error?.description || error?.message || error);
      if (/message is not modified/i.test(detail)) return batchState.progressMessage;
      if (/message to edit not found|message can't be edited/i.test(detail)) {
        batchState.progressMessage = await ctx.reply(text);
        return batchState.progressMessage;
      }
      console.error('Batch progress edit failed:', detail);
      return batchState.progressMessage;
    }
  }
  batchState.progressMessage = await ctx.reply(text);
  return batchState.progressMessage;
}

function codeReplyKey(chatId, messageId) {
  return `${chatId}:${messageId}`;
}

function rememberCodeReply(chatId, progressMessage, phone) {
  const now = Date.now();
  for (const [key, pending] of pendingCodeReplies) {
    if (pending.expiresAt <= now) pendingCodeReplies.delete(key);
  }
  while (pendingCodeReplies.size >= 100) {
    pendingCodeReplies.delete(pendingCodeReplies.keys().next().value);
  }
  pendingCodeReplies.set(codeReplyKey(chatId, progressMessage.message_id), {
    phone,
    expiresAt: now + 15 * 60 * 1000,
  });
}

function clearCodeReplies(phone) {
  for (const [key, pending] of pendingCodeReplies) {
    if (pending.phone === phone) pendingCodeReplies.delete(key);
  }
}

function rememberPairReply(chatId, message, phone, invitation) {
  const now = Date.now();
  for (const [key, pending] of pendingPairReplies) {
    if (pending.expiresAt <= now) pendingPairReplies.delete(key);
  }
  while (pendingPairReplies.size >= 100) {
    pendingPairReplies.delete(pendingPairReplies.keys().next().value);
  }
  pendingPairReplies.set(codeReplyKey(chatId, message.message_id), {
    phone,
    invitationId: invitation.id,
    expiresAt: Number.isFinite(invitation.expiresAt) ? invitation.expiresAt : now + 3 * 60 * 1000,
  });
}

function parsePairingReply(value) {
  const parts = String(value || '').trim().toUpperCase().split(/\s+/).filter(Boolean);
  if (parts.length < 1 || parts.length > 2) return null;
  const code = parts[0].replace(/[-\s]/g, '');
  if (!/^[A-HJ-NP-TV-Z1-9]{8}$/.test(code)) return null;
  return { code, selector: parts[1] || null };
}

function normalizeVerificationCode(value) {
  const raw = String(value || '').trim();
  if (!/^\d+(?:-\d+)?$/.test(raw)) return null;
  const code = raw.replace(/-/g, '');
  return /^\d{4,8}$/.test(code) ? code : null;
}

function normalizePhone(value) {
  const phone = String(value || '').replace(/\D/g, '');
  if (!/^\d{7,15}$/.test(phone)) throw new Error('Use an international phone number, 7–15 digits including country code.');
  return phone;
}

function extractPhonesFromText(content) {
  const seen = new Set();
  const phones = [];
  const tokens = String(content || '').split(/[\r\n,;]+/);
  for (const token of tokens) {
    const cleaned = token.trim();
    if (!cleaned) continue;
    const digits = cleaned.replace(/\D/g, '');
    if (/^\d{7,15}$/.test(digits) && !seen.has(digits)) {
      seen.add(digits);
      phones.push(digits);
    }
  }
  return phones;
}

function sessionFile(phone) {
  return storeFileFor(sessionDir, phone);
}

function clearPhoneCache(phone) {
  clearCodeReplies(phone);
  const file = sessionFile(phone);
  if (fs.existsSync(file)) {
    fs.rmSync(file, { force: true });
  }
}

function commandArgs(ctx) {
  return String(ctx.match || '').trim().split(/\s+/).filter(Boolean);
}

async function connectPrimary(phone, ctx, progressMessage) {
  if (clients.has(phone)) {
    await replyOrEdit(ctx, progressMessage, `A WhatsApp client for +${phone} is already running.`);
    return clients.get(phone);
  }
  const store = loadStore(sessionFile(phone));
  if (!store?.registered) {
    await replyOrEdit(ctx, progressMessage, `No registered primary session found for +${phone}. Send the number to start login first.`);
    return null;
  }

  const client = new WhalibmobClient({
    sessionDir,
  });
  clients.set(phone, client);

  client.on('connected', () => {
    connected.add(phone);
    notify(`Primary WhatsApp connected: +${phone}`).catch((error) => console.error('Telegram notification error:', error.message || error));
  });
  client.on('disconnected', () => connected.delete(phone));
  client.on('reconnecting', ({ attempt, delay } = {}) => {
    const details = [Number.isFinite(attempt) ? `attempt ${attempt}` : '', Number.isFinite(delay) ? `retry in ${Math.round(delay / 1000)}s` : '']
      .filter(Boolean).join(', ');
    notify(`WhatsApp +${phone} reconnecting${details ? ` (${details})` : ''}.`).catch((error) => console.error('Telegram notification error:', error.message || error));
  });
  client.on('auth_failure', ({ reason, loggedOut } = {}) => {
    connected.delete(phone);
    if (loggedOut) clients.delete(phone);
    notify(`WhatsApp authentication issue for +${phone}: ${reason || 'Unknown reason'}${loggedOut ? ' The saved session was logged out.' : ''}`)
      .catch((error) => console.error('Telegram notification error:', error.message || error));
  });
  client.on('error', (error) => {
    console.error(`WhatsApp error for +${phone}:`, error.message || error);
    notify(`WhatsApp error for +${phone}: ${error.message || error}`).catch((sendError) => console.error('Telegram notification error:', sendError.message || sendError));
  });
  client.on('message', (msg) => {
    const decoded = msg?.decoded;
    if (decoded?.type !== 'text' || !decoded.text || msg.from === 'status@broadcast') return;
    notify(`WhatsApp +${phone} message\nFrom: ${msg.from}\n\n${decoded.text}`)
      .catch((error) => console.error('Message forwarding error:', error.message || error));
  });
  client.on('primary_link_invitation', (invitation) => {
    const notice = LinkCommands.formatInvitationNotice(invitation);
    notify(`Primary +${phone}: companion link request received.\n${notice}\n\nReply directly to this message with the 8-character code shown in WhatsApp Web. No phone number is needed.`)
      .then((message) => rememberPairReply(adminChatId, message, phone, invitation))
      .catch((error) => console.error('Pairing notice error:', error.message || error));
  });
  client.on('primary_link_progress', (event) => {
    notify(`Primary +${phone}: ${LinkCommands.formatLinkProgress(event)}`)
      .catch((error) => console.error('Link progress notification error:', error.message || error));
  });
  client.on('primary_linked', (event) => {
    notify(`Companion approved for +${phone}. Device ID: ${event.deviceId}; key index: ${event.keyIndex}.`)
      .catch((error) => console.error('Link notification error:', error.message || error));
  });
  client.on('primary_link_error', (event) => {
    notify(`Companion link error for +${phone}: ${event.code || event.message || 'Unknown error'}`)
      .catch((error) => console.error('Link notification error:', error.message || error));
  });

  try {
    await client.init(phone);
    await replyOrEdit(ctx, progressMessage, `Primary session initialized for +${phone}.`);
    return client;
  } catch (error) {
    clients.delete(phone);
    connected.delete(phone);
    await replyOrEdit(ctx, progressMessage, `Could not connect +${phone}: ${error.message || error}`);
    return null;
  }
}

async function beginRegistration(ctx, rawPhone, progressMessage, options = {}) {
  const silent = Boolean(options.silent);
  let phone;
  try {
    phone = normalizePhone(rawPhone);
  } catch (error) {
    const reason = error.message || String(error);
    if (!silent) await replyOrEdit(ctx, progressMessage, reason);
    return { status: 'failed', phone: rawPhone, reason };
  }
  const existing = loadStore(sessionFile(phone));
  if (existing?.registered) {
    if (!silent) await replyOrEdit(ctx, progressMessage, `A registered session exists for +${phone}; connecting it as primary...`);
    const client = await connectPrimary(phone, ctx, silent ? null : progressMessage);
    return { status: client ? 'connected' : 'failed', phone, reason: client ? 'Existing session connected' : 'Connection failed' };
  }

  // Always clear local cached session & reply state before requesting a new code
  clearPhoneCache(phone);

  try {
    const store = createNewStore(phone, {
      name: process.env.WA_DISPLAY_NAME || 'My Telegram WhatsApp Bot',
    });
    saveStore(store, sessionFile(phone));
    await requestSmsCode(store, codeMethod);
    saveStore(store, sessionFile(phone));

    if (silent) {
      const codeMsg = await notify(
        `Verification code requested for +${phone} via ${codeMethod}.\n` +
        `Reply to this message with the code, either 123445 or 123-455.`
      );
      rememberCodeReply(adminChatId, codeMsg, phone);
    } else {
      if (progressMessage) rememberCodeReply(ctx.chat.id, progressMessage, phone);
      await replyOrEdit(ctx, progressMessage, `Verification code requested for +${phone} via ${codeMethod}. Reply to this message with the code, either 123445 or 123-455.`);
    }
    return { status: 'code_requested', phone, reason: 'Code requested' };
  } catch (error) {
    const reason = error.message || String(error);
    if (!silent) await replyOrEdit(ctx, progressMessage, `Could not request a verification code for +${phone}: ${reason}`);
    return { status: 'failed', phone, reason };
  }
}

async function processBatchQueue(ctx) {
  if (batchState.running || batchState.paused) return;
  batchState.running = true;

  try {
    while (batchState.queue.length > 0 && !batchState.paused) {
      const phone = batchState.queue.shift();
      batchState.processed += 1;

      await updateBatchProgress(
        ctx,
        `[Batch ${batchState.processed}/${batchState.total}] Trying +${phone}...\n` +
        `File: ${batchState.fileName || 'N/A'}\n` +
        `Failed: ${batchState.failed} | Remaining: ${batchState.queue.length}` +
        (batchState.lastResult ? `\nLast: ${batchState.lastResult}` : '')
      );

      const result = await beginRegistration(ctx, phone, null, { silent: true });

      if (result.status === 'failed') {
        batchState.failed += 1;
        const shortReason = String(result.reason || 'Unknown error').slice(0, 180);
        batchState.lastResult = `+${phone} failed (${shortReason})`;
        await updateBatchProgress(
          ctx,
          `[Batch ${batchState.processed}/${batchState.total}] Running\n` +
          `File: ${batchState.fileName || 'N/A'}\n` +
          `Failed: ${batchState.failed} | Remaining: ${batchState.queue.length}\n` +
          `Last: ${batchState.lastResult}`
        );
        continue;
      }

      batchState.lastResult = `+${phone}: ${result.status}`;

      if (result.status === 'code_requested') {
        batchState.paused = true;
        batchState.pausedPhone = phone;
        await updateBatchProgress(
          ctx,
          `[Batch ${batchState.processed}/${batchState.total}] PAUSED\n` +
          `File: ${batchState.fileName || 'N/A'}\n` +
          `Code requested for +${phone}\n` +
          `Failed: ${batchState.failed} | Remaining: ${batchState.queue.length}\n\n` +
          `Send /resume after you finish (stays paused even after connection succeeds).`
        );
        return;
      }
    }

    if (batchState.queue.length === 0 && !batchState.paused) {
      const total = batchState.total;
      const failed = batchState.failed;
      const fileName = batchState.fileName;
      await updateBatchProgress(
        ctx,
        `Batch finished${fileName ? ` (${fileName})` : ''}.\n` +
        `Processed: ${total}/${total} | Failed: ${failed}`
      );
      batchState.total = 0;
      batchState.processed = 0;
      batchState.failed = 0;
      batchState.fileName = null;
      batchState.pausedPhone = null;
      batchState.progressMessage = null;
    }
  } finally {
    batchState.running = false;
  }
}

const MAX_PARALLEL_REGISTRATIONS = 2;
const registrationQueue = createKeyedTaskQueue({
  concurrency: MAX_PARALLEL_REGISTRATIONS,
  run: (task) => beginRegistration(task.ctx, task.phone, task.progressMessage),
  onError: (error, task) => replyOrEdit(
    task.ctx,
    task.progressMessage,
    `Could not process login for +${task.phone}: ${error.message || error}`
  ).catch((replyError) => console.error('Registration error reply failed:', replyError.message || replyError)),
});

async function queueRegistration(ctx, rawPhone) {
  let phone;
  try {
    phone = normalizePhone(rawPhone);
  } catch (error) {
    return ctx.reply(error.message || String(error));
  }
  if (registrationQueue.has(phone)) {
    return ctx.reply(`A login request for +${phone} is already queued or running.`);
  }

  const state = registrationQueue.activeCount < MAX_PARALLEL_REGISTRATIONS ? 'Starting' : 'Queued';
  let progressMessage;
  try {
    progressMessage = await ctx.reply(`${state} login for +${phone}...`);
  } catch (error) {
    console.error('Could not acknowledge registration request:', error.message || error);
    return;
  }
  const accepted = registrationQueue.enqueue(phone, { ctx, phone, progressMessage });
  if (!accepted) await replyOrEdit(ctx, progressMessage, `A login request for +${phone} is already queued or running.`);
}

async function verifyRegistration(ctx, rawPhone, rawCode, progressMessage) {
  let phone;
  try {
    phone = normalizePhone(rawPhone);
  } catch (error) {
    await replyOrEdit(ctx, progressMessage, error.message || String(error));
    return;
  }
  const code = normalizeVerificationCode(rawCode);
  if (!code) {
    await replyOrEdit(ctx, progressMessage, 'Use a 4–8 digit verification code, with or without one hyphen (for example, 123445 or 123-455).');
    return;
  }

  try {
    const store = loadStore(sessionFile(phone));
    if (!store) throw new Error(`No pending registration session for +${phone}. Send the number first.`);
    await replyOrEdit(ctx, progressMessage, `Verifying the code for +${phone}...`);
    const result = await verifyCode(store, code);
    if (!['ok', 'sent', 'verified'].includes(result.status)) throw new Error(`Verification was not completed: ${result.status}`);
    store.registered = true;
    store.codePending = false;
    saveStore(store, sessionFile(store.phoneNumber || phone));
    const canonicalPhone = store.phoneNumber || phone;
    clearCodeReplies(phone);
    clearCodeReplies(canonicalPhone);
    await replyOrEdit(ctx, progressMessage, `Registration verified for +${canonicalPhone}. Connecting it as the primary device...`);
    await connectPrimary(canonicalPhone, ctx, progressMessage);

    if (batchState.paused && batchState.queue.length > 0) {
      await notify(
        `+${canonicalPhone} verified. Batch remains paused (${batchState.queue.length} number(s) remaining). Send /resume when you want to continue.`
      );
    }
  } catch (error) {
    await replyOrEdit(ctx, progressMessage, `Verification failed for +${phone}: ${error.message || error}. Reply to the code-request message again if you need to retry.`);
  }
}

async function pairCompanion(ctx, rawPhone, rawCode, selector) {
  let phone;
  try { phone = normalizePhone(rawPhone); } catch (error) { return ctx.reply(error.message); }
  const code = String(rawCode || '').toUpperCase().replace(/[-\s]/g, '');
  if (!/^[A-HJ-NP-TV-Z1-9]{8}$/.test(code)) {
    return ctx.reply('The companion code must be 8 characters (no 0, I, O, or U). Copy it from the companion’s WhatsApp Web screen.');
  }
  const client = clients.get(phone);
  if (!client || !connected.has(phone)) return ctx.reply(`+${phone} is not connected as a primary. Use /connect ${phone} first.`);

  try {
    const choice = LinkCommands.chooseInvitation(client.getPrimaryLinkInvitations(), selector);
    if (choice.none) return ctx.reply(`No pending companion link request matches that request ID for +${phone}.`);
    if (choice.ambiguous) {
      return ctx.reply(['More than one companion request is pending; nothing was approved.', ...LinkCommands.formatInvitations(choice.ambiguous)].join('\n').slice(0, 4000));
    }
    const request = client.getPrimaryLinkInvitations().find((item) => item.id === choice.id);
    const id = crypto.randomBytes(8).toString('hex');
    const now = Date.now();
    for (const [key, pending] of pendingPairApprovals) {
      if (pending.expiresAt <= now) pendingPairApprovals.delete(key);
    }
    while (pendingPairApprovals.size >= 100) {
      pendingPairApprovals.delete(pendingPairApprovals.keys().next().value);
    }
    pendingPairApprovals.set(id, {
      chatId: String(ctx.chat.id), phone, code, invitationId: choice.id,
      expiresAt: Number.isFinite(request?.expiresAt) ? request.expiresAt : now + 3 * 60 * 1000,
    });
    return ctx.reply(`Approve linking the companion for +${phone}? This approves the device only; this bot will not send chat history.`, {
      reply_markup: { inline_keyboard: [[
        { text: 'Approve companion — no history', callback_data: `pairapprove:yes:${id}` },
        { text: 'Cancel', callback_data: `pairapprove:no:${id}` },
      ]] },
    });
  } catch (error) {
    const explanation = LinkCommands.describeError(error);
    await ctx.reply((explanation.length ? explanation.join('\n') : error.message || String(error)).slice(0, 4000));
  }
}

async function completePairApproval(ctx, pending) {
  const client = clients.get(pending.phone);
  if (!client || !connected.has(pending.phone)) {
    return ctx.editMessageText(`+${pending.phone} is no longer connected as a primary. No approval was sent.`);
  }
  try {
    const result = await client.approveCompanionCode(pending.code, { invitationId: pending.invitationId });
    const text = result?.status === 'linked'
      ? `Companion linked for +${pending.phone}. No chat history was sent.`
      : `Pairing approval sent for +${pending.phone}. No chat history was sent. The link may remain unconfirmed until companion proof is reconciled; WhatsApp Web may not show chats without a history sync.`;
    await ctx.editMessageText(text);
  } catch (error) {
    const explanation = LinkCommands.describeError(error);
    await ctx.editMessageText((explanation.length ? explanation.join('\n') : error.message || String(error)).slice(0, 4000));
  }
}

bot.command('start', async (ctx) => {
  if (!authorized(ctx)) return ctx.reply('Unauthorized.');
  await ctx.reply(
    'Multi-account WhatsApp primary controller\n\n' +
    'Send one or more international phone numbers as separate messages; up to two login requests run at once. Reply to each code-request message with its code.\n' +
    'Send a .txt or .csv file containing phone numbers to load them into memory and try logins one by one. Progress updates in one message, and the batch pauses automatically whenever a code is requested until you send /resume.\n\n' +
    '/login <number> - Same as sending a number\n' +
    '/verify <number> <code> - Optional manual verification\n' +
    '/connect <number> - Connect an existing primary session\n' +
    '/resume - Resume the paused file batch queue\n' +
    '/batch-status - Show progress of the loaded file batch\n' +
    '/batch-clear - Clear the loaded file batch\n' +
    'Reply to a companion link-request notice with the 8-character Web code, then tap Approve companion — no history\n' +
    '/pair <number> <code> - Manual alternative for approving a companion\n' +
    '/pair-requests <number> - Show pending companion requests\n' +
    '/accounts - List accounts connected in this process\n' +
    '/status [number] - Show connection and companion status\n' +
    '/stop <number> - Disconnect a primary client\n' +
    '/help - Show this message'
  );
});

bot.command('help', async (ctx) => {
  if (!authorized(ctx)) return ctx.reply('Unauthorized.');
  await ctx.reply(
    'Send individual phone numbers or upload a .txt/.csv file of numbers. ' +
    'Uploaded files are processed one by one using a single editable progress message; if any number requests a code, the bot alerts you and pauses until you send /resume (even after verification succeeds). ' +
    'Use /batch-status to check progress or /batch-clear to cancel the loaded list. ' +
    'Reply to each code-request message with its code (for example, 123445 or 123-455), or use /verify <number> <code>. ' +
    'To link Web as a companion, open Link with phone number on Web, reply to the link-request notice with the 8-character code, then tap Approve companion — no history.'
  );
});

bot.command('login', async (ctx) => {
  if (!authorized(ctx)) return ctx.reply('Unauthorized.');
  const [phone] = commandArgs(ctx);
  if (!phone) return ctx.reply('Usage: /login <international-number>');
  await queueRegistration(ctx, phone);
});

bot.command('resume', async (ctx) => {
  if (!authorized(ctx)) return ctx.reply('Unauthorized.');
  if (batchState.queue.length === 0) {
    batchState.paused = false;
    batchState.pausedPhone = null;
    return ctx.reply('No numbers remaining in the batch queue.');
  }
  if (batchState.running && !batchState.paused) {
    return ctx.reply('The batch queue is already running.');
  }
  batchState.paused = false;
  batchState.pausedPhone = null;
  await updateBatchProgress(ctx, `Resuming batch (${batchState.queue.length} number(s) remaining)...`);
  processBatchQueue(ctx).catch((error) => {
    console.error('Batch resume error:', error.message || error);
    notify(`Batch error: ${error.message || error}`).catch(() => {});
  });
});

bot.command('batch-status', async (ctx) => {
  if (!authorized(ctx)) return ctx.reply('Unauthorized.');
  if (!batchState.total && !batchState.queue.length && !batchState.paused) {
    return ctx.reply('No file batch is currently loaded.');
  }
  const state = batchState.paused
    ? `paused (waiting after +${batchState.pausedPhone || 'unknown'})`
    : batchState.running
      ? 'running'
      : 'idle';
  await ctx.reply(
    `Batch status: ${state}\n` +
    `File: ${batchState.fileName || 'N/A'}\n` +
    `Processed: ${batchState.processed}/${batchState.total}\n` +
    `Failed: ${batchState.failed}\n` +
    `Remaining: ${batchState.queue.length}` +
    (batchState.lastResult ? `\nLast result: ${batchState.lastResult}` : '')
  );
});

bot.command('batch-clear', async (ctx) => {
  if (!authorized(ctx)) return ctx.reply('Unauthorized.');
  const cleared = batchState.queue.length;
  batchState.queue = [];
  batchState.total = 0;
  batchState.processed = 0;
  batchState.failed = 0;
  batchState.paused = false;
  batchState.pausedPhone = null;
  batchState.fileName = null;
  batchState.lastResult = null;
  batchState.progressMessage = null;
  await ctx.reply(`Batch cleared. Removed ${cleared} remaining number(s) from memory.`);
});

bot.on('message:document', async (ctx) => {
  if (!authorized(ctx)) return;
  const doc = ctx.message.document;
  const fileName = doc.file_name || 'numbers.txt';

  if (doc.file_size && doc.file_size > 5 * 1024 * 1024) {
    return ctx.reply('File is too large. Send a text/CSV file under 5 MB.');
  }

  let content;
  try {
    const file = await ctx.getFile();
    const url = `https://api.telegram.org/file/bot${token}/${file.file_path}`;
    const response = await fetch(url);
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    content = await response.text();
  } catch (error) {
    return ctx.reply(`Could not download ${fileName}: ${error.message || error}`);
  }

  const phones = extractPhonesFromText(content);
  if (!phones.length) {
    return ctx.reply(`No valid international phone numbers (7-15 digits) found in ${fileName}.`);
  }

  if (batchState.running && !batchState.paused) {
    return ctx.reply('A batch is currently running. Use /batch-clear first or wait for it to pause/finish.');
  }

  batchState.queue = phones;
  batchState.total = phones.length;
  batchState.processed = 0;
  batchState.failed = 0;
  batchState.paused = false;
  batchState.pausedPhone = null;
  batchState.fileName = fileName;
  batchState.lastResult = null;
  batchState.progressMessage = await ctx.reply(
    `Loaded ${phones.length} unique number(s) from ${fileName} into memory.\n` +
    `Starting logins one by one...`
  );

  processBatchQueue(ctx).catch((error) => {
    console.error('Batch processing error:', error.message || error);
    notify(`Batch error: ${error.message || error}`).catch(() => {});
  });
});

bot.on('message:text', async (ctx, next) => {
  if (!authorized(ctx)) return;
  const text = ctx.message.text.trim();
  if (text.startsWith('/')) return next();

  const repliedMessage = ctx.message.reply_to_message;
  if (repliedMessage?.from?.is_bot) {
    const key = codeReplyKey(ctx.chat.id, repliedMessage.message_id);
    const pending = pendingCodeReplies.get(key);
    if (pending) {
      if (pending.expiresAt <= Date.now()) {
        pendingCodeReplies.delete(key);
        await replyOrEdit(ctx, repliedMessage, `That code request for +${pending.phone} expired. Send the number again to request a new code.`);
        return;
      }
      const code = normalizeVerificationCode(text);
      if (!code) {
        await ctx.reply('Reply with the 4–8 digit WhatsApp code, either without a hyphen (123445) or with one (123-455).');
        return;
      }
      await verifyRegistration(ctx, pending.phone, code, repliedMessage);
      return;
    }

    const pairing = pendingPairReplies.get(key);
    if (pairing) {
      if (pairing.expiresAt <= Date.now()) {
        pendingPairReplies.delete(key);
        await ctx.reply(`That companion request for +${pairing.phone} expired. Start a new link request in WhatsApp Web.`);
        return;
      }
      const parsed = parsePairingReply(text);
      if (!parsed) {
        await ctx.reply('Reply with the 8-character code from WhatsApp Web (for example, ABCD-EFGH).');
        return;
      }
      pendingPairReplies.delete(key);
      await pairCompanion(ctx, pairing.phone, parsed.code, parsed.selector || pairing.invitationId);
      return;
    }
  }

  if (!/^\+?[\d\s().-]+$/.test(text)) return next();
  const digits = text.replace(/\D/g, '');
  if (digits.length < 7 || digits.length > 15) return;
  await queueRegistration(ctx, text);
});

bot.command('verify', async (ctx) => {
  if (!authorized(ctx)) return ctx.reply('Unauthorized.');
  const [rawPhone, rawCode] = commandArgs(ctx);
  if (!rawPhone || !rawCode) return ctx.reply('Usage: /verify <number> <verification-code>');
  await verifyRegistration(ctx, rawPhone, rawCode);
});

bot.command('connect', async (ctx) => {
  if (!authorized(ctx)) return ctx.reply('Unauthorized.');
  const [rawPhone] = commandArgs(ctx);
  if (!rawPhone) return ctx.reply('Usage: /connect <number>');
  try { await connectPrimary(normalizePhone(rawPhone), ctx); } catch (error) { await ctx.reply(error.message); }
});

bot.command('pair', async (ctx) => {
  if (!authorized(ctx)) return ctx.reply('Unauthorized.');
  const args = commandArgs(ctx);
  const repliedMessage = ctx.message.reply_to_message;
  const pairing = repliedMessage?.from?.is_bot
    ? pendingPairReplies.get(codeReplyKey(ctx.chat.id, repliedMessage.message_id))
    : null;
  if (pairing) {
    const parsed = parsePairingReply(args.join(' '));
    if (!parsed) return ctx.reply('Usage when replying to a link-request notice: /pair <8-character-code> [request-id]');
    pendingPairReplies.delete(codeReplyKey(ctx.chat.id, repliedMessage.message_id));
    return pairCompanion(ctx, pairing.phone, parsed.code, parsed.selector || pairing.invitationId);
  }

  const [rawPhone, rawCode, selector] = args;
  if (!rawPhone || !rawCode) return ctx.reply('Usage: /pair <primary-number> <8-character-code> [request-id]');
  return pairCompanion(ctx, rawPhone, rawCode, selector);
});

bot.command('pair-requests', async (ctx) => {
  if (!authorized(ctx)) return ctx.reply('Unauthorized.');
  const [rawPhone] = commandArgs(ctx);
  if (!rawPhone) return ctx.reply('Usage: /pair-requests <primary-number>');
  let phone;
  try { phone = normalizePhone(rawPhone); } catch (error) { return ctx.reply(error.message); }
  const client = clients.get(phone);
  if (!client || !connected.has(phone)) return ctx.reply(`+${phone} is not connected as a primary.`);
  const invitations = client.getPrimaryLinkInvitations();
  const groups = LinkCommands.groupInvitations(invitations);
  await ctx.reply(LinkCommands.formatInvitations(groups).join('\n'));
});

bot.command('accounts', async (ctx) => {
  if (!authorized(ctx)) return ctx.reply('Unauthorized.');
  if (!clients.size) return ctx.reply('No primary accounts are connected in this process.');
  const lines = [...clients.keys()].sort().map((phone) => `+${phone}: ${connected.has(phone) ? 'connected' : 'starting/reconnecting'}`);
  await ctx.reply(lines.join('\n'));
});

bot.command('status', async (ctx) => {
  if (!authorized(ctx)) return ctx.reply('Unauthorized.');
  const [rawPhone] = commandArgs(ctx);
  if (rawPhone) {
    let phone;
    try { phone = normalizePhone(rawPhone); } catch (error) { return ctx.reply(error.message); }
    const client = clients.get(phone);
    if (!client) return ctx.reply(`+${phone} is not connected in this process.`);
    try {
      const status = await client.getPrimaryLinkStatus();
      const statusLines = LinkCommands.formatLinkStatus(status)
        .filter((line) => !/history has not been sent.*\/link-bootstrap/.test(line));
      statusLines.push('history transfer: disabled by this Telegram bot');
      await ctx.reply(
        `+${phone}: ${connected.has(phone) ? 'connected' : 'not connected'}\n` +
        statusLines.join('\n')
      );
    } catch (error) {
      await ctx.reply(`+${phone}: ${connected.has(phone) ? 'connected' : 'not connected'}\nCould not read link status: ${error.message || error}`);
    }
    return;
  }
  if (!clients.size) return ctx.reply('No primary accounts are connected in this process.');
  await ctx.reply([...clients.keys()].sort().map((phone) => `+${phone}: ${connected.has(phone) ? 'connected' : 'starting/reconnecting'}`).join('\n'));
});

bot.command('stop', async (ctx) => {
  if (!authorized(ctx)) return ctx.reply('Unauthorized.');
  const [rawPhone] = commandArgs(ctx);
  if (!rawPhone) return ctx.reply('Usage: /stop <number>');
  let phone;
  try { phone = normalizePhone(rawPhone); } catch (error) { return ctx.reply(error.message); }
  const client = clients.get(phone);
  if (!client) return ctx.reply(`+${phone} is not connected.`);
  try { await client.disconnect(); } catch (error) { console.error(`Disconnect error for +${phone}:`, error.message || error); }
  clients.delete(phone);
  connected.delete(phone);
  await ctx.reply(`Disconnected primary +${phone}. Its local session files were kept.`);
});

bot.callbackQuery(/^pairapprove:(yes|no):([a-f0-9]+)$/i, async (ctx) => {
  const [, answer, id] = ctx.match;
  const pending = pendingPairApprovals.get(id);
  if (!authorized(ctx) || !pending || String(ctx.chat?.id ?? '') !== pending.chatId) {
    await answerCallbackBestEffort(ctx, 'This pairing approval is unavailable.');
    return;
  }
  pendingPairApprovals.delete(id);
  if (pending.expiresAt <= Date.now()) {
    await answerCallbackBestEffort(ctx, 'The companion request expired.');
    await ctx.editMessageText('This companion request expired. Start a new link request in WhatsApp Web.');
    return;
  }
  if (answer === 'no') {
    await answerCallbackBestEffort(ctx, 'Pairing cancelled.');
    await ctx.editMessageText('Pairing cancelled. No companion was approved and no history was sent.');
    return;
  }
  await answerCallbackBestEffort(ctx, 'Approving companion without history.');
  await completePairApproval(ctx, pending);
});

bot.catch((error) => {
  console.error('Telegram bot error:', error.message || error);
});

// Heroku's Node buildpack starts the `web` process with npm start and requires
// it to listen on PORT. Telegram itself uses long polling, so this small
// endpoint only keeps the web dyno healthy; it does not expose bot controls.
if (process.env.PORT) {
  const port = Number(process.env.PORT);
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    throw new Error('PORT must be a valid TCP port number.');
  }
  const healthServer = http.createServer((_req, res) => {
    res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
    res.end('OK\n');
  });
  healthServer.listen(port, '0.0.0.0', () => {
    console.log(`Heroku health endpoint listening on port ${port}.`);
  });
}

console.log('Telegram multi-account primary bot is starting...');
bot.start({
  onStart: () => console.log('Telegram bot is running.'),
});
