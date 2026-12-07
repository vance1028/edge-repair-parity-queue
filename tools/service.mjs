// 本地记录保全服务。
//
// 连接现场台架的三个业务通道（normal/parity/reader，承载各自不同）与控制通道，
// 把实际观测演进到证据账本里，并对外提供 line 协议的 JSON 命令。
// 服务从不把“接收回执”“归档意向”当作容量：只有读回验明的独立副本才算数。

import { createConnection } from 'node:net';
import { createSocket } from 'node:dgram';
import { readFile } from 'node:fs/promises';
import { once } from 'node:events';
import { pathToFileURL } from 'node:url';
import { decoder, encode } from '../lib/codec.mjs';
import { Ledger, snapshot } from '../lib/ledger.mjs';

const HOST = '127.0.0.1';
const ACK_TIMEOUT = 3000;
const HISTORY_TIMEOUT = 3000;

class Wire {
  constructor({ port, mode, id }) {
    this.port = port;
    this.mode = mode;
    this.id = id;
    this.pending = new Map();
    this.closed = false;
    this.seq = 0;
    this.onEvent = () => {};
    this.onBoot = () => {};
    this.onClose = () => {};
  }

  async open() {
    const udp = this.mode === 'udp';
    this.udp = udp;
    this.socket = udp ? createSocket('udp4') : createConnection({ port: this.port, host: HOST });
    this.read = decoder(this.mode, (message) => this.dispatch(message));
    if (udp) this.socket.on('message', (packet) => this.read(packet));
    else this.socket.on('data', (block) => this.read(block));
    this.socket.on('error', () => {});
    this.socket.on('close', () => {
      this.closed = true;
      for (const entry of this.pending.values()) {
        clearTimeout(entry.timer);
        entry.reject(new Error('连接已断开'));
      }
      this.pending.clear();
      this.onClose();
    });
    if (!udp) await once(this.socket, 'connect');
    return this;
  }

  dispatch(message) {
    if (!message || typeof message !== 'object') return;
    const entry = this.#waiterFor(message);
    if (entry) {
      if (entry.kind === 'ack' && message.type !== 'received') {
        // 回执之外的报文不确认命令；继续等待真正的 received。
        if (!message.op) return;
      }
      if (entry.predicate && !entry.predicate(message)) return;
      clearTimeout(entry.timer);
      this.pending.delete(entry.id);
      entry.resolve(message);
    }
    if (message.boot != null) this.onBoot(message);
    if (message.kind && message.body) this.onEvent(message);
  }

  #waiterFor(message) {
    if (message.id != null) {
      const entry = this.pending.get(String(message.id)) ?? this.pending.get(message.id);
      if (entry && (entry.kind !== 'ack' || message.type === 'received')) return entry;
      if (entry) return entry;
    }
    if (message.op) {
      for (const entry of this.pending.values()) {
        if (entry.op === message.op) return entry;
      }
    }
    return null;
  }

  request(message, { kind = 'ack', timeout = ACK_TIMEOUT, key = null, predicate = null } = {}) {
    if (this.closed) return Promise.reject(new Error('连接已断开'));
    // 调用方给的 id 必须原样发给设备，否则断线后用 history.received 找不回它。
    const id = key ?? message.id ?? `${this.id}:${++this.seq}`;
    const op = message.op;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(id);
        reject(new Error('无回信'));
      }, timeout);
      this.pending.set(id, { kind, resolve, reject, timer, id, op, predicate });
      try {
        const payload = encode({ ...message, id }, this.mode);
        if (this.udp) this.socket.send(payload, this.port, HOST);
        else this.socket.write(payload);
      } catch (error) {
        clearTimeout(timer);
        this.pending.delete(id);
        reject(error);
      }
    });
  }

  async publish(message) {
    const payload = encode(message, this.mode);
    if (this.udp) this.socket.send(payload, this.port, HOST);
    else this.socket.write(payload);
  }

  close() {
    if (this.udp) this.socket.close();
    else this.socket.destroy();
    this.closed = true;
  }
}

class Endpoint {
  constructor(id, { port, mode }, service) {
    this.id = id;
    this.port = port;
    this.mode = mode;
    this.service = service;
    this.wire = null;
    this.boot = null;
    this.after = 0;
    this.events = [];
    this.received = [];
    this.gaps = [];
    this.verified = false;
    this.online = true;
  }

  async open() {
    // 旧连接可能仍在关闭中；replace 旧对象，避免复用一个已断开的 socket。
    if (this.wire && !this.wire.closed) return this.wire;
    if (this.wire) this.wire = null;
    await this.service.reconnectDevice(this.id);
    const wire = new Wire({ port: this.port, mode: this.mode, id: this.id });
    wire.onEvent = (message) => this.events.push(message);
    wire.onBoot = (message) => { if (message.boot != null) this.boot = message.boot; };
    wire.onClose = () => { this.online = false; };
    await wire.open();
    this.wire = wire;
    this.online = true;
    if (this.mode === 'udp') {
      // UDP 首次接收设备推送之前发 listen；重启会清掉订阅，重连后要重新登记。
      await wire.publish({ op: 'listen', id: `service:${this.id}` }).catch(() => {});
    }
    return wire;
  }

  async ensure() {
    if (this.wire && !this.wire.closed) return this.wire;
    return this.open();
  }

  async hello() {
    const wire = await this.ensure();
    return wire.request({ op: 'hello' }, {
      key: `${this.id}:hello`, kind: 'hello', timeout: ACK_TIMEOUT,
    });
  }

  // 发送命令并等接收回执；连接中途断开时，改由 history.received 确认是否真的被设备收下。
  async deliver(command, { timeout = ACK_TIMEOUT } = {}) {
    const id = command.id ?? `${this.id}:${command.op}:${++this.service.seq}`;
    const sent = { ...command, id };
    let wire;
    try {
      wire = await this.ensure();
      const ack = await wire.request(sent, { timeout });
      return { id, ack, delivered: true, reply: true };
    } catch (error) {
      this.service.record(`device ${this.id} 命令 ${sent.op} 未收到回信：${error.message}`);
      try {
        // 连接已断：重接触后写读，只有设备 history 里确有这条 id 才算真收下。
        const fresh = await this.open();
        const full = await fresh.request({ op: 'history', id: `${this.id}:history:recover`,
          after: 0 }, { kind: 'history', timeout: HISTORY_TIMEOUT });
        const found = full.received?.find((item) => item.id === id) ?? null;
        return { id, ack: found, delivered: Boolean(found), reply: false, error: error.message };
      } catch (second) {
        return { id, ack: null, delivered: false, reply: false, error: second.message };
      }
    }
  }

  async history({ boot = this.boot, after = this.after, full = false } = {}) {
    const wire = await this.ensure();
    const command = { op: 'history', after: full ? 0 : after };
    if (!full && boot != null) command.boot = boot;
    const reply = await wire.request(command, { kind: 'history', timeout: HISTORY_TIMEOUT });
    if (reply.boot != null) this.boot = reply.boot;
    return reply;
  }

  drain() {
    const events = this.events.splice(0, this.events.length);
    return events;
  }

  // 回读一次设备当前代次的位置；有 gap 就从头重读，gap 会留在报告的 warnings 里。
  async sync() {
    const pushed = this.drain();
    for (const event of pushed) this.service.observe(event);
    const report = { device: this.id, boot: this.boot, events: pushed.length, gap: null, received: [] };
    let reply;
    try {
      reply = await this.history();
    } catch (error) {
      report.error = error.message;
      return report;
    }
    if (reply.gap) {
      report.gap = { after: this.after, boot: this.boot };
      this.gaps.push(report.gap);
      this.after = 0;
      this.verified = false;
      try {
        reply = await this.history({ full: true });
      } catch (error) {
        report.error = error.message;
        return report;
      }
    }
    this.boot = reply.boot ?? this.boot;
    this.verified = true;
    for (const event of reply.events ?? []) this.service.observe(event);
    const positions = (reply.events ?? []).map((item) => item.position);
    if (positions.length) this.after = Math.max(this.after, ...positions);
    this.received = reply.received ?? [];
    report.received = this.received.map((item) => item.id);
    report.boot = this.boot;
    report.events += (reply.events ?? []).length;
    return report;
  }
}

export class Service {
  constructor({ params, devices, controller, host = HOST }) {
    this.params = params;
    this.host = host;
    this.ledger = new Ledger(params);
    this.seq = 0;
    this.log = [];
    this.warnings = [];
    this.windowRound = 0;
    this.controllerWire = null;
    this.endpoints = new Map(Object.entries(devices).map(
      ([id, endpoint]) => [id, new Endpoint(id, endpoint, this)],
    ));
    this.controller = controller;
  }

  record(message) {
    this.log.push({ at: this.ledger.clock(), message });
    if (this.log.length > 200) this.log.shift();
  }

  async start() {
    this.controllerWire = await new Wire({ port: this.controller, mode: 'line', id: 'controller' }).open();
    for (const endpoint of this.endpoints.values()) {
      try {
        const hello = await endpoint.hello();
        endpoint.boot = hello?.boot ?? endpoint.boot;
      } catch (error) {
        this.warnings.push({ device: endpoint.id, message: `初始接触失败：${error.message}` });
      }
    }
    return this;
  }

  async close() {
    await this.disconnectDevices();
    this.controllerWire?.close();
  }

  // 断开所有设备通道，让同一进程里的台架连接真正关掉（否则测试收尾会挂住）。
  async disconnectDevices() {
    for (const endpoint of this.endpoints.values()) {
      const wire = endpoint.wire;
      endpoint.wire = null;
      if (!wire) continue;
      await new Promise((resolve) => {
        const done = () => resolve();
        if (wire.udp) {
          wire.socket.close(done);
        } else {
          wire.socket.once('close', done);
          wire.socket.destroy();
        }
        setTimeout(done, 200);
      });
    }
  }

  async control(message, { timeout = ACK_TIMEOUT } = {}) {
    if (!this.controllerWire || this.controllerWire.closed) {
      this.controllerWire = await new Wire({ port: this.controller, mode: 'line', id: 'controller' }).open();
    }
    return this.controllerWire.request({ ...message, id: message.id ?? `control:${++this.seq}` },
      { timeout });
  }

  async reconnectDevice(id) {
    try {
      await this.control({ op: 'connect', id });
    } catch {
      // 控制端不可达时，至少尝试直接重连。
    }
  }

  observe(envelope) {
    if (!envelope || envelope.kind == null || envelope.device == null) return false;
    if (!this.endpoints.has(envelope.device)) return false;
    const result = this.ledger.ingest(envelope);
    if (result.duplicate) return false;
    const endpoint = this.endpoints.get(envelope.device);
    if (envelope.boot != null) endpoint.boot = envelope.boot;
    if (Number.isInteger(envelope.position)) {
      endpoint.after = Math.max(endpoint.after, envelope.position);
    }
    return true;
  }

  // 真正推进模拟时钟：控制端前推，随后所有通道回读并交叉核对。
  async advance(to) {
    const reply = await this.control({ op: 'advance', to });
    const reports = [];
    for (const endpoint of this.endpoints.values()) reports.push(await endpoint.sync());
    // 现场台架的事件流是权威时间；控制端回报的 at 在个别替身上可能滞后。
    if (Number.isInteger(to) && to > this.ledger.clock()) {
      this.ledger.state.clock = to;
    }
    return { to: this.ledger.clock(), at: reply.at ?? to, reports };
  }

  async sync() {
    const reports = [];
    for (const endpoint of this.endpoints.values()) reports.push(await endpoint.sync());
    return { at: this.ledger.clock(), reports };
  }

  // ---------- 命令处理 ----------

  async handle(request) {
    const op = request?.op;
    if (typeof op !== 'string') return { op: null, ok: false, reason: '缺少 op' };
    try {
      switch (op) {
        case 'status': return { op, ...this.status(request.box) };
        case 'advance': return { op, ...(await this.advance(Number(request.to))) };
        case 'sync': return { op, ...(await this.sync()) };
        case 'cross-check': return { op, ...this.ledger.crossCheck(request.group, request.box ?? 's') };
        case 'retain': {
          const result = this.ledger.saveIndependent({ slot: Number(request.slot), box: request.box ?? 's' });
          return { op, ...result };
        }
        case 'recover': {
          const result = this.ledger.recoverSegment(request.group, Number(request.position), request.box ?? 's');
          return { op, ...result, bytes: result.reconstruct?.bytes ?? null };
        }
        case 'plan': return { op, ...this.ledger.plan({
          box: request.box ?? 's', now: Number.isInteger(request.now) ? request.now : this.ledger.clock(),
        }) };
        case 'apply-plan': return { op, ...(await this.applyPlan(request)) };
        case 'erase': return { op, ...(await this.erase(request)) };
        case 'erase-status': return { op, ...this.eraseStatus(request) };
        case 'capture-request': return { op, ...this.captureRequest(request) };
        case 'license': return { op, ...this.license(request) };
        case 'write': return { op, ...this.write(request) };
        case 'claim': return { op, ...this.claim(request) };
        case 'audit': return { op, ...this.ledger.auditEvidence(request.reference, request.box ?? 's') };
        case 'power-down': return { op, ...(await this.powerDown(request)) };
        case 'power-up': return { op, ...(await this.powerUp(request)) };
        case 'writable': return { op, ...this.ledger.writableAfterRecovery({
          slot: Number(request.slot), box: request.box ?? 's',
        }) };
        case 'revalidate': return { op, ...(await this.revalidate(request)) };
        case 'reconnect': await this.reconnectDevice(request.device); return { op, ok: true, device: request.device };
        case 'log': return { op, ok: true, log: this.log, warnings: this.warnings, clock: this.ledger.clock() };
        default: return { op, ok: false, reason: `未知动作 ${op}` };
      }
    } catch (error) {
      return { op, ok: false, reason: error.message };
    }
  }

  status(box = 's') {
    const state = this.ledger.status(box);
    return {
      ok: true,
      clock: this.ledger.clock(),
      box,
      boot: state.boot,
      free: state.free,
      freeSlots: state.freeSlots,
      pages: state.pages,
      damaged: state.damaged,
      parities: state.parities,
      erases: state.erases,
      pendingErases: state.pendingErases,
      captures: state.captures,
      maintenance: state.maintenance,
      writes: state.writes,
      reads: state.reads,
      window: state.window,
      powerCycles: state.powerCycles,
      devices: [...this.endpoints.values()].map((endpoint) => ({
        device: endpoint.id, boot: endpoint.boot, after: endpoint.after,
        online: endpoint.online, certified: endpoint.verified,
        received: endpoint.received.map((item) => item.id),
      })),
    };
  }

  async applyPlan({ box = 's' } = {}) {
    const plan = this.ledger.plan({ box, now: this.ledger.clock() });
    const done = [];
    for (const action of plan.actions) {
      if (action.type === 'save-independent') {
        const result = this.ledger.saveIndependent({ slot: action.slot, box });
        done.push({ type: action.type, slot: action.slot, ...result });
      } else if (action.type === 'recover-segment') {
        const result = this.ledger.recoverSegment(action.group, action.position, box);
        done.push({ type: action.type, group: action.group, position: action.position,
          ok: result.ok, copy: result.copy ?? null, reason: result.reason ?? null });
      }
    }
    return { ok: done.every((item) => item.ok !== false), plan, done,
      freeAfter: this.ledger.freeCount(box) };
  }

  async erase(request) {
    const box = request.box ?? 's';
    const slot = Number(request.slot);
    const pre = this.ledger.preflightErase({ slot, box });
    if (!pre.ok) return pre;
    const pending = this.ledger.requestErase({ slot, box, request: request.request ?? null });
    if (pending.ok && pending.duplicate) {
      return { ok: true, duplicate: true, slot, pending: pending.pending ?? null };
    }
    const wire = this.endpoints.get(request.device ?? 'normal');
    if (!wire) return { ok: false, reason: '没有可承接擦除请求的设备' };
    const id = request.request ?? `${wire.id}:erase:${slot}:${++this.seq}`;
    const sent = await wire.deliver({ op: 'erase', sector: slot, box, request: id, step: 'requested' });
    if (!sent.delivered) {
      return { ok: false, slot, request: id, delivered: false, reason: sent.error ?? '擦除请求未被接收',
        release: false };
    }
    this.ledger.noteEraseAccepted({ slot, box, request: id });
    return {
      ok: true, slot, request: id, delivered: true, reply: sent.reply,
      observed: this.ledger.eraseState(slot, box).observed,
      release: this.ledger.eraseState(slot, box).observed,
      pendingStatus: 'accepted-unobserved',
      note: '接收回执不等于擦除已发生；观测到之前可写容量不释放',
    };
  }

  eraseStatus(request) {
    const slot = Number(request.slot);
    const box = request.box ?? 's';
    const observed = this.ledger.eraseState(slot, box);
    const pending = this.ledger.state.pendingErases
      .filter((item) => item.box === box && item.slot === slot)
      .map((item) => ({ ...item }));
    return {
      ok: true, slot, box, observed: observed.observed, observedAt: observed.at,
      pending, release: observed.observed,
      retained: this.ledger.retainedSlots(box).some((item) => item.slot === slot),
    };
  }

  captureRequest(request) {
    const at = this.ledger.clock();
    const entry = this.ledger.recordCapture({
      key: request.key ?? `capture:${request.customer}:${request.job}`,
      customer: request.customer,
      job: request.job,
      requestedPages: Number(request.requestedPages ?? this.params.capture.newPages),
      startBy: Number(request.startBy ?? this.params.capture.startBy),
      stage: request.stage ?? 'requested',
      device: request.device ?? 'reader',
      at,
      order: -1,
    });
    return { ok: true, capture: { ...entry } };
  }

  license(request) {
    const key = request.key ?? `capture:${request.customer}:${request.job}`;
    const result = this.ledger.captureLicense(key, request.box ?? 's',
      Number.isInteger(request.now) ? { now: request.now } : {});
    return result;
  }

  write(request) {
    const pages = (request.pages ?? []).map((page) => Buffer.from(page, 'base64'));
    if (request.dryRun) return this.ledger.preflightWrite({ pages, box: request.box ?? 's' });
    const result = this.ledger.writeRecord({
      customer: request.customer, job: request.job, pages, box: request.box ?? 's',
    });
    return result;
  }

  claim(request) {
    if (!request.reference) return { ok: false, reason: '缺少原引用 reference' };
    const found = this.ledger.findClaim(request.reference);
    if (found && !request.refresh) {
      return { ok: true, claim: found, duplicate: true };
    }
    const claim = this.ledger.claim(request.reference, {
      pageKeys: request.pages ?? [], span: request.span ?? null, box: request.box ?? 's',
    });
    return { ok: true, claim };
  }

  async powerDown({ box = 's' } = {}) {
    // 真断电：本地终止所有设备会话，台架随后仍可接待重新上电的连接。
    await this.disconnectDevices();
    const before = snapshot(this.ledger.state);
    const endpointSnapshots = [...this.endpoints.values()].map((item) => ({
      device: item.id, boot: item.boot, after: item.after,
    }));
    const result = this.ledger.powerDown();
    return {
      ok: true, signal: 'down', box, sessionsClosed: true,
      snapshot: { state: before, endpoints: endpointSnapshots, readAt: this.ledger.clock() },
    };
  }

  // 从断电状态重新接触：控制端逐个 connect 让替身恢复接受连接。
  async reconnectDevices() {
    for (const id of this.endpoints.keys()) {
      await this.reconnectDevice(id);
    }
  }

  async powerUp({ box = 's' } = {}) {
    const reports = [];
    await this.reconnectDevices();
    for (const endpoint of this.endpoints.values()) {
      await endpoint.ensure().catch(() => {});
      try {
        const hello = await endpoint.hello();
        endpoint.boot = hello?.boot ?? endpoint.boot;
      } catch (error) {
        reports.push({ device: endpoint.id, error: error.message });
        continue;
      }
      reports.push(await endpoint.sync());
    }
    const free = this.ledger.freeCount(box);
    return {
      ok: true, signal: 'up', box, free, qualified: free >= this.params.capture.minFree,
      // 上电本身不重新认证任何槽位：旧的独立副本必须先在新代次实际读回。
      revalidationRequired: this.ledger.state.revalidationRequired, reports,
      note: '上电只恢复接触；要重获可写资格还需 revalidate 逐槽实际读回',
    };
  }

  // 实际去设备读该槽（history 里没有该槽的页，就是“实际读到空”）；
  // gap 说明设备另有代次，不能用旧回执补上，只能判失败。
  async revalidate(request) {
    const slot = Number(request.slot);
    const box = request.box ?? 's';
    const read = async () => {
      const endpoint = this.endpoints.get(request.device ?? 'normal');
      if (!endpoint) return null;
      const report = await endpoint.sync();
      if (report.gap) throw new Error('设备出现 gap：无法在本轮完成实际读回');
      const pages = this.ledger.status(box).pages.filter((page) => page.slot === slot);
      if (pages.length) throw new Error('该槽在当前代次仍有页面，不可写');
      return null;
    };
    try {
      return { ...(await this.ledger.revalidateSlot({ slot, box, read, evidence: request.evidence ?? null })), free: this.ledger.freeCount(box) };
    } catch (error) {
      return { ok: false, slot, box, reason: error.message, free: this.ledger.freeCount(box) };
    }
  }
}

// 对外 line 服务：每个请求一行 JSON，响应带同一个 id。
export async function startService({ params, devices, controller, host = HOST }) {
  const service = new Service({ params, devices, controller, host });
  await service.start();
  const { createServer } = await import('node:net');
  const listener = createServer((connection) => {
    const handle = decoder('line', async (message) => {
      const response = await service.handle(message);
      connection.write(encode({ id: message.id ?? null, ...response }, 'line'));
    });
    connection.on('data', (block) => {
      try { handle(block); } catch { connection.destroy(); }
    });
    connection.on('error', () => {});
  });
  listener.listen(0, host);
  await once(listener, 'listening');
  const address = listener.address().port;
  return {
    address,
    service,
    async close() {
      listener.close();
      await service.close();
    },
  };
}

// 直接从 station.json 拉起台架与服务的本地用法；也可单独连接已启动的台架。
async function main() {
  const file = process.argv[2] ?? new URL('../fixtures/station.json', import.meta.url);
  const fixture = JSON.parse(await readFile(file, 'utf8'));
  const { start } = await import('./bench.mjs');
  const bench = await start(fixture);
  const service = await startService({
    params: fixture.parameters,
    devices: bench.addresses.devices,
    controller: bench.addresses.controller,
  });
  process.stdout.write(JSON.stringify({
    service: service.address,
    controller: bench.addresses.controller,
    devices: bench.addresses.devices,
  }) + '\n');
  const stop = async () => { await service.close(); await bench.close(); };
  process.once('SIGINT', () => stop().then(() => process.exit(0)));
  process.once('SIGTERM', () => stop().then(() => process.exit(0)));
}

if (process.argv[1] && pathToFileURL(process.argv[1]).href === import.meta.url) {
  await main();
}
