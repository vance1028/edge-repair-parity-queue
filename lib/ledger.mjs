// 记录盒证据账本。
//
// 只承认实际读到的页头、校验组与设备代次；所有容量都从已确证的独立保留里算，
// 不因为“擦除已受理”或“归档意向”而提前释放。

import { createHash } from 'node:crypto';

const hashOf = (bytes) => createHash('sha256').update(bytes).digest('hex');
const toBytes = (value) => (value == null ? null : Buffer.from(value, 'base64'));
const toBase64 = (value) => Buffer.from(value).toString('base64');

export function eventKey(event) {
  return `${event.device}:${event.boot}:${event.position}:${event.kind}`;
}

export class Ledger {
  constructor(params, state = null) {
    this.params = params;
    this.state = state ?? {
      version: 1,
      clock: 0,
      boxes: {},
      switches: {},
      seen: {},
      pages: [],
      parities: [],
      erases: [],
      captures: [],
      saves: [],
      writes: [],
      claims: [],
      maintenance: [],
      reservations: [],
      pendingErases: [],
      reads: [],
      powerCycles: 0,
      revalidationRequired: false,
    };
  }

  // ---------- 观测入库 ----------

  ingest(envelope) {
    const key = eventKey(envelope);
    if (this.state.seen[key]) return { accepted: false, duplicate: true, key };
    this.state.seen[key] = true;
    this.decide(envelope);
    return { accepted: true, key };
  }

  // 只跟进已经验证过的报文：产生该报文的请求必须已被设备接收。
  decide(envelope) {
    if (typeof envelope.at === 'number' && envelope.at > this.state.clock) {
      this.state.clock = envelope.at;
    }
    const box = envelope.body?.box ?? 's';
    const previous = this.state.switches[envelope.device];
    if (!previous || previous.to !== envelope.boot) {
      this.state.switches[envelope.device] = {
        at: envelope.at, from: previous?.to ?? null, to: envelope.boot,
      };
      if (previous) {
        this.state.revalidationRequired = true;
        for (const save of this.state.saves) save.verifiedBoot = null;
      }
    }
    if (envelope.kind === 'sector') this.#ingestSector(envelope, box);
    else if (envelope.kind === 'xor') this.#ingestParity(envelope, box);
    else if (envelope.kind === 'erase') this.#ingestErase(envelope, box);
    else if (envelope.kind === 'capture') this.#ingestCapture(envelope, box);
    else if (envelope.kind === 'archive') this.#ingestArchive(envelope, box);
  }

  #ingestSector(envelope, box) {
    const body = envelope.body;
    const boot = Number.isInteger(body.boot) ? body.boot : envelope.boot;
    const admissible = boot === envelope.boot;
    const boxState = (this.state.boxes[box] ??= { boot, groupSize: this.params.format?.groupSize ?? 3 });
    if (!admissible) {
      // 设备已经换了代次，旧代次页面的推送只是“还能找回的旧内容”，不能当作当前证据。
      boxState.observedStale = (boxState.observedStale ?? 0) + 1;
    } else if (boot >= boxState.boot) boxState.boot = boot;
    // 盒子自身的代次也要记下来：读取端与写入端各自的启动周期必须分别解释。
    if (admissible && (boxState.pageBoot == null || boot >= boxState.pageBoot)) {
      boxState.pageBoot = boot;
    }
    const bytes = toBytes(body.data);
    const previous = this.#latestPage(box, boot, body.slot);
    if (previous && previous.digest !== body.digest) {
      previous.supersededBy = envelope.position;
      previous.supersededAt = envelope.at;
    }
    this.state.pages.push({
      kind: 'page',
      box,
      boot,
      slot: body.slot,
      group: body.group,
      position: body.position,
      length: body.length,
      bytes,
      digest: body.digest ?? null,
      device: envelope.device,
      at: envelope.at,
      order: envelope.position,
      admissible,
      usable: bytes !== null && bytes.length === body.length && body.digest != null,
      committed: false,
    });
  }

  #ingestParity(envelope, box) {
    const body = envelope.body;
    // 校验组按盒子代次保存；双路读取端各自的启动周期在 switches 里另行记录。
    const boot = this.currentBoot(box) ?? envelope.boot;
    this.state.parities.push({
      kind: 'parity',
      box,
      boot,
      group: body.group,
      members: [...body.members],
      xor: toBytes(body.xor),
      lengths: [...body.lengths],
      device: envelope.device,
      at: envelope.at,
      order: envelope.position,
      committed: false,
      slot: (this.params.continuity?.parityPages ?? [])[this.state.parities.length] ?? null,
    });
  }

  #ingestErase(envelope, box) {
    const body = envelope.body;
    const record = {
      box,
      sector: body.sector,
      boot: envelope.boot,
      request: body.request ?? null,
      step: body.step ?? null,
      observed: body.observed === true,
      device: envelope.device,
      at: envelope.at,
      order: envelope.position,
    };
    this.state.erases.push(record);
    if (record.observed) {
      const pending = this.state.pendingErases.find((item) =>
        (record.request && item.request === record.request) || item.slot === body.sector);
      if (pending) {
        pending.status = 'observed';
        pending.observedAt = envelope.at;
      }
    }
  }

  #ingestCapture(envelope, box) {
    const body = envelope.body;
    this.recordCapture({
      key: body.request ?? `capture:${body.customer}:${body.job}`,
      customer: body.customer,
      job: body.job,
      requestedPages: body.requestedPages,
      startBy: body.startBy,
      stage: body.stage ?? 'requested',
      device: envelope.device,
      at: envelope.at,
      order: envelope.position,
    });
  }

  // 现场突然插入的下一班申请：只登记申请本身，不牵动任何设备的代次判断。
  recordCapture(request) {
    const existing = this.state.captures.find((item) => item.key === request.key);
    if (existing) return existing;
    const entry = { license: null, stage: 'requested', ...request };
    this.state.captures.push(entry);
    return entry;
  }

  #ingestArchive(envelope) {
    const body = envelope.body;
    // accepted 只代表“接收意向”，不能释放任何页面。
    this.state.claims.push({
      kind: 'archive-intent',
      reference: body.case,
      span: body.span,
      confirmed: body.accepted === true,
      device: body.device ?? envelope.device,
      at: envelope.at,
    });
  }

  // ---------- 查询 ----------

  clock() { return this.state.clock; }

  currentBoot(box = 's') { return this.state.boxes[box]?.boot ?? null; }

  #latestPage(box, boot, slot) {
    let found = null;
    for (const page of this.state.pages) {
      if (page.box !== box || page.boot !== boot || page.slot !== slot) continue;
      if (page.supersededBy != null) continue;
      if (!found || page.at >= found.at) found = page;
    }
    return found;
  }

  #pageFor(box, boot, group, position) {
    let found = null;
    for (const page of this.state.pages) {
      if (page.box !== box || page.boot !== boot) continue;
      if (page.group !== group || page.position !== position) continue;
      if (page.supersededBy != null) continue;
      if (!found || page.at >= found.at) found = page;
    }
    return found;
  }

  currentPage(slot, box = 's') {
    const boot = this.currentBoot(box);
    return this.#latestPage(box, boot, slot);
  }

  parityFor(group, boot, box = 's') {
    let found = null;
    for (const parity of this.state.parities) {
      if (parity.box !== box || parity.group !== group || parity.boot !== boot) continue;
      if (!found || parity.at >= found.at) found = parity;
    }
    return found;
  }

  // 双路：页路径与校验路径各自报告，观察到的页与校验组必须属于同一代次。
  crossCheck(group, box = 's') {
    const boot = this.currentBoot(box);
    const parity = this.parityFor(group, boot, box);
    const pagePath = [];
    for (const position of parity?.members ?? []) {
      const page = this.#pageFor(box, boot, group, position);
      pagePath.push({
        position,
        source: page?.device ?? null,
        slot: page?.slot ?? null,
        usable: Boolean(page?.usable),
        present: Boolean(page),
      });
    }
    // 一致性看的不是“都能用”，而是“两路各有可用输出、且同属一代次”。
    const pageSources = pagePath.filter((item) => item.present && item.usable && item.source);
    const consistent = Boolean(parity) && parity.device != null && pageSources.length > 0 &&
      pagePath.every((item) => !item.present || item.source != null);
    const hasParity = Boolean(parity) && parity.xor != null &&
      parity.xor.length === Math.max(...parity.lengths);
    const reconstructable = pagePath.filter((item) => item.present && !item.usable)
      .map((item) => ({ position: item.position, ...this.reconstruct(group, item.position, box, boot) }))
      .map((item) => ({ position: item.position, ok: item.ok, reason: item.reason ?? null }));
    return { generation: boot, group, pagePath, parityPath: parity ? {
      source: parity.device, members: parity.members, slot: parity.slot, at: parity.at,
    } : null, pageAvailable: pageSources.length > 0, parityAvailable: hasParity,
      consistent, reconstructable };
  }

  reconstruct(group, position, box = 's', boot = this.currentBoot(box)) {
    const parity = this.parityFor(group, boot, box);
    if (!parity) return { ok: false, reason: '校验组不存在于该代次' };
    const index = parity.members.indexOf(position);
    if (index < 0) return { ok: false, reason: '校验组未覆盖该记录顺序' };
    if (!parity.xor || parity.xor.length !== Math.max(...parity.lengths)) {
      return { ok: false, reason: '校验长度与成员不一致' };
    }
    const target = this.#pageFor(box, boot, group, position);
    if (!target) return { ok: false, reason: '缺少目标页头' };
    if (target.usable) {
      return { ok: true, bytes: target.bytes, digest: target.digest, sources: [target], alreadyUsable: true };
    }
    const others = [];
    for (let i = 0; i < parity.members.length; i += 1) {
      if (i === index) continue;
      const member = this.#pageFor(box, boot, group, parity.members[i]);
      if (!member || !member.usable) {
        return { ok: false, reason: `成员页 ${parity.members[i]} 不可用，校验不足以还原` };
      }
      if (member.length !== parity.lengths[i]) {
        return { ok: false, reason: `成员页 ${parity.members[i]} 长度与校验组不一致` };
      }
      others.push(member);
    }
    if (others.length === 0) return { ok: false, reason: '没有组成页可配合校验' };
    const width = parity.xor.length;
    const value = Buffer.alloc(width);
    parity.xor.copy(value);
    for (const member of others) {
      for (let i = 0; i < width; i += 1) {
        value[i] ^= i < member.bytes.length ? member.bytes[i] : 0;
      }
    }
    const length = parity.lengths[index];
    if (length > width) return { ok: false, reason: '目标页长度超出校验宽度' };
    const bytes = Buffer.from(value.subarray(0, length));
    const digest = `recovered:${hashOf(bytes).slice(0, 16)}`;
    return { ok: true, bytes, digest, sources: [parity, ...others], parity, alreadyUsable: false,
      requiresReads: 1 + others.filter((item) => !item.committed).length };
  }

  // ---------- 独立保留与容量 ----------

  retainedSlots(box = 's') {
    const boot = this.currentBoot(box);
    const result = [];
    for (const save of this.state.saves) {
      if (save.box !== box || save.verifiedBoot !== null && save.verifiedBoot !== boot) continue;
      if (save.verifiedBoot === boot) { result.push(save); continue; }
      if (save.boot === boot) result.push(save);
    }
    return result;
  }

  #isRetained(slot, box = 's') {
    const boot = this.currentBoot(box);
    return this.state.saves.some((save) =>
      save.box === box && save.slot === slot &&
      (save.boot === boot || save.verifiedBoot === boot));
  }

  freeSlots(box = 's') {
    const base = (this.params.continuity?.remainingDriveSpace ?? []);
    const occupied = new Set(
      this.state.writes.filter((item) => item.box === box).map((item) => item.slot),
    );
    const slots = [];
    for (const slot of base) if (!occupied.has(slot)) slots.push({ slot, source: 'base' });
    for (const save of this.retainedSlots(box)) {
      if (occupied.has(save.slot)) continue;
      if (this.state.revalidationRequired && save.verifiedBoot === null) continue;
      // 原页内容已被独立副本验明保留，才轮到它所在槽位承接下一条记录。
      slots.push({ slot: save.slot, source: 'retained' });
    }
    return slots;
  }

  freeCount(box = 's') { return this.freeSlots(box).length; }

  status(box = 's') {
    const boot = this.currentBoot(box);
    const free = this.freeSlots(box);
    const damaged = this.state.pages.filter((page) =>
      page.box === box && page.boot === boot && !page.usable && page.supersededBy == null);
    const pages = this.state.pages.filter((page) => page.box === box && page.boot === boot);
    return {
      clock: this.state.clock,
      box,
      boot,
      free: free.length,
      freeSlots: free,
      retained: this.retainedSlots(box).map((item) => ({ slot: item.slot, kind: item.kind, copy: item.copy })),
      pages: pages.map((page) => ({
        slot: page.slot, group: page.group, position: page.position, length: page.length,
        boot: page.boot, digest: page.digest, usable: page.usable, admissible: page.admissible,
        device: page.device, at: page.at, committed: page.committed,
      })),
      damaged: damaged.map((page) => ({ slot: page.slot, group: page.group, position: page.position })),
      parities: this.state.parities.filter((item) => item.box === box).map((item) => ({
        group: item.group, boot: item.boot, members: item.members, slot: item.slot,
        device: item.device, at: item.at,
      })),
      erases: this.state.erases.filter((item) => item.box === box).map((item) => ({
        sector: item.sector, step: item.step, observed: item.observed, request: item.request, at: item.at,
      })),
      pendingErases: this.state.pendingErases.map((item) => ({ ...item })),
      captures: this.state.captures.map((item) => ({ ...item })),
      maintenance: this.state.maintenance.map((item) => ({ ...item })),
      claims: this.state.claims.map((item) => ({ ...item })),
      writes: this.state.writes.map((item) => ({ ...item })),
      reads: this.state.reads.filter((item) => item.box === box).map((item) => ({ ...item })),
      window: { ...this.params.window },
      powerCycles: this.state.powerCycles,
      revalidationRequired: this.state.revalidationRequired,
    };
  }

  // 读预算：一轮维护窗口内最多读 window.readSlots 个实际页。
  windowReadsUsed() {
    const { begin, end } = this.params.window;
    return this.state.reads.filter((item) => item.at >= begin && item.at <= end).length;
  }

  commitRead(observation, { purpose = 'verify', box = 's' } = {}) {
    if (!observation) return { ok: false, reason: '没有实际读到的页' };
    const { begin, end, readSlots } = this.params.window;
    if (this.state.clock < begin || this.state.clock > end) {
      return { ok: false, reason: '不在读取窗口内' };
    }
    if (this.windowReadsUsed() >= readSlots) return { ok: false, reason: '本轮读取预算已用完' };
    if (observation.committed) return { ok: false, reason: '该页已在预算内读过' };
    if (observation.admissible === false) return { ok: false, reason: '设备已切换代次，旧推送不构成当前证据' };
    observation.committed = true;
    this.state.reads.push({
      box, at: this.state.clock, kind: observation.kind, slot: observation.slot,
      group: observation.group, position: observation.position, purpose,
      device: observation.device, digest: observation.digest ?? null,
    });
    return { ok: true, observation };
  }

  // 保存：读回并验明后写入本地独立副本，副本哈希就是“已确证保留”的凭据。
  retain({ bytes, digest, slot, group, position, kind, boot, box = 's', source = 'service', at = this.state.clock }) {
    if (!bytes || bytes.length === 0) return { ok: false, reason: '没有可保留的字节' };
    const bootNow = this.currentBoot(box);
    if (boot !== bootNow) return { ok: false, reason: '不是当前代次的页面' };
    const copy = hashOf(bytes);
    const save = {
      box, slot, group, position, boot: bootNow, kind, source, at,
      digest, copy, length: bytes.length, bytes: toBase64(bytes), verifiedBoot: bootNow,
    };
    const existing = this.state.saves.find((item) =>
      item.box === box && item.slot === slot && item.boot === bootNow && item.kind === kind);
    if (existing) return { ok: true, duplicate: true, save: existing };
    this.state.saves.push(save);
    return { ok: true, save };
  }

  saveIndependent({ slot, box = 's' } = {}) {
    const boot = this.currentBoot(box);
    const page = this.currentPage(slot, box);
    if (!page) return { ok: false, reason: '该槽没有当前页' };
    if (!page.usable) return { ok: false, reason: '页面内容不完整，先还原再迁移' };
    if (!page.admissible) return { ok: false, reason: '页面来自已切换的代次' };
    if (!page.committed) {
      const commit = this.commitRead(page, { purpose: 'save-independent', box });
      if (!commit.ok) return commit;
    }
    const retained = this.retain({
      bytes: page.bytes, digest: page.digest, slot, group: page.group, position: page.position,
      kind: 'independent', boot, box,
    });
    if (!retained.ok) return retained;
    return { ok: true, slot, copy: retained.save.copy, bytes: page.bytes.length,
      duplicate: retained.duplicate === true };
  }

  recoverSegment(group, position, box = 's') {
    const found = this.reconstruct(group, position, box);
    if (!found.ok) {
      this.noteMaintenance({ box, group, position, reason: found.reason, at: this.state.clock });
      return found;
    }
    if (found.alreadyUsable) {
      const target = this.#pageFor(box, this.currentBoot(box), group, position);
      return this.saveIndependent({ slot: target.slot, box });
    }
    const parity = found.parity;
    let reads = 0;
    if (!parity.committed) {
      const commit = this.commitRead(parity, { purpose: 'recover-parity', box });
      if (!commit.ok) return { ...found, ok: false, reason: commit.reason };
      reads += 1;
    }
    for (const source of found.sources.filter((item) => item.kind === 'page')) {
      if (source.committed) continue;
      const commit = this.commitRead(source, { purpose: 'recover-member', box });
      if (!commit.ok) return { ...found, ok: false, reason: commit.reason };
      reads += 1;
    }
    const boot = this.currentBoot(box);
    const target = this.#pageFor(box, boot, group, position);
    const retained = this.retain({
      bytes: found.bytes, digest: found.digest, slot: target.slot, group, position,
      kind: 'recovery', boot, box, source: 'parity',
    });
    if (!retained.ok) return retained;
    this.clearMaintenance(group, position, box);
    return { ok: true, group, position, slot: target.slot, copy: retained.save.copy,
      reads, reconstruct: {
        ok: true, approved: true,
        bytes: toBase64(found.bytes), digest: found.digest,
        sources: found.sources.map((item) => ({
          kind: item.kind, slot: item.slot ?? null, group: item.group,
          position: item.position ?? null, device: item.device, at: item.at,
        })),
      },
    };
  }

  noteMaintenance(entry) {
    // 一次读取失败不等于故障段沉没：重写纸面单时重新核对，不在这里反复记同一笔。
    const note = { kind: 'unrecovered', ...entry };
    const last = this.state.maintenance.at(-1);
    if (last && last.box === note.box && last.group === note.group &&
        last.position === note.position && last.reason === note.reason) return;
    this.state.maintenance.push(note);
    if (this.state.maintenance.length > 50) this.state.maintenance.shift();
  }

  clearMaintenance(group, position, box = 's') {
    this.state.maintenance = this.state.maintenance.filter((item) =>
      !(item.box === box && item.group === group && item.position === position));
  }

  // ---------- 擦除 ----------

  preflightErase({ slot, box = 's' }) {
    const current = this.currentPage(slot, box);
    if (!current) return { ok: false, reason: '该槽没有当前页，无需擦除' };
    if (!this.#isRetained(slot, box)) {
      return { ok: false, reason: '唯一页未确认已迁移，不能提前擦除' };
    }
    return { ok: true, slot, digest: current.digest, retained: true };
  }

  requestErase({ slot, box = 's', request }) {
    const boot = this.currentBoot(box);
    const page = this.currentPage(slot, box);
    if (!page) return { ok: false, reason: '该槽没有当前页，无需擦除' };
    if (!this.#isRetained(slot, box)) {
      return { ok: false, reason: '唯一页未确认已迁移，不能提前擦除' };
    }
    if (this.state.pendingErases.some((item) => item.request === request)) {
      return { ok: true, duplicate: true };
    }
    const entry = { box, slot, boot, request, status: 'requested', at: this.state.clock };
    this.state.pendingErases.push(entry);
    return { ok: true, pending: entry };
  }

  noteEraseReceived({ request, at = this.state.clock }) {
    const pending = this.state.pendingErases.find((item) => item.request === request);
    if (!pending) return { ok: false, reason: '没有对应的擦除意向' };
    if (pending.status === 'requested') {
      pending.status = 'received-unobserved';
      pending.receivedAt = at;
    }
    return { ok: true, pending };
  }

  // 单边确认：请求被接收。容量仍不释放，但没有回信的擦除要能现场重试。
  noteEraseAccepted({ slot, box = 's', request = null, at = this.state.clock }) {
    let pending = request
      ? this.state.pendingErases.find((item) => item.request === request)
      : null;
    if (!pending) {
      const found = this.preflightErase({ slot, box });
      if (!found.ok) return found;
      pending = { box, slot, boot: this.currentBoot(box), request, status: 'requested', at };
      this.state.pendingErases.push(pending);
    }
    pending.status = 'accepted-unobserved';
    pending.request = pending.request ?? request;
    pending.acceptedAt = at;
    return { ok: true, pending };
  }

  eraseState(slot, box = 's') {
    const record = this.state.erases.find((item) => item.box === box && item.sector === slot && item.observed);
    return { observed: Boolean(record), at: record?.at ?? null, request: record?.request ?? null };
  }

  // ---------- 采集许可 ----------

  captureLicense(key, box = 's', { now = this.state.clock } = {}) {
    const request = this.state.captures.find((item) => item.key === key);
    if (!request) return { ok: false, reason: '没有该采集申请' };
    if (request.license?.granted) return { ...request.license, duplicate: true };
    const needed = Math.max(request.requestedPages ?? 0, this.params.capture.newPages, this.params.capture.minFree);
    const reasons = [];
    if (now > request.startBy) reasons.push(`超过受理时限 ${request.startBy}`);
    if (this.params.capture.startBy < needed) reasons.push('合同窗口不足以容纳申请页数');
    if (this.freeCount(box) < needed) reasons.push(`可写页不足：需要 ${needed}，现有 ${this.freeCount(box)}`);
    const license = {
      key, customer: request.customer, job: request.job,
      needed, free: this.freeCount(box), startBy: request.startBy,
      granted: reasons.length === 0, reasons,
      slots: reasons.length === 0 ? this.freeSlots(box).slice(0, needed).map((item) => item.slot) : [],
      at: now,
    };
    if (license.granted) {
      this.state.reservations.push({ key, slots: license.slots, at: now, box });
      request.license = license;
      request.stage = 'licensed';
    } else {
      // 被拒的许可不缓存：现场腾出可写页后可以重新申请。
      request.license = null;
    }
    return license;
  }

  reserves(slot, box = 's') {
    return this.state.reservations.some((item) => item.box === box && item.slots.includes(slot));
  }

  // 契约允许：被授予许可的那一份采集请求可以先占住已腾出的页。
  reservedFor(slot, box = 's') {
    return this.state.reservations.find((item) => item.box === box && item.slots.includes(slot)) ?? null;
  }

  // 已授予的许可占住页；任何别的写入 / 擦除都不能把它们顺带用掉。
  guardReserved(slot, box = 's') {
    const reservation = this.reservedFor(slot, box);
    if (!reservation) return null;
    return { ok: false, reason: `槽 ${slot} 已由采集许可 ${reservation.key} 占住` };
  }

  // ---------- 新记录实际入盒 ----------

  // 先算账：要写几页、写到哪里、原位会覆盖哪些旧内容，都不改动账本。
  preflightWrite({ pages = [], box = 's', customer = null, job = null }) {
    const wanted = pages.length;
    if (!wanted) return { ok: false, reason: '没有要写入的页' };
    const boot = this.currentBoot(box);
    const key = customer && job ? `capture:${customer}:${job}` : null;
    const reservation = key
      ? this.state.reservations.find((item) => item.key === key) ?? null : null;
    const free = this.freeSlots(box).filter((item) =>
      (reservation ? reservation.slots.includes(item.slot) : !this.reserves(item.slot, box)));
    if (free.length < wanted) {
      const blocked = !reservation && this.state.reservations.length > 0
        ? '；其余可写页已被别的采集许可占住' : '';
      return { ok: false, reason: `可写页不足：需要 ${wanted}，现有 ${free.length}${blocked}` };
    }
    const oldContent = [];
    const plan = [];
    for (let i = 0; i < wanted; i += 1) {
      const slot = free[i].slot;
      const prior = this.currentPage(slot, box);
      if (prior) {
        if (!this.#isRetained(slot, box)) {
          return { ok: false, reason: `槽 ${slot} 的旧内容唯一且未迁移，原位写入会丢掉旧波形` };
        }
        const save = this.state.saves.find((item) => item.box === box && item.slot === slot);
        oldContent.push({ slot, digest: prior.digest, copy: save?.copy ?? null });
      }
      plan.push({ slot, position: i });
    }
    return { ok: true, boot, slots: plan, oldContent, freeAfter: this.freeCount(box) - wanted,
      reservation: reservation?.key ?? null };
  }

  writeRecord({ customer, job, pages, box = 's', dryRun = false }) {
    const plan = this.preflightWrite({ pages, box, customer, job });
    if (!plan.ok) return plan;
    if (dryRun) return plan;
    const wanted = pages.length;
    const boot = plan.boot;
    const written = [];
    for (let i = 0; i < wanted; i += 1) {
      const slot = plan.slots[i].slot;
      const bytes = Buffer.isBuffer(pages[i]) ? pages[i] : Buffer.from(pages[i]);
      const digest = `write:${hashOf(bytes).slice(0, 16)}`;
      const previous = this.#latestPage(box, boot, slot);
      if (previous) {
        previous.supersededBy = this.state.pages.length + i;
        previous.supersededAt = this.state.clock;
      }
      this.state.pages.push({
        kind: 'page', box, boot, slot, group: `rec:${job}`, position: i,
        length: bytes.length, bytes, digest, device: 'service:write', at: this.state.clock,
        order: this.state.pages.length, admissible: true, usable: true, committed: false,
        record: { customer, job },
      });
      written.push({ slot, position: i, digest, length: bytes.length, bytes: toBase64(bytes) });
      this.state.writes.push({ box, slot, boot, customer, job, at: this.state.clock, digest });
    }
    // 许可被这份记录实际用掉后，预留随之解除。
    const key = `capture:${customer}:${job}`;
    this.state.reservations = this.state.reservations.filter((item) => item.key !== key);
    return { ok: true, customer, job, boot, written, oldContent: plan.oldContent,
      freeAfter: this.freeCount(box) };
  }

  // ---------- 原引用与证据 ----------

  claim(reference, { pageKeys = [], box = 's', span = null } = {}) {
    const boot = this.currentBoot(box);
    const evidence = [];
    for (const key of pageKeys) {
      const [slotText, group, positionText] = String(key).split('/');
      const slot = Number(slotText);
      const page = group
        ? this.#pageFor(box, boot, group, Number(positionText))
        : this.#latestPage(box, boot, slot);
      if (!page) continue;
      evidence.push({
        slot: page.slot, group: page.group, position: page.position, digest: page.digest,
        boot: page.boot, device: page.device, at: page.at, bytes: page.bytes ? toBase64(page.bytes) : null,
        admissible: page.admissible && page.boot === boot,
      });
    }
    if (!evidence.length && span) {
      for (const page of this.state.pages.filter((item) => item.box === box && item.boot === boot)) {
        evidence.push({
          slot: page.slot, group: page.group, position: page.position, digest: page.digest,
          boot: page.boot, device: page.device, at: page.at, bytes: page.bytes ? toBase64(page.bytes) : null,
          admissible: page.admissible && page.boot === boot,
        });
      }
    }
    const claim = { kind: 'claim', reference, span, boot, at: this.state.clock, evidence };
    this.state.claims.push(claim);
    return claim;
  }

  findClaim(reference) {
    let found = null;
    for (const claim of this.state.claims) {
      if (claim.kind !== 'claim' || claim.reference !== reference) continue;
      if (!found || claim.at >= found.at) found = claim;
    }
    return found;
  }

  auditEvidence(reference, box = 's') {
    const claim = this.findClaim(reference);
    if (!claim) return { ok: false, reason: '没有该原引用' };
    const switchAt = this.state.switches[claim.evidence[0]?.device]?.at ?? null;
    const bytes = [];
    const inadmissible = [];
    let offset = 0;
    for (const item of claim.evidence) {
      const length = item.bytes ? Buffer.from(item.bytes, 'base64').length : 0;
      const reason = !item.admissible ? '代次不符' :
        switchAt != null && item.at > switchAt ? '读自设备切换之后' : null;
      if (reason) inadmissible.push({ slot: item.slot, range: [offset, offset + length], reason });
      else bytes.push({ slot: item.slot, range: [offset, offset + length], source: item.device, at: item.at });
      offset += length;
    }
    return { ok: true, reference, span: claim.span, spanRead: [0, offset], admissible: bytes,
      inadmissible, complete: inadmissible.length === 0 };
  }

  // ---------- 掉电与恢复 ----------

  powerDown() { this.state.powerCycles += 1; return snapshot(this.state); }

  notePowerLoss(box = 's') {
    this.state.revalidationRequired = true;
    for (const save of this.state.saves) if (save.box === box) save.verifiedBoot = null;
  }

  // 重新上电后，只有原先读过的槽位在新代次里再次实际读到（空页也算读回），
  // 才能说明它没有变成别的记录、也没有被另一个物理位置顶替。
  // read 抛错（代次有 gap、该槽仍有页）时不得留下“已验证”的痕迹。
  async revalidateSlot({ slot, box = 's', read = null, evidence = null }) {
    if (typeof read !== 'function') {
      return { ok: false, reason: '重新上电后的可写资格需要一次实际读回，而不是重放旧回执' };
    }
    const boot = this.currentBoot(box);
    let page;
    try {
      page = await read({ slot, boot, box });
    } catch (error) {
      return { ok: false, slot, box, reason: error.message };
    }
    const save = this.state.saves.find((item) => item.box === box && item.slot === slot);
    if (save) {
      save.verifiedBoot = boot;
      save.revalidatedAt = this.state.clock;
    }
    if (this.state.saves.every((item) => item.box !== box || item.verifiedBoot !== null)) {
      this.state.revalidationRequired = false;
    }
    return { ok: true, slot, boot, readable: Boolean(page), evidence, free: this.freeCount(box) };
  }

  // 掉电后本槽何时重新具备可写资格：必须等到设备重新联网、在原有槽位实际读到
  // “没有页、没有观测到的擦除”。读回回执之外的东西一律不算。
  writableAfterRecovery({ slot, box = 's', readConfirmed = false }) {
    const boot = this.currentBoot(box);
    const page = this.#latestPage(box, boot, slot);
    const erase = this.eraseState(slot, box);
    const retained = this.state.saves.find((item) => item.box === box && item.slot === slot);
    const occupied = Boolean(page && page.usable && !erase.observed);
    return {
      slot, boot, writable: !occupied,
      qualified: readConfirmed && !occupied,
      reason: !readConfirmed ? '掉电后尚未在原有槽位实际读回，不能算可写'
        : (occupied ? '当前代次该槽仍有页面，需先迁移或观测到擦除' : '槽位已空'),
      retainedCopy: retained?.copy ?? null,
      erasedObservedAt: erase.at,
      powerCycles: this.state.powerCycles,
      revalidationRequired: this.state.revalidationRequired,
    };
  }

  // ---------- 同轮读预算下的计划 ----------

  plan({ box = 's', now = this.state.clock } = {}) {
    const { begin, end, readSlots } = this.params.window;
    const { newPages, minFree, startBy } = this.params.capture;
    const needed = Math.max(newPages, minFree);
    const boot = this.currentBoot(box);
    const freeBefore = this.freeCount(box);
    const inWindow = now >= begin && now <= end;
    const deadlineOK = now <= startBy;
    const budgetLeft = inWindow ? Math.max(0, readSlots - this.windowReadsUsed()) : readSlots;

    const independents = [];
    for (const slot of this.params.continuity?.independentSlots ?? []) {
      const page = this.currentPage(slot, box);
      if (!page) continue;
      if (this.#isRetained(slot, box)) continue;
      if (!page.usable) continue;
      independents.push({
        type: 'save-independent', slot, group: page.group, position: page.position,
        digest: page.digest, reads: page.committed ? 0 : 1, gain: 1,
      });
    }

    const recoveries = [];
    for (const parity of this.state.parities.filter((item) => item.box === box && item.boot === boot)) {
      for (let i = 0; i < parity.members.length; i += 1) {
        const position = parity.members[i];
        const page = this.#pageFor(box, boot, parity.group, position);
        if (!page || page.usable) continue;
        if (this.#isRetained(page.slot, box)) continue;
        const found = this.reconstruct(parity.group, position, box, boot);
        if (!found.ok) continue;
        recoveries.push({
          type: 'recover-segment', group: parity.group, position, slot: page.slot,
          reads: found.requiresReads, gain: 1, reconstruct: found,
        });
      }
    }

    const options = [];
    for (let k = 0; k <= independents.length; k += 1) {
      // 只有一轮读预算：要么先把校验和组成页读全还原一个故障段，要么先搬出高完整度的独立自检页；
      // 故障段的校验与组成页只有在同一轮里读全才算数，不能跨轮预支。
      for (let r = 0; r <= Math.min(recoveries.length, 1); r += 1) {
        const actions = [...independents.slice(0, k)];
        if (r > 0) actions.push(recoveries[0]);
        const reads = actions.reduce((sum, item) => sum + item.reads, 0);
        if (reads > budgetLeft) continue;
        const recovered = r > 0
          ? recoveries[0].reconstruct.sources
            .filter((item) => item.kind === 'page' && !item.committed).length : 0;
        // 故障段那两页（校验 + 组成页）在本轮被读走后，本轮抽给独立页的读额也要扣除——
        // 但校验页与组成页仍然因未确认而不能马上重用。
        const heldParityPages = r > 0 ? new Set([recoveries[0].slot]) : new Set();
        const gain = actions.reduce((sum, item) => sum + item.gain, 0);
        const projectedFree = freeBefore + gain;
        const admitted = deadlineOK && inWindow && projectedFree >= needed;
        const reasons = [];
        if (!inWindow) reasons.push('不在读取窗口内');
        if (!deadlineOK) reasons.push('已过受理时限');
        if (projectedFree < needed) reasons.push(`可写页不足：需要 ${needed}，计划后 ${projectedFree}`);
        options.push({ actions, reads, gain, projectedFree, admitted, reasons, recovered,
          heldParityPages: [...heldParityPages] });
      }
    }

    options.sort((a, b) =>
      Number(b.admitted) - Number(a.admitted) ||
      b.projectedFree - a.projectedFree ||
      b.recovered - a.recovered ||
      a.reads - b.reads);

    const chosen = options[0] ?? {
      actions: [], reads: 0, gain: 0, projectedFree: freeBefore, admitted: false,
      reasons: ['没有可行的读计划'], recovered: 0, heldParityPages: [],
    };

    const recoveredPositions = new Set(chosen.actions
      .filter((item) => item.type === 'recover-segment')
      .map((item) => `${item.group}:${item.position}`));
    const chosenRecovery = chosen.actions.find((item) => item.type === 'recover-segment') ?? null;
    const maintenance = [];
    for (const recovery of recoveries) {
      if (recoveredPositions.has(`${recovery.group}:${recovery.position}`)) continue;
      maintenance.push({
        group: recovery.group, position: recovery.position, slot: recovery.slot,
        reason: recoveredPositions.size
          ? '本轮读取预算已用于另一组校验与组成页，该故障段留维修单'
          : '本轮读取预算未覆盖校验与组成页，故障段留维修单',
      });
    }
    // 本轮读过的校验组成页，由于记录仍占着、未确认迁移，不能当作可重用。
    const held = chosenRecovery ? [{
      group: chosenRecovery.group, position: chosenRecovery.position,
      slot: chosenRecovery.slot, reason: '故障段的校验与组成页本轮已被读走，但记录未确认迁移，仍不可重用',
    }] : [];
    const leftBehind = independents.filter((item) =>
      !chosen.actions.some((action) => action.type === 'save-independent' && action.slot === item.slot));
    return {
      strategy: chosen.actions.some((item) => item.type === 'recover-segment')
        ? (chosen.actions.some((item) => item.type === 'save-independent')
          ? 'recover-and-evacuate' : 'recover-segment')
        : (chosen.actions.length ? 'evacuate-independent' : 'no-op'),
      window: { begin, end, open: inWindow },
      now, deadline: startBy, needed, freeBefore,
      projectedFree: chosen.projectedFree,
      captureAdmissible: chosen.admitted,
      reads: chosen.reads, budgetLeft,
      actions: chosen.actions.map((action) => ({
        type: action.type, slot: action.slot, group: action.group, position: action.position,
        reads: action.reads, gain: action.gain,
      })),
      leftBehind: leftBehind.map((item) => ({ slot: item.slot, group: item.group, position: item.position,
        reason: '未在本轮预算内确认独立保留' })),
      heldUnreusable: held,
      maintenance: chosen.admitted ? maintenance : [
        ...maintenance,
        ...(chosen.projectedFree < needed ? [{
          group: null, position: null, slot: null,
          reason: `计划后仅 ${chosen.projectedFree} 页可写，达不到 ${needed} 页，下一班采集无法在 ${startBy} 前开始`,
        }] : []),
      ],
      reasons: chosen.reasons,
    };
  }
}

export function snapshot(state) {
  return JSON.parse(JSON.stringify(state));
}

export { hashOf, toBytes, toBase64 };
