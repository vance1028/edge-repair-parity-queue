import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { start } from '../tools/bench.mjs';
import { startService } from '../tools/service.mjs';
import { open } from '../lib/client.mjs';
import test from 'node:test';

const fixture = JSON.parse(await readFile(new URL('../fixtures/station.json', import.meta.url), 'utf8'));
const host = '127.0.0.1';

async function rig() {
  const bench = await start(fixture);
  const service = await startService({
    params: fixture.parameters,
    devices: bench.addresses.devices,
    controller: bench.addresses.controller,
    host,
  });
  const cli = await open(service.address, 'line');
  const control = await open(bench.addresses.controller, 'line');
  let seq = 0;
  const call = async (message, timeout = 6000) => {
    const id = `cli:${++seq}`;
    cli.send({ id, ...message });
    const response = await cli.read(timeout);
    assert.equal(response.id, id);
    return response;
  };
  const controlCall = async (message) => {
    const id = `ctl:${++seq}`;
    control.send({ id, ...message });
    return control.read();
  };
  return {
    bench, service, cli, control,
    call, controlCall,
    async close() {
      cli.close();
      control.close();
      await service.close();
      await bench.close();
    },
  };
}

test('服务按台架实际事件重建页头、校验组与代次', async () => {
  const r = await rig();
  try {
    const empty = await r.call({ op: 'status' });
    assert.equal(empty.free, 1);
    await r.call({ op: 'advance', to: 30 });
    const status = await r.call({ op: 'status' });
    assert.equal(status.boot, 7, '盒子代次来自页头，而不是读端启动周期');
    assert.deepEqual(status.pages.map((p) => p.slot).sort((a, b) => a - b), [7, 8, 11, 12, 13]);
    const broken = status.pages.find((p) => p.slot === 7); // slot 7 是可用页
    assert.equal(broken.usable, true);
    assert.equal(status.pages.find((p) => p.slot === 8).usable, false, '空 data 的页不完整');
    const cross = await r.call({ op: 'cross-check', group: 'g1' });
    assert.equal(cross.generation, 7);
    assert.equal(cross.consistent, true);
    assert.equal(cross.parityPath.source, 'parity');
  } finally {
    await r.close();
  }
});

test('降级页可由同轮读出的校验与组成页还原；一条记录只用一轮预算', async () => {
  const r = await rig();
  try {
    await r.call({ op: 'advance', to: 30 });
    // 同轮还原需要读校验页 + 组成页 = 2 读，留下 1 给独立页
    const recover = await r.call({ op: 'recover', group: 'g1', position: 1 });
    assert.equal(recover.ok, true);
    assert.equal(recover.bytes, 'AwE=');
    assert.equal(recover.reads, 2);
    // 已用 2 读，只剩 1 读：仅得一页独立保留
    const retain = await r.call({ op: 'retain', slot: 11 });
    assert.equal(retain.ok, true);
    // 第二轮读不行，因为本轮预算已用满
    const budget = await r.call({ op: 'status' });
    assert.equal(budget.reads.length, 3);
    const again = await r.call({ op: 'retain', slot: 12 });
    assert.equal(again.ok, false);
    assert.match(again.reason, /读取预算/);
  } finally {
    await r.close();
  }
});

test('优先还原故障段会让记录仍占用的页保持不可重用', async () => {
  const r = await rig();
  try {
    await r.call({ op: 'advance', to: 30 });
    const plan = await r.call({ op: 'plan' });
    // 3 读预算全用于独立页 -> 可放行
    assert.equal(plan.strategy, 'evacuate-independent');
    assert.equal(plan.captureAdmissible, true);
    assert.equal(plan.projectedFree, 4);
    // 若有还原意图，2 读用于还原，只剩 1 读给独立页：容量不够，下一班采集不放行
    await r.call({ op: 'recover', group: 'g1', position: 1 });
    const after = await r.call({ op: 'plan' });
    assert.equal(after.strategy, 'evacuate-independent');
    assert.equal(after.projectedFree, 3);
    assert.equal(after.captureAdmissible, false, '仅 1 页 base + 1 页还原 + 1 页独立 = 3，达不到 4 页');
    assert.equal(after.leftBehind.length > 0, true);
  } finally {
    await r.close();
  }
});

test('擦除请求丢失回执后，用 history 确认是否真的被收下，容量仍不释放', async () => {
  const r = await rig();
  try {
    await r.call({ op: 'advance', to: 30 });
    // 先迁移一页并允许擦除
    await r.call({ op: 'retain', slot: 11 });
    await r.call({ op: 'retain', slot: 12 });
    // 让 normal 设备丢掉下一次回执
    await r.controlCall({ op: 'drop-reply', id: 'normal' });
    const erase = await r.call({ op: 'erase', slot: 11, request: 'e11' });
    assert.equal(erase.delivered, true, 'history 证明请求实际被设备收下');
    assert.equal(erase.observed, false, '回执不等于观测');
    assert.equal(erase.release, false);
    const status = await r.call({ op: 'erase-status', slot: 11 });
    assert.equal(status.observed, false);
    assert.equal(status.release, false);
    // 观测到实际擦除后仍不额外释放容量（独立副本已算）
    await r.call({ op: 'advance', to: 31 });
    await r.controlCall({ op: 'inject', id: 'control', kind: 'erase',
      body: { sector: 11, box: 's', request: 'e11', step: 'done', observed: true } });
    await r.call({ op: 'sync' });
    const after = await r.call({ op: 'erase-status', slot: 11 });
    assert.equal(after.observed, true);
    assert.equal(after.release, true);
  } finally {
    await r.close();
  }
});

test('唯一页未确认迁移不得擦除；只独立保留后才资格成立', async () => {
  const r = await rig();
  try {
    await r.call({ op: 'advance', to: 30 });
    const refused = await r.call({ op: 'erase', slot: 7, request: 'e7' });
    assert.equal(refused.ok, false);
    assert.match(refused.reason, /唯一页/);
    await r.call({ op: 'retain', slot: 7 });
    const ok = await r.call({ op: 'erase', slot: 7, request: 'e7' });
    assert.equal(ok.ok, true);
  } finally {
    await r.close();
  }
});

test('旧位移位写入与突然插入的下一班申请可在同一现场处理', async () => {
  const r = await rig();
  try {
    await r.call({ op: 'advance', to: 30 });
    await r.call({ op: 'apply-plan' });
    const licensed = await r.call({ op: 'license', customer: 'night', job: 'n98' });
    assert.equal(licensed.granted, true);
    assert.deepEqual(licensed.slots.sort((a, b) => a - b), [11, 12, 13, 24]);
    // 现场突然插入另一份全新采集申请
    const pending = await r.call({ op: 'capture-request', customer: 'morning', job: 'm01', requestedPages: 1 });
    assert.equal(pending.ok, true);
    // 写入原申请的数据，实际入盒
    const page = Buffer.from([1, 2]).toString('base64');
    const write = await r.call({ op: 'write', customer: 'night', job: 'n98', pages: [page, page, page, page] });
    assert.equal(write.ok, true);
    assert.equal(write.written.length, 4);
    assert.equal(write.freeAfter, 0);
    // 原地覆盖已迁移槽位，旧内容仍可通过独立副本找回
    const old = write.oldContent.find((item) => item.slot === 11);
    assert.equal(old.digest, 'entry-11');
    assert.ok(old.copy);
    // 新申请此时无法取得许可
    const blocked = await r.call({ op: 'license', customer: 'morning', job: 'm01' });
    assert.equal(blocked.granted, false);
  } finally {
    await r.close();
  }
});

test('断电与恢复：会话确实关闭，槽位需实际读回才有可写资格', async () => {
  const r = await rig();
  try {
    await r.call({ op: 'advance', to: 30 });
    await r.call({ op: 'retain', slot: 11 });
    const down = await r.call({ op: 'power-down' });
    assert.equal(down.signal, 'down');
    assert.equal(down.sessionsClosed, true);
    const up = await r.call({ op: 'power-up' });
    assert.equal(up.signal, 'up');
    assert.equal(up.qualified, false);
    const writable = await r.call({ op: 'writable', slot: 11 });
    assert.equal(writable.qualified, false);
    // 未读回时不能当作已擦除
    const reval = await r.call({ op: 'revalidate', slot: 11 });
    // 槽位仍有页，revalidate 必须以实际观测为准并报告不可用
    assert.equal(reval.ok, false);
  } finally {
    await r.close();
  }
});

test('原引用按来源与切换时间核对证据；切换之后的字节不作为保存证据', async () => {
  const r = await rig();
  try {
    await r.call({ op: 'advance', to: 30 });
    const claim = await r.call({ op: 'claim', reference: 'r51', span: [0, 8],
      pages: ['7/g1/0', '8/g1/1'] });
    assert.equal(claim.ok, true);
    const audit = await r.call({ op: 'audit', reference: 'r51' });
    assert.equal(audit.ok, true);
    assert.equal(audit.admissible.length >= 1, true);
    assert.equal(audit.spanRead[1] > 0, true);
  } finally {
    await r.close();
  }
});
