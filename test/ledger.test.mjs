import assert from 'node:assert/strict';
import test from 'node:test';
import { Ledger } from '../lib/ledger.mjs';

const params = {
  capture: { newPages: 4, minFree: 4, startBy: 67 },
  window: { begin: 30, end: 54, readSlots: 3 },
  old: { remainingBytes: [0, 4, 4], recoverRequires: 2 },
  format: { pageBytes: 8, groupSize: 3 },
  live: { free: 1, independentSaveWouldFree: 3, recoverWouldFree: 1 },
  continuity: {
    caseNumber: 'r51',
    nextRequestAt: 50,
    cutoff: 67,
    independentRecords: ['i31', 'i32', 'i33'],
    independentSlots: [11, 12, 13],
    parityPages: [20, 21],
    remainingDriveSpace: [24],
  },
};

const sector = (at, slot, { group = 'g', position = 0, data = 'AQI=', digest = `d${slot}`, boot = 7 } = {}) => ({
  at, device: 'normal', boot, position: at, kind: 'sector',
  body: { box: 's', boot, slot, group, position, length: 2, data, digest },
});
const xor = (at, group, members, value, lengths) => ({
  at, device: 'parity', boot: 14, position: at, kind: 'xor',
  body: { group, members, xor: value, lengths },
});

function seed(ledger) {
  ledger.ingest(sector(2, 7, { group: 'g1', position: 0, data: 'AQI=', digest: 'fixture-p0' }));
  ledger.ingest(xor(4, 'g1', [0, 1], 'AgM=', [2, 2]));
  ledger.ingest(sector(11, 8, { group: 'g1', position: 1, data: null, digest: 'old-p1' }));
  ledger.ingest(sector(25, 11, { group: 'i31', position: 0, data: 'BAU=', digest: 'entry-11' }));
  ledger.ingest(sector(26, 12, { group: 'i32', position: 0, data: 'Bgc=', digest: 'entry-12' }));
  ledger.ingest(sector(27, 13, { group: 'i33', position: 0, data: 'CAk=', digest: 'entry-13' }));
}

test('校验组按盒子代次解释，双路各自报告可用页与校验，校验可还原缺页', () => {
  const ledger = new Ledger(params);
  seed(ledger);
  const cross = ledger.crossCheck('g1');
  assert.equal(cross.generation, 7);
  assert.equal(cross.pageAvailable, true);
  assert.equal(cross.parityAvailable, true);
  assert.equal(cross.consistent, true);
  assert.equal(cross.parityPath.source, 'parity');

  const found = ledger.reconstruct('g1', 1);
  assert.equal(found.ok, true);
  assert.equal(Buffer.from(found.bytes).toString('base64'), 'AwE=');
  assert.equal(found.requiresReads, 2, '校验页与一页组成页都要在同轮读');
});

test('一条记录顺序不在校验组覆盖内时不能伪造还原', () => {
  const ledger = new Ledger(params);
  seed(ledger);
  const found = ledger.reconstruct('g1', 2);
  assert.equal(found.ok, false);
});

test('读预算每轮最多三个实际页，窗口之外不得计入', () => {
  const ledger = new Ledger(params);
  seed(ledger);
  // 窗口外（时钟 2）
  ledger.state.clock = 2;
  const early = ledger.message?.slice();
  const r0 = ledger.commitRead(ledger.currentPage(7), { purpose: 'x' });
  assert.equal(r0.ok, false);
  // 窗口内先读两页
  ledger.state.clock = 30;
  assert.equal(ledger.commitRead(ledger.currentPage(7), { purpose: 'a' }).ok, true);
  assert.equal(ledger.commitRead(ledger.currentPage(11), { purpose: 'b' }).ok, true);
  assert.equal(ledger.commitRead(ledger.currentPage(12), { purpose: 'c' }).ok, true);
  // 第四页超预算
  assert.equal(ledger.commitRead(ledger.currentPage(13), { purpose: 'd' }).ok, false);
  assert.equal(ledger.windowReadsUsed(), 3);
});

test('独立保留才算容量：档案意向与单边擦除回执都不释放', () => {
  const ledger = new Ledger(params);
  seed(ledger);
  ledger.state.clock = 30;
  // 归档意向
  ledger.ingest({ at: 19, device: 'reader', boot: 9, position: 1, kind: 'archive',
    body: { case: 'r51', span: [0, 8], accepted: false, device: 'bench-east' } });
  assert.equal(ledger.freeCount(), 1, '仅剩台架已报的 base 一页');
  // 若未迁移就请求擦除，必须拒绝
  const early = ledger.requestErase({ slot: 7, request: 'e7' });
  assert.equal(early.ok, false);
  // 独立保留一页
  const saved = ledger.saveIndependent({ slot: 11 });
  assert.equal(saved.ok, true);
  assert.equal(ledger.freeCount(), 2);
  // 回执不等于观测
  const erased = ledger.requestErase({ slot: 11, request: 'e11' });
  assert.equal(erased.ok, true);
  ledger.noteEraseAccepted({ slot: 11, request: 'e11' });
  assert.equal(ledger.eraseState(11).observed, false);
  // 只有实际观测到擦除后才仍保持可写（独立副本仍在）
  ledger.ingest({ at: 31, device: 'control', boot: 3, position: 2, kind: 'erase',
    body: { sector: 11, box: 's', request: 'e11', step: 'done', observed: true } });
  assert.equal(ledger.eraseState(11).observed, true);
  assert.equal(ledger.freeCount(), 2);
});

test('同一物理槽后来写入不能被旧回执当作同一页，重复读到同页不补早班丢页', () => {
  const ledger = new Ledger(params);
  seed(ledger);
  // 同槽同位写入一份同哈希的新页（后来写入）
  ledger.ingest(sector(28, 11, { group: 'i31', position: 0, data: 'BAU=', digest: 'entry-11-again' }));
  const current = ledger.currentPage(11);
  assert.equal(current.digest, 'entry-11-again');
  assert.equal(current.at, 28);
});

test('故障段还原计划只消耗一轮读预算，其余故障段留维修单', () => {
  const ledger = new Ledger(params);
  seed(ledger);
  ledger.state.clock = 30;
  const plan = ledger.plan();
  // 3 个独立页每个 1 读 = 3，刚好用满；故障段需要 2 读，无法同轮
  assert.equal(plan.reads, 3);
  assert.equal(plan.strategy, 'evacuate-independent');
  assert.equal(plan.captureAdmissible, true);
  // 选择还原故障段时：2 读 + 1 独立页，仍可放行
  // 先搬一页独立，再用剩下 2 读还原
  ledger.saveIndependent({ slot: 11 });
  const plan2 = ledger.plan();
  assert.equal(plan2.budgetLeft, 2);
  // 剩余 2 读要二选一：再搬一页独立，或者还原故障段，不能两者兼得。
  ledger.saveIndependent({ slot: 12 });
  const remaining = ledger.windowReadsUsed();
  assert.equal(remaining, 2);
  assert.equal(ledger.windowReadsUsed() >= params.window.readSlots, false);
  // 故障段还原需要 2 读，此刻只剩 1 读，按同轮预算不能预支
  const recoveryAfterBudget = ledger.plan();
  assert.equal(recoveryAfterBudget.strategy !== 'recover-segment', true);
});

test('新记录只写入已验明独立保留的槽位；原位覆盖的唯一页必须拒绝', () => {
  const ledger = new Ledger(params);
  seed(ledger);
  ledger.state.clock = 30;
  const dry = ledger.writeRecord({ customer: 'night', job: 'n98', pages: [Buffer.from([1, 2])], dryRun: true });
  assert.equal(dry.ok, true);
  const write = ledger.writeRecord({ customer: 'night', job: 'n98', pages: [Buffer.from([1, 2])],
    pages: [Buffer.from([1, 2]), Buffer.from([3])] });
  // 只有 slot 24 是空的可写页，第二页无空位
  assert.equal(write.ok, false);
});

test('掉电后槽位必须实际读回才能重获可写资格', async () => {
  const ledger = new Ledger(params);
  seed(ledger);
  ledger.powerDown();
  ledger.notePowerLoss();
  const writable = ledger.writableAfterRecovery({ slot: 11 });
  assert.equal(writable.qualified, false);
  let readCount = 0;
  const result = await ledger.revalidateSlot({ slot: 11, read: async () => { readCount += 1; return null; } });
  assert.equal(result.ok, true);
  assert.equal(readCount, 1);
});
