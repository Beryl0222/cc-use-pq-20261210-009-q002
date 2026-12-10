// 前后台交错 <frag> 分片通道的流式解复用、跨分片拼合、通道级故障隔离、
// 全局配额竞争熔断，以及任意切分 / 任意字节断点快照续跑的等价性验收测试。

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { describe, it } from 'node:test';
import { FragmentFrameScanner } from '../src/fragment/fragment-frame-scanner';
import { StageCueStreamProcessor } from '../src/pipeline/stream-processor';
import {
  buildChunkSchedule,
  runWithCheckpoints,
  SplitEquivalenceVerifier,
} from '../src/verifier/split-verifier';
import type {
  FragmentChannelSummary, NormalizedToolPayload, StageCueEvent, StreamDiagnostic,
  StreamProcessorConfig,
} from '../src/types/stream-types';

const COLLAB_FIXTURE = resolve(__dirname, '../../fixtures/frag-collab.scstream');
const FAULT_FIXTURE = resolve(__dirname, '../../fixtures/frag-fault-isolation.scstream');
const QUOTA_FIXTURE = resolve(__dirname, '../../fixtures/frag-quota-compete.scstream');
const RECOVERY_FIXTURE = resolve(__dirname, '../../fixtures/fault-recovery.scstream');

const COLLAB_CFG: Partial<StreamProcessorConfig> = { maxPendingBytes: 4096, maxChannelPendingBytes: 4096 };
const FAULT_CFG: Partial<StreamProcessorConfig> = { maxPendingBytes: 4096, maxChannelPendingBytes: 4096 };
const QUOTA_CFG: Partial<StreamProcessorConfig> = { maxPendingBytes: 1100, maxChannelPendingBytes: 1_000_000 };

function readFixture(path: string): Buffer {
  return readFileSync(path);
}

function runWhole(path: string, config?: Partial<StreamProcessorConfig>) {
  const raw = readFixture(path);
  const run = StageCueStreamProcessor.runChunks([raw], config);
  return { raw, run };
}

interface ToolDataView {
  readonly eventSeq: number;
  readonly channelId?: string;
  readonly activeCueId?: string;
  readonly tool: NormalizedToolPayload;
  readonly startByteOffset: number;
  readonly endByteOffset: number;
}

function toolDataViews(events: readonly StageCueEvent[], channelId?: string): ToolDataView[] {
  const out: ToolDataView[] = [];
  for (const e of events) {
    if (e.payload.type !== 'tool_data') continue;
    if (channelId !== undefined && e.payload.channelId !== channelId) continue;
    out.push({
      eventSeq: e.eventSeq,
      channelId: e.payload.channelId,
      activeCueId: e.payload.activeCueId,
      tool: e.payload.tool,
      startByteOffset: e.startByteOffset,
      endByteOffset: e.endByteOffset,
    });
  }
  return out;
}

function channelMap(summary: { channels?: readonly FragmentChannelSummary[] }): Map<string, FragmentChannelSummary> {
  return new Map((summary.channels ?? []).map((c) => [c.channelId, c]));
}

/** 对输入的每一个字节切点执行快照导出 + 新实例续跑，要求事件/诊断/摘要完全一致 */
function assertEveryCheckpointCutEquivalent(
  raw: Uint8Array,
  config: Partial<StreamProcessorConfig>,
  label: string,
): void {
  const baseline = StageCueStreamProcessor.runChunks([raw], config);
  for (let cut = 1; cut < raw.length; cut += 1) {
    const { run } = runWithCheckpoints(raw, [cut], config);
    assert.deepEqual(run.events, baseline.events, `${label} 字节切点 ${cut} 事件分叉`);
    assert.deepEqual(run.diagnostics, baseline.diagnostics, `${label} 字节切点 ${cut} 诊断分叉`);
    assert.deepEqual(run.summary, baseline.summary, `${label} 账本/峰值分叉`);
  }
}

function buildFrame(channel: string, seq: number, body: Buffer | string, extra = ''): Buffer {
  const bodyBuf = Buffer.isBuffer(body) ? body : Buffer.from(body, 'utf8');
  return Buffer.concat([
    Buffer.from(`<frag channel="${channel}" seq="${seq}"${extra}>`, 'utf8'),
    bodyBuf,
    Buffer.from('</frag>', 'utf8'),
  ]);
}

describe('<frag> 多通道交错分片解复用与跨分片拼合', () => {
  it('跨分片三字节汉字、\\uXXXX 转义与 JSON 字符串内嵌 </tool_event> 均正确还原且零诊断', () => {
    const { raw, run } = runWhole(COLLAB_FIXTURE, COLLAB_CFG);

    assert.equal(run.diagnostics.length, 0, run.diagnostics.map((d) => `${d.code}@${d.startByteOffset}`).join(';'));
    assert.equal(run.summary.errorDiagnosticCount, 0);

    const med = toolDataViews(run.events, 'medical');
    assert.equal(med.length, 1);
    assert.equal(med[0]!.channelId, 'medical');
    assert.equal(med[0]!.activeCueId, 'cue-joint-1');
    assert.equal(med[0]!.tool.kind, 'handoff_ticket');
    if (med[0]!.tool.kind !== 'handoff_ticket') throw new Error('narrow');
    assert.equal(med[0]!.tool.ticketId, 'TKT-MED-COLLAB-01');
    assert.equal(med[0]!.tool.cueId, 'cue-joint-1');
    // 被拆在 medical seq2/seq3/seq4 边界的内嵌闭合字面量必须只是字符串文本
    assert.ok(
      med[0]!.tool.issueSummary.includes('字符串内字面量 </tool_event> 不应闭合外层'),
      `内嵌闭合字面量被误处理：${med[0]!.tool.issueSummary}`,
    );
    // “核”的 E6 首字节留在 seq1 末尾、A0 B8 在 seq2 开头，字节级跨片后必须还原
    assert.ok(med[0]!.tool.issueSummary.includes('关键字核的三字节被拆到不同帧'));

    const tax = toolDataViews(run.events, 'tax');
    assert.equal(tax.length, 1);
    assert.equal(tax[0]!.channelId, 'tax');
    // tax 的 <tool_event> 未携带 cue/cue_id，完成时刻前台 cue-joint-1 正在进行 -> 默认绑定
    assert.equal(tax[0]!.activeCueId, 'cue-joint-1');
    assert.equal(tax[0]!.tool.kind, 'handoff_ticket');
    if (tax[0]!.tool.kind !== 'handoff_ticket') throw new Error('narrow');
    assert.equal(tax[0]!.tool.ticketId, 'TKT-TAX-COLLAB-01');
    // 标签未显式携带 cue/cue_id：按完成时刻前台进行中的 cue-joint-1 默认绑定
    assert.equal(tax[0]!.tool.cueId, 'cue-joint-1');
    // \u4f 与 bf 被拆在 tax seq2/seq3 之间
    assert.ok(tax[0]!.tool.issueSummary.includes('便民服务跨片拼接'), tax[0]!.tool.issueSummary);

    const hf = toolDataViews(run.events, 'housing');
    assert.equal(hf.length, 1);
    assert.equal(hf[0]!.tool.kind, 'followup_plan');
    if (hf[0]!.tool.kind !== 'followup_plan') throw new Error('narrow');
    assert.equal(hf[0]!.tool.planId, 'PLN-HF-COLLAB-01');
    assert.deepEqual(hf[0]!.tool.checklist, ['核对异地购房提取材料', '衔接公积金台账', '下播后反馈办理路径']);

    // 账本登记与完成顺序
    const cue = run.summary.cues.find((c) => c.cueId === 'cue-joint-1')!;
    assert.ok(cue, '账本应包含 cue-joint-1');
    assert.equal(cue.closed, true);
    assert.equal(cue.redactedSpanCount, 1);
    assert.deepEqual(cue.ticketIds, ['TKT-TAX-COLLAB-01', 'TKT-MED-COLLAB-01']);
    assert.deepEqual(cue.followupPlanIds, ['PLN-HF-COLLAB-01']);
    assert.equal(cue.latestVerdict, 'approved');

    // 通道账本：seq 连续性计数与工具计数
    const channels = channelMap(run.summary);
    assert.equal(channels.get('medical')?.state, 'active');
    assert.equal(channels.get('medical')?.acceptedFrameCount, 4);
    assert.equal(channels.get('medical')?.lastSeq, 4);
    assert.equal(channels.get('tax')?.acceptedFrameCount, 3);
    assert.equal(channels.get('housing')?.acceptedFrameCount, 2);
    for (const id of ['medical', 'tax', 'housing']) assert.equal(channels.get(id)?.toolEventCount, 1);

    // 回放索引中的物理区间 = 首帧起点 -> 末帧闭合处的原始物理跨距
    for (const view of [med[0]!, tax[0]!, hf[0]!]) {
      const entry = run.summary.replayIndex.find((i) => i.eventSeq === view.eventSeq)!;
      assert.equal(entry.channelId, view.channelId);
      const head = raw.subarray(entry.startByteOffset, entry.startByteOffset + 40).toString('utf8');
      assert.ok(head.startsWith('<frag channel="'), `工具事件起点应为首帧 <frag>：${head.slice(0, 40)}`);
      assert.equal(raw.subarray(entry.endByteOffset - 7, entry.endByteOffset).toString('utf8'), '</frag>');
      assert.ok(entry.endByteOffset <= raw.length);
    }
  });

  it('SplitEquivalenceVerifier 在五种切分调度与断点续跑下对 collab 样本给出完全一致结果', () => {
    const raw = readFixture(COLLAB_FIXTURE);
    const report = new SplitEquivalenceVerifier().verifyAllSchedules(raw, COLLAB_CFG);
    assert.equal(report.passed, true, JSON.stringify(report.schedules, null, 2));
    assert.equal(report.baselineDiagnosticCount, 0);
    assert.equal(report.schedules.length, 6);
    for (const schedule of report.schedules) {
      assert.equal(schedule.eventsEquivalent, true, `${schedule.schedule} 事件不等价：${schedule.firstMismatchReason}`);
      assert.equal(schedule.diagnosticsEquivalent, true);
      assert.equal(schedule.summaryEquivalent, true);
      assert.equal(schedule.peakPendingBytes, report.baselinePeakPendingBytes);
      assert.equal(schedule.withinPendingBudget, true);
    }
  });

  it('多种随机突发种子下 collab 样本的有序事件、诊断、摘要与峰值零分叉', () => {
    const raw = readFixture(COLLAB_FIXTURE);
    const baseline = StageCueStreamProcessor.runChunks([raw], COLLAB_CFG);
    for (const seed of [17, 99991, 20261210, 8675309, 424242]) {
      const chunks = buildChunkSchedule(raw, 'burst-jitter', seed);
      const candidate = StageCueStreamProcessor.runChunks(chunks, COLLAB_CFG);
      assert.deepEqual(candidate.events, baseline.events, `种子 ${seed} 事件分叉`);
      assert.deepEqual(candidate.diagnostics, baseline.diagnostics, `种子 ${seed} 诊断分叉`);
      assert.equal(candidate.summary.finalStateDigest, baseline.summary.finalStateDigest);
      assert.equal(candidate.summary.peakPendingBytes, baseline.summary.peakPendingBytes);
      assert.deepEqual(candidate.summary.channels, baseline.summary.channels);
    }
  });

  it('在 collab 与 fault 样本的每一个字节切点导出快照并续跑，输出逐字段一致', () => {
    assertEveryCheckpointCutEquivalent(readFixture(COLLAB_FIXTURE), COLLAB_CFG, 'collab');
    assertEveryCheckpointCutEquivalent(readFixture(FAULT_FIXTURE), FAULT_CFG, 'fault');
  });
});

describe('<frag> 单通道故障隔离与通道自身恢复', () => {
  it('序号断档/重号、残缺帧头、JSON 损坏只隔离对应通道，前台主轴与健康通道照常完成', () => {
    const { raw, run } = runWhole(FAULT_FIXTURE, FAULT_CFG);

    const byCode = new Map<string, StreamDiagnostic[]>();
    for (const d of run.diagnostics) {
      const list = byCode.get(d.code) ?? [];
      list.push(d);
      byCode.set(d.code, list);
    }
    assert.equal(run.diagnostics.length, 7, JSON.stringify(run.diagnostics.map((d) => d.code)));
    assert.equal(run.summary.errorDiagnosticCount, 4);

    // 残缺/无法归属的帧头：带物理区间且不归属任何通道
    const headerFault = byCode.get('FRAG_HEADER_INVALID')!;
    assert.equal(headerFault.length, 1);
    assert.equal(headerFault[0]!.contextChannel, undefined);
    assert.equal(
      raw.subarray(headerFault[0]!.startByteOffset, headerFault[0]!.endByteOffset).toString('utf8').startsWith('<frag seq="1">'),
      true,
    );

    // 序号断档（tax 1 -> 4）
    const gap = byCode.get('FRAG_SEQ_GAP')!.find((d) => d.contextChannel === 'tax')!;
    assert.ok(gap.message.includes('期望 seq=2') && gap.message.includes('实际 seq=4'));
    assert.ok(raw.subarray(gap.startByteOffset, gap.endByteOffset).toString('utf8').includes('channel="tax"'));

    // 序号重号（housing seq=2 重复）
    const dup = byCode.get('FRAG_SEQ_DUPLICATE')!.find((d) => d.contextChannel === 'housing')!;
    assert.ok(dup.message.includes('重号'));
    assert.ok(raw.subarray(dup.startByteOffset, dup.endByteOffset).toString('utf8').includes('channel="housing"'));

    // 通道 JSON 语法损坏：根因诊断保留精确物理区间与通道归属
    const jsonFault = byCode.get('JSON_SYNTAX_ERROR')!.find((d) => d.contextChannel === 'medical')!;
    assert.equal(jsonFault.layer, 'json');
    assert.equal(raw.subarray(jsonFault.startByteOffset, jsonFault.endByteOffset).toString('utf8'), '}');

    // 三种通道自身恢复起点：tax/medical 用 resync="true"，housing 用跨两帧的通道内哨兵
    const resyncs = byCode.get('FRAG_CHANNEL_RESYNC') ?? [];
    assert.equal(resyncs.length, 3);
    assert.ok(resyncs.some((d) => d.contextChannel === 'tax' && d.severity === 'warning'));
    assert.ok(resyncs.some((d) => d.contextChannel === 'medical' && d.severity === 'warning'));
    const markerResync = resyncs.find((d) => d.contextChannel === 'housing')!;
    // 哨兵跨 seq3/seq4 两个不相邻 frag：物理区间首段是 '@@CUE-SY'，末段是 'NC@@\n'
    assert.equal(raw.subarray(markerResync.startByteOffset, markerResync.startByteOffset + 8).toString('utf8'), '@@CUE-SY');
    assert.equal(raw.subarray(markerResync.endByteOffset - 5, markerResync.endByteOffset).toString('utf8'), 'NC@@\n');

    // 故障前的健康工具与故障后的恢复工具全部入账；损坏/重复记录不产生 tool_data
    const ids = toolDataViews(run.events).map((t) => t.tool.eventId).sort();
    assert.deepEqual(ids, [
      'evt-fund-ok',
      'evt-hf-good',
      'evt-hf-recovered',
      'evt-med-recovered',
      'evt-tax-recovered',
    ]);

    const channels = channelMap(run.summary);
    assert.equal(channels.get('fund')?.state, 'active');
    assert.equal(channels.get('fund')?.isolationCount, 0);
    assert.equal(channels.get('fund')?.toolEventCount, 1);
    assert.equal(channels.get('tax')?.state, 'active');
    assert.equal(channels.get('tax')?.isolationCount, 1);
    assert.equal(channels.get('tax')?.recoveryCount, 1);
    assert.equal(channels.get('tax')?.isolationCode, 'FRAG_SEQ_GAP');
    assert.equal(channels.get('housing')?.state, 'active');
    assert.equal(channels.get('housing')?.recoveryCount, 1);
    assert.equal(channels.get('housing')?.toolEventCount, 2);
    assert.equal(channels.get('housing')?.isolationCode, 'FRAG_SEQ_DUPLICATE');
    assert.equal(channels.get('medical')?.state, 'active');
    assert.equal(channels.get('medical')?.recoveryCount, 1);
    assert.equal(channels.get('medical')?.isolationCode, 'JSON_SYNTAX_ERROR');

    // 前台主轴完整收口：真实 </redact></cue> 未被任何通道字符串状态吞掉
    const cue = run.summary.cues.find((c) => c.cueId === 'cue-frag-1')!;
    assert.equal(cue.closed, true);
    assert.equal(cue.redactedSpanCount, 1);
    assert.ok(cue.publicCharCount > 0);
    assert.deepEqual(cue.ticketIds, ['TKT-FUND-OK-01', 'TKT-TAX-RECOVERED', 'TKT-MED-RECOVERED']);
    assert.deepEqual(cue.followupPlanIds, ['PLN-HF-GOOD', 'PLN-HF-RECOVERED']);
    assert.equal(run.diagnostics.some((d) => d.code === 'TIMELINE_UNMATCHED_CLOSE'), false);
    const escapedMention = run.events
      .filter((e) => e.payload.type === 'narrative_text')
      .map((e) => (e.payload.type === 'narrative_text' ? e.payload.publicText : ''))
      .join('');
    assert.ok(escapedMention.includes('</redact>') && escapedMention.includes('</cue>'), '实体转义的标签字样应作为口播文本保留');

    // 全部切分调度与断点续跑等价
    const report = new SplitEquivalenceVerifier().verifyAllSchedules(raw, FAULT_CFG);
    assert.equal(report.passed, true, JSON.stringify(report.schedules, null, 2));
    for (const s of report.schedules) {
      assert.equal(s.eventsEquivalent, true, s.firstMismatchReason);
      assert.equal(s.diagnosticsEquivalent, true, s.firstMismatchReason);
      assert.equal(s.summaryEquivalent, true, s.firstMismatchReason);
      assert.equal(s.peakPendingBytes, report.baselinePeakPendingBytes);
    }
  });

  it('通道内 @@CUE-SYNC@@ 被拆在两个 frag 帧之间时，隔离通道仍能在哨兵处恢复', () => {
    const stream = Buffer.concat([
      Buffer.from('<cue id="cue-m" role="host" dept="front_desk" mode="public_general" turn="1" ts="21:00:00">\n', 'utf8'),
      buildFrame('h', 1, '<tool_event name="followup_plan" schema="v2" id="p1">{"planId":"P1","ticketId":"T1","checklist":["a"],"deadlineHours":12,"ownerDept":"d"}</tool_event>'),
      buildFrame('h', 2, '<tool_event name="followup_plan" schema="v2" id="p2">{"planId":"P2","ticketId":"T1","checklist":["b"],"deadlineHours":12,"ownerDept":"d"}</tool_event>'),
      buildFrame('h', 2, 'dup'),
      buildFrame('h', 3, '@@CUE-SY'),
      buildFrame('h', 4, Buffer.concat([
        Buffer.from('NC@@\n', 'utf8'),
        Buffer.from('<tool_event name="followup_plan" schema="v2" id="p3">{"planId":"P3","ticketId":"T1","checklist":["c"],"deadlineHours":12,"ownerDept":"d"}</tool_event>', 'utf8'),
      ])),
      Buffer.from('</cue>', 'utf8'),
    ]);
    const run = StageCueStreamProcessor.runChunks([stream], { maxPendingBytes: 4096 });
    const channels = channelMap(run.summary);
    assert.equal(channels.get('h')?.state, 'active');
    assert.equal(channels.get('h')?.recoveryCount, 1);
    // p1=seq1 合法工具，p2=seq2 合法工具；第三个同 seq=2 的重复帧（body='dup'）触发隔离并丢弃；
    // 跨帧哨兵恢复后 p3 重新接纳
    assert.deepEqual(toolDataViews(run.events).map((t) => t.tool.eventId), ['p1', 'p2', 'p3']);
    assert.ok(run.diagnostics.some((d) => d.code === 'FRAG_SEQ_DUPLICATE' && d.contextChannel === 'h'));
    assert.ok(run.diagnostics.some((d) => d.code === 'FRAG_CHANNEL_RESYNC' && d.contextChannel === 'h'));

    for (const kind of ['single-byte', 'half-tag', 'utf8-mid-char', 'burst-jitter'] as const) {
      const chunks = buildChunkSchedule(stream, kind, 777);
      const candidate = StageCueStreamProcessor.runChunks(chunks);
      assert.deepEqual(candidate.events, run.events, `${kind} 事件分叉`);
      assert.deepEqual(candidate.diagnostics, run.diagnostics, `${kind} 诊断分叉`);
      assert.deepEqual(candidate.summary, run.summary);
    }
    assertEveryCheckpointCutEquivalent(stream, { maxPendingBytes: 4096 }, 'marker-recovery');
  });
});

describe('全局 maxPendingBytes 配额竞争与确定性熔断', () => {
  it('多路在途时熔断驻留占用最大的后台通道并释放缓冲，保全前台与轻载通道', () => {
    const { raw, run } = runWhole(QUOTA_FIXTURE, QUOTA_CFG);

    const evictions = run.diagnostics.filter((d) => d.code === 'FRAG_GLOBAL_PENDING_EVICTION');
    assert.equal(evictions.length, 1);
    const eviction = evictions[0]!;
    assert.equal(eviction.contextChannel, 'tax');
    assert.equal(eviction.layer, 'fragment');
    assert.ok(eviction.message.includes('tax'));
    assert.ok(
      raw.subarray(eviction.startByteOffset, eviction.endByteOffset).toString('utf8').startsWith('<frag channel="tax"'),
    );

    const channels = channelMap(run.summary);
    assert.equal(channels.get('tax')?.state, 'isolated');
    assert.equal(channels.get('tax')?.isolationCode, 'FRAG_GLOBAL_PENDING_EVICTION');
    assert.equal(channels.get('tax')?.toolEventCount, 0);
    assert.ok((channels.get('tax')?.peakPendingBytes ?? 0) > (channels.get('medical')?.peakPendingBytes ?? 0));
    assert.ok((channels.get('tax')?.peakPendingBytes ?? 0) > (channels.get('housing')?.peakPendingBytes ?? 0));

    assert.equal(channels.get('medical')?.state, 'active');
    assert.equal(channels.get('medical')?.toolEventCount, 1);
    assert.equal(channels.get('housing')?.state, 'active');
    assert.equal(channels.get('housing')?.toolEventCount, 1);

    const ids = toolDataViews(run.events).map((t) => t.tool.eventId).sort();
    assert.deepEqual(ids, ['EVT-QUOTA-HF', 'EVT-QUOTA-MED']);

    const cue = run.summary.cues.find((c) => c.cueId === 'cue-quota-1')!;
    assert.equal(cue.closed, true);
    assert.deepEqual(cue.ticketIds, ['TKT-QUOTA-MED', 'TKT-QUOTA-HF']);

    // 所有切分调度下熔断诊断、事件、账本与峰值完全一致，且核验器认可配额处置
    const report = new SplitEquivalenceVerifier().verifyAllSchedules(raw, QUOTA_CFG);
    assert.equal(report.passed, true, JSON.stringify(report.schedules, null, 2));
    assert.equal(report.baselineDiagnosticCount, 1);
    for (const s of report.schedules) {
      assert.equal(s.eventsEquivalent, true, s.firstMismatchReason);
      assert.equal(s.diagnosticsEquivalent, true, s.firstMismatchReason);
      assert.equal(s.summaryEquivalent, true, s.firstMismatchReason);
      assert.equal(s.peakPendingBytes, report.baselinePeakPendingBytes);
      assert.equal(s.withinPendingBudget, true);
    }
  });

  it('配额竞争场景的每一个字节断点快照续跑结果不分叉（含熔断状态）', () => {
    assertEveryCheckpointCutEquivalent(readFixture(QUOTA_FIXTURE), QUOTA_CFG, 'quota');
  });

  it('仅前台主轴自身越线时仍走 BUFFER_LIMIT_EXCEEDED 全流同步恢复', () => {
    const overflow = Buffer.from([
      '<segment id="seg-b" title="b" topic="t" phase="qa"/>',
      '<cue id="cue-front-over" role="host" dept="front_desk" mode="public_general" turn="1" ts="22:00:00">',
      '前台超长未闭合工具载荷：',
      '<tool_event name="policy_card" schema="v2" id="evt-overflow">{"cardId":"C-OVER","topic":"x","generalRule":"',
      'X'.repeat(260),
      '@@CUE-SYNC@@\n',
      '<cue id="cue-front-after" role="host" dept="front_desk" mode="public_general" turn="2" ts="22:01:00">',
      '同步恢复后的正常口播。',
      '</cue>',
    ].join('\n'), 'utf8');

    const run = StageCueStreamProcessor.runChunks([overflow], { maxPendingBytes: 120, maxJsonDepth: 24 });
    assert.ok(run.diagnostics.some((d) => d.code === 'BUFFER_LIMIT_EXCEEDED'), '应触发前台 BUFFER_LIMIT_EXCEEDED');
    assert.ok(run.events.some((e) => e.payload.type === 'sync_resumed' && e.payload.reason === 'fault_recovery'));
    const afterCue = run.summary.cues.find((c) => c.cueId === 'cue-front-after')!;
    assert.ok(afterCue, '同步恢复后的 cue 必须正常解析');
    assert.equal(afterCue.closed, true);

    // 既有故障恢复样本在紧缩预算下的全切分等价性不回归
    const faultRaw = readFixture(RECOVERY_FIXTURE);
    const report = new SplitEquivalenceVerifier().verifyAllSchedules(faultRaw, { maxPendingBytes: 420 });
    assert.equal(report.passed, true, JSON.stringify(report.schedules, null, 2));
    assert.ok(report.baselineDiagnosticCount >= 1);
  });
});

describe('未闭合通道 JSON 字符串不得串扰前台标签（原始缺陷回归）', () => {
  it('后台 frag 停在未闭合 JSON 引号中时，主持人紧随的 </redact> 与 </cue> 仍由前台独立闭合', () => {
    const stream = Buffer.from([
      '<cue id="cue-swallow" schema="v2" role="host" dept="front_desk" mode="public_general" turn="1" ts="23:00:00.000">',
      '开场提示，下面有脱敏号码 <redact kind="phone" mask="[号码已屏蔽]">000-0000-0000',
      '<frag channel="legal" seq="1"><tool_event name="handoff_ticket" schema="v2" id="evt-swallow" cue="cue-swallow">{"ticketId":"TKT-SWALLOW","targetDepartment":"tax_service_desk","issueSummary":"分片恰好停在未闭合字符串"</frag>',
      '</redact> 主持人继续播报不被吞掉的正文。',
      '</cue>',
    ].join('\n'), 'utf8');

    const whole = StageCueStreamProcessor.runChunks([stream], { maxPendingBytes: 4096 });

    // 前台作用域完整收口
    const cue = whole.summary.cues.find((c) => c.cueId === 'cue-swallow')!;
    assert.ok(cue, '前台 cue 必须登记');
    assert.equal(cue.closed, true);
    assert.equal(cue.redactedSpanCount, 1);
    assert.equal(whole.events.filter((e) => e.payload.type === 'cue_closed').length, 1);
    assert.equal(whole.events.filter((e) => e.payload.type === 'redaction_closed').length, 1);
    assert.equal(whole.diagnostics.some((d) => d.code === 'TIMELINE_UNMATCHED_CLOSE'), false);

    // 通道 legal 的工具在 EOF 仍未闭合，产生通道层 EOF 诊断且归属 legal，但不影响前台
    const channelEof = whole.diagnostics.find((d) => d.layer === 'lexer' && d.contextChannel === 'legal');
    assert.ok(channelEof, '未闭合通道工具应产生带通道归属的 EOF 诊断');
    assert.equal(channelEof?.code, 'LEXER_UNCLOSED_TOOL_EVENT_AT_EOF');
    const channels = channelMap(whole.summary);
    assert.equal(channels.get('legal')?.acceptedFrameCount, 1);

    // 任意切分（含逐字节、标签内部、随机突发）与快照续跑结果一致
    for (const kind of ['single-byte', 'half-tag', 'utf8-mid-char', 'burst-jitter'] as const) {
      const chunks = buildChunkSchedule(stream, kind, 20261210);
      const candidate = StageCueStreamProcessor.runChunks(chunks, { maxPendingBytes: 4096 });
      assert.deepEqual(candidate.events, whole.events, `${kind} 事件分叉`);
      assert.deepEqual(candidate.diagnostics, whole.diagnostics, `${kind} 诊断分叉`);
      assert.deepEqual(candidate.summary, whole.summary, `${kind} 摘要分叉`);
    }
    assertEveryCheckpointCutEquivalent(stream, { maxPendingBytes: 4096 }, 'swallow-regression');
  });
});

describe('<frag> EOF 残缺帧与单通道待定配额', () => {
  it('流结束时未闭合的 frag 帧发出带物理区间的 FRAG_FRAME_UNCLOSED 并隔离该通道', () => {
    const stream = Buffer.from([
      '<cue id="c-eof" role="host" dept="front_desk" mode="public_general" turn="1" ts="23:30:00">',
      '正文。',
      '<frag channel="z" seq="1"><tool_event name="handoff_ticket" schema="v2" id="e-z">{"ticketId":"T-Z","targetDepartment":"tax_service_desk","issueSummary":"半截',
    ].join('\n'), 'utf8');

    const run = StageCueStreamProcessor.runChunks([stream], { maxPendingBytes: 4096 });
    const unclosed = run.diagnostics.find((d) => d.code === 'FRAG_FRAME_UNCLOSED' && d.contextChannel === 'z')!;
    assert.ok(unclosed);
    assert.equal(unclosed.severity, 'error');
    assert.equal(stream.subarray(unclosed.startByteOffset, unclosed.endByteOffset).toString('utf8').startsWith('<frag channel="z"'), true);
    const channels = channelMap(run.summary);
    assert.equal(channels.get('z')?.state, 'isolated');
    assert.equal(channels.get('z')?.isolationCode, 'FRAG_FRAME_UNCLOSED');
    // 前台 cue 仍由时间线 EOF 收口
    assert.equal(run.summary.cues.find((c) => c.cueId === 'c-eof')?.closed, true);

    for (const kind of ['single-byte', 'half-tag', 'utf8-mid-char', 'burst-jitter'] as const) {
      const candidate = StageCueStreamProcessor.runChunks(buildChunkSchedule(stream, kind, 5), { maxPendingBytes: 4096 });
      assert.deepEqual(candidate.diagnostics, run.diagnostics, `${kind} 诊断分叉`);
      assert.deepEqual(candidate.summary, run.summary, `${kind} 摘要分叉`);
    }
  });

  it('frag 开标签在 EOF 被截断（缺少 >）时报告帧残缺且不产生通道状态', () => {
    const stream = Buffer.from([
      '<cue id="c-eof2" role="host" dept="front_desk" mode="public_general" turn="1" ts="23:31:00">',
      '正文。',
      '<frag channel="w" seq="1"',
    ].join('\n'), 'utf8');
    const run = StageCueStreamProcessor.runChunks([stream], { maxPendingBytes: 4096 });
    const diag = run.diagnostics.find((d) => d.code === 'FRAG_FRAME_UNCLOSED' && d.contextChannel === 'w')!;
    assert.ok(diag);
    assert.ok(diag.message.includes('开标签'));
    assert.equal(run.summary.channels?.length ?? 0, 0);
  });

  it('单通道待定字节超过 maxChannelPendingBytes 时仅隔离该通道', () => {
    const stream = Buffer.concat([
      Buffer.from('<cue id="c-q" role="host" dept="front_desk" mode="public_general" turn="1" ts="23:32:00">\n', 'utf8'),
      buildFrame('big', 1, Buffer.concat([
        Buffer.from('<tool_event name="policy_card" schema="v2" id="C-BIG">{"cardId":"C1","topic":"t","generalRule":"', 'utf8'),
        Buffer.from('Y'.repeat(300), 'ascii'),
      ])),
      Buffer.from('\n</cue>', 'utf8'),
    ]);
    const run = StageCueStreamProcessor.runChunks([stream], { maxPendingBytes: 4096, maxChannelPendingBytes: 200 });
    const quotaDiag = run.diagnostics.find((d) => d.code === 'FRAG_CHANNEL_PENDING_LIMIT')!;
    assert.ok(quotaDiag && quotaDiag.contextChannel === 'big');
    const channels = channelMap(run.summary);
    assert.equal(channels.get('big')?.state, 'isolated');
    assert.equal(channels.get('big')?.isolationCode, 'FRAG_CHANNEL_PENDING_LIMIT');
    assert.equal(run.events.filter((e) => e.payload.type === 'tool_data').length, 0);
    // 前台 cue 照常闭合
    assert.equal(run.summary.cues.find((c) => c.cueId === 'c-q')?.closed, true);
  });
});

describe('FragmentFrameScanner 字节级帧边界与投机前缀', () => {
  it('在标签名/闭合前缀/汉字字节任意切分下正确分类路由并保留物理偏移', () => {
    const bytes = Buffer.from('<cue id="c1">x</cue><frag channel="a" seq="1">汉</frag>', 'utf8');
    const scanner = new FragmentFrameScanner();
    const routes: Array<{ offset: number; route: string }> = [];
    let opened: ReturnType<FragmentFrameScanner['feedByte']>['opened'];
    let closed: ReturnType<FragmentFrameScanner['feedByte']>['closed'];
    for (let i = 0; i < bytes.length; i += 1) {
      const step = scanner.feedByte(bytes[i]!, i);
      for (const r of step.routed) routes.push({ offset: r.offset, route: r.route });
      if (step.opened) opened = step.opened;
      if (step.closed) closed = step.closed;
    }
    const eof = scanner.finishEof(bytes.length);
    assert.equal(eof.routed.length, 0);
    assert.ok(opened && opened.channel === 'a' && opened.seq === 1);
    assert.ok(closed && closed.end === bytes.length);
    // 前台 <cue> 标签字节全部以 outer 路由释放
    assert.equal(routes.find((r) => r.offset === 0)?.route, 'outer');
    // frag 帧头首字节与闭合标签字节不归 outer
    const fragStart = bytes.indexOf('<frag');
    assert.equal(routes.find((r) => r.offset === fragStart)?.route, 'frame-header');
    const closeStart = bytes.indexOf('</frag>');
    assert.equal(routes.find((r) => r.offset === closeStart)?.route, 'frame-close');
    // “汉”的三个字节属于 frame-body
    const hanStart = bytes.indexOf(Buffer.from('汉', 'utf8'));
    for (let k = 0; k < 3; k += 1) {
      assert.equal(routes.find((r) => r.offset === hanStart + k)?.route, 'frame-body');
    }
  });

  it('非 frag 的候选标签在确认后按物理顺序原样释放给前台', () => {
    const scanner = new FragmentFrameScanner();
    const first = scanner.feedByte(0x3c, 0); // '<' 投机缓存
    assert.equal(first.routed.length, 0);
    const second = scanner.feedByte(0x63, 1); // 'c' 与 frag 前缀分歧
    const outer = second.routed.filter((r) => r.route === 'outer');
    assert.deepEqual(outer.map((r) => r.offset), [0, 1]);
    assert.deepEqual(outer.map((r) => r.byte), [0x3c, 0x63]);
  });
});
