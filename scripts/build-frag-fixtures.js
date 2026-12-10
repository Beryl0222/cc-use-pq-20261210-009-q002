// 生成 <frag> 交错分片场景的离线合成样本（虚构数据）。
// 关键：跨分片汉字切分通过 Buffer 字节级切割实现——某个三字节汉字的首字节留在
// 上一个 frag 载荷末尾，其余续字节出现在同一 channel 下一个 frag 载荷开头，
// 两帧之间夹着帧标签、主持人正文与其他部门分片。
//
// 运行：node scripts/build-frag-fixtures.js

const fs = require('node:fs');
const path = require('node:path');

const FIXTURE_DIR = path.join(__dirname, '..', 'fixtures');

const utf8 = (s) => Buffer.from(s, 'utf8');

function fragFrame(channel, seq, body, options = {}) {
  const attrs = ` channel="${channel}" seq="${seq}"${options.resync ? ' resync="true"' : ''}`;
  const head = utf8(`<frag${attrs}>`);
  const bodyBuf = Buffer.isBuffer(body) ? body : utf8(body);
  return Buffer.concat([head, bodyBuf, utf8('</frag>')]);
}

/** 按给定字节切点把文档切成多段 Buffer（切点按原始 UTF-8 字节下标） */
function splitBytes(doc, cuts) {
  const buf = Buffer.isBuffer(doc) ? doc : utf8(doc);
  const sorted = [...new Set(cuts)].filter((c) => c > 0 && c < buf.length).sort((a, b) => a - b);
  const parts = [];
  let prev = 0;
  for (const cut of sorted) {
    parts.push(buf.subarray(prev, cut));
    prev = cut;
  }
  parts.push(buf.subarray(prev));
  return parts;
}

function byteIndexOf(buf, text) {
  return buf.indexOf(utf8(text));
}

function writeFixture(fileName, blocks) {
  const parts = blocks.map((b) => (Buffer.isBuffer(b) ? b : utf8(b)));
  const buf = Buffer.concat(parts);
  fs.writeFileSync(path.join(FIXTURE_DIR, fileName), buf);
  console.log(`wrote ${fileName}: ${buf.length} bytes, ${blocks.length} blocks`);
  return buf;
}

// ---------------------------------------------------------------------------
// 样本 1：健康的多通道交错拼合（跨分片汉字 / \uXXXX / 字符串内嵌 </tool_event>）
// ---------------------------------------------------------------------------

const medDoc = utf8(
  '<tool_event name="handoff_ticket" schema="v2" id="evt-med-collab" cue="cue-joint-1">' +
    '{"ticketId":"TKT-MED-COLLAB-01","targetDepartment":"medical_benefit_desk",' +
    '"issueSummary":"跨统筹区医保中断后等待期核定，字符串内字面量 </tool_event> 不应闭合外层，关键字核的三字节被拆到不同帧",' +
    '"slaHours":24,"contactChannel":"private_inbox","requiresMaterialCheck":true}</tool_event>',
);
const medEmbeddedLiteral = byteIndexOf(medDoc, '</tool_event>'); // JSON 字符串内的第一个出现
const medHe = byteIndexOf(medDoc, '核');
const medCuts = [
  byteIndexOf(medDoc, '等待期核定') + utf8('等待期核定').length,
  medEmbeddedLiteral + utf8('</tool_').length, // 把内嵌字面量切成 </tool_ | event>
  medHe + 1, // 汉字“核”(E6 A0 B8) 只保留首字节在本段末尾
];
const medParts = splitBytes(medDoc, medCuts);
console.log('med parts', medParts.map((p) => p.length), 'split he at', medHe);

const taxDoc = utf8(
  '<tool_event name="handoff_ticket" schema="v2" id="evt-tax-collab">' +
    '{"ticketId":"TKT-TAX-COLLAB-01","targetDepartment":"tax_service_desk",' +
    '"issueSummary":"个税专项附加扣除复核，\\u4fbf\\u6c11服务跨片拼接",' +
    '"slaHours":12,"contactChannel":"callback_window","requiresMaterialCheck":false}</tool_event>',
);
const taxUnicodeCut = byteIndexOf(taxDoc, '\\u4f') + 4; // 切开 \u4f | bf民
const taxCuts = [byteIndexOf(taxDoc, '扣除复核') + utf8('扣除复核').length, taxUnicodeCut];
const taxParts = splitBytes(taxDoc, taxCuts);
console.log('tax parts', taxParts.map((p) => p.length));

const hfDoc = utf8(
  '<tool_event name="followup_plan" schema="v2" id="evt-hf-collab" cue="cue-joint-1">' +
    '{"planId":"PLN-HF-COLLAB-01","ticketId":"TKT-MED-COLLAB-01",' +
    '"checklist":["核对异地购房提取材料","衔接公积金台账","下播后反馈办理路径"],' +
    '"deadlineHours":48,"ownerDept":"housing_fund_desk"}</tool_event>',
);
const hfGong = byteIndexOf(hfDoc, '公');
const hfParts = splitBytes(hfDoc, [hfGong + 1]); // “公”(E5 85 AC) 首字节留在 seq1 末尾
console.log('hf parts', hfParts.map((p) => p.length), 'gong at', hfGong);

const collabBlocks = [
  '<!-- 多部门联合答疑：frag 交错分片与通道级隔离/配额核验样本（全部编号虚构） -->\n',
  '<segment id="seg-frag-collab" title="多部门联合答疑分片协同" topic="joint_duty" phase="qa"/>\n',
  '<cue id="cue-joint-1" schema="v2" role="host" dept="front_desk" mode="public_general" turn="1" ts="19:30:00.000">\n',
  '各位观众晚上好，这里是多部门联合答疑现场。医保、税务、公积金三条后台专线的转介单将以 &lt;frag&gt; 分片帧方式穿插送达，同一通道的分片按 seq 拼接还原。\n',
  '<redact kind="phone" mask="[热线号码已屏蔽]">0571-88889999</redact> 请大家以公屏口径为准。\n',
  fragFrame('medical', 1, medParts[0]),
  '\n主持人穿插：医保分片正在拼接，税务与公积金专线同步在线，前台口播不受分片状态影响。\n',
  fragFrame('tax', 1, taxParts[0]),
  fragFrame('medical', 2, medParts[1]),
  fragFrame('housing', 1, hfParts[0]),
  fragFrame('tax', 2, taxParts[1]),
  '\n主持人继续：各部门分片之间夹着的口播正文与其他通道帧都必须独立解析、互不串扰。\n',
  fragFrame('medical', 3, medParts[2]),
  fragFrame('tax', 3, taxParts[2]),
  fragFrame('medical', 4, medParts[3]),
  fragFrame('housing', 2, hfParts[1]),
  '\n三条专线的转介单与回访计划均已跨分片拼合完成，主持人收口。\n',
  '</cue>\n',
  '<stamp cue="cue-joint-1" schema="v2" reviewer="joint_duty_auditor" verdict="approved" ts="19:42:10.000" note="交错分片拼合与通道隔离核验通过"/>\n',
];
writeFixture('frag-collab.scstream', collabBlocks);

// ---------------------------------------------------------------------------
// 样本 2：单通道故障隔离 + 三种恢复起点（resync 属性 / 通道内哨兵 / 健康通道对照）
// ---------------------------------------------------------------------------

const fundDoc1 = utf8(
  '<tool_event name="handoff_ticket" schema="v2" id="evt-fund-ok">' +
    '{"ticketId":"TKT-FUND-OK-01","targetDepartment":"housing_fund_desk",' +
    '"issueSummary":"公积金提取材料预审，台账单片",' +
    '"slaHours":36,"contactChannel":"private_inbox","requiresMaterialCheck":true}',
); // 故意不在本段闭合 tool_event / JSON
const fundDoc2 = utf8('</tool_event>');
const fundParts = splitBytes(Buffer.concat([fundDoc1, fundDoc2]), [
  byteIndexOf(Buffer.concat([fundDoc1, fundDoc2]), '台账') + utf8('台账').length + 1,
]);

const taxPartial = utf8(
  '<tool_event name="handoff_ticket" schema="v2" id="evt-tax-gap">' +
    '{"ticketId":"TKT-TAX-GAP","targetDepartment":"tax_service_desk","issueSummary":"断档前在途分片',
);
const taxRecoverDoc = utf8(
  '<tool_event name="handoff_ticket" schema="v2" id="evt-tax-recovered">' +
    '{"ticketId":"TKT-TAX-RECOVERED","targetDepartment":"tax_service_desk",' +
    '"issueSummary":"resync 恢复起点后的税务转介单","slaHours":12,' +
    '"contactChannel":"callback_window","requiresMaterialCheck":false}</tool_event>',
);

const hfGoodDoc = utf8(
  '<tool_event name="followup_plan" schema="v2" id="evt-hf-good">' +
    '{"planId":"PLN-HF-GOOD","ticketId":"TKT-FUND-OK-01",' +
    '"checklist":["核对公积金缴存明细"],"deadlineHours":24,"ownerDept":"housing_fund_desk"}</tool_event>',
);
const hfDupDoc = utf8(
  '<tool_event name="followup_plan" schema="v2" id="evt-hf-dup">' +
    '{"planId":"PLN-HF-DUP","ticketId":"TKT-FUND-OK-01",' +
    '"checklist":["重复序号帧不应被接纳"],"deadlineHours":24,"ownerDept":"housing_fund_desk"}</tool_event>',
);
const hfMarkerTail = utf8('NC@@\n') ; // 与 seq3 的 '@@CUE-SY' 拼成 @@CUE-SYNC@@\n
const hfRecoverDoc = utf8(
  '<tool_event name="followup_plan" schema="v2" id="evt-hf-recovered">' +
    '{"planId":"PLN-HF-RECOVERED","ticketId":"TKT-FUND-OK-01",' +
    '"checklist":["通道内同步标记恢复后的回访计划"],"deadlineHours":30,"ownerDept":"housing_fund_desk"}</tool_event>',
);

const medBadDoc = utf8(
  '<tool_event name="handoff_ticket" schema="v2" id="evt-med-bad">' +
    '{"ticketId":"TKT-MED-BAD","targetDepartment":"medical_benefit_desk",' +
    '"issueSummary":"故意拼写错误的 JSON（尾随逗号）","slaHours":24,}',
);
const medRecoverDoc = utf8(
  '<tool_event name="handoff_ticket" schema="v2" id="evt-med-recovered">' +
    '{"ticketId":"TKT-MED-RECOVERED","targetDepartment":"medical_benefit_desk",' +
    '"issueSummary":"resync 恢复后的医保转介单","slaHours":20,' +
    '"contactChannel":"private_inbox","requiresMaterialCheck":true}</tool_event>',
);

const faultBlocks = [
  '<!-- 单通道序号/标签/JSON 故障隔离与通道自身恢复样本（虚构数据） -->\n',
  '<segment id="seg-frag-isolation" title="分片故障隔离演练" topic="fault_isolation" phase="qa"/>\n',
  '<cue id="cue-frag-1" schema="v2" role="host" dept="front_desk" mode="public_general" turn="1" ts="20:10:00.000">\n',
  '故障隔离演练开场：某路坐席分片可能断档、重号或 JSON 损坏，前台口播与其余健康通道必须照常连续解析。\n',
  '<redact kind="case_ref" mask="[转介编号已屏蔽]">SYNTH-FRAG-0001</redact>\n',
  fragFrame('fund', 1, fundParts[0]),
  // 健康公积金通道的两个分片紧邻完成（含“单”字字节级跨片），其转介单先入账供后续回访引用
  fragFrame('fund', 2, fundParts[1]),
  fragFrame('tax', 1, taxPartial),
  // 无法归属通道的残缺帧头（缺少 channel）
  '<frag seq="1">缺少 channel 属性的孤儿帧载荷</frag>',
  fragFrame('housing', 1, hfGoodDoc.subarray(0, byteIndexOf(hfGoodDoc, '"checklist"') + 1)),
  fragFrame('housing', 2, hfGoodDoc.subarray(byteIndexOf(hfGoodDoc, '"checklist"') + 1)),
  // 重号 seq=2：触发 FRAG_SEQ_DUPLICATE 并隔离 housing
  fragFrame('housing', 2, hfDupDoc),
  // 隔离期间的普通帧（seq=4）不得重新接纳
  fragFrame('tax', 4, utf8('隔离期间的普通分片，应被忽略')),
  // 医保通道 JSON 损坏：通道级隔离
  fragFrame('medical', 1, medBadDoc),
  // 健康公积金通道完成拼合（引用的 TKT-FUND-OK-01 尚未完成——fund seq2 在后面；
  // 为避免未知引用噪声，fund 完成帧放在本帧之前的顺序由下方调整）
  // housing 隔离后用跨两帧的通道内 @@CUE-SYNC@@ 恢复
  fragFrame('housing', 3, utf8('@@CUE-SY')),
  // tax 经 resync="true" 恢复
  fragFrame('tax', 1, taxRecoverDoc, { resync: true }),
  // housing 哨兵后半 + 恢复后的完整工具
  fragFrame('housing', 4, Buffer.concat([hfMarkerTail, hfRecoverDoc])),
  // medical 经 resync="true" 恢复
  fragFrame('medical', 1, medRecoverDoc, { resync: true }),
  '\n演练收尾：主持人的 &lt;/redact&gt; 与 &lt;/cue&gt; 字样只是口播文本，真正的闭合标签始终由前台主轴独立闭合，未被任何后台通道状态吞掉。\n',
  '</cue>\n',
  '<stamp cue="cue-frag-1" schema="v2" reviewer="duty_auditor" verdict="needs_followup" ts="20:25:00.000" note="通道隔离与恢复演练"/>\n',
];
writeFixture('frag-fault-isolation.scstream', faultBlocks);

// ---------------------------------------------------------------------------
// 样本 3：全局 maxPendingBytes 配额竞争（多路在途，确定性熔断最大通道）
// ---------------------------------------------------------------------------

function quotaPartial(id, dept, padLength, channelPad) {
  // 载荷停在 JSON 字符串中间（不闭合引号/工具标签），通道持续驻留待定字节
  const prefix = `<tool_event name="handoff_ticket" schema="v2" id="${id}">{"ticketId":"${id.replace('EVT-', 'TKT-')}","targetDepartment":"${dept}","issueSummary":"`;
  return Buffer.concat([utf8(prefix), Buffer.from('A'.repeat(padLength), 'ascii')]);
}

const quotaBlocks = [
  '<!-- 全局待定字节配额竞争与最大通道确定性熔断样本（虚构数据） -->\n',
  '<segment id="seg-frag-quota" title="配额竞争熔断演练" topic="quota_competition" phase="qa"/>\n',
  '<cue id="cue-quota-1" schema="v2" role="host" dept="front_desk" mode="public_general" turn="1" ts="21:00:00.000">\n',
  '配额竞争演练开始：三路后台分片同时在途挂起。\n',
  fragFrame('tax', 1, quotaPartial('EVT-QUOTA-TAX', 'tax_service_desk', 520)),
  fragFrame('medical', 1, quotaPartial('EVT-QUOTA-MED', 'medical_benefit_desk', 300)),
  fragFrame('housing', 1, quotaPartial('EVT-QUOTA-HF', 'housing_fund_desk', 140)),
  '\n主持人插播一句轻量口播，前台主轴保持推进。\n',
  // 各通道续片完成（被熔断的 tax 续片在隔离期到达，将被丢弃）
  fragFrame('tax', 2, utf8('尾部补齐","slaHours":12,"contactChannel":"callback_window","requiresMaterialCheck":false}</tool_event>')),
  fragFrame('medical', 2, utf8('尾部补齐","slaHours":24,"contactChannel":"private_inbox","requiresMaterialCheck":true}</tool_event>')),
  fragFrame('housing', 2, utf8('尾部补齐","slaHours":36,"contactChannel":"private_inbox","requiresMaterialCheck":true}</tool_event>')),
  '\n配额竞争演练结束，前台收口。\n',
  '</cue>\n',
];
writeFixture('frag-quota-compete.scstream', quotaBlocks);

console.log('fixture generation complete');
