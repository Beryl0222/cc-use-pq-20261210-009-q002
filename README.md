# StageCue Stream（便民直播场控与答复协同流式事件解析库）

`stagecue-stream` 是面向便民答疑直播彩排与场控协同回放场景的流式字节解析状态机基础库，基于 Node.js 与 TypeScript 构建。系统针对任意字节切分的混合事件流（`.scstream`）提供增量 UTF-8 解码、场控标签词法分析、内嵌 JSON 工具事件解析、多版本契约归一化、时间线作用域关联以及断点状态快照恢复能力。

## 核心特性与业务契约

1. **任意切分流式等价性**
   输入字节流可按整块、逐字节、半标签边界、多字节 UTF-8 汉字内部或突发分块方式到达。状态机保证不同分块调度产出的有序事件序列、物理字节偏移区间 `[startByteOffset, endByteOffset)`、诊断记录及会话统计结果完全一致。

2. **真正流结束前保持待定与峰值缓冲约束**
   在显式调用 `finish()` 到达流末尾（EOF）之前，任何跨块拆开的不完整 UTF-8 多字节序列、半闭合标签前缀（如 `<`、`</tool_`）、未闭合属性或 `]]>` 尾部前缀均保持在有界待定缓冲区内，不会提前误判为普通正文或语法损坏。解析全程实时监控待定字节占用，一旦超过 `maxPendingBytes` 上限即触发有界溢出诊断并跳转至 `@@CUE-SYNC@@` 同步点恢复。

3. **内嵌工具事件增量 JSON 状态机**
   `<tool_event>` 标签内部承载版本化（`v1` / `v2`）JSON 数据记录（仅作为离线结构化数据解析，不执行任何外部调用）。增量 JSON 状态机逐字符追踪容器嵌套深度、字符串转义与 `\uXXXX` 编码，确保出现在 JSON 字符串字面量内部的 `</tool_event>` 文本不会误触发外层闭合标签。

4. **前后台交错 `<frag>` 分片通道的流式解复用与故障隔离**
   医保、税务、公积金等后台协同坐席通过 `<frag channel="..." seq="..."[ resync="true"]>...</frag>` 分片帧，把同一张 `<tool_event>` 记录（JSON 文本、`\uXXXX` 转义乃至同一个三字节汉字）拆成互不相邻的小段穿插写入同一字节流。主管道在原始字节层运行 `<frag>` 帧扫描器（标签语法全为 ASCII，可在汉字字节中间可靠切帧），随后为每个 `channel` 维护**彼此独立**的 UTF-8 游标、增量 JSON 机与混合词法器：跨分片拼接还原工具事件，各通道之间以及与前台 `<cue>` 主轴之间的未完成 UTF-8 尾序列、半开标签、JSON 字符串屏蔽状态（含字符串内合法出现的 `</tool_event>` 字面量）绝不串扰。
   - `seq` 从 1 起按通道单调连续校验；断档发出 `FRAG_SEQ_GAP`、重号/乱序发出 `FRAG_SEQ_DUPLICATE`，均带该帧物理字节区间并把通道置入隔离。
   - 帧头残缺/非法（`FRAG_HEADER_INVALID`）、frag 帧 EOF 未闭合（`FRAG_FRAME_UNCLOSED`）、通道 JSON 损坏（`JSON_SYNTAX_ERROR` 等）或超出 `maxChannelPendingBytes`（`FRAG_CHANNEL_PENDING_LIMIT`）同样只隔离对应通道、释放其缓冲；前台主轴与其余健康通道继续解析。
   - 通道读到自己的恢复起点——分片上的 `resync="true"` 或跨分片字节级匹配的通道内 `@@CUE-SYNC@@\n`——才解除隔离重新接纳（`FRAG_CHANNEL_RESYNC` 为 warning 审计诊断，通道账本记录 `recoveryCount`）。
   - 拼合完成的工具事件按其 `<tool_event>` 携带的 `cue`/`cue_id` 登记账本，缺省绑定完成时刻前台正在进行的 `<cue>`；事件与回放索引的 `[startByteOffset, endByteOffset)` 覆盖该工具从**首帧 `<frag>` 起点到末帧 `</frag>` 闭合处**的原始物理跨距，并带 `channelId`。
   - 全局待定字节 = 前台主轴待定 + 所有在途通道待定，始终受 `maxPendingBytes` 约束。合计即将越线时按确定性规则（驻留字节降序、首见顺序、channel id）熔断**驻留占用最大的后台通道**（`FRAG_GLOBAL_PENDING_EVICTION`）并释放缓冲，优先保全前台与轻载通道；仅当前台主轴自身单路未闭合内容越线时，才由前台词法器触发 `BUFFER_LIMIT_EXCEEDED` 全流 `@@CUE-SYNC@@` 同步恢复，且不清空健康后台通道。
   - 全部通道状态（扫描器投机前缀/闭合探针、各通道解码器/词法器/JSON 机、拼接→物理偏移映射、序号与隔离状态、峰值）均进入断点快照，可在任意 `<frag>` 内部字节切点导出并精确续跑。

5. **公开答疑与私下转介边界校验及断点快照**
   协议归一化层对主持人口播提示（`<cue>`）、敏感字段掩码（`<redact>`）、后台部门转介单（`handoff_ticket`）、通用政策卡片（`policy_card`）、回访计划（`followup_plan`）及审核时标（`<stamp/>`）执行契约校验，维护单调回放偏移表，并支持在任意字节偏移处导出校验快照与精确断点续解。

## 目录结构

- `src/types/stream-types.ts`：流式事件、版本化领域记录、诊断码、回放偏移与快照类型定义
- `src/encoding/utf8-cursor.ts`：跨分块 UTF-8 字节解码器与物理字节偏移游标（含物理偏移显式喂入）
- `src/lexer/hybrid-tag-lexer.ts`：场控标签、实体转义、`<![RAW[...]]>` 原文段与同步恢复词法状态机
- `src/json/incremental-json-machine.ts`：栈式增量 JSON 状态机与字符串字面量屏蔽器
- `src/fragment/fragment-frame-scanner.ts`：`<frag>` 帧字节级扫描器（投机标签前缀、闭合探针、物理路由分类与快照）
- `src/fragment/channel-manager.ts`：多通道独立解析栈、seq 连续性、拼接↔物理偏移映射、通道隔离/恢复与配额熔断
- `src/protocol/contract-normalizer.ts`：`v1` / `v2` 字段归一化与公开/私下转介业务规则校验器
- `src/session/timeline-engine.ts`：会话时间线作用域、脱敏掩码传播与回放偏移索引引擎
- `src/checkpoint/snapshot-store.ts`：跨层原子状态快照序列化、完整性摘要与断点恢复存储
- `src/pipeline/stream-processor.ts`：流式解析主管道编排器（物理字节路由、全局待定配额与峰值）
- `src/verifier/split-verifier.ts`：多切分调度等价性与峰值待定缓冲核验器
- `src/cli/stagecue-cli.ts`：终端程序入口
- `scripts/build-frag-fixtures.js`：生成跨分片汉字字节切分等合成 `<frag>` 样本
- `fixtures/`：离线合成彩排流、异常恢复样本与三组 `<frag>` 交错/隔离/配额竞争样本
- `tests/`：单元测试与跨模块任意切分集成测试（含 `fragment-channels.test.ts`）

## 编译、测试与运行方式

编译 TypeScript 源码：

```bash
npm run build
```

执行全部单元测试与任意切分集成测试：

```bash
npm test
```

运行离线多切分等价性与峰值缓冲验收核验：

```bash
npm run accept
```

`<frag>` 交错分片场景的样本生成、专项验收与测试：

```bash
npm run fixtures:frag
npm run accept:frag          # frag-collab：跨分片汉字/\uXXXX/内嵌闭合字面量，零诊断
npm run accept:frag-fault    # frag-fault-isolation：序号/标签/JSON 故障隔离与三种恢复
npm run accept:frag-quota    # frag-quota-compete：全局配额竞争确定性熔断最大通道
npm run test:frag            # 仅运行 fragment-channels.test.ts（含逐字节断点扫描）

node dist/src/cli/stagecue-cli.js parse fixtures/frag-collab.scstream
node dist/src/cli/stagecue-cli.js verify-splits fixtures/frag-quota-compete.scstream --max-pending 1100 --channel-pending 1000000
node dist/src/cli/stagecue-cli.js checkpoint-replay fixtures/frag-collab.scstream --split-at 700
```

`parse` 输出的 `summary.channels` 给出每个逻辑通道的状态、最后 seq、接纳帧数、工具数、峰值待定字节、隔离/恢复次数与最近隔离码；`tool_data` 事件与回放索引条目带 `channelId`，其字节区间为跨帧物理跨度。

直接调用终端程序解析或验证样本：

```bash
node dist/src/cli/stagecue-cli.js parse fixtures/rehearsal-session.scstream
node dist/src/cli/stagecue-cli.js verify-splits fixtures/rehearsal-session.scstream --max-pending 4096
node dist/src/cli/stagecue-cli.js checkpoint-replay fixtures/rehearsal-session.scstream --split-at 137
```
