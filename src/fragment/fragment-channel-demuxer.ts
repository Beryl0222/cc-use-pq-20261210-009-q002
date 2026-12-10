// 命名兼容别名：部分编排视角把通道管理器称为“分片解复用器（Demuxer）”。
// 实际实现与状态、快照、配额熔断均在 FragmentChannelManager 中，此处仅做别名导出。

export { FragmentChannelManager as FragmentChannelDemuxer } from './channel-manager';
export { FragmentFrameScanner as FragmentFrameDemuxer } from './fragment-frame-scanner';
