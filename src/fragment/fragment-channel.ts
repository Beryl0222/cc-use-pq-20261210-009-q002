// 命名兼容入口：单通道状态机实现位于 channel-manager.ts 并随其导出。
export { FragmentChannel } from './channel-manager';
export type {
  ChannelByteStep, ChannelFrameStep, ChannelTailResult,
} from './channel-manager';
