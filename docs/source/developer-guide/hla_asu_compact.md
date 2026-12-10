<!-- Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved. -->

# GLM HLA 的 ASU 双 namespace 个人补丁

默认 HLA 和 StoreV1 接口不变，通过 UCM YAML 显式启用：

```yaml
hla_asu_compact: true
use_layerwise: false
```

在唯一的 UcmPipelineStore 的 ucm_connector_config 中设置：

```yaml
store_pipeline: ASU
kv_ns_ids: [101, 102]  # Attention、KDA namespace
```

每个底层 Store 只收到一个 nsid。两个 Store 暂不共享 client 或注册资源。
配置使用 inline 参数，不支持 asu_config_path；PP/PCP/DCP 仍不支持。
模型范围是 GLM-5.3-Flash，一个 Attention group、align 模式同构 KDA 层。
独立 draft cache group、lite/monitor、非 512 字节对齐传输段不支持。
嵌入式 MTP 只有满足相同布局约束时可用，需单独做设备验证。

Direct 模式 Attention 条目保存整个 Attention group 的实际页面，包括 MLA/indexer，
valuesize 是该组所有层 page_size_bytes 之和，保留页内 scale/padding。
KDA 一层一个条目，valuesize 是一层各状态分量的实际字节总和，不复制统一页面尾部填充。
真实 ASU 需以对应固定 valuesize 创建 namespace，不能复用旧统一布局的大条目 namespace。

Scheduler 在 worker 握手后创建 Store，以 worker 实际格式为准，避免 Ascend 两端
Attention spec 不一致导致 key 不同。查询要求 Attention 连续前缀，以及同一 LCM 边界上
所有 KDA 层条目均存在；rank consistency 保留父类的失败条目处理。
key 包含原 group key、group ID、格式指纹及层信息，保留 TP rank 隔离。
同一 checkpoint 加载到多个物理 slot 时，按 key 和地址行匹配目标，不依赖请求顺序。
Direct key 域为 UCM_ASU_COMPACT_V1，fake 路径为 asu_fake_backend_path/hla-compact-v1/attention、state。

正常路径不输出逐条诊断日志。保留 Store 创建、IO 提交、等待及 check 的异常日志，
带 rank/device、操作、Store 类型、任务编号、首 wire key 和 group/block 信息及堆栈。
提交部分失败仍等待已提交的子任务结束；IO 超时按底层返回处理，不额外轮询超时任务。

CPU 测试：

```bash
python -m pytest --confcutdir=test/suites/Unit test/suites/Unit/test_hla_asu_compact.py -q
```

设备验证使用相同 prompt，固定 temperature=0、top_p=1、seed 与 max_tokens，
串行运行冷请求、HBM 热请求、reset HBM 后外部恢复，核对单次外部命中量并比较输出。
短请求或未形成可保存边界时不一定产生 IO。文件存在或 IO 返回成功不能单独证明数据正确。
跨进程写入/崩溃完整性仍依赖真实 ASU 单条目的原子性契约，CPU fake 测试不替代设备验证。

## Layerwise

```yaml
hla_asu_compact: true
use_layerwise: true
hybrid_linear_attention_layerwise: true
```

仍使用两个 Store：同一模型层的 MLA 和 indexer 合成一个 Attention 条目，KDA 一层一条。
条目分段格式必须同构。Attention valuesize 改为一对 MLA/indexer 页之和，KDA 不变；
Attention namespace 必须匹配新值，不能继续用 direct 模式的大条目 namespace。
先前 TP8 配置的预计值是 Attention=681984、KDA=573440 字节；配置变化后重新核对。

层映射来自 worker 实际 layer_name_to_id，并通过握手同步 scheduler。
使用 UCM_ASU_LAYERWISE_V1 域；fake 文件在 asu_fake_backend_path/layerwise-v1/attention、state。
与 direct 的旧条目隔离；PP/PCP/DCP 仍不支持。

加载复用原生 HLA 深度 2 预取/wait hook，MLA/indexer 共用一项任务。
保存由 MLA 完成后的 checkpoint hook 下发窗口条目，提前的 indexer hook 不提交组合条目。
wait_for_save 补齐尾部，等待全部任务、报告保存结果并释放事件，不发送空列或 Posix shard commit。
异常日志保留请求、层和底层 IO 错误；正常层 hook 不输出额外诊断信息。

新增 CPU 测试：test/suites/Unit/test_hla_asu_layerwise.py，覆盖加载去重、窗口保存、
缺层未命中、失败收尾、事件释放、握手以及跨物理 block 的逐字节恢复。
设备回归步骤与 direct 相同；两种模式的 checkpoint 时机不同，不要求命中 block 数相同。
