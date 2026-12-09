<!-- Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved. -->

# GLM HLA 的 ASU 双 namespace 个人补丁

这是个人分支上的显式启用功能。默认 HLA 和 StoreV1 接口保持不变。
实现位于 `ucm/integration/vllm/hla_asu_connector.py` 和
`ucm/integration/vllm/hla_asu_layout.py`。

## 配置和支持范围

在现有 UCM YAML 的顶层添加：

```yaml
hla_asu_compact: true
use_layerwise: false
```

保留原有 `ucm_connectors` 配置，在唯一的 `UcmPipelineStore` 的
`ucm_connector_config` 中设置：

```yaml
store_pipeline: ASU
kv_ns_ids: [101, 102]  # 示例：Attention namespace、KDA namespace
```

两个 nsid 必须不同。ASU 地址、transport provider 等沿用现有配置；每个底层
Store 实际只收到一个 nsid。配置使用 inline 参数，不支持 `asu_config_path`。
启用后强制打开 rank consistency，避免本地已知的失败保存被继续复用。

首版仅支持 GLM-5.3-Flash、一个 Attention 缓存组、align 模式的同构 KDA 层、
非 layerwise、PP=PCP=DCP=1、直接 ASU pipeline。独立 draft cache group、
lite/monitor 模式、不同 KDA 状态维度或 dtype、非 512 字节对齐的传输段会报错。
嵌入式 MTP 仅在其缓存仍满足上述结构时可用，需单独做设备验证。

## 固定条目格式

Attention Store 每个 key 保存一个 Attention group 的页面，包含 MLA 和 indexer。
只包含该组的实际页面，不包含 KDA 列；Attention 页内的 padding 和 scale 格式保留。
valuesize 是该组所有层 `page_size_bytes` 的总和。

KDA Store 每个 key 保存一层在指定边界的状态。按 spec 的 `shapes/dtypes`
依次序列化卷积和递归状态（以及 spec 明确声明的其他状态分量），去掉物理页面尾部
padding；所有 KDA 层必须具有相同的状态格式。valuesize 是一层所有状态分量的字节数之和。
12 层组和 11 层组分别展开成 12、11 个等长条目。

启动时 `Compact ASU attention/state` 日志打印两个 nsid、valuesize 和传输段长度。
真实 ASU 必须提前以对应 valuesize 创建 namespace。不要沿用旧统一布局的 namespace。
TP、MTP、dtype 或恢复状态配置改变时重新核对 valuesize。

ASU 传输段要求 512 字节对齐，因此实现拒绝无法无损紧凑保存的非对齐分量，
不通过扩大传输长度读取张量边界之外的数据。HBM 寻址继续使用真实 block stride。

## key、查询和任务生命周期

wire key 由原 group key、group ID、层名和包含状态 shape/dtype 的格式指纹生成，
使用 `UCM_ASU_COMPACT_V1` 域隔离。父类原有的 TP rank key 隔离保留。
同配置重启时格式稳定；旧统一布局的 key 不会被读取。

查询先检查 Attention 的连续前缀，再在候选 LCM 边界上展开全部 KDA 层 key，
只有每个状态组的每层条目都存在才接受该边界。缺层、读错误或 worker 失败应回退重算。
这仍依赖 ASU 对单条目写入完成和错误的契约；跨进程并发读写、崩溃中断写入后的
完整性需要真实 ASU 验证，不能仅凭 fake 的文件存在判断已证明。

IO 路由根据父类计划中的 group ID 显式绑定；不会从空地址或 hash 反推类型。
Python 路由器将父类任务拆到两个独立 Store，保留 `(Store, task)` 对；所有子任务
排空后才完成父类任务。提交部分失败和异步 check 错误同样等待已提交的 IO 排空。
副本加载可以把同一个 checkpoint 加载到多个物理状态 slot。

两个 Store 暂不复用 client 或内存注册资源。若设置 `asu_fake_backend_path`，
自动在其下使用 `hla-compact-v1/attention` 和 `hla-compact-v1/state` 子目录。

## 验证

CPU 单测：

```bash
python -m pytest --confcutdir=test/suites/Unit \
  test/suites/Unit/test_hla_asu_compact.py -q
```

设备上需使用相同请求串行执行冷请求、HBM 热请求、reset HBM 后的外部恢复请求，
并比较确定性输出。进一步删除一个 KDA 层条目，确认该 checkpoint 不再被接受；
注入保存/加载错误，确认所有已提交 IO 完成后才回收 buffer。
MTP 开启与关闭分别测试。CPU fake Store 测试不能代替真实 NPU/ASU 路径验证。
