<!-- Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved. -->

# GLM HLA 的 ASU 双 namespace 个人补丁

这是个人分支上的显式启用功能。默认 HLA 和 StoreV1 接口保持不变。
实现位于 `ucm/integration/vllm/hla_asu_connector.py` 和
`ucm/integration/vllm/hla_asu_layout.py`；逐层扩展位于
`ucm/integration/vllm/hla_asu_layerwise_connector.py`。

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

Scheduler 等待 worker 握手后再创建 Store，持久化格式和 valuesize 以 worker 报告为准。
Ascend 的 scheduler cache spec 与 worker 实际 Attention spec 可能不同，不能分别生成
wire 格式。即使 PP=1 也进行握手；各 worker 必须报告一致的格式。启动日志应先出现
`handshake.wait`，随后是 scheduler 的 `layout.ready`、双 Store 创建和 `handshake.done`。
这时 scheduler 与 worker 的 `format`、valuesize 必须一致。

支持 GLM-5.3-Flash、一个 Attention 缓存组、align 模式的同构 KDA 层、
direct 或 Ascend layerwise、PCP=DCP=1、直接 ASU pipeline。独立 draft cache group、
lite/monitor 模式、不同 KDA 状态维度或 dtype、非 512 字节对齐的传输段会报错。
嵌入式 MTP 仅在其缓存仍满足上述结构时可用，需单独做设备验证。

## 固定条目格式

Direct 模式下，Attention Store 每个 key 保存一个 Attention group 的页面，包含 MLA 和 indexer。
只包含该组的实际页面，不包含 KDA 列；Attention 页内的 padding 和 scale 格式保留。
valuesize 是该组所有层 `page_size_bytes` 的总和。

KDA Store 每个 key 保存一层在指定边界的状态。按 spec 的 `shapes/dtypes`
依次序列化卷积和递归状态（以及 spec 明确声明的其他状态分量），去掉物理页面尾部
padding；所有 KDA 层必须具有相同的状态格式。valuesize 是一层所有状态分量的字节数之和。
12 层组和 11 层组分别展开成 12、11 个等长条目。

启动时 `[HLA_ASU] store.create.begin` 日志打印两个 nsid、valuesize 和传输段长度。
真实 ASU 必须提前以对应 valuesize 创建 namespace。不要沿用旧统一布局的 namespace。
TP、MTP、dtype 或恢复状态配置改变时重新核对 valuesize。

### Layerwise 模式

```yaml
hla_asu_compact: true
use_layerwise: true
hybrid_linear_attention_layerwise: true
```

每个 worker 最多创建 Attention/KDA 两个 Store，每个 Store 一个 nsid；PCP/DCP 仍不支持。
MLA 与同一模型层的 indexer 组合成一个条目，KDA 一层一个条目。
模型层编号取自 worker 实际的 `layer_name_to_id`，不按统一页面 slot 猜测。
各 Attention 条目的分段格式必须相同；异构条目需要额外 namespace，本版会明确报错。
Attention valuesize 改为一层 MLA 页与 indexer 页之和；KDA valuesize 不变。
按先前 TP8 日志的 12 对 MLA/indexer，预计 Attention 从 8,183,808 改为 681,984 字节，
KDA 仍为 573,440 字节；以本次启动 `store.create.begin` 打印为准。
Attention namespace 必须匹配新的 valuesize，不能继续使用 direct 的大条目 namespace。

Layerwise 使用独立的 `UCM_ASU_LAYERWISE_V1` key 域和握手格式；不读取 direct 模式的旧条目。
Fake 文件在 `asu_fake_backend_path/layerwise-v1/attention` 和 `state` 下，与 direct 分开。
物理寻址仍来自原生布局的真实 anchors/stride，不发送补齐空列或 Posix shard commit。

加载复用原生 HLA 的深度 2 逐层预取与 wait hook，MLA/indexer 共用一项任务；
同一条目只提交和等待一次。保存由 MLA 完成后的 checkpoint hook 下发其窗口的
KDA 与 Attention 条目，indexer 的提前 hook 不提交该组合条目。
`wait_for_save` 补齐未触发 hook 的尾部并等待全部保存任务，再报告保存结果、释放事件。
缺少任一 Attention 层条目，该 block 不构成连续前缀；缺少任一 KDA 层条目，
对应状态 checkpoint 不可恢复。

日志在原有 `[HLA_ASU]` 基础上增加 `layer.units`、`layer.load`、`layer.wait.begin/done`、
`layer.checkpoint` 和 `layer.dump`。
启动应能看到每组的全部 unit 映射、逐层 valuesize、checkpoint windows，以及两端一致的
`layout.ready`/`handshake.done`；请求中应能关联 unit 提交与对应的 `io.complete`。
验证仍使用固定采样参数依次运行冷请求、HBM 热请求、reset HBM 后外部恢复，比较输出。
Layerwise 的 checkpoint 保存时机与 direct 不同，不要求命中 block 数一定相同。

### PP 模式（br_HlaPP）

通过 vLLM 的 `--pipeline-parallel-size` 开启，例如 8 卡配置 TP4、PP2：

```bash
--tensor-parallel-size 4 --pipeline-parallel-size 2
```

Worker 只注册并保存本 stage 的层；scheduler 接收每个 stage 的实际 wire 格式，
每个 stage 创建独立查询 Store。TP 内必须格式一致，stage 之间可以具有不同的层数、
不同组组成，以及仅包含 Attention 或仅包含 KDA 的 stage。
默认各 stage 复用 `kv_ns_ids` 中两个 namespace，握手会检查所有写入同一个 nsid 的
条目具有相同 valuesize；layerwise 通常满足这个条件。Direct 模式不均匀分层可能
导致 Attention valuesize 不同，此时在 `ucm_connector_config` 内设置：

```yaml
kv_ns_ids: [101, 102]
asu_pp_ns_ids:
  - [101, 102]  # PP0 的 Attention/KDA
  - [201, 202]  # PP1 的 Attention/KDA
```

每对按 Attention、KDA 排列；允许重复使用 valuesize 相同的 nsid。真实 ASU 必须按
各 stage 的实际值预建 namespace。PP 为 Store/client ID 增加 stage 后缀；fake 文件
路径增加 `pp0`、`pp1` 等目录，scheduler 与对应 worker 使用相同路径。
继承原 HLA 的 PP 分区 key 和 TP 私有状态 key 隔离，不通过解析 hash 反推 stage。

Scheduler 取所有 Attention 所有者的连续前缀交集，再从右向左寻找所有 state 所有者
共同完整的 LCM 边界。某个 stage 缺失 Attention 或 KDA 条目均不能单独接受该边界。
`handshake.stage` 打印各 stage 的格式、组和 valuesize；`lookup.pp.stage` 打印
每个 stage 查询统计，最后 `lookup.done` 是整个 PP pipeline 的可恢复 token 数。
PP 下不要求所有 stage 的 format 相同，只要求 scheduler 与对应 stage worker 一致。

CPU 测试验证了 stage 交集、共同状态边界、缺失条目回退、单类 stage、固定 namespace
valuesize、重复握手及 PP/TP key 路由。真实 PP NPU 推理与外部恢复尚未验证。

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
  test/suites/Unit/test_hla_asu_compact.py \
  test/suites/Unit/test_hla_asu_layerwise.py -q
```

设备上需使用相同请求串行执行冷请求、HBM 热请求、reset HBM 后的外部恢复请求，
并比较确定性输出。进一步删除一个 KDA 层条目，确认该 checkpoint 不再被接受；
注入保存/加载错误，确认所有已提交 IO 完成后才回收 buffer。
MTP 开启与关闭分别测试。CPU fake Store 测试不能代替真实 NPU/ASU 路径验证。

## 测试环境日志验收

设置 `UCM_LOG_LEVEL=info`，从各进程日志中搜索 `[HLA_ASU]`。所有标记默认 INFO，
失败标记为 ERROR 并附带异常堆栈。日志不打印 prompt 或完整 key 列表。

| 操作/位置 | 应看到的标记 | 核对内容 |
| --- | --- | --- |
| scheduler/worker 初始化 | `layout.ready` | 相同配置的格式指纹、两个 valuesize 一致；groups 列出类型与层数 |
| 每个角色的双 Store 创建 | `store.create.begin` → `store.create.done`，attention/state 各一对 | 每个 Store 仅一个 nsid；worker regions 和 registered_bytes 非零，scheduler 为零 |
| worker 注册缓存 | `memory.bind.begin` → 各个 `memory.bind.group` → `memory.bind.done` | 每个 cacheable group 都出现，全部层完成地址绑定；segments 显示首层基址和实际 block stride |
| 外部查询 | `lookup.begin` → `lookup.done` | request、已有 token、外部命中 token/LCM block；两个 Store 的查询次数、条目数和命中数 |
| 冷请求持久化 | `dump.plan` → 各 Store 的 `io.submit.begin/done` → `io.child.complete` → `io.complete status=ok` | 对应 rank 的组路由、物理 block、展开后条目数、传输字节数、事件句柄 |
| 清理 HBM 后外部恢复 | `load.plan` → `op=load_data` 的上述 IO 标记 | Attention 和 KDA 实际恢复完成；KDA distributed=false；无需以反复 check 日志判断进度 |

`io.submit.done` 只表示下发成功，不能代替 `io.child.complete` 和聚合的
`io.complete status=ok`。`task` 编号在每个 worker/Router 内递增，用 pid、tp_rank
和 task 组合关联；`load.plan`/`dump.plan` 提供 request 与该批 IO 的对应关系。
`io.submit.begin` 包含首条目的 wire key 与地址行，可与 ASU 层日志交叉核对。
`store.create.done` 表示底层构造正常返回，真实 ASU 内存注册仍可结合底层日志核对。

`lookup.done` 的 attention/state 统计是本次查询的累计值；state 可能尝试多个候选边界。
`last_missing` 最多显示四个 `(gid, layer, wire_key)`，来自两个 Store 各自最后一次查询，
用于解释未命中。冷缓存的 miss 正常；有 HBM 命中时可能完全没有外部 load。
只有清理 HBM 后确实命中外部存储，才能覆盖恢复代码。短请求、未满足持久化阈值或
未形成可保存边界时，不一定会产生 dump。MLA dump 在 TP 间分摊，不要求各 rank 条目数相同。

故障时先找 `.failed`，定位 role/rank、task、op 和 kind，再检查该任务是否排空并输出
`io.complete status=error`。地址绑定失败可能停在 `memory.bind.begin` 后，由启动异常
堆栈报告具体层。所有日志路径通过只证明代码执行及 IO 返回成功；还需比较外部恢复前后
的确定性推理输出，确认内容正确。
