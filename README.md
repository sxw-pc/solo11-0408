# 并行卷分支证据合并与挂载世代台

这是一个离线的 Kubernetes 风格存储控制面实验仓库。它为同一基础卷的两条写时复制分支形成可挂载的新卷版本，并保存可以重算的来源、冲突、候选、发布证据。输入只来自本地 JSON；不会联系集群、CSI 驱动或外部服务。

## 运行

需要 Python 3.11+，无运行时第三方依赖。在仓库根目录执行：

```bash
python -m pip install -e .
python -m unittest discover -s tests -v
python -m cow_merge publish --db demo.sqlite --fixture fixtures/publish-normal.json
python -m cow_merge inspect --db demo.sqlite --fixture fixtures/inspect-v2.json
python -m cow_merge audit --db demo.sqlite --fixture fixtures/audit-publish.json
```

在另一个数据库上观察被不同写入阻断的路径：

```bash
python -m cow_merge conflict --db conflict.sqlite --fixture fixtures/conflict-failure.json
python -m cow_merge publish --db conflict.sqlite --fixture fixtures/publish-failure.json
```

每个子系统命令都可以在空数据库上运行其 fixture：`branch` 登记基础版本与写集；`conflict` 的 fixture 带两条分支的准备输入；`publish` 的 fixture 带分支及合同准备输入。命令输出单行稳定 JSON，含 `decision`、`reason`、对象身份和证据标识。所有持久状态存于指定 SQLite 文件。

## 业务模型

分支写集可独立运行：先用 branch-normal.json 登记，再用 branch-view.json 调用 branch-view 查看从基础版本和顺序事件物化的全部区段；不需要先建立合并合同。分支内部的序号、头摘要和基础版本会随输出一起给出。回滚后的发布版本不能再作为新分支基础。

### 分支写集

一个基础版本有离散的区段内容。每个分支以同一个基础版本为起点，按严格递增的 `seq` 登记写事件。事件 `event_id` 重试必须保持原内容；复用 ID 或序号、跳过序号、同名基础版本内容变化都会拒绝整批新增事件。区段可 `write`、`remove` 或 `inherit`；未出现的区段从基础版本继承。分支头摘要由基础版本和按序事件重算，避免把晚到写入混入旧合同。

### 冲突仲裁

两分支必须指向相同基础版本。分别重放写集后逐区段比较：仅一方变化时采用该方，两方变为相同内容时直接采用，两方变为不同内容时形成冲突记录。自动合同保持 `blocked`；人工合同必须对每个冲突区段提交 `choice` 和绑定基础值、两方值及区段号的 SHA-256 摘要。伪造或过期摘要不能替代裁定。已就绪合同绑定来源头摘要，后续分支写入使合同失效，无法继续发布。

### 合并发布

合同通过后可先保存 `prepared` 候选，模拟在发布前中断。恢复时从 SQLite 重新计算来源、区段结果及摘要。来源变化或候选校验变化使发布停止；成功时合并事务和可挂载版本同事务写入。重复发布不会产生第二个版本。回滚只使新版本不可挂载，旧基础版本保持可挂载；回滚后的候选不能重新发布。新发布版本也可以成为后续分支的基础版本。

`audit` 从来源写集和合同重算结果，并逐项比较事务、发布版本的保存摘要。它能区分 `verified` 与 `untrusted`，报告哪些持久证据不一致。

### 有限工作集合并

`cow_merge.bounded` 提供与逐事件实现语义完全相同的惰性求值入口：`branch_block_stream` 按区段号顺序惰性产生分支终值，`bounded_arbitrate`/`bounded_publish` 消费惰性读取器，不在调用前装出全量字典。方案为持久有序区段状态：每条分支头摘要固定一个 `segment_runs` 检查点，按 `seq` 顺序把事件流增量归约为每块最后事件（`inherit` 在读取时对齐基础值，临时物化值不会泄漏）；归约按批提交，中断后从已提交序号继续，来源前进则按新头摘要选择新运行，旧部分运行永不拼接。合并扫描在单个事务内把基础、左、右三条有序流并入 `merge_segments` 与 `conflict_cases`，未读完的尾部不会留下半截“已确认”输出。`merge_runs` 记录每次合并的来源覆盖证明（左右运行、扫描块数、冲突数、结果摘要），发布只接受当前来源摘要下状态完整的覆盖证明。工作集计数覆盖活跃解码块、操作上下文与暂存状态，租约式读取器在超预算或访问已释放租约时拒绝继续。

## 数据与失败边界

SQLite 迁移位于 `cow_merge/store.py`。分支有基础版本与写事件两类持久实体，冲突有合同与区段冲突记录，发布有候选事务与新卷版本。每次业务动作把原输入摘要、裁决、理由和细节写入 `evidence`；决定与其证据同事务提交。测试使用临时数据库，覆盖乱序写、重试、相同/不同重叠、稀疏继承、绑定人工裁定、中断恢复、来源晚变、发布、回滚、篡改校验以及发布卷再次分支。

JSON fixture 有 `branch-normal/failure`、`conflict-normal/failure`、`publish-normal/failure`。失败 fixture 返回业务拒绝或阻断并保留证据，不把业务阻断误报为进程故障。输入字段丢失等格式错误返回 `invalid_input` 和非零退出码。

## 尚未实现的边界

本版只处理两个分支、离散区段和单机 SQLite 事务。三路合并、文件系统级语义、在线写入同步、跨集群投票、冲突可视化、压缩区段去重、长期保留策略均未实现。合并求值的增量检查点与有限工作集读取见上一节。
