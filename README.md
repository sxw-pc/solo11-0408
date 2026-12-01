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

三副本发布使用同一 `--db` 作为种子，另建 `*-replicas/r*.sqlite` 与 `*-coordinator.sqlite`：

```bash
python -m cow_merge publish-replicated --db demo.sqlite --fixture fixtures/publish-replicated.json
python -m cow_merge mount-replicated --db demo.sqlite --fixture fixtures/mount-replicated.json
python -m cow_merge inspect-replicated --db demo.sqlite --fixture fixtures/inspect-replicated.json
python -m cow_merge audit-replicated --db demo.sqlite --fixture fixtures/audit-replicated.json
python -m cow_merge rollback-replicated --db demo.sqlite --fixture fixtures/rollback-replicated.json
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

### 副本提交与可挂载资格

单库发布之外，`publish-replicated` 把同一业务决定落到三个彼此独立的 SQLite 副本库，另有一个持久决定库。消息经一条可单步投递的通道发送，支持重复、乱序、隔离和恢复后补投。实际执行的是协调提交：

- 每个逻辑发布身份 `(volume, version)` 只允许一个决定；决定记录包含完整真实块和绑定摘要，写决定先于任何 prepare 离开协调者。
- 复制到多数副本确认后协调者才投递 `commit`；协调者在只通知部分副本后退出时，新协调者从持久决定重试，绝不能为同一身份准备另一份内容。
- 副本只有在持有与提交证据一致的完整块并以自身数据库重算出摘要后才可挂载；只有 prepare 的副本报告 `pending_commit`，不对外声称可用。落后副本通过重投已提交决定做读修复。
- 回滚是更高世代的决定：旧 prepare 的补投不能把副本降回更早状态，回滚也不触碰后来发布的另一个版本。

`audit-replicated` 重开三份副本库，比较各自的决定、真实块与挂载状态；任何与提交证据不一致的挂载声明都判为 `untrusted`。

`audit` 从来源写集和合同重算结果，并逐项比较事务、发布版本的保存摘要。它能区分 `verified` 与 `untrusted`，报告哪些持久证据不一致。

## 数据与失败边界

SQLite 迁移位于 `cow_merge/store.py`。分支有基础版本与写事件两类持久实体，冲突有合同与区段冲突记录，发布有候选事务与新卷版本。每次业务动作把原输入摘要、裁决、理由和细节写入 `evidence`；决定与其证据同事务提交。测试使用临时数据库，覆盖乱序写、重试、相同/不同重叠、稀疏继承、绑定人工裁定、中断恢复、来源晚变、发布、回滚、篡改校验以及发布卷再次分支。

JSON fixture 有 `branch-normal/failure`、`conflict-normal/failure`、`publish-normal/failure` 以及 `*-replicated` 单步命令。失败 fixture 返回业务拒绝或阻断并保留证据，不把业务阻断误报为进程故障。输入字段丢失等格式错误返回 `invalid_input` 和非零退出码。`tests/test_replica_publication.py` 直接驱动投递通道：重复与乱序投递、准备半途退出、提交回执丢失、协调者换代与旧消息补投，并在关闭重开后逐份比较三库的决定、真实块和挂载状态。

## 尚未实现的边界

本版只处理两个分支、离散区段和单机 SQLite 事务。三路合并、文件系统级语义、在线写入同步、跨集群投票、冲突可视化、压缩区段去重、增量检查点、长期保留策略均未实现。
