# kubernetes-controller-leader-election-validator

验证控制器基于 Lease 的 leader 选举，重点复现“旧 leader 在租约过期后恢复、
仍执行 reconcile 并写回状态，与新 leader 互相覆盖”的问题。

## 不连接集群

本工具是一个**纯 Python 离线状态机**，只依赖标准库：

- 不发起任何网络请求，不读取 kubeconfig，不调用 Kubernetes API。
- 不使用真实墙钟；所有时间都是整数“逻辑时钟 tick”，由输入事件显式给出。
- 实例之间的时钟差异通过 `SetClockSkew` 事件显式建模，watcher/缓存延迟
  通过 `WatcherEvent` 的投递顺序和 `resourceVersion` 建模。

因此可以在没有集群、没有网络的环境中用 `python -m unittest` 重复验证。
代码语法兼容 **Python 3.8.2**（仅使用 `dataclasses` 与 `typing`）。

## 输入

初始 `Lease`（`holder_identity`、`renew_time`、`lease_duration`、
`resource_version`）以及一组按 `tick` 排序的逻辑事件：

- `WatcherEvent(tick, instance, resource_version, holder, renew_time)`：
  投递到某实例本地缓存的 lease 事件；旧 RV 会被忽略，模拟缓存延迟。
- `Reconcile(tick, instance, resource, resource_version)`：一次 reconcile 及其
  状态写回（别名 `StatusWrite`），携带实例看到的资源 RV。
- `RenewAttempt(tick, instance)`：持有者续租，使用乐观并发（RV）判定成败。
- `AcquireAttempt(tick, instance)`：在租约为空或已过期时尝试获取。
- `RestartInstance(tick, instance)`：旧 leader 重启，清空内存缓存。
- `SetClockSkew(tick, instance, offset)`：设置实例相对逻辑时钟的偏移。

## 每次 reconcile 的所有权判定

对每个 `Reconcile` 同时计算两套结论：

- `owns_truth`：基于权威 lease 真值，该 tick 上实例是否真的是持有者。
- `believes_owner`：基于实例本地缓存和它自己（可能有偏差）的时钟，实例
  是否“自以为”仍是持有者。

写回结果 `reason` 取值：

- `ok`：权威持有者且租约新鲜，写入被接受，资源 RV 递增。
- `lease_expired`：本地视图或权威租约已过期。
- `wrong_holder`：权威持有者是别人（常见于 watcher 滞后 / 时钟偏差）。
- `no_holder`：重启或未 relist，本地缓存没有可用 lease。
- `stale_resource_version`：仍是 leader，但写回使用的资源 RV 已过期。

## 输出

`Report` 提供三类结果，并可用 `to_dict()` 导出 JSON：

- **越权写入 `unauthorized_writes`**：所有未被接受的写回，含原因与细节；
  当不同实例连续写同一资源时标记 `overwrite` 及被覆盖者。
- **leader 区间 `leader_intervals`**：每个持有者的连续区间，含起止 tick、
  RV 以及结束方式（`expire` / `takeover` / `preempted`）。
- **恢复动作 `recovery_actions`**：如 `step-down-and-relist`、
  `stop-write-and-reacquire`、`retry-election`、`rebuild-lease-cache`。

## 运行

```bash
python -m unittest            # 运行全部测试
python demo.py                # 打印双 leader / 旧实例晚写的完整示例
```

## 覆盖的场景

- 双 leader 互相覆盖（时钟偏差 + watcher 滞后导致旧实例晚写）。
- 租约过期后写回被阻止，重新获取后才允许写入。
- 续租竞争：过期后续租被拒、被抢占后续租失败。
- 旧 leader 重启清空缓存、relist 前后的行为差异。
- 客户端缓存延迟：旧 watcher 事件不回滚缓存、过期资源 RV 冲突。
