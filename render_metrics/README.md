# 渲染服务跨换代（online rollover）指标采集

基于 `prometheus_client` 的 multiprocess 模式，支持渲染容器**在线换代**期间
Counter / Histogram 累计值**不清零、不倒退、不重复计算**，并让已退出实例的
活跃槽位在下一次成功抓取时立即消失。

## 要解决的问题

原生 `MultiProcessCollector` 只 glob **一个**目录里的 `*.db`，且两次抓取之间
不保留任何状态，因此：

- 新旧两批容器各用一个计量目录时，把监控切到新目录，旧批次的累计值立刻丢失；
- 把所有文件放进同一目录也无法用 PID 区分容器——不同批次的容器可能复用同一
  个本地 PID，文件名 `counter_<pid>.db` 会互相覆盖。

## 设计

### 1. 每个容器一个独立计量目录，PID 只需在容器内唯一

```
<metrics-root>/
  gen-a/<instance-uuid>/        # 旧批次某容器
    counter_<pid>.db
    histogram_<pid>.db
    gauge_livesum_<pid>.db
    heartbeat                   # 存活心跳（mtime 刷新）
    sealed                      # 优雅停机标记
  gen-b/<instance-uuid>/        # 新批次容器，允许相同本地 PID
  _aggregator_state/instances/  # 采集端持久化的每实例累计状态（JSON）
```

同一容器的多个 worker 仍走标准 multiprocess 模式，按本地 PID 分文件；不同容器
位于不同目录，所以即使两个容器的 worker 都是 PID 4242，也分别写到
`gen-a/.../counter_4242.db` 与 `gen-b/.../counter_4242.db`，互不影响。

### 2. 采集端自定义 collector（`render/aggregator.py`）

- 扫描所有 `gen-*/instance/` 目录，对每个目录调用**原生、经过充分测试的**
  `MultiProcessCollector.merge()` 得到该容器的合并值；
- 每个实例维护一份持久化累计状态，按标签序列对 Counter、Histogram 的桶/
  count/sum 取**运行期最大值（monotonic max）**，因此单次抓取只会持平或增长，
  永远不会倒退；
- 暴露值 = 所有实例（含已删除目录的实例）状态之和，每个成功渲染只属于一个
  实例目录，因而全局**恰好计数一次**；
- 活跃槽位 Gauge（`livesum`）**只汇总当前存活实例**：存活判定为“无 `sealed`
  标记且心跳未过期”。实例确认退出（写入 `sealed`）后，下一次抓取即剔除其槽位；
  崩溃场景则由心跳过期兜底，效果相同。

### 3. 优雅停机与目录回收

1. 容器收到 SIGTERM，停止领取新作业；
2. worker 完成在途渲染，槽位归零；
3. 若某条在途渲染在完成前被停机打断，它**不计入** Counter/Histogram，并通过
   原子改名把认领权退回队列；设置 `RENDER_TAKEOVER_GENERATION` 后会直接重定向给
   接管的新一代，由其完成并**恰好计一次**；
4. 写入 `sealed` 标记后退出；
5. 运维（或换代脚本）随后删除该实例目录——采集端早已把最终累计贡献封冻进
   `_aggregator_state/`，删除目录不影响后续抓取的累计值。

采集端自身重启时从 `_aggregator_state/` 重新载入，累计值无缝延续。

## 固定的指标契约

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `render_jobs_total` | Counter | `status` | 每班处理张数（成功/失败） |
| `render_duration_seconds` | Histogram | `status` | 渲染用时，桶边界两批完全相同：`(0.1, 0.3, 0.6, 1.2, 2.5, 5.0)` |
| `render_slot_active` | Gauge(`livesum`) | `slot` | 槽位工作中为 1、空闲为 0 |

定义集中在 `render/metrics_def.py`，两批容器与采集端共用，标签和桶边界不会漂移。

## 目录结构

```
render_metrics/
  bootstrap.py                 # python -I 下的路径引导（execv 为真实 __main__）
  render/
    metrics_def.py             # 固定指标定义
    common.py                  # 目录/心跳/seal/状态文件约定
    queue.py                   # 共享卷上的崩溃安全作业队列
    service.py                 # 渲染服务容器（多 worker + 心跳 + 优雅停机）
    aggregator.py              # 跨换代采集端（/metrics）
  clients/
    load_client.py             # 渲染请求客户端（独立容器）
    scrape_client.py           # 抓取客户端（独立容器，输出 JSONL 轨迹）
  acceptance/
    test_aggregator.py         # 采集器不变量单元测试（含相同 PID 跨容器）
    local_acceptance.py        # 完整换代端到端（子进程模拟容器边界）
    integrated_driver.py       # 四种角色各自独立进程的集成验收
    _mmap_writer.py            # 测试用 mmap 写入子进程
  deploy/
    Dockerfile
    docker-compose.yml         # 四类角色各自独立容器的编排
    docker_acceptance.sh       # 容器化完整验收脚本
```

## 运行验收

### 无容器运行时（本仓库当前环境）

```bash
# 1) 采集器不变量（累计、封冻、同 PID、重启恢复、桶边界）
python3 -I acceptance/test_aggregator.py

# 2) 中断记账：在途渲染被停机不计入、重投新一代后恰好计一次
python3 -I acceptance/test_interrupt_accounting.py

# 3) 完整换代端到端：A 批 -> B 批重叠 -> 陆续退 A -> 删目录 -> 再来一代 C
python3 -I acceptance/local_acceptance.py

# 4) 服务实例/采集端/抓取客户端/请求客户端四类角色独立进程
python3 -I acceptance/integrated_driver.py
```

### 有 Docker 的环境（严格满足独立容器验收拓扑）

```bash
./deploy/docker_acceptance.sh
# 或分步：
docker compose -f deploy/docker-compose.yml build
docker compose -f deploy/docker-compose.yml up -d aggregator gen-a-1 gen-a-2
docker compose -f deploy/docker-compose.yml --profile scraper up -d scraper
```

## 关键不变量（测试逐条覆盖）

- 跨换代每个成功渲染对 Counter 与 Histogram **只增加一次**；
- 切换被监控目录、删除旧计量目录都不会清零/倒退/重复计算；
- 每次抓取中的 Histogram 各桶、`_count`、`_sum` 对应同一批已完成渲染，且
  `_count == le="+Inf"` 桶、桶值随 `le` 单调不减；
- 已确认退出实例的活跃槽位在下一次成功抓取消失，新批同 PID 实例不受影响；
- 可在不停掉当前批次的情况下再次换代（A→B→C）；
- 渲染请求与抓取全程无意外失败，累计曲线在抓取轨迹中非递减。

## 实现备注

- 所有进程以 `python3 -I` 运行，避免隐式 cwd/`sys.path` 注入；`bootstrap.py`
  通过 `RENDER_PYTHONPATH` 环境变量传递绝对依赖路径（能跨越 `os.execv` 与
  multiprocessing 的 `spawn`）。
- 本环境的 Linux/glibc 组合下，SIGTERM 打断 `Event.wait()` 后，处理函数中的
  `set()` 不会可靠地对 spawn 子进程可见；服务统一采用短间隔轮询
  `is_set()` + `time.sleep`，保证优雅停机可靠。
