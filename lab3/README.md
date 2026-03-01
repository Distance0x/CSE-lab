# Lab 3：Raft 共识算法

> 详细文档：[docs/lab3/raft.md](./docs/lab3/raft.md)

## 项目目标

本实验的核心目标是**实现 Raft 共识算法，为分布式系统提供容错能力**。Raft 通过强领导者模型将共识问题分解为领导者选举、日志复制、持久化和日志压缩四个相对独立的子问题，保证集群中多数节点存活时系统仍能正常对外提供服务，且所有节点始终以相同顺序执行相同的命令，维持一致的状态机。

## 实现内容

| 模块 | 主要完成工作 |
|------|------------|
| 领导者选举（Part 1） | 实现随机化选举超时、`RequestVote` RPC 及其处理逻辑，在网络分区或节点宕机后能重新选出唯一 Leader；实现心跳机制（空 AppendEntries）抑制其他节点发起选举 |
| 日志复制（Part 2） | 实现 `new_command` 将客户端命令追加到 Leader 日志；完善 `AppendEntries` RPC 携带日志条目并向 Follower 同步；实现后台线程将已达成多数共识（commitIndex）的日志应用到状态机 |
| 日志持久化（Part 3） | 实现 `RaftLog` 类，使用 `BlockManager` 将 `currentTerm`、`votedFor`、`log[]` 写入块设备；节点重启后从持久化存储恢复状态，支持任意时刻崩溃恢复 |
| 快照（Part 4） | 实现 `InstallSnapshot` RPC，Leader 主动将状态机快照推送给落后节点；实现 `save_snapshot` 截断已压缩的日志条目，并正确区分物理索引与逻辑索引 |

## 实验简介

本实验要求实现 **Raft 共识算法**，用于构建容错的分布式系统。Raft 将共识问题分解为相对独立的子问题，使其更易于理解和实现：

1. **领导者选举**：集群从多个节点中选出唯一的 Leader
2. **日志复制**：Leader 将客户端请求追加到日志，并同步给所有 Follower
3. **日志持久化**：将日志和关键状态持久化到磁盘，支持崩溃后恢复
4. **快照（Snapshot）**：压缩日志，防止日志无限增长占用磁盘空间

Raft 保证所有节点以**相同顺序**执行**相同的日志命令**，从而使各节点保持一致状态。只要集群中多数节点存活并保持连接，系统即可正常工作。

**必读材料**：实现前请阅读 [Raft 论文扩展版](https://raft.github.io/raft.pdf)，重点关注**第 5、7 节**以及 **Figure 2** 和 **Figure 13**，它们几乎覆盖了本实验的所有设计要点。

---

## 准备工作

### 获取代码

```bash
cd chfs && git pull
git checkout -b lab3 origin/lab3
git merge lab2
git submodule update --init --recursive
```

编译方式与 Lab 1 相同，参见 [docs/lab1/lab1.md](./docs/lab1/lab1.md)。

---

## 代码结构

主要修改以下文件：

| 文件 | 说明 |
|------|------|
| `src/include/rsm/raft/node.h` | Raft 节点核心逻辑 |
| `src/include/rsm/raft/log.h` | 日志持久化实现 |
| `src/include/rsm/raft/protocol.h` | RPC 消息结构定义 |

### 核心类说明

#### `ChfsCommand`（`src/include/rsm/state_machine.h`）

状态机命令的抽象基类，需实现序列化接口：

```cpp
class ChfsCommand {
    virtual size_t size() const = 0;
    virtual std::vector<u8> serialize(int size) const = 0;
    virtual void deserialize(std::vector<u8> data, int size) = 0;
};
```

#### `ChfsStateMachine`（`src/include/rsm/state_machine.h`）

复制状态机的抽象基类，提供以下接口供 Raft 节点调用：

```cpp
class ChfsStateMachine {
    virtual void apply_log(ChfsCommand &) = 0;       // 将已提交日志应用到状态机
    virtual std::vector<u8> snapshot() = 0;          // 生成当前状态的快照
    virtual void apply_snapshot(const std::vector<u8> &) = 0; // 从快照恢复状态
};
```

#### `RaftNode`（`src/include/rsm/raft/node.h`）

Raft 节点主体，启动后创建 4 个后台线程异步执行各项工作：

| 后台线程 | 职责 |
|---------|------|
| `background_election` | 选举超时后发起新一轮选举 |
| `background_ping` | Leader 周期性向 Follower 发送心跳 |
| `background_commit` | 将新日志条目异步发送给 Follower |
| `background_apply` | 将已达成多数共识的日志应用到状态机 |

#### `RaftLog`（`src/include/rsm/raft/log.h`）

基于 `BlockManager` 的日志持久化类，用于将 Raft 状态和日志写入磁盘。

> 注意：这些类的构造函数定义不能修改。

---

## Part 1：领导者选举

**实现步骤**：

1. 在 `protocol.h` 中完成 `RequestVoteArgs` / `RequestVoteReply` 结构体，用 `MSGPACK_DEFINE` 支持 RPC 自动序列化
2. 在 `node.h` 中实现 `RaftNode::request_vote`，按 Figure 2 处理投票请求
3. 实现 `RaftNode::handle_request_vote_reply`，处理投票回复，判断是否赢得多数票
4. 实现 `RaftNode::run_background_election`，选举超时后通过线程池异步发起选举
5. 实现心跳机制：完成 `AppendEntriesArgs` / `AppendEntriesReply`，以及 `append_entries`、`handle_append_entries_reply`、`run_background_ping`（此阶段 AppendEntries 只需发送空日志作为心跳）
6. 实现 `RaftNode::start` / `is_leader` / `stop`

**通过测试**：

- `RaftTestPart1.LeaderElection`（5 分）
- `RaftTestPart1.ReElection`（10 分）

**关键提示**：

- 各节点的选举超时需**随机化**，避免所有节点同时触发选举导致选票永久分裂
- 在所有事件处理函数开头加大锁（`std::unique_lock<std::mutex> lock(mtx)`）避免并发 bug
- 后台线程每轮循环结束后必须 sleep 一段时间，禁止忙等
- 访问 RPC 客户端指针前需加锁并检查是否为空（测试会故意将其置为空）

---

## Part 2：日志复制

**实现步骤**：

1. 实现 `RaftNode::new_command`，将新命令追加到 Leader 的日志
2. 完善 AppendEntries RPC，使其能携带日志条目（不仅仅是空心跳）
3. 实现 `RaftNode::run_background_commit`，通过线程池异步向 Follower 发送日志
4. 实现 `RaftNode::run_background_apply`，将 commitIndex 之前已提交的日志应用到状态机

**通过测试**（共 40 分）：

- `RaftTestPart2.BasicAgree`（10 分）
- `RaftTestPart2.FailAgreement`（5 分）
- `RaftTestPart2.FailNoAgreement`（5 分）
- `RaftTestPart2.ConcurrentStarts`（5 分）
- `RaftTestPart2.Rejoin`（5 分）
- `RaftTestPart2.Backup`（5 分）
- `RaftTestPart2.RpcCount`（5 分）

**关键提示**：

- 日志索引从 **1** 开始（非 0），建议初始化时插入一条空日志条目（index = 0），以简化边界处理
- 自定义结构体通过 RPC 传输时需用 `MSGPACK_DEFINE` 进行序列化/反序列化
- 严格按照 Raft 论文 Figure 2 实现，不要自行简化规则

---

## Part 3：日志持久化

按 Figure 2，以下状态必须持久化：`currentTerm`、`votedFor`、`log[]`。

**实现步骤**：

1. 在 `log.h` 中实现 `RaftLog` 类，使用 `BlockManager` 将日志和元数据写入块设备
2. 在 `RaftNode` 构造函数中，从持久化存储中恢复上述状态
3. 每次上述状态发生变化时，立即写入持久化存储

**约束条件**：

- 所有日志总大小 < 64K；单条日志条目大小 < 4K
- **禁止使用** C/C++ 文件操作（`fopen`、`fwrite` 等），只能通过 `BlockManager` 操作磁盘
- 日志文件可存储于 `/tmp/raft_log`

**通过测试**（共 30 分）：

- `RaftTestPart3.BasicPersist`（5 分）
- `RaftTestPart3.MorePersistence`（10 分）
- `RaftTestPart3.Persist3`（5 分）
- `RaftTestPart3.UnreliableAgree`（5 分）
- `RaftTestPart3.Figure8`（3 分）
- `RaftTestPart3.UnreliableFigure8`（2 分）

> 注意：`Figure8` 等测试可能需要运行 5~10 分钟，耐心等待。

---

## Part 4：快照（Snapshot）

参考 Raft 论文 **Figure 13** 实现快照机制，本实验允许单次 RPC 传输完整快照。

**实现步骤**：

1. 完成 `InstallSnapshot` RPC 相关的结构体和处理函数
2. 实现 `RaftNode::save_snapshot`，保存当前状态机快照并截断日志
3. 修改所有日志索引相关代码，区分**物理索引**（vector 下标）和**逻辑索引**（物理索引 + snapshot_index）
4. 在 Raft 节点构造函数中恢复快照

**通过测试**（共 15 分）：

- `RaftTestPart4.BasicSnapshot`（5 分）
- `RaftTestPart4.RestoreSnapshot`（5 分）
- `RaftTestPart4.OverrideSnapshot`（5 分）

**提示**：Part 4 会对现有代码产生大量改动，建议在开始前先提交当前代码。

---

## 测试运行

```bash
# 在 build/ 目录下编译并运行所有测试
cmake ..
make build-tests -j
make test -j

# 只运行特定测试（编辑 test/CMakeLists.txt 中的 TEST_FILTER）
# 例如只跑 Part 1 全部用例：TEST_FILTER = RaftTestPart1*
# 只跑某一个用例：TEST_FILTER = RaftTestPart1.LeaderElection
```

日志调试可使用 `node.h` 中提供的 `RAFT_LOG` 宏，用法同 `printf`，会额外输出节点 ID 和当前任期信息。

---

## 评分汇总

| Part | 内容 | 分值 |
|------|------|------|
| Part 1 | 领导者选举 | 15 分 |
| Part 2 | 日志复制 | 40 分 |
| Part 3 | 日志持久化 | 30 分 |
| Part 4 | 快照 | 15 分 |

---

## 提交

```bash
# 在 scripts/lab3/ 目录下执行
./handin.sh
```

将生成的 `handin.tgz` 重命名为 `lab3_[学号].tgz` 后上传至 Canvas。
