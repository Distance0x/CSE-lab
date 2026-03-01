# Lab 2：分布式文件系统

> 详细文档：[docs/lab2/lab2.md](./docs/lab2/lab2.md)

## 项目目标

本实验的核心目标是**在 Lab 1 单机文件系统的基础上，构建一个分布式文件系统**。系统拆分为独立的元数据服务器和数据服务器，组件间通过 RPC 通信，从而实现存储容量的横向扩展，并为后续引入容错奠定架构基础。此外，本实验还要求在多客户端并发场景下保证元数据操作的原子性。

## 实现内容

| 模块 | 主要完成工作 |
|------|------------|
| 数据服务器（Data Server） | 将 Lab 1 块操作封装为 RPC 接口，支持远程读写数据块及块的分配/释放 |
| 元数据服务器（Metadata Server） | 维护 inode 和目录结构，负责记录每个文件块到具体数据服务器的位置映射（machine_id + block_id） |
| 文件系统客户端（FS Client） | 通过 RPC 协调元数据服务器与数据服务器，实现创建、删除、查找、读写等完整文件系统语义 |
| 版本号机制（Version） | 为每个数据块维护版本号，在块被释放/重新分配时递增，客户端读写携带版本号以防止读到"幽灵数据" |
| 并发控制 | 在元数据服务器中引入锁，保证多客户端并发修改元数据时的 Before-or-After 原子性 |
| 崩溃恢复（可选） | 基于 Redo 日志实现元数据操作的全有全无原子性，并通过检查点机制控制日志大小 |

## 实验简介

本实验在 Lab 1 的基础上，实现一个**分布式文件系统**，系统由三个组件构成：

```
           FS Client（文件系统客户端）
               /          \
         RPC 调用         RPC 调用
             ↓                ↓
   Metadata Server      Data Server × N
（存储 inode / 元数据）  （存储文件数据块）
```

- **文件系统客户端（FS Client）**：接收用户的文件系统请求，通过 RPC 协调元数据服务器和数据服务器完成操作
- **元数据服务器（Metadata Server）**：维护 inode、目录等元数据，管理块到数据服务器的位置映射（本实验只有单个元数据服务器，不做副本）
- **数据服务器（Data Server）**：仅负责存储文件的数据块，可有多个实例，每个实例有唯一的 machine_id

组件间通过 **RPC（Remote Procedure Call）** 通信，RPC 库使用说明见 [docs/lab2/librpc.md](./docs/lab2/librpc.md)。

> 重要假设：本实验中 RPC 调用不会失败。

---

## 环境配置

```bash
# 在 lab1 基础上切换到 lab2 分支
cd chfs && git pull
git checkout -b lab2 origin/lab2
git merge lab1
git submodule update --init --recursive
```

Docker 容器和编译方式与 Lab 1 相同，参见 [docs/lab1/lab1.md](./docs/lab1/lab1.md)。

---

## Part 1：分布式文件系统实现

### Part 1A：数据服务器（Data Server）

**文件**：`src/distributed/dataserver.cc`

在 Lab 1 块层功能的基础上，将操作封装为可远程调用的 RPC 接口：

| 函数 | 说明 |
|------|------|
| `read_data` | 按偏移量和长度读取块中的数据 |
| `write_data` | 按偏移量和长度写入块中的数据 |
| `alloc_block` | 分配一个空块，返回 block_id |
| `free_block` | 释放（清空）一个块 |

通过以下单元测试：

- `DataServerTest.AllocateAndDelete`
- `DataServerTest.ReadAndWrite`

### Part 1B：元数据服务器（Metadata Server）

**文件**：`src/distributed/metadata_server.cc`

元数据服务器的块布局与 Lab 1 类似：目录 inode 存储直接/间接块 id，文件 inode 存储每个块的位置映射（machine_id + block_id）。

实现以下函数：

| 函数 | 说明 |
|------|------|
| `mknode` | 创建指定类型的 inode（文件或目录） |
| `unlink` | 从父目录中删除文件并释放相关资源 |
| `lookup` | 在父目录中按文件名查找 inode_id |
| `allocate_block` | 为文件在某数据服务器上分配一个数据块 |
| `free_block` | 释放文件的某个数据块并删除其在元数据中的记录 |
| `readdir` | 读取目录内容，返回条目列表 |
| `get_block_map` | 返回文件各块的位置映射（block_id + machine_id + 版本号） |
| `get_type_attr` | 获取 inode 的类型和属性（文件大小可由块数量估算） |

通过以下单元测试：

- `MetadataServerTest.CreateDirThenLookup`
- `MetadataServerTest.WriteAnEmptyFile`
- `MetadataServerTest.CheckPersist`
- `MetadataServerTest.CheckReadDir`
- `MetadataServerTest.CheckUnlink`

### Part 1C：文件系统客户端（FS Client）

**文件**：`src/distributed/client.cc`

客户端通过 RPC 协调元数据服务器与数据服务器完成文件操作。读写流程类似 GFS：

1. 向元数据服务器获取块映射（block map）
2. 直接向对应数据服务器发送读写请求

实现以下函数：

| 函数 | 说明 |
|------|------|
| `mknode` / `unlink` / `lookup` | 创建、删除、查找文件/目录 |
| `readdir` / `get_type_attr` | 读目录内容、获取 inode 属性 |
| `read_file` / `write_file` | 读写文件数据 |
| `free_file_block` | 释放文件的数据块并删除元数据记录 |

#### 版本号机制（Version）

由于读写分离设计，存在以下竞态场景：客户端 A 获取文件块映射后，客户端 B 删除该文件，再由客户端 C 重建文件复用了旧块，此时客户端 A 可能读到错误数据。

解决方案：每个块在数据服务器上维护一个**版本号**，块被释放时版本号自增，客户端读写需携带版本号，数据服务器拒绝版本不匹配的请求。

需要改动的函数：

| 函数 | 改动内容 |
|------|----------|
| `DataServer::alloc_block` | 分配块时更新版本号 |
| `DataServer::free_block` | 释放块时递增版本号 |
| `DataServer::read_data` | 请求时校验版本号 |
| `MetadataServer::get_block_map` | 返回每个块的版本号 |
| `MetadataServer::allocate_block` | 记录块的版本号 |

通过以下单元测试：

- `DistributedClientTest.WriteAndThenRead`
- `MetadataServerTest.ReadWhenBlockIsInvalid`

---

## Part 2：并发控制

多个客户端并发请求时，需对**元数据操作**保证 Before-or-After 原子性（同一时刻只有一个元数据操作生效）。

**任务**：在元数据服务器中添加锁，锁策略自行选择（全局锁、细粒度锁、2PL 等均可），推荐使用 `std::mutex`。

通过以下测试：

- `DistributedClientTest.CreateConcurrent`
- `DistributedClientTest.ReCreateWhenDelete`
- `MetadataServerTest.CheckInvariant1`
- `MetadataServerTest.CheckInvariant2`
- `MetadataServerTest.CheckInvariant3`
- `MetadataServerTest.CheckInvariant4`
- 压力测试：`make run_concurrent_stress_test`

---

## Part 3（可选）：崩溃恢复

> 本部分**不计入成绩**，仅供有兴趣的同学挑战。

使用 **Redo 日志**保证元数据操作的全有全无（all-or-nothing）原子性，以支持崩溃后的正确恢复。

### Part 3A：日志管理器（Log Manager）

**文件**：`src/distributed/commit_log.cc`

在块设备中预留 1024 个块存储日志，实现以下函数：

| 函数 | 说明 |
|------|------|
| `append_log` | 将块值变更记录写入磁盘以持久化 |
| `recover` | 从磁盘读取日志并重放（redo），保证全有全无原子性 |

同时修改 `MetadataServer::mknode` 和 `MetadataServer::rmnode` 以使用日志。

通过以下测试：

- `CommitLogTest.CheckConcurrent`
- `CommitLogTest.CheckConcurrentUnlink`
- `CommitLogTest.CheckRecoverFromFailure`

### Part 3B：检查点（Checkpoint）

为防止日志无限增长，通过检查点将已完成事务的修改落盘并丢弃日志：

| 函数 | 说明 |
|------|------|
| `commit_log` | 标记一个事务完成 |
| `checkpoint` | 将所有已完成事务的修改写入磁盘，丢弃对应日志 |
| `get_log_entry_num` | 返回当前磁盘中的日志条目数 |

通过测试：`CommitLogTest.CheckCheckpointFunctional`

---

## 集成测试

Lab 2 使用 **docker compose** 启动多容器环境（一个元数据服务器 + 一个数据服务器 + 一个客户端容器）。

```bash
# 在 scripts/lab2/ 目录下拉取并准备镜像
docker pull registry.cn-shenzhen.aliyuncs.com/cse-lab/cse-lab2-base
docker tag registry.cn-shenzhen.aliyuncs.com/cse-lab/cse-lab2-base cse-lab2-base
docker compose up
```

另开一个终端进入客户端容器（挂载点为 `/tmp/mnt`）：

```bash
docker exec -it lab2-fs_client-1 bash

# 在容器内 scripts/lab2/ 目录下运行集成测试
./integration_test.sh
```

测试完毕后清理所有容器：

```bash
docker rm -f lab2-fs_client-1 lab2-data-1 lab2-meta-1
```

> **Windows 宿主机注意**：运行集成测试前，需先在 `scripts/` 目录执行 `./crlf2lf.sh` 转换行尾符。

> **每次测试前**须重新执行 `docker compose up`，确保文件系统以空白状态启动。

---

## 评分

| 类型 | 命令 |
|------|------|
| 单元测试 | `make test -j`（在 `build/` 目录下） |
| 压力测试 | `make run_concurrent_stress_test`（在 `build/` 目录下） |
| 集成测试 | docker compose 环境下运行 `integration_test.sh` |

---

## 提交

```bash
# 在 scripts/lab2/ 目录下执行
./handin.sh
```

将生成的 `handin.tgz` 重命名为 `lab2_[学号].tgz` 后上传至 Canvas。
