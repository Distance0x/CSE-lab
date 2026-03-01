# Lab 1：基础文件系统

> 详细文档：[docs/lab1/lab1.md](./docs/lab1/lab1.md)

## 项目目标

本实验的核心目标是**从零实现一个可在 Linux 用户空间挂载、可被真实应用程序使用的本地文件系统**。通过自底向上逐层构建，深入理解文件系统的内部工作原理，包括块管理、inode 机制以及目录与文件操作的实现方式。

## 实现内容

| 层次 | 模块 | 主要完成工作 |
|------|------|------------|
| 块层 | 块管理器（Block Manager） | 实现块的读、写、部分写和清零操作，直接操作底层块设备 |
| 块层 | 块分配器（Block Allocator） | 基于位图实现块的动态分配与释放，位图持久化到块设备 |
| Inode 层 | Inode 管理器（Inode Manager） | 设计超级块布局（Inode Table + 双位图 + 数据块），实现 inode 的分配、释放及查找 |
| 文件系统层 | 数据操作（data_op.cc） | 实现文件 inode 的创建、多块读取和动态块分配/释放的写入 |
| 文件系统层 | 目录操作（directory_op.cc） | 实现目录条目的解析、追加、删除，以及 lookup / mkdir / unlink 等完整目录语义 |
| 适配层 | FUSE 集成 | 通过 libfuse 将以上接口桥接到内核，使 `ls`、`echo`、`cp` 等标准命令可直接操作该文件系统 |

## 实验简介

本实验要求实现一个**单机多线程 inode 文件系统**，分为三个层次：

```
用户应用 (ls, echo, ...)
     ↓ FUSE 适配层
文件系统层 (filesystem layer)
     ↓
Inode 层 (inode layer)
     ↓
块层 (block layer)
```

- **块层**：提供块设备的读/写/分配/释放接口
- **Inode 层**：以 inode 形式管理块，维护超级块（superblock）
- **文件系统层**：提供文件和目录的增删查改接口

---

## 环境配置

### 获取代码

```bash
git clone https://ipads.se.sjtu.edu.cn:1312/lab/cse-2025-fall.git chfs -b lab1
chmod -R o+w chfs
cd chfs && git submodule init && git submodule update
```

### Docker 容器

```bash
# 拉取镜像
docker pull registry.cn-shenzhen.aliyuncs.com/cse-lab/cse-lab:v1
docker tag registry.cn-shenzhen.aliyuncs.com/cse-lab/cse-lab:v1 chfs_image

# 创建容器（在 chfs 目录下执行）
docker create -t -i --privileged --name chfs -v $(pwd):/home/stu/chfs chfs_image bash

# 启动容器
docker start -a -i chfs
```

用户名 `stu`，密码 `000`。可在容器外编写代码，但**编译和测试必须在容器内执行**。

### 编译

```bash
mkdir build && cd build
cmake ..
make build-tests -j
make fs -j
```

---

## Part 1：块层（Block Layer）

块层实现一个块设备，提供块的读/写/分配/释放接口，是整个文件系统的底层存储支撑。

### Part 1A：块管理器（Block Manager）

**文件**：`src/block/manager.cc`

实现以下函数：

| 函数 | 说明 |
|------|------|
| `read_block` | 读取一个块的内容到缓冲区 |
| `write_block` | 将缓冲区内容写入指定块（无缓存，直接写入） |
| `write_partial_block` | 按偏移量和长度写入块的部分内容 |
| `zero_block` | 清空一个块的内容 |

通过以下单元测试：

- `BlockManagerTest.ReadWritePageTest`
- `BlockManagerTest.ZeroTest`
- `BlockManagerTest.InMemoryTest`

### Part 1B：块分配器（Block Allocator）

**文件**：`src/block/allocator.cc`

使用**位图（bitmap）**管理块的分配与释放，位图本身存储在块设备中。

实现以下函数：

| 函数 | 说明 |
|------|------|
| `allocate` | 分配一个块，返回其 block_id |
| `deallocate` | 释放指定块 |

通过以下单元测试：

- `BlockAllocatorTest.Allocation`

---

## Part 2：Inode 层

Inode 层以 inode 的形式管理块层提供的块，对上提供 inode 的分配/释放及数据读写接口。超级块（superblock）也位于本层，记录文件系统的关键元信息。

### Part 2A：Inode 管理器（Inode Manager）

**文件**：`src/metadata/manager.cc`

块设备的布局如下（与课堂所讲略有不同）：

```
| Super block | Inode Table | Inode 分配位图 | Block 分配位图 | 数据块 |
```

- **Inode Table**：存储 `inode_id → block_id` 的间接映射（不直接存储 inode 结构，而是存储所在块的 block_id）
- **Inode 分配位图**：标记各 inode 是否被占用
- **Block 分配位图**：标记各块是否被分配

> 注意：每个 inode 恰好占用一个完整的块，这与课堂上讲的布局有所不同。

实现以下函数：

| 函数 | 说明 |
|------|------|
| `allocate_inode` | 分配并初始化一个 inode（调用前块已预先分配） |
| `free_inode` | 释放一个 inode |
| `get` | 根据 inode_id 查找其所在块的 block_id |
| `set_table` | 在 Inode Table 中写入 inode_id 对应的 block_id |

通过以下单元测试：

- `InodeManagerTest.InitAndTable`
- `InodeManagerTest.Allocation`

---

## Part 3：文件系统层

文件系统层提供基础的文件和目录操作接口，是整个文件系统对外暴露的上层接口。

### Part 3A：创建文件（create）

**文件**：`src/filesystem/data_op.cc`

| 函数 | 说明 |
|------|------|
| `alloc_inode` | 为新文件/目录分配一个块，并初始化对应的 inode |

通过测试：`BasicFileSystemTest.Init`、`FileSystemTest.CreateAndGetAttr`

### Part 3B：读写文件（read / write）

**文件**：`src/filesystem/data_op.cc`

| 函数 | 说明 |
|------|------|
| `read_file` | 读取一个 inode 所有块的内容 |
| `write_file` | 向 inode 写入数据，动态分配或释放所需的块 |

通过测试：`FileSystemTest.WriteLargeFile`、`FileSystemTest.SetAttr`

### Part 3C：目录项操作

**文件**：`src/filesystem/directory_op.cc`

目录内容以文本格式存储在 inode 的数据块中，本节实现对目录条目的解析与操作。

| 函数 | 说明 |
|------|------|
| `parse_directory` | 将目录的原始内容解析为 `(filename, inode_id)` 条目列表 |
| `read_directory` | 根据 inode_id 读取目录并解析为条目列表 |
| `append_to_directory` | 向目录内容末尾追加新的 `filename → inode_id` 条目 |
| `rm_from_directory` | 从目录内容中删除指定文件名对应的条目 |

通过测试：`FileSystemBase.Utilities`、`FileSystemBase.UtilitiesRemove`、`FileSystemTest.DirectOperationAdd`

### Part 3D：目录与文件结合

**文件**：`src/filesystem/directory_op.cc`

将目录操作与文件的 inode 管理结合，实现完整的文件系统语义。

| 函数 | 说明 |
|------|------|
| `lookup` | 在父目录中根据文件名查找对应的 inode_id |
| `mk_helper` | 在父目录中创建文件或子目录的通用辅助函数 |
| `unlink` | 从父目录中移除文件/目录条目并释放其所占用的块 |

通过测试：`FileSystemTest.mkdir`

---

## 集成测试（FUSE 适配层）

前几部分实现了文件系统的主体逻辑，但要让标准用户程序（如 `ls`、`echo`）真正使用它，还需要一个**适配层**。

本实验通过 **libfuse**（用户态文件系统框架）实现适配层（见 `daemons/single_node_fs/main.cc`），将系统调用转发给你实现的文件系统接口。

```bash
# 在 build/ 目录下编译适配层
make fs -j

# 在 scripts/lab1/ 目录下运行全部集成测试
./integration_test.sh

# 运行单项集成测试（A/B/C/D/E 对应 5 个测试场景）
./integration_test.sh A
```

全部通过时输出：

```
Passed 5/5 tests
```

---

## 评分

| 类型 | 分值 |
|------|------|
| 单元测试 | 25 分 |
| 集成测试 | 5 分 |

> 通过所有单元测试不代表集成测试一定通过，建议仔细阅读文档和适配层代码以排查潜在问题。

---

## 提交

```bash
# 在 scripts/lab1/ 目录下执行
./handin.sh
```

将生成的 `handin.tgz` 重命名为 `lab1_[学号].tgz` 后上传至 Canvas。

> 注意：必须在容器内执行 handin 脚本，否则可能打包不完整。
