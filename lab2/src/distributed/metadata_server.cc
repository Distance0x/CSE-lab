#include "distributed/metadata_server.h"
#include "common/util.h"
#include "filesystem/directory_op.h"
#include <fstream>

namespace chfs {

inline auto MetadataServer::bind_handlers() {
  server_->bind("mknode",
                [this](u8 type, inode_id_t parent, std::string const &name) {
                  return this->mknode(type, parent, name);
                });
  server_->bind("unlink", [this](inode_id_t parent, std::string const &name) {
    return this->unlink(parent, name);
  });
  server_->bind("lookup", [this](inode_id_t parent, std::string const &name) {
    return this->lookup(parent, name);
  });
  server_->bind("get_block_map",
                [this](inode_id_t id) { return this->get_block_map(id); });
  server_->bind("alloc_block",
                [this](inode_id_t id) { return this->allocate_block(id); });
  server_->bind("free_block",
                [this](inode_id_t id, block_id_t block, mac_id_t machine_id) {
                  return this->free_block(id, block, machine_id);
                });
  server_->bind("readdir", [this](inode_id_t id) { return this->readdir(id); });
  server_->bind("get_type_attr",
                [this](inode_id_t id) { return this->get_type_attr(id); });
}

inline auto MetadataServer::init_fs(const std::string &data_path) {
  /**
   * Check whether the metadata exists or not.
   * If exists, we wouldn't create one from scratch.
   */
  bool is_initialed = is_file_exist(data_path);

  auto block_manager = std::shared_ptr<BlockManager>(nullptr);
  if (is_log_enabled_) {
    block_manager =
        std::make_shared<BlockManager>(data_path, KDefaultBlockCnt, true);
  } else {
    block_manager = std::make_shared<BlockManager>(data_path, KDefaultBlockCnt);
  }

  CHFS_ASSERT(block_manager != nullptr, "Cannot create block manager.");

  if (is_initialed) {
    auto origin_res = FileOperation::create_from_raw(block_manager);
    std::cout << "Restarting..." << std::endl;
    if (origin_res.is_err()) {
      std::cerr << "Original FS is bad, please remove files manually."
                << std::endl;
      exit(1);
    }

    operation_ = origin_res.unwrap();
  } else {
    operation_ = std::make_shared<FileOperation>(block_manager,
                                                 DistributedMaxInodeSupported);
    std::cout << "We should init one new FS..." << std::endl;
    /**
     * If the filesystem on metadata server is not initialized, create
     * a root directory.
     */
    auto init_res = operation_->alloc_inode(InodeType::Directory);
    if (init_res.is_err()) {
      std::cerr << "Cannot allocate inode for root directory." << std::endl;
      exit(1);
    }

    CHFS_ASSERT(init_res.unwrap() == 1, "Bad initialization on root dir.");
  }

  running = false;
  num_data_servers =
      0; // Default no data server. Need to call `reg_server` to add.

  if (is_log_enabled_) {
    if (may_failed_)
      operation_->block_manager_->set_may_fail(true);
    commit_log = std::make_shared<CommitLog>(operation_->block_manager_,
                                             is_checkpoint_enabled_);
  }

  bind_handlers();

  /**
   * The metadata server wouldn't start immediately after construction.
   * It should be launched after all the data servers are registered.
   */
}

MetadataServer::MetadataServer(u16 port, const std::string &data_path,
                               bool is_log_enabled, bool is_checkpoint_enabled,
                               bool may_failed)
    : is_log_enabled_(is_log_enabled), may_failed_(may_failed),
      is_checkpoint_enabled_(is_checkpoint_enabled) {
  server_ = std::make_unique<RpcServer>(port);
  init_fs(data_path);
  if (is_log_enabled_) {
    commit_log = std::make_shared<CommitLog>(operation_->block_manager_,
                                             is_checkpoint_enabled);
  }
}

MetadataServer::MetadataServer(std::string const &address, u16 port,
                               const std::string &data_path,
                               bool is_log_enabled, bool is_checkpoint_enabled,
                               bool may_failed)
    : is_log_enabled_(is_log_enabled), may_failed_(may_failed),
      is_checkpoint_enabled_(is_checkpoint_enabled) {
  server_ = std::make_unique<RpcServer>(address, port);
  init_fs(data_path);
  if (is_log_enabled_) {
    commit_log = std::make_shared<CommitLog>(operation_->block_manager_,
                                             is_checkpoint_enabled);
  }
}

// {Your code here}
// 创建：目录或文件 依据type而定
auto MetadataServer::mknode(u8 type, inode_id_t parent, const std::string &name)
    -> inode_id_t {
  // 加锁保护    
  std::lock_guard<std::mutex> lock(mtx_);
  // TODO: Implement this function.
  if (type != DirectoryType &&
      type != RegularFileType) {
    return KInvalidInodeID;
  }
  if (type == DirectoryType){
    auto mkdir_res = operation_->mkdir(parent, name.data());
    if (mkdir_res.is_err()) {
      return KInvalidInodeID;
    }
    return mkdir_res.unwrap();
  }
  else if (type == RegularFileType){
    auto mkfile_res = operation_->mkfile(parent, name.data());
    if (mkfile_res.is_err()) {
      return KInvalidInodeID;
    }
    return mkfile_res.unwrap();
  }

  return KInvalidInodeID;
}

// {Your code here}
auto MetadataServer::unlink(inode_id_t parent, const std::string &name)
    -> bool {
  // TODO: Implement this function.
  // 1. Call data server to free the block
  // 2. Call unlink to remove the inode from the metadata server

  // 加锁保护    
  std::lock_guard<std::mutex> lock(mtx_);
  auto block_id = lookup(parent, name);
  if (block_id == KInvalidInodeID) {
    return false;
  }
  auto type_res = get_type_attr(block_id);
  if (std::get<4>(type_res) == RegularFileType){
    auto block_map = get_block_map(block_id);
    if (block_map.empty()) {
      // 修改，空文件也要释放空间块
      for (const auto &[bid, mac, ver] : block_map){
        auto it = clients_.find(mac);
        if (it == clients_.end()) return false;
        auto rpc = it->second->call("free_block", bid);
        if (rpc.is_err() || !rpc.unwrap()->as<bool>()) return false;
      }
    }
    for (const auto &[bid, mac, ver] : block_map) {
      auto it = clients_.find(mac);
      if (it == clients_.end()) return false;
      auto rpc = it->second->call("free_block", bid);
      if (rpc.is_err() || !rpc.unwrap()->as<bool>()) return false;
    }

  }

  auto unlink_res = operation_->unlink(parent, name.data());
  if (unlink_res.is_ok()) {
    return true;
  }
  else return false;
}

// {Your code here}
// 调用之前封装好的函数 获得inode id
auto MetadataServer::lookup(inode_id_t parent, const std::string &name)
    -> inode_id_t {
  // TODO: Implement this function.
  // 加锁保护    
  // std::lock_guard<std::mutex> lock(mtx_);
  auto lookup_res = operation_->lookup(parent, name.data());
  if (lookup_res.is_err()) {
    return KInvalidInodeID;
  }
  return lookup_res.unwrap();
}

// {Your code here}
// 获取文件的块映射信息
// 信息类似如下：
// [(block_id_1, machine_id_1, version_1), (block_id_2, machine_id_2, version_2), ...]

// part1c 补全版本，不直接返回1
auto MetadataServer::get_block_map(inode_id_t id) -> std::vector<BlockInfo> {
  // TODO: Implement this function.
  // 加锁保护    
  // std::lock_guard<std::mutex> lock(mtx_);
  auto block_map_res = operation_->read_file(id);
  if (block_map_res.is_err() || block_map_res.unwrap().empty()) {
    return {};
  }

  auto pairs = deserialize_object<std::vector<std::pair<block_id_t, mac_id_t>>>(
      block_map_res.unwrap());
  std::vector<BlockInfo> res;
  for (const auto& [block_id, machine_id] : pairs) {

    version_t version = 0;
    
    // 通过 RPC 从 DataServer 读取 block[1] 的对应位置获取版本
    auto it = clients_.find(machine_id);
    if (it != clients_.end()) {
      auto rpc = it->second->call("read_data", static_cast<block_id_t>(1), block_id * sizeof(version_t), 
                                   sizeof(version_t), static_cast<version_t>(0));
      if (rpc.is_err()) {
        continue; // 读取失败，跳过
      }
      auto data = rpc.unwrap()->as<std::vector<u8>>();
      if (data.size() != sizeof(version_t)) {
        continue; // 数据大小不匹配，跳过
      }
      version = *reinterpret_cast<version_t *>(data.data());
    }
    res.emplace_back(std::make_tuple(block_id, machine_id, version));
  }
  return res;
}

// {Your code here}
auto MetadataServer::allocate_block(inode_id_t id) -> BlockInfo {
  // TODO: Implement this function.
  // 加锁保护    
  std::lock_guard<std::mutex> lock(mtx_);
  // 1. Select a data server in round-robin manner
  if (num_data_servers == 0) {
    return BlockInfo{0, 0, 0};
  }
  mac_id_t machine_id = generator.rand(1, num_data_servers);

  auto it = clients_.find(machine_id);
  if (it == clients_.end()) {
    return BlockInfo{0, 0, 0};
  }

  // 2. Call data server to allocate a new block
  auto rpc = it->second->call("alloc_block");
  if (rpc.is_err()) {
    return BlockInfo{0, 0, 0};
  }
  auto [block_id, version] = rpc.unwrap()->as<std::pair<block_id_t, version_t>>();

  // 3. Update the file's block map on metadata server
  std::vector<std::pair<block_id_t, mac_id_t>> pairs;
  {
    // 对于 Regular 文件，其"内容"就是序列化的映射表
    auto old = operation_->read_file(id);
    if (old.is_ok() && !old.unwrap().empty()) {
      // 反序列化：字节流 → vector<pair<block_id, mac_id>>
      pairs = deserialize_object<std::vector<std::pair<block_id_t, mac_id_t>>>(
          old.unwrap());
    }
    // 如果是空文件，pairs 就是空 vector
  }
  pairs.emplace_back(block_id, machine_id);

  // 4. Serialize and write back
  auto data = serialize_object(pairs);
  if (operation_->write_file(id, data).is_err()) {
    return BlockInfo{0, 0, 0};
  }

  return BlockInfo{block_id, machine_id, version};
}

// {Your code here}
auto MetadataServer::free_block(inode_id_t id, block_id_t block_id,
                                mac_id_t machine_id) -> bool {
  // TODO: Implement this function.
  // 加锁保护    
  std::lock_guard<std::mutex> lock(mtx_);
  // 1. Find the data server client
  auto it = clients_.find(machine_id);
  if (it == clients_.end()) {
    return false;
  }

  // 2. Call data server to free the block
  auto rpc = it->second->call("free_block", block_id);
  if (rpc.is_err() || !rpc.unwrap()->as<bool>()) {
    return false;
  }
  // 3. Update the file's block map on metadata server
  auto old = operation_->read_file(id);
  if (old.is_err()) {
    return false;
  }
  
  std::vector<std::pair<block_id_t, mac_id_t>> pairs;
  if (!old.unwrap().empty()) {
    // 反序列化映射表
    pairs = deserialize_object<std::vector<std::pair<block_id_t, mac_id_t>>>(
        old.unwrap());
  }

  // 3.2 在映射表中查找并删除对应的块
  bool removed = false;
  for (auto iter = pairs.begin(); iter != pairs.end(); ++iter) {
    if (iter->first == block_id && iter->second == machine_id) {
      pairs.erase(iter);
      removed = true;
      break;  // 找到就退出，一个块只会有一条记录
    }
  }
  
  // 如果映射表中根本没有这个块，返回失败
  if (!removed) {
    return false;
  }

  // 3.3 序列化更新后的映射表并写回（持久化）
  auto bytes = serialize_object(pairs);
  auto write_res = operation_->write_file(id, bytes);
  if (write_res.is_err()) {
    return false;
  }
  else {
    return true;
  }

}

// {Your code here}
// 读取目录内容并返回列表
auto MetadataServer::readdir(inode_id_t node)
    -> std::vector<std::pair<std::string, inode_id_t>> {
  // TODO: Implement this function.
  // 加锁保护    
  std::lock_guard<std::mutex> lock(mtx_);
  std::vector<std::pair<std::string, inode_id_t>> res;
  std::list<DirectoryEntry> list;
  if (read_directory(operation_.get(), node, list).is_err()) {
    return {};  // 读取失败，返回空列表
  }
  res.reserve(list.size());
  for (const auto &entry : list) {
    res.emplace_back(entry.name, entry.id);
  }

  return res;
}

// {Your code here}
auto MetadataServer::get_type_attr(inode_id_t id)
    -> std::tuple<u64, u64, u64, u64, u8> {
  // TODO: Implement this function.
  // 加锁保护    
  // std::lock_guard<std::mutex> lock(mtx_);
  auto type_attr_res = operation_->get_type_attr(id);
  if (type_attr_res.is_err()){
    return {};
  }
  auto [type, attr] = type_attr_res.unwrap();

  u64 size = attr.size;
  u8 type_u8 = (type == InodeType::Directory) ? DirectoryType : RegularFileType;

  // 如果是文件，计算文件的数据块的大小
  if (type == InodeType::FILE) {
    auto bytes = operation_->read_file(id);
    if (bytes.is_ok() && !bytes.unwrap().empty()) {
      auto pairs = deserialize_object<std::vector<std::pair<block_id_t, mac_id_t>>>(
          bytes.unwrap());
      size = static_cast<u64>(pairs.size()) * DiskBlockSize;
    } else {
      size = 0;
    }
  }

  return {size, attr.atime, attr.mtime, attr.ctime, type_u8};
}

auto MetadataServer::reg_server(const std::string &address, u16 port,
                                bool reliable) -> bool {
  num_data_servers += 1;
  auto cli = std::make_shared<RpcClient>(address, port, reliable);
  clients_.insert(std::make_pair(num_data_servers, cli));

  return true;
}

auto MetadataServer::run() -> bool {
  if (running)
    return false;

  // Currently we only support async start
  server_->run(true, num_worker_threads);
  running = true;
  return true;
}

} // namespace chfs