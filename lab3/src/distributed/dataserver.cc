#include "distributed/dataserver.h"
#include "common/util.h"
#include <unordered_map>

namespace chfs {

// 初始为0；alloc成功后+1；free成功后+1。（已弃用）
// static std::unordered_map<block_id_t, version_t> g_block_versions;

auto DataServer::initialize(std::string const &data_path) {
  /**
   * At first check whether the file exists or not.
   * If so, which means the distributed chfs has
   * already been initialized and can be rebuilt from
   * existing data.
   */
  bool is_initialized = is_file_exist(data_path);

  auto bm = std::shared_ptr<BlockManager>(
      new BlockManager(data_path, KDefaultBlockCnt));
  if (is_initialized) {
    block_allocator_ =
        std::make_shared<BlockAllocator>(bm, 0, false);
  } else {
    // We need to reserve some blocks for storing the version of each block
    block_allocator_ = std::shared_ptr<BlockAllocator>(
        new BlockAllocator(bm, 0, true));
    // 分配 block[1] 作为 Version Block
    auto res = block_allocator_->allocate();
    if (res.is_err()) {
        throw std::runtime_error("Failed to allocate the version block");
    }
  }

  // Initialize the RPC server and bind all handlers
  server_->bind("read_data", [this](block_id_t block_id, usize offset,
                                    usize len, version_t version) {
    return this->read_data(block_id, offset, len, version);
  });
  server_->bind("write_data", [this](block_id_t block_id, usize offset,
                                     std::vector<u8> &buffer) {
    return this->write_data(block_id, offset, buffer);
  });
  server_->bind("alloc_block", [this]() { return this->alloc_block(); });
  server_->bind("free_block", [this](block_id_t block_id) {
    return this->free_block(block_id);
  });

  // Launch the rpc server to listen for requests
  server_->run(true, num_worker_threads);
}

DataServer::DataServer(u16 port, const std::string &data_path)
    : server_(std::make_unique<RpcServer>(port)) {
  initialize(data_path);
}

DataServer::DataServer(std::string const &address, u16 port,
                       const std::string &data_path)
    : server_(std::make_unique<RpcServer>(address, port)) {
  initialize(data_path);
}

DataServer::~DataServer() { server_.reset(); }

// {Your code here}
// 添加版本，如果版本不匹配返回{}
auto DataServer::read_data(block_id_t block_id, usize offset, usize len,
                           version_t version) -> std::vector<u8> {
  // TODO: Implement this function.
  auto total_block = block_allocator_->bm->total_blocks();
  if (len == 0 || block_id >= total_block || offset + len > DiskBlockSize) {
    return {};
  }

  // 1. 读取 block[1] 检查版本
  auto buf_version = new u8[block_allocator_->bm->block_size()];
  auto res_version = block_allocator_->bm->read_block(1, buf_version);
  if (res_version.is_err()) {
    delete[] buf_version;
    return {};
  }
  
  version_t *version_ptr = reinterpret_cast<version_t *>(
      buf_version + block_id * sizeof(version_t));
  version_t block_version = *version_ptr;
  delete[] buf_version;

  // 2. 版本不匹配，返回空（说明块已被删除并重新分配）
  if (block_version != version) {
    return {};
  }

  // 3. 如果版本匹配

  std::vector<u8> buffer(DiskBlockSize);
  auto read_res = block_allocator_->bm->read_block(block_id, buffer.data());
  if (!read_res.is_ok()) {
    return {};
  }
  // 取出对应需要的部分返回
  std::vector<u8> result_buffer(buffer.begin() + offset,
                                        buffer.begin() + offset + len);
  return result_buffer;
}

// {Your code here}
// 写的时候不需要版本检查，本身就是更新数据
// 只需要知道是不是被删除即可 不考虑写的并发
auto DataServer::write_data(block_id_t block_id, usize offset,
                            std::vector<u8> &buffer) -> bool {
  // TODO: Implement this function.
  auto total_block = block_allocator_->bm->total_blocks();
  auto len = buffer.size();
  if (len == 0 || block_id >= total_block || offset + len > DiskBlockSize) return false;

  // 直接写入对应的部分
  auto write_res = block_allocator_->bm->write_partial_block(block_id, buffer.data(), offset, len);
  return write_res.is_ok();
}

// {Your code here}
auto DataServer::alloc_block() -> std::pair<block_id_t, version_t> {
  // TODO: Implement this function.
  // 1A：维护一个内存版本号，使第一次分配返回1，释放后再次分配返回3。
  auto alloc_res = block_allocator_->allocate();
  if (alloc_res.is_ok()) {
    // 1. 从Version Block读取对应块的版本号并+1 
    block_id_t block_id = alloc_res.unwrap();
    auto buf_version = new u8[block_allocator_->bm->block_size()];
    auto res_version = block_allocator_->bm->read_block(1, buf_version);
    if (res_version.is_err()) {
      delete[] buf_version;
      return {static_cast<block_id_t>(-1), 0};
    }

    // 2. 获取该块的当前版本号（offset = block_id * sizeof(version_t)）
    version_t *version_ptr = reinterpret_cast<version_t *>(
        buf_version + block_id * sizeof(version_t));
    version_t block_version = *version_ptr;
    delete[] buf_version;

    // 3. 将该块的版本号+1后写回Version Block
    block_version += 1;
    auto res_write = block_allocator_->bm->write_partial_block(
        1, reinterpret_cast<u8 *>(&block_version),
        block_id * sizeof(version_t), sizeof(version_t));
    if (res_write.is_err()) {
      return {static_cast<block_id_t>(-1), 0};
    }
    
    return {block_id, block_version};
    // 分配成功：该块版本+1（初始0 -> 1）
    // auto &ver = g_block_versions[block_id];
    // ver += 1;
    // return {block_id, ver};
  }
  else return {static_cast<block_id_t>(-1), 0};

}

// {Your code here}
auto DataServer::free_block(block_id_t block_id) -> bool {
  // TODO: Implement this function.

  auto buf_version = new u8[block_allocator_->bm->block_size()];
  auto res_version = block_allocator_->bm->read_block(1, buf_version);
  if (res_version.is_err()) {
    delete[] buf_version;
    return false;
  }
  
  version_t *version_ptr = reinterpret_cast<version_t *>(
      buf_version + block_id * sizeof(version_t));
  version_t block_version = *version_ptr;
  delete[] buf_version;
  
  // 2. 版本号 +1
  block_version++;

  // 3. 释放块并写回
  auto dealloc_res = block_allocator_->deallocate(block_id);
  if (dealloc_res.is_err()) {
    return false;
  }
  auto res_write = block_allocator_->bm->write_partial_block(
      1, reinterpret_cast<u8 *>(&block_version),
      block_id * sizeof(version_t), sizeof(version_t));
  if (res_write.is_err()) {
    return false;
  }
  // 释放成功：该块版本+1（例如：1 -> 2）
  // auto &ver = g_block_versions[block_id];
  // ver += 1;
  return true;
}
} // namespace chfs