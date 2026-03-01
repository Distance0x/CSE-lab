#include "distributed/client.h"
#include "common/macros.h"
#include "common/util.h"
#include "distributed/metadata_server.h"

namespace chfs {

ChfsClient::ChfsClient() : num_data_servers(0) {}

auto ChfsClient::reg_server(ServerType type, const std::string &address,
                            u16 port, bool reliable) -> ChfsNullResult {
  switch (type) {
  case ServerType::DATA_SERVER:
    num_data_servers += 1;
    data_servers_.insert({num_data_servers, std::make_shared<RpcClient>(
                                                address, port, reliable)});
    break;
  case ServerType::METADATA_SERVER:
    metadata_server_ = std::make_shared<RpcClient>(address, port, reliable);
    break;
  default:
    std::cerr << "Unknown Type" << std::endl;
    exit(1);
  }

  return KNullOk;
}

// {Your code here}
auto ChfsClient::mknode(FileType type, inode_id_t parent,
                        const std::string &name) -> ChfsResult<inode_id_t> {
  // TODO: Implement this function.
  auto rpc = metadata_server_->call("mknode", static_cast<u8>(type), parent, name);
  if (rpc.is_err()){
    return ChfsResult<inode_id_t>(rpc.unwrap_error());
  }
  auto inode_id = rpc.unwrap()->as<inode_id_t>();
  if (inode_id == 0) {  // 失败
    return ChfsResult<inode_id_t>(ErrorType::INVALID);
  }
  
  return ChfsResult<inode_id_t>(inode_id);
}

// {Your code here}
auto ChfsClient::unlink(inode_id_t parent, std::string const &name)
    -> ChfsNullResult {
  // TODO: Implement this function.
  // 直接调用metadata server的unlink RPC
  auto rpc = metadata_server_->call("unlink", parent, name);
  if (rpc.is_err()){
    return ChfsNullResult(ErrorType::INVALID_ARG);
  }
  bool success = rpc.unwrap()->as<bool>();
  if (!success) {
    return ChfsNullResult(ErrorType::INVALID);
  }
  
  return KNullOk;
}

// {Your code here}
auto ChfsClient::lookup(inode_id_t parent, const std::string &name)
    -> ChfsResult<inode_id_t> {
  // TODO: Implement this function.
  // RPC 调用 metadata_server 的 lookup
  auto rpc = metadata_server_->call("lookup", parent, name);
  if (rpc.is_err()) {
    return ChfsResult<inode_id_t>(ErrorType::INVALID);
  }
  
  auto inode_id = rpc.unwrap()->as<inode_id_t>();
  if (inode_id == 0) {  // 找不到
    return ChfsResult<inode_id_t>(ErrorType::NotExist);
  }
  
  return ChfsResult<inode_id_t>(inode_id);
}

// {Your code here}
auto ChfsClient::readdir(inode_id_t id)
    -> ChfsResult<std::vector<std::pair<std::string, inode_id_t>>> {
  // TODO: Implement this function.
  // RPC 调用 metadata_server 的 readdir
  auto rpc = metadata_server_->call("readdir", id);
  if (rpc.is_err()) {
    return ChfsResult<std::vector<std::pair<std::string, inode_id_t>>>(ErrorType::INVALID);
  }
  
  auto list = rpc.unwrap()->as<std::vector<std::pair<std::string, inode_id_t>>>();
  return ChfsResult<std::vector<std::pair<std::string, inode_id_t>>>(list);
}

// {Your code here}
auto ChfsClient::get_type_attr(inode_id_t id)
    -> ChfsResult<std::pair<InodeType, FileAttr>> {
  // TODO: Implement this function.
  // RPC 调用 metadata_server 的 get_type_attr
  // 返回: (size, atime, mtime, ctime, type_u8)
  auto rpc = metadata_server_->call("get_type_attr", id);
  if (rpc.is_err()) {
    return ChfsResult<std::pair<InodeType, FileAttr>>(ErrorType::INVALID);
  }
  
  auto [size, atime, mtime, ctime, type_u8] = 
      rpc.unwrap()->as<std::tuple<u64, u64, u64, u64, u8>>();
  
  InodeType type = (type_u8 == DirectoryType) ? InodeType::Directory : InodeType::FILE;
  FileAttr attr{atime, mtime, ctime, size};
  
  return ChfsResult<std::pair<InodeType, FileAttr>>({type, attr});
}

/**
 * Read and Write operations are more complicated.
 */
// {Your code here}

// 主要问题是需要读取/写入多个数据块 因为这个由client来决定读取哪些部分
auto ChfsClient::read_file(inode_id_t id, usize offset, usize size)
    -> ChfsResult<std::vector<u8>> {
  // TODO: Implement this function.
  // 1. 调用 metadata_server 的 get_block_map 获取文件块映射
  auto map_rpc = metadata_server_->call("get_block_map", id);
  if (map_rpc.is_err()) {
    return ChfsResult<std::vector<u8>>(ErrorType::INVALID);
  }

  auto block_map = map_rpc.unwrap()->as<std::vector<BlockInfo>>();
  // 2. 根据 offset 和 size 计算需要读取哪些块
  usize start_block = offset / DiskBlockSize;
  usize end_block = (offset + size - 1) / DiskBlockSize;

  std::vector<u8> result;
  result.reserve(size);

  // 3. 逐块读取数据
  usize remaining = size;
  for (usize block_idx = start_block; block_idx <= end_block && block_idx < block_map.size(); ++block_idx){
    auto [block_id, mac_id, version] = block_map[block_idx];

    usize block_offset = (block_idx == start_block) ? (offset % DiskBlockSize) : 0;
    usize read_len = std::min(remaining, DiskBlockSize - block_offset);

    auto read_rpc = data_servers_[mac_id]->call("read_data", block_id, block_offset, read_len, version);
    if (read_rpc.is_err()) return ChfsResult<std::vector<u8>>(ErrorType::INVALID);
    
    auto data = read_rpc.unwrap()->as<std::vector<u8>>();
    if (data.empty()) {
      return ChfsResult<std::vector<u8>>(ErrorType::INVALID);
    }
    
    result.insert(result.end(), data.begin(), data.end());
    remaining -= read_len;
  }
  
  return ChfsResult<std::vector<u8>>(result);
}

// {Your code here}
auto ChfsClient::write_file(inode_id_t id, usize offset, std::vector<u8> data)
    -> ChfsNullResult {
  // TODO: Implement this function.
  // 1. 调用 metadata_server 的 get_block_map 获取文件块映射
  auto map_rpc = metadata_server_->call("get_block_map", id);
  if (map_rpc.is_err()) {
    return ChfsNullResult(ErrorType::INVALID);
  }

  auto block_map = map_rpc.unwrap()->as<std::vector<BlockInfo>>();

   // 2. 计算写入范围
  usize start_block = offset / DiskBlockSize;
  usize end_block = (offset + data.size() - 1) / DiskBlockSize;
  
  // 3. 确保有足够的块
  while (block_map.size() <= end_block) {
    // 分配新块
    auto alloc_rpc = metadata_server_->call("alloc_block", id);
    if (alloc_rpc.is_err()) return ChfsNullResult(ErrorType::INVALID);
    
    auto new_block = alloc_rpc.unwrap()->as<BlockInfo>();
    block_map.push_back(new_block);
  }
  
  // 4. 逐块写入
  usize data_offset = 0;
  for (usize block_idx = start_block; block_idx <= end_block; ++block_idx) {
    auto [bid, mac, ver] = block_map[block_idx];
    
    usize block_offset = (block_idx == start_block) ? (offset % DiskBlockSize) : 0;
    usize write_len = std::min(static_cast<usize>(data.size()) - data_offset, 
                            static_cast<usize>(DiskBlockSize) - block_offset);

    std::vector<u8> block_data(data.begin() + data_offset, 
                               data.begin() + data_offset + write_len);
    // 测试数据：offset=4095, data={'H','e','l','l','o'} (5字节)

    // Block 0: [... ... ... H]  <- 从4095写1字节
    //      ↑           ↑
    //    0           4095  4096

    // Block 1: [e l l o ... ...]  <- 从0写4字节
    //      ↑               ↑
    //     0              4096
    
    auto write_rpc = data_servers_[mac]->call("write_data", bid, block_offset, block_data);
    if (write_rpc.is_err() || !write_rpc.unwrap()->as<bool>()) {
      return ChfsNullResult(ErrorType::INVALID);
    }
    
    data_offset += write_len;
  }
  return KNullOk;
}

// {Your code here}
auto ChfsClient::free_file_block(inode_id_t id, block_id_t block_id,
                                 mac_id_t mac_id) -> ChfsNullResult {
  // TODO: Implement this function.
  // RPC 调用 metadata_server 的 free_block
  auto rpc = metadata_server_->call("free_block", id, block_id, mac_id);
  if (rpc.is_err()) {
    return ChfsNullResult(ErrorType::INVALID);
  }
  
  bool success = rpc.unwrap()->as<bool>();
  if (!success) {
    return ChfsNullResult(ErrorType::INVALID);
  }
  return KNullOk;
}

} // namespace chfs