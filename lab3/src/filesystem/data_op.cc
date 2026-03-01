#include <ctime>
#include <chrono>

#include "filesystem/operations.h"

namespace chfs {

// {Your code here}
auto FileOperation::alloc_inode(InodeType type) -> ChfsResult<inode_id_t> {
  inode_id_t inode_id = static_cast<inode_id_t>(0);
  auto inode_res = ChfsResult<inode_id_t>(inode_id);

  // TODO:
  // 1. Allocate a block for the inode.
  // 2. Allocate an inode.
  // 3. Initialize the inode block
  //    and write the block back to block manager.

  // [[maybe_unused]] std::shared_ptr<BlockManager> block_manager_;
  // [[maybe_unused]] std::shared_ptr<InodeManager> inode_manager_;
  // [[maybe_unused]] std::shared_ptr<BlockAllocator> block_allocator_;

  // 1. 为 inode 分配一个数据块
  auto res = block_allocator_->allocate();
  if (res.is_err()) {
    return ChfsResult<inode_id_t>(res.unwrap_error());
  }

  auto bid = res.unwrap();

  // 2. 分配一个 inode
  auto inode_id_res = inode_manager_->allocate_inode(type, bid);
  if (inode_id_res.is_err()) {
    // 分配失败，释放之前分配的块
    block_allocator_->deallocate(bid);
    return ChfsResult<inode_id_t>(inode_id_res.unwrap_error());
  }
  inode_id = inode_id_res.unwrap();
  inode_res = ChfsResult<inode_id_t>(inode_id);

  // 3. 初始化 inode 块, 并写回
  std::vector<u8> buffer(block_manager_->block_size());
  Inode inode(type, block_manager_->block_size());
  inode.flush_to_buffer(buffer.data());

  auto write_res = block_manager_->write_block(bid, buffer.data());
  if (write_res.is_err()) {
    inode_manager_->free_inode(inode_id);
    block_allocator_->deallocate(bid);
    return ChfsResult<inode_id_t>(write_res.unwrap_error());
  }

  return inode_res;
}

auto FileOperation::getattr(inode_id_t id) -> ChfsResult<FileAttr> {
  return this->inode_manager_->get_attr(id);
}

auto FileOperation::get_type_attr(inode_id_t id)
    -> ChfsResult<std::pair<InodeType, FileAttr>> {
  return this->inode_manager_->get_type_attr(id);
}

auto FileOperation::gettype(inode_id_t id) -> ChfsResult<InodeType> {
  return this->inode_manager_->get_type(id);
}

auto calculate_block_sz(u64 file_sz, u64 block_sz) -> u64 {
  return (file_sz % block_sz) ? (file_sz / block_sz + 1) : (file_sz / block_sz);
}

auto FileOperation::write_file_w_off(inode_id_t id, const char *data, u64 sz,
                                     u64 offset) -> ChfsResult<u64> {
  auto read_res = this->read_file(id);
  if (read_res.is_err()) {
    return ChfsResult<u64>(read_res.unwrap_error());
  }

  auto content = read_res.unwrap();
  if (offset + sz > content.size()) {
    content.resize(offset + sz);
  }
  memcpy(content.data() + offset, data, sz);

  auto write_res = this->write_file(id, content);
  if (write_res.is_err()) {
    return ChfsResult<u64>(write_res.unwrap_error());
  }
  return ChfsResult<u64>(sz);
}

// {Your code here}
// 向对应的文件写入内容
auto FileOperation::write_file(inode_id_t id, const std::vector<u8> &content)
    -> ChfsNullResult {
  auto error_code = ErrorType::DONE;
  const auto block_size = this->block_manager_->block_size();
  usize old_block_num = 0;
  usize new_block_num = 0;
  u64 original_file_sz = 0;

  // 1. read the inode
  std::vector<u8> inode(block_size);
  // 注意这里的间接块
  std::vector<u8> indirect_block(0);
  indirect_block.reserve(block_size);

  auto inode_p = reinterpret_cast<Inode *>(inode.data());
  auto inlined_blocks_num = 0;

  auto inode_res = this->inode_manager_->read_inode(id, inode);
  if (inode_res.is_err()) {
    error_code = inode_res.unwrap_error();
    // I know goto is bad, but we have no choice
    goto err_ret;
  } else {
    inlined_blocks_num = inode_p->get_direct_block_num();
  }

  if (content.size() > inode_p->max_file_sz_supported()) {
    std::cerr << "file size too large: " << content.size() << " vs. "
              << inode_p->max_file_sz_supported() << std::endl;
    error_code = ErrorType::OUT_OF_RESOURCE;
    goto err_ret;
  }

  // 2. make sure whether we need to allocate more blocks
  original_file_sz = inode_p->get_size();
  old_block_num = calculate_block_sz(original_file_sz, block_size);
  new_block_num = calculate_block_sz(content.size(), block_size);

  // 如果旧文件或新文件需要使用间接块，提前将间接块表读入内存，
  // 以便后续写入阶段（尤其在未扩容但仍在间接区写入时）可直接使用。
  {
    bool had_indirect = old_block_num > inlined_blocks_num;
    if (had_indirect) {
      indirect_block.resize(block_size);
      auto rd = this->block_manager_->read_block(
          inode_p->get_indirect_block_id(), indirect_block.data());
      if (rd.is_err()) {
        error_code = rd.unwrap_error();
        goto err_ret;
      }
    }
  }

  if (new_block_num > old_block_num) {
    // If we need to allocate more blocks.
    for (usize idx = old_block_num; idx < new_block_num; ++idx) {

      // TODO: Implement the case of allocating more blocks.
      // 1. Allocate a block.
      // 2. Fill the allocated block id to the inode.
      //    You should pay attention to the case of indirect block.
      //    You may use function `get_or_insert_indirect_block`
      //    in the case of indirect block.
      
      // 1. 分配块并检查
      auto res = block_allocator_->allocate();
      if (res.is_err()) {
        error_code = res.unwrap_error();
        goto err_ret;
      }

      // 2. 填充到 inode
      block_id_t bid = res.unwrap();
      if (inode_p->is_direct_block(idx)) {
        inode_p->set_block_direct(idx, bid);
      } else {
        // 间接块 先获取间接块的id
        auto ib_res = inode_p->get_or_insert_indirect_block(block_allocator_);
        if (ib_res.is_err()) {
          error_code = ib_res.unwrap_error();
          // 分配失败，释放之前分配的块
          block_allocator_->deallocate(bid);
          goto err_ret;
        }

        auto indirect_block_id = ib_res.unwrap();

        // 确保已加载间接块表（避免重复读取）
        if (indirect_block.size() == 0) {
          indirect_block.resize(block_size);
          auto rd = this->block_manager_->read_block(indirect_block_id,
                                                     indirect_block.data());
          if (rd.is_err()) {
            error_code = rd.unwrap_error();
            // 读失败，释放之前分配的块
            block_allocator_->deallocate(bid);
            goto err_ret;
          }
        }
        
        // 填写indirect_table
        auto table = reinterpret_cast<block_id_t *>(indirect_block.data());
        usize entries_per_block = block_size / sizeof(block_id_t);
        usize indirect_idx = idx - inlined_blocks_num;
        if (indirect_idx >= entries_per_block) {
          std::cerr << "file size too large: " << content.size() << " vs. "
                    << inode_p->max_file_sz_supported() << std::endl;
          error_code = ErrorType::OUT_OF_RESOURCE;
          // 释放之前分配的块
          block_allocator_->deallocate(bid);
          goto err_ret;
        }
        table[indirect_idx] = bid;
      }
    }

  } else {
    // We need to free the extra blocks.
    // 当新写入的内容大小小于原来的内容大小时，释放多余的块
    for (usize idx = new_block_num; idx < old_block_num; ++idx) {
      if (inode_p->is_direct_block(idx)) {
        // TODO: Free the direct extra block.
        auto bid = inode_p->blocks[idx];
        if (bid != KInvalidBlockID) {
          auto res = block_allocator_->deallocate(bid);
          if (res.is_err()) {
            error_code = res.unwrap_error();
            goto err_ret;
          }
          inode_p->set_block_direct(idx, KInvalidBlockID);
        }
      } else {
        // TODO: Free the indirect extra block.
        if (inode_p->blocks[inlined_blocks_num] != KInvalidBlockID) {
          if (indirect_block.size() == 0) {
            indirect_block.resize(block_size);
            auto rd = block_manager_->read_block(
                inode_p->blocks[inlined_blocks_num], indirect_block.data());
            if (rd.is_err()) {
              error_code = rd.unwrap_error();
              goto err_ret;
            }
          }

          auto table = reinterpret_cast<block_id_t *>(indirect_block.data());
          usize entries_per_block = block_size / sizeof(block_id_t);
          usize indirect_idx = idx - inlined_blocks_num;
          if (indirect_idx < entries_per_block) {
            block_id_t bid = table[indirect_idx];
            if (bid != KInvalidBlockID) {
              auto de = this->block_allocator_->deallocate(bid);
              if (de.is_err()) {
                error_code = de.unwrap_error();
                goto err_ret;
              }
              table[indirect_idx] = KInvalidBlockID;
            }
          }
        }
      }
    }

    // If there are no more indirect blocks.
    if (old_block_num > inlined_blocks_num &&
        new_block_num <= inlined_blocks_num) {
      auto res =
          this->block_allocator_->deallocate(inode_p->get_indirect_block_id());
      if (res.is_err()) {
        error_code = res.unwrap_error();
        goto err_ret;
      }
      indirect_block.clear();
      inode_p->invalid_indirect_block_id();
    }
  }

  // 3. write the contents
  inode_p->inner_attr.size = content.size();
  inode_p->inner_attr.mtime = std::chrono::duration_cast<std::chrono::microseconds>(
    std::chrono::high_resolution_clock::now().time_since_epoch()).count();

  {
    auto block_idx = 0;
    u64 write_sz = 0;

    // 若写入阶段需要访问间接块表（包括未扩容但原先已有间接块的情形），
    // 确保此时内存中已有间接块表。
    if ((new_block_num > inlined_blocks_num ||
         old_block_num > inlined_blocks_num) &&
        indirect_block.size() == 0 &&
        inode_p->blocks[inlined_blocks_num] != KInvalidBlockID) {
      indirect_block.resize(block_size);
      auto rd = this->block_manager_->read_block(
          inode_p->get_indirect_block_id(), indirect_block.data());
      if (rd.is_err()) {
        error_code = rd.unwrap_error();
        goto err_ret;
      }
    }

    while (write_sz < content.size()) {
      auto sz = ((content.size() - write_sz) > block_size)
                    ? block_size
                    : (content.size() - write_sz);
      std::vector<u8> buffer(block_size);
      memcpy(buffer.data(), content.data() + write_sz, sz);
      block_id_t cur_block_id = KInvalidBlockID;
      if (inode_p->is_direct_block(block_idx)) {

        // TODO: Implement getting block id of current direct block.
        cur_block_id = inode_p->blocks[block_idx];

      } else {

        // TODO: Implement getting block id of current indirect block.
        {
          auto table = reinterpret_cast<block_id_t *>(indirect_block.data());
          usize entries_per_block = block_size / sizeof(block_id_t);
          usize indirect_idx = block_idx - inlined_blocks_num;
          if (indirect_idx >= entries_per_block) {
            error_code = ErrorType::OUT_OF_RESOURCE;
            goto err_ret;
          }
          cur_block_id = table[indirect_idx];
        }
      }

      // TODO: Write to current block.
      if (cur_block_id == KInvalidBlockID) {
        error_code = ErrorType::INVALID_ARG;
        goto err_ret;
      }
      // 仅写入有效字节，避免覆盖未初始化区域。
      // auto wr = block_manager_->write_partial_block(cur_block_id, buffer.data(), 0, sz);
      auto wr = block_manager_->write_block(cur_block_id, buffer.data());
      if (wr.is_err()) {
        error_code = wr.unwrap_error();
        goto err_ret;
      }

      write_sz += sz;
      block_idx += 1;
    }
  }

  // finally, update the inode
  {
    // inode_p->inner_attr.set_all_time(time(0));
    inode_p->inner_attr.set_all_time(std::chrono::duration_cast<std::chrono::microseconds>(
      std::chrono::high_resolution_clock::now().time_since_epoch()).count());

    auto write_res =
        this->block_manager_->write_block(inode_res.unwrap(), inode.data());
    if (write_res.is_err()) {
      error_code = write_res.unwrap_error();
      goto err_ret;
    }
    if (indirect_block.size() != 0) {
      write_res =
          inode_p->write_indirect_block(this->block_manager_, indirect_block);
      if (write_res.is_err()) {
        error_code = write_res.unwrap_error();
        goto err_ret;
      }
    }
  }

  return KNullOk;

err_ret:
  // std::cerr << "write file return error: " << (int)error_code << std::endl;
  return ChfsNullResult(error_code);
}

// {Your code here}
// 核心问题是没正确管理间接块表
auto FileOperation::read_file(inode_id_t id) -> ChfsResult<std::vector<u8>> {
  auto error_code = ErrorType::DONE;
  std::vector<u8> content;

  const auto block_size = this->block_manager_->block_size();

  // 1. read the inode
  std::vector<u8> inode(block_size);
  std::vector<u8> indirect_block(0);
  indirect_block.reserve(block_size);

  auto inode_p = reinterpret_cast<Inode *>(inode.data());
  u64 file_sz = 0;
  u64 read_sz = 0;

  auto inode_res = this->inode_manager_->read_inode(id, inode);
  if (inode_res.is_err()) {
    error_code = inode_res.unwrap_error();
    // I know goto is bad, but we have no choice
    goto err_ret;
  }

  file_sz = inode_p->get_size();
  content.reserve(file_sz);

  // 若文件大小需要使用间接块，预先读取间接块表，避免循环内重复 IO。
  if (calculate_block_sz(file_sz, block_size) >
      inode_p->get_direct_block_num()) {
    indirect_block.resize(block_size);
    auto rd = this->block_manager_->read_block(
        inode_p->get_indirect_block_id(), indirect_block.data());
    if (rd.is_err()) {
      error_code = rd.unwrap_error();
      goto err_ret;
    }
  }

  // Now read the file
  while (read_sz < file_sz) {
    auto sz = ((inode_p->get_size() - read_sz) > block_size)
                  ? block_size
                  : (inode_p->get_size() - read_sz);
    std::vector<u8> buffer(block_size);

    // Get current block id.
    block_id_t cur_block_id = KInvalidBlockID;
    if (inode_p->is_direct_block(read_sz / block_size)) {
      // TODO: Implement the case of direct block.
      cur_block_id = inode_p->blocks[read_sz / block_size];
    } else {
      // TODO: Implement the case of indirect block.
      auto table = reinterpret_cast<block_id_t *>(indirect_block.data());
      usize entries_per_block = block_size / sizeof(block_id_t);
      usize indirect_idx = (read_sz / block_size) - inode_p->get_direct_block_num();
      if (indirect_idx >= entries_per_block) {
        error_code = ErrorType::OUT_OF_RESOURCE;
        goto err_ret;
      }
      cur_block_id = table[indirect_idx];
    }

    // TODO: Read from current block and store to `content`.
    if (cur_block_id == KInvalidBlockID) {
      error_code = ErrorType::INVALID_ARG;
      goto err_ret;
    }
    auto rd = this->block_manager_->read_block(cur_block_id, buffer.data());
    if (rd.is_err()) {
      error_code = rd.unwrap_error();
      goto err_ret;
    }
    // Read from current block and store to `content`.
    content.insert(content.end(), buffer.begin(), buffer.begin() + sz);
    read_sz += sz;
  }

  return ChfsResult<std::vector<u8>>(std::move(content));

err_ret:
  return ChfsResult<std::vector<u8>>(error_code);
}

auto FileOperation::read_file_w_off(inode_id_t id, u64 sz, u64 offset)
    -> ChfsResult<std::vector<u8>> {
  auto res = read_file(id);
  if (res.is_err()) {
    return res;
  }

  auto content = res.unwrap();
  return ChfsResult<std::vector<u8>>(
      std::vector<u8>(content.begin() + offset, content.begin() + offset + sz));
}

auto FileOperation::resize(inode_id_t id, u64 sz) -> ChfsResult<FileAttr> {
  auto attr_res = this->getattr(id);
  if (attr_res.is_err()) {
    return ChfsResult<FileAttr>(attr_res.unwrap_error());
  }

  auto attr = attr_res.unwrap();
  auto file_content = this->read_file(id);
  if (file_content.is_err()) {
    return ChfsResult<FileAttr>(file_content.unwrap_error());
  }

  auto content = file_content.unwrap();

  if (content.size() != sz) {
    content.resize(sz);

    auto write_res = this->write_file(id, content);
    if (write_res.is_err()) {
      return ChfsResult<FileAttr>(write_res.unwrap_error());
    }
  }

  attr.size = sz;
  return ChfsResult<FileAttr>(attr);
}

} // namespace chfs
