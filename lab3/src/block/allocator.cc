#include "block/allocator.h"
#include "common/bitmap.h"

namespace chfs {

BlockAllocator::BlockAllocator(std::shared_ptr<BlockManager> block_manager)
    : BlockAllocator(std::move(block_manager), 0, true) {}

// Your implementation
BlockAllocator::BlockAllocator(std::shared_ptr<BlockManager> block_manager,
                               usize bitmap_block_id, bool will_initialize)
    : bm(std::move(block_manager)), bitmap_block_id(bitmap_block_id) {
  // calculate the total blocks required
  // 4096 * 8 = 32K bits per block
  const auto total_bits_per_block = this->bm->block_size() * KBitsPerByte;
  // total_blocks: block_count of the block manager
  // 可以使用的块整数
  // bitmap占用若干个块 所以也要给它分配一定的空间
  auto total_bitmap_block = this->bm->total_blocks() / total_bits_per_block;
  if (this->bm->total_blocks() % total_bits_per_block != 0) {
    total_bitmap_block += 1;
  }

  CHFS_VERIFY(total_bitmap_block > 0, "Need blocks in the manager!");
  CHFS_VERIFY(total_bitmap_block + this->bitmap_block_id <= bm->total_blocks(),
              "not available blocks to store the bitmap");

  this->bitmap_block_cnt = total_bitmap_block;
  if (this->bitmap_block_cnt * total_bits_per_block ==
      this->bm->total_blocks()) {
    this->last_block_num = total_bits_per_block;
  } else {
    this->last_block_num = this->bm->total_blocks() % total_bits_per_block;
  }
  CHFS_VERIFY(this->last_block_num <= total_bits_per_block,
              "last block num should be less than total bits per block");

  if (!will_initialize) {
    return;
  }

  // zeroing
  for (block_id_t i = 0; i < this->bitmap_block_cnt; i++) {
    this->bm->zero_block(i + this->bitmap_block_id);
  }

  block_id_t cur_block_id = this->bitmap_block_id;
  std::vector<u8> buffer(bm->block_size());
  auto bitmap = Bitmap(buffer.data(), bm->block_size());
  bitmap.zeroed();

  // set the blocks of the bitmap block to 1
  for (block_id_t i = 0; i < this->bitmap_block_cnt + this->bitmap_block_id;
       i++) {
    // + bitmap_block_id is necessary, since the bitmap block starts with an
    // offset
    auto block_id = i / total_bits_per_block + this->bitmap_block_id;
    auto block_idx = i % total_bits_per_block;

    if (block_id != cur_block_id) {
      bm->write_block(cur_block_id, buffer.data());

      cur_block_id = block_id;
      bitmap.zeroed();
    }

    bitmap.set(block_idx);
  }

  bm->write_block(cur_block_id, buffer.data());
}

// Fixme: currently we don't consider errors in this implementation
auto BlockAllocator::free_block_cnt() const -> usize {
  usize total_free_blocks = 0;
  std::vector<u8> buffer(bm->block_size());

  for (block_id_t i = 0; i < this->bitmap_block_cnt; i++) {
    // 这个函数 可能返回 ChfsNullResult的错误状态，必须进行检查
    auto res = bm->read_block(i + this->bitmap_block_id, buffer.data());
    if (res.is_err()) {
      // 读取失败，直接返回0
      return 0;
    }
    usize n_free_blocks = 0;
    if (i == this->bitmap_block_cnt - 1) {
      // last one
      // std::cerr <<"last block num: " << this->last_block_num << std::endl;
      n_free_blocks = Bitmap(buffer.data(), bm->block_size())
                          .count_zeros_to_bound(this->last_block_num);
    } else {
      n_free_blocks = Bitmap(buffer.data(), bm->block_size()).count_zeros();
    }
    // std::cerr << "check free block: " << i << " : " << n_free_blocks
    //           << std::endl;
    total_free_blocks += n_free_blocks;
  }
  return total_free_blocks;
}

// Your implementation
auto BlockAllocator::allocate() -> ChfsResult<block_id_t> {
  std::vector<u8> buffer(bm->block_size());
  // 记录每个块的位数

  for (uint i = 0; i < this->bitmap_block_cnt; i++) {
    auto r = bm->read_block(i + this->bitmap_block_id, buffer.data());
    if (r.is_err()) {
      // 读取失败，直接返回0
      return ChfsResult<block_id_t>(r.unwrap_error());
    }
    Bitmap bitmap(buffer.data(), bm->block_size());

    // The index of the allocated bit inside current bitmap block.
    std::optional<block_id_t> res = std::nullopt;
    // 找到空闲的位
    if (i == this->bitmap_block_cnt - 1) {
      // If current block is the last block of the bitmap.
      // 只查找最后一个块的前last_block_num个位
      // TODO: Find the first free bit of current bitmap block
      // and store it in `res`.
      res = bitmap.find_first_free_w_bound(this->last_block_num);
    } else {

      // TODO: Find the first free bit of current bitmap block
      // and store it in `res`.
      res = bitmap.find_first_free();
    }

    // If we find one free bit inside current bitmap block.
    if (res) {
      // The block id of the allocated block.
      block_id_t retval = static_cast<block_id_t>(0);

      // TODO:
      // 1. Set the free bit we found to 1 in the bitmap.
      // 2. Flush the changed bitmap block back to the block manager.
      // 3. Calculate the value of `retval`.
      
      // 1.标记该位为已分配
      bitmap.set(res.value());
      // 2.写回块管理器
      auto w = bm->write_block(i + this->bitmap_block_id, buffer.data());
      if (w.is_err()) {
        return ChfsResult<block_id_t>(w.unwrap_error());
      }
      // 3.计算真实块号
      // 这里不需要再加上bitmap_block_id和bitmap_block_cnt了
      // 因为前面已经跳过了这些块
      retval = static_cast<block_id_t>(i * bm->block_size() * KBitsPerByte + res.value());
      // 注意检查最后的结果
      if (retval >= bm->total_blocks()) {
        return ChfsResult<block_id_t>(ErrorType::OUT_OF_RESOURCE);
      }

      return ChfsResult<block_id_t>(retval);
    }
  }
  return ChfsResult<block_id_t>(ErrorType::OUT_OF_RESOURCE);
}

// Your implementation
auto BlockAllocator::deallocate(block_id_t block_id) -> ChfsNullResult {
  if (block_id >= this->bm->total_blocks() || 
      block_id < this->bitmap_block_id + this->bitmap_block_cnt) {
    return ChfsNullResult(ErrorType::INVALID_ARG);
  }

  // TODO: Implement this function.
  // 1. According to `block_id`, zero the bit in the bitmap.
  // 2. Flush the changed bitmap block back to the block manager.
  // 3. Return ChfsNullResult(ErrorType::INVALID_ARG) 
  //    if you find `block_id` is invalid (e.g. already freed).
  // 映射规则必须与 allocate() 一致：位图的第 N 位表示全局块号 N。
  // 因此这里直接用全局块号做除/模，切勿减去起始偏移。
  const block_id_t bits_per_block = bm->block_size() * KBitsPerByte;
  block_id_t bitmap_block_index = block_id / bits_per_block;
  block_id_t bit_index = block_id % bits_per_block;

  // 范围校验
  if (bitmap_block_index >= this->bitmap_block_cnt) {
    return ChfsNullResult(ErrorType::INVALID_ARG);
  }
  if (bitmap_block_index == this->bitmap_block_cnt - 1 &&
      bit_index >= this->last_block_num) {
    return ChfsNullResult(ErrorType::INVALID_ARG);
  }
  
  std::vector<u8> buffer(bm->block_size());
  auto r = bm->read_block(bitmap_block_index + this->bitmap_block_id, buffer.data());

  if (r.is_err()) {
    return ChfsNullResult(r.unwrap_error());
  }

  // 已经空闲，直接返回错误
  Bitmap bitmap(buffer.data(), bm->block_size());
  if (!bitmap.check(bit_index)) {
    return ChfsNullResult(ErrorType::INVALID_ARG);
  }

  // 清位并写回
  bitmap.clear(bit_index);
  auto w = bm->write_block(this->bitmap_block_id + bitmap_block_index, buffer.data());
  if (w.is_err()) {
    return ChfsNullResult(w.unwrap_error());
  }

  
  return KNullOk;
}

} // namespace chfs
