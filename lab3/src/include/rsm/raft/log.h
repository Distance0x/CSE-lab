#pragma once

#include "common/macros.h"
#include "block/manager.h"
#include <mutex>
#include <vector>
#include <cstring>
#include <fstream>
#include <filesystem>

namespace chfs {

/**
 * RaftLogEntry - 封装单个 Raft 日志条目
 * 包含任期号和命令
 */
template <typename Command>
class RaftLogEntry {
public:
    int term_;
    Command command_;

    RaftLogEntry() : term_(0) {}
    RaftLogEntry(int term, const Command& cmd) : term_(term), command_(cmd) {}
    
    int term() const { return term_; }
    Command& command() { return command_; }
    const Command& command() const { return command_; }
};

/**
 * RaftLog - Raft 日志持久化管理
 * 
 * 使用 BlockManager 进行持久化：
 * 
 * 磁盘布局：
 * Block 0: 元数据块
 *   - bytes 0-3: magic number (0x52414654 = "RAFT")
 *   - bytes 4-7: current_term (int)
 *   - bytes 8-11: voted_for (int)
 *   - bytes 12-15: log_count (int)
 * 
 * Block 1: 快照元数据块
 *   - bytes 0-3: last_included_index (int)
 *   - bytes 4-7: last_included_term (int)
 *   - bytes 8-11: snapshot_size (int)
 * 
 * Block 2-17: 快照数据块（最多 16 块 = 64KB）
 * 
 * Block 18+: 日志条目块
 */
template <typename Command>
class RaftLog {
public:
    RaftLog(std::shared_ptr<BlockManager> bm, bool is_recovery = false);
    ~RaftLog();
    
    /* 日志条目存储 - 索引 0 是哨兵条目 */
    std::vector<RaftLogEntry<Command>> log_entries;
    
    /* 持久化接口 */
    void persist_metadata(int current_term, int voted_for);
    void persist_logs(const std::vector<std::pair<Command, int>>& logs);
    void restore_metadata(int& current_term, int& voted_for);
    void restore_logs(std::vector<std::pair<Command, int>>& logs);
    void persist_snapshot(int last_included_index, int last_included_term, const std::vector<u8>& data);
    void restore_snapshot(int& last_included_index, int& last_included_term, std::vector<u8>& data);

private:
    std::shared_ptr<BlockManager> bm_;
    std::mutex mtx;
    
    static constexpr int METADATA_BLOCK = 0;
    static constexpr int SNAPSHOT_METADATA_BLOCK = 1;
    static constexpr int SNAPSHOT_DATA_START_BLOCK = 2;
    static constexpr int LOG_START_BLOCK = 18;
    static constexpr int BLOCK_SIZE = 4096;
    static constexpr int MAGIC_NUMBER = 0x52414654;  // "RAFT"
    
    bool is_initialized();
    void initialize_storage();
};

template <typename Command>
RaftLog<Command>::RaftLog(std::shared_ptr<BlockManager> bm, bool is_recovery)
    : bm_(bm)
{
    // 检查存储是否已初始化，如果没有则初始化
    if (!is_initialized()) {
        initialize_storage();
    }
}

template <typename Command>
RaftLog<Command>::~RaftLog()
{
}

template <typename Command>
bool RaftLog<Command>::is_initialized()
{
    std::vector<u8> buffer(BLOCK_SIZE, 0);
    bm_->read_block(METADATA_BLOCK, buffer.data());
    
    int magic = 0;
    memcpy(&magic, buffer.data(), sizeof(int));
    return magic == MAGIC_NUMBER;
}

template <typename Command>
void RaftLog<Command>::initialize_storage()
{
    std::vector<u8> buffer(BLOCK_SIZE, 0);
    
    int magic = MAGIC_NUMBER;
    int initial_term = 0;
    int initial_voted_for = -1;
    int initial_log_count = 0;
    
    memcpy(buffer.data(), &magic, sizeof(int));
    memcpy(buffer.data() + sizeof(int), &initial_term, sizeof(int));
    memcpy(buffer.data() + 2 * sizeof(int), &initial_voted_for, sizeof(int));
    memcpy(buffer.data() + 3 * sizeof(int), &initial_log_count, sizeof(int));
    
    bm_->write_block(METADATA_BLOCK, buffer.data());
    
    // 初始化快照元数据块
    std::vector<u8> snap_buffer(BLOCK_SIZE, 0);
    bm_->write_block(SNAPSHOT_METADATA_BLOCK, snap_buffer.data());
}

template <typename Command>
void RaftLog<Command>::persist_metadata(int current_term, int voted_for)
{
    std::lock_guard<std::mutex> lock(mtx);
    
    std::vector<u8> buffer(BLOCK_SIZE, 0);
    bm_->read_block(METADATA_BLOCK, buffer.data());
    
    // 保留 magic number，更新 current_term 和 voted_for
    memcpy(buffer.data() + sizeof(int), &current_term, sizeof(int));
    memcpy(buffer.data() + 2 * sizeof(int), &voted_for, sizeof(int));
    
    bm_->write_block(METADATA_BLOCK, buffer.data());
}

template <typename Command>
void RaftLog<Command>::persist_logs(const std::vector<std::pair<Command, int>>& logs)
{
    std::lock_guard<std::mutex> lock(mtx);
    
    // 更新元数据块中的 log_count
    std::vector<u8> meta_buffer(BLOCK_SIZE, 0);
    bm_->read_block(METADATA_BLOCK, meta_buffer.data());
    
    int log_count = logs.size();
    memcpy(meta_buffer.data() + 3 * sizeof(int), &log_count, sizeof(int));
    bm_->write_block(METADATA_BLOCK, meta_buffer.data());
    
    // 序列化日志条目
    std::vector<u8> log_buffer;
    
    for (const auto& entry : logs) {
        const Command& cmd = entry.first;
        int term = entry.second;
        
        int cmd_size = cmd.size();
        std::vector<u8> cmd_data = cmd.serialize(cmd_size);
        
        log_buffer.insert(log_buffer.end(), 
                          reinterpret_cast<u8*>(&term), 
                          reinterpret_cast<u8*>(&term) + sizeof(int));
        log_buffer.insert(log_buffer.end(), 
                          reinterpret_cast<u8*>(&cmd_size), 
                          reinterpret_cast<u8*>(&cmd_size) + sizeof(int));
        log_buffer.insert(log_buffer.end(), cmd_data.begin(), cmd_data.end());
    }
    
    // 写入日志块
    int num_blocks = (log_buffer.size() + BLOCK_SIZE - 1) / BLOCK_SIZE;
    for (int i = 0; i < num_blocks; i++) {
        std::vector<u8> block_buffer(BLOCK_SIZE, 0);
        int offset = i * BLOCK_SIZE;
        int len = std::min(BLOCK_SIZE, static_cast<int>(log_buffer.size() - offset));
        memcpy(block_buffer.data(), log_buffer.data() + offset, len);
        bm_->write_block(LOG_START_BLOCK + i, block_buffer.data());
    }
}

template <typename Command>
void RaftLog<Command>::restore_metadata(int& current_term, int& voted_for)
{
    std::lock_guard<std::mutex> lock(mtx);
    
    std::vector<u8> buffer(BLOCK_SIZE, 0);
    bm_->read_block(METADATA_BLOCK, buffer.data());
    
    memcpy(&current_term, buffer.data() + sizeof(int), sizeof(int));
    memcpy(&voted_for, buffer.data() + 2 * sizeof(int), sizeof(int));
}

template <typename Command>
void RaftLog<Command>::restore_logs(std::vector<std::pair<Command, int>>& logs)
{
    std::lock_guard<std::mutex> lock(mtx);
    
    logs.clear();
    
    // 读取 log_count
    std::vector<u8> meta_buffer(BLOCK_SIZE, 0);
    bm_->read_block(METADATA_BLOCK, meta_buffer.data());
    
    int log_count = 0;
    memcpy(&log_count, meta_buffer.data() + 3 * sizeof(int), sizeof(int));
    
    if (log_count == 0) {
        return;
    }
    
    // 读取日志块（最多 32 块 = 128KB）
    std::vector<u8> log_buffer;
    for (int i = 0; i < 32; i++) {
        std::vector<u8> block_buffer(BLOCK_SIZE, 0);
        bm_->read_block(LOG_START_BLOCK + i, block_buffer.data());
        log_buffer.insert(log_buffer.end(), block_buffer.begin(), block_buffer.end());
    }
    
    // 反序列化日志条目
    int offset = 0;
    for (int i = 0; i < log_count; i++) {
        int term;
        int cmd_size;
        
        memcpy(&term, log_buffer.data() + offset, sizeof(int));
        offset += sizeof(int);
        
        memcpy(&cmd_size, log_buffer.data() + offset, sizeof(int));
        offset += sizeof(int);
        
        std::vector<u8> cmd_data(log_buffer.begin() + offset, 
                                  log_buffer.begin() + offset + cmd_size);
        offset += cmd_size;
        
        Command cmd;
        cmd.deserialize(cmd_data, cmd_size);
        
        logs.push_back(std::make_pair(cmd, term));
    }
}

template <typename Command>
void RaftLog<Command>::persist_snapshot(int last_included_index, int last_included_term, const std::vector<u8>& data)
{
    std::lock_guard<std::mutex> lock(mtx);
    
    // 写入快照元数据块
    std::vector<u8> meta_buffer(BLOCK_SIZE, 0);
    int snapshot_size = data.size();
    
    memcpy(meta_buffer.data(), &last_included_index, sizeof(int));
    memcpy(meta_buffer.data() + sizeof(int), &last_included_term, sizeof(int));
    memcpy(meta_buffer.data() + 2 * sizeof(int), &snapshot_size, sizeof(int));
    
    bm_->write_block(SNAPSHOT_METADATA_BLOCK, meta_buffer.data());
    
    // 写入快照数据块
    int num_blocks = (snapshot_size + BLOCK_SIZE - 1) / BLOCK_SIZE;
    for (int i = 0; i < num_blocks && i < 16; i++) {  // 最多 16 块
        std::vector<u8> block_buffer(BLOCK_SIZE, 0);
        int offset = i * BLOCK_SIZE;
        int len = std::min(BLOCK_SIZE, static_cast<int>(snapshot_size - offset));
        memcpy(block_buffer.data(), data.data() + offset, len);
        bm_->write_block(SNAPSHOT_DATA_START_BLOCK + i, block_buffer.data());
    }
}

template <typename Command>
void RaftLog<Command>::restore_snapshot(int& last_included_index, int& last_included_term, std::vector<u8>& data)
{
    std::lock_guard<std::mutex> lock(mtx);
    
    // 读取快照元数据块
    std::vector<u8> meta_buffer(BLOCK_SIZE, 0);
    bm_->read_block(SNAPSHOT_METADATA_BLOCK, meta_buffer.data());
    
    int snapshot_size;
    memcpy(&last_included_index, meta_buffer.data(), sizeof(int));
    memcpy(&last_included_term, meta_buffer.data() + sizeof(int), sizeof(int));
    memcpy(&snapshot_size, meta_buffer.data() + 2 * sizeof(int), sizeof(int));
    
    // 如果没有快照
    if (snapshot_size == 0 || last_included_index == 0) {
        last_included_index = 0;
        last_included_term = 0;
        data.clear();
        return;
    }
    
    // 读取快照数据块
    data.clear();
    data.resize(snapshot_size);
    
    int num_blocks = (snapshot_size + BLOCK_SIZE - 1) / BLOCK_SIZE;
    for (int i = 0; i < num_blocks && i < 16; i++) {
        std::vector<u8> block_buffer(BLOCK_SIZE, 0);
        bm_->read_block(SNAPSHOT_DATA_START_BLOCK + i, block_buffer.data());
        
        int offset = i * BLOCK_SIZE;
        int len = std::min(BLOCK_SIZE, static_cast<int>(snapshot_size - offset));
        memcpy(data.data() + offset, block_buffer.data(), len);
    }
}

} /* namespace chfs */
