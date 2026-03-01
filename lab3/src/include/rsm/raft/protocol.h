#pragma once

#include "rsm/raft/log.h"
#include "rpc/msgpack.hpp"

namespace chfs {

const std::string RAFT_RPC_START_NODE = "start node";
const std::string RAFT_RPC_STOP_NODE = "stop node";
const std::string RAFT_RPC_NEW_COMMEND = "new commend";
const std::string RAFT_RPC_CHECK_LEADER = "check leader";
const std::string RAFT_RPC_IS_STOPPED = "check stopped";
const std::string RAFT_RPC_SAVE_SNAPSHOT = "save snapshot";
const std::string RAFT_RPC_GET_SNAPSHOT = "get snapshot";

const std::string RAFT_RPC_REQUEST_VOTE = "request vote";
const std::string RAFT_RPC_APPEND_ENTRY = "append entries";
const std::string RAFT_RPC_INSTALL_SNAPSHOT = "install snapshot";

struct RequestVoteArgs {
    /* Lab3: Your code here */
    int term;           // 候选人的任期号
    int candidate_id;   // 请求投票的候选人 ID
    int last_log_index; // 候选人最后一条日志的索引
    int last_log_term;  // 候选人最后一条日志的任期号
    
    MSGPACK_DEFINE(
        term,
        candidate_id,
        last_log_index,
        last_log_term
    )
};

struct RequestVoteReply {
    /* Lab3: Your code here */
    int term;           // 当前任期号，用于候选人更新自己
    bool vote_granted;  // true 表示候选人获得了投票

    MSGPACK_DEFINE(
        term,
        vote_granted
    )
};

template <typename Command>
struct AppendEntriesArgs {
    /* Lab3: Your code here */
    int term;           // 领导者的任期号
    int leader_id;      // 领导者 ID，用于 follower 重定向客户端
    int prev_log_index; // 紧邻新日志条目之前的日志条目索引
    int prev_log_term;  // prevLogIndex 条目的任期号
    std::vector<Command> entries;  // 需要存储的日志条目（心跳时为空）
    std::vector<int> entry_terms;  // 每个日志条目的任期号
    int leader_commit;  // 领导者的 commitIndex
};

struct RpcAppendEntriesArgs {
    /* Lab3: Your code here */
    int term;
    int leader_id;
    int prev_log_index;
    int prev_log_term;
    std::vector<std::vector<u8>> entries;  // 序列化后的日志条目
    std::vector<int> entry_sizes;          // 每个条目的大小
    std::vector<int> entry_terms;          // 每个条目的任期号
    int leader_commit;

    MSGPACK_DEFINE(
        term,
        leader_id,
        prev_log_index,
        prev_log_term,
        entries,
        entry_sizes,
        entry_terms,
        leader_commit
    )
};

template <typename Command>
RpcAppendEntriesArgs transform_append_entries_args(const AppendEntriesArgs<Command> &arg)
{
    /* Lab3: Your code here */
    RpcAppendEntriesArgs rpc_arg;
    rpc_arg.term = arg.term;
    rpc_arg.leader_id = arg.leader_id;
    rpc_arg.prev_log_index = arg.prev_log_index;
    rpc_arg.prev_log_term = arg.prev_log_term;
    rpc_arg.leader_commit = arg.leader_commit;
    for (size_t i = 0; i < arg.entries.size(); i++) {
        rpc_arg.entries.push_back(arg.entries[i].serialize(arg.entries[i].size()));
        rpc_arg.entry_sizes.push_back(arg.entries[i].size());
    }
    rpc_arg.entry_terms = arg.entry_terms;
    return rpc_arg;
}

template <typename Command>
AppendEntriesArgs<Command> transform_rpc_append_entries_args(const RpcAppendEntriesArgs &rpc_arg)
{
    /* Lab3: Your code here */
    AppendEntriesArgs<Command> arg;
    arg.term = rpc_arg.term;
    arg.leader_id = rpc_arg.leader_id;
    arg.prev_log_index = rpc_arg.prev_log_index;
    arg.prev_log_term = rpc_arg.prev_log_term;
    arg.leader_commit = rpc_arg.leader_commit;
    for (size_t i = 0; i < rpc_arg.entries.size(); i++) {
        Command cmd;
        cmd.deserialize(rpc_arg.entries[i], rpc_arg.entry_sizes[i]);
        arg.entries.push_back(cmd);
    }
    arg.entry_terms = rpc_arg.entry_terms;
    return arg;
}

struct AppendEntriesReply {
    /* Lab3: Your code here */
    int term;       // 当前任期号，用于领导者更新自己
    bool success;   // 如果 follower 包含匹配 prevLogIndex 和 prevLogTerm 的日志条目则为 true

    MSGPACK_DEFINE(
        term,
        success
    )
};

struct InstallSnapshotArgs {
    /* Lab3: Your code here */
    // 根据 Raft 论文 Figure 13
    int term;                     // 领导者的任期号
    int leader_id;                // 领导者 ID，用于 follower 重定向客户端
    int last_included_index;      // 快照中包含的最后日志条目的索引
    int last_included_term;       // 快照中包含的最后日志条目的任期号
    std::vector<u8> data;         // 快照数据（整个快照在一个 RPC 中发送）

    MSGPACK_DEFINE(
        term,
        leader_id,
        last_included_index,
        last_included_term,
        data
    )
};

struct InstallSnapshotReply {
    /* Lab3: Your code here */
    int term;  // 当前任期号，用于领导者更新自己

    MSGPACK_DEFINE(
        term
    )
};

} /* namespace chfs */