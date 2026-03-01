#pragma once

#include <atomic>
#include <mutex>
#include <chrono>
#include <thread>
#include <ctime>
#include <algorithm>
#include <thread>
#include <memory>
#include <stdarg.h>
#include <unistd.h>
#include <filesystem>
#include <random>
#include <string>

#include "rsm/state_machine.h"
#include "rsm/raft/log.h"
#include "rsm/raft/protocol.h"
#include <cstdint>
#include "utils/thread_pool.h"
#include "librpc/server.h"
#include "librpc/client.h"
#include "block/manager.h"

namespace chfs {

enum class RaftRole {
    Follower,
    Candidate,
    Leader
};

struct RaftNodeConfig {
    int node_id;
    uint16_t port;
    std::string ip_address;
};

template <typename StateMachine, typename Command>
class RaftNode {

static constexpr int election_timeout_base = 150;
static constexpr int election_timeout_range = 150;
static constexpr int run_background_election_sleep = 10;
static constexpr int run_background_commit_sleep = 50;
static constexpr int run_background_apply_sleep = 50;
static constexpr int run_background_ping_sleep = 75;
static constexpr int heartbeat_min_interval_ms = 75;
static constexpr int thread_pool_size = 16;
static constexpr int max_inode_num_ = 16;
static constexpr int metadata_inode = 1;
static constexpr int log_inode = 2;
static constexpr int snapshot_inode = 3;
static constexpr const char* raft_log_folder = "/tmp/raft_log";
static constexpr const char* node_file_subpath = "/node_";

#define RAFT_LOG(fmt, args...)                                                                                   \
    do {                                                                                                         \
        auto now =                                                                                               \
            std::chrono::duration_cast<std::chrono::milliseconds>(                                               \
                std::chrono::system_clock::now().time_since_epoch())                                             \
                .count();                                                                                        \
        char buf[512];                                                                                           \
        sprintf(buf,"[%ld][%s:%d][node %d term %d role %d] " fmt "\n", now, __FILE__, __LINE__, my_id, current_term, role, ##args); \
        static std::mutex raft_log_mutex;                                                                        \
        std::lock_guard<std::mutex> raft_log_lock(raft_log_mutex);                                               \
        std::cerr << buf;                                                                                        \
    } while (0);

public:
    RaftNode (int node_id, std::vector<RaftNodeConfig> node_configs);
    ~RaftNode();

    /* interfaces for test */
    void set_network(std::map<int, bool> &network_availablility);
    void set_reliable(bool flag);
    int get_list_state_log_num();
    int rpc_count();
    std::vector<u8> get_snapshot_direct();

private:
    /* 
     * Start the raft node.
     * Please make sure all of the rpc request handlers have been registered before this method.
     */
    auto start() -> int;

    /*
     * Stop the raft node.
     */
    auto stop() -> int;
    
    /* Returns whether this node is the leader, you should also return the current term. */
    auto is_leader() -> std::tuple<bool, int>;

    /* Checks whether the node is stopped */
    auto is_stopped() -> bool;

    /* 
     * Send a new command to the raft nodes.
     * The returned tuple of the method contains three values:
     * 1. bool:  True if this raft node is the leader that successfully appends the log,
     *      false If this node is not the leader.
     * 2. int: Current term.
     * 3. int: Log index.
     */
    auto new_command(std::vector<u8> cmd_data, int cmd_size) -> std::tuple<bool, int, int>;

    /* Save a snapshot of the state machine and compact the log. */
    auto save_snapshot() -> bool;

    /* Get a snapshot of the state machine */
    auto get_snapshot() -> std::vector<u8>;


    /* Internal RPC handlers */
    auto request_vote(RequestVoteArgs arg) -> RequestVoteReply;
    auto append_entries(RpcAppendEntriesArgs arg) -> AppendEntriesReply;
    auto install_snapshot(InstallSnapshotArgs arg) -> InstallSnapshotReply;

    /* RPC helpers */
    void send_request_vote(int target, RequestVoteArgs arg);
    void handle_request_vote_reply(int target, const RequestVoteArgs arg, const RequestVoteReply reply);

    void send_append_entries(int target, AppendEntriesArgs<Command> arg);
    void handle_append_entries_reply(int target, const AppendEntriesArgs<Command> arg, const AppendEntriesReply reply);

    void send_install_snapshot(int target, InstallSnapshotArgs arg);
    void handle_install_snapshot_reply(int target, const InstallSnapshotArgs arg, const InstallSnapshotReply reply);

    /* background workers */
    void run_background_ping();
    void run_background_election();
    void run_background_commit();
    void run_background_apply();


    /* Data structures */
    bool network_stat;          /* for test */

    std::mutex mtx;                             /* A big lock to protect the whole data structure. */
    std::mutex clients_mtx;                     /* A lock to protect RpcClient pointers */
    std::unique_ptr<ThreadPool> thread_pool;
    std::unique_ptr<RaftLog<Command>> log_storage;     /* To persist the raft log. */
    std::unique_ptr<StateMachine> state;  /*  The state machine that applies the raft log, e.g. a kv store. */

    std::unique_ptr<RpcServer> rpc_server;      /* RPC server to recieve and handle the RPC requests. */
    std::map<int, std::unique_ptr<RpcClient>> rpc_clients_map;  /* RPC clients of all raft nodes including this node. */
    std::vector<std::unique_ptr<std::mutex>> rpc_client_mutexes;  /* Serialize access to each RpcClient (use unique_ptr to avoid non-moveable std::mutex) */
    std::vector<RaftNodeConfig> node_configs;   /* Configuration for all nodes */ 
    int my_id;                                  /* The index of this node in rpc_clients, start from 0. */

    std::atomic_bool stopped;

    RaftRole role;
    int current_term;
    int leader_id;

    std::unique_ptr<std::thread> background_election;
    std::unique_ptr<std::thread> background_ping;
    std::unique_ptr<std::thread> background_commit;
    std::unique_ptr<std::thread> background_apply;

    /* Lab3: Your code here */

    // 所有服务器上的持久化状态（在响应 RPC 之前更新到稳定存储）
    int voted_for;                          // 当前任期投票给了谁（-1 表示未投票）
    std::vector<std::pair<Command, int>> logs;  // 日志条目；每个条目包含命令和接收时的任期号

    // 所有服务器上的易失状态
    int commit_index;                       // 已知已提交的最高日志条目索引（逻辑索引）
    int last_applied;                       // 已应用到状态机的最高日志条目索引（逻辑索引）

    // 领导者上的易失状态（选举后重新初始化）
    std::vector<int> next_index;            // 对于每个服务器，下一个要发送的日志条目索引（逻辑索引）
    std::vector<int> match_index;           // 对于每个服务器，已知已复制的最高日志条目索引（逻辑索引）
    std::vector<std::chrono::time_point<std::chrono::steady_clock>> last_heartbeat_sent; // 每个 follower 最近一次心跳发送时间

    // 选举相关
    std::chrono::time_point<std::chrono::steady_clock> last_received_heartbeat;
    int votes_received;                     // 当前选举中收到的票数
    int current_election_timeout;           // 当前选举超时时间（随机化）
    
    // 用于选举超时的随机数生成器
    std::mt19937 rng;
    
    // Part 4: 快照相关状态
    int snapshot_last_included_index;       // 快照包含的最后日志条目索引
    int snapshot_last_included_term;        // 快照包含的最后日志条目任期
    std::vector<u8> snapshot_data;          // 当前快照数据
    
    // 辅助函数 - 逻辑索引转换
    // 物理索引：logs 向量中的实际索引（0 开始）
    // 逻辑索引：日志的全局索引（1 开始，包含快照）
    int get_last_log_index() const { 
        return snapshot_last_included_index + logs.size(); 
    }
    int get_last_log_term() const { 
        if (logs.empty()) {
            return snapshot_last_included_term;
        }
        return logs.back().second; 
    }
    
    // 从逻辑索引获取物理索引
    int logical_to_physical(int logical_idx) const {
        return logical_idx - snapshot_last_included_index - 1;
    }
    
    // 从物理索引获取逻辑索引
    int physical_to_logical(int physical_idx) const {
        return physical_idx + snapshot_last_included_index + 1;
    }
    
    // 获取指定逻辑索引的日志任期（0 表示无效）
    int get_log_term(int logical_idx) const {
        if (logical_idx <= 0) return 0;
        if (logical_idx == snapshot_last_included_index) return snapshot_last_included_term;
        if (logical_idx < snapshot_last_included_index) return 0;  // 已被快照截断
        int physical_idx = logical_to_physical(logical_idx);
        if (physical_idx < 0 || physical_idx >= static_cast<int>(logs.size())) return 0;
        return logs[physical_idx].second;
    }

    int get_random_election_timeout() {
        std::uniform_int_distribution<int> dist(election_timeout_base, 
            election_timeout_base + election_timeout_range);
        return dist(rng);
    }
    
    // 重置选举定时器并生成新的随机超时时间
    void reset_election_timeout() {
        last_received_heartbeat = std::chrono::steady_clock::now();
        current_election_timeout = get_random_election_timeout();
    }
    
    // 辅助函数：发送心跳给所有 followers
    void send_heartbeats();
    
    // 辅助函数：更新 commit_index（仅 leader）
    void update_commit_index();
};

template <typename StateMachine, typename Command>
RaftNode<StateMachine, Command>::RaftNode(int node_id, std::vector<RaftNodeConfig> configs):
    network_stat(true),
    node_configs(configs),
    my_id(node_id),
    stopped(true),
    role(RaftRole::Follower),
    current_term(0),
    leader_id(-1)
{
    auto my_config = node_configs[my_id];

    /* launch RPC server */
    rpc_server = std::make_unique<RpcServer>(my_config.ip_address, my_config.port);

    /* Register the RPCs. */
    rpc_server->bind(RAFT_RPC_START_NODE, [this]() { return this->start(); });
    rpc_server->bind(RAFT_RPC_STOP_NODE, [this]() { return this->stop(); });
    rpc_server->bind(RAFT_RPC_CHECK_LEADER, [this]() { return this->is_leader(); });
    rpc_server->bind(RAFT_RPC_IS_STOPPED, [this]() { return this->is_stopped(); });
    rpc_server->bind(RAFT_RPC_NEW_COMMEND, [this](std::vector<u8> data, int cmd_size) { return this->new_command(data, cmd_size); });
    rpc_server->bind(RAFT_RPC_SAVE_SNAPSHOT, [this]() { return this->save_snapshot(); });
    rpc_server->bind(RAFT_RPC_GET_SNAPSHOT, [this]() { return this->get_snapshot(); });

    rpc_server->bind(RAFT_RPC_REQUEST_VOTE, [this](RequestVoteArgs arg) { return this->request_vote(arg); });
    rpc_server->bind(RAFT_RPC_APPEND_ENTRY, [this](RpcAppendEntriesArgs arg) { return this->append_entries(arg); });
    rpc_server->bind(RAFT_RPC_INSTALL_SNAPSHOT, [this](InstallSnapshotArgs arg) { return this->install_snapshot(arg); });

   /* Lab3: Your code here */ 
    // 初始化线程池
    thread_pool = std::make_unique<ThreadPool>(thread_pool_size);
    
    // 初始化状态机
    state = std::make_unique<StateMachine>();
    
    // 创建持久化存储目录
    std::string log_dir = raft_log_folder;
    std::string log_file = log_dir + node_file_subpath + std::to_string(my_id) + ".log";
    
    // 确保日志目录存在
    if (!std::filesystem::exists(log_dir)) {
        std::filesystem::create_directories(log_dir);
    }
    
    // 创建 BlockManager 和 RaftLog
    auto bm = std::make_shared<BlockManager>(log_file);
    log_storage = std::make_unique<RaftLog<Command>>(bm);
    
    // 首先初始化快照状态为默认值
    snapshot_last_included_index = 0;
    snapshot_last_included_term = 0;
    snapshot_data.clear();
    
    // 从持久化存储恢复状态
    log_storage->restore_metadata(current_term, voted_for);
    log_storage->restore_logs(logs);
    log_storage->restore_snapshot(snapshot_last_included_index, snapshot_last_included_term, snapshot_data);
    
    // 如果有快照，应用到状态机
    if (!snapshot_data.empty()) {
        state->apply_snapshot(snapshot_data);
    }
    
    // 初始化易失状态 - 使用逻辑索引
    // commit_index 和 last_applied 应从快照的最后索引开始
    commit_index = snapshot_last_included_index;
    last_applied = snapshot_last_included_index;
    
    // 初始化领导者状态
    // 恢复后，next_index 应该初始化为 last_log_index + 1
    int last_log_idx = get_last_log_index();
    next_index.resize(configs.size(), last_log_idx + 1);
    match_index.resize(configs.size(), 0);
    last_heartbeat_sent.resize(configs.size(), std::chrono::steady_clock::now());
    rpc_client_mutexes.resize(configs.size());
    for (size_t i = 0; i < rpc_client_mutexes.size(); i++) {
        rpc_client_mutexes[i] = std::make_unique<std::mutex>();
    }
    
    // 使用节点特定的种子初始化随机数生成器
    rng = std::mt19937(std::random_device{}() + my_id);
    
    // 初始化选举状态，使用随机超时
    votes_received = 0;
    current_election_timeout = get_random_election_timeout();
    last_received_heartbeat = std::chrono::steady_clock::now();

    rpc_server->run(true, configs.size()); 
}

template <typename StateMachine, typename Command>
RaftNode<StateMachine, Command>::~RaftNode()
{
    stop();

    thread_pool.reset();
    rpc_server.reset();
    state.reset();
    log_storage.reset();
}

/******************************************************************

                        RPC Interfaces

*******************************************************************/


template <typename StateMachine, typename Command>
auto RaftNode<StateMachine, Command>::start() -> int
{
    /* Lab3: Your code here
       >> You may refer to test files in order to get a better understanding of these interfaces. */
    
    // 初始化用于与其他节点通信的 RPC 客户端
    {
        std::unique_lock<std::mutex> clients_lock(clients_mtx);
        for (auto &config : node_configs) {
            rpc_clients_map[config.node_id] = std::make_unique<RpcClient>(
                config.ip_address, config.port, true);
        }
    }

    // 重置选举超时，避免启动时立即超时
    reset_election_timeout();

    // 将 stopped 设为 false，允许后台线程运行
    stopped.store(false);
    
    // 启动后台线程
    background_election = std::make_unique<std::thread>(&RaftNode::run_background_election, this);
    background_ping = std::make_unique<std::thread>(&RaftNode::run_background_ping, this);
    background_commit = std::make_unique<std::thread>(&RaftNode::run_background_commit, this);
    background_apply = std::make_unique<std::thread>(&RaftNode::run_background_apply, this);

    return 0;
}

template <typename StateMachine, typename Command>
auto RaftNode<StateMachine, Command>::stop() -> int
{
    /* Lab3: Your code here */
    stopped.store(true);
    
    // 等待后台线程结束
    if (background_election && background_election->joinable()) {
        background_election->join();
    }
    if (background_ping && background_ping->joinable()) {
        background_ping->join();
    }
    if (background_commit && background_commit->joinable()) {
        background_commit->join();
    }
    if (background_apply && background_apply->joinable()) {
        background_apply->join();
    }
    
    return 0;
}

template <typename StateMachine, typename Command>
auto RaftNode<StateMachine, Command>::is_leader() -> std::tuple<bool, int>
{
    /* Lab3: Your code here */
    std::unique_lock<std::mutex> lock(mtx);
    return std::make_tuple(role == RaftRole::Leader, current_term);
}

template <typename StateMachine, typename Command>
auto RaftNode<StateMachine, Command>::is_stopped() -> bool
{
    return stopped.load();
}

template <typename StateMachine, typename Command>
auto RaftNode<StateMachine, Command>::new_command(std::vector<u8> cmd_data, int cmd_size) -> std::tuple<bool, int, int>
{
    /* Lab3: Your code here */
    std::unique_lock<std::mutex> lock(mtx);
    
    // 如果不是领导者，返回 false
    if (role != RaftRole::Leader) {
        return std::make_tuple(false, current_term, -1);
    }
    
    // 将命令追加到领导者的日志
    Command cmd;
    cmd.deserialize(cmd_data, cmd_size);
    logs.push_back(std::make_pair(cmd, current_term));
    
    int log_index = get_last_log_index();
    
    // 更新自己的 matchIndex
    match_index[my_id] = log_index;
    
    // 持久化日志
    log_storage->persist_logs(logs);
    
    RAFT_LOG("领导者收到新命令，日志索引=%d，任期=%d", log_index, current_term);
    
    return std::make_tuple(true, current_term, log_index);
}

template <typename StateMachine, typename Command>
auto RaftNode<StateMachine, Command>::save_snapshot() -> bool
{
    /* Lab3: Your code here */ 
    std::unique_lock<std::mutex> lock(mtx);
    
    // 获取当前状态机快照
    std::vector<u8> new_snapshot = state->snapshot();
    
    // 使用 last_applied 作为快照的最后包含索引
    // 因为 last_applied 是已经应用到状态机的最高日志索引
    int new_last_included_index = last_applied;
    
    // 如果没有应用任何日志，则无需快照
    if (new_last_included_index <= snapshot_last_included_index) {
        return true;  // 已经是最新的快照
    }
    
    // 获取快照最后包含的日志任期
    int new_last_included_term = get_log_term(new_last_included_index);
    
    // 丢弃快照覆盖的日志条目
    // 保留 new_last_included_index 之后的日志
    int physical_discard_end = logical_to_physical(new_last_included_index);
    if (physical_discard_end >= 0 && physical_discard_end < static_cast<int>(logs.size())) {
        logs.erase(logs.begin(), logs.begin() + physical_discard_end + 1);
    } else if (physical_discard_end >= static_cast<int>(logs.size())) {
        logs.clear();
    }
    
    // 更新快照状态
    snapshot_last_included_index = new_last_included_index;
    snapshot_last_included_term = new_last_included_term;
    snapshot_data = new_snapshot;
    
    // 持久化快照和日志
    log_storage->persist_snapshot(snapshot_last_included_index, snapshot_last_included_term, snapshot_data);
    log_storage->persist_logs(logs);
    
    RAFT_LOG("保存快照，last_included_index=%d，last_included_term=%d，剩余日志数=%zu", 
             snapshot_last_included_index, snapshot_last_included_term, logs.size());
    
    return true;
}

template <typename StateMachine, typename Command>
auto RaftNode<StateMachine, Command>::get_snapshot() -> std::vector<u8>
{
    /* Lab3: Your code here */
    std::unique_lock<std::mutex> lock(mtx);
    return state->snapshot();
}

/******************************************************************

                         Internal RPC Related

*******************************************************************/


template <typename StateMachine, typename Command>
auto RaftNode<StateMachine, Command>::request_vote(RequestVoteArgs args) -> RequestVoteReply
{
    /* Lab3: Your code here */
    std::unique_lock<std::mutex> lock(mtx);
    
    RequestVoteReply reply;
    reply.term = current_term;
    reply.vote_granted = false;
    
    // 如果 term < currentTerm，返回 false
    if (args.term < current_term) {
        return reply;
    }
    
    // 如果 RPC 请求的 term > currentTerm：
    // 设置 currentTerm = term，转换为 follower
    if (args.term > current_term) {
        current_term = args.term;
        role = RaftRole::Follower;
        voted_for = -1;
        // 持久化状态变更
        log_storage->persist_metadata(current_term, voted_for);
    }
    
    reply.term = current_term;
    
    // 如果 votedFor 为空或等于 candidateId，且候选人的日志
    // 至少和接收者的日志一样新，则投票给他 (§5.2, §5.4)
    bool log_is_up_to_date = false;
    int my_last_log_term = get_last_log_term();
    int my_last_log_index = get_last_log_index();
    
    // Raft 通过比较日志中最后一个条目的索引和任期号来确定哪个日志更新。
    // 如果日志的最后条目具有不同的任期号，则任期号较大的日志更新。
    // 如果日志以相同的任期号结束，则较长的日志更新。
    if (args.last_log_term > my_last_log_term) {
        log_is_up_to_date = true;
    } else if (args.last_log_term == my_last_log_term && args.last_log_index >= my_last_log_index) {
        log_is_up_to_date = true;
    }
    
    if ((voted_for == -1 || voted_for == args.candidate_id) && log_is_up_to_date) {
        voted_for = args.candidate_id;
        reply.vote_granted = true;
        // 投票时重置选举超时
        reset_election_timeout();
        // 持久化状态变更
        log_storage->persist_metadata(current_term, voted_for);
    }
    
    return reply;
}

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::handle_request_vote_reply(int target, const RequestVoteArgs arg, const RequestVoteReply reply)
{
    /* Lab3: Your code here */
    std::unique_lock<std::mutex> lock(mtx);
    
    // 如果回复的 term > currentTerm，转换为 follower
    if (reply.term > current_term) {
        current_term = reply.term;
        role = RaftRole::Follower;
        voted_for = -1;
        // 持久化状态变更
        log_storage->persist_metadata(current_term, voted_for);
        return;
    }
    
    // 忽略过时的回复（如果我们不再是候选人或 term 已改变）
    if (role != RaftRole::Candidate || arg.term != current_term) {
        return;
    }
    
    if (reply.vote_granted) {
        votes_received++;
        
        // 如果从多数服务器收到票：成为领导者
        int majority = node_configs.size() / 2 + 1;
        if (votes_received >= majority) {
            // 成为领导者
            role = RaftRole::Leader;
            leader_id = my_id;
            
            // 重新初始化领导者的易失状态
            // nextIndex[] 初始化为领导者最后日志索引 + 1
            // matchIndex[] 初始化为 0
            for (size_t i = 0; i < node_configs.size(); i++) {
                next_index[i] = get_last_log_index() + 1;
                match_index[i] = 0;
            }
            
            RAFT_LOG("成为领导者，获得 %d 票", votes_received);

            send_heartbeats();
        }
    }
    
    return;
}

template <typename StateMachine, typename Command>
auto RaftNode<StateMachine, Command>::append_entries(RpcAppendEntriesArgs rpc_arg) -> AppendEntriesReply
{
    /* Lab3: Your code here 
       >> You MAY need helper functions defined in protocol.h. */
    std::unique_lock<std::mutex> lock(mtx);
    
    AppendEntriesArgs<Command> arg = transform_rpc_append_entries_args<Command>(rpc_arg);
    
    AppendEntriesReply reply;
    reply.term = current_term;
    reply.success = false;
    
    // 如果 term < currentTerm，返回 false (§5.1)
    if (arg.term < current_term) {
        return reply;
    }
    
    // 如果 RPC 请求的 term >= currentTerm：更新 currentTerm，转换为 follower (§5.1)
    bool state_changed = false;
    if (arg.term > current_term) {
        current_term = arg.term;
        voted_for = -1;
        state_changed = true;
    }
    
    // 收到当前领导者的 AppendEntries 时转换为 follower
    role = RaftRole::Follower;
    leader_id = arg.leader_id;
    
    // 重置选举超时
    reset_election_timeout();
    
    reply.term = current_term;
    
    // 如果 prevLogIndex 在快照中或之前，需要特殊处理
    if (arg.prev_log_index < snapshot_last_included_index) {
        // prevLogIndex 已被快照截断，需要调整
        // 计算应从 entries 的哪个位置开始
        int skip = snapshot_last_included_index - arg.prev_log_index;
        if (skip >= static_cast<int>(arg.entries.size())) {
            // 所有 entries 都已被快照覆盖，直接返回成功
            if (arg.leader_commit > commit_index) {
                commit_index = std::min(arg.leader_commit, get_last_log_index());
            }
            if (state_changed) {
                log_storage->persist_metadata(current_term, voted_for);
            }
            reply.success = true;
            return reply;
        }
        // 调整 entries 和 entry_terms，跳过已被快照覆盖的条目
        std::vector<Command> new_entries(arg.entries.begin() + skip, arg.entries.end());
        std::vector<int> new_entry_terms;
        if (arg.entry_terms.size() > static_cast<size_t>(skip)) {
            new_entry_terms = std::vector<int>(arg.entry_terms.begin() + skip, arg.entry_terms.end());
        }
        arg.entries = new_entries;
        arg.entry_terms = new_entry_terms;
        arg.prev_log_index = snapshot_last_included_index;
        arg.prev_log_term = snapshot_last_included_term;
    }
    
    // 如果日志在 prevLogIndex 处不包含与 prevLogTerm 匹配的条目，
    // 返回 false (§5.3)
    if (arg.prev_log_index > 0) {
        // 使用逻辑索引检查
        if (arg.prev_log_index > get_last_log_index()) {
            if (state_changed) {
                log_storage->persist_metadata(current_term, voted_for);
            }
            return reply;
        }
        int prev_term = get_log_term(arg.prev_log_index);
        if (prev_term != arg.prev_log_term) {
            if (state_changed) {
                log_storage->persist_metadata(current_term, voted_for);
            }
            return reply;
        }
    }
    
    // 如果现有条目与新条目冲突（相同索引但不同任期号），
    // 删除现有条目及其后续所有条目 (§5.3)
    bool logs_changed = false;
    int log_insert_logical_index = arg.prev_log_index;  // 逻辑索引
    for (size_t i = 0; i < arg.entries.size(); i++) {
        log_insert_logical_index++;
        // 获取此条目的任期号
        int entry_term = (i < arg.entry_terms.size()) ? arg.entry_terms[i] : arg.term;
        
        int physical_idx = logical_to_physical(log_insert_logical_index);
        if (physical_idx >= 0 && physical_idx < static_cast<int>(logs.size())) {
            // 检查冲突
            if (logs[physical_idx].second != entry_term) {
                // 删除此条目及其后续所有条目
                logs.resize(physical_idx);
                logs_changed = true;
            }
        }
        // 追加日志中尚不存在的新条目
        if (log_insert_logical_index > get_last_log_index()) {
            logs.push_back(std::make_pair(arg.entries[i], entry_term));
            logs_changed = true;
        }
    }
    
    // 如果 leaderCommit > commitIndex，设置 commitIndex = min(leaderCommit, 最后新条目索引)
    if (arg.leader_commit > commit_index) {
        commit_index = std::min(arg.leader_commit, get_last_log_index());
    }
    
    // 持久化状态变更
    if (state_changed) {
        log_storage->persist_metadata(current_term, voted_for);
    }
    if (logs_changed) {
        log_storage->persist_logs(logs);
    }
    
    reply.success = true;
    return reply;
}

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::handle_append_entries_reply(int node_id, const AppendEntriesArgs<Command> arg, const AppendEntriesReply reply)
{
    /* Lab3: Your code here */
    std::unique_lock<std::mutex> lock(mtx);
    
    // 如果回复的 term > currentTerm，转换为 follower
    if (reply.term > current_term) {
        current_term = reply.term;
        role = RaftRole::Follower;
        voted_for = -1;
        // 持久化状态变更
        log_storage->persist_metadata(current_term, voted_for);
        return;
    }
    
    // 忽略过时的回复
    if (role != RaftRole::Leader || arg.term != current_term) {
        return;
    }
    
    if (reply.success) {
        // 更新 follower 的 nextIndex 和 matchIndex
        int new_match_index = arg.prev_log_index + arg.entries.size();
        if (new_match_index > match_index[node_id]) {
            match_index[node_id] = new_match_index;
        }
        next_index[node_id] = match_index[node_id] + 1;
        
        // 如果可能，更新 commitIndex
        // 如果存在 N 使得 N > commitIndex，多数 matchIndex[i] >= N，
        // 且 log[N].term == currentTerm：设置 commitIndex = N (§5.3, §5.4)
        update_commit_index();
    } else {
        // 减小 nextIndex 并重试
        // 如果 nextIndex 已经小于等于快照最后索引+1，需要发送快照
        if (next_index[node_id] > snapshot_last_included_index + 1) {
            next_index[node_id]--;
            // 如果减小后仍然小于等于快照最后索引，需要发送快照
            if (next_index[node_id] <= snapshot_last_included_index && snapshot_last_included_index > 0) {
                // 立即发送 InstallSnapshot
                InstallSnapshotArgs snap_args;
                snap_args.term = current_term;
                snap_args.leader_id = my_id;
                snap_args.last_included_index = snapshot_last_included_index;
                snap_args.last_included_term = snapshot_last_included_term;
                snap_args.data = state->snapshot();
                
                thread_pool->enqueue(&RaftNode::send_install_snapshot, this, node_id, snap_args);
            }
        } else if (snapshot_last_included_index > 0) {
            // next_index 已经 <= snapshot_last_included_index + 1，发送快照
            InstallSnapshotArgs snap_args;
            snap_args.term = current_term;
            snap_args.leader_id = my_id;
            snap_args.last_included_index = snapshot_last_included_index;
            snap_args.last_included_term = snapshot_last_included_term;
            snap_args.data = state->snapshot();
            
            thread_pool->enqueue(&RaftNode::send_install_snapshot, this, node_id, snap_args);
        }
    }
    
    return;
}


template <typename StateMachine, typename Command>
auto RaftNode<StateMachine, Command>::install_snapshot(InstallSnapshotArgs args) -> InstallSnapshotReply
{
    /* Lab3: Your code here */
    // 根据 Raft 论文 Figure 13 实现 InstallSnapshot RPC 接收者
    std::unique_lock<std::mutex> lock(mtx);
    
    InstallSnapshotReply reply;
    reply.term = current_term;
    
    // 1. 如果 term < currentTerm，立即返回
    if (args.term < current_term) {
        return reply;
    }
    
    // 如果 RPC 请求的 term > currentTerm：更新 currentTerm，转换为 follower
    bool state_changed = false;
    if (args.term > current_term) {
        current_term = args.term;
        voted_for = -1;
        state_changed = true;
    }
    
    // 收到领导者的 InstallSnapshot 时转换为 follower
    role = RaftRole::Follower;
    leader_id = args.leader_id;
    
    // 重置选举超时
    reset_election_timeout();
    
    reply.term = current_term;
    
    // 如果快照比我们当前的状态还旧，忽略它
    if (args.last_included_index <= snapshot_last_included_index) {
        if (state_changed) {
            log_storage->persist_metadata(current_term, voted_for);
        }
        return reply;
    }
    
    // 6. 如果现有日志条目与快照最后包含的条目具有相同的索引和任期，
    //    保留其后的日志条目并返回
    bool keep_existing_logs = false;
    if (args.last_included_index <= get_last_log_index()) {
        int log_term = get_log_term(args.last_included_index);
        if (log_term == args.last_included_term) {
            // 保留快照之后的日志
            keep_existing_logs = true;
        }
    }
    
    if (keep_existing_logs) {
        // 只丢弃快照覆盖的日志
        int physical_idx = logical_to_physical(args.last_included_index);
        if (physical_idx >= 0 && physical_idx < static_cast<int>(logs.size())) {
            logs.erase(logs.begin(), logs.begin() + physical_idx + 1);
        }
    } else {
        // 7. 丢弃整个日志
        logs.clear();
    }
    
    // 更新快照状态
    snapshot_last_included_index = args.last_included_index;
    snapshot_last_included_term = args.last_included_term;
    snapshot_data = args.data;
    
    // 更新 commit_index 和 last_applied
    if (commit_index < snapshot_last_included_index) {
        commit_index = snapshot_last_included_index;
    }
    if (last_applied < snapshot_last_included_index) {
        last_applied = snapshot_last_included_index;
    }
    
    // 8. 使用快照内容重置状态机
    state->apply_snapshot(snapshot_data);
    
    // 持久化状态变更
    if (state_changed) {
        log_storage->persist_metadata(current_term, voted_for);
    }
    log_storage->persist_snapshot(snapshot_last_included_index, snapshot_last_included_term, snapshot_data);
    log_storage->persist_logs(logs);
    
    RAFT_LOG("安装快照，last_included_index=%d，last_included_term=%d", 
             snapshot_last_included_index, snapshot_last_included_term);
    
    return reply;
}


template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::handle_install_snapshot_reply(int node_id, const InstallSnapshotArgs arg, const InstallSnapshotReply reply)
{
    /* Lab3: Your code here */
    std::unique_lock<std::mutex> lock(mtx);
    
    // 如果回复的 term > currentTerm，转换为 follower
    if (reply.term > current_term) {
        current_term = reply.term;
        role = RaftRole::Follower;
        voted_for = -1;
        log_storage->persist_metadata(current_term, voted_for);
        return;
    }
    
    // 忽略过时的回复
    if (role != RaftRole::Leader || arg.term != current_term) {
        return;
    }
    
    // 快照安装成功，更新 nextIndex 和 matchIndex
    next_index[node_id] = arg.last_included_index + 1;
    if (arg.last_included_index > match_index[node_id]) {
        match_index[node_id] = arg.last_included_index;
    }
    
    update_commit_index();
    return;
}

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::send_request_vote(int target_id, RequestVoteArgs arg)
{
    std::unique_lock<std::mutex> clients_lock(clients_mtx);
    if (rpc_clients_map[target_id] == nullptr) {
        return;
    }

    std::unique_lock<std::mutex> rpc_lock(*rpc_client_mutexes[target_id]);
    auto client = rpc_clients_map[target_id].get();
    clients_lock.unlock();

    auto res = client->call(RAFT_RPC_REQUEST_VOTE, arg);
    rpc_lock.unlock();
    if (res.is_ok()) {
        handle_request_vote_reply(target_id, arg, res.unwrap()->as<RequestVoteReply>());
    } else {
        // RPC fails
    }
}

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::send_append_entries(int target_id, AppendEntriesArgs<Command> arg)
{
    std::unique_lock<std::mutex> clients_lock(clients_mtx);
    if (rpc_clients_map[target_id] == nullptr) {
        return;
    }

    RpcAppendEntriesArgs rpc_arg = transform_append_entries_args(arg);
    auto client = rpc_clients_map[target_id].get();
    std::unique_lock<std::mutex> rpc_lock(*rpc_client_mutexes[target_id]);
    clients_lock.unlock();

    auto res = client->call(RAFT_RPC_APPEND_ENTRY, rpc_arg);
    rpc_lock.unlock();
    if (res.is_ok()) {
        handle_append_entries_reply(target_id, arg, res.unwrap()->as<AppendEntriesReply>());
    } else {
        // RPC fails
    }
}

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::send_install_snapshot(int target_id, InstallSnapshotArgs arg)
{
    std::unique_lock<std::mutex> clients_lock(clients_mtx);
    if (rpc_clients_map[target_id] == nullptr) {
        return;
    }

    std::unique_lock<std::mutex> rpc_lock(*rpc_client_mutexes[target_id]);
    auto client = rpc_clients_map[target_id].get();
    clients_lock.unlock();

    auto res = client->call(RAFT_RPC_INSTALL_SNAPSHOT, arg);
    rpc_lock.unlock();
    if (res.is_ok()) { 
        handle_install_snapshot_reply(target_id, arg, res.unwrap()->as<InstallSnapshotReply>());
    } else {
        // RPC fails
    }
}


/******************************************************************

                        Background Workers

*******************************************************************/

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::run_background_election() {
    // 周期性检查领导者存活状态。

    // 为 follower 和 candidate 工作。

    /* Uncomment following code when you finish */
    while (true) {
        {
            if (is_stopped()) {
                return;
            }
            /* Lab3: Your code here */
            
            std::unique_lock<std::mutex> lock(mtx);
            
            // 只有 follower 和 candidate 需要检查选举超时
            if (role == RaftRole::Leader) {
                lock.unlock();
                std::this_thread::sleep_for(std::chrono::milliseconds(run_background_ping_sleep));
                continue;
            }
            
            // 检查选举超时是否已经过
            auto now = std::chrono::steady_clock::now();
            auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                now - last_received_heartbeat).count();
            
            if (elapsed >= current_election_timeout) {
                // 开始选举
                // 增加 currentTerm
                current_term++;
                // 转换为 candidate
                role = RaftRole::Candidate;
                // 给自己投票
                voted_for = my_id;
                votes_received = 1;
                // 用新的随机超时重置选举定时器
                reset_election_timeout();
                
                // 持久化状态变更
                log_storage->persist_metadata(current_term, voted_for);
                
                RAFT_LOG("开始任期 %d 的选举", current_term);
                
                // 发送 RequestVote RPC 给所有其他服务器
                RequestVoteArgs args;
                args.term = current_term;
                args.candidate_id = my_id;
                args.last_log_index = get_last_log_index();
                args.last_log_term = get_last_log_term();
                
                lock.unlock();
                
                for (size_t i = 0; i < node_configs.size(); i++) {
                    if (static_cast<int>(i) != my_id) {
                        thread_pool->enqueue(&RaftNode::send_request_vote, this, i, args);
                    }
                }
            } else {
                lock.unlock();
            }
            
            std::this_thread::sleep_for(std::chrono::milliseconds(run_background_election_sleep));
        }
    }
    return;
}

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::run_background_commit() {
    // 周期性发送日志给 follower。

    // 只为 leader 工作。

    /* Uncomment following code when you finish */
    while (true) {
        {
            if (is_stopped()) {
                return;
            }
            /* Lab3: Your code here */
            
            std::unique_lock<std::mutex> lock(mtx);
            
            // 只有 leader 发送日志复制
            if (role != RaftRole::Leader) {
                lock.unlock();
                std::this_thread::sleep_for(std::chrono::milliseconds(run_background_commit_sleep));
                continue;
            }
            
            // 尝试更新 commit_index
            update_commit_index();
            
            // 对每个 follower，如果有待发送的日志条目，发送 AppendEntries 或 InstallSnapshot
            for (size_t i = 0; i < node_configs.size(); i++) {
                if (static_cast<int>(i) == my_id) continue;
                
                // 检查是否需要发送快照
                // 如果 nextIndex[i] <= snapshot_last_included_index，说明需要发送的日志已被截断
                if (next_index[i] <= snapshot_last_included_index && snapshot_last_included_index > 0) {
                    // 发送快照
                    InstallSnapshotArgs args;
                    args.term = current_term;
                    args.leader_id = my_id;
                    args.last_included_index = snapshot_last_included_index;
                    args.last_included_term = snapshot_last_included_term;
                    args.data = snapshot_data;
                    
                    thread_pool->enqueue(&RaftNode::send_install_snapshot, this, i, args);
                    continue;
                }
                
                // 如果有待复制的日志条目
                if (next_index[i] <= get_last_log_index()) {
                    AppendEntriesArgs<Command> args;
                    args.term = current_term;
                    args.leader_id = my_id;
                    args.prev_log_index = next_index[i] - 1;
                    args.prev_log_term = get_log_term(args.prev_log_index);
                    
                    // 获取要发送给此 follower 的日志条目及其任期号（使用逻辑索引）
                    args.entries.clear();
                    args.entry_terms.clear();
                    for (int j = next_index[i]; j <= get_last_log_index(); j++) {
                        int physical_idx = logical_to_physical(j);
                        if (physical_idx >= 0 && physical_idx < static_cast<int>(logs.size())) {
                            args.entries.push_back(logs[physical_idx].first);
                            args.entry_terms.push_back(logs[physical_idx].second);
                        }
                    }
                    
                    args.leader_commit = commit_index;
                    
                    thread_pool->enqueue(&RaftNode::send_append_entries, this, i, args);
                }
            }
            
            lock.unlock();
            std::this_thread::sleep_for(std::chrono::milliseconds(run_background_commit_sleep));
        }
    }

    return;
}

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::run_background_apply() {
    // 周期性将已提交的日志应用到状态机。

    // 为所有节点工作。

    /* Uncomment following code when you finish */
    while (true) {
        {
            if (is_stopped()) {
                return;
            }
            /* Lab3: Your code here */
            
            std::unique_lock<std::mutex> lock(mtx);
            
            // 如果 commitIndex > lastApplied：增加 lastApplied，将 log[lastApplied] 应用到状态机
            while (commit_index > last_applied) {
                last_applied++;
                // 使用逻辑索引获取物理索引
                int physical_idx = logical_to_physical(last_applied);
                if (physical_idx >= 0 && physical_idx < static_cast<int>(logs.size())) {
                    Command cmd = logs[physical_idx].first;
                    lock.unlock();
                    state->apply_log(cmd);
                    lock.lock();
                }
            }
            
            lock.unlock();
            std::this_thread::sleep_for(std::chrono::milliseconds(run_background_apply_sleep));
        }
    }

    return;
}

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::run_background_ping() {
    // 周期性发送 append_entries RPC 给 follower（包含日志条目）。

    // 只为 leader 工作。

    /* Uncomment following code when you finish */
    while (true) {
        {
            if (is_stopped()) {
                return;
            }
            /* Lab3: Your code here */
            
            std::unique_lock<std::mutex> lock(mtx);
            
            // 只有 leader 发送心跳
            if (role != RaftRole::Leader) {
                lock.unlock();
                std::this_thread::sleep_for(std::chrono::milliseconds(run_background_ping_sleep));
                continue;
            }

            // 使用轻量级心跳保持领导地位
            send_heartbeats();

            lock.unlock();
            std::this_thread::sleep_for(std::chrono::milliseconds(run_background_ping_sleep));
        }
    }

    return;
}

/* 辅助函数：发送心跳给所有 followers */
template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::send_heartbeats()
{
    // 只在持有锁时调用
    auto now = std::chrono::steady_clock::now();
    for (size_t i = 0; i < node_configs.size(); i++) {
        if (static_cast<int>(i) == my_id) continue;

        // 检查是否需要发送快照（即便只是在心跳阶段）
        if (next_index[i] <= snapshot_last_included_index && snapshot_last_included_index > 0) {
            InstallSnapshotArgs args;
            args.term = current_term;
            args.leader_id = my_id;
            args.last_included_index = snapshot_last_included_index;
            args.last_included_term = snapshot_last_included_term;
            args.data = snapshot_data;
            
            thread_pool->enqueue(&RaftNode::send_install_snapshot, this, i, args);
            last_heartbeat_sent[i] = now;
            continue;
        }
        
        auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
            now - last_heartbeat_sent[i]).count();
        if (elapsed < heartbeat_min_interval_ms) {
            continue;
        }
        last_heartbeat_sent[i] = now;

        // 发送空的 AppendEntries 作为心跳，避免重复发送完整日志
        AppendEntriesArgs<Command> args;
        args.term = current_term;
        args.leader_id = my_id;
        args.prev_log_index = next_index[i] - 1;
        args.prev_log_term = get_log_term(args.prev_log_index);
        args.entries.clear();
        args.entry_terms.clear();
        args.leader_commit = commit_index;
        
        thread_pool->enqueue(&RaftNode::send_append_entries, this, i, args);
    }
}

/* 辅助函数：更新 commit_index（仅 leader） */
template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::update_commit_index()
{
    // 只在持有锁时调用
    // 如果存在 N 使得 N > commitIndex，多数 matchIndex[i] >= N，
    // 且 log[N].term == currentTerm：设置 commitIndex = N (§5.3, §5.4)
    for (int n = get_last_log_index(); n > commit_index; n--) {
        int log_term = get_log_term(n);
        if (log_term == current_term) {
            int count = 1; // 计算自己
            for (size_t i = 0; i < node_configs.size(); i++) {
                if (static_cast<int>(i) != my_id && match_index[i] >= n) {
                    count++;
                }
            }
            if (count > static_cast<int>(node_configs.size()) / 2) {
                commit_index = n;
                break;
            }
        }
    }
}

/******************************************************************

                          Test Functions (must not edit)

*******************************************************************/

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::set_network(std::map<int, bool> &network_availability)
{
    std::unique_lock<std::mutex> clients_lock(clients_mtx);

    /* turn off network */
    if (!network_availability[my_id]) {
        for (auto &&client: rpc_clients_map) {
            int node_id = client.first;
                if (rpc_client_mutexes[node_id]) {
                    std::unique_lock<std::mutex> rpc_lock(*rpc_client_mutexes[node_id]);
                    if (client.second != nullptr)
                        client.second.reset();
                } else {
                    if (client.second != nullptr)
                        client.second.reset();
                }
            if (client.second != nullptr)
                client.second.reset();
        }

        return;
    }

    for (auto node_network: network_availability) {
        int node_id = node_network.first;
        bool node_status = node_network.second;

        std::unique_lock<std::mutex> rpc_lock(*rpc_client_mutexes[node_id]);

        if (node_status && rpc_clients_map[node_id] == nullptr) {
            RaftNodeConfig target_config;
            for (auto config: node_configs) {
                if (config.node_id == node_id) 
                    target_config = config;
            }

            rpc_clients_map[node_id] = std::make_unique<RpcClient>(target_config.ip_address, target_config.port, true);
        }

        if (!node_status && rpc_clients_map[node_id] != nullptr) {
            rpc_clients_map[node_id].reset();
        }
    }
}

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::set_reliable(bool flag)
{
    std::unique_lock<std::mutex> clients_lock(clients_mtx);
    for (auto &&client: rpc_clients_map) {
        if (client.second) {
            client.second->set_reliable(flag);
        }
    }
}

template <typename StateMachine, typename Command>
int RaftNode<StateMachine, Command>::get_list_state_log_num()
{
    /* only applied to ListStateMachine*/
    std::unique_lock<std::mutex> lock(mtx);

    return state->num_append_logs;
}

template <typename StateMachine, typename Command>
int RaftNode<StateMachine, Command>::rpc_count()
{
    int sum = -2;
    std::unique_lock<std::mutex> clients_lock(clients_mtx);

    for (auto &&client: rpc_clients_map) {
        if (client.second) {
            sum += client.second->count();
        }
    }
    
    return sum;
}

template <typename StateMachine, typename Command>
std::vector<u8> RaftNode<StateMachine, Command>::get_snapshot_direct()
{
    if (is_stopped()) {
        return std::vector<u8>();
    }

    std::unique_lock<std::mutex> lock(mtx);

    return state->snapshot(); 
}

}