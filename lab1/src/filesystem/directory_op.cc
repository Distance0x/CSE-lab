#include <algorithm>
#include <sstream>

#include "filesystem/directory_op.h"

namespace chfs {

/**
 * Some helper functions
 */
auto string_to_inode_id(std::string &data) -> inode_id_t {
  std::stringstream ss(data);
  inode_id_t inode;
  ss >> inode;
  return inode;
}

auto inode_id_to_string(inode_id_t id) -> std::string {
  std::stringstream ss;
  ss << id;
  return ss.str();
}

// {Your code here}
auto dir_list_to_string(const std::list<DirectoryEntry> &entries)
    -> std::string {
  std::ostringstream oss;
  usize cnt = 0;
  for (const auto &entry : entries) {
    oss << entry.name << ':' << entry.id;
    if (cnt < entries.size() - 1) {
      oss << '/';
    }
    cnt += 1;
  }
  return oss.str();
}

// {Your code here}
auto append_to_directory(std::string src, std::string filename, inode_id_t id)
    -> std::string {

  // TODO: Implement this function.
  //       Append the new directory entry to `src`.
  if (!src.empty()) {
    src.push_back('/');
  }
  src.append(filename);
  src.push_back(':');
  src.append(inode_id_to_string(id));
  
  return src;
}

// {Your code here}
void parse_directory(std::string &src, std::list<DirectoryEntry> &list) {

  // TODO: Implement this function.
  list.clear();
  if (src.empty()) return;

  size_t start = 0;
  while (start < src.size()) {
    size_t sep_pos = src.find(':', start);
    if (sep_pos == std::string::npos) break;
    std::string name = src.substr(start, sep_pos - start);
    start = sep_pos + 1;

    size_t end_pos = src.find('/', start);
    std::string id_str;
    if (end_pos == std::string::npos) {
      id_str = src.substr(start);
      start = src.size();
    } else {
      id_str = src.substr(start, end_pos - start);
      start = end_pos + 1;
    }

    inode_id_t id = string_to_inode_id(id_str);
    list.push_back(DirectoryEntry{name, id});
  }

}

// {Your code here}
auto rm_from_directory(std::string src, std::string filename) -> std::string {

  auto res = std::string("");

  // TODO: Implement this function.
  //       Remove the directory entry from `src`.
  // UNIMPLEMENTED();
  std::list<DirectoryEntry> list;
  parse_directory(src, list);

  for (auto it = list.begin(); it != list.end(); ++it) {
    if (it->name == filename) {
      list.erase(it);
      break; // 只移除第一个匹配项
    }
  }
  res = dir_list_to_string(list);

  return res;
}

/**
 * { Your implementation here }
 */
auto read_directory(FileOperation *fs, inode_id_t id,
                    std::list<DirectoryEntry> &list) -> ChfsNullResult {
  
  // TODO: Implement this function.
  // UNIMPLEMENTED();
  auto res = fs->read_file(id);
  if (res.is_err()) {
    return ChfsNullResult(res.unwrap_error());
  }
  auto content = res.unwrap();
  std::string input(content.begin(), content.end());
  parse_directory(input, list);

  return KNullOk;
}

// {Your code here}
// 在父目录 id 下查找条目 name，返回对应的 inode id；找不到返回 ErrorType::NotExist。
auto FileOperation::lookup(inode_id_t id, const char *name)
    -> ChfsResult<inode_id_t> {
  std::list<DirectoryEntry> list;

  // TODO: Implement this function.
  // UNIMPLEMENTED();
  auto rd = read_directory(this, id, list);
  if (rd.is_err()) {
    return ChfsResult<inode_id_t>(rd.unwrap_error());
  }
  std::string target(name);
  for (const auto &e : list) {
    if (e.name == target) {
      return ChfsResult<inode_id_t>(e.id);
    }
  }
  return ChfsResult<inode_id_t>(ErrorType::NotExist);
}

// {Your code here}
// 在id下创建一个文件或目录，并将新条目写入父目录内容。
auto FileOperation::mk_helper(inode_id_t id, const char *name, InodeType type)
    -> ChfsResult<inode_id_t> {

  // TODO:
  // 1. Check if `name` already exists in the parent.
  //    If already exist, return ErrorType::AlreadyExist.
  // 2. Create the new inode.
  // 3. Append the new entry to the parent directory.
  // UNIMPLEMENTED();

  // 1.检查重名
  std::list<DirectoryEntry> list;
  auto rd = read_directory(this, id, list);
  if (rd.is_err()) {
    return ChfsResult<inode_id_t>(rd.unwrap_error());
  }
  std::string sname(name);
  for (const auto &e : list) {
    if (e.name == sname) {
      return ChfsResult<inode_id_t>(ErrorType::AlreadyExist);
    }
  }

  // 2.创建新 inode
  auto alloc = alloc_inode(type);
  if (alloc.is_err()) {
    return ChfsResult<inode_id_t>(alloc.unwrap_error());
  }
  auto child = alloc.unwrap();

  // 3.读取父目录内容为字符串，追加新条目并写回
  auto parent_read = read_file(id);
  if (parent_read.is_err()) {
    // 回滚释放新建 inode
    remove_file(child);
    return ChfsResult<inode_id_t>(parent_read.unwrap_error());
  }
  auto parent_vec = parent_read.unwrap();
  std::string parent_str(parent_vec.begin(), parent_vec.end());
  std::string updated = append_to_directory(parent_str, sname, child);
  std::vector<u8> buf(updated.begin(), updated.end());

  auto wr = write_file(id, buf);
  if (wr.is_err()) {
    // 回滚释放新建 inode，避免泄漏
    remove_file(child);
    return ChfsResult<inode_id_t>(wr.unwrap_error());
  }

  // return ChfsResult<inode_id_t>(static_cast<inode_id_t>(0));
  return ChfsResult<inode_id_t>(child);
}

// {Your code here}
// 在父目录parent中删除名为name的文件或目录,并释放其数据块。
auto FileOperation::unlink(inode_id_t parent, const char *name)
    -> ChfsNullResult {

  // TODO: 
  // 1. Remove the file, you can use the function `remove_file`
  // 2. Remove the entry from the directory.
  // UNIMPLEMENTED();
  // 1) 读取父目录内容并解析
  auto parent_content_res = this->read_file(parent);
  if (parent_content_res.is_err()) {
    return ChfsNullResult(parent_content_res.unwrap_error());
  }
  auto parent_vec = parent_content_res.unwrap();
  std::string content(parent_vec.begin(), parent_vec.end());
  std::list<DirectoryEntry> list;
  parse_directory(content, list);

  // 2) 查找目标
  std::string sname(name);
  auto it = std::find_if(list.begin(), list.end(),
                         [&](const DirectoryEntry &e) { return e.name == sname; });
  if (it == list.end()) {
    return ChfsNullResult(ErrorType::NotExist);
  }
  inode_id_t victim = it->id;

  // 3) 若是目录，需保证为空
  auto type_res = gettype(victim);
  if (type_res.is_err()) {
    return ChfsNullResult(type_res.unwrap_error());
  }
  if (type_res.unwrap() == InodeType::Directory) {
    std::list<DirectoryEntry> sub;
    auto rd = read_directory(this, victim, sub);
    if (rd.is_err()) {
      return ChfsNullResult(rd.unwrap_error());
    }
    if (!sub.empty()) {
      return ChfsNullResult(ErrorType::NotEmpty);
    }
  }

  // 4) 释放目标文件/目录
  auto rem = remove_file(victim);
  if (rem.is_err()) {
    return rem;
  }

  // 5) 从父目录内容移除条目并写回
  std::string updated = rm_from_directory(content, sname);
  std::vector<u8> buf(updated.begin(), updated.end());
  auto wr = write_file(parent, buf);
  if (wr.is_err()) {
    return ChfsNullResult(wr.unwrap_error());
  }

  
  return KNullOk;
}

} // namespace chfs
