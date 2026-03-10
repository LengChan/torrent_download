# 迁移到Go下载服务的说明

本文档说明Rails应用如何与Go下载服务集成，以及已移除的P2P下载逻辑。

## 架构变更

### 之前（Ruby P2P实现）
- Rails应用通过`DownloadManagerJob`直接启动Ruby P2P客户端
- P2P客户端在Rails进程中运行，通过回调更新数据库
- 需要管理客户端生命周期和线程安全

### 现在（Go服务实现）
- Rails应用只负责创建和管理下载任务记录
- Go服务独立运行，自动轮询数据库中的`queued`状态任务
- Go服务负责所有下载逻辑和进度更新

## 已移除的代码

### 1. DownloadManagerJob简化
- **移除**: P2P客户端创建和启动逻辑
- **移除**: 客户端生命周期管理（`@@active_clients`等）
- **移除**: 回调函数处理（进度更新、完成、错误等）
- **保留**: 简单的状态管理方法（`start_download`和`stop_download`）

### 2. 控制器变更
- **移除**: 创建任务后自动调用`DownloadManagerJob.perform_later`
- **简化**: `pause`和`resume`方法现在只更新数据库状态
- **更新**: `open_file`方法支持相对路径处理

## 工作流程

### 创建下载任务

1. **用户上传torrent文件或输入磁力链接**
2. **Rails控制器解析并创建`DownloadTask`记录**
   - 状态设置为`queued`
   - 保存torrent文件路径或磁力链接
   - 提取info_hash、trackers等信息
3. **Go服务自动检测**
   - 每5秒轮询一次数据库
   - 发现`queued`状态的任务
   - 自动开始下载

### 暂停/恢复任务

1. **暂停**: 用户点击暂停按钮
   - Rails更新任务状态为`stopped`
   - Go服务检测到状态变化，停止下载

2. **恢复**: 用户点击继续按钮
   - Rails更新任务状态为`queued`
   - Go服务检测到`queued`状态，重新开始下载

### 进度更新

- Go服务每2秒更新一次数据库中的进度信息
- Rails应用通过Web界面实时显示进度

## 数据库字段

Go服务会自动更新以下字段：

- `status`: 任务状态
- `progress`: 下载进度（0-100）
- `downloaded_bytes`: 已下载字节数
- `total_bytes`: 总字节数
- `download_speed`: 下载速度（字节/秒）
- `upload_speed`: 上传速度（字节/秒）
- `num_peers`: 连接的peer数量
- `file_path`: 下载完成后的文件路径
- `error_message`: 错误信息（如果有）

## 保留的功能

以下功能仍然保留在Rails应用中：

1. **TorrentParser**: 用于解析torrent文件，提取info_hash等信息
2. **磁力链接解析**: 用于从磁力链接提取info_hash和trackers
3. **任务管理**: 创建、查看、删除下载任务
4. **文件下载**: 下载完成后通过Web界面下载文件

## 启动Go服务

确保Go下载服务正在运行：

```bash
cd app/torrent-client
go run main.go
```

或编译后运行：

```bash
cd app/torrent-client
go build -o torrent-client main.go
./torrent-client
```

## 注意事项

1. **确保Go服务运行**: 如果Go服务未运行，任务将保持在`queued`状态
2. **数据库连接**: Go服务需要能够访问MySQL数据库
3. **文件路径**: Go服务保存的文件路径可能是相对路径，Rails应用会自动处理
4. **并发处理**: Go服务支持多任务并发下载

## 故障排除

### 任务一直处于queued状态
- 检查Go服务是否运行
- 检查Go服务日志
- 检查数据库连接配置

### 进度不更新
- 检查Go服务是否正常运行
- 检查数据库连接
- 查看Go服务日志

### 文件无法下载
- 检查`file_path`字段是否正确
- 检查文件是否确实存在
- 检查文件权限

## 未来改进

可以考虑的改进：

1. **API通信**: 使用HTTP API替代数据库轮询
2. **WebSocket**: 实时推送进度更新
3. **任务队列**: 使用Redis等队列系统管理任务
4. **监控**: 添加健康检查和监控端点

