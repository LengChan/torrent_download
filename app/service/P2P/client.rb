# app/service/p2p/client.rb
require 'socket'
require 'openssl'
require 'bencode'
require 'logger'
require 'pathname'
require 'securerandom'
require 'set'
require 'ipaddr'

# Load all P2P components
require_relative 'metadata'
require_relative 'peer_connection'
require_relative 'piece_manager'
require_relative 'tracker_client'
require_relative 'dht/node'

module P2P
  class Client
    attr_reader :info_hash, :peer_id, :trackers, :download_directory, :port
    attr_reader :metadata, :piece_manager, :peer_manager, :dht_node
    attr_reader :logger, :info_hash_bytes, :callbacks

    # 回调函数
    # :on_metadata, :on_progress, :on_complete, :on_error,
    # :on_peer_connected, :on_peer_disconnected, :on_log

    MAX_PEERS = 50 # 最大连接的peer数量

    def initialize(options)
      @info_hash_hex = options[:info_hash].downcase
      @info_hash_bytes = [@info_hash_hex].pack('H*')
      @trackers = options[:trackers] || []
      @download_directory = Pathname.new(options[:download_directory])
      @callbacks = options
      @port = options[:listening_port] || 6881

      @logger = Logger.new(STDOUT)
      @logger.level = Logger::INFO
      log(:info, "P2P客户端初始化，InfoHash: #{@info_hash_hex}")

      @peer_id = "-RB0002-" + SecureRandom.alphanumeric(12)
      log(:info, "Peer ID: #{@peer_id}")

      @metadata = nil
      @piece_manager = nil
      @peer_manager = PeerManager.new(self)

      # 初始化DHT节点
      @dht_node = P2P::DHT::Node.new(port: @port, node_id: generate_node_id_from_peer_id(@peer_id))
      @dht_node.on_get_peers_response = lambda do |info_hash, peers_info|
        if info_hash == @info_hash_bytes
          log(:info, "[DHT] 收到针对 #{@info_hash_hex} 的 peers: #{peers_info.count} 个")
          peers_info.each { |peer_addr| @peer_manager.add_potential_peer(peer_addr) }
        end
      end

      @running = false
      @main_thread = nil
      @metadata_fetched_event = Thread::ConditionVariable.new
      @mutex = Thread::Mutex.new
      @temp_last_total_downloaded = 0
      @temp_last_total_uploaded = 0
    end

    def generate_node_id_from_peer_id(peer_id)
      # 通常DHT Node ID不需要和Peer ID严格一致，但可以基于它生成
      # DHT Node ID也应该是20字节
      OpenSSL::Digest::SHA1.digest(peer_id)[0,20]
    end

    def log(level, message)
      @logger.send(level, message)
      @callbacks[:on_log]&.call(level, message)
    end

    def start!
      return if @running
      @running = true
      log(:info, "P2P客户端启动中...")
      @callbacks[:on_progress]&.call(downloaded_bytes: 0, total_bytes: 0, download_speed: 0, upload_speed: 0, num_peers: 0)

      @main_thread = Thread.new do
        run_download_cycle
      rescue StandardError => e
        log(:error, "P2P客户端主线程错误: #{e.message}\n#{e.backtrace.join("\n")}")
        @callbacks[:on_error]&.call("P2P Client Error: #{e.message}")
        @running = false
      ensure
        stop_internal # 确保资源被清理
      end

      # 启动DHT节点
      begin
        @dht_node.start
        log(:info, "DHT节点启动成功")
      rescue => e
        log(:error, "DHT节点启动失败: #{e.message}")
        # DHT失败不应阻止整个客户端启动
      end
      
      # 允许DHT节点一些时间来启动并加入网络
      Thread.new do
        sleep 5 # 等待DHT初始化
        begin
          @dht_node.find_peers(@info_hash_bytes) if @running # 如果没有元数据，DHT是获取初始peer的主要途径
        rescue => e
          log(:warn, "DHT peer查找失败: #{e.message}")
        end
      end
    end

    def run_download_cycle
      # 1. 获取元数据 (如果只有 info_hash)
      #    元数据交换 (ut_metadata, BEP 9)
      #    或者从 .torrent 文件URL获取 (如果磁力链接包含 `xs` 参数)
      unless fetch_metadata
        log(:error, "获取元数据失败。无法继续下载。")
        @callbacks[:on_error]&.call("获取元数据失败")
        return
      end
      log(:info, "元数据获取成功: #{@metadata.name}, 总大小: #{@metadata.total_size}字节")
      @callbacks[:on_metadata]&.call(@metadata)

      # 2. 初始化 PieceManager
      @piece_manager = P2P::PieceManager.new(@metadata, @download_directory, @logger)
      log(:info, "PieceManager 初始化完成，总计 #{@metadata.num_pieces} 个数据块。")

      # 3. 启动 Tracker 客户端和 Peer 发现
      @tracker_clients = @trackers.map { |url| P2P::TrackerClient.new(url, self) }
      @tracker_clients.each(&:start_announcing) # 定期向tracker announce

      # 4. 主下载循环
      download_loop
    end

    def stop!
      log(:info, "P2P客户端正在停止...")
      @running = false
      @dht_node.stop
      @tracker_clients.each(&:stop_announcing) if @tracker_clients
      @main_thread&.wakeup # 如果在等待条件变量，唤醒它
      @main_thread&.join(10) # 等待主线程结束，超时10秒
      @main_thread&.kill if @main_thread&.alive? # 如果依然存活，则强制终止

      stop_internal
      log(:info, "P2P客户端已停止。")
    end

    private

    def stop_internal
      @peer_manager.disconnect_all_peers
      # 其他清理工作
    end

    def fetch_metadata
      # 如果磁力链接包含 `dn` (display name) 且没有其他方式获取元数据，这可能就是文件名
      # 如果磁力链接有 `xs` (exact source) 指向 .torrent 文件URL，可以尝试下载并解析
      # 主要方式：通过 DHT 和 Peer Exchange (PEX) 获取 peers，然后使用 ut_metadata 扩展 (BEP 9)
      log(:info, "开始获取元数据...")

      # 尝试通过DHT获取初始peers
      begin
        @dht_node.find_peers(@info_hash_bytes)
      rescue => e
        log(:warn, "DHT peer查找失败: #{e.message}")
      end

      # 等待元数据被获取，或者超时
      # PeerManager 会在连接到peer后尝试进行元数据交换
      # 当 PeerConnection 成功获取元数据后，它会回调 client.set_metadata
      timeout_seconds = 120 # 2分钟元数据获取超时
      start_time = Time.now
      @mutex.synchronize do
        while @metadata.nil? && @running
          remaining_time = timeout_seconds - (Time.now - start_time)
          break if remaining_time <= 0
          log(:debug, "等待元数据... 剩余 #{remaining_time.to_i}s")
          @metadata_fetched_event.wait(@mutex, remaining_time) # 等待 set_metadata 被调用
        end
      end

      if @metadata.nil?
        log(:error, "元数据获取超时，无法继续下载")
        return false
      end

      return true
    end

    public # 公开给 PeerConnection 调用
    def set_metadata(torrent_data_bencoded)
      begin
        # torrent_data_bencoded 是 .torrent 文件中 "info" 字典的 bencode 编码数据
        # 需要先 bdecode 它
        info_dict = BEncode.load(torrent_data_bencoded)

        # 校验 info_hash 是否匹配
        calculated_info_hash = OpenSSL::Digest::SHA1.digest(torrent_data_bencoded)
        if calculated_info_hash == @info_hash_bytes
          @mutex.synchronize do
            unless @metadata # 防止重复设置
              @metadata = P2P::Metadata.from_info_dict(info_dict, @info_hash_hex)
              log(:info, "元数据已通过BEP9设置: #{@metadata.name}")
              @metadata_fetched_event.signal # 通知主线程元数据已获取
            end
          end
        else
          log(:warn, "收到的元数据info_hash不匹配！丢弃。")
        end
      rescue BEncode::DecodeError => e
        log(:error, "解析收到的元数据失败: #{e.message}")
      rescue StandardError => e
        log(:error, "设置元数据时发生错误: #{e.message}")
      end
    end

    private

    def download_loop
      log(:info, "进入主下载/上传循环...")
      last_progress_update_time = Time.now
      bytes_downloaded_since_last_update = 0
      bytes_uploaded_since_last_update = 0

      begin
        while @running && @piece_manager && !@piece_manager.all_pieces_downloaded?
          current_time = Time.now

          # Peer 管理 (连接新的, 断开不活跃的)
          begin
            @peer_manager.manage_connections
          rescue => e
            log(:error, "Peer管理错误: #{e.message}")
          end

          # 请求数据块逻辑 (由 PeerConnection 和 PieceManager 协同完成)
          # PieceManager 决定需要哪些块 (例如，最稀有优先)
          # PeerManager 分配任务给合适的 PeerConnection
          begin
            needed_pieces = @piece_manager.needed_pieces_sorted_by_rarity(@peer_manager.all_peer_bitfields)
            @peer_manager.request_needed_pieces(needed_pieces)
          rescue => e
            log(:error, "数据块请求错误: #{e.message}")
          end

          # 上传逻辑 (由 PeerConnection 处理)
          # 根据Choke算法决定向哪些peer上传

          # 更新进度 (例如每秒一次)
          if current_time - last_progress_update_time >= 1.0
            begin
              download_speed_bps = (bytes_downloaded_since_last_update * 8) / (current_time - last_progress_update_time)
              upload_speed_bps = (bytes_uploaded_since_last_update * 8) / (current_time - last_progress_update_time)

              # 重置计数器
              # 注意: bytes_downloaded_since_last_update 等应该由 PieceManager 或 PeerConnection 回调更新
              # 这里只是一个示意
              # 正确的做法是 PieceManager 在 piece 完成时累加，PeerConnection 在发送数据时累加
              # Client 从它们那里获取当前的累计值和瞬时速度
              current_downloaded = @piece_manager.bytes_completed
              current_uploaded = @peer_manager.total_bytes_uploaded # PeerManager需要追踪总上传

              # 以下的 downloaded_this_interval 和 uploaded_this_interval 需要从 PieceManager 和 PeerManager 获取差值
              # 此处简化为模拟
              downloaded_this_interval = @piece_manager.bytes_completed - @temp_last_total_downloaded # @temp_last_total_downloaded 需要被维护
              uploaded_this_interval = @peer_manager.total_bytes_uploaded - @temp_last_total_uploaded # @temp_last_total_uploaded 需要被维护

              @callbacks[:on_progress]&.call(
                downloaded_bytes: current_downloaded,
                total_bytes: @metadata.total_size,
                download_speed: @peer_manager.current_download_speed, # PeerManager 计算总下载速度
                upload_speed: @peer_manager.current_upload_speed,   # PeerManager 计算总上传速度
                num_peers: @peer_manager.active_connections_count
              )
              # 更新用于计算速度的临时变量
              @temp_last_total_downloaded = current_downloaded
              @temp_last_total_uploaded = current_uploaded
              last_progress_update_time = current_time
            rescue => e
              log(:error, "进度更新错误: #{e.message}")
            end
          end

          sleep 0.1 # 短暂休眠，避免CPU空转，让其他线程有机会执行
        end

        if @piece_manager&.all_pieces_downloaded?
          log(:info, "所有数据块下载完成！")
          begin
            final_file_path = @piece_manager.assemble_files # 组装文件
            log(:info, "文件组装完成: #{final_file_path}")
            @callbacks[:on_complete]&.call(final_file_path)
            # 下载完成后可以进入做种模式
            enter_seeding_mode
          rescue => e
            log(:error, "文件组装失败: #{e.message}")
            @callbacks[:on_error]&.call("文件组装失败: #{e.message}")
          end
        elsif !@running
          log(:info, "下载被中断。")
        end
      rescue => e
        log(:error, "下载循环发生严重错误: #{e.message}\n#{e.backtrace.join("\n")}")
        @callbacks[:on_error]&.call("下载失败: #{e.message}")
      end
    end

    def enter_seeding_mode
      log(:info, "进入做种模式...")
      @callbacks[:on_status_update]&.call("seeding") # 假设有这个回调
      # 在做种模式下，主要进行上传操作
      # 仍然需要响应tracker的announce，并与peers保持连接
      while @running
        @peer_manager.manage_connections # 保持连接管理
        # 上传逻辑继续在 PeerConnection 中工作
        sleep 1 # 定期检查状态或执行操作
      end
    end

    # --- 回调给 PeerConnection 和 TrackerClient ---
    public
    def peer_bitfield_updated(peer, bitfield)
      # 当一个peer发送了它的bitfield或have消息时调用
      @piece_manager.update_peer_availability(peer.id, bitfield)
    end

    def piece_data_received(peer, piece_index, begin_offset, data)
      # 当从peer收到一块数据时调用
      return unless @piece_manager
      @piece_manager.handle_block_received(piece_index, begin_offset, data) do |completed_piece_index|
        # 当一个piece完整下载并校验通过时，PieceManager会调用此回调
        log(:info, "数据块 ##{completed_piece_index} 下载并校验完成。")
        @peer_manager.broadcast_have_message(completed_piece_index) # 通知所有连接的peers我们有了这个piece
        # 更新全局进度
        # ... (on_progress的回调逻辑可以更精细地放在这里或者PieceManager内部)
      end
    end

    def peer_choked_us(peer)
      # Peer把我们choke了，我们不能再向它请求数据
      log(:debug, "[#{peer.remote_ip}] choke 了我们。")
      @peer_manager.handle_choke_status_change(peer, true)
    end

    def peer_unchoked_us(peer)
      # Peer把我们unchoke了，我们可以向它请求数据
      log(:debug, "[#{peer.remote_ip}] unchoke 了我们。")
      @peer_manager.handle_choke_status_change(peer, false)
      # 这是请求新数据块的好时机
      needed_pieces = @piece_manager.needed_pieces_sorted_by_rarity(@peer_manager.all_peer_bitfields)
      peer.request_pieces_if_needed(needed_pieces)
    end

    def peer_interested_in_us(peer)
      log(:debug, "[#{peer.remote_ip}]对我们感兴趣。")
      @peer_manager.handle_interest_status_change(peer, true)
      # 如果我们没有choke这个peer，可以开始上传
      # unchoke逻辑在PeerManager的 ChokeOptimizer 中处理
    end

    def peer_not_interested_in_us(peer)
      log(:debug, "[#{peer.remote_ip}]对我们不感兴趣。")
      @peer_manager.handle_interest_status_change(peer, false)
    end

    def add_peers_from_tracker(peers_info) # peers_info 是 [{ip: "x.x.x.x", port: yyyy}, ...]
      log(:info, "[Tracker] 收到 Peers: #{peers_info.count}个")
      peers_info.each do |peer_addr|
        @peer_manager.add_potential_peer(peer_addr)
      end
    end
  end

  class PeerManager # 辅助 Client 管理 Peer 连接的类
    attr_reader :client, :active_connections, :potential_peers

    def initialize(client)
      @client = client
      @active_connections = {} # peer_key => PeerConnection instance
      @potential_peers = Set.new # 存储 {ip: "x.x.x.x", port: yyyy}
      @connecting_peers = Set.new # 正在尝试连接的peers，防止重复连接
      @max_connections = P2P::Client::MAX_PEERS
      @mutex = Thread::Mutex.new
      @choke_optimizer = ChokeOptimizer.new(self) # 负责Choke/Unchoke逻辑
      @total_uploaded_bytes = 0 # 追踪总上传字节数
      @download_rate_tracker = RateTracker.new # 追踪下载速率
      @upload_rate_tracker = RateTracker.new   # 追踪上传速率
    end

    def add_potential_peer(peer_addr) # peer_addr = {ip: "x.x.x.x", port: yyyy}
      @mutex.synchronize do
        @potential_peers.add(peer_addr) unless peer_connected_or_connecting?(peer_addr)
      end
    end

    def peer_connected_or_connecting?(peer_addr)
      key = "#{peer_addr[:ip]}:#{peer_addr[:port]}"
      @active_connections.key?(key) || @connecting_peers.include?(key)
    end

    def manage_connections
      @mutex.synchronize do
        # 清理已断开的连接
        @active_connections.reject! do |key, conn|
          unless conn.connected?
            @client.log(:info, "Peer #{key} 已断开，正在移除。")
            @connecting_peers.delete(key) # 如果之前在connecting状态，也移除
            true # 从 active_connections 中移除
          else
            false
          end
        end

        # 如果连接数不足，尝试连接新的peer
        needed = @max_connections - @active_connections.size
        if needed > 0 && !@potential_peers.empty?
          peers_to_connect = @potential_peers.take(needed) # take不会从set中移除
          peers_to_connect.each do |peer_addr|
            next if peer_connected_or_connecting?(peer_addr)
            key = "#{peer_addr[:ip]}:#{peer_addr[:port]}"
            @potential_peers.delete(peer_addr) # 从待连接池中移除
            @connecting_peers.add(key)
            @client.log(:debug, "尝试连接到 potential peer: #{key}")
            Thread.new { connect_to_peer(peer_addr, key) } # 在新线程中连接
          end
        end
      end
      @choke_optimizer.tick # 定期执行Choke/Unchoke优化
    end

    def connect_to_peer(peer_addr, key)
      begin
        conn = P2P::PeerConnection.new(peer_addr[:ip], peer_addr[:port], @client)
        conn.connect # 这个方法应该是阻塞的，直到连接成功或失败

        if conn.connected?
          @mutex.synchronize do
            if @active_connections.size < @max_connections && !@active_connections.key?(key)
              @active_connections[key] = conn
              @client.callbacks[:on_peer_connected]&.call(conn)
              conn.start_communication_thread # 启动独立的线程处理该peer的通信
              @client.log(:info, "成功连接到 Peer: #{key}")
            else
              @client.log(:info, "连接池已满或已存在连接，放弃 Peer: #{key}")
              conn.disconnect
            end
          end
        else
          @client.log(:debug, "连接 Peer #{key} 失败。")
        end
      rescue StandardError => e
        @client.log(:error, "连接 Peer #{key} 时发生异常: #{e.message}")
      ensure
        @mutex.synchronize { @connecting_peers.delete(key) } # 无论成功与否，都从connecting集合中移除
      end
    end

    def disconnect_all_peers
      @mutex.synchronize do
        @active_connections.values.each(&:disconnect)
        @active_connections.clear
      end
    end

    def active_connections_count
      @mutex.synchronize { @active_connections.select { |_, conn| conn.connected? }.size }
    end

    def broadcast_have_message(piece_index)
      @active_connections.values.each do |conn|
        conn.send_have(piece_index) if conn.connected? && conn.handshake_completed?
      end
    end

    def request_needed_pieces(sorted_needed_pieces)
      # 这个逻辑比较复杂，需要考虑每个peer的bitfield, choke状态等
      # 简单版本：遍历所有unchoked我们的peer，看他们有没有我们需要的piece
      @active_connections.values.each do |peer|
        next unless peer.connected? && peer.handshake_completed? && !peer.am_choked_by_peer? && peer.is_interested_in_me?
        peer.request_pieces_if_needed(sorted_needed_pieces)
      end
    end

    def all_peer_bitfields
        @active_connections.values.map(&:bitfield).compact
    end

    def handle_choke_status_change(peer, is_choked)
      peer.am_choked_by_peer = is_choked
      # 如果被unchoke，可能需要立即请求数据
    end

    def handle_interest_status_change(peer, is_interested)
      peer.peer_is_interested_in_me = is_interested
      @choke_optimizer.recalculate_unchoke_if_needed # 当peer的兴趣改变时，可能需要重新计算choke列表
    end

    def total_bytes_uploaded
        @active_connections.values.sum(&:bytes_uploaded)
    end

    def record_download_bytes(bytes)
        @download_rate_tracker.add_bytes(bytes)
    end

    def record_upload_bytes(bytes)
        @upload_rate_tracker.add_bytes(bytes)
    end

    def current_download_speed # Bytes/sec
        @download_rate_tracker.rate
    end

    def current_upload_speed # Bytes/sec
        @upload_rate_tracker.rate
    end

    class ChokeOptimizer # BEP3 Choke 算法的简化实现
      UNCHOKE_SLOTS = 4 # 同时unchoke的peer数量 (不包括乐观unchoke)
      OPTIMISTIC_UNCHOKE_INTERVAL = 30 # 秒，乐观unchoke的间隔
      REGULAR_UNCHOKE_INTERVAL = 10 # 秒，常规unchoke计算间隔

      def initialize(peer_manager)
        @peer_manager = peer_manager
        @client = peer_manager.client
        @last_optimistic_unchoke_time = Time.now
        @last_regular_unchoke_time = Time.now
        @optimistically_unchoked_peer = nil
      end

      def tick
        current_time = Time.now
        if current_time - @last_regular_unchoke_time >= REGULAR_UNCHOKE_INTERVAL
          perform_regular_unchoke
          @last_regular_unchoke_time = current_time
        end
        if current_time - @last_optimistic_unchoke_time >= OPTIMISTIC_UNCHOKE_INTERVAL
          perform_optimistic_unchoke
          @last_optimistic_unchoke_time = current_time
        end
      end

      def perform_regular_unchoke
        # 找出对我们感兴趣的peers
        interested_peers = @peer_manager.active_connections.values.select do |p|
          p.connected? && p.handshake_completed? && p.peer_is_interested_in_me?
        end

        return if interested_peers.empty?

        # 根据下载速率（或者上传速率，如果我们是seeder）排序
        # 此处简化：优先unchoke下载快的（如果我们不是seeder），或者上传快的（如果我们是seeder）
        # 假设我们是下载者，优先unchoke给我们贡献下载速度的peer
        # 但实际上，我们unchoke是为了让他们从我们这里下载，所以应该基于他们从我们这里下载的速率
        # 或者，如果刚开始，可以随机选择，或者根据其他启发式规则
        # 此处简化为：随机选择N个
        interested_peers.sort_by! { |p| p.upload_rate_to_us } # 按peer上传给我们的速率排序
        # interested_peers.sort_by! { |p| p.download_rate_from_us } # 如果是seeder，按我们上传给他们的速率

        # 选出前 N 个进行unchoke
        to_unchoke = interested_peers.take(UNCHOKE_SLOTS)

        # 将其他的choke掉 (除了乐观unchoke的那个)
        @peer_manager.active_connections.values.each do |peer|
          next unless peer.connected? && peer.handshake_completed?
          if to_unchoke.include?(peer) || peer == @optimistically_unchoked_peer
            peer.unchoke_peer unless peer.peer_is_choked_by_me? # 如果已经是unchoke就不重复发
          else
            peer.choke_peer unless !peer.peer_is_choked_by_me? # 如果已经是choke就不重复发
          end
        end
        @client.log(:debug, "[ChokeOptimizer] Regular unchoke: #{to_unchoke.map(&:id_short)}")
      end

      def perform_optimistic_unchoke
        # 从所有对我们感兴趣且当前被我们choke的peer中随机选一个
        choked_interested_peers = @peer_manager.active_connections.values.select do |p|
          p.connected? && p.handshake_completed? &&
          p.peer_is_interested_in_me? && !p.peer_is_choked_by_me? # peer_is_choked_by_me = false (我没有choke它)
        end.select { |p| p.id != @optimistically_unchoked_peer&.id } # 排除当前乐观unchoke的

        return if choked_interested_peers.empty?

        new_optimistic_peer = choked_interested_peers.sample
        
        # 如果之前有一个乐观unchoke的peer，并且不是常规unchoke的对象，则choke它
        if @optimistically_unchoked_peer && !is_regularly_unchoked?(@optimistically_unchoked_peer)
            @optimistically_unchoked_peer.choke_peer
        end

        @optimistically_unchoked_peer = new_optimistic_peer
        @optimistically_unchoked_peer.unchoke_peer
        @client.log(:info, "[ChokeOptimizer] Optimistic unchoke: #{@optimistically_unchoked_peer.id_short}")
      end

      def is_regularly_unchoked?(peer)
          # 这是一个简化的检查，实际的 to_unchoke 列表是在 perform_regular_unchoke 中动态计算的
          # 为简单起见，这里假设 optimistic unchoke 独立于常规 unchoke 决策
          false
      end

      def recalculate_unchoke_if_needed
        # 当有peer对我们表示兴趣或不再感兴趣时，可以触发一次常规unchoke计算
        perform_regular_unchoke
      end
    end

    class RateTracker
      WINDOW_SIZE = 10 # 秒, 计算速率的时间窗口
      def initialize
        @measurements = [] #存储 [timestamp, bytes]
        @mutex = Thread::Mutex.new
      end

      def add_bytes(bytes)
        @mutex.synchronize do
          @measurements << [Time.now, bytes]
          cleanup
        end
      end

      def rate # Bytes/sec
        @mutex.synchronize do
          cleanup
          return 0 if @measurements.empty? || WINDOW_SIZE <= 0
          
          total_bytes = @measurements.sum { |m| m[1] }
          # 实际的时间跨度，或者就用WINDOW_SIZE
          # 为了简单，如果测量数据不足一个窗口，就按实际时间算；如果超过一个窗口，按窗口算
          elapsed_time = if @measurements.size > 1
                            @measurements.last[0] - @measurements.first[0]
                         else
                            WINDOW_SIZE # 如果只有一个点，不好算速率，姑且用窗口大小
                         end
          elapsed_time = WINDOW_SIZE if elapsed_time > WINDOW_SIZE # 最多按窗口大小算
          elapsed_time = 1 if elapsed_time < 1 # 避免除以0或过小值

          (total_bytes.to_f / elapsed_time).round(2)
        end
      end

      private
      def cleanup
        # 移除超出时间窗口的数据
        cutoff_time = Time.now - WINDOW_SIZE
        @measurements.reject! { |m| m[0] < cutoff_time }
      end
    end

  end # class PeerManager
end # module P2P