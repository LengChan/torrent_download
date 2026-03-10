# lib/p2p/dht/node.rb
require 'socket'
require 'bencode'
require 'openssl'
require 'set' # 用于路由表中的节点集合

module P2P
  module DHT
    class Node
      attr_reader :node_id, :port, :routing_table, :token_secret # token_secret 用于生成和校验announce_peer的token
      attr_accessor :on_get_peers_response # 回调，当收到get_peers的响应时调用 -> lambda |info_hash, peers_info|

      BOOTSTRAP_NODES = [ # 一些公共的DHT引导节点
        "router.utorrent.com:6881",
        "router.bittorrent.com:6881",
        "dht.transmissionbt.com:6881",
        "dht.aelitis.com:6881" # Vuze/Azureus
      ]
      K = 8 # Kademlia K-bucket size
      TID_LENGTH = 4 # Transaction ID length in bytes

      def initialize(port:, node_id: nil)
        @node_id = node_id || OpenSSL::Digest::SHA1.digest(SecureRandom.random_bytes(20)) # 20字节随机Node ID
        @port = port
        @logger = Logger.new(STDOUT) # 应该从 P2P::Client 传入或配置
        @logger.level = Logger::DEBUG
        @logger.info "[DHT] 初始化节点 ID: #{@node_id.unpack1('H*')}, 监听端口: #{@port}"

        @routing_table = RoutingTable.new(@node_id, @logger)
        @socket = UDPSocket.new
        @running = false
        @query_manager = QueryManager.new(self)
        @token_secret = SecureRandom.random_bytes(10) # 10字节的随机密钥
        @on_get_peers_response = nil
        @peer_storage = {} # info_hash (binary) => Set of peer_info_strings ({ip, port} packed)
      end

      def start
        return if @running
        @running = true
        @socket.bind('0.0.0.0', @port)
        @logger.info "[DHT] UDP Socket已绑定到 0.0.0.0:#{@port}"

        @listener_thread = Thread.new { listen_for_krpc_messages }
        @maintenance_thread = Thread.new { perform_maintenance }

        bootstrap
      end

      def stop
        @running = false
        @socket&.close
        @listener_thread&.kill
        @maintenance_thread&.kill
        @logger.info "[DHT] 节点已停止。"
      end

      def bootstrap
        BOOTSTRAP_NODES.each do |host_port|
          host, port_str = host_port.split(':')
          begin
            # DNS解析可能需要异步，这里简化
            ip_addresses = Socket.getaddrinfo(host, nil, Socket::AF_INET).map(&:ip_address)
            next if ip_addresses.empty?
            target_ip = ip_addresses.sample # 随机选一个IP
            
            @logger.debug "[DHT] 向引导节点 #{target_ip}:#{port_str} 发送 find_node(self_id)"
            send_find_node(target_ip, port_str.to_i, @node_id) # 查找我们自己，以填充路由表
          rescue SocketError => e
            @logger.warn "[DHT] DNS解析引导节点 #{host} 失败: #{e.message}"
          rescue StandardError => e
            @logger.error "[DHT] Bootstrap时连接到 #{host_port} 发生错误: #{e.message}"
          end
        end
      end

      def listen_for_krpc_messages
        while @running
          begin
            # 使用IO.select来避免阻塞，或者socket.recvfrom_nonblock
            data, addr_info = @socket.recvfrom(2048) # 最大2KB的UDP包
            # addr_info: ["AF_INET", port, hostname, ip_address]
            remote_ip = addr_info[3]
            remote_port = addr_info[1]
            
            Thread.new { handle_krpc_message(data, remote_ip, remote_port) } # 在新线程中处理消息
          rescue IO::WaitReadable # from recvfrom_nonblock
            IO.select([@socket],nil,nil,1) # 等待1秒
            retry
          rescue StandardError => e
            @logger.error "[DHT] 监听KRPC消息时出错: #{e.message}"
            sleep 0.1 # 避免CPU空转
          end
        end
      end
      
      def handle_krpc_message(data, remote_ip, remote_port)
        begin
          message = BEncode.load(data)
          # @logger.debug "[DHT] 收到来自 #{remote_ip}:#{remote_port} 的消息: #{message.inspect}"

          tid = message['t'] # Transaction ID (二进制)
          type = message['y'] # 'q' for query, 'r' for response, 'e' for error

          # 所有收到的消息(请求或响应)都可能包含发送者节点信息，可以尝试加入路由表
          # 但通常只有在对方回复我们，或者主动ping我们的时候，才认为对方是活跃节点
          # 对于请求，如果 'a' 字段存在，可以获取对方的 node_id
          if message.key?('a') && message['a'].key?('id')
            sender_node_id = message['a']['id']
            @routing_table.add_node(RemoteNode.new(sender_node_id, remote_ip, remote_port, @logger))
          elsif type == 'r' && message.key?('r') && message['r'].key?('id') # 响应中通常有 'id'
            sender_node_id = message['r']['id']
            @routing_table.add_node(RemoteNode.new(sender_node_id, remote_ip, remote_port, @logger))
          end


          case type
          when 'q' # Query
            query_type = message['q'] # e.g., "ping", "find_node", "get_peers", "announce_peer"
            args = message['a']
            handle_query(query_type, args, tid, remote_ip, remote_port)
          when 'r' # Response
            response_data = message['r']
            @query_manager.handle_response(tid, response_data, remote_ip, remote_port)
          when 'e' # Error
            error_data = message['e'] # [error_code, error_message]
            @logger.warn "[DHT] 收到错误消息 from #{remote_ip}:#{remote_port}, TID: #{tid.unpack1('H*') if tid}: #{error_data}"
            @query_manager.handle_error(tid, error_data, remote_ip, remote_port)
          else
            @logger.warn "[DHT] 收到未知KRPC消息类型: #{type}"
          end
        rescue BEncode::DecodeError => e
          @logger.error "[DHT] KRPC消息 BDecode 失败 from #{remote_ip}:#{remote_port}: #{e.message}"
        rescue StandardError => e
          @logger.error "[DHT] 处理KRPC消息时内部错误 from #{remote_ip}:#{remote_port}: #{e.message}\n#{e.backtrace.join("\n")}"
        end
      end

      def handle_query(query_type, args, tid, remote_ip, remote_port)
        sender_id = args['id'] # 发送请求的节点ID (二进制)
        @logger.debug "[DHT] 处理查询 '#{query_type}' from #{remote_ip}:#{remote_port} (NodeID: #{sender_id.unpack1('H*')})"

        response_args = { 'id' => @node_id } # 所有响应都包含我们自己的ID

        case query_type
        when "ping"
          # 回复一个包含自己ID的简单响应
          send_krpc_response(tid, response_args, remote_ip, remote_port)
        when "find_node"
          target_id = args['target'] # 要查找的目标Node ID
          # 查找路由表中离target_id最近的K个节点
          closest_nodes = @routing_table.find_closest_nodes(target_id, K)
          response_args['nodes'] = compact_node_info(closest_nodes) # BEP5 node_info格式
          send_krpc_response(tid, response_args, remote_ip, remote_port)
        when "get_peers"
          info_hash = args['info_hash'] # 20字节二进制info_hash
          response_args['token'] = generate_token(remote_ip, remote_port) # 生成token给对方 announce_peer 时用
          
          # 检查我们是否存储了这个info_hash的peers
          if @peer_storage.key?(info_hash)
            response_args['values'] = @peer_storage[info_hash].to_a # 发送 peer_info 字符串列表
            @logger.debug "[DHT] get_peers: 找到了 #{response_args['values'].size} 个 peers for #{info_hash.unpack1('H*')}"
          else
            # 如果没有存储peers，则返回离info_hash最近的K个节点 (行为类似find_node)
            closest_nodes = @routing_table.find_closest_nodes(info_hash, K) # info_hash也看作Node ID进行距离比较
            response_args['nodes'] = compact_node_info(closest_nodes)
            @logger.debug "[DHT] get_peers: 未找到peers for #{info_hash.unpack1('H*')}, 返回 #{response_args['nodes'].bytesize / 26} 个临近节点."
          end
          send_krpc_response(tid, response_args, remote_ip, remote_port)
        when "announce_peer"
          info_hash = args['info_hash']
          port = args['port'] # peer监听的TCP端口
          implied_port = args['implied_port'] && args['implied_port'] == 1
          token = args['token']

          if !valid_token?(token, remote_ip, remote_port)
            @logger.warn "[DHT] announce_peer 收到无效token from #{remote_ip}:#{remote_port} for #{info_hash.unpack1('H*')}."
            # 可以发送错误消息，或者直接忽略
            send_krpc_error(tid, 203, "Bad Token", remote_ip, remote_port)
            return
          end

          actual_port = implied_port ? remote_port : port # 如果 implied_port=1, 则使用UDP包的源端口
          
          # 存储 peer 信息 (IP来自UDP包源IP, 端口是 actual_port)
          # peer_info_string = <IP(4 bytes)><Port(2 bytes)> packed network byte order
          peer_info_string = Socket.sockaddr_in(actual_port, remote_ip)[4,6] # 提取IP和端口部分
          
          @peer_storage[info_hash] ||= Set.new
          @peer_storage[info_hash].add(peer_info_string)
          @logger.info "[DHT] announce_peer: 成功存储 peer #{remote_ip}:#{actual_port} for info_hash #{info_hash.unpack1('H*')}."
          
          # 回复一个简单的pong (只含ID)
          send_krpc_response(tid, response_args, remote_ip, remote_port)
        else
          @logger.warn "[DHT] 收到未知查询类型: #{query_type}"
          send_krpc_error(tid, 204, "Method Unknown", remote_ip, remote_port)
        end
      end

      def generate_tid(prefix = "")
        # prefix + SecureRandom.random_bytes(TID_LENGTH - prefix.bytesize)
        SecureRandom.random_bytes(TID_LENGTH)
      end

      # --- 发送KRPC请求的方法 ---
      def send_krpc_query(query_type, args, target_ip, target_port, &callback)
        tid = generate_tid
        # 所有请求都包含我们自己的ID
        query_message = {
          't' => tid,
          'y' => 'q',
          'q' => query_type,
          'a' => args.merge({ 'id' => @node_id })
        }
        
        if callback # 如果提供了回调，则注册这个查询
          @query_manager.register_query(tid, query_type, target_ip, target_port, &callback)
        end

        begin
          encoded_message = BEncode.dump(query_message)
          @socket.send(encoded_message, 0, target_ip, target_port)
          # @logger.debug "[DHT] 已发送 '#{query_type}' 查询到 #{target_ip}:#{target_port}, TID: #{tid.unpack1('H*')}, Args: #{args}"
        rescue StandardError => e
          @logger.error "[DHT] 发送 KRPC 查询 '#{query_type}' 到 #{target_ip}:#{target_port} 失败: #{e.message}"
          @query_manager.timeout_query(tid) if callback # 如果发送失败，也应该让QueryManager处理超时
        end
      end

      def send_krpc_response(tid, response_args, target_ip, target_port)
        # response_args 通常已包含 'id' => @node_id
        response_message = {
          't' => tid,
          'y' => 'r',
          'r' => response_args
        }
        begin
          encoded_message = BEncode.dump(response_message)
          @socket.send(encoded_message, 0, target_ip, target_port)
          # @logger.debug "[DHT] 已发送响应到 #{target_ip}:#{target_port}, TID: #{tid.unpack1('H*')}, Args: #{response_args}"
        rescue StandardError => e
          @logger.error "[DHT] 发送 KRPC 响应到 #{target_ip}:#{target_port} 失败: #{e.message}"
        end
      end

      def send_krpc_error(tid, error_code, error_message_str, target_ip, target_port)
        error_message = {
            't' => tid,
            'y' => 'e',
            'e' => [error_code, error_message_str]
        }
        begin
            encoded_message = BEncode.dump(error_message)
            @socket.send(encoded_message, 0, target_ip, target_port)
        rescue StandardError => e
            @logger.error "[DHT] 发送 KRPC 错误到 #{target_ip}:#{target_port} 失败: #{e.message}"
        end
      end

      def send_ping(target_ip, target_port, &callback)
        send_krpc_query("ping", {}, target_ip, target_port, &callback)
      end

      def send_find_node(target_ip, target_port, target_node_id_to_find, &callback)
        args = { 'target' => target_node_id_to_find }
        send_krpc_query("find_node", args, target_ip, target_port, &callback)
      end

      def send_get_peers(target_ip, target_port, info_hash_bytes, &callback)
        args = { 'info_hash' => info_hash_bytes }
        send_krpc_query("get_peers", args, target_ip, target_port, &callback)
      end

      def send_announce_peer(target_ip, target_port, info_hash_bytes, listening_tcp_port, token, &callback)
        args = {
          'info_hash' => info_hash_bytes,
          'port' => listening_tcp_port,
          'token' => token
          # 'implied_port' => 0 (可选, 0表示使用'port'字段, 1表示使用UDP源端口)
        }
        send_krpc_query("announce_peer", args, target_ip, target_port, &callback)
      end

      def find_peers(info_hash_bytes) # 迭代查找peers
        @logger.info "[DHT] 开始为 info_hash #{info_hash_bytes.unpack1('H*')} 迭代查找 peers..."
        # 从路由表中最近的节点开始
        initial_nodes = @routing_table.find_closest_nodes(info_hash_bytes, K)
        # 如果路由表为空，使用引导节点
        if initial_nodes.empty?
            @logger.warn "[DHT] 路由表为空，使用引导节点进行find_peers初始化。"
            BOOTSTRAP_NODES.each do |host_port|
                host, port_str = host_port.split(':')
                begin
                    ip = Socket.getaddrinfo(host, nil, Socket::AF_INET).first.ip_address
                    initial_nodes << RemoteNode.new(nil, ip, port_str.to_i, @logger) # NodeID未知
                rescue SocketError; end
            end
        end
        
        IterativeFinder.new(self, info_hash_bytes, :get_peers, initial_nodes).start
      end

      def find_nodes_iterative(target_id_bytes) # 迭代查找nodes
         @logger.info "[DHT] 开始为 target_id #{target_id_bytes.unpack1('H*')} 迭代查找 nodes..."
         initial_nodes = @routing_table.find_closest_nodes(target_id_bytes, K)
         IterativeFinder.new(self, target_id_bytes, :find_node, initial_nodes).start
      end


      private

      def generate_token(ip_addr_str, port_num)
        # Token用于验证 announce_peer 请求的来源IP是否和 get_peers 时一致
        # 可以是 (SHA1(ip + secret + port + some_salt_changing_over_time))[0,N]
        # 简单版本: SHA1(ip + secret) 的前几个字节
        # secret 应该是定期更换的
        digest = OpenSSL::Digest::SHA1.new
        digest << ip_addr_str
        digest << @token_secret # 加上我们的密钥
        # digest << Time.now.to_i / (60 * 5) # 每5分钟变化一次 (可选)
        digest.digest[0,8] # 返回前8字节作为token
      end

      def valid_token?(token_received, ip_addr_str, port_num)
        # 校验token是否是我们之前为这个IP生成的
        # 注意：如果secret或salt会变化，这里也需要对应处理
        expected_token = generate_token(ip_addr_str, port_num)
        token_received == expected_token
      end

      def compact_node_info(nodes_array) # nodes_array is array of RemoteNode
        # 将节点信息压缩成 <NodeID(20bytes)><IP(4bytes)><Port(2bytes)> 的连续字符串
        nodes_array.map do |node|
          # IP地址字符串转为4字节网络序二进制
          ip_bytes = IPAddr.new(node.ip).hton
          # 端口转为2字节网络序二进制
          port_bytes = [node.port].pack('n')
          (node.id || SecureRandom.random_bytes(20)) + ip_bytes + port_bytes # 如果ID未知，给个假的
        end.join
      end
      
      def parse_compact_node_info(nodes_string) # nodes_string是紧凑格式的节点信息
        nodes = []
        return nodes unless nodes_string && nodes_string.bytesize % 26 == 0
        nodes_string.scan(/.{26}/m).each do |entry|
            node_id = entry.byteslice(0, 20)
            ip_bytes = entry.byteslice(20, 4)
            port_bytes = entry.byteslice(24, 2)

            ip_str = IPAddr.new_ntoh(ip_bytes).to_s
            port_num = port_bytes.unpack1('n')
            nodes << RemoteNode.new(node_id, ip_str, port_num, @logger)
        end
        nodes
      end

      def perform_maintenance
        loop do
          break unless @running
          sleep_interval = 15 * 60 # 每15分钟维护一次
          
          @logger.debug "[DHT] 执行路由表维护..."
          # 1. Ping 路由表中最近没有响应的节点，如果多次失败则移除
          @routing_table.refresh_stale_buckets do |node_to_ping|
            send_ping(node_to_ping.ip, node_to_ping.port) do |response, remote_ip, remote_port, error|
                if response && response['id'] # Ping成功
                    node_to_ping.mark_seen # 更新节点活跃时间
                    @routing_table.add_node(node_to_ping) # 可能会移动到bucket尾部
                else # Ping失败或超时
                    node_to_ping.mark_failed_ping
                    if node_to_ping.failed_pings >= RoutingTable::MAX_FAILED_PINGS
                        @routing_table.remove_node(node_to_ping)
                    end
                end
            end
          end

          # 2. 如果某个bucket的节点数少于K，尝试从临近bucket或通过find_node(random_id_in_bucket)来填充
          @routing_table.fill_deficient_buckets do |random_id_in_bucket_range|
            find_nodes_iterative(random_id_in_bucket_range)
          end
          
          # 3. 清理过期的peer_storage (例如，超过2小时未announce的)
          # ...

          # 4. 定期更换token_secret (例如，每小时)
          # @token_secret = SecureRandom.random_bytes(10) if Time.now - @last_token_secret_update > 3600

          sleep sleep_interval
        end
      end

      # --- QueryManager Class ---
      class QueryManager
        QUERY_TIMEOUT = 10 # 秒

        def initialize(dht_node)
          @node = dht_node
          @logger = @node.instance_variable_get(:@logger) # 获取外部类的logger
          @pending_queries = {} # tid => {type, target_ip, target_port, callback, timestamp}
          @mutex = Thread::Mutex.new
          @timeout_checker_thread = Thread.new { check_for_timeouts }
        end

        def register_query(tid, query_type, target_ip, target_port, &callback)
          @mutex.synchronize do
            @pending_queries[tid] = {
              type: query_type,
              target_ip: target_ip,
              target_port: target_port,
              callback: callback,
              timestamp: Time.now
            }
          end
        end

        def handle_response(tid, response_data, remote_ip, remote_port)
          query_info = nil
          @mutex.synchronize { query_info = @pending_queries.delete(tid) }

          if query_info
            # @logger.debug "[DHT QueryMgr] 收到 #{query_info[:type]} 响应 from #{remote_ip}:#{remote_port}, TID: #{tid.unpack1('H*')}"
            query_info[:callback].call(response_data, remote_ip, remote_port, nil)
            # 响应者也是一个节点，尝试加入路由表
            if response_data.key?('id')
                node_id = response_data['id']
                @node.routing_table.add_node(RemoteNode.new(node_id, remote_ip, remote_port, @logger))
            end
          else
            # @logger.debug "[DHT QueryMgr] 收到未知或已超时的TID响应: #{tid.unpack1('H*')}"
          end
        end

        def handle_error(tid, error_data, remote_ip, remote_port)
            query_info = nil
            @mutex.synchronize { query_info = @pending_queries.delete(tid) }
            if query_info
                @logger.warn "[DHT QueryMgr] 查询 #{query_info[:type]} 到 #{remote_ip}:#{remote_port} (TID: #{tid.unpack1('H*')}) 返回错误: #{error_data}"
                query_info[:callback].call(nil, remote_ip, remote_port, error_data) # error_data是 [code, message]
            end
        end

        def timeout_query(tid, reason="timeout")
            query_info = nil
            @mutex.synchronize { query_info = @pending_queries.delete(tid) }
            if query_info
                @logger.warn "[DHT QueryMgr] 查询 #{query_info[:type]} 到 #{query_info[:target_ip]}:#{query_info[:target_port]} (TID: #{tid.unpack1('H*')}) #{reason}."
                query_info[:callback].call(nil, query_info[:target_ip], query_info[:target_port], [0, reason]) # 自定义错误码0表示本地超时
            end
        end

        private
        def check_for_timeouts
          loop do
            sleep QUERY_TIMEOUT / 2 # 每隔一半超时时间检查一次
            break unless @node.instance_variable_get(:@running) # 外部节点是否还在运行
            
            timed_out_tids = []
            cutoff_time = Time.now - QUERY_TIMEOUT
            @mutex.synchronize do
              @pending_queries.each do |tid, info|
                timed_out_tids << tid if info[:timestamp] < cutoff_time
              end
            end
            timed_out_tids.each { |tid| timeout_query(tid) }
          end
        end
      end # class QueryManager

      # --- IterativeFinder Class (用于迭代 find_node 和 get_peers) ---
      class IterativeFinder
        CONCURRENCY = 3 # 同时向多少个节点发送请求 (Kademlia alpha参数)
        MAX_ITERATIONS = 10 # 最大迭代次数防止死循环

        def initialize(dht_node, target_id_bytes, query_method_sym, initial_nodes_array)
          @node = dht_node # DHT::Node instance
          @logger = @node.instance_variable_get(:@logger)
          @target_id = target_id_bytes # 要查找的 info_hash 或 node_id
          @query_method = query_method_sym # :find_node or :get_peers

          @queried_nodes = Set.new # 存储已经查询过的 Node ID (二进制)
          @nodes_to_query = initial_nodes_array.reject { |n| n.id.nil? } # RemoteNode 实例列表, 初始候选节点
          @nodes_to_query.sort_by! { |n| @node.routing_table.distance(n.id, @target_id) } # 按距离排序

          @closest_nodes_found = SortedSet.new { |a, b| @node.routing_table.distance(a.id, @target_id) <=> @node.routing_table.distance(b.id, @target_id) }
          initial_nodes_array.each { |n| @closest_nodes_found.add(n) if n.id } # 维护一个按距离排序的已知最近节点集合

          @active_queries = 0 # 当前正在进行的查询数量
          @iterations = 0
          @found_peers_for_get_peers = Set.new # 如果是get_peers, 存储找到的peer_info_string
          @mutex = Thread::Mutex.new
        end

        def start
          @logger.info "[DHT Iterative #{@query_method}] 开始查找 #{@target_id.unpack1('H*')}, 初始节点数: #{@nodes_to_query.size}"
          fill_active_queries
        end

        private
        def fill_active_queries
          @mutex.synchronize do
            return if @iterations >= MAX_ITERATIONS || @nodes_to_query.empty? && @active_queries == 0

            while @active_queries < CONCURRENCY && !@nodes_to_query.empty?
              node_to_ask = @nodes_to_query.shift # 取出最近的一个未查询节点
              next if @queried_nodes.include?(node_to_ask.id) # 已经问过了

              @queried_nodes.add(node_to_ask.id)
              @active_queries += 1
              @iterations += 1 if @active_queries == CONCURRENCY # 或者每次都+1？取决于如何定义迭代

              @logger.debug "[DHT Iterative #{@query_method}] 向 #{node_to_ask.ip}:#{node_to_ask.port} (ID: #{node_to_ask.id.unpack1('H*')}) 发送 #{@query_method}"

              # 根据 query_method 发送不同的请求
              case @query_method
              when :find_node
                @node.send_find_node(node_to_ask.ip, node_to_ask.port, @target_id) do |response, _ip, _port, error|
                  handle_find_node_response(response, error, node_to_ask)
                end
              when :get_peers
                @node.send_get_peers(node_to_ask.ip, node_to_ask.port, @target_id) do |response, _ip, _port, error|
                  handle_get_peers_response(response, error, node_to_ask)
                end
              end
            end
            
            # 如果没有更多节点可查询，且没有活动查询，则结束
            if @nodes_to_query.empty? && @active_queries == 0
                finish_search
            end
          end
        end
        
        def process_response_common(response, error, queried_node)
            @mutex.synchronize { @active_queries -= 1 }
            
            unless error.nil? && response # 发生错误或超时
                @logger.warn "[DHT Iterative #{@query_method}] 从 #{queried_node.ip}:#{queried_node.port} 查询失败或超时."
                # 可以将 queried_node 标记为不可达，或从 @closest_nodes_found 中移除
                @closest_nodes_found.delete(queried_node)
                return false # 表示处理失败
            end
            
            # 所有响应都应该包含 'id' (发送者ID) 和 'nodes' (节点列表) 或 'values' (peer列表)
            # 发送者节点本身也加入到 closest_nodes_found
            if response['id']
                # queried_node.id 可能为nil (如果是从bootstrap host string创建的)
                # 用响应中的ID更新它，或者创建一个新的RemoteNode并加入
                # 这里假设 queried_node 已经有正确的ID (在QueryManager的handle_response中设置的)
                @closest_nodes_found.add(queried_node) # 确保响应节点在我们的最近节点列表中
                queried_node.mark_seen # 标记为活跃
            end
            true # 表示处理成功
        end


        def handle_find_node_response(response, error, queried_node)
          return unless process_response_common(response, error, queried_node)

          if response['nodes'] # nodes 是紧凑格式的 node info string
            new_found_nodes = @node.send(:parse_compact_node_info, response['nodes']) # 调用Node的私有方法
            @logger.debug "[DHT Iterative find_node] 从 #{queried_node.ip} 收到 #{new_found_nodes.size} 个新节点."
            
            newly_added_to_query_list = 0
            @mutex.synchronize do
              new_found_nodes.each do |nfn|
                next if nfn.id == @node.node_id # 不添加自己
                @closest_nodes_found.add(nfn) # 添加到总的最近节点池
                unless @queried_nodes.include?(nfn.id) || @nodes_to_query.any? { |ntq| ntq.id == nfn.id }
                  @nodes_to_query << nfn # 如果没查询过，加入待查询列表
                  newly_added_to_query_list += 1
                end
              end
              @nodes_to_query.sort_by! { |n| @node.routing_table.distance(n.id, @target_id) } # 重新排序
            end
            @logger.debug "[DHT Iterative find_node] 添加了 #{newly_added_to_query_list} 个节点到查询队列."
          end
          fill_active_queries # 尝试发起更多查询
        end

        def handle_get_peers_response(response, error, queried_node)
          return unless process_response_common(response, error, queried_node)
          
          # get_peers的响应可能包含 'values' (peer列表) 或 'nodes' (节点列表)
          if response['values'] # 找到了peers!
            peers_info_strings = response['values'] # ["<ip_bytes><port_bytes>", ...]
            @logger.info "[DHT Iterative get_peers] 从 #{queried_node.ip} 找到了 #{peers_info_strings.size} 个 peers for #{@target_id.unpack1('H*')}."
            
            parsed_peers = []
            peers_info_strings.each do |pis|
                # pis 是6字节的 IP(4) + Port(2)
                next unless pis.bytesize == 6
                ip_str = IPAddr.new_ntoh(pis.byteslice(0,4)).to_s
                port_num = pis.byteslice(4,2).unpack1('n')
                parsed_peers << {ip: ip_str, port: port_num}
                @found_peers_for_get_peers.add(pis) # 存储原始的peer_info_string
            end
            # 调用DHT Node的回调，将找到的peers传递出去
            @node.on_get_peers_response&.call(@target_id, parsed_peers) if parsed_peers.any?

            # 如果找到了很多peers，可以考虑提前结束查找
            # if @found_peers_for_get_peers.size > 20 # 阈值
            #     @logger.info "[DHT Iterative get_peers] 已找到足够peers，提前结束。"
            #     finish_search
            #     return
            # end
          end
          
          if response['nodes'] # 没有直接找到peers，返回了更近的节点
            new_found_nodes = @node.send(:parse_compact_node_info, response['nodes'])
            @logger.debug "[DHT Iterative get_peers] 从 #{queried_node.ip} 收到 #{new_found_nodes.size} 个临近节点."
            
            @mutex.synchronize do
              new_found_nodes.each do |nfn|
                next if nfn.id == @node.node_id
                @closest_nodes_found.add(nfn)
                unless @queried_nodes.include?(nfn.id) || @nodes_to_query.any? { |ntq| ntq.id == nfn.id }
                  @nodes_to_query << nfn
                end
              end
              @nodes_to_query.sort_by! { |n| @node.routing_table.distance(n.id, @target_id) }
            end
          end
          fill_active_queries
        end

        def finish_search
            @logger.info "[DHT Iterative #{@query_method}] 查找 #{@target_id.unpack1('H*')} 结束。"
            @logger.info "[DHT Iterative #{@query_method}] 共查询了 #{@queried_nodes.size} 个节点。"
            if @query_method == :get_peers
                @logger.info "[DHT Iterative get_peers] 共找到 #{@found_peers_for_get_peers.size} 个 peers."
            else # :find_node
                # 最终找到的K个最近节点
                final_closest = @closest_nodes_found.take(K)
                @logger.info "[DHT Iterative find_node] 最终找到的 #{final_closest.size} 个最近节点:"
                # final_closest.each { |n| @logger.info "  - ID: #{n.id.unpack1('H*')} @ #{n.ip}:#{n.port}" }
                # 可以将这些节点加入路由表
                final_closest.each { |n| @node.routing_table.add_node(n) }
            end
            # 清理自身，允许GC回收
        end
      end # class IterativeFinder

      # --- RoutingTable and RemoteNode Classes ---
      class RemoteNode
        attr_reader :id, :ip, :port # id is 20-byte binary string
        attr_accessor :last_seen, :failed_pings

        def initialize(id_bytes, ip_str, port_num, logger)
          @id = id_bytes # 可能为nil，如果只是IP:Port
          @ip = ip_str
          @port = port_num
          @logger = logger
          @last_seen = Time.now
          @failed_pings = 0
        end

        def mark_seen
          @last_seen = Time.now
          @failed_pings = 0 # 看到说明是活跃的
        end
        
        def mark_failed_ping
            @failed_pings += 1
        end

        def ==(other) # 用于Set去重等
          return false unless other.is_a?(RemoteNode)
          (@id && other.id && @id == other.id) || (@ip == other.ip && @port == other.port)
        end
        alias_method :eql?, :==

        def hash # 用于Set去重
          (@id || "#{@ip}:#{@port}").hash
        end
      end # class RemoteNode

      class RoutingTable
        K_BUCKET_SIZE = DHT::Node::K # Kademlia K
        MAX_FAILED_PINGS = 3 # 节点连续ping失败多少次后被移除
        STALE_NODE_THRESHOLD_SECONDS = 15 * 60 # 15分钟

        def initialize(self_node_id, logger)
          @self_id = self_node_id # 20字节二进制
          @logger = logger
          # 路由表由160个k-bucket组成 (SHA1哈希是160位)
          # 每个bucket存储距离范围在 [2^i, 2^(i+1)) 的节点
          @buckets = Array.new(160) { [] } # 每个元素是一个RemoteNode的数组
          @mutex = Thread::Mutex.new
        end

        def distance(id1_bytes, id2_bytes)
          # 计算两个Node ID之间的异或距离 (结果是大整数)
          # 将二进制字符串转换为大整数进行异或
          int1 = id1_bytes.unpack1('B*').to_i(2)
          int2 = id2_bytes.unpack1('B*').to_i(2)
          int1 ^ int2
        end

        def get_bucket_index(remote_node_id_bytes)
          xor_distance = distance(@self_id, remote_node_id_bytes)
          return 0 if xor_distance == 0 # 理论上不应该添加自己
          # 距离的位数 - 1 (例如，距离是 1xxxx (5位), 则在第4个bucket (索引从0开始))
          # 或者说，最高位1的位置。如果距离是0，log2(0)未定义。
          # 159 - (最高有效位的位置，从左到右，0-159)
          # 例如，如果xor_distance是 00...01... (在第i位是第一个1,从左数,0-159)
          # bucket_index = 159 - i
          # 简单方法：Kernel.ilog2(xor_distance)
          Kernel.ilog2(xor_distance) # Math.log2(xor_distance).floor 也可以，但ilog2更直接
        rescue Math::DomainError # log2(0)
            0 # 应该不会发生，除非remote_node_id_bytes == @self_id
        end

        def add_node(remote_node)
          return if remote_node.id == @self_id # 不添加自己
          return unless remote_node.id # 需要有ID才能放入路由表

          bucket_idx = get_bucket_index(remote_node.id)
          @mutex.synchronize do
            bucket = @buckets[bucket_idx]
            
            # 检查节点是否已存在
            existing_node_idx = bucket.index { |n| n.id == remote_node.id }
            if existing_node_idx
              # 如果已存在，将其移到bucket尾部 (表示最新看到)
              node_to_move = bucket.delete_at(existing_node_idx)
              node_to_move.mark_seen # 更新其活跃时间
              bucket << node_to_move
              return
            end

            # 如果bucket未满，直接添加
            if bucket.size < K_BUCKET_SIZE
              bucket << remote_node
              # @logger.debug "[DHT RoutingTable] 添加节点 #{remote_node.id.unpack1('H*')[0,8]} 到 bucket #{bucket_idx}"
            else
              # Bucket已满，需要检查bucket中最早看到的节点(头部节点)是否仍然活跃
              # oldest_node = bucket.first
              # @logger.debug "[DHT RoutingTable] Bucket #{bucket_idx} 已满。尝试替换最旧节点 #{oldest_node.id.unpack1('H*')[0,8]}."
              # 在实际的Kademlia中，会ping oldest_node
              # 如果ping不通，则移除oldest_node，添加新节点 remote_node
              # 如果ping通，则oldest_node移到尾部，remote_node被丢弃 (或放入备用列表)
              # 此处简化：暂时不替换，除非有明确的ping失败机制。
              # 或者，如果新节点比旧节点“更好”（例如，更近），则替换。
              # 但标准Kademlia是基于活跃度的。
              # 为了维护，当ping bucket[0] 失败时，它会被移除，然后新节点就有机会加入。
              # @logger.debug "[DHT RoutingTable] Bucket #{bucket_idx} 已满，暂时不添加新节点 (等待维护ping)。"
            end
          end
        end
        
        def remove_node(node_to_remove)
            return unless node_to_remove.id
            bucket_idx = get_bucket_index(node_to_remove.id)
            @mutex.synchronize do
                bucket = @buckets[bucket_idx]
                if bucket.delete_if { |n| n.id == node_to_remove.id } # delete_if 返回被删除的元素组成的数组
                    @logger.info "[DHT RoutingTable] 移除了节点 #{node_to_remove.id.unpack1('H*')[0,8]} from bucket #{bucket_idx}"
                end
            end
        end

        def find_closest_nodes(target_id_bytes, count = K)
          # 返回距离 target_id_bytes 最近的 count 个节点
          # 1. 计算所有已知节点到 target_id 的距离
          all_nodes = []
          @mutex.synchronize { @buckets.each { |b| all_nodes.concat(b) } }
          
          return [] if all_nodes.empty?

          # 按距离排序
          all_nodes.sort_by! { |node| distance(node.id, target_id_bytes) }
          all_nodes.take(count)
        end

        def refresh_stale_buckets # yield node_to_ping
            # 遍历所有bucket，找到"可疑"的节点 (例如，最近STALE_NODE_THRESHOLD_SECONDS秒内未见过)
            # 或者对每个非空bucket中最老的节点进行ping
            @mutex.synchronize do
                @buckets.each_with_index do |bucket, idx|
                    next if bucket.empty?
                    # 检查bucket中最老的节点 (bucket[0])
                    oldest_node_in_bucket = bucket.first
                    if Time.now - oldest_node_in_bucket.last_seen > STALE_NODE_THRESHOLD_SECONDS
                        @logger.debug "[DHT RoutingTable] Bucket #{idx} 的最老节点 #{oldest_node_in_bucket.id.unpack1('H*')[0,8]} 需要ping."
                        yield oldest_node_in_bucket if block_given?
                    end
                    # 也可以随机ping bucket中的其他节点，或者所有超过阈值的节点
                end
            end
        end
        
        def fill_deficient_buckets # yield random_id_in_bucket_range
            # 查找节点数不足K的bucket，并尝试为这些bucket的范围发起find_node查询
            # 尤其是那些离自己较远的bucket (因为近处的bucket通常容易满)
            @mutex.synchronize do
                @buckets.each_with_index do |bucket, idx|
                    if bucket.size < K_BUCKET_SIZE
                        # 为这个bucket的范围生成一个随机ID
                        # 第 idx 个 bucket 覆盖的距离是 [2^idx, 2^(idx+1))
                        # 生成一个ID，使得它与@self_id的距离落在这个范围内
                        # 例如，取@self_id，将其第 (159-idx) 位翻转 (从左数，0-159)
                        # 这会生成一个大致在该bucket范围内的ID
                        random_target_id = generate_random_id_for_bucket(idx)
                        @logger.debug "[DHT RoutingTable] Bucket #{idx} 节点不足 (#{bucket.size}/#{K_BUCKET_SIZE}). 将为范围查找: #{random_target_id.unpack1('H*')}"
                        yield random_target_id if block_given?
                        break # 一次维护只处理一个不足的bucket，避免过多并发查询
                    end
                end
            end
        end

        private
        def generate_random_id_for_bucket(bucket_index)
            # 生成一个ID，使得它与@self_id的距离落在第bucket_index个bucket的范围内
            # 方法：取@self_id，将其对应于该bucket距离的某一位翻转。
            # bucket_index 对应的距离范围是 2^bucket_index <= dist < 2^(bucket_index+1)
            # XOR 结果的最高位应该在第 bucket_index 位 (从右数，0-159)
            # 即，结果的MSB在 (159 - bucket_index) 位 (从左数，0-159)
            
            prefix_len_bits = 159 - bucket_index # self_id 和 target_id 共享的前缀长度
            
            # 构造一个和 self_id 有 prefix_len_bits 相同前缀的ID
            # 第 (prefix_len_bits) 位 (从0开始计数) 与 self_id 不同
            # 其余位随机
            
            target_id_binary_str = @self_id.unpack1("B*")
            
            # 翻转第 (prefix_len_bits) 位 (索引从0开始)
            # 这是从左数，第 (159 - bucket_index) 位。
            # 例如 bucket_index = 0, 最高位 (第159位) 不同。 prefix_len_bits = 159 - 0 = 159 (错误逻辑)
            # bucket_index 0 -> 距离 2^0=1, MSB在第0位 (最右边)
            # bucket_index 159 -> 距离 2^159, MSB在第159位 (最左边)
            
            # 正确的位索引 (从左到右，0-159) 是 (159 - bucket_index)
            # target_id_binary_str[159 - bucket_index] = (target_id_binary_str[159 - bucket_index] == '0' ? '1' : '0')
            # 这种方法只改变一位，可能不够随机。

            # 更好的方法：取 self_id 的前 (159 - bucket_index) 位，
            # 然后第 (159 - bucket_index) 位与 self_id 的对应位相反，
            # 之后的位随机生成。
            
            # 简单粗暴：生成一个完全随机的ID，然后将其与self_id异或，
            # 如果结果的ilog2是bucket_index，则接受。否则重试。
            # 或者，更直接：
            # 目标是使得 (self_id XOR random_id) 的结果，其最高有效位在第 bucket_index 位 (从右数)
            # 即 (self_id XOR random_id) 的值在 [2^bucket_index, 2^(bucket_index+1) - 1]
            
            # 构造一个在该 bucket 范围内的随机ID
            # 取 self_id, 将其第 (bucket_index) 位（从右数）之后的位保持不变，
            # 第 (bucket_index) 位设为1，之前的位设为0。这得到一个基准值。
            # 然后与 self_id 异或。
            # (这部分逻辑比较 tricky, 简单起见，可以用 self_id 异或一个特定模式的数)
            
            # 最简单(但不完美)的方法：取self_id，随机翻转几位，使其落在目标bucket
            # 或者直接用一个已知的节点ID，加上一些随机扰动。
            # 实际中，很多实现是取一个随机ID，然后find_node(random_id)，DHT网络会自动探索。
            # 对于填充特定bucket，可以取self_id，将其前缀部分保留，然后修改某一位以落入目标bucket，其余随机。
            # 简化：就用一个完全随机的ID，让网络自己去路由。
            # 或者，如果bucket为空，就用 (self_id XOR (1 << bucket_index)) 作为目标ID。
            # 这将确保目标ID与self_id的差异恰好在第bucket_index位。
            
            mask_int = 1 << bucket_index # 构造一个只在第 bucket_index 位为1的整数 (从右数)
            self_int = @self_id.unpack1('B*').to_i(2)
            target_int = self_int ^ mask_int # 与self_id异或
            
            # 将整数转回20字节二进制串
            target_bin_str = target_int.to_s(2).rjust(160, '0') # 确保160位
            [target_bin_str].pack('B*')
        end

      end # class RoutingTable
    end # module DHT
  end # module P2P
end # module Main