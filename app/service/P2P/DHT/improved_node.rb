# app/service/P2P/DHT/improved_node.rb
require 'socket'
require 'bencode'
require 'openssl'
require 'set'
require 'ipaddr'
require 'resolv'

module P2P
  module DHT
    class ImprovedNode
      attr_reader :node_id, :port, :routing_table, :token_secret
      attr_accessor :on_get_peers_response

      # Enhanced bootstrap nodes with more reliable sources
      BOOTSTRAP_NODES = [
        "router.utorrent.com:6881",
        "router.bittorrent.com:6881", 
        "dht.transmissionbt.com:6881",
        "dht.aelitis.com:6881",
        "router.bitcomet.com:6881",
        "dht.libtorrent.org:25401"
      ].freeze

      # Protocol constants
      K = 8                    # K-bucket size
      TID_LENGTH = 4          # Transaction ID length
      MAX_PACKET_SIZE = 1400  # Maximum UDP packet size
      BOOTSTRAP_TIMEOUT = 30   # Bootstrap timeout in seconds
      
      # Rate limiting constants
      MAX_QUERIES_PER_SECOND = 100
      MAX_QUERIES_PER_IP_PER_SECOND = 20
      
      # Security constants
      MAX_NODES_PER_RESPONSE = 16  # Limit nodes in responses
      TOKEN_LIFETIME = 600         # 10 minutes token lifetime

      def initialize(port:, node_id: nil, config: {})
        @node_id = node_id || generate_secure_node_id
        @port = port
        @config = default_config.merge(config)
        @logger = @config[:logger] || create_default_logger
        
        log(:info, "Initializing enhanced DHT node ID: #{@node_id.unpack1('H*')}, port: #{@port}")

        @routing_table = EnhancedRoutingTable.new(@node_id, @logger, @config)
        @socket = nil
        @running = false
        
        @query_manager = EnhancedQueryManager.new(self)
        @security_manager = SecurityManager.new(@logger)
        @rate_limiter = RateLimiter.new(MAX_QUERIES_PER_SECOND, MAX_QUERIES_PER_IP_PER_SECOND)
        
        @token_secret = SecureRandom.random_bytes(20)
        @token_secret_alternate = nil
        @last_token_rotation = Time.now
        
        @on_get_peers_response = nil
        @peer_storage = {}
        @stats = NodeStats.new
        
        @mutex = Thread::Mutex.new
        @shutdown_requested = false
      end

      def start
        return if @running
        
        @mutex.synchronize do
          return if @running
          @running = true
        end
        
        begin
          setup_socket
          start_background_threads
          bootstrap_with_timeout
          log(:info, "DHT node started successfully")
        rescue => e
          log(:error, "Failed to start DHT node: #{e.message}")
          stop
          raise
        end
      end

      def stop
        @mutex.synchronize do
          return unless @running
          @shutdown_requested = true
          @running = false
        end
        
        cleanup_resources
        log(:info, "DHT node stopped")
      end

      def find_peers(info_hash_bytes)
        validate_info_hash!(info_hash_bytes)
        log(:info, "Starting enhanced peer discovery for #{info_hash_bytes.unpack1('H*')}")
        
        initial_nodes = @routing_table.find_closest_nodes(info_hash_bytes, K)
        if initial_nodes.empty?
          log(:warn, "No nodes in routing table, using bootstrap nodes")
          initial_nodes = get_bootstrap_nodes
        end
        
        EnhancedIterativeFinder.new(self, info_hash_bytes, :get_peers, initial_nodes).start
      end

      def announce_peer(info_hash_bytes, port, token = nil)
        validate_info_hash!(info_hash_bytes)
        nodes = @routing_table.find_closest_nodes(info_hash_bytes, K)
        
        nodes.each do |node|
          if token
            send_announce_peer(node.ip, node.port, info_hash_bytes, port, token)
          else
            # First get token, then announce
            send_get_peers(node.ip, node.port, info_hash_bytes) do |response, ip, port_num, error|
              if response && response['token']
                send_announce_peer(ip, port_num, info_hash_bytes, port, response['token'])
              end
            end
          end
        end
      end

      def node_info
        {
          node_id: @node_id.unpack1('H*'),
          port: @port,
          routing_table_size: @routing_table.total_nodes,
          peers_stored: @peer_storage.size,
          stats: @stats.to_hash
        }
      end

      private

      def generate_secure_node_id
        # Generate cryptographically secure node ID
        # Should be random for security but can include some entropy from system
        entropy = [
          Socket.gethostname,
          Process.pid,
          Time.now.to_f,
          SecureRandom.random_bytes(8)
        ].join
        
        OpenSSL::Digest::SHA1.digest(entropy)[0, 20]
      end

      def default_config
        {
          bootstrap_timeout: BOOTSTRAP_TIMEOUT,
          maintenance_interval: 15 * 60,  # 15 minutes
          bucket_refresh_interval: 15 * 60,
          max_peer_age: 30 * 60,  # 30 minutes
          enable_security_extensions: true,
          max_nodes_per_bucket: K,
          logger: nil
        }
      end

      def create_default_logger
        logger = Logger.new(STDOUT)
        logger.level = Logger::INFO
        logger.formatter = proc do |severity, datetime, progname, msg|
          "[#{datetime.strftime('%Y-%m-%d %H:%M:%S')}] #{severity} [DHT]: #{msg}\n"
        end
        logger
      end

      def setup_socket
        @socket = UDPSocket.new
        @socket.setsockopt(Socket::SOL_SOCKET, Socket::SO_REUSEADDR, 1)
        @socket.bind('0.0.0.0', @port)
        log(:info, "UDP socket bound to 0.0.0.0:#{@port}")
      end

      def start_background_threads
        @listener_thread = Thread.new { message_listener_loop }
        @maintenance_thread = Thread.new { maintenance_loop }
        @token_rotation_thread = Thread.new { token_rotation_loop }
        
        [@listener_thread, @maintenance_thread, @token_rotation_thread].each do |thread|
          thread.abort_on_exception = true
        end
      end

      def message_listener_loop
        while @running
          begin
            ready = IO.select([@socket], nil, nil, 1.0)
            next unless ready
            
            data, addr_info = @socket.recvfrom_nonblock(MAX_PACKET_SIZE)
            remote_ip = addr_info[3]
            remote_port = addr_info[1]
            
            # Rate limiting check
            unless @rate_limiter.allow_request?(remote_ip)
              @stats.increment(:rate_limited_packets)
              next
            end
            
            Thread.new { handle_message_safely(data, remote_ip, remote_port) }
            
          rescue IO::WaitReadable
            # Socket not ready, continue loop
          rescue => e
            log(:error, "Error in message listener: #{e.message}")
            break if @shutdown_requested
          end
        end
      end

      def handle_message_safely(data, remote_ip, remote_port)
        @stats.increment(:packets_received)
        
        # Basic packet validation
        return unless validate_packet(data, remote_ip, remote_port)
        
        # Security checks
        return unless @security_manager.validate_source(remote_ip, remote_port)
        
        message = BEncode.load(data)
        handle_krpc_message(message, remote_ip, remote_port)
        
      rescue BEncode::DecodeError => e
        @stats.increment(:malformed_packets)
        log(:debug, "Malformed packet from #{remote_ip}:#{remote_port}: #{e.message}")
      rescue => e
        @stats.increment(:packet_errors)
        log(:error, "Error handling packet from #{remote_ip}:#{remote_port}: #{e.message}")
      end

      def validate_packet(data, remote_ip, remote_port)
        # Basic validation
        return false if data.nil? || data.empty?
        return false if data.bytesize > MAX_PACKET_SIZE
        
        # IP validation
        begin
          IPAddr.new(remote_ip)
        rescue IPAddr::InvalidAddressError
          @stats.increment(:invalid_source_packets)
          return false
        end
        
        true
      end

      def handle_krpc_message(message, remote_ip, remote_port)
        return unless message.is_a?(Hash)
        
        tid = message['t']
        msg_type = message['y']
        
        return unless tid && msg_type
        
        # Update node information if present
        update_node_from_message(message, remote_ip, remote_port)
        
        case msg_type
        when 'q'  # Query
          handle_query(message['q'], message['a'], tid, remote_ip, remote_port)
        when 'r'  # Response  
          @query_manager.handle_response(tid, message['r'], remote_ip, remote_port)
        when 'e'  # Error
          @query_manager.handle_error(tid, message['e'], remote_ip, remote_port)
        else
          log(:debug, "Unknown message type: #{msg_type}")
        end
      end

      def update_node_from_message(message, remote_ip, remote_port)
        sender_id = nil
        
        if message['a'] && message['a']['id']
          sender_id = message['a']['id']
        elsif message['r'] && message['r']['id']  
          sender_id = message['r']['id']
        end
        
        if sender_id && sender_id.bytesize == 20
          # Validate node ID if security extensions enabled
          if @config[:enable_security_extensions]
            return unless @security_manager.validate_node_id(sender_id, remote_ip)
          end
          
          node = EnhancedRemoteNode.new(sender_id, remote_ip, remote_port, @logger)
          @routing_table.add_node(node)
        end
      end

      def handle_query(query_type, args, tid, remote_ip, remote_port)
        return unless args && args['id']
        
        @stats.increment(:queries_received)
        sender_id = args['id']
        
        log(:debug, "Handling #{query_type} from #{remote_ip}:#{remote_port}")
        
        response_args = { 'id' => @node_id }
        
        case query_type
        when "ping"
          handle_ping_query(response_args, tid, remote_ip, remote_port)
        when "find_node"
          handle_find_node_query(args, response_args, tid, remote_ip, remote_port)
        when "get_peers"
          handle_get_peers_query(args, response_args, tid, remote_ip, remote_port)
        when "announce_peer"
          handle_announce_peer_query(args, response_args, tid, remote_ip, remote_port)
        else
          send_error_response(tid, 204, "Method Unknown", remote_ip, remote_port)
        end
      end

      def handle_ping_query(response_args, tid, remote_ip, remote_port)
        send_response(tid, response_args, remote_ip, remote_port)
        @stats.increment(:ping_queries)
      end

      def handle_find_node_query(args, response_args, tid, remote_ip, remote_port)
        target_id = args['target']
        return send_error_response(tid, 203, "Invalid target", remote_ip, remote_port) unless target_id&.bytesize == 20
        
        closest_nodes = @routing_table.find_closest_nodes(target_id, MAX_NODES_PER_RESPONSE)
        response_args['nodes'] = encode_compact_node_info(closest_nodes)
        
        send_response(tid, response_args, remote_ip, remote_port)
        @stats.increment(:find_node_queries)
      end

      def handle_get_peers_query(args, response_args, tid, remote_ip, remote_port)
        info_hash = args['info_hash']
        return send_error_response(tid, 203, "Invalid info_hash", remote_ip, remote_port) unless info_hash&.bytesize == 20
        
        response_args['token'] = generate_token(remote_ip, remote_port, info_hash)
        
        if @peer_storage[info_hash] && !@peer_storage[info_hash].empty?
          # Return stored peers
          peers = @peer_storage[info_hash].select { |peer| peer[:last_seen] > Time.now - @config[:max_peer_age] }
          response_args['values'] = peers.map { |peer| encode_peer_info(peer) }
          log(:debug, "Returning #{peers.size} peers for #{info_hash.unpack1('H*')}")
        else
          # Return closest nodes
          closest_nodes = @routing_table.find_closest_nodes(info_hash, MAX_NODES_PER_RESPONSE)
          response_args['nodes'] = encode_compact_node_info(closest_nodes)
        end
        
        send_response(tid, response_args, remote_ip, remote_port)
        @stats.increment(:get_peers_queries)
      end

      def handle_announce_peer_query(args, response_args, tid, remote_ip, remote_port)
        info_hash = args['info_hash']
        port = args['port']
        token = args['token']
        implied_port = args['implied_port']
        
        # Validate required fields
        return send_error_response(tid, 203, "Missing required fields", remote_ip, remote_port) unless 
          info_hash&.bytesize == 20 && port && token
        
        # Validate token
        unless validate_token(token, remote_ip, remote_port, info_hash)
          @stats.increment(:invalid_tokens)
          return send_error_response(tid, 203, "Invalid token", remote_ip, remote_port)
        end
        
        # Store peer info
        actual_port = (implied_port == 1) ? remote_port : port
        store_peer_info(info_hash, remote_ip, actual_port)
        
        send_response(tid, response_args, remote_ip, remote_port)
        @stats.increment(:announce_peer_queries)
        
        log(:info, "Stored peer #{remote_ip}:#{actual_port} for #{info_hash.unpack1('H*')}")
      end

      def send_response(tid, args, ip, port)
        message = {
          't' => tid,
          'y' => 'r', 
          'r' => args
        }
        send_message(message, ip, port)
        @stats.increment(:responses_sent)
      end

      def send_error_response(tid, code, message_text, ip, port)
        message = {
          't' => tid,
          'y' => 'e',
          'e' => [code, message_text]
        }
        send_message(message, ip, port)
        @stats.increment(:errors_sent)
      end

      def send_message(message, ip, port)
        data = BEncode.dump(message)
        @socket.send(data, 0, ip, port)
      rescue => e
        log(:error, "Failed to send message to #{ip}:#{port}: #{e.message}")
      end

      def generate_token(ip, port, info_hash)
        # Enhanced token generation with IP validation and time-based rotation
        current_secret = @token_secret
        time_slot = Time.now.to_i / (TOKEN_LIFETIME / 2)  # 5-minute slots
        
        data = [ip, port, info_hash, time_slot, current_secret].join
        OpenSSL::Digest::SHA1.digest(data)[0, 8]
      end

      def validate_token(token, ip, port, info_hash)
        current_time_slot = Time.now.to_i / (TOKEN_LIFETIME / 2)
        
        # Check current and previous time slot with both secrets
        [-1, 0].each do |time_offset|
          [[@token_secret], [@token_secret_alternate]].flatten.compact.each do |secret|
            time_slot = current_time_slot + time_offset
            data = [ip, port, info_hash, time_slot, secret].join
            expected_token = OpenSSL::Digest::SHA1.digest(data)[0, 8]
            return true if token == expected_token
          end
        end
        
        false
      end

      def store_peer_info(info_hash, ip, port)
        @peer_storage[info_hash] ||= []
        
        # Remove old entries for this IP:port
        @peer_storage[info_hash].reject! { |peer| peer[:ip] == ip && peer[:port] == port }
        
        # Add new entry
        @peer_storage[info_hash] << {
          ip: ip,
          port: port,
          last_seen: Time.now
        }
        
        # Limit storage per info_hash
        if @peer_storage[info_hash].size > 100
          @peer_storage[info_hash] = @peer_storage[info_hash].sort_by { |p| p[:last_seen] }.last(100)
        end
      end

      def encode_compact_node_info(nodes)
        nodes.map do |node|
          ip_bytes = IPAddr.new(node.ip).hton
          port_bytes = [node.port].pack('n')
          node.id + ip_bytes + port_bytes
        end.join
      end

      def encode_peer_info(peer)
        ip_bytes = IPAddr.new(peer[:ip]).hton  
        port_bytes = [peer[:port]].pack('n')
        ip_bytes + port_bytes
      end

      def validate_info_hash!(info_hash)
        raise ArgumentError, "Invalid info_hash" unless info_hash&.bytesize == 20
      end

      def bootstrap_with_timeout
        log(:info, "Starting bootstrap process")
        
        bootstrap_completed = false
        timeout_thread = Thread.new do
          sleep(@config[:bootstrap_timeout])
          unless bootstrap_completed
            log(:warn, "Bootstrap timeout reached")
          end
        end
        
        BOOTSTRAP_NODES.each do |node_addr|
          host, port_str = node_addr.split(':')
          begin
            Resolv.getaddresses(host).each do |ip|
              next unless IPAddr.new(ip).ipv4?
              send_find_node(ip, port_str.to_i, @node_id)
              @stats.increment(:bootstrap_queries_sent)
            end
          rescue => e
            log(:debug, "Failed to resolve bootstrap node #{host}: #{e.message}")
          end
        end
        
        # Wait a bit for responses
        sleep(5)
        bootstrap_completed = true
        timeout_thread.kill
        
        log(:info, "Bootstrap completed, routing table size: #{@routing_table.total_nodes}")
      end

      def get_bootstrap_nodes
        nodes = []
        BOOTSTRAP_NODES.each do |node_addr|
          host, port_str = node_addr.split(':')
          begin
            ip = Resolv.getaddresses(host).find { |addr| IPAddr.new(addr).ipv4? }
            if ip
              nodes << EnhancedRemoteNode.new(nil, ip, port_str.to_i, @logger)
            end
          rescue => e
            log(:debug, "Cannot resolve #{host}: #{e.message}")
          end
        end
        nodes
      end

      def maintenance_loop
        loop do
          break unless @running
          
          begin
            perform_maintenance
            sleep(@config[:maintenance_interval])
          rescue => e
            log(:error, "Error in maintenance loop: #{e.message}")
            break if @shutdown_requested
          end
        end
      end

      def perform_maintenance
        log(:debug, "Performing DHT maintenance")
        
        # Clean old peers
        clean_old_peers
        
        # Refresh routing table
        # 注意：perform_maintenance 现在在锁外执行回调，避免递归锁
        @routing_table.perform_maintenance do |node|
          send_ping(node.ip, node.port) do |response, _ip, _port, error|
            if response
              node.mark_responsive
              # 如果节点响应，可能需要更新路由表（但不在锁内执行）
              # add_node 会在需要时被调用，但不在维护循环的回调中
            else
              node.mark_unresponsive
            end
          end
        end
        
        # Fill empty buckets
        @routing_table.fill_empty_buckets do |target_id|
          find_nodes_iterative(target_id)
        end
        
        @stats.maintenance_cycles += 1
      end

      def clean_old_peers
        cutoff_time = Time.now - @config[:max_peer_age]
        
        @peer_storage.each do |info_hash, peers|
          peers.reject! { |peer| peer[:last_seen] < cutoff_time }
          @peer_storage.delete(info_hash) if peers.empty?
        end
      end

      def token_rotation_loop
        loop do
          break unless @running
          
          sleep(TOKEN_LIFETIME / 2)
          next unless @running
          
          @token_secret_alternate = @token_secret
          @token_secret = SecureRandom.random_bytes(20)
          @last_token_rotation = Time.now
          
          log(:debug, "Rotated token secrets")
        end
      end

      def cleanup_resources
        [@listener_thread, @maintenance_thread, @token_rotation_thread].each do |thread|
          thread&.kill
        end
        
        @socket&.close
        @query_manager&.shutdown
        
        log(:info, "Resources cleaned up")
      end

      def log(level, message)
        @logger.send(level, message) if @logger
      end

      # Public query methods - must be public for external callers
      public

      def send_ping(ip, port, &callback)
        @query_manager.send_query("ping", {}, ip, port, &callback)
      end

      def send_find_node(ip, port, target_id, &callback)
        @query_manager.send_query("find_node", { 'target' => target_id }, ip, port, &callback)
      end

      def send_get_peers(ip, port, info_hash, &callback)
        @query_manager.send_query("get_peers", { 'info_hash' => info_hash }, ip, port, &callback)
      end

      def send_announce_peer(ip, port, info_hash, peer_port, token, &callback)
        args = {
          'info_hash' => info_hash,
          'port' => peer_port,
          'token' => token
        }
        @query_manager.send_query("announce_peer", args, ip, port, &callback)
      end

      def find_nodes_iterative(target_id)
        initial_nodes = @routing_table.find_closest_nodes(target_id, K)
        EnhancedIterativeFinder.new(self, target_id, :find_node, initial_nodes).start
      end
    end
  end
end