# app/service/P2P/enhanced_peer_manager.rb
require 'set'
require 'thread'
require 'ipaddr'
require_relative 'peer_connection'

module P2P
  class EnhancedPeerManager
    attr_reader :client, :active_connections, :potential_peers
    attr_reader :stats

    # Connection limits and timing
    MAX_CONNECTIONS = 50
    MIN_CONNECTIONS = 10
    CONNECTION_TIMEOUT = 30
    PEER_DISCOVERY_INTERVAL = 60
    
    # Choke algorithm constants
    UNCHOKE_SLOTS = 4
    OPTIMISTIC_UNCHOKE_INTERVAL = 30
    REGULAR_UNCHOKE_INTERVAL = 10
    
    def initialize(client)
      @client = client
      @logger = client.logger
      @mutex = Thread::Mutex.new
      
      # Connection management
      @active_connections = {}  # "ip:port" => PeerConnection
      @potential_peers = Set.new  # Set of {ip:, port:} hashes
      @connecting_peers = Set.new  # IPs currently being connected to
      @failed_peers = {}  # "ip:port" => failure_count
      
      # Statistics and tracking
      @stats = PeerManagerStats.new
      @bandwidth_manager = BandwidthManager.new
      @choke_manager = ChokeManager.new(self)
      
      # Background threads
      @running = false
      @management_thread = nil
      @discovery_thread = nil
    end

    def start
      return if @running
      
      @mutex.synchronize do
        @running = true
        @stats.start_time = Time.now
        
        @management_thread = Thread.new { connection_management_loop }
        @discovery_thread = Thread.new { peer_discovery_loop }
        
        [@management_thread, @discovery_thread].each do |thread|
          thread.abort_on_exception = true
        end
      end
      
      log(:info, "Peer manager started")
    end

    def stop
      @mutex.synchronize do
        return unless @running
        @running = false
      end
      
      # Stop all connections
      disconnect_all_peers
      
      # Stop background threads
      [@management_thread, @discovery_thread].each(&:kill)
      
      log(:info, "Peer manager stopped")
    end

    def add_potential_peer(peer_info)
      return unless peer_info[:ip] && peer_info[:port]
      return if local_ip?(peer_info[:ip])  # Don't connect to ourselves
      
      peer_key = "#{peer_info[:ip]}:#{peer_info[:port]}"
      
      @mutex.synchronize do
        # Skip if already connected or connecting
        return if @active_connections.key?(peer_key) || @connecting_peers.include?(peer_key)
        
        # Skip if recently failed too many times
        if @failed_peers[peer_key] && @failed_peers[peer_key] > 3
          return
        end
        
        @potential_peers.add(peer_info)
      end
      
      log(:debug, "Added potential peer: #{peer_key}")
    end

    def add_peers(peers_list)
      peers_list.each { |peer| add_potential_peer(peer) }
    end

    def disconnect_all_peers
      @mutex.synchronize do
        @active_connections.each_value(&:disconnect)
        @active_connections.clear
        @connecting_peers.clear
      end
    end

    def active_connections_count
      @mutex.synchronize { @active_connections.size }
    end

    def connected_peer_count
      @mutex.synchronize do
        @active_connections.count { |_, conn| conn.connected? && conn.handshake_completed? }
      end
    end

    def broadcast_have_message(piece_index)
      @mutex.synchronize do
        @active_connections.each_value do |conn|
          if conn.connected? && conn.handshake_completed?
            conn.send_have(piece_index)
          end
        end
      end
      
      @stats.have_messages_sent += 1
    end

    def request_needed_pieces(sorted_needed_pieces)
      return if sorted_needed_pieces.empty?
      
      suitable_peers = find_suitable_peers_for_requests
      return if suitable_peers.empty?
      
      requests_distributed = 0
      
      suitable_peers.each do |peer|
        peer_requests = select_requests_for_peer(peer, sorted_needed_pieces)
        next if peer_requests.empty?
        
        peer.request_pieces_if_needed(peer_requests)
        requests_distributed += peer_requests.size
        
        break if requests_distributed >= 50  # Limit total requests per cycle
      end
      
      @stats.piece_requests_sent += requests_distributed if requests_distributed > 0
    end

    def all_peer_bitfields
      @mutex.synchronize do
        @active_connections.values
          .select { |conn| conn.handshake_completed? && conn.bitfield }
          .map(&:bitfield)
      end
    end

    def total_bytes_uploaded
      @mutex.synchronize do
        @active_connections.values.sum(&:bytes_uploaded)
      end
    end

    def total_bytes_downloaded
      @mutex.synchronize do
        @active_connections.values.sum(&:bytes_downloaded)
      end
    end

    def current_download_speed
      @bandwidth_manager.current_download_speed
    end

    def current_upload_speed
      @bandwidth_manager.current_upload_speed
    end

    def record_download_bytes(bytes)
      @bandwidth_manager.record_download(bytes)
      @stats.total_downloaded += bytes
    end

    def record_upload_bytes(bytes)
      @bandwidth_manager.record_upload(bytes)
      @stats.total_uploaded += bytes
    end

    def peer_manager_stats
      @mutex.synchronize do
        {
          active_connections: @active_connections.size,
          potential_peers: @potential_peers.size,
          failed_peers: @failed_peers.size,
          download_speed: current_download_speed,
          upload_speed: current_upload_speed,
          **@stats.to_hash
        }
      end
    end

    # Callback handlers
    def handle_peer_connected(peer)
      peer_key = "#{peer.remote_ip}:#{peer.remote_port}"
      
      @mutex.synchronize do
        @connecting_peers.delete(peer_key)
        @active_connections[peer_key] = peer
        @failed_peers.delete(peer_key)  # Reset failure count on success
      end
      
      @stats.successful_connections += 1
      log(:info, "Peer connected: #{peer_key}")
    end

    def handle_peer_disconnected(peer)
      peer_key = "#{peer.remote_ip}:#{peer.remote_port}"
      
      @mutex.synchronize do
        @active_connections.delete(peer_key)
        @connecting_peers.delete(peer_key)
      end
      
      log(:info, "Peer disconnected: #{peer_key}")
    end

    def handle_connection_failed(peer_info, reason)
      peer_key = "#{peer_info[:ip]}:#{peer_info[:port]}"
      
      @mutex.synchronize do
        @connecting_peers.delete(peer_key)
        @failed_peers[peer_key] = (@failed_peers[peer_key] || 0) + 1
      end
      
      @stats.failed_connections += 1
      log(:debug, "Connection failed to #{peer_key}: #{reason}")
    end

    private

    def connection_management_loop
      while @running
        begin
          manage_connections
          @choke_manager.optimize_choke_status
          cleanup_old_data
          
          sleep(5)  # Run every 5 seconds
        rescue => e
          log(:error, "Error in connection management: #{e.message}")
          sleep(5)
        end
      end
    end

    def peer_discovery_loop
      while @running
        begin
          request_more_peers_if_needed
          sleep(PEER_DISCOVERY_INTERVAL)
        rescue => e
          log(:error, "Error in peer discovery: #{e.message}")
          sleep(30)
        end
      end
    end

    def manage_connections
      # Remove disconnected peers
      cleanup_disconnected_peers
      
      # Connect to new peers if needed
      connect_to_new_peers_if_needed
      
      # Update connection statistics
      update_connection_stats
    end

    def cleanup_disconnected_peers
      disconnected_keys = []
      
      @mutex.synchronize do
        @active_connections.each do |key, conn|
          unless conn.connected?
            disconnected_keys << key
          end
        end
        
        disconnected_keys.each do |key|
          @active_connections.delete(key)
        end
      end
    end

    def connect_to_new_peers_if_needed
      current_count = active_connections_count
      target_connections = calculate_target_connections
      
      return if current_count >= target_connections
      
      needed_connections = target_connections - current_count - @connecting_peers.size
      return if needed_connections <= 0
      
      peers_to_connect = select_peers_to_connect(needed_connections)
      peers_to_connect.each { |peer| initiate_peer_connection(peer) }
    end

    def calculate_target_connections
      # Dynamic connection target based on download state
      if @client.piece_manager&.all_pieces_downloaded?
        # When seeding, maintain fewer connections
        [MAX_CONNECTIONS / 2, MIN_CONNECTIONS].max
      else
        # When downloading, maintain more connections
        MAX_CONNECTIONS
      end
    end

    def select_peers_to_connect(count)
      available_peers = @mutex.synchronize do
        @potential_peers.reject do |peer|
          peer_key = "#{peer[:ip]}:#{peer[:port]}"
          @active_connections.key?(peer_key) || 
          @connecting_peers.include?(peer_key) ||
          (@failed_peers[peer_key] && @failed_peers[peer_key] > 3)
        end
      end
      
      # Prioritize peers we haven't tried yet
      available_peers.take(count)
    end

    def initiate_peer_connection(peer_info)
      peer_key = "#{peer_info[:ip]}:#{peer_info[:port]}"
      
      @mutex.synchronize do
        @connecting_peers.add(peer_key)
      end
      
      Thread.new do
        begin
          peer_connection = PeerConnection.new(peer_info[:ip], peer_info[:port], @client)
          
          if peer_connection.connect
            peer_connection.start_communication_thread
            handle_peer_connected(peer_connection)
          else
            handle_connection_failed(peer_info, "Connection failed")
          end
          
        rescue => e
          handle_connection_failed(peer_info, e.message)
        end
      end
      
      log(:debug, "Initiating connection to #{peer_key}")
    end

    def find_suitable_peers_for_requests
      @mutex.synchronize do
        @active_connections.values.select do |peer|
          peer.connected? &&
          peer.handshake_completed? &&
          !peer.am_choked_by_peer? &&
          peer.bitfield &&
          !peer.bitfield.all?(false)  # Peer has at least one piece
        end
      end
    end

    def select_requests_for_peer(peer, sorted_needed_pieces)
      return [] unless peer.bitfield
      
      suitable_requests = sorted_needed_pieces.select do |request|
        piece_index = request[:piece_index]
        piece_index < peer.bitfield.size && peer.bitfield[piece_index]
      end
      
      # Limit requests per peer to avoid overwhelming
      suitable_requests.take(10)
    end

    def request_more_peers_if_needed
      # Request peers from DHT if we don't have enough
      if @potential_peers.size < MIN_CONNECTIONS * 2 && @client.dht_node
        @client.dht_node.find_peers(@client.info_hash_bytes)
      end
      
      # Request peers from trackers if available
      if @potential_peers.size < MIN_CONNECTIONS && @client.tracker_clients
        @client.tracker_clients.each(&:announce)
      end
    end

    def cleanup_old_data
      cutoff_time = Time.now - 3600  # 1 hour
      
      @mutex.synchronize do
        # Clean up old failed peer records
        @failed_peers.select! { |key, count| count < 5 }
        
        # Remove very old potential peers that haven't been tried
        # This prevents the set from growing indefinitely
        if @potential_peers.size > MAX_CONNECTIONS * 3
          @potential_peers = @potential_peers.to_a.sample(MAX_CONNECTIONS * 2).to_set
        end
      end
    end

    def update_connection_stats
      @stats.update_connection_counts(
        active_connections_count,
        @potential_peers.size,
        @connecting_peers.size
      )
    end

    def local_ip?(ip)
      # Check if IP is localhost or private network
      return true if ip == '127.0.0.1' || ip == '::1'
      
      begin
        addr = IPAddr.new(ip)
        addr.private?
      rescue IPAddr::InvalidAddressError
        false
      end
    end

    def log(level, message)
      @logger&.send(level, "[PeerManager] #{message}")
    end

    # Statistics tracking class
    class PeerManagerStats
      attr_accessor :start_time, :successful_connections, :failed_connections
      attr_accessor :total_downloaded, :total_uploaded, :piece_requests_sent
      attr_accessor :have_messages_sent, :choke_optimizations

      def initialize
        @start_time = Time.now
        @successful_connections = 0
        @failed_connections = 0
        @total_downloaded = 0
        @total_uploaded = 0
        @piece_requests_sent = 0
        @have_messages_sent = 0
        @choke_optimizations = 0
        @connection_counts = []
      end

      def update_connection_counts(active, potential, connecting)
        @connection_counts << {
          time: Time.now,
          active: active,
          potential: potential,
          connecting: connecting
        }
        
        # Keep only last 100 entries
        @connection_counts = @connection_counts.last(100)
      end

      def uptime
        Time.now - @start_time
      end

      def success_rate
        total_attempts = @successful_connections + @failed_connections
        return 0.0 if total_attempts == 0
        (@successful_connections.to_f / total_attempts * 100).round(1)
      end

      def to_hash
        {
          uptime: uptime,
          successful_connections: @successful_connections,
          failed_connections: @failed_connections,
          success_rate: success_rate,
          total_downloaded: @total_downloaded,
          total_uploaded: @total_uploaded,
          piece_requests_sent: @piece_requests_sent,
          have_messages_sent: @have_messages_sent,
          choke_optimizations: @choke_optimizations
        }
      end
    end
  end

  # Bandwidth management and rate limiting
  class BandwidthManager
    MEASUREMENT_WINDOW = 10  # seconds
    
    def initialize
      @download_measurements = []
      @upload_measurements = []
      @mutex = Thread::Mutex.new
    end

    def record_download(bytes)
      @mutex.synchronize do
        @download_measurements << [Time.now, bytes]
        cleanup_old_measurements(@download_measurements)
      end
    end

    def record_upload(bytes)
      @mutex.synchronize do
        @upload_measurements << [Time.now, bytes]
        cleanup_old_measurements(@upload_measurements)
      end
    end

    def current_download_speed
      @mutex.synchronize do
        calculate_speed(@download_measurements)
      end
    end

    def current_upload_speed
      @mutex.synchronize do
        calculate_speed(@upload_measurements)
      end
    end

    private

    def cleanup_old_measurements(measurements)
      cutoff_time = Time.now - MEASUREMENT_WINDOW
      measurements.reject! { |time, _| time < cutoff_time }
    end

    def calculate_speed(measurements)
      return 0.0 if measurements.empty?
      
      cleanup_old_measurements(measurements)
      return 0.0 if measurements.empty?
      
      total_bytes = measurements.sum { |_, bytes| bytes }
      time_span = measurements.last[0] - measurements.first[0]
      time_span = MEASUREMENT_WINDOW if time_span > MEASUREMENT_WINDOW
      time_span = 1.0 if time_span < 1.0
      
      (total_bytes / time_span).round(2)
    end
  end

  # Enhanced choke/unchoke algorithm
  class ChokeManager
    def initialize(peer_manager)
      @peer_manager = peer_manager
      @client = peer_manager.client
      @logger = peer_manager.instance_variable_get(:@logger)
      
      @last_regular_unchoke = Time.now
      @last_optimistic_unchoke = Time.now
      @optimistically_unchoked_peer = nil
      
      @unchoke_history = {}  # peer_key => [upload_speeds]
    end

    def optimize_choke_status
      current_time = Time.now
      
      # Regular unchoke optimization
      # 使用 EnhancedPeerManager 的常量
      if current_time - @last_regular_unchoke >= EnhancedPeerManager::REGULAR_UNCHOKE_INTERVAL
        perform_regular_unchoke
        @last_regular_unchoke = current_time
        @peer_manager.stats.choke_optimizations += 1
      end
      
      # Optimistic unchoke
      # 使用 EnhancedPeerManager 的常量
      if current_time - @last_optimistic_unchoke >= EnhancedPeerManager::OPTIMISTIC_UNCHOKE_INTERVAL
        perform_optimistic_unchoke
        @last_optimistic_unchoke = current_time
      end
    end

    private

    def perform_regular_unchoke
      interested_peers = find_interested_peers
      return if interested_peers.empty?
      
      # Sort peers by their contribution (upload speed to us when downloading, 
      # or download speed from us when seeding)
      sorted_peers = if @client.piece_manager&.all_pieces_downloaded?
        # When seeding, prioritize peers that download fast from us
        interested_peers.sort_by { |peer| -peer.download_rate_from_us }
      else
        # When downloading, prioritize peers that upload fast to us  
        interested_peers.sort_by { |peer| -peer.upload_rate_to_us }
      end
      
      # Select top peers for unchoke
      # 使用 EnhancedPeerManager 的常量
      peers_to_unchoke = sorted_peers.take(EnhancedPeerManager::UNCHOKE_SLOTS)
      peers_to_choke = interested_peers - peers_to_unchoke
      
      # Don't choke the optimistically unchoked peer
      if @optimistically_unchoked_peer && peers_to_choke.include?(@optimistically_unchoked_peer)
        peers_to_choke.delete(@optimistically_unchoked_peer)
      end
      
      # Apply choke/unchoke decisions
      peers_to_unchoke.each(&:unchoke_peer)
      peers_to_choke.each(&:choke_peer)
      
      log(:debug, "Regular unchoke: #{peers_to_unchoke.size} unchoked, #{peers_to_choke.size} choked")
    end

    def perform_optimistic_unchoke
      # Find peers that are interested but choked
      choked_interested_peers = find_interested_peers.select do |peer|
        peer.peer_is_choked_by_me? && peer != @optimistically_unchoked_peer
      end
      
      return if choked_interested_peers.empty?
      
      # Choke the previous optimistic peer if it exists
      if @optimistically_unchoked_peer
        @optimistically_unchoked_peer.choke_peer
      end
      
      # Select a new peer randomly for optimistic unchoke
      @optimistically_unchoked_peer = choked_interested_peers.sample
      @optimistically_unchoked_peer.unchoke_peer
      
      log(:debug, "Optimistic unchoke: #{@optimistically_unchoked_peer.remote_ip}:#{@optimistically_unchoked_peer.remote_port}")
    end

    def find_interested_peers
      @peer_manager.active_connections.values.select do |peer|
        peer.connected? && 
        peer.handshake_completed? && 
        peer.is_interested_in_me?
      end
    end

    def log(level, message)
      @logger&.send(level, "[ChokeManager] #{message}")
    end
  end
end