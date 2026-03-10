# app/service/P2P/enhanced_client.rb
require 'socket'
require 'openssl'
require 'bencode'
require 'logger'
require 'pathname'
require 'securerandom'
require 'set'
require 'ipaddr'

# Load all enhanced P2P components
require_relative 'metadata'
require_relative 'peer_connection'
require_relative 'piece_manager'
require_relative 'enhanced_peer_manager'
require_relative 'enhanced_tracker_client'
require_relative 'DHT/improved_node'

module P2P
  class EnhancedClient
    attr_reader :info_hash, :peer_id, :trackers, :download_directory, :port
    attr_reader :metadata, :piece_manager, :peer_manager, :dht_node
    attr_reader :logger, :info_hash_bytes, :callbacks, :config
    attr_reader :tracker_clients, :stats

    # Client states
    STATES = %w[initializing fetching_metadata downloading seeding completed error stopped].freeze
    
    # Default configuration
    DEFAULT_CONFIG = {
      max_peers: 50,
      min_peers: 10,
      listening_port: 6881,
      enable_dht: true,
      enable_upnp: false,
      download_rate_limit: 0,  # 0 = unlimited
      upload_rate_limit: 0,
      metadata_timeout: 300,   # 5 minutes
      piece_timeout: 60,       # 1 minute
      connection_timeout: 30,
      max_retries: 3,
      user_agent: 'Enhanced Ruby BitTorrent Client 1.0'
    }.freeze

    def initialize(options)
      validate_options!(options)
      
      @info_hash_hex = options[:info_hash].downcase
      @info_hash_bytes = [@info_hash_hex].pack('H*')
      @trackers = options[:trackers] || []
      @download_directory = Pathname.new(options[:download_directory])
      @callbacks = extract_callbacks(options)
      @config = DEFAULT_CONFIG.merge(options[:config] || {})
      @port = @config[:listening_port]

      # Initialize logger
      @logger = options[:logger] || create_default_logger
      log(:info, "Enhanced P2P client initializing for info_hash: #{@info_hash_hex}")

      # Generate secure peer ID
      @peer_id = generate_peer_id

      # Initialize state
      @state = 'initializing'
      # 如果提供了初始元数据（例如从torrent文件加载），直接使用
      @metadata = options[:initial_metadata]
      @piece_manager = nil
      @running = false
      @start_time = nil
      
      # Thread management
      @main_thread = nil
      @metadata_fetched_event = Thread::ConditionVariable.new
      @mutex = Thread::Mutex.new
      
      # Statistics
      @stats = ClientStats.new
      
      # Initialize components (but don't start them yet)
      initialize_components
      
      log(:info, "Enhanced P2P client initialized with peer ID: #{@peer_id[0..15]}...")
    end

    def start!
      # 先检查是否已在运行（在锁外快速检查）
      return if @running
      
      @mutex.synchronize do
        return if @running # 双重检查
        @running = true
        @start_time = Time.now
        @stats.start_time = @start_time
      end
      
      log(:info, "Starting enhanced P2P client...")
      
      begin
        # Create download directory
        FileUtils.mkdir_p(@download_directory) unless @download_directory.exist?
        
        # Start components
        start_components
        
        # Start main download cycle
        @main_thread = Thread.new do
          run_enhanced_download_cycle
        rescue => e
          handle_client_error("Main thread error: #{e.message}", e)
        ensure
          cleanup_on_exit
        end
        
        # 在独立线程中调用回调，避免阻塞和锁问题
        # 使用 Thread.new 确保回调在独立线程中执行
        Thread.new do
          begin
            @callbacks[:on_progress]&.call(create_progress_data)
          rescue => e
            log(:error, "Progress callback error: #{e.message}")
          end
        end
        
        log(:info, "Enhanced P2P client started successfully")
        
      rescue => e
        log(:error, "Failed to start P2P client: #{e.message}")
        # 在独立线程中调用错误回调
        Thread.new do
          begin
            @callbacks[:on_error]&.call("Initialization failed: #{e.message}")
          rescue => e2
            log(:error, "Error callback failed: #{e2.message}")
          end
        end
        stop!
        raise
      end
    end

    def stop!
      @mutex.synchronize do
        return unless @running
        @running = false
      end
      
      log(:info, "Stopping enhanced P2P client...")
      
      # Stop components
      stop_components
      
      # Wait for main thread to finish
      if @main_thread&.alive?
        @main_thread.wakeup
        @main_thread.join(10)  # Wait up to 10 seconds
        @main_thread.kill if @main_thread.alive?
      end
      
      # Final cleanup
      cleanup_resources
      
      log(:info, "Enhanced P2P client stopped")
    end

    def current_state
      @state
    end

    def client_info
      {
        info_hash: @info_hash_hex,
        peer_id: @peer_id[0..15] + '...',
        state: @state,
        uptime: uptime,
        download_directory: @download_directory.to_s,
        trackers: @trackers.size,
        config: @config,
        **@stats.to_hash
      }
    end

    def network_info
      {
        peer_manager: @peer_manager&.peer_manager_stats,
        dht_node: @dht_node&.node_info,
        trackers: @tracker_clients&.map { |tc| tc.respond_to?(:tracker_info) ? tc.tracker_info : { url: tc.announce_url } }
      }
    end

    # Public API for external components
    def announce_to_trackers(event = '')
      @tracker_clients&.each { |client| client.announce_now(event) }
    end

    def find_more_peers
      @dht_node&.find_peers(@info_hash_bytes)
      announce_to_trackers
    end

    def get_download_progress
      return 0.0 unless @piece_manager
      
      if @piece_manager.all_pieces_downloaded?
        100.0
      else
        (@piece_manager.bytes_completed.to_f / @metadata.total_size * 100).round(2)
      end
    end

    # Callback methods for components
    def set_metadata(torrent_data_bencoded)
      begin
        info_dict = BEncode.load(torrent_data_bencoded)
        calculated_info_hash = OpenSSL::Digest::SHA1.digest(torrent_data_bencoded)
        
        if calculated_info_hash == @info_hash_bytes
          @mutex.synchronize do
            unless @metadata
              @metadata = P2P::Metadata.from_info_dict(info_dict, @info_hash_hex)
              @state = 'downloading'
              log(:info, "Metadata acquired: #{@metadata.name} (#{@metadata.total_size} bytes)")
              @callbacks[:on_metadata]&.call(@metadata)
              @metadata_fetched_event.signal
            end
          end
        else
          log(:warn, "Received metadata with mismatched info_hash, discarding")
        end
        
      rescue BEncode::DecodeError => e
        log(:error, "Failed to parse received metadata: #{e.message}")
      rescue => e
        log(:error, "Error setting metadata: #{e.message}")
      end
    end

    def peer_bitfield_updated(peer, bitfield)
      @piece_manager&.update_peer_availability(peer.id, bitfield)
    end

    def piece_data_received(peer, piece_index, begin_offset, data)
      return unless @piece_manager
      
      @piece_manager.handle_block_received(piece_index, begin_offset, data) do |completed_piece_index|
        log(:debug, "Piece ##{completed_piece_index} completed")
        @peer_manager.broadcast_have_message(completed_piece_index)
        @stats.pieces_completed += 1
        
        # Update progress
        @callbacks[:on_progress]&.call(create_progress_data)
      end
    end

    def peer_choked_us(peer)
      log(:debug, "Choked by peer #{peer.remote_ip}:#{peer.remote_port}")
    end

    def peer_unchoked_us(peer)
      log(:debug, "Unchoked by peer #{peer.remote_ip}:#{peer.remote_port}")
      
      if @piece_manager
        needed_pieces = @piece_manager.needed_pieces_sorted_by_rarity(@peer_manager.all_peer_bitfields)
        peer.request_pieces_if_needed(needed_pieces)
      end
    end

    def peer_interested_in_us(peer)
      log(:debug, "Peer #{peer.remote_ip}:#{peer.remote_port} interested in us")
    end

    def peer_not_interested_in_us(peer)
      log(:debug, "Peer #{peer.remote_ip}:#{peer.remote_port} not interested in us")
    end

    def add_peers_from_tracker(peers_info)
      log(:info, "Received #{peers_info.size} peers from tracker")
      @peer_manager.add_peers(peers_info)
      @stats.peers_discovered += peers_info.size
    end

    private

    def validate_options!(options)
      required_keys = [:info_hash, :download_directory]
      required_keys.each do |key|
        raise ArgumentError, "Missing required option: #{key}" unless options.key?(key)
      end
      
      unless options[:info_hash] =~ /\A[a-fA-F0-9]{40}\z/
        raise ArgumentError, "Invalid info_hash format"
      end
    end

    def extract_callbacks(options)
      callback_keys = [:on_metadata, :on_progress, :on_complete, :on_error, 
                      :on_peer_connected, :on_peer_disconnected, :on_log, :on_status_update]
      
      callbacks = {}
      callback_keys.each do |key|
        callbacks[key] = options[key] if options.key?(key)
      end
      callbacks
    end

    def create_default_logger
      logger = Logger.new(STDOUT)
      logger.level = Logger::INFO
      logger.formatter = proc do |severity, datetime, progname, msg|
        "[#{datetime.strftime('%H:%M:%S')}] #{severity}: #{msg}\n"
      end
      logger
    end

    def generate_peer_id
      # Generate BitTorrent peer ID: -ER1000-<12 random chars>
      # ER = Enhanced Ruby, 1000 = version
      prefix = "-ER1000-"
      suffix = SecureRandom.alphanumeric(12)
      (prefix + suffix).byteslice(0, 20)  # Ensure exactly 20 bytes
    end

    def initialize_components
      # Initialize peer manager
      @peer_manager = EnhancedPeerManager.new(self)
      
      # Initialize DHT node if enabled
      if @config[:enable_dht]
        dht_config = {
          logger: @logger,
          enable_security_extensions: true
        }
        
        @dht_node = P2P::DHT::ImprovedNode.new(port: @port, config: dht_config)
        
        # Set up DHT callback for peer discovery
        @dht_node.on_get_peers_response = lambda do |info_hash, peers|
          if info_hash == @info_hash_bytes
            log(:info, "DHT discovered #{peers.size} peers")
            @peer_manager.add_peers(peers)
            @stats.peers_discovered += peers.size
          end
        end
      end
    end

    def start_components
      # Start peer manager
      @peer_manager.start
      
      # Start DHT node
      @dht_node&.start
      
      # Initialize tracker clients
      @tracker_clients = @trackers.map do |url|
        EnhancedTrackerClient.new(url, self)
      end
    end

    def stop_components
      @peer_manager&.stop
      @dht_node&.stop
      @tracker_clients&.each(&:stop_announcing)
    end

    def run_enhanced_download_cycle
      # Step 1: 获取元数据（如果还没有）
      if @metadata.nil?
        @state = 'fetching_metadata'
        unless fetch_metadata_enhanced
          handle_client_error("Failed to fetch metadata")
          return
        end
        log(:info, "Metadata fetched: #{@metadata.name} (#{@metadata.total_size} bytes)")
      else
        # 如果已有元数据（从torrent文件加载），直接使用
        log(:info, "Using pre-loaded metadata: #{@metadata.name} (#{@metadata.total_size} bytes)")
        @state = 'downloading'
      end
      
      @callbacks[:on_metadata]&.call(@metadata)
      
      # Step 2: Initialize piece manager
      @piece_manager = P2P::PieceManager.new(@metadata, @download_directory, @logger)
      log(:info, "Piece manager initialized: #{@metadata.num_pieces} pieces")
      
      # Step 3: Start tracker announcements
      @tracker_clients.each(&:start_announcing)
      
      @state = 'downloading'
      
      # Step 4: Main download loop
      enhanced_download_loop
    end

    def fetch_metadata_enhanced
      log(:info, "Starting enhanced metadata fetch...")
      
      # Start DHT peer discovery
      @dht_node&.find_peers(@info_hash_bytes)
      
      # Wait for metadata with timeout
      timeout_seconds = @config[:metadata_timeout]
      start_time = Time.now
      
      @mutex.synchronize do
        while @metadata.nil? && @running
          remaining_time = timeout_seconds - (Time.now - start_time)
          break if remaining_time <= 0
          
          log(:debug, "Waiting for metadata... #{remaining_time.to_i}s remaining")
          @metadata_fetched_event.wait(@mutex, [remaining_time, 10].min)
        end
      end
      
      !@metadata.nil?
    end

    def enhanced_download_loop
      log(:info, "Starting enhanced download loop...")
      
      last_progress_update = Time.now
      last_peer_discovery = Time.now
      
      while @running && @piece_manager && !@piece_manager.all_pieces_downloaded?
        current_time = Time.now
        
        # Peer management
        manage_peer_connections
        
        # Request pieces from available peers
        request_pieces_from_peers
        
        # Periodic peer discovery
        if current_time - last_peer_discovery >= 60
          find_more_peers
          last_peer_discovery = current_time
        end
        
        # Progress updates
        if current_time - last_progress_update >= 1.0
          @callbacks[:on_progress]&.call(create_progress_data)
          last_progress_update = current_time
        end
        
        # Brief pause to prevent CPU spinning
        sleep(0.1)
      end
      
      # Check completion
      if @piece_manager&.all_pieces_downloaded?
        handle_download_completion
      elsif !@running
        log(:info, "Download interrupted")
      end
    end

    def manage_peer_connections
      # Peer连接管理由peer_manager在后台线程中处理
      # 这里只更新统计信息
      @stats.active_peers = @peer_manager.connected_peer_count
    end

    def request_pieces_from_peers
      return unless @piece_manager
      
      needed_pieces = @piece_manager.needed_pieces_sorted_by_rarity(@peer_manager.all_peer_bitfields)
      @peer_manager.request_needed_pieces(needed_pieces) unless needed_pieces.empty?
    end

    def handle_download_completion
      log(:info, "All pieces downloaded! Assembling files...")
      @state = 'seeding'
      
      begin
        final_file_path = @piece_manager.assemble_files
        log(:info, "Files assembled successfully: #{final_file_path}")
        
        @state = 'completed'
        @callbacks[:on_complete]&.call(final_file_path)
        
        # Continue seeding
        enter_seeding_mode
        
      rescue => e
        handle_client_error("File assembly failed: #{e.message}", e)
      end
    end

    def enter_seeding_mode
      log(:info, "Entering seeding mode...")
      @callbacks[:on_status_update]&.call('seeding')
      
      # Announce completion to trackers
      announce_to_trackers('completed')
      
      # Continue running to seed (upload to other peers)
      while @running
        manage_peer_connections
        
        # Update progress for seeding stats
        @callbacks[:on_progress]&.call(create_progress_data)
        
        sleep(5)  # Less frequent updates when seeding
      end
    end

    def create_progress_data
      {
        downloaded_bytes: @piece_manager&.bytes_completed || 0,
        total_bytes: @metadata&.total_size || 0,
        download_speed: @peer_manager&.current_download_speed || 0,
        upload_speed: @peer_manager&.current_upload_speed || 0,
        num_peers: @peer_manager&.connected_peer_count || 0,
        progress_percentage: get_download_progress,
        state: @state
      }
    end

    def handle_client_error(message, exception = nil)
      @state = 'error'
      log(:error, message)
      
      if exception
        log(:error, "Exception: #{exception.class}: #{exception.message}")
        log(:debug, exception.backtrace.join("\n")) if @logger.debug?
      end
      
      @callbacks[:on_error]&.call(message)
    end

    def cleanup_on_exit
      log(:debug, "Cleaning up on exit...")
      stop_components
    end

    def cleanup_resources
      # Final cleanup of any remaining resources
      @main_thread = nil
    end

    def uptime
      return 0.0 unless @start_time
      Time.now - @start_time
    end

    def log(level, message)
      @logger&.send(level, message)
      @callbacks[:on_log]&.call(level, message)
    end

    # Client statistics tracking
    class ClientStats
      attr_accessor :start_time, :pieces_completed, :peers_discovered
      attr_accessor :bytes_wasted, :hash_fails, :active_peers

      def initialize
        @start_time = Time.now
        @pieces_completed = 0
        @peers_discovered = 0
        @bytes_wasted = 0
        @hash_fails = 0
        @active_peers = 0
      end

      def uptime
        Time.now - @start_time
      end

      def to_hash
        {
          uptime: uptime,
          pieces_completed: @pieces_completed,
          peers_discovered: @peers_discovered,
          bytes_wasted: @bytes_wasted,
          hash_fails: @hash_fails,
          active_peers: @active_peers
        }
      end
    end
  end
end