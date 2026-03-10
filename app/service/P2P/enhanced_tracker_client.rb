# app/service/P2P/enhanced_tracker_client.rb
require 'net/http'
require 'uri'
require 'socket'
require 'timeout'
require 'bencode'
require 'resolv'

module P2P
  class EnhancedTrackerClient
    attr_reader :announce_url, :client, :logger
    attr_accessor :announce_interval, :complete, :incomplete, :last_announce_time
    attr_reader :stats

    # Protocol constants
    ANNOUNCE_INTERVAL_DEFAULT = 1800  # 30 minutes
    MIN_ANNOUNCE_INTERVAL = 300       # 5 minutes
    ANNOUNCE_TIMEOUT = 15             # seconds
    MAX_RETRIES = 3
    
    # UDP tracker constants
    UDP_CONNECT_TIMEOUT = 15
    UDP_ACTION_CONNECT = 0
    UDP_ACTION_ANNOUNCE = 1
    UDP_ACTION_SCRAPE = 2
    UDP_PROTOCOL_ID = 0x41727101980

    def initialize(announce_url, client)
      @announce_url = announce_url
      @client = client
      @logger = client.logger
      
      @announce_interval = ANNOUNCE_INTERVAL_DEFAULT
      @min_interval = MIN_ANNOUNCE_INTERVAL
      @complete = 0
      @incomplete = 0
      @last_announce_time = nil
      
      @tracker_id = nil
      @connection_id = nil  # For UDP trackers
      @transaction_id = nil
      
      @running = false
      @announce_thread = nil
      @retry_count = 0
      
      @stats = TrackerStats.new
    end

    def start_announcing
      return if @running
      
      @running = true
      @stats.start_time = Time.now
      log(:info, "Starting announcements to #{@announce_url}")
      
      @announce_thread = Thread.new do
        announce_loop
      rescue => e
        log(:error, "Announce thread error: #{e.message}\n#{e.backtrace.join("\n")}")
      ensure  
        final_announce if @running
      end
    end

    def stop_announcing
      return unless @running
      
      @running = false
      log(:info, "Stopping announcements to #{@announce_url}")
      
      @announce_thread&.kill
      @announce_thread = nil
    end

    def announce_now(event = '')
      return unless @running
      
      Thread.new do
        perform_announce(event)
      end
    end

    def tracker_info
      {
        url: @announce_url,
        interval: @announce_interval,
        complete: @complete,
        incomplete: @incomplete,
        last_announce: @last_announce_time,
        connection_id: @connection_id,
        **@stats.to_hash
      }
    end

    private

    def announce_loop
      # Initial announce with 'started' event
      perform_announce('started')
      
      while @running
        sleep_time = [@announce_interval, MIN_ANNOUNCE_INTERVAL].max
        sleep(sleep_time)
        
        if @running
          perform_announce('')  # Regular announce
        end
      end
    end

    def final_announce
      perform_announce('stopped')
    end

    def perform_announce(event)
      uri = URI.parse(@announce_url)
      
      case uri.scheme.downcase
      when 'http', 'https'
        announce_http(event)
      when 'udp'
        announce_udp(event)
      else
        log(:warn, "Unsupported tracker protocol: #{uri.scheme}")
        @stats.protocol_errors += 1
      end
    rescue => e
      log(:error, "Announce failed to #{@announce_url}: #{e.message}")
      @stats.failed_announces += 1
    end

    def announce_http(event)
      uri = build_http_announce_uri(event)
      
      retries = 0
      begin
        response = perform_http_request(uri)
        
        if response.code == '200'
          handle_http_response(response.body, event)
          @retry_count = 0  # Reset retry count on success
        else
          handle_http_error(response)
        end
        
      rescue Timeout::Error
        @stats.timeouts += 1
        log(:warn, "HTTP announce timeout (#{ANNOUNCE_TIMEOUT}s)")
        
        if retries < MAX_RETRIES
          retries += 1
          log(:info, "Retrying HTTP announce (attempt #{retries}/#{MAX_RETRIES})")
          sleep(2 ** retries)  # Exponential backoff
          retry
        end
        
      rescue => e
        @stats.connection_errors += 1
        log(:error, "HTTP announce error: #{e.message}")
        
        if retries < MAX_RETRIES
          retries += 1
          sleep(2 ** retries)
          retry
        end
      ensure
        @last_announce_time = Time.now
      end
    end

    def build_http_announce_uri(event)
      uri = URI.parse(@announce_url)
      
      params = {
        'info_hash' => @client.info_hash_bytes,
        'peer_id' => @client.peer_id.byteslice(0, 20),
        'port' => @client.port,
        'uploaded' => @client.peer_manager.total_bytes_uploaded,
        'downloaded' => @client.piece_manager&.bytes_completed || 0,
        'left' => calculate_bytes_left,
        'compact' => 1,
        'no_peer_id' => 1,
        'supportcrypto' => 1,
        'numwant' => 80  # Request more peers
      }
      
      params['event'] = event unless event.empty?
      params['trackerid'] = @tracker_id if @tracker_id
      params['key'] = generate_key unless event == 'stopped'
      
      query_string = encode_params(params)
      uri.query = uri.query ? "#{uri.query}&#{query_string}" : query_string
      
      uri
    end

    def encode_params(params)
      params.map do |key, value|
        encoded_key = URI.encode_www_form_component(key.to_s)
        encoded_value = if value.is_a?(String) && value.encoding == Encoding::BINARY
          # Binary data needs percent encoding
          value.bytes.map { |b| sprintf('%%%02X', b) }.join
        else
          URI.encode_www_form_component(value.to_s)
        end
        "#{encoded_key}=#{encoded_value}"
      end.join('&')
    end

    def perform_http_request(uri)
      Timeout.timeout(ANNOUNCE_TIMEOUT) do
        http = Net::HTTP.new(uri.host, uri.port)
        http.use_ssl = (uri.scheme == 'https')
        http.open_timeout = ANNOUNCE_TIMEOUT / 2
        http.read_timeout = ANNOUNCE_TIMEOUT
        
        # Add user agent for better compatibility
        request = Net::HTTP::Get.new(uri.request_uri)
        request['User-Agent'] = 'Enhanced Ruby BitTorrent Client 1.0'
        
        http.request(request)
      end
    end

    def handle_http_response(response_body, event)
      response_dict = BEncode.load(response_body)
      
      if response_dict.key?('failure reason')
        @stats.tracker_errors += 1
        log(:error, "Tracker failure: #{response_dict['failure reason']}")
        return
      end
      
      if response_dict.key?('warning message')
        log(:warn, "Tracker warning: #{response_dict['warning message']}")
      end
      
      # Update intervals
      @announce_interval = [response_dict['interval'] || ANNOUNCE_INTERVAL_DEFAULT, MIN_ANNOUNCE_INTERVAL].max
      @min_interval = response_dict['min interval'] || MIN_ANNOUNCE_INTERVAL
      
      # Update peer counts
      @complete = response_dict['complete'] || 0
      @incomplete = response_dict['incomplete'] || 0
      
      # Store tracker ID
      @tracker_id = response_dict['tracker id'] if response_dict.key?('tracker id')
      
      # Extract and process peers
      peers_info = extract_peers_from_response(response_dict)
      
      @stats.successful_announces += 1
      @stats.total_peers_received += peers_info.size
      
      log(:info, "HTTP announce successful: #{event.empty? ? 'regular' : event}, " \
                 "interval: #{@announce_interval}s, seeders: #{@complete}, " \
                 "leechers: #{@incomplete}, peers: #{peers_info.size}")
      
      @client.add_peers_from_tracker(peers_info) unless peers_info.empty?
      
    rescue BEncode::DecodeError => e
      @stats.parse_errors += 1
      log(:error, "Failed to parse tracker response: #{e.message}")
    end

    def handle_http_error(response)
      @stats.http_errors += 1
      log(:warn, "HTTP announce failed: #{response.code} #{response.message}")
      
      # Handle specific HTTP errors
      case response.code.to_i
      when 404
        log(:error, "Tracker not found (404) - may be offline")
      when 429
        log(:warn, "Rate limited by tracker (429)")
        @announce_interval = [@announce_interval * 2, 3600].min  # Back off
      when 500..599
        log(:warn, "Tracker server error (#{response.code})")
      end
    end

    def extract_peers_from_response(response_dict)
      peers_info = []
      
      if response_dict.key?('peers')
        peers_data = response_dict['peers']
        
        if peers_data.is_a?(String)
          # Compact format (6 bytes per peer: 4 IP + 2 port)
          peers_info = parse_compact_peers(peers_data)
        elsif peers_data.is_a?(Array)
          # Dictionary format
          peers_info = parse_dictionary_peers(peers_data)
        end
      end
      
      # Also handle IPv6 peers if present
      if response_dict.key?('peers6')
        ipv6_peers = parse_compact_peers_ipv6(response_dict['peers6'])
        peers_info.concat(ipv6_peers)
      end
      
      peers_info
    end

    def parse_compact_peers(peers_data)
      peers = []
      return peers unless peers_data.bytesize % 6 == 0
      
      peers_data.scan(/.{6}/m).each do |peer_info|
        ip_bytes = peer_info.byteslice(0, 4)
        port_bytes = peer_info.byteslice(4, 2)
        
        ip = ip_bytes.bytes.join('.')
        port = port_bytes.unpack1('n')
        
        # Skip invalid IPs and ports
        next if port == 0 || ip == '0.0.0.0'
        next if private_ip?(ip)
        
        peers << { ip: ip, port: port }
      end
      
      peers
    end

    def parse_compact_peers_ipv6(peers_data)
      peers = []
      return peers unless peers_data.bytesize % 18 == 0  # 16 bytes IP + 2 bytes port
      
      peers_data.scan(/.{18}/m).each do |peer_info|
        ip_bytes = peer_info.byteslice(0, 16)
        port_bytes = peer_info.byteslice(16, 2)
        
        # Convert IPv6 bytes to string representation
        ip_parts = ip_bytes.unpack('n8')
        ip = ip_parts.map { |part| format('%04x', part) }.join(':')
        port = port_bytes.unpack1('n')
        
        next if port == 0 || ip == '::'
        
        peers << { ip: ip, port: port }
      end
      
      peers
    end

    def parse_dictionary_peers(peers_array)
      peers_array.map do |peer_dict|
        next unless peer_dict['ip'] && peer_dict['port']
        next if private_ip?(peer_dict['ip'])
        
        {
          ip: peer_dict['ip'],
          port: peer_dict['port'].to_i
        }
      end.compact
    end

    # UDP Tracker Implementation (BEP-15)
    def announce_udp(event)
      uri = URI.parse(@announce_url)
      
      # Resolve hostname to IP
      begin
        ip = Resolv.getaddress(uri.host)
      rescue Resolv::ResolutionError => e
        log(:error, "Failed to resolve UDP tracker host #{uri.host}: #{e.message}")
        @stats.dns_errors += 1
        return
      end
      
      socket = UDPSocket.new
      socket.bind('0.0.0.0', 0)
      
      begin
        # Step 1: Connect to tracker
        unless udp_connect(socket, ip, uri.port)
          log(:error, "UDP tracker connect failed")
          return
        end
        
        # Step 2: Send announce
        udp_announce(socket, ip, uri.port, event)
        
      ensure
        socket.close
      end
    end

    def udp_connect(socket, ip, port)
      @transaction_id = rand(0xFFFFFFFF)
      
      # Build connect request: protocol_id(8) + action(4) + transaction_id(4)
      request = [UDP_PROTOCOL_ID, UDP_ACTION_CONNECT, @transaction_id].pack('Q>NN')
      
      retries = 0
      timeout = 15
      
      begin
        socket.send(request, 0, ip, port)
        
        # Wait for response
        ready = IO.select([socket], nil, nil, timeout)
        unless ready
          raise Timeout::Error, "UDP connect timeout"
        end
        
        response, addr = socket.recv(16)
        return false unless response.bytesize >= 16
        
        action, transaction_id, connection_id = response.unpack('NNQ>')
        
        if action != UDP_ACTION_CONNECT || transaction_id != @transaction_id
          log(:error, "Invalid UDP connect response")
          return false
        end
        
        @connection_id = connection_id
        @stats.udp_connects += 1
        log(:debug, "UDP tracker connected successfully")
        true
        
      rescue Timeout::Error
        @stats.timeouts += 1
        if retries < MAX_RETRIES
          retries += 1
          timeout *= 2  # Exponential backoff
          log(:debug, "UDP connect timeout, retrying (#{retries}/#{MAX_RETRIES})")
          retry
        end
        false
      rescue => e
        @stats.connection_errors += 1
        log(:error, "UDP connect error: #{e.message}")
        false
      end
    end

    def udp_announce(socket, ip, port, event)
      return unless @connection_id
      
      @transaction_id = rand(0xFFFFFFFF)
      
      # Map events to UDP protocol values
      event_value = case event
                   when 'completed' then 1
                   when 'started' then 2  
                   when 'stopped' then 3
                   else 0  # none/regular
                   end
      
      # Build announce request
      request = [
        @connection_id,           # connection_id (8)
        UDP_ACTION_ANNOUNCE,      # action (4)
        @transaction_id,          # transaction_id (4)
        @client.info_hash_bytes,  # info_hash (20)
        @client.peer_id.byteslice(0, 20),  # peer_id (20)
        @client.piece_manager&.bytes_completed || 0,  # downloaded (8)
        calculate_bytes_left,     # left (8)
        @client.peer_manager.total_bytes_uploaded,    # uploaded (8)
        event_value,              # event (4)
        0,                        # IP address (4) - 0 means use sender IP
        rand(0xFFFFFFFF),         # key (4)
        80,                       # num_want (4) - number of peers wanted
        @client.port              # port (2)
      ].pack('Q>NNA20A20Q>Q>Q>NNNNS>')
      
      begin
        socket.send(request, 0, ip, port)
        
        # Wait for response
        ready = IO.select([socket], nil, nil, UDP_CONNECT_TIMEOUT)
        unless ready
          @stats.timeouts += 1
          log(:warn, "UDP announce timeout")
          return
        end
        
        response, addr = socket.recv(1024)
        handle_udp_announce_response(response, event)
        
      rescue => e
        @stats.connection_errors += 1
        log(:error, "UDP announce error: #{e.message}")
      end
    end

    def handle_udp_announce_response(response, event)
      return unless response.bytesize >= 20
      
      action, transaction_id, interval, leechers, seeders = response.unpack('NNNNN')
      
      if action != UDP_ACTION_ANNOUNCE || transaction_id != @transaction_id
        @stats.protocol_errors += 1
        log(:error, "Invalid UDP announce response")
        return
      end
      
      @announce_interval = [interval, MIN_ANNOUNCE_INTERVAL].max
      @complete = seeders
      @incomplete = leechers
      
      # Extract peer list (6 bytes per peer: 4 IP + 2 port)
      peers_data = response.byteslice(20..-1)
      peers_info = parse_compact_peers(peers_data)
      
      @stats.successful_announces += 1
      @stats.total_peers_received += peers_info.size
      
      log(:info, "UDP announce successful: #{event.empty? ? 'regular' : event}, " \
                 "interval: #{@announce_interval}s, seeders: #{@complete}, " \
                 "leechers: #{@incomplete}, peers: #{peers_info.size}")
      
      @client.add_peers_from_tracker(peers_info) unless peers_info.empty?
    end

    def calculate_bytes_left
      return 0 unless @client.metadata && @client.piece_manager
      [@client.metadata.total_size - @client.piece_manager.bytes_completed, 0].max
    end

    def generate_key
      # Generate a key for this client session
      @key ||= rand(0xFFFFFFFF)
    end

    def private_ip?(ip)
      return false if ip.nil? || ip.empty?
      
      begin
        addr = IPAddr.new(ip)
        addr.private? || addr.loopback? || addr.link_local?
      rescue IPAddr::InvalidAddressError
        true  # Treat invalid IPs as private
      end
    end

    def log(level, message)
      @logger&.send(level, "[Tracker #{URI.parse(@announce_url).host}] #{message}")
    end

    # Statistics tracking
    class TrackerStats
      attr_accessor :start_time, :successful_announces, :failed_announces
      attr_accessor :total_peers_received, :http_errors, :udp_connects
      attr_accessor :timeouts, :connection_errors, :parse_errors
      attr_accessor :protocol_errors, :tracker_errors, :dns_errors

      def initialize
        @start_time = Time.now
        @successful_announces = 0
        @failed_announces = 0
        @total_peers_received = 0
        @http_errors = 0
        @udp_connects = 0
        @timeouts = 0
        @connection_errors = 0
        @parse_errors = 0
        @protocol_errors = 0
        @tracker_errors = 0
        @dns_errors = 0
      end

      def uptime
        Time.now - @start_time
      end

      def success_rate
        total = @successful_announces + @failed_announces
        return 0.0 if total == 0
        (@successful_announces.to_f / total * 100).round(1)
      end

      def to_hash
        {
          uptime: uptime,
          successful_announces: @successful_announces,
          failed_announces: @failed_announces,
          success_rate: success_rate,
          total_peers_received: @total_peers_received,
          http_errors: @http_errors,
          udp_connects: @udp_connects,
          timeouts: @timeouts,
          connection_errors: @connection_errors,
          parse_errors: @parse_errors,
          protocol_errors: @protocol_errors,
          tracker_errors: @tracker_errors,
          dns_errors: @dns_errors
        }
      end
    end
  end
end