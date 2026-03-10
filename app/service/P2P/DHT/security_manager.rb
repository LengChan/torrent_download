# app/service/P2P/DHT/security_manager.rb
require 'ipaddr'
require 'openssl'

module P2P
  module DHT
    class SecurityManager
      # Security constants based on BEP-42
      MAX_QUERIES_PER_IP_PER_MINUTE = 100
      MAX_ERRORS_PER_IP_PER_MINUTE = 20
      BLOCKED_IP_TIMEOUT = 30 * 60  # 30 minutes
      
      # Rate limiting windows
      RATE_LIMIT_WINDOW = 60  # 1 minute
      
      # Node ID validation constants (BEP-42)
      NODE_ID_VALIDATION_ENABLED = true
      IP_BASED_NODE_ID_VALIDATION = true
      
      def initialize(logger)
        @logger = logger
        @ip_stats = {}
        @blocked_ips = {}
        @mutex = Thread::Mutex.new
        
        # Start cleanup thread
        start_cleanup_thread
      end

      def validate_source(ip, port)
        @mutex.synchronize do
          # Check if IP is blocked
          if blocked_ip?(ip)
            log(:debug, "Blocked IP attempted connection: #{ip}")
            return false
          end
          
          # Update IP statistics
          update_ip_stats(ip)
          
          # Check rate limits
          if rate_limit_exceeded?(ip)
            block_ip(ip, "Rate limit exceeded")
            return false
          end
          
          true
        end
      end

      def validate_node_id(node_id, ip)
        return true unless NODE_ID_VALIDATION_ENABLED
        
        if IP_BASED_NODE_ID_VALIDATION
          validate_node_id_bep42(node_id, ip)
        else
          # Basic validation - just check format
          node_id.bytesize == 20
        end
      end

      def record_query(ip, query_type)
        @mutex.synchronize do
          stats = get_ip_stats(ip)
          stats[:queries] += 1
          stats[:query_types][query_type] = (stats[:query_types][query_type] || 0) + 1
        end
      end

      def record_error(ip, error_type)
        @mutex.synchronize do
          stats = get_ip_stats(ip)
          stats[:errors] += 1
          stats[:error_types][error_type] = (stats[:error_types][error_type] || 0) + 1
          
          # Auto-block if too many errors
          if stats[:errors] > MAX_ERRORS_PER_IP_PER_MINUTE
            block_ip(ip, "Too many errors: #{stats[:errors]} in last minute")
          end
        end
      end

      def block_ip(ip, reason)
        @mutex.synchronize do
          @blocked_ips[ip] = {
            blocked_at: Time.now,
            reason: reason
          }
          log(:warn, "Blocked IP #{ip}: #{reason}")
        end
      end

      def unblock_ip(ip)
        @mutex.synchronize do
          if @blocked_ips.delete(ip)
            log(:info, "Unblocked IP #{ip}")
            true
          else
            false
          end
        end
      end

      def blocked_ips
        @mutex.synchronize { @blocked_ips.keys }
      end

      def ip_statistics(ip)
        @mutex.synchronize { get_ip_stats(ip).dup }
      end

      def security_report
        @mutex.synchronize do
          {
            blocked_ips: @blocked_ips.size,
            monitored_ips: @ip_stats.size,
            total_queries: @ip_stats.values.sum { |s| s[:queries] },
            total_errors: @ip_stats.values.sum { |s| s[:errors] },
            top_query_ips: top_ips_by(:queries),
            top_error_ips: top_ips_by(:errors)
          }
        end
      end

      private

      def blocked_ip?(ip)
        blocked_info = @blocked_ips[ip]
        return false unless blocked_info
        
        # Check if block has expired
        if Time.now - blocked_info[:blocked_at] > BLOCKED_IP_TIMEOUT
          @blocked_ips.delete(ip)
          log(:info, "Auto-unblocked expired IP: #{ip}")
          return false
        end
        
        true
      end

      def rate_limit_exceeded?(ip)
        stats = get_ip_stats(ip)
        stats[:queries] > MAX_QUERIES_PER_IP_PER_MINUTE
      end

      def update_ip_stats(ip)
        stats = get_ip_stats(ip)
        stats[:last_seen] = Time.now
        stats[:connection_count] += 1
      end

      def get_ip_stats(ip)
        @ip_stats[ip] ||= create_fresh_stats
      end

      def create_fresh_stats
        {
          first_seen: Time.now,
          last_seen: Time.now,
          queries: 0,
          errors: 0,
          connection_count: 0,
          query_types: {},
          error_types: {}
        }
      end

      def validate_node_id_bep42(node_id, ip)
        # Implement BEP-42 Node ID validation
        # This helps prevent Sybil attacks by tying node IDs to IP addresses
        
        begin
          ip_addr = IPAddr.new(ip)
          
          # For IPv4, use the algorithm described in BEP-42
          if ip_addr.ipv4?
            validate_ipv4_node_id(node_id, ip_addr)
          else
            # For IPv6, we'd need a different algorithm
            # For now, just accept it
            true
          end
        rescue IPAddr::InvalidAddressError
          log(:warn, "Invalid IP address for node ID validation: #{ip}")
          false
        end
      end

      def validate_ipv4_node_id(node_id, ip_addr)
        # BEP-42 IPv4 node ID validation algorithm
        ip_int = ip_addr.to_i
        
        # Mask the IP address
        # Use /21 mask (top 11 bits of /32)
        masked_ip = ip_int & 0xFFFFE000
        
        # Generate expected node ID prefix
        rand_val = 0  # In real implementation, this could be derived from IP
        expected_prefix = OpenSSL::Digest::SHA1.digest([masked_ip, rand_val].pack('NN'))
        
        # The first 3 bytes of node_id should match first 3 bytes of expected_prefix
        node_prefix = node_id[0, 3]
        expected_prefix_bytes = expected_prefix[0, 3]
        
        # Allow some tolerance for different random values
        # In practice, you'd check multiple possible values
        matches = (node_prefix == expected_prefix_bytes)
        
        unless matches
          log(:debug, "Node ID validation failed for IP #{ip_addr}: " \
                      "expected prefix #{expected_prefix_bytes.unpack1('H*')}, " \
                      "got #{node_prefix.unpack1('H*')}")
        end
        
        matches
      end

      def top_ips_by(metric, limit = 10)
        @ip_stats.sort_by { |ip, stats| -stats[metric] }
                 .first(limit)
                 .map { |ip, stats| [ip, stats[metric]] }
      end

      def start_cleanup_thread
        @cleanup_thread = Thread.new do
          loop do
            sleep(60)  # Run every minute
            cleanup_old_stats
          end
        end
        @cleanup_thread.abort_on_exception = false
      end

      def cleanup_old_stats
        @mutex.synchronize do
          current_time = Time.now
          cutoff_time = current_time - RATE_LIMIT_WINDOW
          
          # Clean old IP stats
          @ip_stats.each do |ip, stats|
            if stats[:last_seen] < cutoff_time
              # Reset counters but keep the entry for a while
              stats[:queries] = 0
              stats[:errors] = 0
              stats[:query_types].clear
              stats[:error_types].clear
            end
          end
          
          # Remove very old entries
          old_cutoff = current_time - (RATE_LIMIT_WINDOW * 10)
          @ip_stats.reject! { |ip, stats| stats[:last_seen] < old_cutoff }
          
          # Clean expired blocks
          @blocked_ips.reject! do |ip, info|
            expired = (current_time - info[:blocked_at]) > BLOCKED_IP_TIMEOUT
            if expired
              log(:info, "Expired block for IP #{ip}")
            end
            expired
          end
        end
      end

      def log(level, message)
        @logger&.send(level, "[SecurityManager] #{message}")
      end
    end

    class RateLimiter
      def initialize(global_limit, per_ip_limit)
        @global_limit = global_limit
        @per_ip_limit = per_ip_limit
        @global_requests = []
        @ip_requests = {}
        @mutex = Thread::Mutex.new
        @window_size = 60  # 1 minute window
      end

      def allow_request?(ip)
        @mutex.synchronize do
          current_time = Time.now
          
          # Clean old requests
          cleanup_old_requests(current_time)
          
          # Check global limit
          if @global_requests.size >= @global_limit
            return false
          end
          
          # Check per-IP limit
          ip_reqs = @ip_requests[ip] ||= []
          if ip_reqs.size >= @per_ip_limit
            return false
          end
          
          # Record this request
          @global_requests << current_time
          ip_reqs << current_time
          
          true
        end
      end

      def current_load
        @mutex.synchronize do
          cleanup_old_requests(Time.now)
          {
            global_requests: @global_requests.size,
            global_limit: @global_limit,
            tracked_ips: @ip_requests.size
          }
        end
      end

      private

      def cleanup_old_requests(current_time)
        cutoff = current_time - @window_size
        
        # Clean global requests
        @global_requests.reject! { |time| time < cutoff }
        
        # Clean per-IP requests
        @ip_requests.each do |ip, requests|
          requests.reject! { |time| time < cutoff }
        end
        
        # Remove empty IP entries
        @ip_requests.reject! { |ip, requests| requests.empty? }
      end
    end

    class NodeStats
      attr_accessor :packets_received, :packets_sent, :queries_received, :responses_sent
      attr_accessor :errors_sent, :rate_limited_packets, :malformed_packets
      attr_accessor :packet_errors, :invalid_source_packets, :invalid_tokens
      attr_accessor :ping_queries, :find_node_queries, :get_peers_queries, :announce_peer_queries
      attr_accessor :bootstrap_queries_sent, :maintenance_cycles

      def initialize
        reset_stats
      end

      def reset_stats
        @packets_received = 0
        @packets_sent = 0
        @queries_received = 0
        @responses_sent = 0
        @errors_sent = 0
        @rate_limited_packets = 0
        @malformed_packets = 0
        @packet_errors = 0
        @invalid_source_packets = 0
        @invalid_tokens = 0
        @ping_queries = 0
        @find_node_queries = 0
        @get_peers_queries = 0
        @announce_peer_queries = 0
        @bootstrap_queries_sent = 0
        @maintenance_cycles = 0
        @start_time = Time.now
      end

      def increment(stat)
        current_value = instance_variable_get("@#{stat}")
        instance_variable_set("@#{stat}", current_value + 1)
      end

      def uptime
        Time.now - @start_time
      end

      def queries_per_second
        return 0 if uptime == 0
        @queries_received / uptime
      end

      def to_hash
        {
          packets_received: @packets_received,
          packets_sent: @packets_sent,
          queries_received: @queries_received,
          responses_sent: @responses_sent,
          errors_sent: @errors_sent,
          rate_limited_packets: @rate_limited_packets,
          malformed_packets: @malformed_packets,
          packet_errors: @packet_errors,
          invalid_source_packets: @invalid_source_packets,
          invalid_tokens: @invalid_tokens,
          ping_queries: @ping_queries,
          find_node_queries: @find_node_queries,
          get_peers_queries: @get_peers_queries,
          announce_peer_queries: @announce_peer_queries,
          bootstrap_queries_sent: @bootstrap_queries_sent,
          maintenance_cycles: @maintenance_cycles,
          uptime: uptime,
          queries_per_second: queries_per_second
        }
      end
    end
  end
end