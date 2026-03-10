# app/service/P2P/DHT/enhanced_routing_table.rb
require 'set'

module P2P
  module DHT
    class EnhancedRoutingTable
      K_BUCKET_SIZE = 8
      BUCKET_COUNT = 160  # For SHA-1 based node IDs
      MAX_FAILED_RESPONSES = 3
      STALE_NODE_THRESHOLD = 15 * 60  # 15 minutes
      BUCKET_REFRESH_INTERVAL = 15 * 60
      REPLACEMENT_CACHE_SIZE = 8

      attr_reader :self_id, :buckets, :total_nodes

      def initialize(self_id, logger, config = {})
        @self_id = self_id
        @logger = logger
        @config = config
        @mutex = Thread::Mutex.new
        
        # Initialize k-buckets with replacement caches
        @buckets = Array.new(BUCKET_COUNT) { Bucket.new }
        @total_nodes = 0
        @last_bucket_refresh = {}
        
        # Statistics
        @stats = {
          nodes_added: 0,
          nodes_removed: 0,
          bucket_splits: 0,
          failed_additions: 0
        }
      end

      def add_node(node)
        return false if node.id == @self_id || node.id.nil?
        return false unless valid_node?(node)
        
        @mutex.synchronize do
          bucket_index = calculate_bucket_index(node.id)
          bucket = @buckets[bucket_index]
          
          # Check if node already exists
          existing_index = bucket.nodes.index { |n| n.id == node.id }
          if existing_index
            # Move to tail (most recently seen)
            existing_node = bucket.nodes.delete_at(existing_index)
            existing_node.update_from(node)
            bucket.nodes << existing_node
            return true
          end
          
          # Try to add new node
          if bucket.nodes.size < K_BUCKET_SIZE
            bucket.nodes << node
            @total_nodes += 1
            @stats[:nodes_added] += 1
            log(:debug, "Added node #{node.short_id} to bucket #{bucket_index}")
            return true
          else
            # Bucket is full, try replacement logic
            handle_full_bucket(bucket, node, bucket_index)
          end
        end
      end

      def remove_node(node_or_id)
        node_id = node_or_id.is_a?(String) ? node_or_id : node_or_id.id
        return false unless node_id
        
        @mutex.synchronize do
          bucket_index = calculate_bucket_index(node_id)
          bucket = @buckets[bucket_index]
          
          removed_node = bucket.nodes.find { |n| n.id == node_id }
          if removed_node
            bucket.nodes.delete(removed_node)
            @total_nodes -= 1
            @stats[:nodes_removed] += 1
            log(:debug, "Removed node #{removed_node.short_id} from bucket #{bucket_index}")
            
            # Try to fill from replacement cache
            if !bucket.replacement_cache.empty?
              replacement = bucket.replacement_cache.shift
              bucket.nodes << replacement
              log(:debug, "Promoted replacement node #{replacement.short_id}")
            end
            
            return true
          end
          
          # Also remove from replacement cache
          bucket.replacement_cache.delete_if { |n| n.id == node_id }
          false
        end
      end

      def find_closest_nodes(target_id, count = K_BUCKET_SIZE)
        @mutex.synchronize do
          all_nodes = @buckets.flat_map(&:nodes)
          return [] if all_nodes.empty?
          
          # Sort by XOR distance and take the closest ones
          all_nodes.sort_by! { |node| xor_distance(node.id, target_id) }
          all_nodes.take(count).select(&:responsive?)
        end
      end

      def get_node(node_id)
        @mutex.synchronize do
          bucket_index = calculate_bucket_index(node_id)
          @buckets[bucket_index].nodes.find { |n| n.id == node_id }
        end
      end

      def bucket_size(bucket_index)
        return 0 unless bucket_index.between?(0, BUCKET_COUNT - 1)
        @mutex.synchronize { @buckets[bucket_index].nodes.size }
      end

      def perform_maintenance
        # 先收集需要维护的节点和bucket，在锁外执行回调，避免递归锁
        nodes_to_ping = []
        buckets_to_refresh = []
        
        @mutex.synchronize do
          current_time = Time.now
          
          @buckets.each_with_index do |bucket, index|
            # Find stale nodes that need ping
            stale_nodes = bucket.nodes.select do |node|
              current_time - node.last_seen > STALE_NODE_THRESHOLD ||
              node.failed_responses >= MAX_FAILED_RESPONSES
            end
            
            stale_nodes.each do |node|
              log(:debug, "Pinging stale node #{node.short_id} in bucket #{index}")
              nodes_to_ping << node # 收集节点，在锁外处理
            end
            
            # Schedule bucket refresh if needed
            if should_refresh_bucket?(index, current_time)
              @last_bucket_refresh[index] = current_time
              target_id = generate_random_id_for_bucket(index)
              log(:debug, "Refreshing bucket #{index} with target #{target_id.unpack1('H*')[0,8]}")
              buckets_to_refresh << target_id # 收集需要刷新的bucket，在锁外处理
            end
          end
        end
        
        # 在锁外执行回调，避免递归锁
        nodes_to_ping.each do |node|
          yield node if block_given?
        end
        
        buckets_to_refresh.each do |target_id|
          yield target_id if block_given?
        end
      end

      def fill_empty_buckets
        # 先收集需要填充的bucket，在锁外执行回调，避免递归锁
        empty_buckets = []
        
        @mutex.synchronize do
          @buckets.each_with_index do |bucket, index|
            if bucket.nodes.empty?
              target_id = generate_random_id_for_bucket(index)
              log(:debug, "Filling empty bucket #{index} with target #{target_id.unpack1('H*')[0,8]}")
              empty_buckets << target_id # 收集需要填充的bucket，在锁外处理
            end
          end
        end
        
        # 在锁外执行回调，避免递归锁
        empty_buckets.each do |target_id|
          yield target_id if block_given?
        end
      end

      def stats
        @mutex.synchronize do
          {
            total_nodes: @total_nodes,
            bucket_distribution: @buckets.map.with_index { |bucket, i| [i, bucket.nodes.size] }.to_h,
            replacement_cache_sizes: @buckets.map.with_index { |bucket, i| [i, bucket.replacement_cache.size] }.to_h,
            **@stats
          }
        end
      end

      def routing_table_info
        @mutex.synchronize do
          {
            buckets: @buckets.map.with_index do |bucket, index|
              {
                index: index,
                node_count: bucket.nodes.size,
                replacement_count: bucket.replacement_cache.size,
                nodes: bucket.nodes.map(&:to_hash)
              }
            end.reject { |b| b[:node_count] == 0 }
          }
        end
      end

      private

      def valid_node?(node)
        return false unless node.id && node.id.bytesize == 20
        return false unless node.ip && node.port
        return false if node.port < 1 || node.port > 65535
        
        # Basic IP validation
        begin
          IPAddr.new(node.ip)
        rescue IPAddr::InvalidAddressError
          return false
        end
        
        true
      end

      def calculate_bucket_index(node_id)
        distance = xor_distance(@self_id, node_id)
        return 0 if distance == 0
        
        # Find the position of the most significant bit
        # This gives us the bucket index (0-159)
        bit_length = distance.bit_length - 1
        [bit_length, BUCKET_COUNT - 1].min
      end

      def xor_distance(id1, id2)
        # Efficient XOR distance calculation
        # Convert to integers and XOR
        int1 = id1.unpack('B*')[0].to_i(2)
        int2 = id2.unpack('B*')[0].to_i(2)
        int1 ^ int2
      end

      def handle_full_bucket(bucket, new_node, bucket_index)
        # Kademlia bucket management when bucket is full
        
        # First, try to remove any unresponsive nodes
        unresponsive_nodes = bucket.nodes.select { |n| !n.responsive? }
        if !unresponsive_nodes.empty?
          node_to_remove = unresponsive_nodes.first
          bucket.nodes.delete(node_to_remove)
          bucket.nodes << new_node
          @stats[:nodes_added] += 1
          log(:info, "Replaced unresponsive node #{node_to_remove.short_id} with #{new_node.short_id}")
          return true
        end
        
        # If this is our own bucket (bucket 0), we can split it
        if bucket_index == 0 && can_split_bucket?(bucket_index)
          split_bucket(bucket_index)
          # Retry adding the node after split
          return add_node(new_node)
        end
        
        # Add to replacement cache
        add_to_replacement_cache(bucket, new_node)
        @stats[:failed_additions] += 1
        false
      end

      def can_split_bucket?(bucket_index)
        # Can only split the bucket containing our own ID
        # This is typically bucket 0 (closest to our ID)
        bucket_index == 0
      end

      def split_bucket(bucket_index)
        # Split bucket logic - more complex in real implementation
        # For now, just log the attempt
        @stats[:bucket_splits] += 1
        log(:info, "Splitting bucket #{bucket_index}")
      end

      def add_to_replacement_cache(bucket, new_node)
        # Add to replacement cache, maintaining size limit
        existing_index = bucket.replacement_cache.index { |n| n.id == new_node.id }
        if existing_index
          # Update existing node in cache
          bucket.replacement_cache[existing_index].update_from(new_node)
        else
          # Add new node to cache
          bucket.replacement_cache << new_node
          # Maintain cache size limit
          if bucket.replacement_cache.size > REPLACEMENT_CACHE_SIZE
            bucket.replacement_cache.shift  # Remove oldest
          end
        end
        
        log(:debug, "Added node #{new_node.short_id} to replacement cache")
      end

      def should_refresh_bucket?(bucket_index, current_time)
        last_refresh = @last_bucket_refresh[bucket_index]
        return true unless last_refresh
        
        current_time - last_refresh > BUCKET_REFRESH_INTERVAL
      end

      def generate_random_id_for_bucket(bucket_index)
        # Generate a random ID that would fall into the specified bucket
        # This is used for bucket refresh operations
        
        if bucket_index == 0
          # For bucket 0, generate ID close to ours
          return generate_close_id
        end
        
        # For other buckets, generate ID at the appropriate distance
        distance = 1 << bucket_index
        target_int = @self_id.unpack('B*')[0].to_i(2) ^ distance
        
        # Add some randomness to lower bits
        random_bits = rand(1 << [bucket_index, 8].min)
        target_int |= random_bits
        
        # Convert back to 20-byte binary string
        binary_string = target_int.to_s(2).rjust(160, '0')
        [binary_string].pack('B*')
      end

      def generate_close_id
        # Generate an ID close to ours (for bucket 0 refresh)
        base_int = @self_id.unpack('B*')[0].to_i(2)
        # Flip a random bit in the lower portion
        bit_to_flip = rand(20)  # Flip one of the lower 20 bits
        flipped_int = base_int ^ (1 << bit_to_flip)
        
        binary_string = flipped_int.to_s(2).rjust(160, '0')
        [binary_string].pack('B*')
      end

      def yield_bucket_refresh(target_id)
        # This would be called with a block to perform actual refresh
        # The block would typically start an iterative find_node query
      end

      def log(level, message)
        @logger&.send(level, "[RoutingTable] #{message}")
      end

      # Internal bucket structure
      class Bucket
        attr_accessor :nodes, :replacement_cache, :last_updated

        def initialize
          @nodes = []
          @replacement_cache = []
          @last_updated = Time.now
        end

        def full?
          @nodes.size >= K_BUCKET_SIZE
        end

        def empty?
          @nodes.empty?
        end

        def touch
          @last_updated = Time.now
        end
      end
    end

    class EnhancedRemoteNode
      attr_reader :id, :ip, :port, :first_seen, :last_seen
      attr_accessor :failed_responses, :total_queries, :response_time_samples

      def initialize(id, ip, port, logger = nil)
        @id = id
        @ip = ip
        @port = port
        @logger = logger
        @first_seen = Time.now
        @last_seen = Time.now
        @failed_responses = 0
        @total_queries = 0
        @response_time_samples = []
        @last_response_time = nil
      end

      def mark_responsive(response_time = nil)
        @last_seen = Time.now
        @failed_responses = 0
        @total_queries += 1
        
        if response_time
          @response_time_samples << response_time
          @response_time_samples = @response_time_samples.last(10)  # Keep last 10 samples
          @last_response_time = response_time
        end
      end

      def mark_unresponsive
        @failed_responses += 1
        @total_queries += 1
      end

      def responsive?
        @failed_responses < EnhancedRoutingTable::MAX_FAILED_RESPONSES &&
        (Time.now - @last_seen) < EnhancedRoutingTable::STALE_NODE_THRESHOLD
      end

      def average_response_time
        return nil if @response_time_samples.empty?
        @response_time_samples.sum.to_f / @response_time_samples.size
      end

      def reliability_score
        return 0.0 if @total_queries == 0
        success_rate = (@total_queries - @failed_responses).to_f / @total_queries
        freshness = 1.0 - [(Time.now - @last_seen) / EnhancedRoutingTable::STALE_NODE_THRESHOLD, 1.0].min
        (success_rate * 0.7) + (freshness * 0.3)
      end

      def update_from(other_node)
        # Update information from another node instance
        @last_seen = Time.now if other_node.last_seen > @last_seen
        # Don't reset failure counts - let them accumulate
      end

      def short_id
        @id ? @id.unpack1('H*')[0, 8] : 'unknown'
      end

      def to_hash
        {
          id: @id&.unpack1('H*'),
          ip: @ip,
          port: @port,
          first_seen: @first_seen,
          last_seen: @last_seen,
          failed_responses: @failed_responses,
          total_queries: @total_queries,
          responsive: responsive?,
          reliability_score: reliability_score,
          average_response_time: average_response_time
        }
      end

      def ==(other)
        return false unless other.is_a?(EnhancedRemoteNode)
        @id == other.id || (@ip == other.ip && @port == other.port)
      end

      def hash
        (@id || "#{@ip}:#{@port}").hash
      end

      alias_method :eql?, :==
    end
  end
end