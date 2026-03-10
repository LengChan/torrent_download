# app/service/P2P/DHT/enhanced_iterative_finder.rb
require_relative 'sorted_node_set'

module P2P
  module DHT
    class EnhancedIterativeFinder
      # Kademlia parameters
      ALPHA = 3           # Concurrency parameter - number of parallel queries
      K = 8              # Number of closest nodes to maintain
      MAX_ITERATIONS = 20 # Maximum iterations to prevent infinite loops
      STALL_THRESHOLD = 3 # Iterations without improvement before terminating
      
      # Timeouts and delays
      QUERY_TIMEOUT = 10      # Individual query timeout
      ITERATION_DELAY = 0.1   # Delay between iterations
      SHORTLIST_SIZE = K * 2  # Size of closest nodes shortlist

      def initialize(dht_node, target_id, query_type, initial_nodes)
        @node = dht_node
        @logger = @node.instance_variable_get(:@logger)
        @target_id = target_id
        @query_type = query_type  # :find_node or :get_peers
        
        # Node management
        @shortlist = initial_nodes.dup
        @queried_nodes = Set.new
        @active_queries = 0
        @closest_nodes = SortedNodeSet.new { |a, b| 
          distance_compare(a.id, b.id, @target_id) 
        }
        
        # Algorithm state
        @iterations = 0
        @stall_count = 0
        @closest_distance = nil
        @found_peers = []
        @search_complete = false
        
        # Statistics
        @stats = {
          start_time: Time.now,
          queries_sent: 0,
          responses_received: 0,
          nodes_discovered: 0,
          peers_found: 0
        }
        
        @mutex = Thread::Mutex.new
        
        # Initialize with the closest nodes from initial set
        initial_nodes.each { |node| @closest_nodes.add(node) if node.id }
        
        log(:info, "Starting #{@query_type} search for #{@target_id.unpack1('H*')} " \
                   "with #{initial_nodes.size} initial nodes")
      end

      def start
        return if @search_complete
        
        # Remove our own ID from consideration
        @shortlist.reject! { |node| node.id == @node.node_id }
        @closest_nodes.reject! { |node| node.id == @node.node_id }
        
        if @shortlist.empty?
          log(:warn, "No initial nodes for search")
          complete_search
          return
        end
        
        # Start the iterative process
        Thread.new { run_search_loop }
      end

      private

      def run_search_loop
        while should_continue_search?
          @iterations += 1
          
          begin
            iteration_start_distance = current_closest_distance
            
            # Send queries to the closest unqueried nodes
            send_parallel_queries
            
            # Wait for responses or timeout
            wait_for_responses
            
            # Check for improvement
            if improved_since?(iteration_start_distance)
              @stall_count = 0
            else
              @stall_count += 1
            end
            
            log(:debug, "Iteration #{@iterations}: #{@closest_nodes.size} closest nodes, " \
                        "stall count: #{@stall_count}")
            
            # Small delay between iterations
            sleep(ITERATION_DELAY)
            
          rescue => e
            log(:error, "Error in search iteration: #{e.message}")
            break
          end
        end
        
        complete_search
      end

      def should_continue_search?
        return false if @search_complete
        return false if @iterations >= MAX_ITERATIONS
        return false if @stall_count >= STALL_THRESHOLD
        return false if @shortlist.empty? && @active_queries == 0
        
        # For get_peers, we can terminate early if we found enough peers
        if @query_type == :get_peers && @found_peers.size >= K
          log(:info, "Found sufficient peers (#{@found_peers.size}), terminating search")
          return false
        end
        
        true
      end

      def send_parallel_queries
        queries_to_send = [@shortlist.size, ALPHA - @active_queries].min
        
        queries_to_send.times do
          node = select_next_query_node
          break unless node
          
          send_query_to_node(node)
        end
      end

      def select_next_query_node
        # Find the closest unqueried node
        candidate = @shortlist.find { |node| !@queried_nodes.include?(node.id) }
        
        if candidate
          @shortlist.delete(candidate)
          @queried_nodes.add(candidate.id)
          return candidate
        end
        
        nil
      end

      def send_query_to_node(node)
        @mutex.synchronize { @active_queries += 1 }
        @stats[:queries_sent] += 1
        
        case @query_type
        when :find_node
          @node.send_find_node(node.ip, node.port, @target_id) do |response, ip, port, error|
            handle_find_node_response(response, error, node, ip, port)
          end
        when :get_peers
          @node.send_get_peers(node.ip, node.port, @target_id) do |response, ip, port, error|
            handle_get_peers_response(response, error, node, ip, port)
          end
        end
        
        log(:debug, "Sent #{@query_type} query to #{node.ip}:#{node.port}")
      end

      def handle_find_node_response(response, error, queried_node, ip, port)
        @mutex.synchronize { @active_queries -= 1 }
        
        if error || !response
          log(:debug, "Query to #{ip}:#{port} failed: #{error}")
          return
        end
        
        @stats[:responses_received] += 1
        
        # Update the queried node's info
        if response['id']
          queried_node.id = response['id'] if queried_node.id.nil?
          @closest_nodes.add(queried_node)
        end
        
        # Process nodes from response
        if response['nodes']
          new_nodes = decode_compact_node_info(response['nodes'])
          process_discovered_nodes(new_nodes)
        end
      end

      def handle_get_peers_response(response, error, queried_node, ip, port)
        @mutex.synchronize { @active_queries -= 1 }
        
        if error || !response
          log(:debug, "get_peers query to #{ip}:#{port} failed: #{error}")
          return
        end
        
        @stats[:responses_received] += 1
        
        # Update the queried node's info
        if response['id']
          queried_node.id = response['id'] if queried_node.id.nil?
          @closest_nodes.add(queried_node)
        end
        
        # Check for peers in response
        if response['values']
          peers = decode_peer_values(response['values'])
          @found_peers.concat(peers)
          @stats[:peers_found] += peers.size
          
          log(:info, "Found #{peers.size} peers from #{ip}:#{port}, total: #{@found_peers.size}")
          
          # Notify the node about found peers
          @node.on_get_peers_response&.call(@target_id, peers)
        end
        
        # Process nodes from response (alternative sources)
        if response['nodes']
          new_nodes = decode_compact_node_info(response['nodes'])
          process_discovered_nodes(new_nodes)
        end
      end

      def process_discovered_nodes(new_nodes)
        return if new_nodes.empty?
        
        @stats[:nodes_discovered] += new_nodes.size
        
        new_nodes.each do |node|
          next if node.id == @node.node_id  # Skip ourselves
          next if @queried_nodes.include?(node.id)  # Skip already queried
          
          @closest_nodes.add(node)
          
          # Add to shortlist if it's close enough
          if @shortlist.size < SHORTLIST_SIZE || 
             distance_to_target(node.id) < distance_to_target(@shortlist.last.id)
            @shortlist << node
            @shortlist.sort_by! { |n| distance_to_target(n.id) }
            @shortlist = @shortlist.first(SHORTLIST_SIZE)
          end
        end
        
        log(:debug, "Processed #{new_nodes.size} new nodes, " \
                    "shortlist size: #{@shortlist.size}, " \
                    "closest nodes: #{@closest_nodes.size}")
      end

      def wait_for_responses
        # Wait for all active queries to complete or timeout
        timeout = Time.now + QUERY_TIMEOUT
        
        while @active_queries > 0 && Time.now < timeout
          sleep(0.1)
        end
        
        if @active_queries > 0
          log(:debug, "#{@active_queries} queries still active after timeout")
        end
      end

      def improved_since?(previous_distance)
        current_distance = current_closest_distance
        return false unless current_distance && previous_distance
        
        current_distance < previous_distance
      end

      def current_closest_distance
        return nil if @closest_nodes.empty?
        distance_to_target(@closest_nodes.first.id)
      end

      def distance_to_target(node_id)
        return Float::INFINITY unless node_id
        xor_distance(node_id, @target_id)
      end

      def xor_distance(id1, id2)
        # Calculate XOR distance between two node IDs
        int1 = id1.unpack('B*')[0].to_i(2)
        int2 = id2.unpack('B*')[0].to_i(2)
        int1 ^ int2
      end

      def distance_compare(id1, id2, target)
        dist1 = xor_distance(id1, target)
        dist2 = xor_distance(id2, target)
        dist1 <=> dist2
      end

      def decode_compact_node_info(nodes_string)
        nodes = []
        return nodes unless nodes_string && nodes_string.bytesize % 26 == 0
        
        nodes_string.scan(/.{26}/m).each do |entry|
          node_id = entry.byteslice(0, 20)
          ip_bytes = entry.byteslice(20, 4)
          port_bytes = entry.byteslice(24, 2)
          
          begin
            ip_str = IPAddr.new_ntoh(ip_bytes).to_s
            port_num = port_bytes.unpack1('n')
            
            # Basic validation
            next if port_num < 1 || port_num > 65535
            next unless valid_ip?(ip_str)
            
            nodes << EnhancedRemoteNode.new(node_id, ip_str, port_num, @logger)
          rescue => e
            log(:debug, "Failed to decode node info: #{e.message}")
          end
        end
        
        nodes
      end

      def decode_peer_values(values)
        peers = []
        
        values.each do |value|
          next unless value.bytesize == 6  # 4 bytes IP + 2 bytes port
          
          begin
            ip_bytes = value.byteslice(0, 4)
            port_bytes = value.byteslice(4, 2)
            
            ip_str = IPAddr.new_ntoh(ip_bytes).to_s
            port_num = port_bytes.unpack1('n')
            
            # Basic validation
            next if port_num < 1 || port_num > 65535
            next unless valid_ip?(ip_str)
            
            peers << { ip: ip_str, port: port_num }
          rescue => e
            log(:debug, "Failed to decode peer value: #{e.message}")
          end
        end
        
        peers
      end

      def valid_ip?(ip_str)
        begin
          addr = IPAddr.new(ip_str)
          # Reject private/local addresses for security
          return false if addr.private? || addr.loopback? || addr.link_local?
          true
        rescue IPAddr::InvalidAddressError
          false
        end
      end

      def complete_search
        @search_complete = true
        duration = Time.now - @stats[:start_time]
        
        final_stats = @stats.merge(
          duration: duration,
          iterations: @iterations,
          success: @stats[:responses_received] > 0
        )
        
        case @query_type
        when :find_node
          closest_final = @closest_nodes.first(K)
          log(:info, "find_node search completed: #{closest_final.size} closest nodes found " \
                     "in #{duration.round(2)}s (#{@iterations} iterations)")
        when :get_peers
          log(:info, "get_peers search completed: #{@found_peers.size} peers found " \
                     "in #{duration.round(2)}s (#{@iterations} iterations)")
        end
        
        log(:debug, "Search statistics: #{final_stats}")
      end

      def log(level, message)
        @logger&.send(level, "[IterativeFinder] #{message}")
      end
    end
  end
end