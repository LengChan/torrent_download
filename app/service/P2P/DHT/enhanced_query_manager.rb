# app/service/P2P/DHT/enhanced_query_manager.rb
require 'thread'

module P2P
  module DHT
    class EnhancedQueryManager
      QUERY_TIMEOUT = 15  # seconds
      MAX_CONCURRENT_QUERIES = 500
      TID_LENGTH = 4
      
      # Query priority levels
      PRIORITY_HIGH = 0
      PRIORITY_NORMAL = 1
      PRIORITY_LOW = 2

      def initialize(dht_node)
        @node = dht_node
        @logger = @node.instance_variable_get(:@logger)
        @pending_queries = {}  # tid => query_info
        @query_queue = {
          PRIORITY_HIGH => [],
          PRIORITY_NORMAL => [],
          PRIORITY_LOW => []
        }
        @mutex = Thread::Mutex.new
        @running = true
        @query_stats = QueryStats.new
        
        start_background_threads
      end

      def send_query(query_type, args, ip, port, priority: PRIORITY_NORMAL, timeout: QUERY_TIMEOUT, &callback)
        return false unless @running
        
        # Check if we're at capacity
        if @pending_queries.size >= MAX_CONCURRENT_QUERIES
          log(:warn, "Query capacity exceeded, dropping #{query_type} to #{ip}:#{port}")
          callback&.call(nil, ip, port, [500, "Server overloaded"])
          return false
        end
        
        tid = generate_tid
        query_info = {
          tid: tid,
          type: query_type,
          args: args,
          ip: ip,
          port: port,
          callback: callback,
          priority: priority,
          timeout: timeout,
          created_at: Time.now,
          attempts: 0
        }
        
        @mutex.synchronize do
          @pending_queries[tid] = query_info
          @query_queue[priority] << query_info
        end
        
        process_query_queue
        true
      end

      def handle_response(tid, response_data, remote_ip, remote_port)
        query_info = nil
        
        @mutex.synchronize do
          query_info = @pending_queries.delete(tid)
        end
        
        if query_info
          response_time = Time.now - query_info[:created_at]
          @query_stats.record_response(query_info[:type], response_time)
          
          log(:debug, "Received #{query_info[:type]} response from #{remote_ip}:#{remote_port} " \
                      "(#{(response_time * 1000).round(1)}ms)")
          
          # Validate response
          if valid_response?(response_data, query_info[:type])
            query_info[:callback]&.call(response_data, remote_ip, remote_port, nil)
          else
            @query_stats.record_invalid_response(query_info[:type])
            query_info[:callback]&.call(nil, remote_ip, remote_port, [203, "Invalid response"])
          end
        else
          log(:debug, "Received response for unknown TID: #{tid.unpack1('H*')}")
        end
      end

      def handle_error(tid, error_data, remote_ip, remote_port)
        query_info = nil
        
        @mutex.synchronize do
          query_info = @pending_queries.delete(tid)
        end
        
        if query_info
          @query_stats.record_error(query_info[:type])
          log(:debug, "Received error for #{query_info[:type]} from #{remote_ip}:#{remote_port}: #{error_data}")
          query_info[:callback]&.call(nil, remote_ip, remote_port, error_data)
        end
      end

      def query_statistics
        @query_stats.to_hash.merge(
          pending_queries: @pending_queries.size,
          queue_sizes: @query_queue.transform_values(&:size)
        )
      end

      def shutdown
        @running = false
        
        # Cancel all pending queries
        @mutex.synchronize do
          @pending_queries.each do |tid, query_info|
            query_info[:callback]&.call(nil, query_info[:ip], query_info[:port], [0, "Shutdown"])
          end
          @pending_queries.clear
          @query_queue.each_value(&:clear)
        end
        
        [@timeout_thread, @queue_processor_thread].each(&:kill)
        log(:info, "Query manager shut down")
      end

      private

      def start_background_threads
        @timeout_thread = Thread.new { timeout_checker_loop }
        @queue_processor_thread = Thread.new { queue_processor_loop }
        
        [@timeout_thread, @queue_processor_thread].each do |thread|
          thread.abort_on_exception = true
        end
      end

      def timeout_checker_loop
        while @running
          begin
            sleep(1)
            check_timeouts
          rescue => e
            log(:error, "Error in timeout checker: #{e.message}")
            break unless @running
          end
        end
      end

      def check_timeouts
        current_time = Time.now
        timed_out_queries = []
        
        @mutex.synchronize do
          @pending_queries.each do |tid, query_info|
            if current_time - query_info[:created_at] > query_info[:timeout]
              timed_out_queries << tid
            end
          end
        end
        
        timed_out_queries.each { |tid| handle_timeout(tid) }
      end

      def handle_timeout(tid)
        query_info = nil
        
        @mutex.synchronize do
          query_info = @pending_queries.delete(tid)
        end
        
        return unless query_info
        
        @query_stats.record_timeout(query_info[:type])
        
        # Decide if we should retry
        if should_retry?(query_info)
          retry_query(query_info)
        else
          log(:debug, "Query #{query_info[:type]} to #{query_info[:ip]}:#{query_info[:port]} timed out")
          query_info[:callback]&.call(nil, query_info[:ip], query_info[:port], [0, "Timeout"])
        end
      end

      def should_retry?(query_info)
        # Retry important queries once
        query_info[:attempts] < 1 && 
        query_info[:priority] <= PRIORITY_NORMAL &&
        %w[ping find_node].include?(query_info[:type])
      end

      def retry_query(query_info)
        query_info[:attempts] += 1
        query_info[:created_at] = Time.now
        query_info[:timeout] *= 1.5  # Increase timeout for retry
        
        @mutex.synchronize do
          @pending_queries[query_info[:tid]] = query_info
          @query_queue[query_info[:priority]] << query_info
        end
        
        log(:debug, "Retrying #{query_info[:type]} to #{query_info[:ip]}:#{query_info[:port]} " \
                    "(attempt #{query_info[:attempts] + 1})")
      end

      def queue_processor_loop
        while @running
          begin
            sleep(0.01)  # 10ms processing interval
            process_query_queue
          rescue => e
            log(:error, "Error in queue processor: #{e.message}")
            break unless @running
          end
        end
      end

      def process_query_queue
        # Process queries by priority
        [PRIORITY_HIGH, PRIORITY_NORMAL, PRIORITY_LOW].each do |priority|
          query_info = nil
          
          @mutex.synchronize do
            query_info = @query_queue[priority].shift
          end
          
          if query_info
            send_query_packet(query_info)
            break  # Process one query per cycle
          end
        end
      end

      def send_query_packet(query_info)
        message = {
          't' => query_info[:tid],
          'y' => 'q',
          'q' => query_info[:type],
          'a' => query_info[:args].merge('id' => @node.node_id)
        }
        
        begin
          data = BEncode.dump(message)
          @node.instance_variable_get(:@socket).send(data, 0, query_info[:ip], query_info[:port])
          @query_stats.record_query_sent(query_info[:type])
          
          log(:debug, "Sent #{query_info[:type]} to #{query_info[:ip]}:#{query_info[:port]} " \
                      "(TID: #{query_info[:tid].unpack1('H*')})")
          
        rescue => e
          log(:error, "Failed to send #{query_info[:type]} to #{query_info[:ip]}:#{query_info[:port]}: #{e.message}")
          
          # Remove from pending and call callback with error
          @mutex.synchronize { @pending_queries.delete(query_info[:tid]) }
          query_info[:callback]&.call(nil, query_info[:ip], query_info[:port], [0, "Send failed: #{e.message}"])
        end
      end

      def generate_tid
        # Generate unique transaction ID
        loop do
          tid = SecureRandom.random_bytes(TID_LENGTH)
          return tid unless @pending_queries.key?(tid)
        end
      end

      def valid_response?(response_data, query_type)
        return false unless response_data.is_a?(Hash)
        return false unless response_data['id']&.bytesize == 20
        
        case query_type
        when 'ping'
          true  # ping just needs valid ID
        when 'find_node'
          response_data.key?('nodes') || response_data.key?('nodes6')
        when 'get_peers'
          response_data.key?('values') || response_data.key?('nodes') || response_data.key?('nodes6')
        when 'announce_peer'
          true  # announce_peer just needs valid ID
        else
          false
        end
      end

      def log(level, message)
        @logger&.send(level, "[QueryManager] #{message}")
      end

      class QueryStats
        def initialize
          @stats = Hash.new(0)
          @response_times = {}
          @mutex = Thread::Mutex.new
        end

        def record_query_sent(query_type)
          @mutex.synchronize do
            @stats["#{query_type}_sent"] += 1
            @stats["total_sent"] += 1
          end
        end

        def record_response(query_type, response_time)
          @mutex.synchronize do
            @stats["#{query_type}_responses"] += 1
            @stats["total_responses"] += 1
            
            @response_times[query_type] ||= []
            @response_times[query_type] << response_time
            # Keep only last 100 response times per query type
            @response_times[query_type] = @response_times[query_type].last(100)
          end
        end

        def record_timeout(query_type)
          @mutex.synchronize do
            @stats["#{query_type}_timeouts"] += 1
            @stats["total_timeouts"] += 1
          end
        end

        def record_error(query_type)
          @mutex.synchronize do
            @stats["#{query_type}_errors"] += 1
            @stats["total_errors"] += 1
          end
        end

        def record_invalid_response(query_type)
          @mutex.synchronize do
            @stats["#{query_type}_invalid"] += 1
            @stats["total_invalid"] += 1
          end
        end

        def success_rate(query_type = nil)
          @mutex.synchronize do
            if query_type
              sent = @stats["#{query_type}_sent"]
              responses = @stats["#{query_type}_responses"]
            else
              sent = @stats["total_sent"]
              responses = @stats["total_responses"]
            end
            
            return 0.0 if sent == 0
            (responses.to_f / sent * 100).round(1)
          end
        end

        def average_response_time(query_type)
          @mutex.synchronize do
            times = @response_times[query_type]
            return 0.0 unless times && !times.empty?
            
            (times.sum / times.size * 1000).round(1)  # Convert to milliseconds
          end
        end

        def to_hash
          @mutex.synchronize do
            base_stats = @stats.dup
            
            # Add calculated metrics
            %w[ping find_node get_peers announce_peer].each do |query_type|
              base_stats["#{query_type}_success_rate"] = success_rate(query_type)
              base_stats["#{query_type}_avg_response_time"] = average_response_time(query_type)
            end
            
            base_stats["overall_success_rate"] = success_rate
            base_stats
          end
        end
      end
    end
  end
end