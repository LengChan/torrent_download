# lib/tasks/dht.rake
namespace :dht do
  desc "Start DHT node for testing"
  task :start, [:port] => :environment do |task, args|
    port = (args[:port] || 6881).to_i
    
    puts "Starting DHT node on port #{port}..."
    
    # Create logger
    logger = Logger.new(STDOUT)
    logger.level = Logger::INFO
    logger.formatter = proc do |severity, datetime, progname, msg|
      "[#{datetime.strftime('%H:%M:%S')}] #{severity}: #{msg}\n"
    end
    
    # Create and start DHT node
    node = P2P::DHT::ImprovedNode.new(
      port: port,
      config: {
        logger: logger,
        enable_security_extensions: true
      }
    )
    
    # Set up signal handlers for graceful shutdown
    shutdown = proc do
      puts "\nShutting down DHT node..."
      node.stop
      exit 0
    end
    
    Signal.trap('INT', &shutdown)
    Signal.trap('TERM', &shutdown)
    
    begin
      node.start
      
      puts "DHT node started successfully!"
      puts "Node ID: #{node.node_id.unpack1('H*')}"
      puts "Listening on port: #{port}"
      puts "Press Ctrl+C to stop"
      
      # Keep main thread alive and show stats periodically
      loop do
        sleep(30)
        
        info = node.node_info
        puts "\n--- DHT Node Statistics ---"
        puts "Routing table size: #{info[:routing_table_size]}"
        puts "Peers stored: #{info[:peers_stored]}"
        puts "Uptime: #{info[:stats][:uptime].round(1)}s"
        puts "Queries received: #{info[:stats][:queries_received]}"
        puts "Responses sent: #{info[:stats][:responses_sent]}"
        puts "Queries per second: #{info[:stats][:queries_per_second].round(2)}"
      end
      
    rescue => e
      puts "Error starting DHT node: #{e.message}"
      puts e.backtrace.join("\n")
      exit 1
    end
  end
  
  desc "Test DHT node connectivity"
  task :ping, [:target_ip, :target_port] => :environment do |task, args|
    target_ip = args[:target_ip] || '127.0.0.1'
    target_port = (args[:target_port] || 6881).to_i
    
    puts "Testing DHT connectivity to #{target_ip}:#{target_port}..."
    
    # Create temporary DHT node for testing
    logger = Logger.new('/dev/null')  # Quiet logger
    test_node = P2P::DHT::ImprovedNode.new(port: 0, config: { logger: logger })
    
    begin
      test_node.start
      
      response_received = false
      response_time = nil
      error_message = nil
      
      start_time = Time.now
      test_node.send_ping(target_ip, target_port) do |response, ip, port, error|
        response_time = Time.now - start_time
        response_received = true
        
        if error
          error_message = error.is_a?(Array) ? error[1] : error.to_s
        elsif response && response['id']
          puts "✓ Ping successful!"
          puts "  Response time: #{(response_time * 1000).round(1)}ms"
          puts "  Remote node ID: #{response['id'].unpack1('H*')}"
        else
          error_message = "Invalid response format"
        end
      end
      
      # Wait for response
      timeout = 10
      elapsed = 0
      while !response_received && elapsed < timeout
        sleep(0.1)
        elapsed += 0.1
      end
      
      if !response_received
        puts "✗ Ping failed: Timeout after #{timeout}s"
        exit 1
      elsif error_message
        puts "✗ Ping failed: #{error_message}"
        exit 1
      end
      
    ensure
      test_node.stop
    end
  end
  
  desc "Find peers for a torrent"
  task :find_peers, [:info_hash] => :environment do |task, args|
    info_hash_hex = args[:info_hash]
    
    if !info_hash_hex || info_hash_hex.length != 40
      puts "Usage: rake dht:find_peers[INFO_HASH]"
      puts "INFO_HASH must be 40 hex characters"
      exit 1
    end
    
    info_hash_bytes = [info_hash_hex].pack('H*')
    
    puts "Finding peers for info_hash: #{info_hash_hex}"
    
    # Create DHT node
    logger = Logger.new(STDOUT)
    logger.level = Logger::INFO
    
    node = P2P::DHT::ImprovedNode.new(
      port: 0,  # Use random port
      config: { logger: logger }
    )
    
    peers_found = []
    
    node.on_get_peers_response = proc do |target_id, peers|
      if target_id == info_hash_bytes
        peers_found.concat(peers)
        puts "Found #{peers.size} peers: #{peers.map { |p| "#{p[:ip]}:#{p[:port]}" }.join(', ')}"
      end
    end
    
    begin
      node.start
      puts "DHT node started, beginning peer search..."
      
      # Start the search
      node.find_peers(info_hash_bytes)
      
      # Wait for results
      puts "Searching for peers (this may take 30-60 seconds)..."
      sleep(60)
      
      puts "\n--- Search Results ---"
      if peers_found.empty?
        puts "No peers found for this torrent"
      else
        puts "Found #{peers_found.uniq.size} unique peers:"
        peers_found.uniq.each do |peer|
          puts "  #{peer[:ip]}:#{peer[:port]}"
        end
      end
      
    ensure
      node.stop
    end
  end
  
  desc "Show DHT node statistics"
  task :stats, [:port] => :environment do |task, args|
    port = (args[:port] || 6881).to_i
    
    puts "Connecting to DHT node on port #{port}..."
    
    # Create temporary client to ping the node and get info
    logger = Logger.new('/dev/null')
    client = P2P::DHT::ImprovedNode.new(port: 0, config: { logger: logger })
    
    begin
      client.start
      
      # Try to ping the target node to see if it's running
      response_received = false
      node_info = nil
      
      client.send_ping('127.0.0.1', port) do |response, ip, port_num, error|
        response_received = true
        if response && response['id']
          node_info = {
            node_id: response['id'].unpack1('H*'),
            responsive: true
          }
        end
      end
      
      # Wait for response
      sleep(2)
      
      if node_info
        puts "✓ DHT node is running"
        puts "Node ID: #{node_info[:node_id]}"
        
        # Additional stats would require implementing a custom protocol
        # or exposing an HTTP endpoint for monitoring
        puts "\nNote: For detailed statistics, implement monitoring endpoint"
      else
        puts "✗ DHT node is not responding on port #{port}"
        puts "Make sure the node is running with: rake dht:start[#{port}]"
        exit 1
      end
      
    ensure
      client.stop
    end
  end
  
  desc "Bootstrap DHT network discovery"
  task :bootstrap => :environment do
    puts "Testing DHT bootstrap process..."
    
    logger = Logger.new(STDOUT)
    logger.level = Logger::DEBUG
    
    node = P2P::DHT::ImprovedNode.new(
      port: 0,
      config: { 
        logger: logger,
        bootstrap_timeout: 30
      }
    )
    
    begin
      puts "Starting bootstrap node..."
      node.start
      
      # Let bootstrap process run
      sleep(30)
      
      info = node.node_info
      puts "\n--- Bootstrap Results ---"
      puts "Routing table size: #{info[:routing_table_size]}"
      
      if info[:routing_table_size] > 0
        puts "✓ Bootstrap successful! Connected to DHT network"
      else
        puts "✗ Bootstrap failed - no nodes discovered"
        puts "This might indicate network connectivity issues"
      end
      
    ensure
      node.stop
    end
  end
  
  desc "Run DHT performance benchmark"
  task :benchmark => :environment do
    puts "Running DHT performance benchmark..."
    
    require 'benchmark'
    
    # Test routing table performance
    puts "\n1. Routing Table Performance"
    routing_table = P2P::DHT::EnhancedRoutingTable.new(SecureRandom.random_bytes(20), Logger.new('/dev/null'))
    
    add_time = Benchmark.realtime do
      1000.times do |i|
        node_id = SecureRandom.random_bytes(20)
        node = P2P::DHT::EnhancedRemoteNode.new(node_id, "10.0.#{i/255}.#{i%255}", 6881)
        routing_table.add_node(node)
      end
    end
    
    puts "  Added 1000 nodes in #{(add_time * 1000).round(1)}ms"
    
    search_time = Benchmark.realtime do
      100.times do
        target_id = SecureRandom.random_bytes(20)
        routing_table.find_closest_nodes(target_id, 8)
      end
    end
    
    puts "  100 closest node searches in #{(search_time * 1000).round(1)}ms"
    puts "  Average search time: #{(search_time * 10).round(2)}ms"
    
    # Test distance calculation performance
    puts "\n2. Distance Calculation Performance"
    id1 = SecureRandom.random_bytes(20)
    id2 = SecureRandom.random_bytes(20)
    
    calc_time = Benchmark.realtime do
      10000.times do
        routing_table.send(:xor_distance, id1, id2)
      end
    end
    
    puts "  10,000 distance calculations in #{(calc_time * 1000).round(1)}ms"
    puts "  Average calculation time: #{(calc_time * 100).round(4)}ms"
    
    # Test security manager performance
    puts "\n3. Security Manager Performance"
    security_manager = P2P::DHT::SecurityManager.new(Logger.new('/dev/null'))
    
    validation_time = Benchmark.realtime do
      1000.times do |i|
        ip = "192.168.#{i/255}.#{i%255}"
        security_manager.validate_source(ip, 6881)
      end
    end
    
    puts "  1000 IP validations in #{(validation_time * 1000).round(1)}ms"
    puts "  Average validation time: #{(validation_time).round(4)}ms"
    
    puts "\n✓ Benchmark completed"
  end
end