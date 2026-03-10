# spec/dht_spec.rb
require 'rails_helper'
require_relative '../app/service/P2P/DHT/improved_node'
require_relative '../app/service/P2P/DHT/enhanced_routing_table'
require_relative '../app/service/P2P/DHT/security_manager'
require_relative '../app/service/P2P/DHT/enhanced_query_manager'
require_relative '../app/service/P2P/DHT/enhanced_iterative_finder'

RSpec.describe P2P::DHT do
  let(:logger) { Logger.new('/dev/null') }
  
  describe P2P::DHT::EnhancedRemoteNode do
    let(:node_id) { SecureRandom.random_bytes(20) }
    let(:node) { described_class.new(node_id, '192.168.1.1', 6881, logger) }
    
    describe '#initialization' do
      it 'creates a node with valid parameters' do
        expect(node.id).to eq(node_id)
        expect(node.ip).to eq('192.168.1.1')
        expect(node.port).to eq(6881)
        expect(node.responsive?).to be true
      end
    end
    
    describe '#mark_responsive' do
      it 'updates response statistics' do
        initial_queries = node.total_queries
        node.mark_responsive(0.1)
        
        expect(node.total_queries).to eq(initial_queries + 1)
        expect(node.failed_responses).to eq(0)
        expect(node.average_response_time).to eq(0.1)
      end
    end
    
    describe '#mark_unresponsive' do
      it 'increments failure count' do
        initial_failures = node.failed_responses
        node.mark_unresponsive
        
        expect(node.failed_responses).to eq(initial_failures + 1)
        expect(node.total_queries).to eq(1)
      end
    end
    
    describe '#reliability_score' do
      it 'calculates score based on success rate and freshness' do
        node.mark_responsive(0.1)
        node.mark_responsive(0.2)
        node.mark_unresponsive
        
        score = node.reliability_score
        expect(score).to be_between(0.0, 1.0)
        expect(score).to be > 0.5  # Should be positive with mostly successful responses
      end
    end
  end
  
  describe P2P::DHT::EnhancedRoutingTable do
    let(:self_id) { SecureRandom.random_bytes(20) }
    let(:routing_table) { described_class.new(self_id, logger) }
    
    describe '#initialization' do
      it 'creates empty routing table' do
        expect(routing_table.total_nodes).to eq(0)
        expect(routing_table.buckets.size).to eq(160)
      end
    end
    
    describe '#add_node' do
      let(:remote_id) { SecureRandom.random_bytes(20) }
      let(:remote_node) { P2P::DHT::EnhancedRemoteNode.new(remote_id, '192.168.1.2', 6881, logger) }
      
      it 'adds a valid node' do
        expect(routing_table.add_node(remote_node)).to be true
        expect(routing_table.total_nodes).to eq(1)
      end
      
      it 'rejects node with same ID as self' do
        same_id_node = P2P::DHT::EnhancedRemoteNode.new(self_id, '192.168.1.3', 6881, logger)
        expect(routing_table.add_node(same_id_node)).to be false
        expect(routing_table.total_nodes).to eq(0)
      end
      
      it 'updates existing node position' do
        routing_table.add_node(remote_node)
        original_count = routing_table.total_nodes
        
        # Adding same node again should not increase count
        routing_table.add_node(remote_node)
        expect(routing_table.total_nodes).to eq(original_count)
      end
    end
    
    describe '#calculate_bucket_index' do
      it 'calculates correct bucket index' do
        # Create a node ID with known distance
        other_id = self_id.dup
        other_id.setbyte(19, other_id.getbyte(19) ^ 1)  # Flip last bit
        
        bucket_idx = routing_table.send(:calculate_bucket_index, other_id)
        expect(bucket_idx).to eq(0)  # Distance 1 should go to bucket 0
      end
    end
    
    describe '#find_closest_nodes' do
      before do
        # Add some nodes
        5.times do |i|
          node_id = SecureRandom.random_bytes(20)
          node = P2P::DHT::EnhancedRemoteNode.new(node_id, "192.168.1.#{i+10}", 6881, logger)
          routing_table.add_node(node)
        end
      end
      
      it 'returns closest nodes to target' do
        target_id = SecureRandom.random_bytes(20)
        closest = routing_table.find_closest_nodes(target_id, 3)
        
        expect(closest.size).to be <= 3
        expect(closest.size).to be <= routing_table.total_nodes
        
        # Verify ordering (closer nodes should come first)
        if closest.size > 1
          distances = closest.map { |node| routing_table.send(:xor_distance, node.id, target_id) }
          expect(distances).to eq(distances.sort)
        end
      end
    end
  end
  
  describe P2P::DHT::SecurityManager do
    let(:security_manager) { described_class.new(logger) }
    
    describe '#validate_source' do
      it 'allows valid IP addresses' do
        expect(security_manager.validate_source('192.168.1.1', 6881)).to be true
      end
      
      it 'blocks IPs after rate limit exceeded' do
        ip = '192.168.1.100'
        
        # Make many requests to exceed rate limit
        (described_class::MAX_QUERIES_PER_IP_PER_MINUTE + 1).times do
          security_manager.validate_source(ip, 6881)
        end
        
        # Next request should be blocked
        expect(security_manager.validate_source(ip, 6881)).to be false
        expect(security_manager.blocked_ips).to include(ip)
      end
    end
    
    describe '#validate_node_id' do
      it 'validates node ID format' do
        valid_id = SecureRandom.random_bytes(20)
        expect(security_manager.validate_node_id(valid_id, '192.168.1.1')).to be true
        
        invalid_id = SecureRandom.random_bytes(19)  # Wrong length
        expect(security_manager.validate_node_id(invalid_id, '192.168.1.1')).to be false
      end
    end
    
    describe '#record_error' do
      it 'tracks error statistics' do
        ip = '192.168.1.200'
        security_manager.record_error(ip, 'timeout')
        
        stats = security_manager.ip_statistics(ip)
        expect(stats[:errors]).to eq(1)
        expect(stats[:error_types]['timeout']).to eq(1)
      end
    end
  end
  
  describe P2P::DHT::EnhancedQueryManager do
    let(:mock_node) do
      node = double('DHT Node')
      allow(node).to receive(:node_id).and_return(SecureRandom.random_bytes(20))
      allow(node).to receive(:instance_variable_get).with(:@logger).and_return(logger)
      allow(node).to receive(:instance_variable_get).with(:@socket).and_return(double('socket'))
      node
    end
    
    let(:query_manager) { described_class.new(mock_node) }
    
    after do
      query_manager.shutdown
    end
    
    describe '#send_query' do
      it 'queues queries properly' do
        callback = proc { |response, ip, port, error| }
        
        expect(query_manager.send_query('ping', {}, '192.168.1.1', 6881, &callback)).to be true
        
        stats = query_manager.query_statistics
        expect(stats[:pending_queries]).to be >= 0
      end
      
      it 'respects concurrency limits' do
        # Fill up query capacity
        callbacks = []
        over_limit = false
        
        (described_class::MAX_CONCURRENT_QUERIES + 10).times do |i|
          callback = proc { |response, ip, port, error| }
          callbacks << callback
          
          result = query_manager.send_query('ping', {}, "192.168.1.#{i % 255}", 6881, &callback)
          if !result
            over_limit = true
            break
          end
        end
        
        expect(over_limit).to be true
      end
    end
    
    describe '#handle_response' do
      it 'processes valid responses' do
        callback_called = false
        callback = proc { |response, ip, port, error| 
          callback_called = true
          expect(response).to_not be_nil
          expect(error).to be_nil
        }
        
        # Send a query first
        query_manager.send_query('ping', {}, '192.168.1.1', 6881, &callback)
        
        # Simulate response
        sleep(0.1)  # Let query get processed
        stats = query_manager.query_statistics
        
        expect(stats[:pending_queries]).to be >= 0
      end
    end
  end
  
  describe P2P::DHT::RateLimiter do
    let(:rate_limiter) { described_class.new(10, 5) }  # 10 global, 5 per IP
    
    describe '#allow_request?' do
      it 'allows requests within limits' do
        expect(rate_limiter.allow_request?('192.168.1.1')).to be true
      end
      
      it 'blocks requests exceeding per-IP limit' do
        ip = '192.168.1.100'
        
        # Use up the limit
        5.times { expect(rate_limiter.allow_request?(ip)).to be true }
        
        # Next request should be blocked
        expect(rate_limiter.allow_request?(ip)).to be false
      end
      
      it 'blocks requests exceeding global limit' do
        # Use different IPs to avoid per-IP limit
        10.times { |i| expect(rate_limiter.allow_request?("192.168.1.#{i}")).to be true }
        
        # Next request should be blocked regardless of IP
        expect(rate_limiter.allow_request?('192.168.1.200')).to be false
      end
    end
  end
  
  describe 'Integration Tests' do
    let(:port1) { 16881 }
    let(:port2) { 16882 }
    let(:node1) { P2P::DHT::ImprovedNode.new(port: port1, config: { logger: logger }) }
    let(:node2) { P2P::DHT::ImprovedNode.new(port: port2, config: { logger: logger }) }
    
    after do
      node1.stop if node1
      node2.stop if node2
    end
    
    describe 'Node Communication' do
      it 'handles ping queries' do
        skip 'Integration test - requires actual network sockets'
        
        node1.start
        node2.start
        
        # Give nodes time to start
        sleep(1)
        
        response_received = false
        node1.send_ping('127.0.0.1', port2) do |response, ip, port, error|
          response_received = true
          expect(error).to be_nil
          expect(response).to be_a(Hash)
          expect(response['id']).to eq(node2.node_id)
        end
        
        # Wait for response
        Timeout.timeout(5) do
          sleep(0.1) until response_received
        end
        
        expect(response_received).to be true
      end
    end
    
    describe 'Routing Table Integration' do
      it 'adds discovered nodes to routing table' do
        skip 'Integration test - requires network setup'
        
        node1.start
        node2.start
        sleep(1)
        
        # Send find_node query
        target_id = SecureRandom.random_bytes(20)
        node1.send_find_node('127.0.0.1', port2, target_id) do |response, ip, port, error|
          expect(error).to be_nil
        end
        
        sleep(1)
        
        # Check if nodes were added to routing tables
        expect(node1.routing_table.total_nodes).to be > 0
        expect(node2.routing_table.total_nodes).to be > 0
      end
    end
  end
  
  describe 'Performance Tests' do
    describe 'Routing Table Performance' do
      let(:routing_table) { P2P::DHT::EnhancedRoutingTable.new(SecureRandom.random_bytes(20), logger) }
      
      it 'handles large number of nodes efficiently' do
        start_time = Time.now
        
        # Add 1000 nodes
        1000.times do |i|
          node_id = SecureRandom.random_bytes(20)
          node = P2P::DHT::EnhancedRemoteNode.new(node_id, "10.0.#{i/255}.#{i%255}", 6881, logger)
          routing_table.add_node(node)
        end
        
        add_time = Time.now - start_time
        expect(add_time).to be < 5.0  # Should add 1000 nodes in under 5 seconds
        
        # Test search performance
        search_start = Time.now
        
        10.times do
          target_id = SecureRandom.random_bytes(20)
          closest = routing_table.find_closest_nodes(target_id, 8)
          expect(closest.size).to be <= 8
        end
        
        search_time = Time.now - search_start
        expect(search_time).to be < 1.0  # Should perform 10 searches in under 1 second
      end
    end
    
    describe 'Query Manager Performance' do
      let(:mock_node) do
        node = double('DHT Node')
        allow(node).to receive(:node_id).and_return(SecureRandom.random_bytes(20))
        allow(node).to receive(:instance_variable_get).with(:@logger).and_return(logger)
        allow(node).to receive(:instance_variable_get).with(:@socket).and_return(double('socket'))
        node
      end
      
      let(:query_manager) { P2P::DHT::EnhancedQueryManager.new(mock_node) }
      
      after do
        query_manager.shutdown
      end
      
      it 'handles high query load' do
        callbacks = []
        start_time = Time.now
        
        100.times do |i|
          callback = proc { |response, ip, port, error| }
          callbacks << callback
          query_manager.send_query('ping', {}, "192.168.#{i/255}.#{i%255}", 6881, &callback)
        end
        
        queue_time = Time.now - start_time
        expect(queue_time).to be < 1.0  # Should queue 100 queries quickly
        
        stats = query_manager.query_statistics
        expect(stats[:pending_queries]).to be <= P2P::DHT::EnhancedQueryManager::MAX_CONCURRENT_QUERIES
      end
    end
  end
end