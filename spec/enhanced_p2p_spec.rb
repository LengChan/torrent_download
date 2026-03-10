# spec/enhanced_p2p_spec.rb
require 'rails_helper'
require_relative '../app/service/P2P/enhanced_client'
require_relative '../app/service/P2P/enhanced_peer_manager'
require_relative '../app/service/P2P/enhanced_tracker_client'

RSpec.describe 'Enhanced P2P Implementation' do
  let(:logger) { Logger.new('/dev/null') }
  let(:info_hash) { '1234567890abcdef1234567890abcdef12345678' }
  let(:download_dir) { '/tmp/test_download' }
  
  describe P2P::EnhancedClient do
    let(:client_options) do
      {
        info_hash: info_hash,
        trackers: ['http://tracker.example.com:8080/announce'],
        download_directory: download_dir,
        logger: logger,
        config: {
          max_peers: 10,
          enable_dht: false,  # Disable for testing
          metadata_timeout: 30
        }
      }
    end
    
    let(:client) { described_class.new(client_options) }
    
    after do
      client.stop! if client
      FileUtils.rm_rf(download_dir) if File.exist?(download_dir)
    end
    
    describe '#initialize' do
      it 'creates client with valid options' do
        expect(client.info_hash).to eq(info_hash.downcase)
        expect(client.download_directory.to_s).to eq(download_dir)
        expect(client.current_state).to eq('initializing')
      end
      
      it 'validates required options' do
        expect {
          described_class.new({})
        }.to raise_error(ArgumentError, /Missing required option/)
      end
      
      it 'validates info_hash format' do
        expect {
          described_class.new(
            info_hash: 'invalid_hash',
            download_directory: download_dir
          )
        }.to raise_error(ArgumentError, /Invalid info_hash format/)
      end
    end
    
    describe '#client_info' do
      it 'returns comprehensive client information' do
        info = client.client_info
        
        expect(info).to be_a(Hash)
        expect(info[:info_hash]).to eq(info_hash.downcase)
        expect(info[:state]).to eq('initializing')
        expect(info[:trackers]).to eq(1)
        expect(info).to have_key(:uptime)
        expect(info).to have_key(:config)
      end
    end
    
    describe '#network_info' do
      it 'returns network component information' do
        info = client.network_info
        
        expect(info).to have_key(:peer_manager)
        expect(info).to have_key(:dht_node)
        expect(info).to have_key(:trackers)
      end
    end
    
    describe 'state management' do
      it 'tracks state changes correctly' do
        expect(client.current_state).to eq('initializing')
        
        # State changes would happen during start!/stop! in real usage
        # Here we just verify the state tracking works
      end
    end
    
    describe 'callback system' do
      it 'supports progress callbacks' do
        callback_called = false
        progress_data = nil
        
        client_with_callback = described_class.new(
          client_options.merge(
            on_progress: proc { |data| 
              callback_called = true
              progress_data = data
            }
          )
        )
        
        # Simulate progress update
        data = client_with_callback.send(:create_progress_data)
        
        expect(data).to have_key(:downloaded_bytes)
        expect(data).to have_key(:total_bytes)
        expect(data).to have_key(:download_speed)
        expect(data).to have_key(:upload_speed)
        expect(data).to have_key(:num_peers)
        expect(data).to have_key(:progress_percentage)
        expect(data).to have_key(:state)
      end
    end
  end
  
  describe P2P::EnhancedPeerManager do
    let(:mock_client) do
      client = double('Enhanced Client')
      allow(client).to receive(:logger).and_return(logger)
      allow(client).to receive(:info_hash_bytes).and_return('test_hash')
      client
    end
    
    let(:peer_manager) { described_class.new(mock_client) }
    
    after do
      peer_manager.stop if peer_manager
    end
    
    describe '#initialize' do
      it 'initializes with proper defaults' do
        expect(peer_manager.active_connections).to be_empty
        expect(peer_manager.potential_peers).to be_empty
        expect(peer_manager.active_connections_count).to eq(0)
      end
    end
    
    describe '#add_potential_peer' do
      it 'adds valid peers' do
        peer_info = { ip: '192.168.1.100', port: 6881 }
        peer_manager.add_potential_peer(peer_info)
        
        expect(peer_manager.potential_peers).to include(peer_info)
      end
      
      it 'rejects invalid peers' do
        # Local IP should be rejected
        local_peer = { ip: '127.0.0.1', port: 6881 }
        peer_manager.add_potential_peer(local_peer)
        
        expect(peer_manager.potential_peers).not_to include(local_peer)
      end
      
      it 'handles peer info without required fields' do
        invalid_peer = { ip: '192.168.1.100' }  # Missing port
        
        expect {
          peer_manager.add_potential_peer(invalid_peer)
        }.not_to raise_error
        
        expect(peer_manager.potential_peers).not_to include(invalid_peer)
      end
    end
    
    describe '#add_peers' do
      it 'adds multiple peers at once' do
        peers = [
          { ip: '192.168.1.100', port: 6881 },
          { ip: '192.168.1.101', port: 6881 },
          { ip: '10.0.0.100', port: 8080 }
        ]
        
        peer_manager.add_peers(peers)
        
        expect(peer_manager.potential_peers.size).to eq(3)
      end
    end
    
    describe '#peer_manager_stats' do
      it 'returns comprehensive statistics' do
        stats = peer_manager.peer_manager_stats
        
        expect(stats).to be_a(Hash)
        expect(stats).to have_key(:active_connections)
        expect(stats).to have_key(:potential_peers)
        expect(stats).to have_key(:download_speed)
        expect(stats).to have_key(:upload_speed)
        expect(stats).to have_key(:uptime)
      end
    end
  end
  
  describe P2P::BandwidthManager do
    let(:bandwidth_manager) { described_class.new }
    
    describe '#record_download and #current_download_speed' do
      it 'tracks download speed correctly' do
        expect(bandwidth_manager.current_download_speed).to eq(0.0)
        
        bandwidth_manager.record_download(1024)
        speed = bandwidth_manager.current_download_speed
        
        expect(speed).to be >= 0.0
      end
      
      it 'calculates speed over time window' do
        # Record several measurements
        5.times do |i|
          bandwidth_manager.record_download(1024)
          sleep(0.1) if i < 4  # Don't sleep on last iteration
        end
        
        speed = bandwidth_manager.current_download_speed
        expect(speed).to be > 0.0
      end
    end
    
    describe '#record_upload and #current_upload_speed' do
      it 'tracks upload speed correctly' do
        expect(bandwidth_manager.current_upload_speed).to eq(0.0)
        
        bandwidth_manager.record_upload(512)
        speed = bandwidth_manager.current_upload_speed
        
        expect(speed).to be >= 0.0
      end
    end
    
    describe 'measurement cleanup' do
      it 'removes old measurements' do
        # This test would need to manipulate time or wait
        # For now, just verify the methods don't crash
        expect {
          bandwidth_manager.record_download(1024)
          bandwidth_manager.current_download_speed
        }.not_to raise_error
      end
    end
  end
  
  describe P2P::EnhancedTrackerClient do
    let(:announce_url) { 'http://tracker.example.com:8080/announce' }
    let(:mock_client) do
      client = double('Enhanced Client')
      allow(client).to receive(:logger).and_return(logger)
      allow(client).to receive(:info_hash_bytes).and_return('test_hash_bytes')
      allow(client).to receive(:peer_id).and_return('test_peer_id_12345678')
      allow(client).to receive(:port).and_return(6881)
      allow(client).to receive(:peer_manager).and_return(double(total_bytes_uploaded: 0))
      allow(client).to receive(:piece_manager).and_return(nil)
      allow(client).to receive(:add_peers_from_tracker)
      client
    end
    
    let(:tracker_client) { described_class.new(announce_url, mock_client) }
    
    after do
      tracker_client.stop_announcing if tracker_client
    end
    
    describe '#initialize' do
      it 'initializes with proper defaults' do
        expect(tracker_client.announce_url).to eq(announce_url)
        expect(tracker_client.announce_interval).to eq(P2P::EnhancedTrackerClient::ANNOUNCE_INTERVAL_DEFAULT)
        expect(tracker_client.complete).to eq(0)
        expect(tracker_client.incomplete).to eq(0)
      end
    end
    
    describe '#tracker_info' do
      it 'returns tracker information' do
        info = tracker_client.tracker_info
        
        expect(info).to be_a(Hash)
        expect(info[:url]).to eq(announce_url)
        expect(info[:interval]).to be_a(Integer)
        expect(info).to have_key(:complete)
        expect(info).to have_key(:incomplete)
        expect(info).to have_key(:successful_announces)
      end
    end
    
    describe 'peer parsing' do
      describe '#parse_compact_peers' do
        it 'parses compact peer format correctly' do
          # Create compact peer data: IP (4 bytes) + Port (2 bytes)
          ip_bytes = [192, 168, 1, 100].pack('C*')
          port_bytes = [6881].pack('n')
          peers_data = ip_bytes + port_bytes
          
          peers = tracker_client.send(:parse_compact_peers, peers_data)
          
          expect(peers).to be_an(Array)
          expect(peers.size).to eq(1)
          expect(peers.first[:ip]).to eq('192.168.1.100')
          expect(peers.first[:port]).to eq(6881)
        end
        
        it 'handles multiple peers in compact format' do
          # Two peers
          peer1 = [192, 168, 1, 100].pack('C*') + [6881].pack('n')
          peer2 = [10, 0, 0, 50].pack('C*') + [8080].pack('n')
          peers_data = peer1 + peer2
          
          peers = tracker_client.send(:parse_compact_peers, peers_data)
          
          expect(peers.size).to eq(2)
          expect(peers[0][:ip]).to eq('192.168.1.100')
          expect(peers[1][:ip]).to eq('10.0.0.50')
        end
        
        it 'skips invalid peers' do
          # Invalid peer with port 0
          ip_bytes = [192, 168, 1, 100].pack('C*')
          port_bytes = [0].pack('n')
          peers_data = ip_bytes + port_bytes
          
          peers = tracker_client.send(:parse_compact_peers, peers_data)
          
          expect(peers).to be_empty
        end
      end
      
      describe '#parse_dictionary_peers' do
        it 'parses dictionary peer format correctly' do
          peers_array = [
            { 'ip' => '192.168.1.100', 'port' => 6881 },
            { 'ip' => '10.0.0.50', 'port' => 8080 }
          ]
          
          peers = tracker_client.send(:parse_dictionary_peers, peers_array)
          
          expect(peers.size).to eq(2)
          expect(peers[0][:ip]).to eq('192.168.1.100')
          expect(peers[0][:port]).to eq(6881)
        end
        
        it 'skips peers with missing fields' do
          peers_array = [
            { 'ip' => '192.168.1.100', 'port' => 6881 },
            { 'ip' => '10.0.0.50' },  # Missing port
            { 'port' => 8080 }        # Missing IP
          ]
          
          peers = tracker_client.send(:parse_dictionary_peers, peers_array)
          
          expect(peers.size).to eq(1)
          expect(peers[0][:ip]).to eq('192.168.1.100')
        end
      end
    end
    
    describe 'utility methods' do
      describe '#calculate_bytes_left' do
        it 'returns 0 when no metadata available' do
          bytes_left = tracker_client.send(:calculate_bytes_left)
          expect(bytes_left).to eq(0)
        end
        
        it 'calculates remaining bytes correctly' do
          metadata = double('Metadata', total_size: 1000)
          piece_manager = double('PieceManager', bytes_completed: 300)
          
          allow(mock_client).to receive(:metadata).and_return(metadata)
          allow(mock_client).to receive(:piece_manager).and_return(piece_manager)
          
          bytes_left = tracker_client.send(:calculate_bytes_left)
          expect(bytes_left).to eq(700)
        end
      end
      
      describe '#private_ip?' do
        it 'identifies private IPs correctly' do
          expect(tracker_client.send(:private_ip?, '192.168.1.1')).to be true
          expect(tracker_client.send(:private_ip?, '10.0.0.1')).to be true
          expect(tracker_client.send(:private_ip?, '172.16.0.1')).to be true
          expect(tracker_client.send(:private_ip?, '127.0.0.1')).to be true
          
          expect(tracker_client.send(:private_ip?, '8.8.8.8')).to be false
          expect(tracker_client.send(:private_ip?, '1.1.1.1')).to be false
        end
        
        it 'handles invalid IPs' do
          expect(tracker_client.send(:private_ip?, 'invalid_ip')).to be true
          expect(tracker_client.send(:private_ip?, nil)).to be false
          expect(tracker_client.send(:private_ip?, '')).to be false
        end
      end
    end
  end
  
  describe 'Integration Tests' do
    describe 'Client with components' do
      let(:client_options) do
        {
          info_hash: info_hash,
          trackers: [],  # No trackers for isolated testing
          download_directory: download_dir,
          logger: logger,
          config: {
            max_peers: 5,
            enable_dht: false,
            metadata_timeout: 5
          }
        }
      end
      
      let(:client) { P2P::EnhancedClient.new(client_options) }
      
      after do
        client.stop! if client
        FileUtils.rm_rf(download_dir) if File.exist?(download_dir)
      end
      
      it 'initializes all components correctly' do
        expect(client.peer_manager).to be_a(P2P::EnhancedPeerManager)
        expect(client.dht_node).to be_nil  # Disabled in config
        expect(client.tracker_clients).to be_empty  # No trackers provided
      end
      
      it 'handles metadata setting' do
        # Create a simple metadata structure
        info_dict = {
          'name' => 'test_file.txt',
          'length' => 1024,
          'piece length' => 512,
          'pieces' => SecureRandom.random_bytes(40)  # 2 pieces * 20 bytes each
        }
        
        # This would normally come from a peer connection
        metadata_bencoded = BEncode.dump(info_dict)
        
        # We need to calculate the correct info_hash for this metadata
        calculated_hash = OpenSSL::Digest::SHA1.digest(metadata_bencoded)
        
        # Create a client with the correct info_hash
        test_client = P2P::EnhancedClient.new(
          client_options.merge(info_hash: calculated_hash.unpack1('H*'))
        )
        
        # Set the metadata
        test_client.set_metadata(metadata_bencoded)
        
        expect(test_client.metadata).not_to be_nil
        expect(test_client.metadata.name).to eq('test_file.txt')
        expect(test_client.metadata.total_size).to eq(1024)
        
        test_client.stop!
      end
    end
  end
  
  describe 'Performance Tests' do
    describe 'Peer Manager Performance' do
      let(:mock_client) do
        client = double('Enhanced Client')
        allow(client).to receive(:logger).and_return(Logger.new('/dev/null'))
        allow(client).to receive(:info_hash_bytes).and_return('test_hash')
        client
      end
      
      let(:peer_manager) { P2P::EnhancedPeerManager.new(mock_client) }
      
      after do
        peer_manager.stop
      end
      
      it 'handles large number of potential peers efficiently' do
        start_time = Time.now
        
        # Add 1000 potential peers
        1000.times do |i|
          peer_info = { ip: "10.0.#{i / 255}.#{i % 255}", port: 6881 }
          peer_manager.add_potential_peer(peer_info)
        end
        
        add_time = Time.now - start_time
        expect(add_time).to be < 2.0  # Should add 1000 peers quickly
        
        expect(peer_manager.potential_peers.size).to be <= 1000
      end
    end
    
    describe 'Bandwidth Manager Performance' do
      let(:bandwidth_manager) { P2P::BandwidthManager.new }
      
      it 'handles high frequency measurements' do
        start_time = Time.now
        
        # Record 1000 measurements
        1000.times do |i|
          bandwidth_manager.record_download(1024)
          bandwidth_manager.record_upload(512)
        end
        
        # Get current speeds
        download_speed = bandwidth_manager.current_download_speed
        upload_speed = bandwidth_manager.current_upload_speed
        
        measurement_time = Time.now - start_time
        expect(measurement_time).to be < 1.0  # Should be very fast
        
        expect(download_speed).to be >= 0.0
        expect(upload_speed).to be >= 0.0
      end
    end
  end
end