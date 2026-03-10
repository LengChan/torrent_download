# app/service/p2p/tracker_client.rb
require 'net/http'
require 'uri'
require 'socket'
require 'timeout'
require 'bencode'
require 'ipaddr'

module P2P
  class TrackerClient
    attr_reader :announce_url, :client, :logger
    attr_accessor :announce_interval, :complete, :incomplete, :last_announce_time

    ANNOUNCE_INTERVAL_DEFAULT = 1800 # 30 minutes
    MIN_ANNOUNCE_INTERVAL = 300 # 5 minutes
    ANNOUNCE_TIMEOUT = 10 # seconds

    def initialize(announce_url, client)
      @announce_url = announce_url
      @client = client
      @logger = client.logger
      
      @announce_interval = ANNOUNCE_INTERVAL_DEFAULT
      @min_interval = MIN_ANNOUNCE_INTERVAL
      @complete = 0 # number of seeders
      @incomplete = 0 # number of leechers
      @last_announce_time = nil
      
      @tracker_id = nil # some trackers return a tracker_id to use in subsequent requests
      @running = false
      @announce_thread = nil
    end

    def start_announcing
      return if @running
      @running = true
      @logger.info "[Tracker] 开始向 #{@announce_url} 定期通告。"
      
      @announce_thread = Thread.new do
        # 首次立即通告
        announce('started')
        
        while @running
          sleep_time = [@announce_interval, MIN_ANNOUNCE_INTERVAL].max
          sleep sleep_time
          announce('') if @running # regular announce
        end
      rescue StandardError => e
        @logger.error "[Tracker] 通告线程异常: #{e.message}\n#{e.backtrace.join("\n")}"
      ensure
        announce('stopped') if @running # send stopped event when thread exits
      end
    end

    def stop_announcing
      return unless @running
      @running = false
      @logger.info "[Tracker] 停止向 #{@announce_url} 通告。"
      
      # Send stopped event immediately
      announce('stopped')
      
      @announce_thread&.kill
      @announce_thread = nil
    end

    def announce(event = '')
      uri = URI.parse(@announce_url)
      
      case uri.scheme.downcase
      when 'http', 'https'
        announce_http(event)
      when 'udp'
        announce_udp(event)
      else
        @logger.warn "[Tracker] 不支持的Tracker协议: #{uri.scheme}"
      end
    rescue StandardError => e
      @logger.error "[Tracker] 通告到 #{@announce_url} 失败: #{e.message}"
    end

    private

    def announce_http(event)
      uri = URI.parse(@announce_url)
      
      # Build announce parameters
      params = {
        'info_hash' => @client.info_hash_bytes,
        'peer_id' => @client.peer_id.byteslice(0, 20),
        'port' => @client.port,
        'uploaded' => (@client.peer_manager.respond_to?(:total_bytes_uploaded) ? @client.peer_manager.total_bytes_uploaded : 0),
        'downloaded' => @client.piece_manager&.bytes_completed || 0,
        'left' => calculate_bytes_left,
        'compact' => 1,
        'no_peer_id' => 1
      }
      
      params['event'] = event unless event.empty?
      params['trackerid'] = @tracker_id if @tracker_id
      params['numwant'] = 50 # request up to 50 peers
      
      # URL encode parameters
      query_string = params.map do |key, value|
        encoded_key = URI.encode_www_form_component(key.to_s)
        encoded_value = if value.is_a?(String) && value.encoding == Encoding::BINARY
                         # For binary data like info_hash and peer_id, use percent encoding
                         value.bytes.map { |b| sprintf('%%%02X', b) }.join
                       else
                         URI.encode_www_form_component(value.to_s)
                       end
        "#{encoded_key}=#{encoded_value}"
      end.join('&')
      
      uri.query = uri.query ? "#{uri.query}&#{query_string}" : query_string
      
      @logger.debug "[Tracker HTTP] 发送通告: #{event.empty? ? 'regular' : event} 到 #{uri.host}:#{uri.port}"
      
      begin
        Timeout.timeout(ANNOUNCE_TIMEOUT) do
          response = Net::HTTP.get_response(uri)
          
          if response.code == '200'
            handle_http_announce_response(response.body, event)
          else
            @logger.warn "[Tracker HTTP] 通告失败，HTTP #{response.code}: #{response.message}"
          end
        end
      rescue Timeout::Error
        @logger.warn "[Tracker HTTP] 通告超时 (#{ANNOUNCE_TIMEOUT}s)"
      rescue StandardError => e
        @logger.error "[Tracker HTTP] 通告时发生错误: #{e.message}"
      ensure
        @last_announce_time = Time.now
      end
    end

    def handle_http_announce_response(response_body, event)
      begin
        response_dict = BEncode.load(response_body)
        
        if response_dict.key?('failure reason')
          @logger.error "[Tracker HTTP] Tracker返回失败: #{response_dict['failure reason']}"
          return
        end
        
        if response_dict.key?('warning message')
          @logger.warn "[Tracker HTTP] Tracker警告: #{response_dict['warning message']}"
        end
        
        # Update announce interval
        @announce_interval = response_dict['interval'] || ANNOUNCE_INTERVAL_DEFAULT
        @min_interval = response_dict['min interval'] || MIN_ANNOUNCE_INTERVAL
        
        # Update seeder/leecher counts
        @complete = response_dict['complete'] || 0
        @incomplete = response_dict['incomplete'] || 0
        
        # Store tracker ID if provided
        @tracker_id = response_dict['tracker id'] if response_dict.key?('tracker id')
        
        @logger.info "[Tracker HTTP] 通告成功: #{event.empty? ? 'regular' : event}, 间隔: #{@announce_interval}s, 种子: #{@complete}, 下载者: #{@incomplete}"
        
        # Extract peer list
        peers_info = []
        if response_dict.key?('peers')
          peers_data = response_dict['peers']
          if peers_data.is_a?(String) # Compact format (6 bytes per peer: 4 IP + 2 port)
            peers_info = parse_compact_peers(peers_data)
          elsif peers_data.is_a?(Array) # Dictionary format
            peers_info = parse_dictionary_peers(peers_data)
          end
        end
        
        @logger.info "[Tracker HTTP] 收到 #{peers_info.size} 个peers"
        @client.add_peers_from_tracker(peers_info) unless peers_info.empty?
        
      rescue BEncode::DecodeError => e
        @logger.error "[Tracker HTTP] 解析tracker响应失败: #{e.message}"
      rescue StandardError => e
        @logger.error "[Tracker HTTP] 处理tracker响应时发生错误: #{e.message}"
      end
    end

    def parse_compact_peers(peers_data)
      peers = []
      return peers unless peers_data.bytesize % 6 == 0
      
      peers_data.scan(/.{6}/m).each do |peer_info|
        ip_bytes = peer_info.byteslice(0, 4)
        port_bytes = peer_info.byteslice(4, 2)
        
        # 正确解析IP地址（4字节网络序）
        begin
          ip = IPAddr.new_ntoh(ip_bytes).to_s
          port = port_bytes.unpack1('n') # network byte order (big-endian)
          
          peers << { ip: ip, port: port }
        rescue IPAddr::InvalidAddressError => e
          @logger.warn "[Tracker] 解析peer IP地址失败: #{e.message}"
        end
      end
      
      peers
    end

    def parse_dictionary_peers(peers_array)
      peers_array.map do |peer_dict|
        {
          ip: peer_dict['ip'],
          port: peer_dict['port']
        }
      end.select { |peer| peer[:ip] && peer[:port] }
    end

    def announce_udp(event)
      # UDP tracker protocol implementation (BEP-15)
      # This is more complex and requires connection_id exchange
      @logger.warn "[Tracker UDP] UDP tracker协议暂未实现: #{@announce_url}"
    end

    def calculate_bytes_left
      return 0 unless @client.metadata && @client.piece_manager
      @client.metadata.total_size - @client.piece_manager.bytes_completed
    end
  end
end