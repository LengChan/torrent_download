# app/service/p2p/peer_connection.rb
require 'socket'
require 'timeout'
require 'bencode'

module P2P
  class PeerConnection
    attr_reader :remote_ip, :remote_port, :client, :id, :id_short
    attr_reader :bitfield # peer的bitfield (布尔数组)
    attr_reader :bytes_downloaded, :bytes_uploaded # 从该peer下载/上传的字节数
    attr_reader :download_rate_from_peer, :upload_rate_to_peer # 速率跟踪器实例

    # Peer状态
    attr_accessor :am_choking_peer       # 我是否choke对方 (true=choke, false=unchoke)
    attr_accessor :am_interested_in_peer # 我是否对对方感兴趣
    attr_accessor :peer_is_choking_me    # _对方_是否choke我
    attr_accessor :peer_is_interested_in_me # _对方_是否对我感兴趣
    attr_accessor :handshake_completed

    # 扩展消息ID映射 (ut_metadata等)
    attr_accessor :extended_message_ids # 例如 { "ut_metadata" => 1 }
    
    # 添加一些缺失的方法引用
    def upload_rate_to_us
      @download_rate_from_peer.rate
    end
    
    def download_rate_from_us
      @upload_rate_to_peer.rate
    end
    
    def am_choked_by_peer?
      @peer_is_choking_me
    end
    
    def is_interested_in_me?
      @peer_is_interested_in_me
    end
    
    def peer_is_choked_by_me?
      @am_choking_peer
    end

    BUFFER_SIZE = 65536 # 64KB 读取缓冲区
    KEEP_ALIVE_INTERVAL = 120 # 秒
    CONNECT_TIMEOUT = 5 # 秒
    READ_TIMEOUT = 10 # 秒 (用于读取消息长度等)
    MAX_PENDING_REQUESTS = 10 # 最多同时向一个peer发送的request数量

    def initialize(remote_ip, remote_port, client)
      @remote_ip = remote_ip
      @remote_port = remote_port
      @client = client
      @logger = client.logger
      @id = "#{remote_ip}:#{remote_port}"
      @id_short = @id # 用于日志

      @socket = nil
      @connected = false
      @handshake_completed = false

      # 状态初始化
      @am_choking_peer = true
      @am_interested_in_peer = false
      @peer_is_choking_me = true
      @peer_is_interested_in_me = false

      @bitfield = nil # 将会是一个布尔值数组
      @last_message_sent_time = Time.now
      @last_message_received_time = Time.now

      @pending_requests = [] # [{piece_index, offset, length}, timestamp]
      @download_buffer = String.new.b # 二进制字符串缓冲区

      @bytes_downloaded = 0
      @bytes_uploaded = 0
      @download_rate_from_peer = P2P::PeerManager::RateTracker.new # 从此peer下载的速率
      @upload_rate_to_peer = P2P::PeerManager::RateTracker.new   # 上传到此peer的速率
      
      @communication_thread = nil
      @extended_message_ids = {}
    end

    def connect
      begin
        @logger.debug "[#{@id_short}] 尝试连接..."
        addr = Socket.sockaddr_in(@remote_port, @remote_ip)
        @socket = Socket.new(Socket::AF_INET, Socket::SOCK_STREAM, 0)
        # 设置非阻塞模式进行连接，然后用IO.select来等待，或者直接用阻塞连接带超时
        @socket.connect_nonblock(addr) # 立即返回或抛出 IO::WaitWritable
      rescue IO::WaitWritable
        # 等待socket可写，超时CONNECT_TIMEOUT秒
        if IO.select(nil, [@socket], nil, CONNECT_TIMEOUT)
          begin
            @socket.connect_nonblock(addr) # 应该立即成功或抛出 Errno::EISCONN
          rescue Errno::EISCONN
            # 连接已建立
          rescue SystemCallError => e
            @logger.error "[#{@id_short}] 连接socket可写后再次connect_nonblock失败: #{e.class} #{e.message}"
            close_socket
            return false
          end
        else
          @logger.warn "[#{@id_short}] 连接超时 (#{CONNECT_TIMEOUT}s)."
          close_socket
          return false
        end
      rescue SystemCallError => e # 其他连接错误 (e.g., Errno::ECONNREFUSED)
        @logger.warn "[#{@id_short}] 连接失败: #{e.class} #{e.message}"
        close_socket
        return false
      end

      @connected = true
      @last_message_received_time = Time.now # 防止刚连接就因超时断开
      @logger.info "[#{@id_short}] 连接成功。"
      true
    end

    def start_communication_thread
      return unless @connected && @communication_thread.nil?
      @communication_thread = Thread.new do
        perform_handshake
        message_loop if @handshake_completed && @connected
      rescue StandardError => e
        @logger.error "[#{@id_short}] 通信线程异常: #{e.message}\n#{e.backtrace.join("\n")}"
      ensure
        disconnect
      end
    end

    def connected?
      @connected && @socket && !@socket.closed?
    end

    def perform_handshake
      # 构造握手消息
      # <pstrlen><pstr><reserved><info_hash><peer_id>
      # pstrlen = 19 (固定长度)
      # pstr = "BitTorrent protocol" (固定字符串)
      # reserved = 8字节, 通常全0。可用于协商扩展。第43位置1表示支持扩展协议(BEP 10)
      # info_hash = 20字节 (客户端的info_hash)
      # peer_id = 20字节 (客户端的peer_id)
      pstr = "BitTorrent protocol"
      pstrlen = pstr.length.chr
      reserved_bytes = "\x00\x00\x00\x00\x00\x10\x00\x00" # 第5个字节的第4位置1 (0x10) 表示支持扩展协议 BEP 10
      handshake_msg = "#{pstrlen}#{pstr}#{reserved_bytes}#{@client.info_hash_bytes}#{@client.peer_id.byteslice(0,20)}"

      @logger.debug "[#{@id_short}] 发送握手消息."
      send_data(handshake_msg)
      @last_message_sent_time = Time.now

      # 接收对方的握手消息 (阻塞读取，带超时)
      response = read_data_with_timeout(handshake_msg.length) # 期望长度和我们发送的一样
      return unless response

      # 解析和校验握手响应
      # <pstrlen_resp(1)><pstr_resp(pstrlen_resp)><reserved_resp(8)><info_hash_resp(20)><peer_id_resp(20)>
      pstrlen_resp = response.byteslice(0,1).ord
      pstr_resp = response.byteslice(1, pstrlen_resp)
      offset = 1 + pstrlen_resp
      reserved_resp = response.byteslice(offset, 8)
      offset += 8
      info_hash_resp = response.byteslice(offset, 20)
      offset += 20
      @peer_id_resp = response.byteslice(offset, 20) # 保存对方的peer_id

      unless pstr_resp == pstr && info_hash_resp == @client.info_hash_bytes
        @logger.warn "[#{@id_short}] 握手失败: 协议或info_hash不匹配。"
        disconnect
        return
      end

      @logger.info "[#{@id_short}] 握手成功。对方Peer ID: #{@peer_id_resp.unpack1('H*')[0,16]}..."
      @handshake_completed = true
      @last_message_received_time = Time.now

      # 检查对方是否也支持扩展协议 (BEP 10)
      # reserved_resp的第5个字节 (索引从0开始是第4个字节) 的第4位 (0x10)
      if (reserved_resp.bytes[5] & 0x10) == 0x10 # 对方也支持BEP10
          @logger.debug "[#{@id_short}] 对方支持扩展协议 (BEP 10)。发送扩展握手。"
          send_extended_handshake
      end

      # 握手后立即发送我们的 bitfield (如果有的话)
      send_bitfield_if_ready
    end

    def send_extended_handshake
        # BEP 10: Extended Message
        # 构造扩展握手消息:
        #   message ID = 20 (固定)
        #   extended message ID = 0 (表示握手)
        #   payload = bencoded dictionary
        #     { "m": {"ut_metadata": 1, "ut_pex": 2, ...}, "v": "Client Name v1.2.3", "p": <listening_port>}
        # 我们只实现 ut_metadata
        payload_dict = {
            "m" => { "ut_metadata" => 1 }, # 声明我们支持 ut_metadata，并分配ID为1
            "v" => "RubyBT Client PoC",
            "p" => @client.port # 我们的DHT/P2P监听端口
            # "yourip" => Socket.ip_address_list.find(&:ipv4_private?).ip_address # 我们的IP (可选)
        }
        bencoded_payload = BEncode.dump(payload_dict)
        # 消息格式: <length_prefix(4 bytes)><message_id(1 byte)><payload>
        # 此处 message_id = 20 (扩展协议), extended_message_id = 0 (握手)
        # 所以 payload = <extended_message_id(1 byte)><bencoded_payload>
        full_payload = 0.chr + bencoded_payload # 0.chr 是 ut_handshake 的 ID

        msg_id = 20 # BEP 10 扩展消息的 ID
        # 长度前缀 (4字节, 大端序) + 消息ID (1字节) + 扩展消息ID (1字节) + BEncoded数据
        # len = 1 (for extended_id) + bencoded_payload.bytesize
        send_message(msg_id, full_payload)
        @logger.debug "[#{@id_short}] 已发送扩展握手消息。"
    end

    def send_bitfield_if_ready
      if @client.piece_manager && !@client.piece_manager.bitfield_array.empty?
        bitfield_data = @client.piece_manager.bitfield_to_binary_string
        send_message(5, bitfield_data) # Message ID 5 = bitfield
        @logger.debug "[#{@id_short}] 已发送Bitfield消息 (长度: #{bitfield_data.bytesize})."
      end
    end
    
    def message_loop
      while @connected && @handshake_completed
        # 使用 IO.select 进行非阻塞读取，带超时
        ready_sockets = IO.select([@socket], nil, nil, READ_TIMEOUT)
        unless ready_sockets && ready_sockets.first.include?(@socket)
          # 超时或错误
          if Time.now - @last_message_received_time > KEEP_ALIVE_INTERVAL * 1.5 # 1.5倍超时容忍
            @logger.warn "[#{@id_short}] 接收消息超时 (超过 #{KEEP_ALIVE_INTERVAL * 1.5}s)，断开连接。"
            disconnect
          elsif Time.now - @last_message_sent_time > KEEP_ALIVE_INTERVAL
            send_keep_alive # 如果我们长时间没发消息，发一个keep-alive
          end
          next # 继续循环等待
        end

        # 1. 读取消息长度前缀 (4字节, network byte order / big-endian)
        length_prefix_bytes = read_data_from_socket(4)
        break unless length_prefix_bytes && length_prefix_bytes.bytesize == 4
        @last_message_received_time = Time.now

        message_length = length_prefix_bytes.unpack1('N') # N = 32-bit unsigned, network (big-endian)

        if message_length == 0
          # Keep-alive message
          @logger.debug "[#{@id_short}] 收到 Keep-alive."
          next # 继续循环
        end

        # 2. 读取消息体 (message_id + payload)
        message_body_bytes = read_data_from_socket(message_length)
        break unless message_body_bytes && message_body_bytes.bytesize == message_length

        message_id = message_body_bytes.byteslice(0,1).unpack1('C') # C = 8-bit unsigned (uchar)
        payload = message_body_bytes.byteslice(1..-1)

        handle_message(message_id, payload)
      end
    end

    def handle_message(id, payload)
      case id
      when 0 # choke
        @logger.debug "[#{@id_short}] 收到 Choke."
        @peer_is_choking_me = true
        @pending_requests.clear # 被choke后，之前发送的request都无效了
        @client.peer_choked_us(self)
      when 1 # unchoke
        @logger.debug "[#{@id_short}] 收到 Unchoke."
        @peer_is_choking_me = false
        @client.peer_unchoked_us(self)
        # 可以在这里触发请求piece的逻辑
      when 2 # interested
        @logger.debug "[#{@id_short}] 收到 Interested."
        @peer_is_interested_in_me = true
        @client.peer_interested_in_us(self)
        # 根据Choke策略，可能需要unchoke这个peer
      when 3 # not interested
        @logger.debug "[#{@id_short}] 收到 Not Interested."
        @peer_is_interested_in_me = false
        @client.peer_not_interested_in_us(self)
      when 4 # have
        piece_index = payload.unpack1('N')
        @logger.debug "[#{@id_short}] 收到 Have: piece ##{piece_index}."
        update_peer_bitfield_with_have(piece_index)
        # 如果我们对这个piece感兴趣且未下载，可以设置 am_interested_in_peer = true 并发送interested消息
        evaluate_interest_and_send_message
      when 5 # bitfield
        @logger.debug "[#{@id_short}] 收到 Bitfield (长度: #{payload.bytesize})."
        parse_and_set_peer_bitfield(payload)
        evaluate_interest_and_send_message
      when 6 # request
        index, offset, length = payload.unpack('N N N')
        @logger.debug "[#{@id_short}] 收到 Request: piece ##{index}, offset #{offset}, length #{length}."
        handle_request_message(index, offset, length)
      when 7 # piece
        index, offset = payload.unpack('N N')
        block_data = payload.byteslice(8..-1) # 2 * 4 bytes for index and offset
        @logger.debug "[#{@id_short}] 收到 Piece: ##{index}, offset #{offset}, data length #{block_data.bytesize}."
        @bytes_downloaded += block_data.bytesize
        @download_rate_from_peer.add_bytes(block_data.bytesize) # 更新此peer的下载速率
        @client.peer_manager.record_download_bytes(block_data.bytesize) # 更新全局下载速率
        
        @client.piece_data_received(self, index, offset, block_data)
        remove_pending_request(index, offset)
        # 收到piece后可以继续请求下一个
        if @client.piece_manager
          needed_pieces = @client.piece_manager.needed_pieces_sorted_by_rarity(@client.peer_manager.all_peer_bitfields)
          request_pieces_if_needed(needed_pieces)
        end
      when 8 # cancel
        # index, offset, length = payload.unpack('N N N')
        @logger.debug "[#{@id_short}] 收到 Cancel. (暂不处理)"
        # TODO: 实现 Cancel 逻辑，从上传队列中移除
      when 9 # port (DHT port message)
        # dht_port = payload.unpack1('n') # n = 16-bit unsigned, network (big-endian)
        @logger.debug "[#{@id_short}] 收到 Port (DHT). (暂不处理)"
        # TODO: 可以将此peer地址和DHT端口添加到DHT路由表
      when 20 # Extended Message (BEP 10)
        extended_id = payload.byteslice(0,1).unpack1('C')
        extended_payload = payload.byteslice(1..-1)
        handle_extended_message(extended_id, extended_payload)
      else
        @logger.warn "[#{@id_short}] 收到未知消息 ID: #{id}."
      end
    end

    def handle_extended_message(extended_id, extended_payload)
        case extended_id
        when 0 # handshake (BEP 10)
            begin
                dict = BEncode.load(extended_payload)
                @logger.debug "[#{@id_short}] 收到扩展握手: #{dict}"
                if dict.key?("m") # "m" key for message IDs
                    # ut_metadata: BEP 9
                    if dict["m"].key?("ut_metadata")
                        @extended_message_ids["ut_metadata"] = dict["m"]["ut_metadata"].to_i
                        @logger.info "[#{@id_short}] 对方支持 ut_metadata (ID: #{@extended_message_ids['ut_metadata']})."
                        # 如果我们需要元数据，现在可以请求了
                        request_metadata_piece(0) if @client.metadata.nil?
                    end
                    # ut_pex: BEP 11
                    # ... 其他扩展
                end
                # dict["v"] is client version
                # dict["p"] is listening port (DHT/P2P)
                # dict["yourip"] is our external IP as seen by peer
            rescue BEncode::DecodeError => e
                @logger.error "[#{@id_short}] 解析扩展握手消息失败: #{e.message}"
            end
        else # 其他扩展消息，根据 @extended_message_ids 查找
            extension_name = @extended_message_ids.key(extended_id) # 反向查找ID对应的扩展名
            if extension_name == "ut_metadata"
                handle_ut_metadata_message(extended_payload)
            else
                @logger.warn "[#{@id_short}] 收到未知扩展消息ID: #{extended_id}"
            end
        end
    end

    def handle_ut_metadata_message(payload)
        # BEP 9: ut_metadata
        # 消息格式: bencoded_dict { "msg_type": X, "piece": Y, ("total_size": Z) }
        # msg_type: 0=request, 1=data, 2=reject
        # piece: piece_index (0-based)
        # total_size: (integer) 仅用于data消息的第一个piece
        begin
            dict = BEncode.load(payload)
            piece_index = dict["piece"]

            case dict["msg_type"]
            when 0 # request (我们不太可能收到这个，因为我们是下载方)
                @logger.debug "[#{@id_short}] 收到 ut_metadata 请求 piece #{piece_index} (暂不处理)."
            when 1 # data
                @logger.info "[#{@id_short}] 收到 ut_metadata 数据 piece #{piece_index}."
                # payload 此时是 bencoded_dict + metadata_piece_data
                # 正确的方法: 重新编码字典以确定其确切长度
                bencoded_dict = BEncode.dump(dict)
                metadata_piece_data = payload.byteslice(bencoded_dict.bytesize .. -1)

                # 初始化元数据 piece 存储 (如果还没有)
                @metadata_pieces ||= []
                @metadata_total_size ||= dict["total_size"] if dict.key?("total_size")

                # 验证元数据piece数据
                if metadata_piece_data.nil? || metadata_piece_data.empty?
                    @logger.error "[#{@id_short}] 收到的 ut_metadata piece #{piece_index} 数据为空"
                    return
                end

                @metadata_pieces[piece_index] = metadata_piece_data

                if @metadata_total_size && all_metadata_pieces_received?
                    full_metadata_info_dict_bencoded = @metadata_pieces.join
                    # total_size 是整个info字典的大小, 不是piece的数量
                    if full_metadata_info_dict_bencoded.bytesize == @metadata_total_size
                        @logger.info "[#{@id_short}] 所有 ut_metadata pieces 已收到，总大小: #{@metadata_total_size}."
                        @client.set_metadata(full_metadata_info_dict_bencoded) # 通知client元数据已完整
                        @metadata_pieces = nil # 清理
                        @metadata_total_size = nil
                    else
                        @logger.warn "[#{@id_short}] ut_metadata 数据拼接后大小不匹配！期望#{@metadata_total_size}, 得到#{full_metadata_info_dict_bencoded.bytesize}"
                        # 清除损坏的数据，重新开始
                        @metadata_pieces = []
                    end
                else
                    # 请求下一个元数据piece
                    request_metadata_piece(piece_index + 1) if @metadata_total_size # 确保total_size已知
                end

            when 2 # reject
                @logger.warn "[#{@id_short}] 收到 ut_metadata 拒绝 piece #{piece_index}."
                # 可能需要尝试从其他peer获取
            end
        rescue BEncode::DecodeError => e
            @logger.error "[#{@id_short}] 解析 ut_metadata 消息失败: #{e.message}\nPayload: #{payload.inspect}"
        rescue StandardError => e
            @logger.error "[#{@id_short}] 处理 ut_metadata 消息时发生错误: #{e.class} #{e.message}\n#{e.backtrace.join("\n")}"
        end
    end
    
    def all_metadata_pieces_received?
        return false unless @metadata_total_size && @metadata_pieces
        # 元数据piece大小通常是 16KB
        num_metadata_pieces = (@metadata_total_size.to_f / (16 * 1024)).ceil
        @metadata_pieces.compact.size == num_metadata_pieces &&
        (0...num_metadata_pieces).all? { |i| @metadata_pieces[i] }
    end

    def request_metadata_piece(piece_index)
        return unless @extended_message_ids["ut_metadata"]
        # 构造 ut_metadata 请求消息
        # {"msg_type": 0, "piece": <piece_num>}
        payload_dict = { "msg_type" => 0, "piece" => piece_index }
        bencoded_payload = BEncode.dump(payload_dict)
        
        # 发送扩展消息: msg_id=20, ext_id=ut_metadata_id, payload=bencoded_dict
        send_message(20, @extended_message_ids["ut_metadata"].chr + bencoded_payload)
        @logger.debug "[#{@id_short}] 已请求 ut_metadata piece ##{piece_index}."
    end

    def parse_and_set_peer_bitfield(bitfield_payload)
      # bitfield_payload 是一个二进制字符串
      # 期望的长度是 ceil(num_pieces / 8.0)
      expected_length = ((@client.metadata&.num_pieces || 0).to_f / 8).ceil
      if @client.metadata && bitfield_payload.bytesize != expected_length
        @logger.warn "[#{@id_short}] 收到的Bitfield长度不正确. 期望 #{expected_length}, 收到 #{bitfield_payload.bytesize}. 丢弃."
        disconnect # 通常这是严重错误
        return
      end
      
      @bitfield = []
      bitfield_payload.each_byte do |byte|
        (0..7).reverse_each do |i| # 从高位到低位
          @bitfield << ((byte & (1 << i)) != 0)
        end
      end
      # 裁剪到实际的piece数量 (如果bitfield比piece数量长)
      @bitfield = @bitfield.first(@client.metadata.num_pieces) if @client.metadata
      @logger.debug "[#{@id_short}] 解析Bitfield完成，共 #{@bitfield.count(true)} 个pieces."
      @client.peer_bitfield_updated(self, @bitfield)
    end

    def update_peer_bitfield_with_have(piece_index)
      return unless @bitfield # 确保bitfield已初始化
      if piece_index < @bitfield.size
        unless @bitfield[piece_index] # 如果之前没有这个piece
            @bitfield[piece_index] = true
            @logger.debug "[#{@id_short}] 更新Bitfield: piece ##{piece_index} 现在为true."
            @client.peer_bitfield_updated(self, @bitfield) # 通知client更新
        end
      else
        @logger.warn "[#{@id_short}] 收到Have消息的piece_index ##{piece_index} 超出范围 (范围0-#{@bitfield.size-1})."
      end
    end

    def evaluate_interest_and_send_message
      # 检查我们是否对peer拥有的pieces感兴趣
      # (即，peer有我们没有的piece)
      return unless @bitfield && @client.piece_manager
      
      previously_interested = @am_interested_in_peer
      @am_interested_in_peer = false # 先假设不感兴趣
      @bitfield.each_with_index do |peer_has_piece, index|
        if peer_has_piece && !@client.piece_manager.bitfield_array[index] # peer有，我没有
          @am_interested_in_peer = true
          break
        end
      end

      if @am_interested_in_peer && !previously_interested
        send_interested
      elsif !@am_interested_in_peer && previously_interested
        send_not_interested
      end
    end

    # --- 发送消息的辅助方法 ---
    def send_message(id, payload = '')
      # 构造消息: <length_prefix(4 bytes)><message_id(1 byte)><payload>
      message_length = 1 + payload.bytesize # 1 for message_id
      full_message = [message_length].pack('N') + id.chr + payload
      send_data(full_message)
      @last_message_sent_time = Time.now
    end

    def send_keep_alive
      @logger.debug "[#{@id_short}] 发送 Keep-alive."
      send_data([0].pack('N')) # 长度为0的消息
      @last_message_sent_time = Time.now
    end

    def send_choke
        return if @am_choking_peer # 如果已经是choke状态，则不重复发送
        send_message(0) # ID 0 = choke
        @am_choking_peer = true
        @logger.debug "[#{@id_short}] 已发送 Choke."
    end
    alias_method :choke_peer, :send_choke


    def send_unchoke
        return if !@am_choking_peer # 如果已经是unchoke状态，则不重复发送
        send_message(1) # ID 1 = unchoke
        @am_choking_peer = false
        @logger.debug "[#{@id_short}] 已发送 Unchoke."
    end
    alias_method :unchoke_peer, :send_unchoke

    def send_interested
      send_message(2) # ID 2 = interested
      @logger.debug "[#{@id_short}] 已发送 Interested."
    end

    def send_not_interested
      send_message(3) # ID 3 = not interested
      @logger.debug "[#{@id_short}] 已发送 Not Interested."
    end

    def send_have(piece_index)
      payload = [piece_index].pack('N')
      send_message(4, payload) # ID 4 = have
      @logger.debug "[#{@id_short}] 已发送 Have: piece ##{piece_index}."
    end

    def send_request(piece_index, offset, length)
      payload = [piece_index, offset, length].pack('N N N')
      send_message(6, payload) # ID 6 = request
      @pending_requests << {piece_index: piece_index, offset: offset, length: length, time: Time.now}
      @logger.debug "[#{@id_short}] 已发送 Request: piece ##{piece_index}, offset #{offset}, length #{length}."
    end

    def send_piece(piece_index, offset, data)
      payload_header = [piece_index, offset].pack('N N')
      send_message(7, payload_header + data) # ID 7 = piece
      @bytes_uploaded += data.bytesize
      @upload_rate_to_peer.add_bytes(data.bytesize) # 更新此peer的上传速率
      # 更新全局上传速率（如果peer_manager支持）
      if @client.peer_manager.respond_to?(:record_upload_bytes)
        @client.peer_manager.record_upload_bytes(data.bytesize)
      end
      @logger.debug "[#{@id_short}] 已发送 Piece: ##{piece_index}, offset #{offset}, data length #{data.bytesize}."
    end

    def handle_request_message(index, offset, length)
      if @am_choking_peer || !@client.piece_manager || !@client.piece_manager.bitfield_array[index]
        # 如果我choke对方，或者我没有这个piece，则忽略或拒绝请求
        # (严格来说，应该发送reject，但很多客户端不实现或不关心reject)
        @logger.debug "[#{@id_short}] 忽略对 piece ##{index} 的请求 (原因: choked or no piece)."
        return
      end

      if length > (128 * 1024) # 请求过大 (例如大于128KB)
        @logger.warn "[#{@id_short}] 收到过大的 piece 请求 (length #{length})，断开连接。"
        disconnect
        return
      end

      # 从 PieceManager 获取数据块
      data_block = @client.piece_manager.get_piece_data_for_upload(index, offset, length)
      if data_block
        send_piece(index, offset, data_block)
      else
        @logger.warn "[#{@id_short}] 无法获取 piece ##{index}, offset #{offset} 的数据块用于上传。"
        # 可能意味着我们虽然有piece，但无法读取，或者请求的范围错误
      end
    end

    def request_pieces_if_needed(sorted_needed_pieces_global)
        return unless @connected && @handshake_completed && !@peer_is_choking_me && @am_interested_in_peer
        return if @pending_requests.size >= MAX_PENDING_REQUESTS

        # sorted_needed_pieces_global 是一个包含 {piece_index, offset, length} 的数组
        # 我们需要从中挑选此peer拥有的、我们还没有的、且不在等待队列的块
        num_to_request = MAX_PENDING_REQUESTS - @pending_requests.size
        requests_sent_count = 0

        sorted_needed_pieces_global.each do |req_info|
            break if requests_sent_count >= num_to_request
            
            piece_idx = req_info[:piece_index]
            # 检查此peer是否有这个piece，并且我们没有正在向它请求这个block
            if @bitfield && @bitfield[piece_idx] && !pending_request_for?(piece_idx, req_info[:offset])
                send_request(piece_idx, req_info[:offset], req_info[:length])
                requests_sent_count += 1
            end
        end
        @logger.debug "[#{@id_short}] 请求了 #{requests_sent_count} 个新 blocks." if requests_sent_count > 0
    end
    alias_method :request_more_blocks_if_needed, :request_pieces_if_needed # For use after receiving a piece

    def pending_request_for?(piece_index, offset)
        @pending_requests.any? { |pr| pr[:piece_index] == piece_index && pr[:offset] == offset }
    end

    def remove_pending_request(piece_index, offset)
        @pending_requests.reject! { |pr| pr[:piece_index] == piece_index && pr[:offset] == offset }
    end


    def disconnect
      return unless @connected # 防止重复调用
      @connected = false
      @handshake_completed = false # 重置状态
      @logger.info "[#{@id_short}] 断开连接。"
      close_socket
      @client.callbacks[:on_peer_disconnected]&.call(self)
    end

    private

    def send_data(data)
      return unless connected?
      begin
        # 使用非阻塞写 IO.select([],[@socket],nil,timeout) 然后 @socket.write_nonblock(data)
        # 这里简化为阻塞写
        @socket.write(data)
        @socket.flush # 确保数据发出
      rescue SystemCallError => e # Errno::EPIPE (Broken pipe), Errno::ECONNRESET, etc.
        @logger.warn "[#{@id_short}] 发送数据失败: #{e.message}. 断开连接。"
        disconnect
      end
    end

    def read_data_with_timeout(length, timeout_sec = READ_TIMEOUT)
        return nil unless connected?
        begin
            # 这是一个简化的阻塞读，实际中应使用非阻塞IO和select
            @socket.readpartial(length) # readpartial比read更适合网络套接字
        rescue EOFError # 对端关闭连接
            @logger.warn "[#{@id_short}] 读取数据时连接被对方关闭 (EOFError)."
            disconnect
            nil
        rescue SystemCallError => e # Errno::ECONNRESET etc.
            @logger.warn "[#{@id_short}] 读取数据时发生套接字错误: #{e.message}."
            disconnect
            nil
        rescue Timeout::Error
            @logger.warn "[#{@id_short}] 读取数据超时 (#{timeout_sec}s)."
            disconnect # 超时通常也意味着连接问题
            nil
        end
    end

    def read_data_from_socket(length)
        # 这个方法应该从一个内部缓冲区读取，如果缓冲区不够，再从socket读
        # 为简化，直接从socket读。这在实际中性能较差且可能不完整。
        # 一个更健壮的实现会将读取的数据放入 @download_buffer，然后从中提取所需长度。
        # 且应该是循环读取直到满足 length，或者超时/错误。
        return nil unless connected? && length > 0
        begin
            data = String.new.b
            remaining_length = length
            while remaining_length > 0 && connected?
                # IO.select 确保socket可读
                ready = IO.select([@socket], nil, nil, READ_TIMEOUT)
                unless ready && ready.first.include?(@socket)
                    @logger.warn "[#{@id_short}] 在读取 #{length} 字节数据时，等待socket可读超时。"
                    disconnect
                    return nil
                end
                chunk = @socket.read_nonblock(remaining_length, exception: false) # 非阻塞读
                if chunk == :wait_readable
                    # 理论上 IO.select 之后不应该立即得到 :wait_readable，但以防万一
                    sleep 0.01 # 短暂等待
                    next
                elsif chunk.nil? # EOF
                    @logger.warn "[#{@id_short}] 读取数据时连接被对方关闭 (read_nonblock返回nil)."
                    disconnect
                    return nil
                end
                data << chunk
                remaining_length -= chunk.bytesize
            end
            return data if data.bytesize == length
            # 如果到这里，说明数据未完整读取 (可能在循环中 disconnected)
            @logger.warn "[#{@id_short}] 未能完整读取 #{length} 字节的数据 (实际读取 #{data.bytesize})."
            nil
        rescue SystemCallError => e
             @logger.warn "[#{@id_short}] 从socket读取数据时发生错误: #{e.message}."
             disconnect
             nil
        end
    end

    def close_socket
      @socket&.close unless @socket&.closed?
      @socket = nil
      @connected = false # 确保状态更新
    end
  end # class PeerConnection
end # module P2P