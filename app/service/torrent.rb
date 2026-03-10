require "net/http"

class Torrent
  PORT = 6881
  attr_accessor :file_path

  def initialize(file_path)
    @file_path = file_path
  end



  # DownloadPiece downloads a piece from the peer
  #
  # 完整的交互流程（部分步骤必须按顺序，部分可以并行）：
  #
  # 【必须线性的步骤】：
  # 1. 建立 TCP 连接并完成 handshake (在 New() 函数中完成)
  #    - 必须先完成 handshake 才能进行后续通信
  #
  # 2. 等待 peer 发送 bitfield 消息 (message id = 5)
  #    - 必须收到 bitfield 才能知道 peer 有哪些 pieces
  #    - 在等待期间可能收到其他消息（会被忽略）
  #
  # 3. 发送 interested 消息 (message id = 2)
  #    - 必须发送 interested 才能表达下载意愿
  #
  # 4. 等待 peer 发送 unchoke 消息 (message id = 1)
  #    - 必须收到 unchoke 才能发送 request（如果被 choke，peer 不会响应 request）
  #    - 在等待期间可能收到其他消息（会被忽略）
  #
  # 【可以并行的步骤】：
  # 5. 发送 request 消息 (message id = 6) 和接收 piece 消息 (message id = 7)
  #    - 理论上可以边发送 request 边接收 piece（pipelining）
  #    - 当前实现是：先发送所有 requests，再接收所有 pieces（简单但非最优）
  #    - 优化建议：保持 5 个 pending requests，边发边收可以提高速度
  #
  # 【可以乱序的步骤】：
  # 6. 接收 piece 消息
  #    - Piece 消息可以以任意顺序到达（TCP 保证顺序，但 peer 可能乱序发送）
  #    - 使用 map 存储 blocks，最后按顺序组合
  #
  # 【必须线性的步骤】：
  # 7. 将所有 blocks 按顺序组合成完整的 piece
  #    - 必须等所有 blocks 都收到才能组合
  #
  # 8. 验证 piece 的 SHA1 hash 是否匹配
  #    - 必须等 piece 组合完成才能验证
  #
  # Peer Message 格式：
  # [4 bytes: length][1 byte: message_id][variable: payload]


  def execute
    # 使用二进制模式读取 torrent 文件，避免编码问题
    torrent_data = File.read(file_path)

    torrent_dict = BEncode.load(torrent_data)

    info_hash = Digest::SHA1.digest(torrent_dict["info"].bencode)

    peer_id = "-RB0001-" + rand(10**12).to_s.rjust(12, "0")

    file_length = torrent_dict["info"]["length"]

    params = {
      info_hash: info_hash,
      peer_id: peer_id,
      port: PORT,
      uploaded: 0,
      downloaded: 0,
      left: file_length,
      event: "started"
    }

    announce = torrent_dict["announce"]
    uri = URI(announce + "?" + URI.encode_www_form(params))

    response = Net::HTTP.get(uri)
    tracker_response = BEncode.load(response)

    peers = tracker_response["peers"].map do |peer|
      Thread.new {
        address = "#{peer["ip"]}:#{peer["port"]}"
        p address


        socket = Socket.tcp(peer["ip"], peer["port"], connect_timeout: 3)

        request = ([ 19 ] + "BitTorrent protocol".bytes + [ 0, 0, 0, 0, 0, 0, 0, 0 ] + info_hash.bytes + peer_id.bytes).pack("C*")
        socket.write(request)

        # 发送握手请求 (省略发送逻辑)
        # socket.write(my_handshake_data)

        # 这里把 socket 实例作为 'io' 参数传入
        handshake = Handshake.read(socket)


        re = info_hash == handshake&.info_hash

        p "#{address} handshake结果#{re}"

        # 握手成功后，按流程进行消息交互
        if re
          # 步骤 2: 等待 peer 发送 bitfield 消息 (message id = 5)
          # 在等待期间可能收到其他消息，需要循环读取直到收到 bitfield
          bitfield = nil
          loop do
            message = Message.read(socket)
            break if message.nil?

            p "#{address} 收到消息: #{message.type_name}"

            if message.id == Message::BITFIELD
              bitfield = message.payload
              p "#{address} 收到 bitfield, 长度: #{bitfield.bytesize}"
              break
            end
          end

          next unless bitfield

          # 步骤 3: 发送 interested 消息 (message id = 2)
          interested_msg = Message.interested
          interested_msg.write(socket)
          p "#{address} 已发送 interested 消息"

          # 步骤 4: 等待 peer 发送 unchoke 消息 (message id = 1)
          # 在等待期间可能收到其他消息，需要循环读取直到收到 unchoke
          unchoked = false
          loop do
            message = Message.read(socket)
            break if message.nil?

            p "#{address} 收到消息: #{message.type_name}"

            if message.id == Message::UNCHOKE
              unchoked = true
              p "#{address} 收到 unchoke，可以开始请求数据"
              break
            elsif message.id == Message::CHOKE
              p "#{address} 被 choke，无法下载"
              break
            end
          end

          if unchoked
            p "#{address} 准备就绪，可以发送 request 请求下载数据"
            # TODO: 步骤 5-8 发送 request 和接收 piece
          end
        end
      }
    end
  end
end
