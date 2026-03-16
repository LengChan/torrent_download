require "net/http"
require "fileutils"

class Torrent
  PORT = 6881
  BLOCK_SIZE = 16384  # 16KB，标准的 block 大小

  attr_accessor :file_path

  def initialize(file_path)
    @file_path = file_path
    @temp_dir = File.join(File.dirname("/Users/zuoganghua/projects/torrent_download"), "downloads", "temp")
    FileUtils.mkdir_p(@temp_dir)
  end

  # 检查 bitfield 中某个 piece 是否可用
  def has_piece?(bitfield, index)
    byte_index = index / 8
    bit_index = 7 - (index % 8)
    return false if byte_index >= bitfield.bytesize

    (bitfield.getbyte(byte_index) & (1 << bit_index)) != 0
  end

  # 计算某个 piece 的实际大小（最后一个 piece 可能小于 piece_length）
  def piece_size(piece_index, piece_length, total_length)
    total_pieces = (total_length.to_f / piece_length).ceil
    if piece_index == total_pieces - 1
      # 最后一个 piece
      remainder = total_length % piece_length
      remainder == 0 ? piece_length : remainder
    else
      piece_length
    end
  end

  # 计算一个 piece 需要多少个 blocks
  def blocks_per_piece(piece_size)
    (piece_size.to_f / BLOCK_SIZE).ceil
  end

  # 下载单个 piece
  def download_piece(socket, piece_index, piece_length, total_length, address)
    actual_piece_size = piece_size(piece_index, piece_length, total_length)
    num_blocks = blocks_per_piece(actual_piece_size)

    p "#{address} 开始下载 piece #{piece_index}, 大小: #{actual_piece_size}, blocks: #{num_blocks}"

    # 存储接收到的 blocks
    blocks = {}

    # 步骤 5: 发送所有 request 消息
    num_blocks.times do |block_index|
      begin_offset = block_index * BLOCK_SIZE
      # 最后一个 block 可能小于 BLOCK_SIZE
      block_length = [ BLOCK_SIZE, actual_piece_size - begin_offset ].min

      request_msg = Message.request(piece_index, begin_offset, block_length)
      request_msg.write(socket)
    end

    p "#{address} 已发送 #{num_blocks} 个 request"

    # 步骤 6: 接收所有 piece 消息
    received_blocks = 0
    while received_blocks < num_blocks
      message = Message.read(socket)
      next if message.nil?

      case message.id
      when Message::PIECE
        piece_data = message.parse_piece
        if piece_data && piece_data[:index] == piece_index
          blocks[piece_data[:begin]] = piece_data[:block]
          received_blocks += 1
          p "#{address} 收到 block #{received_blocks}/#{num_blocks} (offset: #{piece_data[:begin]})"
        end
      when Message::CHOKE
        p "#{address} 被 choke，停止下载"
        return nil
      end
    end

    # 步骤 7: 将所有 blocks 按顺序组合成完整的 piece
    piece_data = ""
    num_blocks.times do |block_index|
      begin_offset = block_index * BLOCK_SIZE
      block = blocks[begin_offset]
      return nil unless block
      piece_data << block
    end

    p "#{address} piece #{piece_index} 下载完成, 大小: #{piece_data.bytesize}"
    piece_data
  end

  # 验证 piece 的 SHA1 hash
  def verify_piece(piece_data, expected_hash)
    actual_hash = Digest::SHA1.digest(piece_data)
    actual_hash == expected_hash
  end

  # 保存 piece 到 temp 文件夹
  def save_piece(piece_index, piece_data)
    piece_file = File.join(@temp_dir, "piece_#{piece_index.to_s.rjust(6, '0')}.dat")
    File.binwrite(piece_file, piece_data)
    p "已保存 piece #{piece_index} 到 #{piece_file}"
    piece_file
  end

  # 获取所有 piece 的哈希值（每个哈希 20 字节）
  def get_piece_hashes(pieces_string)
    pieces_string.bytes.each_slice(20).map { |bytes| bytes.pack("C*") }
  end

  # 将所有 pieces 按顺序组合成最终文件
  def assemble_file(output_path, total_pieces)
    p "开始组装文件: #{output_path}"

    File.open(output_path, "wb") do |output_file|
      total_pieces.times do |piece_index|
        piece_file = File.join(@temp_dir, "piece_#{piece_index.to_s.rjust(6, '0')}.dat")

        unless File.exist?(piece_file)
          raise "缺少 piece #{piece_index}，无法组装文件"
        end

        piece_data = File.binread(piece_file)
        output_file.write(piece_data)

        # 显示进度
        progress = ((piece_index + 1).to_f / total_pieces * 100).round(1)
        print "\r组装进度: #{progress}% (#{piece_index + 1}/#{total_pieces})"
      end
    end

    puts "\n文件组装完成: #{output_path}"
    puts "文件大小: #{File.size(output_path)} bytes"

    output_path
  end

  # 清理临时文件
  def cleanup_temp_files(total_pieces)
    p "清理临时文件..."
    total_pieces.times do |piece_index|
      piece_file = File.join(@temp_dir, "piece_#{piece_index.to_s.rjust(6, '0')}.dat")
      File.delete(piece_file) if File.exist?(piece_file)
    end
    p "临时文件清理完成"
  end

  # 检查是否所有 pieces 都已下载
  def all_pieces_downloaded?(total_pieces)
    total_pieces.times do |piece_index|
      piece_file = File.join(@temp_dir, "piece_#{piece_index.to_s.rjust(6, '0')}.dat")
      return false unless File.exist?(piece_file)
    end
    true
  end

  # 获取缺失的 pieces 列表
  def missing_pieces(total_pieces)
    missing = []
    total_pieces.times do |piece_index|
      piece_file = File.join(@temp_dir, "piece_#{piece_index.to_s.rjust(6, '0')}.dat")
      missing << piece_index unless File.exist?(piece_file)
    end
    missing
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
    piece_length = torrent_dict["info"]["piece length"]
    pieces_string = torrent_dict["info"]["pieces"]
    piece_hashes = get_piece_hashes(pieces_string)
    total_pieces = piece_hashes.length

    # 获取输出文件名
    output_filename = torrent_dict["info"]["name"]
    output_path = File.join(@temp_dir, "..", output_filename)

    p "文件大小: #{file_length}, piece 大小: #{piece_length}, 总 pieces: #{total_pieces}"
    p "输出文件: #{output_path}"

    # 用于跟踪已下载的 pieces
    downloaded_pieces = Array.new(total_pieces, false)
    download_mutex = Mutex.new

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

            # 步骤 5-8: 下载所有可用的 pieces
            total_pieces.times do |piece_index|
              # 检查这个 piece 是否已被下载
              download_mutex.synchronize do
                next if downloaded_pieces[piece_index]
              end

              # 检查 peer 是否有这个 piece
              unless has_piece?(bitfield, piece_index)
                next
              end

              # 标记为正在下载（防止其他线程重复下载）
              skip = false
              download_mutex.synchronize do
                if downloaded_pieces[piece_index]
                  skip = true
                else
                  downloaded_pieces[piece_index] = true
                end
              end
              next if skip

              begin
                # 下载 piece
                piece_data = download_piece(socket, piece_index, piece_length, file_length, address)

                if piece_data.nil?
                  # 下载失败，重置状态
                  download_mutex.synchronize { downloaded_pieces[piece_index] = false }
                  next
                end

                # 步骤 8: 验证 piece 的 SHA1 hash
                expected_hash = piece_hashes[piece_index]
                if verify_piece(piece_data, expected_hash)
                  p "#{address} piece #{piece_index} 验证通过 ✓"
                  # 保存到 temp 文件夹
                  save_piece(piece_index, piece_data)
                else
                  p "#{address} piece #{piece_index} 验证失败 ✗，hash 不匹配"
                  download_mutex.synchronize { downloaded_pieces[piece_index] = false }
                end
              rescue => e
                p "#{address} 下载 piece #{piece_index} 出错: #{e.message}"
                download_mutex.synchronize { downloaded_pieces[piece_index] = false }
              end
            end

            p "#{address} 完成下载任务"
          end
        end
      }
    end

    # 等待所有线程完成
    p "等待所有下载线程完成..."
    peers.each(&:join)
    p "所有下载线程已完成"

    # 检查是否所有 pieces 都已下载
    missing = missing_pieces(total_pieces)
    if missing.empty?
      p "所有 pieces 下载完成，开始组装文件"

      # 组装最终文件
      assemble_file(output_path, total_pieces)

      # 清理临时文件
      cleanup_temp_files(total_pieces)

      p "✓ 下载完成: #{output_path}"
    else
      p "✗ 下载未完成，缺少 #{missing.length} 个 pieces: #{missing.first(10).join(', ')}#{missing.length > 10 ? '...' : ''}"
    end

    output_path
  end
end
