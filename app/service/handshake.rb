class Handshake
  attr_accessor :pstr, :info_hash, :peer_id

  def initialize(pstr, info_hash, peer_id)
    @pstr = pstr
    @info_hash = info_hash
    @peer_id = peer_id
  end

  def self.read(io)
    # 1. 读取第一个字节 (pstrlen)
    # io.read(1) 返回二进制字符串，.ord 转换为整数
    first_byte = io.read(1)
    return nil if first_byte.nil? # 处理 EOF

    pstrlen = first_byte.ord

    # 2. 验证 pstrlen
    if pstrlen == 0
      raise "pstrlen cannot be 0"
    end

    # 3. 读取后续完整的数据包
    # Go 逻辑是 48 + pstrlen (其中 48 = 8字节保留位 + 20字节InfoHash + 20字节PeerID)
    handshake_buf = io.read(pstrlen + 48)
    if handshake_buf.nil? || handshake_buf.bytesize < (pstrlen + 48)
      raise "Unexpected EOF or incomplete handshake"
    end

    # 4. 解析字段 (使用 String#byteslice 或 unpack)
    pstr = handshake_buf[0...pstrlen]
    
    # 这里的偏移量逻辑与 Go 代码一致：
    # pstrlen + 8 是跳过 pstr 和 8 字节的 reserved bytes
    info_hash = handshake_buf.byteslice(pstrlen + 8, 20)
    peer_id   = handshake_buf.byteslice(pstrlen + 8 + 20, 20)

    # 5. 返回实例
    new(pstr, info_hash, peer_id)
  rescue StandardError => e
    # 模拟 Go 的 error 返回机制，Ruby 通常抛出异常或返回 nil
    puts "Error reading handshake: #{e.message}"
    nil
  end
end