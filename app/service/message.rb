class Message
  # 消息类型常量
  CHOKE = 0
  UNCHOKE = 1
  INTERESTED = 2
  NOT_INTERESTED = 3
  HAVE = 4
  BITFIELD = 5
  REQUEST = 6
  PIECE = 7
  CANCEL = 8

  attr_accessor :id, :payload

  def initialize(id, payload = "")
    @id = id
    @payload = payload
  end

  # 从 socket 读取消息
  def self.read(io)
    length_bytes = io.read(4)
    return nil if length_bytes.nil?

    length = length_bytes.unpack1("N")

    # keep-alive 消息，length = 0
    if length == 0
      return nil
    end

    message_buf = io.read(length)
    return nil if message_buf.nil? || message_buf.bytesize < length

    id = message_buf[0].ord
    payload = length > 1 ? message_buf[1..] : ""

    new(id, payload)
  rescue StandardError => e
    puts "Error reading message: #{e.message}"
    nil
  end

  # 将消息写入 socket
  def write(io)
    # 消息格式: [4 bytes: length][1 byte: message_id][variable: payload]
    length = 1 + payload.bytesize
    data = [ length ].pack("N") + [ id ].pack("C") + payload
    io.write(data)
  end

  # 创建 interested 消息
  def self.interested
    new(INTERESTED)
  end

  # 创建 unchoke 消息
  def self.unchoke
    new(UNCHOKE)
  end

  # 创建 request 消息
  # request 消息格式: [index:4bytes][begin:4bytes][length:4bytes]
  # - index: piece 的索引
  # - begin: 在 piece 中的偏移量
  # - length: 请求的数据长度（通常是 16KB）
  def self.request(index, begin_offset, length)
    payload = [ index, begin_offset, length ].pack("NNN")
    new(REQUEST, payload)
  end

  # 解析 piece 消息的 payload
  # piece 消息格式: [index:4bytes][begin:4bytes][block:variable]
  def parse_piece
    return nil unless id == PIECE

    index = payload[0, 4].unpack1("N")
    begin_offset = payload[4, 4].unpack1("N")
    block = payload[8..]

    { index: index, begin: begin_offset, block: block }
  end

  # 消息类型名称（用于调试）
  def type_name
    case id
    when CHOKE then "choke"
    when UNCHOKE then "unchoke"
    when INTERESTED then "interested"
    when NOT_INTERESTED then "not_interested"
    when HAVE then "have"
    when BITFIELD then "bitfield"
    when REQUEST then "request"
    when PIECE then "piece"
    when CANCEL then "cancel"
    else "unknown(#{id})"
    end
  end
end
