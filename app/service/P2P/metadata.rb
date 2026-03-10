# app/service/P2P/metadata.rb
require 'openssl'
require 'bencode'

module P2P
  class Metadata
    attr_reader :info_hash_hex, :name, :files, :piece_length, :pieces_hashes, :total_size, :num_pieces, :private_torrent
    attr_reader :raw_info_dict # bdecoded info dictionary

    # files: array of {path: ["dir", "file.ext"], length: bytes, (optional) offset: bytes_offset_in_torrent}
    # pieces_hashes: array of 20-byte SHA1 binary strings
    def initialize(info_hash_hex:, name:, files:, piece_length:, pieces_hashes:, raw_info_dict:)
      @info_hash_hex = info_hash_hex.downcase
      @name = name
      @files = files # 已经是处理过的文件列表
      @piece_length = piece_length
      @pieces_hashes = pieces_hashes # 已经是SHA1二进制串数组
      @raw_info_dict = raw_info_dict

      @total_size = @files.sum { |f| f[:length] }
      @num_pieces = @pieces_hashes.length
      @private_torrent = !!(@raw_info_dict['private'] && @raw_info_dict['private'] == 1)

      calculate_file_offsets # 计算每个文件在整个torrent数据中的偏移
    end

    def calculate_file_offsets
      current_offset = 0
      @files.each do |file_info|
        file_info[:offset] = current_offset
        current_offset += file_info[:length]
      end
    end

    # 从 .torrent 文件的 info 字典 (已经bdecode过的Ruby Hash) 创建 Metadata 对象
    def self.from_info_dict(info_dict, known_info_hash_hex = nil)
      # 计算 info_hash (如果需要)
      # 注意：BEncode.dump(info_dict) 时，字典的key必须是排序的，才能得到正确的info_hash
      # Ruby的Hash在1.9之后是有序的，但BEncode库通常会处理排序。
      # 我们需要确保info_dict的key是字符串而不是符号。
      stringified_info_dict = force_keys_to_strings(info_dict)
      
      # BEncoding info_dict to calculate info_hash
      # The bencode library must sort keys for canonical representation.
      # The 'bencode-ruby' gem does this by default.
      info_bencoded = BEncode.dump(stringified_info_dict)
      calculated_info_hash_bytes = OpenSSL::Digest::SHA1.digest(info_bencoded)
      calculated_info_hash_hex = calculated_info_hash_bytes.unpack1('H*')

      if known_info_hash_hex && known_info_hash_hex.downcase != calculated_info_hash_hex
        raise ArgumentError, "Provided info_hash #{known_info_hash_hex} does not match calculated #{calculated_info_hash_hex}"
      end

      name = stringified_info_dict['name.UTF-8'] || stringified_info_dict['name'] # 优先UTF-8文件名

      piece_length = stringified_info_dict['piece length']
      pieces_concat = stringified_info_dict['pieces'] # 这是所有piece hash拼接起来的二进制串
      pieces_hashes = pieces_concat.scan(/.{20}/m) # 每20字节分割成一个hash

      files_info = []
      if stringified_info_dict.key?('files') # 多文件模式
        stringified_info_dict['files'].each do |file_item|
          path_parts = file_item['path.UTF-8'] || file_item['path']
          files_info << {
            path: path_parts.map(&:to_s), # 确保是字符串
            length: file_item['length']
          }
        end
      else # 单文件模式
        files_info << {
          path: [name.to_s], # 文件名作为路径的一部分
          length: stringified_info_dict['length']
        }
      end

      new(
        info_hash_hex: calculated_info_hash_hex,
        name: name.to_s,
        files: files_info,
        piece_length: piece_length,
        pieces_hashes: pieces_hashes,
        raw_info_dict: stringified_info_dict # 存储原始的info字典
      )
    end

    def self.force_keys_to_strings(data)
        if data.is_a?(Hash)
            data.map { |k, v| [k.to_s, force_keys_to_strings(v)] }.to_h
        elsif data.is_a?(Array)
            data.map { |v| force_keys_to_strings(v) }
        else
            data
        end
    end

    # 根据全局字节偏移，找到对应的文件和文件内偏移
    def file_and_offset(global_offset)
      raise ArgumentError, "Offset out of bounds" if global_offset < 0 || global_offset >= @total_size
      @files.each do |file_info|
        if global_offset < file_info[:offset] + file_info[:length]
          return file_info, global_offset - file_info[:offset]
        end
      end
      # 理论上不应该到这里如果 global_offset < @total_size
      return @files.last, global_offset - @files.last[:offset] if global_offset == @total_size && @total_size > 0
      nil 
    end

    # 根据 piece 索引和 piece 内的偏移，计算全局字节偏移
    def global_offset_for_piece_block(piece_index, block_offset_in_piece)
      (piece_index * @piece_length) + block_offset_in_piece
    end

    # 获取指定piece的长度 (最后一个piece可能较短)
    def length_of_piece(piece_index)
      raise ArgumentError, "Piece index out of bounds" if piece_index < 0 || piece_index >= @num_pieces
      if piece_index < @num_pieces - 1
        @piece_length
      else
        @total_size - (@piece_length * (@num_pieces - 1))
      end
    end
  end
end