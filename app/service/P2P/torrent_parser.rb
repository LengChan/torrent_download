# app/service/P2P/torrent_parser.rb
# Torrent文件解析器，用于解析.torrent文件并提取信息
require 'bencode'
require 'openssl'
require_relative 'metadata'

module P2P
  class TorrentParser
    class ParseError < StandardError; end

    # 解析torrent文件内容（二进制字符串）
    # 返回包含info_hash、trackers、name等信息的哈希
    def self.parse(torrent_data)
      raise ParseError, "Torrent数据为空" if torrent_data.nil? || torrent_data.empty?

      begin
        # BDecode整个torrent文件
        torrent_dict = BEncode.load(torrent_data)
        
        # 验证基本结构
        unless torrent_dict.is_a?(Hash)
          raise ParseError, "Torrent文件格式错误：根元素不是字典"
        end

        unless torrent_dict.key?('info')
          raise ParseError, "Torrent文件缺少'info'字段"
        end

        # 提取info字典
        info_dict = torrent_dict['info']
        
        # 确保info_dict的键是字符串
        stringified_info_dict = Metadata.force_keys_to_strings(info_dict)
        
        # 计算info_hash（对info字典进行bencode编码后计算SHA1）
        info_bencoded = BEncode.dump(stringified_info_dict)
        info_hash_bytes = OpenSSL::Digest::SHA1.digest(info_bencoded)
        info_hash_hex = info_hash_bytes.unpack1('H*').downcase

        # 提取trackers
        trackers = []
        if torrent_dict.key?('announce-list')
          # 多层tracker列表（BEP 12）
          announce_list = torrent_dict['announce-list']
          if announce_list.is_a?(Array)
            announce_list.each do |tier|
              if tier.is_a?(Array)
                tier.each { |tracker| trackers << tracker.to_s if tracker }
              elsif tier.is_a?(String)
                trackers << tier.to_s
              end
            end
          end
        elsif torrent_dict.key?('announce')
          # 单个tracker
          trackers << torrent_dict['announce'].to_s
        end

        # 去重并过滤空值
        trackers = trackers.uniq.reject(&:blank?)

        # 提取名称
        name = stringified_info_dict['name.UTF-8'] || stringified_info_dict['name'] || "torrent_#{info_hash_hex[0,8]}"

        # 提取文件信息
        files_info = []
        total_size = 0
        
        if stringified_info_dict.key?('files')
          # 多文件模式
          stringified_info_dict['files'].each do |file_item|
            path_parts = file_item['path.UTF-8'] || file_item['path'] || []
            length = file_item['length'] || 0
            files_info << {
              path: path_parts.map(&:to_s),
              length: length
            }
            total_size += length
          end
        else
          # 单文件模式
          length = stringified_info_dict['length'] || 0
          files_info << {
            path: [name.to_s],
            length: length
          }
          total_size = length
        end

        # 提取piece信息
        piece_length = stringified_info_dict['piece length'] || 0
        pieces_concat = stringified_info_dict['pieces'] || ''
        num_pieces = pieces_concat.bytesize / 20

        {
          info_hash: info_hash_hex,
          name: name.to_s,
          trackers: trackers,
          total_size: total_size,
          piece_length: piece_length,
          num_pieces: num_pieces,
          files: files_info,
          info_dict: stringified_info_dict,
          info_bencoded: info_bencoded, # 用于直接设置元数据，避免重新获取
          private_torrent: !!(stringified_info_dict['private'] && stringified_info_dict['private'] == 1)
        }
      rescue BEncode::DecodeError => e
        raise ParseError, "Torrent文件BEncode解析失败: #{e.message}"
      rescue StandardError => e
        raise ParseError, "解析Torrent文件时发生错误: #{e.message}"
      end
    end

    # 从文件路径解析torrent文件
    def self.parse_file(file_path)
      raise ParseError, "文件不存在: #{file_path}" unless File.exist?(file_path)
      
      torrent_data = File.binread(file_path)
      parse(torrent_data)
    end

    # 从上传的文件对象解析
    def self.parse_uploaded_file(uploaded_file)
      raise ParseError, "上传的文件为空" if uploaded_file.nil?
      
      # 读取上传文件的内容
      torrent_data = uploaded_file.read
      uploaded_file.rewind # 重置文件指针，以便后续可能的使用
      
      parse(torrent_data)
    end
  end
end

