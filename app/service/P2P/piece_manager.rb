# app/service/P2P/piece_manager.rb
require 'openssl'
require 'fileutils'

module P2P
  class Piece
    attr_reader :index, :hash_expected, :length, :path
    attr_accessor :is_complete, :blocks_status # true for downloaded

    BLOCK_SIZE = 16 * 1024 # 16KB, 标准的请求大小

    def initialize(index, hash_expected, length, base_download_path, logger)
      @index = index
      @hash_expected = hash_expected # 20字节二进制SHA1哈希
      @length = length
      @base_download_path = base_download_path
      @path = File.join(@base_download_path, "piece_#{index}.dat") # 临时存储piece数据的文件
      @logger = logger

      @is_complete = false
      @num_blocks = (length.to_f / BLOCK_SIZE).ceil
      @blocks_status = Array.new(@num_blocks, false) # 标记每个block是否已下载
      @blocks_data = Array.new(@num_blocks) # 存储每个block的数据

      # 如果piece文件已存在并且校验通过，则标记为完成 (用于恢复下载)
      load_from_disk_if_exists
    end

    def load_from_disk_if_exists
      if File.exist?(@path) && File.size(@path) == @length
        data = File.binread(@path)
        if OpenSSL::Digest::SHA1.digest(data) == @hash_expected
          @is_complete = true
          @blocks_status.fill(true)
          # 不需要再保留@blocks_data到内存中，因为文件已完整
          @blocks_data.fill(nil) # 清理内存
          @logger.debug "[Piece #{@index}] 从磁盘加载并校验成功。"
        else
          @logger.warn "[Piece #{@index}] 磁盘文件校验失败，将重新下载。"
          File.delete(@path) # 删除损坏文件
        end
      end
    end

    def block_offset(block_index)
      block_index * BLOCK_SIZE
    end

    def block_length(block_index)
      offset = block_offset(block_index)
      return 0 if offset >= @length # block起始位置已超出piece长度
      [BLOCK_SIZE, @length - offset].min
    end

    def add_block(offset_in_piece, data)
      return if @is_complete # 如果已完成，不再接受数据

      block_index = offset_in_piece / BLOCK_SIZE
      # 校验数据长度是否符合预期 (最后一个block可能较短)
      expected_len = block_length(block_index)
      if data.bytesize != expected_len
        @logger.warn "[Piece #{@index}] Block #{block_index} (offset #{offset_in_piece}) 数据长度不匹配: 收到 #{data.bytesize}, 期望 #{expected_len}"
        return false # 长度不匹配
      end

      unless @blocks_status[block_index]
        @blocks_data[block_index] = data
        @blocks_status[block_index] = true
        @logger.debug "[Piece #{@index}] 收到 Block #{block_index} (offset #{offset_in_piece}, length #{data.bytesize})"
      end

      check_if_complete
    end

    def check_if_complete
      return @is_complete if @is_complete
      if @blocks_status.all?(true)
        @logger.debug "[Piece #{@index}] 所有blocks已下载，开始校验..."
        full_piece_data = @blocks_data.join
        if OpenSSL::Digest::SHA1.digest(full_piece_data) == @hash_expected
          @logger.info "[Piece #{@index}] 校验成功！"
          # 写入磁盘
          begin
            FileUtils.mkdir_p(@base_download_path) unless Dir.exist?(@base_download_path)
            File.binwrite(@path, full_piece_data)
            @is_complete = true
            @blocks_data.fill(nil) # 清理内存
            return true
          rescue StandardError => e
            @logger.error "[Piece #{@index}] 写入磁盘失败: #{e.message}"
            # 保持未完成状态，以便重试
            return false
          end
        else
          @logger.warn "[Piece #{@index}] 校验失败！将丢弃数据并重新请求。"
          @blocks_status.fill(false)
          @blocks_data.fill(nil)
          File.delete(@path) if File.exist?(@path) # 删除错误数据文件
          return false
        end
      end
      false
    end

    def get_block_requests(how_many = 1)
      # 返回未下载的block的请求参数 [index, offset, length]
      requests = []
      return requests if @is_complete
      @blocks_status.each_with_index do |status, blk_idx|
        break if requests.size >= how_many
        unless status
          requests << { piece_index: @index, offset: block_offset(blk_idx), length: block_length(blk_idx) }
        end
      end
      requests
    end

    def get_data
        return nil unless @is_complete
        File.binread(@path) # 从磁盘读取完整数据
    end

    def clean_up_file
        File.delete(@path) if File.exist?(@path)
    end
  end # class Piece

  class PieceManager
    attr_reader :metadata, :bitfield_array, :pieces, :bytes_completed, :download_directory
    attr_reader :logger

    def initialize(metadata, download_directory, logger)
      @metadata = metadata
      @download_directory = Pathname.new(download_directory) # 存储最终文件的目录
      @pieces_storage_path = @download_directory.join(".pieces_#{metadata.info_hash_hex[0,8]}") # 临时存储piece数据
      FileUtils.mkdir_p(@pieces_storage_path) unless Dir.exist?(@pieces_storage_path)
      @logger = logger

      @pieces = Array.new(@metadata.num_pieces) do |i|
        Piece.new(
          i,
          @metadata.pieces_hashes[i],
          @metadata.length_of_piece(i),
          @pieces_storage_path,
          @logger
        )
      end

      @bitfield_array = Array.new(@metadata.num_pieces) { |i| @pieces[i].is_complete }
      @bytes_completed = @pieces.sum { |p| p.is_complete ? p.length : 0 }
      @total_pieces_count = @metadata.num_pieces
      @completed_pieces_count = @bitfield_array.count(true)

      # 用于追踪每个piece有多少peer拥有 (用于最稀有优先算法)
      @piece_availability = Array.new(@total_pieces_count, 0)
      @peer_bitfields_cache = {} # peer_id => bitfield_array
      @mutex = Thread::Mutex.new # 保护共享状态
    end

    def bitfield_to_binary_string
      # 将 @bitfield_array (布尔数组) 转换为 BitTorrent 的 bitfield 二进制字符串
      # 每个字节表示8个piece，高位在前。末尾可能需要填充0。
      packed = @bitfield_array.each_slice(8).map do |byte_slice|
        byte_val = 0
        byte_slice.each_with_index { |has_piece, i| byte_val |= (1 << (7 - i)) if has_piece }
        byte_val.chr
      end.join
      # packed.bytes.map { |b| "%08b" % b }.join(" ") # 调试用
      packed
    end

    def update_peer_availability(peer_id, peer_bitfield_array)
        @mutex.synchronize do
            old_bitfield = @peer_bitfields_cache[peer_id]
            @peer_bitfields_cache[peer_id] = peer_bitfield_array

            @total_pieces_count.times do |i|
                # 如果旧的存在，且旧的有这个piece，则计数减一
                @piece_availability[i] -=1 if old_bitfield && old_bitfield[i]
                # 如果新的有这个piece，则计数加一
                @piece_availability[i] +=1 if peer_bitfield_array[i]
                @piece_availability[i] = 0 if @piece_availability[i] < 0 # 确保不为负
            end
        end
    end

    def needed_pieces_sorted_by_rarity(all_connected_peers_bitfields)
        requests = []
        @mutex.synchronize do
            # 实时计算或使用缓存的 piece_availability
            # 简单的稀有度排序: 拥有者数量少的优先
            # 同时考虑我们自己还没有的piece
            needed_indices = (0...@total_pieces_count).select { |i| !@bitfield_array[i] }
            
            # 如果没有连接的peers，就按顺序请求
            if all_connected_peers_bitfields.empty?
                return needed_indices.map { |idx| @pieces[idx].get_block_requests }.flatten.compact.take(20) # Take some initial requests
            end

            # 更新 piece_availability (如果不由外部事件驱动)
            current_availability = Array.new(@total_pieces_count, 0)
            all_connected_peers_bitfields.each do |bf|
                bf.each_with_index { |has, idx| current_availability[idx] +=1 if has }
            end

            sorted_needed_indices = needed_indices.sort_by { |idx| current_availability[idx] } # 越稀有，值越小

            sorted_needed_indices.each do |idx|
                piece_requests = @pieces[idx].get_block_requests(5) # 每个piece尝试获取最多5个block请求
                requests.concat(piece_requests)
                break if requests.size > 50 # 一次不要生成太多请求
            end
        end
        requests
    end

    def handle_block_received(piece_index, begin_offset, data, &on_piece_completed_callback)
      piece = @pieces[piece_index]
      return unless piece # 索引无效

      completed_this_time = false
      @mutex.synchronize do
        unless piece.is_complete # 只有当piece未完成时才处理
          if piece.add_block(begin_offset, data) # add_block 内部会校验并设置 is_complete
            if piece.is_complete && !@bitfield_array[piece_index] # 确保是首次完成
                @bitfield_array[piece_index] = true
                @bytes_completed += piece.length
                @completed_pieces_count += 1
                completed_this_time = true
                @logger.info "PieceManager: Piece ##{piece_index} 完成, 总完成 #{@completed_pieces_count}/#{@total_pieces_count}."
            end
          end
        end
      end
      # 在互斥锁外部调用回调，避免死锁
      on_piece_completed_callback.call(piece_index) if completed_this_time && on_piece_completed_callback
    end

    def all_pieces_downloaded?
      @completed_pieces_count == @total_pieces_count
    end

    def get_piece_data_for_upload(piece_index, offset, length)
        return nil unless @bitfield_array[piece_index] # 确保我们有这个piece
        piece = @pieces[piece_index]
        # 从磁盘读取 piece 数据，然后截取指定部分
        # 这是一个简化，实际中可能需要更高效的块读取
        full_data = piece.get_data
        return nil unless full_data
        full_data[offset, length]
    end

    def assemble_files
      return nil unless all_pieces_downloaded?
      @logger.info "开始组装文件到 #{@download_directory}..."

      @metadata.files.each do |file_info|
        full_file_path = @download_directory.join(*file_info[:path])
        file_dir = File.dirname(full_file_path)
        FileUtils.mkdir_p(file_dir) unless file_dir == '.' || file_dir == full_file_path.to_s

        File.open(full_file_path, 'wb') do |f_out|
          bytes_written_for_file = 0
          current_global_offset = file_info[:offset]
          remaining_for_file = file_info[:length]

          while remaining_for_file > 0
            piece_index = current_global_offset / @metadata.piece_length
            offset_in_piece = current_global_offset % @metadata.piece_length

            piece_data = @pieces[piece_index].get_data
            raise "无法读取已完成的 piece ##{piece_index} 数据!" unless piece_data

            bytes_to_read_from_piece = [@metadata.length_of_piece(piece_index) - offset_in_piece, remaining_for_file].min
            
            f_out.write(piece_data[offset_in_piece, bytes_to_read_from_piece])

            bytes_written_for_file += bytes_to_read_from_piece
            current_global_offset += bytes_to_read_from_piece
            remaining_for_file -= bytes_to_read_from_piece
          end
          @logger.info "文件 #{file_info[:path].join('/')} 组装完成 (#{bytes_written_for_file}字节)."
        end
      end
      @logger.info "所有文件组装完毕。"
      # （可选）清理临时的piece文件
      # @pieces.each(&:clean_up_file)
      # FileUtils.rm_rf(@pieces_storage_path)
      return @download_directory.join(@metadata.name).to_s # 返回主文件或目录的路径
    end
  end # class PieceManager
end # module P2P