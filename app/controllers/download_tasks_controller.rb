class DownloadTasksController < ApplicationController
  before_action :set_download_task, only: %i[ show edit destroy status_feed open_file pause resume ]

  # GET /download_tasks or /download_tasks.json
  def index
    @download_tasks = DownloadTask.all
  end

  # GET /download_tasks/1 or /download_tasks/1.json
  def show
  end

  # GET /download_tasks/new
  def new
    @download_task = DownloadTask.new
  end

  # GET /download_tasks/1/edit
  def edit
  end

  # POST /download_tasks or /download_tasks.json
  def create
    @download_task = DownloadTask.new(download_task_params)
    
    # 检查是上传torrent文件还是使用磁力链接
    if params[:download_task][:torrent_file].present?
      # 处理torrent文件上传
      handle_torrent_file_upload
    elsif @download_task.magnet_link.present?
      # 处理磁力链接
      handle_magnet_link
    else
      @download_task.errors.add(:base, "请提供磁力链接或上传torrent文件")
      render :new
    end
  rescue StandardError => e
    Rails.logger.error "创建下载任务时发生错误: #{e.message}\n#{e.backtrace.join("\n")}"
    @download_task.errors.add(:base, "创建下载任务时发生错误: #{e.message}")
    render :new
  end


  # DELETE /download_tasks/1 or /download_tasks/1.json
  def destroy
    @download_task.destroy

    redirect_to download_tasks_url, notice: 'Download task was successfully destroyed.'
  end

  def status_feed
    render json: {
      id: @download_task.id,
      name: @download_task.name,
      info_hash: @download_task.info_hash,
      status: @download_task.status,
      progress: @download_task.progress,
      downloaded_bytes: @download_task.downloaded_bytes,
      total_bytes: @download_task.total_bytes,
      download_speed: @download_task.download_speed,
      upload_speed: @download_task.upload_speed,
      num_peers: @download_task.num_peers,
      error_message: @download_task.error_message,
      file_path: @download_task.file_path
    }
  end

  def open_file
    if @download_task.completed? && @download_task.file_path.present?
      # 处理相对路径和绝对路径
      file_path = @download_task.file_path
      # 检查是否为绝对路径（Unix以/开头，Windows包含驱动器字母）
      unless file_path.start_with?('/') || file_path.match?(/^[A-Za-z]:/)
        # 如果是相对路径，假设相对于Rails根目录
        file_path = Rails.root.join(file_path).to_s
      end
      
      if File.exist?(file_path)
        # For security, ensure file_path is within a designated download directory
        # This example assumes file_path is the full path to a single file.
        # If it's a directory, you might need to zip it or list contents.
        send_file file_path, filename: File.basename(file_path), disposition: 'attachment'
      else
        redirect_to @download_task, alert: '文件不存在或已被移动。'
      end
    else
      redirect_to @download_task, alert: '文件不可用或下载未完成。'
    end
  end

  def pause
    if @download_task.downloading? || @download_task.status == 'initializing' || 
       @download_task.status == 'fetching_metadata'
      # 更新状态为stopped，Go服务会自动检测并停止下载
      @download_task.update(status: 'stopped', download_speed: 0, upload_speed: 0)
      render json: { success: true, message: '任务已暂停' }
    else
      render json: { success: false, error: '任务当前状态无法暂停' }
    end
  end

  def resume
    if @download_task.stopped? || @download_task.status == 'error'
      # 更新状态为queued，Go服务会自动检测并开始下载
      @download_task.update(status: 'queued', error_message: nil)
      render json: { success: true, message: '任务已继续' }
    else
      render json: { success: false, error: '任务当前状态无法继续' }
    end
  end

  private
    # Use callbacks to share common setup or constraints between actions.
    def set_download_task
      @download_task = DownloadTask.find(params.expect(:id))
    end

    # Only allow a list of trusted parameters through.
    def download_task_params
      params.expect(download_task: [ :name, :magnet_link, :info_hash, :status, :progress, :downloaded_bytes, :total_bytes, :download_speed, :upload_speed, :num_peers, :file_path, :error_message, :trackers, :torrent_file_path])
    end

    # 处理torrent文件上传
    def handle_torrent_file_upload
      uploaded_file = params[:download_task][:torrent_file]
      
      unless uploaded_file.present?
        @download_task.errors.add(:base, "请选择要上传的torrent文件")
        render :new
        return
      end

      # 验证文件类型
      unless uploaded_file.content_type == 'application/x-bittorrent' || 
             uploaded_file.original_filename.end_with?('.torrent')
        @download_task.errors.add(:base, "文件类型不正确，请上传.torrent文件")
        render :new
        return
      end

      begin
        # 解析torrent文件
        torrent_info = P2P::TorrentParser.parse_uploaded_file(uploaded_file)
        
        # 保存torrent文件到存储目录
        torrent_storage_dir = Rails.root.join('storage', 'torrents')
        FileUtils.mkdir_p(torrent_storage_dir) unless Dir.exist?(torrent_storage_dir)
        
        torrent_file_path = torrent_storage_dir.join("#{torrent_info[:info_hash]}.torrent")
        File.binwrite(torrent_file_path, uploaded_file.read)
        uploaded_file.rewind
        
        # 设置任务信息
        @download_task.info_hash = torrent_info[:info_hash]
        @download_task.name = torrent_info[:name]
        @download_task.trackers = torrent_info[:trackers].join("\n")
        @download_task.torrent_file_path = torrent_file_path.to_s
        @download_task.total_bytes = torrent_info[:total_size]
        @download_task.status = 'queued'
        @download_task.progress = 0
        @download_task.downloaded_bytes = 0

        if @download_task.save
          Rails.logger.info "下载任务 #{@download_task.id} 创建成功 (来自torrent文件), info_hash: #{@download_task.info_hash}"
          # 任务状态已经是'queued'，Go服务会自动检测并开始下载
          redirect_to @download_task, notice: '下载任务创建成功！'
        else
          Rails.logger.error "保存下载任务失败: #{@download_task.errors.full_messages.join(', ')}"
          File.delete(torrent_file_path) if File.exist?(torrent_file_path) # 清理已保存的文件
          render :new
        end
      rescue P2P::TorrentParser::ParseError => e
        Rails.logger.error "解析torrent文件失败: #{e.message}"
        @download_task.errors.add(:base, "解析torrent文件失败: #{e.message}")
        render :new
      rescue StandardError => e
        Rails.logger.error "处理torrent文件时发生错误: #{e.message}\n#{e.backtrace.join("\n")}"
        @download_task.errors.add(:base, "处理torrent文件时发生错误: #{e.message}")
        render :new
      end
    end

    # 处理磁力链接
    def handle_magnet_link
      parsed_magnet = parse_magnet_link(@download_task.magnet_link)

      Rails.logger.info "创建下载任务 (磁力链接): #{@download_task.magnet_link[0..50]}..."
      
      if parsed_magnet[:info_hash]
        @download_task.info_hash = parsed_magnet[:info_hash]
        @download_task.name = parsed_magnet[:name] || "download_#{parsed_magnet[:info_hash][0..7]}"
        @download_task.trackers = parsed_magnet[:trackers].join("\n")
        @download_task.status = 'queued'
        @download_task.progress = 0
        @download_task.downloaded_bytes = 0
        @download_task.total_bytes = 0 # 将在获取元数据后更新

        if @download_task.save
          Rails.logger.info "下载任务 #{@download_task.id} 创建成功 (来自磁力链接), info_hash: #{@download_task.info_hash}"
          # 任务状态已经是'queued'，Go服务会自动检测并开始下载
          redirect_to @download_task, notice: '下载任务创建成功！'
        else
          Rails.logger.error "保存下载任务失败: #{@download_task.errors.full_messages.join(', ')}"
          render :new
        end
      else
        Rails.logger.error "解析磁力链接失败: #{@download_task.magnet_link}"
        @download_task.errors.add(:magnet_link, "无效的磁力链接或无法解析")
        render :new
      end
    end

    # Magnet Link Parser with Base32 support
    def parse_magnet_link(magnet_uri)
      uri = URI.parse(magnet_uri)
      return {} unless uri.scheme == 'magnet' && uri.query

      params = URI.decode_www_form(uri.query).to_h
      
      # Extract info hash - could be hex (40 chars) or base32 (32 chars)
      info_hash = nil
      if params['xt']
        if match = params['xt'].match(/urn:btih:([a-fA-F0-9]{40})/)
          # Hex format (40 characters)
          info_hash = match[1]
        elsif match = params['xt'].match(/urn:btih:([a-zA-Z2-7]{32})/)
          # Base32 format (32 characters) - convert to hex
          base32_hash = match[1]
          info_hash = base32_to_hex(base32_hash)
        end
      end

      name = params['dn']
      trackers = params.select { |k, _v| k == 'tr' }.map(&:last)

      { info_hash: info_hash&.downcase, name: name, trackers: trackers }
    end

    # Convert Base32 info hash to hexadecimal
    def base32_to_hex(base32_string)
      # BitTorrent uses RFC 3548 Base32 encoding without padding
      # Standard Base32 alphabet: ABCDEFGHIJKLMNOPQRSTUVWXYZ234567
      base32_alphabet = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ234567'
      
      # Normalize input - remove padding and convert to uppercase
      normalized = base32_string.upcase.gsub(/=+$/, '')
      
      # Convert base32 to binary
      binary_string = ''
      normalized.each_char do |char|
        index = base32_alphabet.index(char)
        return nil unless index # Invalid character
        binary_string += index.to_s(2).rjust(5, '0')
      end
      
      # Convert binary to hex (should result in 40 hex chars for 20-byte hash)
      # Trim to 160 bits (20 bytes) if needed
      binary_string = binary_string[0, 160]
      
      # Convert to hex
      hex_string = ''
      binary_string.scan(/.{4}/).each do |bits|
        hex_string += bits.to_i(2).to_s(16)
      end
      
      hex_string.ljust(40, '0') # Ensure 40 characters
    rescue StandardError => e
      Rails.logger.error "Base32 to hex conversion failed: #{e.message}"
      nil
    end
end
