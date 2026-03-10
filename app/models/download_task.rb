class DownloadTask < ApplicationRecord
  VALID_STATUSES = ['queued', 'initializing', 'fetching_metadata', 'downloading', 'seeding', 'completed', 'error', 'stopped'].freeze

  # magnet_link和torrent_file至少需要一个
  validates :info_hash, presence: true, format: { with: /\A[a-fA-F0-9]{40}\z/, message: "must be a valid 40-character hexadecimal string" }
  
  validate :magnet_link_or_torrent_file_present
  
  def magnet_link_or_torrent_file_present
    if magnet_link.blank? && torrent_file_path.blank?
      errors.add(:base, "必须提供磁力链接或上传torrent文件")
    end
  end
  validates :status, inclusion: { in: VALID_STATUSES }
  validates :progress, inclusion: { in: 0..100 }
  validates :downloaded_bytes, :total_bytes, :download_speed, :upload_speed, :num_peers, 
            numericality: { greater_than_or_equal_to: 0 }, allow_nil: true

  before_validation :set_defaults
  after_update :log_status_change, if: :saved_change_to_status?
  after_create :log_task_creation

  def completed?
    status == 'completed'
  end

  def downloading?
    status == 'downloading'
  end

  def seeding?
    status == 'seeding'
  end

  def failed?
    status == 'error'
  end

  def stopped?
    status == 'stopped'
  end

  def progress_percentage
    return 0 if total_bytes.nil? || total_bytes == 0
    ((downloaded_bytes.to_f / total_bytes.to_f) * 100).round(1)
  end

  def download_speed_human
    return '0 B/s' if download_speed.nil? || download_speed == 0
    humanize_bytes_per_second(download_speed)
  end

  def upload_speed_human
    return '0 B/s' if upload_speed.nil? || upload_speed == 0
    humanize_bytes_per_second(upload_speed)
  end

  def total_size_human
    return 'Unknown' if total_bytes.nil? || total_bytes == 0
    humanize_bytes(total_bytes)
  end

  def downloaded_size_human
    return '0 B' if downloaded_bytes.nil? || downloaded_bytes == 0
    humanize_bytes(downloaded_bytes)
  end

  private

  def set_defaults
    self.status ||= 'queued'
    self.progress ||= 0
    self.downloaded_bytes ||= 0
    self.total_bytes ||= 0
    self.download_speed ||= 0.0
    self.upload_speed ||= 0.0
    self.num_peers ||= 0
  end

  def humanize_bytes(bytes)
    units = ['B', 'KB', 'MB', 'GB', 'TB']
    size = bytes.to_f
    unit_index = 0
    
    while size >= 1024 && unit_index < units.length - 1
      size /= 1024.0
      unit_index += 1
    end
    
    if unit_index == 0
      "#{size.to_i} #{units[unit_index]}"
    else
      "#{size.round(1)} #{units[unit_index]}"
    end
  end

  def humanize_bytes_per_second(bytes_per_sec)
    "#{humanize_bytes(bytes_per_sec)}/s"
  end

  def log_status_change
    old_status = saved_change_to_status[0]
    new_status = saved_change_to_status[1]
    Rails.logger.info "DownloadTask #{id}: Status changed from '#{old_status}' to '#{new_status}'"
    
    if new_status == 'error' && error_message.present?
      Rails.logger.error "DownloadTask #{id}: Error - #{error_message}"
    elsif new_status == 'completed'
      Rails.logger.info "DownloadTask #{id}: Download completed - #{total_size_human} downloaded"
    end
  end

  def log_task_creation
    Rails.logger.info "DownloadTask #{id}: Created with info_hash '#{info_hash}' and #{trackers.to_s.split("\n").count} trackers"
  end
end
