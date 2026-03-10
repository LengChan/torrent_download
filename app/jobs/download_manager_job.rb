# app/jobs/download_manager_job.rb
# 下载任务管理Job
# 注意：实际的下载由Go服务自动处理，此Job仅用于状态管理
# Go服务会轮询数据库，自动检测status为'queued'的任务并开始下载

class DownloadManagerJob < ApplicationJob
  queue_as :default

  def perform(task_id, action, *args)
    download_task = DownloadTask.find_by(id: task_id)
    unless download_task
      Rails.logger.error "[DownloadManagerJob] 任务 #{task_id} 不存在"
      return
    end

    Rails.logger.info "[DownloadManagerJob] 处理任务 #{task_id} 的操作: #{action}"

    case action
    when :start_download
      # 将任务状态设置为queued，Go服务会自动检测并开始下载
      # 如果任务已经在下载中，跳过
      if download_task.status == 'queued' || download_task.status == 'downloading' || 
         download_task.status == 'initializing' || download_task.status == 'fetching_metadata'
        Rails.logger.info "[DownloadManagerJob] 任务 #{task_id} 已在处理中，跳过"
        return
      end

      download_task.update(status: 'queued', error_message: nil)
      Rails.logger.info "[DownloadManagerJob] 任务 #{task_id} 已设置为queued状态，等待Go服务处理"

    when :stop_download
      # 将任务状态设置为stopped，Go服务会检测并停止下载
      download_task.update(status: 'stopped', download_speed: 0, upload_speed: 0)
      Rails.logger.info "[DownloadManagerJob] 任务 #{task_id} 已设置为stopped状态"

    else
      Rails.logger.warn "[DownloadManagerJob] 未知的操作: #{action}"
    end
  end
end