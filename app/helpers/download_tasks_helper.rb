module DownloadTasksHelper
  def status_color(status)
    case status.to_s
    when 'queued', 'initializing'
      '#6c757d'  # gray
    when 'fetching_metadata'
      '#fd7e14'  # orange
    when 'downloading'
      '#007bff'  # blue
    when 'seeding'
      '#28a745'  # green
    when 'completed'
      '#20c997'  # teal
    when 'error'
      '#dc3545'  # red
    when 'stopped'
      '#6f42c1'  # purple
    else
      '#6c757d'  # default gray
    end
  end

  def status_icon(status)
    case status.to_s
    when 'queued'
      '⏳'
    when 'initializing'
      '🔄'
    when 'fetching_metadata'
      '📥'
    when 'downloading'
      '⬇️'
    when 'seeding'
      '⬆️'
    when 'completed'
      '✅'
    when 'error'
      '❌'
    when 'stopped'
      '⏹️'
    else
      '❓'
    end
  end

  def status_text(status)
    case status.to_s
    when 'queued'
      '等待中'
    when 'initializing'
      '初始化'
    when 'fetching_metadata'
      '获取元数据'
    when 'downloading'
      '下载中'
    when 'seeding'
      '做种中'
    when 'completed'
      '已完成'
    when 'error'
      '出错'
    when 'stopped'
      '已暂停'
    else
      status.to_s
    end
  end
end
