# Configure logging for P2P operations
Rails.application.configure do
  # Create a separate logger for P2P operations
  config.p2p_logger = Logger.new(Rails.root.join('log', 'p2p.log'))
  config.p2p_logger.level = Rails.env.production? ? Logger::INFO : Logger::DEBUG
  
  # Format the log messages
  config.p2p_logger.formatter = proc do |severity, datetime, progname, msg|
    "[#{datetime.strftime('%Y-%m-%d %H:%M:%S')}] #{severity}: #{msg}\n"
  end
  
  # Ensure log rotation in production
  if Rails.env.production?
    require 'logger'
    config.p2p_logger = Logger.new(Rails.root.join('log', 'p2p.log'), 'daily')
    config.p2p_logger.level = Logger::INFO
  end
end

# Make P2P logger available globally
class Rails::Application
  def p2p_logger
    @p2p_logger ||= Rails.application.config.p2p_logger
  end
end