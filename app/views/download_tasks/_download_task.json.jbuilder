json.extract! download_task, :id, :name, :magnet_link, :info_hash, :status, :progress, :downloaded_bytes, :total_bytes, :download_speed, :upload_speed, :num_peers, :file_path, :error_message, :trackers, :#, :Store, :trackers, :as, :a, :serialized, :array, :or, :JSON, :created_at, :updated_at
json.url download_task_url(download_task, format: :json)
