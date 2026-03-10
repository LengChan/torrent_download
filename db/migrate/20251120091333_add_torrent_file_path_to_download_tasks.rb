class AddTorrentFilePathToDownloadTasks < ActiveRecord::Migration[8.0]
  def change
    add_column :download_tasks, :torrent_file_path, :string
  end
end
