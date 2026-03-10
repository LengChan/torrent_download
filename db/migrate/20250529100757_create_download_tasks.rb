class CreateDownloadTasks < ActiveRecord::Migration[8.0]
  def change
    create_table :download_tasks do |t|
      t.string :name
      t.text :magnet_link
      t.string :info_hash
      t.string :status
      t.integer :progress
      t.bigint :downloaded_bytes
      t.bigint :total_bytes
      t.float :download_speed
      t.float :upload_speed
      t.integer :num_peers
      t.string :file_path
      t.text :error_message
      t.text :trackers

      t.timestamps
    end
  end
end
