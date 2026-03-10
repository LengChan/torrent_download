require "test_helper"

class DownloadTasksControllerTest < ActionDispatch::IntegrationTest
  setup do
    @download_task = download_tasks(:one)
  end

  test "should get index" do
    get download_tasks_url
    assert_response :success
  end

  test "should get new" do
    get new_download_task_url
    assert_response :success
  end

  test "should create download_task" do
    assert_difference("DownloadTask.count") do
      post download_tasks_url, params: { download_task: { #: @download_task.#, JSON: @download_task.JSON, Store: @download_task.Store, a: @download_task.a, array: @download_task.array, as: @download_task.as, download_speed: @download_task.download_speed, downloaded_bytes: @download_task.downloaded_bytes, error_message: @download_task.error_message, file_path: @download_task.file_path, info_hash: @download_task.info_hash, magnet_link: @download_task.magnet_link, name: @download_task.name, num_peers: @download_task.num_peers, or: @download_task.or, progress: @download_task.progress, serialized: @download_task.serialized, status: @download_task.status, total_bytes: @download_task.total_bytes, trackers: @download_task.trackers, upload_speed: @download_task.upload_speed } }
    end

    assert_redirected_to download_task_url(DownloadTask.last)
  end

  test "should show download_task" do
    get download_task_url(@download_task)
    assert_response :success
  end

  test "should get edit" do
    get edit_download_task_url(@download_task)
    assert_response :success
  end

  test "should update download_task" do
    patch download_task_url(@download_task), params: { download_task: { #: @download_task.#, JSON: @download_task.JSON, Store: @download_task.Store, a: @download_task.a, array: @download_task.array, as: @download_task.as, download_speed: @download_task.download_speed, downloaded_bytes: @download_task.downloaded_bytes, error_message: @download_task.error_message, file_path: @download_task.file_path, info_hash: @download_task.info_hash, magnet_link: @download_task.magnet_link, name: @download_task.name, num_peers: @download_task.num_peers, or: @download_task.or, progress: @download_task.progress, serialized: @download_task.serialized, status: @download_task.status, total_bytes: @download_task.total_bytes, trackers: @download_task.trackers, upload_speed: @download_task.upload_speed } }
    assert_redirected_to download_task_url(@download_task)
  end

  test "should destroy download_task" do
    assert_difference("DownloadTask.count", -1) do
      delete download_task_url(@download_task)
    end

    assert_redirected_to download_tasks_url
  end
end
