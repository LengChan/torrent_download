require "application_system_test_case"

class DownloadTasksTest < ApplicationSystemTestCase
  setup do
    @download_task = download_tasks(:one)
  end

  test "visiting the index" do
    visit download_tasks_url
    assert_selector "h1", text: "Download tasks"
  end

  test "should create download task" do
    visit download_tasks_url
    click_on "New download task"

    fill_in "#", with: @download_task.#
    fill_in "Json", with: @download_task.JSON
    fill_in "Store", with: @download_task.Store
    fill_in "A", with: @download_task.a
    fill_in "Array", with: @download_task.array
    fill_in "As", with: @download_task.as
    fill_in "Download speed", with: @download_task.download_speed
    fill_in "Downloaded bytes", with: @download_task.downloaded_bytes
    fill_in "Error message", with: @download_task.error_message
    fill_in "File path", with: @download_task.file_path
    fill_in "Info hash", with: @download_task.info_hash
    fill_in "Magnet link", with: @download_task.magnet_link
    fill_in "Name", with: @download_task.name
    fill_in "Num peers", with: @download_task.num_peers
    fill_in "Or", with: @download_task.or
    fill_in "Progress", with: @download_task.progress
    fill_in "Serialized", with: @download_task.serialized
    fill_in "Status", with: @download_task.status
    fill_in "Total bytes", with: @download_task.total_bytes
    fill_in "Trackers", with: @download_task.trackers
    fill_in "Upload speed", with: @download_task.upload_speed
    click_on "Create Download task"

    assert_text "Download task was successfully created"
    click_on "Back"
  end

  test "should update Download task" do
    visit download_task_url(@download_task)
    click_on "Edit this download task", match: :first

    fill_in "#", with: @download_task.#
    fill_in "Json", with: @download_task.JSON
    fill_in "Store", with: @download_task.Store
    fill_in "A", with: @download_task.a
    fill_in "Array", with: @download_task.array
    fill_in "As", with: @download_task.as
    fill_in "Download speed", with: @download_task.download_speed
    fill_in "Downloaded bytes", with: @download_task.downloaded_bytes
    fill_in "Error message", with: @download_task.error_message
    fill_in "File path", with: @download_task.file_path
    fill_in "Info hash", with: @download_task.info_hash
    fill_in "Magnet link", with: @download_task.magnet_link
    fill_in "Name", with: @download_task.name
    fill_in "Num peers", with: @download_task.num_peers
    fill_in "Or", with: @download_task.or
    fill_in "Progress", with: @download_task.progress
    fill_in "Serialized", with: @download_task.serialized
    fill_in "Status", with: @download_task.status
    fill_in "Total bytes", with: @download_task.total_bytes
    fill_in "Trackers", with: @download_task.trackers
    fill_in "Upload speed", with: @download_task.upload_speed
    click_on "Update Download task"

    assert_text "Download task was successfully updated"
    click_on "Back"
  end

  test "should destroy Download task" do
    visit download_task_url(@download_task)
    click_on "Destroy this download task", match: :first

    assert_text "Download task was successfully destroyed"
  end
end
