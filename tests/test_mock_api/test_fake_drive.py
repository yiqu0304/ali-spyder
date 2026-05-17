"""mock_api.core.fake_drive 单元测试。"""

from __future__ import annotations

import pytest

from mock_api.core.fake_drive import FakeDrive


@pytest.fixture
def drive():
    return FakeDrive()


class TestListDir:
    """目录列表功能。"""

    def test_root_has_two_children(self, drive):
        result = drive.list_dir("/")
        assert result["total"] == 2
        names = {item["name"] for item in result["items"]}
        assert names == {"docs", "media"}

    def test_root_items_are_folders(self, drive):
        result = drive.list_dir("/")
        for item in result["items"]:
            assert item["type"] == "folder"

    def test_docs_has_four_children(self, drive):
        result = drive.list_dir("/docs")
        assert result["total"] == 4
        types = {item["type"] for item in result["items"]}
        assert "file" in types
        assert "folder" in types

    def test_media_has_four_children(self, drive):
        result = drive.list_dir("/media")
        assert result["total"] == 4

    def test_archive_has_two_files(self, drive):
        result = drive.list_dir("/docs/archive")
        assert result["total"] == 2
        for item in result["items"]:
            assert item["type"] == "file"

    def test_thumbnails_has_three_files(self, drive):
        result = drive.list_dir("/media/thumbnails")
        assert result["total"] == 3

    def test_nonexistent_path_raises(self, drive):
        with pytest.raises(FileNotFoundError):
            drive.list_dir("/nonexistent")

    def test_file_path_raises(self, drive):
        with pytest.raises(FileNotFoundError):
            drive.list_dir("/docs/readme.txt")

    def test_pagination(self, drive):
        page1 = drive.list_dir("/docs", page=1, page_size=2)
        assert len(page1["items"]) == 2
        assert page1["has_more"] is True
        assert page1["total"] == 4
        assert page1["page"] == 1

        page2 = drive.list_dir("/docs", page=2, page_size=2)
        assert len(page2["items"]) == 2
        assert page2["has_more"] is False

    def test_large_page_returns_all(self, drive):
        result = drive.list_dir("/", page=1, page_size=100)
        assert len(result["items"]) == 2
        assert result["has_more"] is False

    def test_item_fields(self, drive):
        result = drive.list_dir("/docs")
        for item in result["items"]:
            assert "id" in item
            assert "name" in item
            assert "type" in item
            assert "path" in item
            assert "size" in item
            assert "mime_type" in item
            assert "updated_at" in item


class TestGetFile:
    """文件元数据获取。"""

    def test_valid_file(self, drive):
        data = drive.get_file("f001")
        assert data["file_id"] == "f001"
        assert data["file_name"] == "readme.txt"
        assert data["file_path"] == "/docs/readme.txt"
        assert data["file_size"] == 1024
        assert data["mime_type"] == "text/plain"
        assert "download_url" in data
        assert "checksum" in data

    def test_all_11_files_accessible(self, drive):
        for fid in [f"f{i:03d}" for i in range(1, 12)]:
            data = drive.get_file(fid)
            assert data["file_id"] == fid

    def test_nonexistent_file_raises(self, drive):
        with pytest.raises(FileNotFoundError):
            drive.get_file("nonexistent")

    def test_checksum_is_deterministic(self, drive):
        d1 = drive.get_file("f001")
        d2 = drive.get_file("f001")
        assert d1["checksum"] == d2["checksum"]

    def test_download_url_format(self, drive):
        data = drive.get_file("f004")
        assert data["download_url"].startswith("https://")
        assert "f004" in data["download_url"]


class TestTotalFiles:
    """统计验证 — FR-016 要求 3 层目录 + 10+ 文件。"""

    def test_total_files_is_11(self, drive):
        assert len(drive._file_index) == 11

    def test_total_paths(self, drive):
        folders = [p for p, n in drive._path_index.items() if n["type"] == "folder"]
        assert len(folders) == 5  # /, /docs, /media, /docs/archive, /media/thumbnails
