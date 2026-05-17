"""模拟网盘数据结构 — 从 JSON 加载 3 层目录 + 11 个文件。"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any


class FakeDrive:
    """模拟阿里云网盘，提供目录列表和文件下载。"""

    def __init__(self, data_path: str | None = None) -> None:
        if data_path is None:
            data_path = str(
                Path(__file__).resolve().parent.parent / "data" / "drive_structure.json",
            )
        with open(data_path, encoding="utf-8") as f:
            raw = json.load(f)
        self._tree = raw["root"]
        self._file_index: dict[str, dict[str, Any]] = {}
        self._path_index: dict[str, dict[str, Any]] = {}
        self._build_indices(self._tree)

    def _build_indices(self, node: dict[str, Any]) -> None:
        self._path_index[node["path"]] = node
        if node["type"] == "file":
            self._file_index[node["id"]] = node
        for child in node.get("children", []):
            self._build_indices(child)

    def list_dir(
        self, path: str, page: int = 1, page_size: int = 20,
    ) -> dict[str, Any]:
        """列出目录内容（支持分页）。

        Args:
            path: 目录路径。
            page: 页码，从 1 开始。
            page_size: 每页条目数。

        Returns:
            包含 items、total、page、page_size、has_more 的字典。

        Raises:
            FileNotFoundError: 路径不存在或不是目录。
        """
        node = self._path_index.get(path)
        if node is None or node["type"] != "folder":
            raise FileNotFoundError(f"目录不存在: {path}")

        children = node.get("children", [])
        total = len(children)
        start = (page - 1) * page_size
        end = start + page_size
        page_items = children[start:end]

        items = []
        for child in page_items:
            item = {
                "id": child["id"],
                "name": child["name"],
                "type": child["type"],
                "path": child["path"],
                "size": child.get("size", 0),
                "mime_type": child.get("mime_type", ""),
                "updated_at": "2026-01-01T00:00:00Z",
            }
            items.append(item)

        return {
            "items": items,
            "total": total,
            "page": page,
            "page_size": page_size,
            "has_more": end < total,
        }

    def get_file(self, file_id: str) -> dict[str, Any]:
        """获取文件元数据（模拟下载）。

        Args:
            file_id: 文件 ID。

        Returns:
            文件元数据字典。

        Raises:
            FileNotFoundError: 文件 ID 不存在。
        """
        node = self._file_index.get(file_id)
        if node is None:
            raise FileNotFoundError(f"文件不存在: {file_id}")

        checksum = hashlib.md5(file_id.encode()).hexdigest()
        return {
            "file_id": node["id"],
            "file_name": node["name"],
            "file_path": node["path"],
            "file_size": node["size"],
            "mime_type": node.get("mime_type", ""),
            "download_url": f"https://mock-cdn.example.com/{file_id}",
            "checksum": checksum,
        }


_drive: FakeDrive | None = None


def get_fake_drive() -> FakeDrive:
    """获取 FakeDrive 单例。"""
    global _drive
    if _drive is None:
        _drive = FakeDrive()
    return _drive
