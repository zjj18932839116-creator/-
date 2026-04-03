#!/usr/bin/env python3
"""
AList 上传模块
通过 AList REST API 实现文件上传与目录创建，支持 Token 缓存、自动刷新、流式上传
"""

import os
import json
import time
import threading
import logging
import urllib.parse
from pathlib import Path

import requests

logger = logging.getLogger(__name__)

# Token 缓存文件
TOKEN_CACHE_FILE = ".alist_token"
# AList 配置文件
ALIST_CONFIG_FILE = "alist_config.json"


class FileIterator:
    """
    文件流式读取迭代器
    将本地文件封装为可迭代对象，供 requests.put(data=...) 流式上传，
    避免将大文件一次性加载到内存。
    """

    def __init__(self, file_path, chunk_size=8 * 1024 * 1024):
        """
        Args:
            file_path: 本地文件路径
            chunk_size: 每次读取的分块大小，默认 8MB
        """
        self.file_path = file_path
        self.chunk_size = chunk_size
        self.file_size = os.path.getsize(file_path)

    def __iter__(self):
        with open(self.file_path, 'rb') as f:
            while True:
                chunk = f.read(self.chunk_size)
                if not chunk:
                    break
                yield chunk

    def __len__(self):
        return self.file_size


class AListClient:
    """
    AList REST API 客户端
    线程安全，支持 Token 缓存与自动刷新
    """

    def __init__(self, host="127.0.0.1:5244", username="admin", password="",
                 use_https=False, request_timeout=30):
        """
        Args:
            host: AList 服务器地址（不含协议前缀），如 "127.0.0.1:5244"
            username: 登录用户名
            password: 登录密码
            use_https: 是否使用 HTTPS
            request_timeout: API 请求超时秒数（上传为 x10）
        """
        # 去除可能存在的协议前缀
        host = host.replace("http://", "").replace("https://", "").strip("/")
        scheme = "https" if use_https else "http"
        self.base_url = f"{scheme}://{host}"

        self.username = username
        self.password = password
        self.request_timeout = request_timeout

        self.token = None
        self.headers = {"Content-Type": "application/json"}
        self._token_lock = threading.Lock()

    # ==================== 认证相关 ====================

    def login(self) -> bool:
        """
        调用 /api/auth/login 获取 Token

        Returns:
            True 登录成功 / False 失败
        """
        try:
            resp = requests.post(
                f"{self.base_url}/api/auth/login",
                json={"username": self.username, "password": self.password},
                timeout=self.request_timeout
            )
            data = resp.json()

            if data.get("code") == 200 and data.get("data", {}).get("token"):
                token = data["data"]["token"]
                self._update_token(token)
                self._save_token_cache(token)
                logger.info(f"AList 登录成功: {self.base_url}")
                return True
            else:
                msg = data.get("message", "未知错误")
                logger.error(f"AList 登录失败: {msg}")
                return False

        except Exception as e:
            logger.error(f"AList 登录异常: {str(e)}")
            return False

    def _update_token(self, token: str):
        """更新内部 Token 和 Headers"""
        self.token = token
        self.headers["Authorization"] = token

    def _save_token_cache(self, token: str):
        """将 Token 缓存到本地文件"""
        try:
            cache_data = {
                "token": token,
                "host": self.base_url
            }
            with open(TOKEN_CACHE_FILE, 'w', encoding='utf-8') as f:
                json.dump(cache_data, f)
        except Exception as e:
            logger.warning(f"保存 Token 缓存失败: {str(e)}")

    def _load_token_cache(self) -> str:
        """从缓存文件加载 Token"""
        try:
            if not os.path.exists(TOKEN_CACHE_FILE):
                return None
            with open(TOKEN_CACHE_FILE, 'r', encoding='utf-8') as f:
                cache_data = json.load(f)
            # 确保缓存的 host 匹配
            if cache_data.get("host") == self.base_url:
                return cache_data.get("token")
            return None
        except Exception:
            return None

    def check_token(self) -> bool:
        """
        使用 GET /api/me 验证当前 Token 是否有效

        Returns:
            True 有效 / False 无效
        """
        try:
            resp = requests.get(
                f"{self.base_url}/api/me",
                headers=self.headers,
                timeout=self.request_timeout
            )
            data = resp.json()
            return data.get("code") == 200
        except Exception:
            return False

    def ensure_authenticated(self) -> bool:
        """
        认证入口：优先从缓存加载 Token 并验证，失败则重新登录

        Returns:
            True 认证成功 / False 失败
        """
        with self._token_lock:
            # 尝试使用缓存 Token
            cached_token = self._load_token_cache()
            if cached_token:
                self._update_token(cached_token)
                if self.check_token():
                    logger.info("AList Token 缓存有效")
                    return True
                logger.info("AList Token 缓存已过期，重新登录")

            # 缓存无效，重新登录
            return self.login()

    def _refresh_token_if_needed(self, resp_data: dict) -> bool:
        """
        检查响应是否为 Token 过期，如果是则自动刷新

        Returns:
            True 表示 Token 已刷新，应重试请求
        """
        code = resp_data.get("code")
        message = str(resp_data.get("message", "")).lower()

        if code == 401 or "token" in message or "unauthorized" in message:
            logger.info("AList Token 已过期，正在刷新...")
            with self._token_lock:
                return self.login()
        return False

    # ==================== 目录操作 ====================

    def mkdir(self, remote_dir: str):
        """
        在 AList 服务器上创建单个目录

        Args:
            remote_dir: 远程目录路径，如 "/asmr/中文音声/35夏天"

        Returns:
            (True, None) 成功
            (True, "exists") 目录已存在
            (False, "错误信息") 失败
        """
        try:
            resp = requests.post(
                f"{self.base_url}/api/fs/mkdir",
                headers=self.headers,
                json={"path": remote_dir},
                timeout=self.request_timeout
            )
            data = resp.json()

            if data.get("code") == 200:
                return True, None

            # 目录已存在（某些 AList 版本返回 500 + "exist"）
            message = str(data.get("message", "")).lower()
            if "exist" in message:
                return True, "exists"

            # Token 过期，自动刷新后重试
            if self._refresh_token_if_needed(data):
                resp2 = requests.post(
                    f"{self.base_url}/api/fs/mkdir",
                    headers=self.headers,
                    json={"path": remote_dir},
                    timeout=self.request_timeout
                )
                data2 = resp2.json()
                if data2.get("code") == 200:
                    return True, None
                msg2 = str(data2.get("message", "")).lower()
                if "exist" in msg2:
                    return True, "exists"
                return False, data2.get("message", "未知错误")

            return False, data.get("message", "未知错误")

        except Exception as e:
            return False, str(e)

    def ensure_directory_exists(self, remote_path: str):
        """
        确保文件所在的完整目录路径存在（逐级创建）

        Args:
            remote_path: 文件的完整远程路径（含文件名）

        Returns:
            (True, None) 全部成功 / (False, "错误信息") 失败
        """
        # 提取目录部分
        dir_path = os.path.dirname(remote_path).replace("\\", "/")
        if not dir_path or dir_path == "/":
            return True, None

        # 逐级创建
        parts = dir_path.strip("/").split("/")
        current_path = ""
        for part in parts:
            current_path += "/" + part
            success, error = self.mkdir(current_path)
            if not success:
                return False, f"创建目录 {current_path} 失败: {error}"

        return True, None

    # ==================== 文件上传 ====================

    def upload_file(self, local_path: str, remote_path: str, as_task: bool = False) -> dict:
        """
        上传本地文件到 AList 服务器（流式上传）

        Args:
            local_path: 本地文件路径
            remote_path: 远程目标路径（含文件名）
            as_task: 是否作为后台任务上传

        Returns:
            AList API 原始响应 dict
        """
        if not os.path.exists(local_path):
            return {"code": -1, "message": f"本地文件不存在: {local_path}"}

        # 确保目标目录存在
        success, error = self.ensure_directory_exists(remote_path)
        if not success:
            return {"code": -1, "message": f"创建目录失败: {error}"}

        # 构建上传 Headers
        file_size = os.path.getsize(local_path)
        file_mtime = int(os.path.getmtime(local_path) * 1000)  # 毫秒级时间戳
        encoded_path = urllib.parse.quote(remote_path, safe="/")

        upload_headers = {
            "Authorization": self.token,
            "Content-Type": "application/octet-stream",
            "Content-Length": str(file_size),
            "File-Path": encoded_path,
            "As-Task": str(as_task).lower(),
            "Last-Modified": str(file_mtime)
        }

        try:
            # 使用 FileIterator 流式上传
            file_data = FileIterator(local_path)

            resp = requests.put(
                f"{self.base_url}/api/fs/put",
                headers=upload_headers,
                data=file_data,
                timeout=self.request_timeout * 10  # 上传超时更长
            )
            data = resp.json()

            # Token 过期，刷新后重试
            if self._refresh_token_if_needed(data):
                upload_headers["Authorization"] = self.token
                file_data2 = FileIterator(local_path)
                resp2 = requests.put(
                    f"{self.base_url}/api/fs/put",
                    headers=upload_headers,
                    data=file_data2,
                    timeout=self.request_timeout * 10
                )
                return resp2.json()

            return data

        except Exception as e:
            return {"code": -1, "message": str(e)}

    def upload_file_safe(self, local_path: str, remote_folder: str,
                         delete_source: bool = False, max_retries: int = 3):
        """
        安全上传文件（带重试和友好返回值）

        Args:
            local_path: 本地文件路径
            remote_folder: 远程文件夹路径
            delete_source: 上传成功后是否删除本地文件
            max_retries: 最大重试次数

        Returns:
            (True/False, message)
        """
        file_name = os.path.basename(local_path)
        remote_path = remote_folder.rstrip("/") + "/" + file_name

        last_error = None
        for attempt in range(max_retries):
            try:
                result = self.upload_file(local_path, remote_path)
                if result.get("code") == 200:
                    logger.info(f"AList 上传成功: {file_name}")

                    if delete_source:
                        try:
                            os.remove(local_path)
                            logger.info(f"已删除源文件: {local_path}")
                        except Exception as e:
                            logger.warning(f"删除源文件失败: {str(e)}")

                    return True, f"上传成功: {file_name}"
                else:
                    last_error = result.get("message", "未知错误")
                    logger.warning(f"AList 上传失败 (尝试 {attempt + 1}/{max_retries}): {last_error}")

            except Exception as e:
                last_error = str(e)
                logger.warning(f"AList 上传异常 (尝试 {attempt + 1}/{max_retries}): {last_error}")

            if attempt < max_retries - 1:
                time.sleep(2)

        error_msg = f"上传失败（已重试{max_retries}次）: {last_error}"
        logger.error(error_msg)
        return False, error_msg

    def create_directory(self, remote_path: str) -> bool:
        """
        创建远程目录（简化接口，兼容 WebDAV 上传器的调用风格）

        Args:
            remote_path: 远程目录路径

        Returns:
            是否成功
        """
        success, error = self.mkdir(remote_path)
        if not success:
            logger.error(f"AList 创建目录失败: {remote_path} - {error}")
        return success

    def upload_file_to_folder(self, local_path: str, remote_folder: str,
                              delete_source: bool = False, max_retries: int = 3):
        """
        上传文件到指定远程文件夹（兼容 WebDAVUploader.upload_file 接口）

        Args:
            local_path: 本地文件路径
            remote_folder: 远程文件夹路径（如 "/音频文件/书名"）
            delete_source: 上传成功后是否删除本地文件
            max_retries: 最大重试次数

        Returns:
            (True/False, message)
        """
        return self.upload_file_safe(local_path, remote_folder, delete_source, max_retries)

    # ==================== 状态与统计 ====================

    def test_connection(self):
        """
        测试 AList 连接

        Returns:
            (True/False, message)
        """
        try:
            if not self.base_url:
                return False, "AList 地址未配置"

            # 尝试登录
            if self.ensure_authenticated():
                return True, f"连接成功: {self.base_url}"
            else:
                return False, "登录失败，请检查用户名和密码"

        except requests.exceptions.ConnectionError:
            return False, f"无法连接到 AList 服务器: {self.base_url}"
        except Exception as e:
            return False, f"连接异常: {str(e)}"


# ==================== 全局实例与辅助函数 ====================

alist_uploader = AListClient()


def set_alist_credentials(host, username, password, use_https=False):
    """
    设置 AList 凭据并测试连接

    Returns:
        (True/False, message)
    """
    global alist_uploader
    alist_uploader = AListClient(
        host=host,
        username=username,
        password=password,
        use_https=use_https
    )
    return alist_uploader.test_connection()


def load_alist_config():
    """加载 AList 配置"""
    try:
        if os.path.exists(ALIST_CONFIG_FILE):
            with open(ALIST_CONFIG_FILE, 'r', encoding='utf-8') as f:
                return json.load(f)
    except Exception as e:
        logger.warning(f"加载 AList 配置失败: {e}")
    return {}


def save_alist_config(host, username, password, use_https=False, folder="/音频文件"):
    """保存 AList 配置到文件"""
    try:
        config = {
            "host": host,
            "username": username,
            "password": password,
            "use_https": use_https,
            "folder": folder
        }
        with open(ALIST_CONFIG_FILE, 'w', encoding='utf-8') as f:
            json.dump(config, f, ensure_ascii=False, indent=2)
        return True
    except Exception as e:
        logger.error(f"保存 AList 配置失败: {e}")
        return False


def init_alist_from_config():
    """从配置文件初始化 AList 客户端"""
    config = load_alist_config()
    if config.get("host") and config.get("username") and config.get("password"):
        success, msg = set_alist_credentials(
            host=config["host"],
            username=config["username"],
            password=config["password"],
            use_https=config.get("use_https", False)
        )
        if success:
            logger.info(f"AList 客户端已从配置文件初始化: {config['host']}")
        return success
    return False


def upload_to_alist(file_path, remote_folder="/音频文件", delete_source=False):
    """
    上传文件到 AList 服务器（全局辅助函数，对标 uc_cloud.upload_to_webdav）

    Args:
        file_path: 本地文件路径
        remote_folder: 远程文件夹路径
        delete_source: 上传成功后是否删除本地文件

    Returns:
        (True/False, message)
    """
    if not alist_uploader.token:
        if not alist_uploader.ensure_authenticated():
            return False, "AList 未认证，请先配置连接信息"
    return alist_uploader.upload_file_to_folder(file_path, remote_folder, delete_source)
