#!/usr/bin/env python3
"""
WebDAV网盘上传模块
支持使用WebDAV协议上传文件到各种支持WebDAV的网盘服务
"""

import os
import logging
from pathlib import Path
from webdav3.client import Client

logger = logging.getLogger(__name__)


class WebDAVUploader:
    """WebDAV网盘上传器"""

    def __init__(self, webdav_url="", username="", password=""):
        """
        初始化WebDAV上传器

        Args:
            webdav_url: WebDAV服务器URL
            username: 用户名
            password: 密码
        """
        self.webdav_url = webdav_url
        self.username = username
        self.password = password
        self.client = None

        if webdav_url and username and password:
            self._init_client()

    def _init_client(self):
        """初始化WebDAV客户端"""
        try:
            # 确保URL格式正确
            webdav_url = self.webdav_url.rstrip('/')

            # 对于123网盘，确保使用正确的WebDAV端点
            if '123pan.cn' in webdav_url and not webdav_url.endswith('/webdav'):
                if not '/webdav' in webdav_url:
                    webdav_url = webdav_url + '/webdav'

            logger.info(f"正在初始化WebDAV客户端: {webdav_url}")

            options = {
                'webdav_hostname': webdav_url,
                'webdav_login': self.username,
                'webdav_password': self.password,
                'webdav_timeout': 60,  # 增加超时时间到60秒
            }

            self.client = Client(options)
            self.webdav_url = webdav_url  # 更新URL
            logger.info("✓ WebDAV客户端初始化成功")

        except Exception as e:
            logger.error(f"初始化WebDAV客户端失败: {str(e)}")
            import traceback
            logger.error(f"详细错误:\n{traceback.format_exc()}")
            self.client = None

    def set_credentials(self, webdav_url, username, password):
        """
        设置WebDAV凭据

        Args:
            webdav_url: WebDAV服务器URL
            username: 用户名
            password: 密码
        """
        self.webdav_url = webdav_url
        self.username = username
        self.password = password
        self._init_client()

    def test_connection(self):
        """
        测试连接是否有效

        Returns:
            (是否成功, 消息)
        """
        try:
            if not self.webdav_url or not self.username or not self.password:
                return False, "WebDAV配置不完整"

            if not self.client:
                self._init_client()

            if not self.client:
                return False, "无法初始化WebDAV客户端"

            # 测试连接 - 尝试多种方法
            logger.info("正在测试WebDAV连接...")

            # 方法1: 检查根目录
            try:
                if self.client.check('/'):
                    logger.info("✓ WebDAV连接成功（根目录可访问）")
                    return True, "连接成功"
            except Exception as e1:
                logger.debug(f"方法1失败: {str(e1)}")

                # 方法2: 列出根目录
                try:
                    self.client.list('/')
                    logger.info("✓ WebDAV连接成功（可列出目录）")
                    return True, "连接成功"
                except Exception as e2:
                    logger.debug(f"方法2失败: {str(e2)}")

                    # 方法3: 获取信息
                    try:
                        self.client.info('/')
                        logger.info("✓ WebDAV连接成功（可获取信息）")
                        return True, "连接成功"
                    except Exception as e3:
                        error_msg = f"连接失败: {str(e3)}"
                        logger.error(error_msg)
                        return False, error_msg

        except Exception as e:
            error_msg = f"测试连接异常: {str(e)}"
            logger.error(error_msg)
            import traceback
            logger.error(f"详细错误:\n{traceback.format_exc()}")
            return False, error_msg

    def create_directory(self, remote_path):
        """
        创建远程目录（递归创建，支持多层目录）

        Args:
            remote_path: 远程目录路径

        Returns:
            是否成功
        """
        try:
            if not self.client:
                logger.error("WebDAV客户端未初始化")
                return False

            # WebDAV路径必须以/开头
            if not remote_path.startswith('/'):
                remote_path = '/' + remote_path

            # 规范化路径，移除末尾的斜杠
            remote_path = remote_path.rstrip('/')

            # 如果是根目录，直接返回成功
            if remote_path == '' or remote_path == '/':
                return True

            # 检查目录是否已存在（使用list而不是check，更兼容）
            def dir_exists(path):
                try:
                    # 尝试list目录，如果成功说明目录存在
                    self.client.list(path)
                    return True
                except:
                    return False

            if dir_exists(remote_path):
                logger.info(f"目录已存在: {remote_path}")
                return True

            # 递归创建父目录
            parent_path = os.path.dirname(remote_path)
            if parent_path and parent_path != '/' and parent_path != remote_path:
                if not self.create_directory(parent_path):
                    logger.error(f"创建父目录失败: {parent_path}")
                    return False

            # 创建当前目录
            try:
                logger.info(f"正在创建目录: {remote_path}")
                self.client.mkdir(remote_path)
                logger.info(f"✓ 创建目录成功: {remote_path}")
                return True
            except Exception as e:
                error_msg = str(e)
                # 再次检查是否已存在（可能在并发情况下已被创建）
                if dir_exists(remote_path):
                    logger.info(f"目录已存在(并发创建): {remote_path}")
                    return True

                # 某些WebDAV服务器在目录已存在时也会报错，检查是否包含"exists"关键字
                if 'exists' in error_msg.lower() or 'already' in error_msg.lower():
                    logger.info(f"目录已存在(服务器返回存在错误): {remote_path}")
                    return True

                logger.error(f"创建目录失败: {remote_path} - {error_msg}")
                return False

        except Exception as e:
            logger.error(f"创建目录异常: {remote_path} - {str(e)}")
            import traceback
            logger.error(f"详细错误:\n{traceback.format_exc()}")
            return False

    def upload_file(self, file_path, remote_folder="/音频文件", delete_source=False, max_retries=3):
        """
        上传文件到WebDAV服务器（支持重试）

        Args:
            file_path: 本地文件路径
            remote_folder: 远程文件夹路径
            delete_source: 是否在上传成功后删除源文件
            max_retries: 最大重试次数

        Returns:
            (是否成功, 消息)
        """
        try:
            if not os.path.exists(file_path):
                error_msg = f"文件不存在: {file_path}"
                logger.error(error_msg)
                return False, error_msg

            if not self.client:
                error_msg = "WebDAV客户端未初始化"
                logger.error(error_msg)
                return False, error_msg

            # 获取文件信息
            file_name = os.path.basename(file_path)
            file_size = os.path.getsize(file_path)
            file_size_mb = file_size / (1024 * 1024)

            logger.info(f"准备上传文件: {file_name} ({file_size_mb:.2f} MB)")

            # 确保远程目录存在
            if not remote_folder.startswith('/'):
                remote_folder = '/' + remote_folder

            # 规范化路径
            remote_folder = remote_folder.rstrip('/')

            # 创建远程目录
            logger.info(f"确保远程目录存在: {remote_folder}")
            if not self.create_directory(remote_folder):
                error_msg = f"无法创建远程目录: {remote_folder}"
                logger.error(error_msg)
                return False, error_msg

            # 构建远程文件路径
            remote_file_path = remote_folder + '/' + file_name
            logger.info(f"目标路径: {remote_file_path}")

            # 尝试上传（支持重试）
            last_error = None
            for attempt in range(max_retries):
                try:
                    logger.info(f"开始上传 (尝试 {attempt + 1}/{max_retries})...")
                    self.client.upload_sync(remote_path=remote_file_path, local_path=file_path)
                    logger.info(f"✓ 上传成功: {file_name}")

                    # 验证上传是否成功
                    try:
                        # 使用list检查父目录，看文件是否存在
                        parent_dir = os.path.dirname(remote_file_path)
                        if parent_dir:
                            files = self.client.list(parent_dir)
                            file_basename = os.path.basename(remote_file_path)
                            if file_basename in files:
                                logger.info(f"✓ 文件验证成功: {remote_file_path}")
                            else:
                                logger.warning(f"⚠ 文件验证失败，但上传命令成功")
                    except Exception as e:
                        logger.warning(f"⚠ 无法验证文件: {str(e)}")

                    # 如果设置了删除源文件
                    if delete_source:
                        try:
                            os.remove(file_path)
                            logger.info(f"✓ 已删除源文件: {file_path}")
                        except Exception as e:
                            logger.warning(f"删除源文件失败: {str(e)}")

                    return True, f"上传成功: {file_name}"

                except Exception as e:
                    last_error = str(e)
                    logger.warning(f"上传失败 (尝试 {attempt + 1}/{max_retries}): {last_error}")
                    if attempt < max_retries - 1:
                        import time
                        time.sleep(2)  # 重试前等待2秒
                    continue

            # 所有重试都失败
            error_msg = f"上传失败（已重试{max_retries}次）: {last_error}"
            logger.error(error_msg)
            return False, error_msg

        except Exception as e:
            error_msg = f"上传文件异常: {str(e)}"
            logger.error(error_msg)
            import traceback
            logger.error(f"详细错误:\n{traceback.format_exc()}")
            return False, error_msg

    def batch_upload(self, file_paths, remote_folder="/音频文件", delete_source=False):
        """
        批量上传文件

        Args:
            file_paths: 文件路径列表
            remote_folder: 远程文件夹路径
            delete_source: 是否在上传成功后删除源文件

        Returns:
            (成功数量, 失败数量, 结果列表)
        """
        results = []
        success_count = 0
        fail_count = 0

        for file_path in file_paths:
            success, message = self.upload_file(file_path, remote_folder, delete_source)

            results.append({
                'file': os.path.basename(file_path),
                'success': success,
                'message': message
            })

            if success:
                success_count += 1
            else:
                fail_count += 1

        return success_count, fail_count, results


# 全局上传器实例
uploader = WebDAVUploader()


def set_webdav_credentials(webdav_url, username, password):
    """设置WebDAV凭据"""
    uploader.set_credentials(webdav_url, username, password)
    return uploader.test_connection()


def upload_to_webdav(file_path, remote_folder="/音频文件", delete_source=False):
    """
    上传文件到WebDAV服务器

    Args:
        file_path: 文件路径
        remote_folder: 目标文件夹
        delete_source: 是否删除源文件

    Returns:
        (是否成功, 消息)
    """
    return uploader.upload_file(file_path, remote_folder, delete_source)
