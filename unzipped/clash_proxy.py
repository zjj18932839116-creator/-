#!/usr/bin/env python3
"""
Clash 代理管理模块
通过 Clash RESTful API 实现节点自动切换，突破 Edge TTS 速率限制
"""

import requests
import random
import threading
import logging
import time
from typing import Optional, List, Dict
from dataclasses import dataclass

logger = logging.getLogger(__name__)


@dataclass
class ClashConfig:
    """Clash 配置"""
    proxy_host: str = "127.0.0.1"
    proxy_port: int = 7897
    api_host: str = "127.0.0.1"
    api_port: int = 9097
    secret: str = "123"

    @property
    def proxy_url(self) -> str:
        """代理地址"""
        return f"http://{self.proxy_host}:{self.proxy_port}"

    @property
    def api_url(self) -> str:
        """API 地址"""
        return f"http://{self.api_host}:{self.api_port}"


class ClashProxyManager:
    """
    Clash 代理管理器

    功能：
    - 获取所有可用代理节点
    - 自动切换节点（轮询/随机）
    - 节点延迟测试
    - 遇到错误时自动切换
    """

    def __init__(self, config: ClashConfig = None):
        """
        初始化 Clash 代理管理器

        Args:
            config: Clash 配置，默认使用 127.0.0.1:7897
        """
        self.config = config or ClashConfig()
        self.nodes: List[str] = []
        self.current_index = 0
        self.current_node: str = ""
        self.selector_name: str = ""  # 选择器组名称
        self.lock = threading.Lock()
        self.enabled = False
        self.strategy = "round_robin"  # round_robin 或 random

        # 统计
        self.switch_count = 0
        self.error_count = 0

    def _get_headers(self) -> Dict:
        """获取 API 请求头"""
        headers = {"Content-Type": "application/json"}
        if self.config.secret:
            headers["Authorization"] = f"Bearer {self.config.secret}"
        return headers

    def connect(self) -> bool:
        """
        连接 Clash API 并获取节点列表

        Returns:
            是否连接成功
        """
        try:
            # 测试 API 连接
            resp = requests.get(
                f"{self.config.api_url}/version",
                headers=self._get_headers(),
                timeout=5
            )

            if resp.status_code != 200:
                logger.error(f"Clash API 连接失败: HTTP {resp.status_code}")
                return False

            version_info = resp.json()
            logger.info(f"✓ 已连接 Clash {version_info.get('version', 'unknown')}")

            # 获取代理组
            return self._load_proxies()

        except requests.exceptions.ConnectionError:
            logger.error(f"无法连接 Clash API: {self.config.api_url}")
            logger.error("请确认 Clash 已启动且 external-controller 已配置")
            return False
        except Exception as e:
            logger.error(f"连接 Clash 失败: {str(e)}")
            return False

    def _load_proxies(self) -> bool:
        """加载代理节点列表"""
        try:
            resp = requests.get(
                f"{self.config.api_url}/proxies",
                headers=self._get_headers(),
                timeout=10
            )

            if resp.status_code != 200:
                logger.error(f"获取代理列表失败: HTTP {resp.status_code}")
                return False

            data = resp.json()
            proxies = data.get("proxies", {})

            # 查找可用的选择器组（通常是 GLOBAL 或 Proxy）
            selector_groups = []
            for name, info in proxies.items():
                if info.get("type") == "Selector":
                    selector_groups.append({
                        "name": name,
                        "all": info.get("all", []),
                        "now": info.get("now", "")
                    })

            if not selector_groups:
                logger.error("未找到可用的代理选择器组")
                return False

            # 优先使用 GLOBAL，其次是包含节点最多的组
            self.selector_name = "GLOBAL"
            for group in selector_groups:
                if group["name"] == "GLOBAL":
                    self.selector_name = "GLOBAL"
                    self.nodes = group["all"]
                    self.current_node = group["now"]
                    break
                elif group["name"] in ["Proxy", "节点选择", "🚀 节点选择"]:
                    self.selector_name = group["name"]
                    self.nodes = group["all"]
                    self.current_node = group["now"]
                    break
            else:
                # 使用节点最多的组
                best_group = max(selector_groups, key=lambda x: len(x["all"]))
                self.selector_name = best_group["name"]
                self.nodes = best_group["all"]
                self.current_node = best_group["now"]

            # 过滤掉特殊节点（DIRECT, REJECT 等）
            special_nodes = {"DIRECT", "REJECT", "GLOBAL", "PASS"}
            self.nodes = [n for n in self.nodes if n not in special_nodes and not n.startswith("♻️")]

            if not self.nodes:
                logger.error("没有可用的代理节点")
                return False

            self.enabled = True
            logger.info(f"✓ 已加载 {len(self.nodes)} 个节点，选择器: {self.selector_name}")
            logger.info(f"  当前节点: {self.current_node}")

            return True

        except Exception as e:
            logger.error(f"加载代理列表失败: {str(e)}")
            return False

    def switch_node(self, node_name: str = None) -> bool:
        """
        切换到指定节点

        Args:
            node_name: 节点名称，为空则自动选择下一个

        Returns:
            是否切换成功
        """
        if not self.enabled:
            return False

        with self.lock:
            if node_name is None:
                # 自动选择下一个节点
                if self.strategy == "random":
                    node_name = random.choice(self.nodes)
                else:
                    self.current_index = (self.current_index + 1) % len(self.nodes)
                    node_name = self.nodes[self.current_index]

            try:
                resp = requests.put(
                    f"{self.config.api_url}/proxies/{self.selector_name}",
                    headers=self._get_headers(),
                    json={"name": node_name},
                    timeout=5
                )

                if resp.status_code == 204 or resp.status_code == 200:
                    self.current_node = node_name
                    self.switch_count += 1
                    logger.info(f"✓ 已切换到节点: {node_name}")
                    return True
                else:
                    logger.error(f"切换节点失败: HTTP {resp.status_code}")
                    return False

            except Exception as e:
                logger.error(f"切换节点异常: {str(e)}")
                return False

    def switch_next(self) -> bool:
        """切换到下一个节点"""
        return self.switch_node()

    def get_proxy_url(self) -> str:
        """获取代理 URL"""
        return self.config.proxy_url

    def test_node_delay(self, node_name: str = None, url: str = "http://www.gstatic.com/generate_204") -> int:
        """
        测试节点延迟

        Args:
            node_name: 节点名称，为空则测试当前节点
            url: 测试 URL

        Returns:
            延迟（毫秒），-1 表示超时或失败
        """
        if not self.enabled:
            return -1

        node = node_name or self.current_node

        try:
            resp = requests.get(
                f"{self.config.api_url}/proxies/{node}/delay",
                headers=self._get_headers(),
                params={"url": url, "timeout": 5000},
                timeout=10
            )

            if resp.status_code == 200:
                data = resp.json()
                return data.get("delay", -1)
            else:
                return -1

        except Exception:
            return -1

    def mark_error(self):
        """标记当前节点出错，自动切换到下一个"""
        with self.lock:
            self.error_count += 1
            logger.warning(f"节点 {self.current_node} 出错，切换到下一个...")

        self.switch_next()

    def get_stats(self) -> Dict:
        """获取统计信息"""
        return {
            "enabled": self.enabled,
            "proxy_url": self.config.proxy_url,
            "api_url": self.config.api_url,
            "selector": self.selector_name,
            "current_node": self.current_node,
            "total_nodes": len(self.nodes),
            "nodes": self.nodes[:20],  # 只返回前20个
            "switch_count": self.switch_count,
            "error_count": self.error_count,
            "strategy": self.strategy
        }

    def set_strategy(self, strategy: str):
        """设置切换策略"""
        if strategy in ["round_robin", "random"]:
            self.strategy = strategy
            logger.info(f"切换策略已设置为: {strategy}")


# 全局 Clash 管理器实例
clash_manager: Optional[ClashProxyManager] = None


def init_clash_proxy(
    proxy_host: str = "127.0.0.1",
    proxy_port: int = 7897,
    api_host: str = "127.0.0.1",
    api_port: int = 9097,
    secret: str = ""
) -> Optional[ClashProxyManager]:
    """
    初始化全局 Clash 代理管理器

    Args:
        proxy_host: 代理主机
        proxy_port: 代理端口
        api_host: API 主机
        api_port: API 端口
        secret: API 密钥

    Returns:
        ClashProxyManager 实例或 None
    """
    global clash_manager

    config = ClashConfig(
        proxy_host=proxy_host,
        proxy_port=proxy_port,
        api_host=api_host,
        api_port=api_port,
        secret=secret
    )

    clash_manager = ClashProxyManager(config)

    if clash_manager.connect():
        return clash_manager
    else:
        clash_manager = None
        return None


def get_clash_manager() -> Optional[ClashProxyManager]:
    """获取全局 Clash 管理器实例"""
    return clash_manager
