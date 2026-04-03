#!/usr/bin/env python3
"""
Microsoft Edge TTS 核心模块
支持大文本切片、音频合并、错误处理、Clash节点切换
"""

import asyncio
import edge_tts
import os
import re
import time
import threading
import aiohttp
from pathlib import Path
from pydub import AudioSegment
from concurrent.futures import ThreadPoolExecutor, as_completed
import logging
from alist_cloud import alist_uploader, upload_to_alist
import gc
from audio_stats import update_stats_after_conversion
from clash_proxy import ClashProxyManager, get_clash_manager, init_clash_proxy

# 配置日志
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


class TextSplitter:
    """文本切片器（优化版，支持智能切分和并发处理）"""

    def __init__(self, max_chars=3000):
        """
        初始化文本切片器

        Args:
            max_chars: 每个切片的最大字符数
        """
        self.max_chars = max_chars

    def split_text(self, text):
        """
        按字符切分文本（智能优化，优先在句子边界切分）

        Args:
            text: 要切分的文本

        Returns:
            切分后的文本列表
        """
        if not text:
            return []

        # 如果文本长度小于等于最大字符数，直接返回
        if len(text) <= self.max_chars:
            return [text.strip()]

        chunks = []
        pos = 0
        while pos < len(text):
            # 取当前位置开始的 max_chars 个字符
            end = pos + self.max_chars
            chunk = text[pos:end]

            # 如果不是最后一块，尝试在句子结束符处切分
            if end < len(text):
                for sep in ['。', '！', '？', '；', '\n', '.', '!', '?', ';']:
                    last_sep = chunk.rfind(sep)
                    if last_sep > self.max_chars * 0.7:  # 至少使用70%的空间
                        chunk = chunk[:last_sep + 1]
                        break

            chunk_stripped = chunk.strip()
            if chunk_stripped:
                chunks.append(chunk_stripped)

            # 游标前进实际消费的字符数（用未 strip 的 chunk 长度）
            pos += len(chunk)

        return chunks

    def split_text_parallel(self, texts):
        """
        并发切分多个文本

        Args:
            texts: 文本列表

        Returns:
            切分后的文本列表（二维数组）
        """
        from concurrent.futures import ThreadPoolExecutor

        with ThreadPoolExecutor(max_workers=4) as executor:
            results = list(executor.map(self.split_text, texts))

        return results


class AudioMerger:
    """音频合并器（优化内存使用，支持两线程并行合并）"""

    @staticmethod
    def merge_audio_files(audio_files, output_file, batch_size=50, use_parallel=True):
        """
        合并多个音频文件（支持两线程并行分批处理以控制内存）

        Args:
            audio_files: 音频文件路径列表
            output_file: 输出文件路径
            batch_size: 每批处理的文件数量（默认50，支持两线程并行）
            use_parallel: 是否使用两线程并行合并（默认True）

        Returns:
            是否成功
        """
        try:
            if not audio_files:
                logger.error("没有音频文件可合并")
                return False

            # ⭐ 关键修复：使用自然排序确保音频文件按正确顺序合并
            audio_files = sorted(audio_files, key=natural_sort_key)
            logger.info(f"音频文件已按自然顺序排序: 共{len(audio_files)}个")

            if len(audio_files) == 1:
                # 只有一个文件，直接复制
                import shutil
                shutil.copy(audio_files[0], output_file)
                logger.info(f"✓ 单文件复制: {output_file}")
                return True

            # 分批合并音频文件
            logger.info(f"开始合并 {len(audio_files)} 个音频文件（每批{batch_size}个，{'两线程并行' if use_parallel else '单线程'}）...")

            # 如果文件数量较少，直接合并
            if len(audio_files) <= batch_size:
                combined = AudioSegment.empty()
                for i, audio_file in enumerate(audio_files, 1):
                    if not os.path.exists(audio_file):
                        logger.warning(f"文件不存在，跳过: {audio_file}")
                        continue

                    audio = AudioSegment.from_mp3(audio_file)
                    combined += audio
                    logger.debug(f"已合并 {i}/{len(audio_files)}: {os.path.basename(audio_file)}")

                    # 定期垃圾回收
                    if i % 10 == 0:
                        gc.collect()

                combined.export(output_file, format="mp3")
                logger.info(f"✓ 合并完成: {output_file}")

            else:
                # 大量文件，分批处理
                batch_count = (len(audio_files) + batch_size - 1) // batch_size

                # ⭐ 新功能：使用两线程并行合并
                if use_parallel and batch_count >= 2:
                    logger.info(f"使用两线程并行合并 {batch_count} 个批次")
                    temp_files = AudioMerger._parallel_merge_batches(audio_files, output_file, batch_size, batch_count)
                else:
                    logger.info(f"使用单线程顺序合并 {batch_count} 个批次")
                    temp_files = AudioMerger._sequential_merge_batches(audio_files, output_file, batch_size, batch_count)

                # 第二阶段：合并所有临时文件
                logger.info(f"最终合并 {len(temp_files)} 个临时文件...")
                final_combined = AudioSegment.empty()
                for temp_file in temp_files:
                    audio = AudioSegment.from_mp3(temp_file)
                    final_combined += audio
                    del audio
                    gc.collect()

                final_combined.export(output_file, format="mp3")

                # 清理临时文件
                for temp_file in temp_files:
                    try:
                        os.remove(temp_file)
                    except Exception as e:
                        logger.warning(f"删除临时文件失败: {str(e)}")

                logger.info(f"✓ 分批合并完成: {output_file}")

            # 强制垃圾回收
            gc.collect()

            return True

        except Exception as e:
            logger.error(f"✗ 合并音频失败: {str(e)}")
            return False

    @staticmethod
    def _merge_batch(audio_files, output_file, batch_idx, batch):
        """
        合并单个批次的音频文件（供线程调用）

        Args:
            audio_files: 完整音频文件列表
            output_file: 输出文件路径
            batch_idx: 批次索引
            batch: 当前批次的文件列表

        Returns:
            临时文件路径
        """
        try:
            logger.info(f"线程处理批次 {batch_idx + 1}: ({len(batch)} 个文件)")

            combined = AudioSegment.empty()
            for audio_file in batch:
                if os.path.exists(audio_file):
                    audio = AudioSegment.from_mp3(audio_file)
                    combined += audio

            # 保存临时合并文件
            temp_file = f"{output_file}.temp_{batch_idx}.mp3"
            combined.export(temp_file, format="mp3")

            # 释放内存
            del combined
            gc.collect()

            logger.info(f"✓ 批次 {batch_idx + 1} 合并完成")
            return temp_file

        except Exception as e:
            logger.error(f"✗ 批次 {batch_idx + 1} 合并失败: {str(e)}")
            return None

    @staticmethod
    def _parallel_merge_batches(audio_files, output_file, batch_size, batch_count):
        """
        使用两线程并行合并批次

        Args:
            audio_files: 音频文件列表
            output_file: 输出文件路径
            batch_size: 每批文件数
            batch_count: 批次总数

        Returns:
            临时文件列表
        """
        temp_files = []

        # 使用ThreadPoolExecutor进行两线程并行处理
        with ThreadPoolExecutor(max_workers=2) as executor:
            futures = []

            for batch_idx in range(batch_count):
                start_idx = batch_idx * batch_size
                end_idx = min((batch_idx + 1) * batch_size, len(audio_files))
                batch = audio_files[start_idx:end_idx]

                # 提交任务到线程池
                future = executor.submit(AudioMerger._merge_batch, audio_files, output_file, batch_idx, batch)
                futures.append((batch_idx, future))

            # 按批次顺序收集结果（保持顺序）
            futures.sort(key=lambda x: x[0])
            for batch_idx, future in futures:
                temp_file = future.result()
                if temp_file:
                    temp_files.append(temp_file)

        return temp_files

    @staticmethod
    def _sequential_merge_batches(audio_files, output_file, batch_size, batch_count):
        """
        使用单线程顺序合并批次

        Args:
            audio_files: 音频文件列表
            output_file: 输出文件路径
            batch_size: 每批文件数
            batch_count: 批次总数

        Returns:
            临时文件列表
        """
        temp_files = []

        for batch_idx in range(batch_count):
            start_idx = batch_idx * batch_size
            end_idx = min((batch_idx + 1) * batch_size, len(audio_files))
            batch = audio_files[start_idx:end_idx]

            temp_file = AudioMerger._merge_batch(audio_files, output_file, batch_idx, batch)
            if temp_file:
                temp_files.append(temp_file)

        return temp_files


class TTSConverter:
    """TTS转换器（带错误处理、线程自动调整、Clash支持）"""

    def __init__(self, voice="zh-CN-XiaoxiaoNeural", rate="+0%", volume="+0%",
                 max_workers=4, max_errors=5, pause_duration=180, min_workers=10,
                 use_clash=False, clash_proxy_port=7897, clash_api_port=9097, clash_secret=""):
        """
        初始化TTS转换器

        Args:
            voice: 语音选项
            rate: 语速调整
            volume: 音量调整
            max_workers: 最大线程数（单文件）
            max_errors: 最大错误次数（超过后暂停）
            pause_duration: 暂停时长（秒）
            min_workers: 最小线程数（默认10）
            use_clash: 是否使用 Clash 代理
            clash_proxy_port: Clash 代理端口（默认7897）
            clash_api_port: Clash API 端口（默认9097）
            clash_secret: Clash API 密钥
        """
        self.voice = voice
        self.rate = rate
        self.volume = volume
        self.max_workers = max_workers
        self.current_workers = max_workers
        self.min_workers = max(1, min_workers)  # 最小线程数，至少为1
        self.max_errors = max_errors
        self.pause_duration = pause_duration

        self.error_count = 0
        self.total_errors = 0
        self.success_count = 0
        self.lock = threading.Lock()

        self.text_splitter = TextSplitter(max_chars=3000)
        self.audio_merger = AudioMerger()

        # Clash 代理支持
        self.clash_manager = None
        self.use_clash = use_clash

        if use_clash:
            # 尝试使用全局 Clash 管理器
            self.clash_manager = get_clash_manager()
            if not self.clash_manager:
                # 初始化新的 Clash 管理器
                self.clash_manager = init_clash_proxy(
                    proxy_port=clash_proxy_port,
                    api_port=clash_api_port,
                    secret=clash_secret
                )
            if self.clash_manager and self.clash_manager.enabled:
                logger.info(f"✓ Clash 代理已启用，共 {len(self.clash_manager.nodes)} 个节点")
            else:
                logger.warning("Clash 连接失败，将使用直连")
                self.clash_manager = None

    async def convert_text_to_audio_async(self, text, output_file, proxy_url=None):
        """
        异步转换文本到音频（支持代理）

        Args:
            text: 要转换的文本
            output_file: 输出文件路径
            proxy_url: 代理URL（可选）

        Returns:
            是否成功
        """
        try:
            communicate = edge_tts.Communicate(text, self.voice, rate=self.rate, volume=self.volume)

            if proxy_url:
                # 使用代理
                connector = None
                proxy_param = None

                # 检查是否是SOCKS5代理
                if proxy_url.startswith('socks5://'):
                    try:
                        from aiohttp_socks import ProxyConnector
                        connector = ProxyConnector.from_url(proxy_url)
                    except ImportError:
                        logger.warning("SOCKS5代理需要安装 aiohttp-socks，回退到直连")
                        proxy_url = None
                else:
                    # HTTP/HTTPS 代理
                    proxy_param = proxy_url

                # 创建自定义session
                if connector:
                    async with aiohttp.ClientSession(connector=connector) as session:
                        # edge_tts 内部使用 aiohttp，我们需要 monkey patch
                        original_session = edge_tts.communicate.aiohttp.ClientSession
                        edge_tts.communicate.aiohttp.ClientSession = lambda **kwargs: session
                        try:
                            await communicate.save(output_file)
                        finally:
                            edge_tts.communicate.aiohttp.ClientSession = original_session
                elif proxy_param:
                    # 对于HTTP代理，使用环境变量方式
                    import os
                    old_http_proxy = os.environ.get('HTTP_PROXY')
                    old_https_proxy = os.environ.get('HTTPS_PROXY')
                    os.environ['HTTP_PROXY'] = proxy_param
                    os.environ['HTTPS_PROXY'] = proxy_param
                    try:
                        await communicate.save(output_file)
                    finally:
                        # 恢复环境变量
                        if old_http_proxy:
                            os.environ['HTTP_PROXY'] = old_http_proxy
                        else:
                            os.environ.pop('HTTP_PROXY', None)
                        if old_https_proxy:
                            os.environ['HTTPS_PROXY'] = old_https_proxy
                        else:
                            os.environ.pop('HTTPS_PROXY', None)
                else:
                    await communicate.save(output_file)
            else:
                await communicate.save(output_file)

            return True
        except Exception as e:
            logger.error(f"转换失败: {str(e)}")
            raise

    def convert_text_to_audio(self, text, output_file, retry=3):
        """
        转换文本到音频（带重试、Clash节点切换）

        Args:
            text: 要转换的文本
            output_file: 输出文件路径
            retry: 重试次数

        Returns:
            是否成功
        """
        current_proxy_url = None

        for attempt in range(retry):
            try:
                # 使用 Clash 代理
                if self.clash_manager and self.clash_manager.enabled:
                    current_proxy_url = self.clash_manager.get_proxy_url()
                    # 重试时切换节点
                    if attempt > 0:
                        self.clash_manager.switch_next()
                    logger.debug(f"使用 Clash 代理: {current_proxy_url}, 节点: {self.clash_manager.current_node}")

                loop = asyncio.new_event_loop()
                asyncio.set_event_loop(loop)
                result = loop.run_until_complete(
                    self.convert_text_to_audio_async(text, output_file, current_proxy_url)
                )
                loop.close()

                with self.lock:
                    self.success_count += 1
                    # 成功后重置错误计数
                    if self.error_count > 0:
                        self.error_count = max(0, self.error_count - 1)

                return True

            except Exception as e:
                logger.warning(f"尝试 {attempt + 1}/{retry} 失败: {str(e)}")

                # 标记失败，自动切换节点
                if self.clash_manager and self.clash_manager.enabled:
                    self.clash_manager.mark_error()

                if attempt < retry - 1:
                    time.sleep(1)  # 重试前等待1秒
                else:
                    # 所有重试都失败
                    with self.lock:
                        self.error_count += 1
                        self.total_errors += 1

                        # 检查是否需要减少线程数（但不能低于最小线程数）
                        if self.error_count >= 1 and self.current_workers > self.min_workers:
                            self.current_workers -= 1
                            logger.warning(f"⚠ 检测到错误，线程数减少到 {self.current_workers}（最小: {self.min_workers}）")
                        elif self.current_workers <= self.min_workers:
                            logger.info(f"线程数已达到最小值 {self.min_workers}，不再减少")

                        # 检查是否需要暂停
                        if self.error_count >= self.max_errors:
                            logger.warning(f"⚠ 错误次数达到 {self.max_errors}，暂停 {self.pause_duration} 秒...")
                            time.sleep(self.pause_duration)
                            self.error_count = 0  # 重置错误计数
                            logger.info("继续处理...")

                    return False

    def process_text_chunks(self, text, output_prefix, temp_dir, on_file_complete=None):
        """
        处理文本切片并转换为音频（优化版，支持实时回调和动态并发调整）

        Args:
            text: 原始文本
            output_prefix: 输出文件前缀
            temp_dir: 临时文件目录
            on_file_complete: 单个文件完成时的回调函数，参数为(file_path, index, total)

        Returns:
            音频文件列表
        """
        # 切分文本
        chunks = self.text_splitter.split_text(text)
        logger.info(f"文本已切分为 {len(chunks)} 个片段")

        # 创建临时目录
        os.makedirs(temp_dir, exist_ok=True)

        # 生成任务列表
        tasks = []
        audio_files = []

        for i, chunk in enumerate(chunks):
            output_file = os.path.join(temp_dir, f"{output_prefix}_part_{i:04d}.mp3")
            tasks.append((chunk, output_file, i))
            audio_files.append(output_file)

        # 多线程处理（动态调整线程数）
        logger.info(f"开始转换，使用 {self.current_workers} 个线程")

        # 创建线程池，支持动态线程数
        with ThreadPoolExecutor(max_workers=self.current_workers) as executor:
            futures = {executor.submit(self.convert_text_to_audio, chunk, output_file): (i, output_file)
                      for chunk, output_file, i in tasks}

            completed_count = 0
            for future in as_completed(futures):
                i, output_file = futures[future]
                try:
                    success = future.result()
                    if success:
                        completed_count += 1
                        logger.info(f"✓ 片段 {i + 1}/{len(chunks)} 完成 (进度: {completed_count}/{len(chunks)})")
                        # 调用回调函数，通知文件已完成
                        if on_file_complete and os.path.exists(output_file):
                            try:
                                # 在独立线程中执行回调，避免阻塞合成
                                on_file_complete(output_file, i, len(chunks))
                            except Exception as e:
                                logger.warning(f"回调函数执行失败: {str(e)}")
                    else:
                        logger.error(f"✗ 片段 {i + 1}/{len(chunks)} 失败")

                except Exception as e:
                    logger.error(f"✗ 片段 {i + 1}/{len(chunks)} 异常: {str(e)}")

        # 转换完成后进行垃圾回收
        gc.collect()

        # ⭐ 关键修复：返回前对音频文件进行自然排序
        audio_files = sorted(audio_files, key=natural_sort_key)
        logger.info(f"音频切片已按顺序排序，共{len(audio_files)}个文件")

        return audio_files

    def process_file(self, txt_file, output_dir="output", keep_temp=False, delete_temp=True, upload_to_uc_cloud=True, uc_folder="/音频文件", chunks_per_merge=50, upload_workers=20):
        """
        处理单个txt文件（完整流程：切片、转换、边转边上传）
        ⭐ 已取消合并功能，直接保留切片文件
        ⭐ 新增：边合成边上传功能，使用20个上传线程

        Args:
            txt_file: txt文件路径
            output_dir: 输出目录
            keep_temp: 已弃用（保持向下兼容）
            delete_temp: 已弃用（保持向下兼容）
            upload_to_uc_cloud: 是否上传到UC网盘
            uc_folder: UC网盘目标文件夹
            chunks_per_merge: 已弃用（保持向下兼容）
            upload_workers: 上传线程数（默认20）

        Returns:
            输出文件路径列表或None
        """
        try:
            # 读取文本
            with open(txt_file, 'r', encoding='utf-8') as f:
                text = f.read().strip()

            if not text:
                logger.warning(f"文件为空，跳过: {txt_file}")
                return None

            # 创建输出目录
            os.makedirs(output_dir, exist_ok=True)

            # 生成文件名（保留中文和特殊符号）
            base_name = Path(txt_file).stem

            # 创建以书名命名的文件夹，直接存放切片音频
            book_folder = os.path.join(output_dir, base_name)
            os.makedirs(book_folder, exist_ok=True)

            logger.info(f"\n{'='*60}")
            logger.info(f"处理文件: {txt_file}")
            logger.info(f"书名: {base_name}")
            logger.info(f"文本长度: {len(text)} 字符")
            logger.info(f"输出文件夹: {book_folder}")

            # ⭐ 新增：如果需要上传，初始化上传线程池和WebDAV客户端
            upload_executor = None
            upload_futures = []
            upload_stats = {'success': 0, 'fail': 0, 'total': 0}
            upload_lock = threading.Lock()
            remote_folder = None

            if upload_to_uc_cloud:
                try:
                    if alist_uploader.token or alist_uploader.ensure_authenticated():
                        # 创建上传线程池（20个线程）
                        upload_executor = ThreadPoolExecutor(max_workers=upload_workers)
                        logger.info(f"上传线程池已创建（{upload_workers}个线程）")

                        # 构建远程文件夹路径并创建
                        remote_folder = uc_folder.rstrip('/') + '/' + base_name
                        if alist_uploader.create_directory(remote_folder):
                            logger.info(f"远程目录已准备: {remote_folder}")
                        else:
                            logger.warning(f"创建远程目录失败，将在上传过程中重试")
                    else:
                        logger.warning("AList 客户端未认证，将在合成完成后批量上传")
                except Exception as e:
                    logger.warning(f"初始化上传环境失败: {str(e)}")

            # 定义上传回调函数
            def upload_callback(file_path, index, total):
                """当单个音频文件生成后立即上传"""
                if upload_executor and remote_folder:
                    with upload_lock:
                        upload_stats['total'] += 1

                    def do_upload():
                        try:
                            success, message = alist_uploader.upload_file_to_folder(file_path, remote_folder, delete_source=False)

                            with upload_lock:
                                if success:
                                    upload_stats['success'] += 1
                                    logger.info(f"⬆ 上传进度: {upload_stats['success']}/{upload_stats['total']}")
                                else:
                                    upload_stats['fail'] += 1
                                    logger.error(f"上传失败 [{index+1}/{total}]: {message}")

                            return success
                        except Exception as e:
                            with upload_lock:
                                upload_stats['fail'] += 1
                            logger.error(f"上传异常 [{index+1}/{total}]: {str(e)}")
                            return False

                    # 提交上传任务到线程池
                    future = upload_executor.submit(do_upload)
                    upload_futures.append(future)

            # ⭐ 处理文本切片并转换，边转换边上传
            logger.info(f"开始音频合成（边合成边上传）...")
            audio_files = self.process_text_chunks(
                text,
                base_name,
                book_folder,
                on_file_complete=upload_callback if upload_to_uc_cloud and upload_executor else None
            )

            if not audio_files:
                logger.error(f"✗ 没有生成音频文件")
                if upload_executor:
                    upload_executor.shutdown(wait=False)
                return None

            logger.info(f"✓ 共生成 {len(audio_files)} 个音频切片文件")

            # ⭐ 等待所有上传任务完成
            if upload_executor and upload_futures:
                logger.info(f"\n等待所有上传任务完成...")
                for future in as_completed(upload_futures):
                    try:
                        future.result()
                    except Exception as e:
                        logger.error(f"上传任务异常: {str(e)}")

                upload_executor.shutdown(wait=True)
                logger.info(f"✓ 上传完成: 成功{upload_stats['success']}个, 失败{upload_stats['fail']}个")

                # 如果全部上传成功，删除本地文件夹
                if upload_stats['fail'] == 0 and upload_stats['success'] > 0:
                    try:
                        import shutil
                        shutil.rmtree(book_folder)
                        logger.info(f"✓ 已删除本地文件夹: {book_folder}")
                    except Exception as e:
                        logger.warning(f"删除本地文件夹失败: {str(e)}")
                else:
                    logger.warning(f"部分文件上传失败，保留本地文件夹")

            # ⭐ 如果没有使用并行上传，回退到原有的批量上传方式
            elif upload_to_uc_cloud:
                try:
                    logger.info(f"\n开始批量上传文件夹到 AList...")
                    success = self.upload_folder_to_alist(book_folder, uc_folder, base_name)
                    if success:
                        logger.info(f"AList 上传成功")
                        # 上传成功后删除本地文件夹
                        import shutil
                        try:
                            shutil.rmtree(book_folder)
                            logger.info(f"已删除本地文件夹: {book_folder}")
                        except Exception as e:
                            logger.warning(f"删除本地文件夹失败: {str(e)}")
                    else:
                        logger.warning(f"AList 上传失败")
                except Exception as e:
                    logger.warning(f"AList 上传异常: {str(e)}")

            # ⭐ 在上传之后进行统计（使用远程文件或本地文件）
            try:
                # 如果本地文件夹还存在，就统计本地的；否则跳过统计
                if os.path.exists(book_folder):
                    stats_result = update_stats_after_conversion(
                        book_name=base_name,
                        folder_path=book_folder,
                        output_dir=output_dir
                    )
                else:
                    logger.info(f"本地文件夹已删除，跳过统计")
            except Exception as e:
                logger.warning(f"统计信息记录失败: {e}")

            logger.info(f"✓ 文件处理完成")
            logger.info(f"{'='*60}\n")
            return audio_files

        except Exception as e:
            logger.error(f"✗ 处理文件异常 {txt_file}: {str(e)}")
            # 确保清理上传线程池
            if 'upload_executor' in locals() and upload_executor:
                upload_executor.shutdown(wait=False)
            return None

    def upload_folder_to_alist(self, local_folder, remote_base_folder, folder_name):
        """
        上传整个文件夹到 AList

        Args:
            local_folder: 本地文件夹路径
            remote_base_folder: 远程基础文件夹
            folder_name: 文件夹名称

        Returns:
            是否成功
        """
        try:
            if not alist_uploader.token:
                if not alist_uploader.ensure_authenticated():
                    logger.warning("AList 客户端未认证，跳过上传")
                    return False

            # 构建远程文件夹路径
            remote_folder = remote_base_folder.rstrip('/') + '/' + folder_name

            # 创建远程文件夹
            if not alist_uploader.create_directory(remote_folder):
                logger.error(f"创建远程文件夹失败: {remote_folder}")
                return False

            # 上传文件夹中的所有文件
            success_count = 0
            fail_count = 0

            for filename in os.listdir(local_folder):
                filepath = os.path.join(local_folder, filename)
                if os.path.isfile(filepath):
                    success, message = alist_uploader.upload_file_to_folder(filepath, remote_folder, delete_source=False)
                    if success:
                        success_count += 1
                    else:
                        fail_count += 1
                        logger.error(f"上传失败: {filename} - {message}")

            logger.info(f"上传完成: 成功{success_count}个, 失败{fail_count}个")

            return fail_count == 0

        except Exception as e:
            logger.error(f"上传文件夹异常: {str(e)}")
            return False

    def batch_process_files(self, txt_files, output_dir="output", keep_temp=False, max_concurrent_files=5, max_total_threads=1000, delete_temp=True, upload_to_uc_cloud=True, uc_folder="/音频文件", chunks_per_merge=50, stop_flag_callback=None):
        """
        批量处理多个txt文件（支持并发文件数和总线程数限制）

        Args:
            txt_files: txt文件路径列表
            output_dir: 输出目录
            keep_temp: 是否保留临时文件
            max_concurrent_files: 最大同时处理的文件数
            max_total_threads: 最大总线程数
            delete_temp: 是否删除临时音频切片文件
            upload_to_uc_cloud: 是否上传到UC网盘
            uc_folder: UC网盘目标文件夹
            chunks_per_merge: 每多少个切片合并成一个文件（默认50）
            stop_flag_callback: 停止标志回调函数，返回True表示需要停止

        Returns:
            成功处理的文件数量和输出文件列表
        """
        logger.info(f"\n开始批量处理 {len(txt_files)} 个文件")
        logger.info(f"输出目录: {output_dir}")
        logger.info(f"最大并发文件数: {max_concurrent_files}")
        logger.info(f"最大总线程数: {max_total_threads}")
        logger.info(f"每个文件切片合并数: {chunks_per_merge}\n")

        output_files = []

        # 计算每个文件可以使用的线程数
        threads_per_file = min(self.max_workers, max_total_threads // max_concurrent_files)
        threads_per_file = max(self.min_workers, threads_per_file)  # 至少为最小线程数

        logger.info(f"每个文件使用线程数: {threads_per_file}\n")

        # 临时保存原始的max_workers
        original_max_workers = self.max_workers

        # 每个批次开始时重置线程数，不保留之前的减少
        self.max_workers = threads_per_file
        self.current_workers = threads_per_file

        # 分批处理文件（改为动态队列模式，始终保持设定的并发数）
        logger.info(f"\n开始动态队列处理，始终保持 {max_concurrent_files} 本书同时处理\n")

        # 使用固定大小的线程池，动态提交任务
        with ThreadPoolExecutor(max_workers=max_concurrent_files) as executor:
            # 提交初始批次的任务
            futures = {}
            file_index = 0

            # 先提交第一批任务（最多 max_concurrent_files 个）
            while file_index < len(txt_files) and len(futures) < max_concurrent_files:
                txt_file = txt_files[file_index]
                future = executor.submit(self.process_file, txt_file, output_dir, keep_temp, delete_temp, upload_to_uc_cloud, uc_folder, chunks_per_merge)
                futures[future] = txt_file
                logger.info(f"提交任务 [{file_index + 1}/{len(txt_files)}]: {os.path.basename(txt_file)}")
                file_index += 1

            # 动态处理：一个任务完成后立即提交下一个
            while futures:
                # 检查停止标志
                if stop_flag_callback and stop_flag_callback():
                    logger.warning("收到停止信号，取消剩余任务")
                    executor.shutdown(wait=False, cancel_futures=True)
                    break

                # 等待任意一个任务完成
                for future in as_completed(futures):
                    txt_file = futures[future]

                    try:
                        result = future.result()
                        if result:
                            # result 现在是文件列表而不是单个文件
                            if isinstance(result, list):
                                output_files.extend(result)
                            else:
                                output_files.append(result)
                            logger.info(f"✓ 完成: {os.path.basename(txt_file)}")
                        else:
                            logger.error(f"✗ 失败: {os.path.basename(txt_file)}")
                    except Exception as e:
                        logger.error(f"✗ 异常 {os.path.basename(txt_file)}: {str(e)}")

                    # 从futures中移除已完成的任务
                    del futures[future]

                    # 如果还有待处理的文件，立即提交下一个任务
                    if file_index < len(txt_files):
                        # 检查停止标志
                        if stop_flag_callback and stop_flag_callback():
                            logger.warning("收到停止信号，不再提交新任务")
                            break

                        next_file = txt_files[file_index]
                        new_future = executor.submit(self.process_file, next_file, output_dir, keep_temp, delete_temp, upload_to_uc_cloud, uc_folder, chunks_per_merge)
                        futures[new_future] = next_file
                        logger.info(f"提交任务 [{file_index + 1}/{len(txt_files)}]: {os.path.basename(next_file)}")
                        file_index += 1

                    logger.info(f"进行中: {len(futures)}/{max_concurrent_files}")

                    # 强制垃圾回收
                    gc.collect()

                    # 跳出 for 循环，重新开始等待下一个完成的任务
                    break

        # 恢复原始的max_workers和current_workers
        # 每个批次独立，不保留线程减少
        self.max_workers = original_max_workers
        self.current_workers = original_max_workers

        logger.info(f"批量处理完成，线程数已恢复为: {self.current_workers}")

        success_count = len(output_files)
        logger.info(f"\n{'='*60}")
        logger.info(f"批量处理完成")
        logger.info(f"成功: {success_count} 个文件")
        logger.info(f"总错误: {self.total_errors}")
        logger.info(f"{'='*60}\n")

        return success_count, output_files

    def get_stats(self):
        """获取统计信息（包含Clash状态）"""
        stats = {
            'success_count': self.success_count,
            'error_count': self.error_count,
            'total_errors': self.total_errors,
            'current_workers': self.current_workers,
            'max_workers': self.max_workers
        }

        # 添加 Clash 统计
        if self.clash_manager:
            stats['clash'] = self.clash_manager.get_stats()

        return stats


def natural_sort_key(text):
    """
    自然排序键函数，正确处理数字序列
    例如: file1.txt, file2.txt, file10.txt, file20.txt
    """
    import re
    return [int(c) if c.isdigit() else c.lower() for c in re.split(r'(\d+)', text)]


def scan_txt_files(directory):
    """
    扫描目录下的所有txt文件

    Args:
        directory: 目录路径

    Returns:
        txt文件路径列表（自然排序）
    """
    txt_files = []

    if os.path.isfile(directory) and directory.endswith('.txt'):
        return [directory]

    if os.path.isdir(directory):
        for root, dirs, files in os.walk(directory):
            for file in files:
                if file.endswith('.txt'):
                    txt_files.append(os.path.join(root, file))

    return sorted(txt_files, key=natural_sort_key)
