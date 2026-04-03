#!/usr/bin/env python3
"""
Microsoft Edge TTS Web界面
支持文件上传、路径扫描、批量转换、Clash节点切换
"""

from flask import Flask, render_template, request, jsonify, send_file, send_from_directory
from werkzeug.utils import secure_filename
import os
import json
import threading
import uuid
from datetime import datetime
from tts_core import TTSConverter, scan_txt_files
from alist_cloud import (
    alist_uploader, set_alist_credentials, load_alist_config,
    save_alist_config, init_alist_from_config
)
from clash_proxy import init_clash_proxy, get_clash_manager, ClashProxyManager
import asyncio
import edge_tts
from audio_stats import load_cumulative_stats
import logging

logger = logging.getLogger(__name__)

app = Flask(__name__)
app.config['MAX_CONTENT_LENGTH'] = 1000 * 1024 * 1024  # 1000MB（支持大量文件上传）
app.config['UPLOAD_FOLDER'] = 'uploads'
app.config['OUTPUT_FOLDER'] = 'outputs'

# 确保目录存在
os.makedirs(app.config['UPLOAD_FOLDER'], exist_ok=True)
os.makedirs(app.config['OUTPUT_FOLDER'], exist_ok=True)

# 任务管理
tasks = {}
tasks_lock = threading.Lock()


class Task:
    """任务类"""

    def __init__(self, task_id, task_type, files, settings):
        self.task_id = task_id
        self.task_type = task_type
        self.files = files
        self.settings = settings
        self.status = 'pending'  # pending, processing, completed, error, stopped
        self.progress = 0
        self.current_file = ''
        self.total_files = len(files)
        self.completed_files = 0
        self.output_files = []
        self.error_message = ''
        self.stats = {}
        self.created_at = datetime.now()
        self.converter = None
        self.stop_flag = False  # 停止标志     

    def to_dict(self):
        return {
            'task_id': self.task_id,
            'task_type': self.task_type,
            'status': self.status,
            'progress': self.progress,
            'current_file': self.current_file,
            'total_files': self.total_files,
            'completed_files': self.completed_files,
            'output_files': self.output_files,
            'error_message': self.error_message,
            'stats': self.stats,
            'created_at': self.created_at.strftime('%Y-%m-%d %H:%M:%S')
        }


def process_task(task):
    """处理任务的后台线程函数"""
    try:
        task.status = 'processing'

        # 获取 Clash 配置
        use_clash = task.settings.get('use_clash', False)
        clash_proxy_port = task.settings.get('clash_proxy_port', 7897)
        clash_api_port = task.settings.get('clash_api_port', 9097)
        clash_secret = task.settings.get('clash_secret', '')

        # 创建转换器（支持Clash）
        task.converter = TTSConverter(
            voice=task.settings.get('voice', 'zh-CN-XiaoxiaoNeural'),
            rate=task.settings.get('rate', '+0%'),
            volume=task.settings.get('volume', '+0%'),
            max_workers=task.settings.get('threads', 4),
            max_errors=5,
            pause_duration=180,
            min_workers=10,  # 最小线程数为10
            use_clash=use_clash,
            clash_proxy_port=clash_proxy_port,
            clash_api_port=clash_api_port,
            clash_secret=clash_secret
        )

        # 使用批量处理方法（支持并发控制）
        max_concurrent_files = task.settings.get('max_concurrent_files', 5)
        max_total_threads = task.settings.get('max_total_threads', 1000)

        # 自定义进度更新回调（通过定期检查converter的统计信息）
        import time
        import threading

        def update_progress():
            """后台线程更新进度"""
            while task.status == 'processing' and not task.stop_flag:
                stats = task.converter.get_stats()
                # 简单估算进度
                if task.total_files > 0:
                    task.progress = int((len(task.output_files) / task.total_files) * 100)
                time.sleep(0.5)

        # 启动进度更新线程
        progress_thread = threading.Thread(target=update_progress, daemon=True)
        progress_thread.start()

        # 获取UC网盘配置
        delete_temp = task.settings.get('delete_temp', True)
        upload_to_uc = task.settings.get('upload_to_uc', False)
        uc_folder = task.settings.get('uc_folder', '/音频文件')

        # 批量处理文件
        success_count, output_files = task.converter.batch_process_files(
            txt_files=task.files,
            output_dir=app.config['OUTPUT_FOLDER'],
            keep_temp=False,
            max_concurrent_files=max_concurrent_files,
            max_total_threads=max_total_threads,
            delete_temp=delete_temp,
            upload_to_uc_cloud=upload_to_uc,
            uc_folder=uc_folder,
            chunks_per_merge=task.settings.get('chunks_per_merge', 50),
            stop_flag_callback=lambda: task.stop_flag
        )

        task.output_files = output_files

        # 将路径转换为相对于 OUTPUT_FOLDER 的路径（供前端拼接URL）
        output_base = os.path.abspath(app.config['OUTPUT_FOLDER'])
        relative_files = []
        for f in output_files:
            abs_f = os.path.abspath(f)
            if abs_f.startswith(output_base):
                rel = os.path.relpath(abs_f, output_base).replace('\\', '/')
                relative_files.append(rel)
            else:
                relative_files.append(os.path.basename(f))
        task.output_files = relative_files
        task.completed_files = success_count

        # 获取统计信息
        task.stats = task.converter.get_stats()

        # ⭐ 读取累计统计信息
        try:
            cumulative_file = os.path.join(app.config['OUTPUT_FOLDER'], "累计统计.json")
            cumulative_stats = load_cumulative_stats(cumulative_file)
            task.stats['cumulative'] = cumulative_stats
        except Exception as e:
            logger.warning(f"读取累计统计失败: {e}")

        # 完成
        if task.stop_flag:
            task.status = 'stopped'
            task.error_message = '用户停止转换'
        else:
            task.status = 'completed'
            task.progress = 100

    except Exception as e:
        task.status = 'error'
        task.error_message = str(e)


@app.route('/')
def index():
    """首页"""
    return render_template('index.html')


@app.route('/api/voices', methods=['GET'])
def get_voices():
    """获取可用语音列表"""
    try:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        voices = loop.run_until_complete(edge_tts.list_voices())
        loop.close()

        # 按语言分组
        voices_by_lang = {}
        for voice in voices:
            lang = voice['Locale']
            if lang not in voices_by_lang:
                voices_by_lang[lang] = []
            voices_by_lang[lang].append({
                'name': voice['ShortName'],
                'display_name': voice['FriendlyName'],
                'gender': voice.get('Gender', 'Unknown')
            })

        return jsonify({'success': True, 'voices': voices_by_lang})

    except Exception as e:
        return jsonify({'success': False, 'error': str(e)})


@app.route('/api/upload', methods=['POST'])
def upload_files():
    """上传文件"""
    try:
        if 'files[]' not in request.files:
            return jsonify({'success': False, 'error': '没有文件'})

        files = request.files.getlist('files[]')
        uploaded_files = []

        for file in files:
            if file and file.filename.endswith('.txt'):
                # 保留原始文件名（包括中文和特殊符号）
                filename = file.filename
                # 只移除路径分隔符和其他危险字符
                filename = filename.replace('/', '_').replace('\\', '_').replace('..', '_')
                # ⭐ 修改：不添加UUID前缀，直接使用原始文件名
                # 如果文件已存在，先删除旧文件
                filepath = os.path.join(app.config['UPLOAD_FOLDER'], filename)
                if os.path.exists(filepath):
                    os.remove(filepath)
                file.save(filepath)
                uploaded_files.append(filepath)

        return jsonify({'success': True, 'files': uploaded_files, 'count': len(uploaded_files)})

    except Exception as e:
        return jsonify({'success': False, 'error': str(e)})


@app.route('/api/scan', methods=['POST'])
def scan_directory():
    """扫描目录"""
    try:
        data = request.get_json()
        directory = data.get('directory', '')

        if not directory:
            return jsonify({'success': False, 'error': '请提供目录路径'})

        if not os.path.exists(directory):
            return jsonify({'success': False, 'error': '目录不存在'})

        # 扫描txt文件
        txt_files = scan_txt_files(directory)

        return jsonify({'success': True, 'files': txt_files, 'count': len(txt_files)})

    except Exception as e:
        return jsonify({'success': False, 'error': str(e)})


@app.route('/api/convert', methods=['POST'])
def convert():
    """开始转换任务"""
    try:
        data = request.get_json()

        files = data.get('files', [])
        if not files:
            return jsonify({'success': False, 'error': '没有文件可处理'})

        # 创建任务
        task_id = str(uuid.uuid4())
        task = Task(
            task_id=task_id,
            task_type=data.get('type', 'upload'),
            files=files,
            settings={
                'voice': data.get('voice', 'zh-CN-XiaoxiaoNeural'),
                'rate': data.get('rate', '+0%'),
                'volume': data.get('volume', '+0%'),
                'threads': int(data.get('threads', 4)),
                'max_concurrent_files': int(data.get('max_concurrent_files', 5)),
                'max_total_threads': int(data.get('max_total_threads', 1000)),
                'delete_temp': data.get('delete_temp', True),
                'upload_to_uc': data.get('upload_to_uc', False),
                'uc_folder': data.get('uc_folder', '/音频文件'),
                'chunks_per_merge': int(data.get('chunks_per_merge', 50)),
                # Clash 配置
                'use_clash': data.get('use_clash', False),
                'clash_proxy_port': int(data.get('clash_proxy_port', 7897)),
                'clash_api_port': int(data.get('clash_api_port', 9097)),
                'clash_secret': data.get('clash_secret', '')
            }
        )

        with tasks_lock:
            tasks[task_id] = task

        # 启动后台线程处理
        thread = threading.Thread(target=process_task, args=(task,))
        thread.daemon = True
        thread.start()

        return jsonify({'success': True, 'task_id': task_id})

    except Exception as e:
        return jsonify({'success': False, 'error': str(e)})


@app.route('/api/task/<task_id>', methods=['GET'])
def get_task_status(task_id):
    """获取任务状态"""
    try:
        with tasks_lock:
            task = tasks.get(task_id)

        if not task:
            return jsonify({'success': False, 'error': '任务不存在'})

        return jsonify({'success': True, 'task': task.to_dict()})

    except Exception as e:
        return jsonify({'success': False, 'error': str(e)})


@app.route('/api/task/<task_id>/stop', methods=['POST'])
def stop_task(task_id):
    """停止任务"""
    try:
        with tasks_lock:
            task = tasks.get(task_id)

        if not task:
            return jsonify({'success': False, 'error': '任务不存在'})

        if task.status not in ['pending', 'processing']:
            return jsonify({'success': False, 'error': '任务已经完成或停止'})

        # 设置停止标志
        task.stop_flag = True
        logger.info(f"任务 {task_id} 已请求停止")

        return jsonify({'success': True, 'message': '已发送停止信号'})

    except Exception as e:
        return jsonify({'success': False, 'error': str(e)})


@app.route('/api/tasks', methods=['GET'])
def get_all_tasks():
    """获取所有任务"""
    try:
        with tasks_lock:
            all_tasks = [task.to_dict() for task in tasks.values()]

        # 按创建时间排序
        all_tasks.sort(key=lambda x: x['created_at'], reverse=True)

        return jsonify({'success': True, 'tasks': all_tasks})

    except Exception as e:
        return jsonify({'success': False, 'error': str(e)})


@app.route('/api/download/<path:filename>', methods=['GET'])
def download_file(filename):
    """下载文件"""
    try:
        # 安全检查
        safe_path = os.path.abspath(os.path.join(app.config['OUTPUT_FOLDER'], filename))
        if not safe_path.startswith(os.path.abspath(app.config['OUTPUT_FOLDER'])):
            return jsonify({'success': False, 'error': '非法路径'})

        if not os.path.exists(safe_path):
            return jsonify({'success': False, 'error': '文件不存在'})

        return send_file(safe_path, as_attachment=True)

    except Exception as e:
        return jsonify({'success': False, 'error': str(e)})


@app.route('/outputs/<path:filename>')
def serve_output(filename):
    """提供输出文件"""
    return send_from_directory(app.config['OUTPUT_FOLDER'], filename)


@app.route('/api/clean', methods=['POST'])
def clean_old_files():
    """清理旧文件"""
    try:
        # 清理上传文件夹（保留最近1小时的文件）
        import time
        import shutil
        current_time = time.time()
        removed_count = 0

        for folder in [app.config['UPLOAD_FOLDER'], app.config['OUTPUT_FOLDER']]:
            for filename in os.listdir(folder):
                filepath = os.path.join(folder, filename)
                file_age = current_time - os.path.getmtime(filepath)
                if file_age > 3600:  # 1小时
                    if os.path.isfile(filepath):
                        os.remove(filepath)
                        removed_count += 1
                    elif os.path.isdir(filepath):
                        shutil.rmtree(filepath)
                        removed_count += 1

        return jsonify({'success': True, 'removed': removed_count})

    except Exception as e:
        return jsonify({'success': False, 'error': str(e)})


@app.route('/api/alist/test', methods=['POST'])
def test_alist_connection():
    """测试 AList 连接"""
    try:
        data = request.get_json()
        host = data.get('host', '')
        username = data.get('username', '')
        password = data.get('password', '')
        use_https = data.get('use_https', False)

        if not host or not username or not password:
            return jsonify({'success': False, 'error': 'AList 配置不完整'})

        # 测试连接
        success, message = set_alist_credentials(host, username, password, use_https)

        return jsonify({'success': success, 'message': message})

    except Exception as e:
        return jsonify({'success': False, 'error': str(e)})


@app.route('/api/alist/config', methods=['POST'])
def save_alist_config_api():
    """保存 AList 配置"""
    try:
        data = request.get_json()
        host = data.get('host', '')
        username = data.get('username', '')
        password = data.get('password', '')
        use_https = data.get('use_https', False)
        folder = data.get('folder', '/音频文件')

        # 保存配置
        if host and username and password:
            success, message = set_alist_credentials(host, username, password, use_https)
            if success:
                # 保存到配置文件
                save_alist_config(host, username, password, use_https, folder)
                return jsonify({'success': True, 'message': '配置已保存'})
            else:
                return jsonify({'success': False, 'error': message})
        else:
            return jsonify({'success': False, 'error': 'AList 配置不完整'})

    except Exception as e:
        return jsonify({'success': False, 'error': str(e)})


@app.route('/api/alist/config', methods=['GET'])
def get_alist_config_api():
    """获取 AList 配置"""
    try:
        config = load_alist_config()
        if config:
            # 不返回完整密码，只返回部分
            password = config.get('password', '')
            if password and len(password) > 6:
                config['password'] = password[:3] + '...' + password[-3:]
            return jsonify({'success': True, 'config': config})
        else:
            return jsonify({'success': True, 'config': {
                'host': '',
                'username': '',
                'password': '',
                'use_https': False,
                'folder': '/音频文件'
            }})

    except Exception as e:
        return jsonify({'success': False, 'error': str(e)})


@app.route('/api/stats', methods=['GET'])
def get_cumulative_stats():
    """获取累计统计信息"""
    try:
        cumulative_file = os.path.join(app.config['OUTPUT_FOLDER'], "累计统计.json")
        stats = load_cumulative_stats(cumulative_file)
        return jsonify({'success': True, 'stats': stats})

    except Exception as e:
        return jsonify({'success': False, 'error': str(e)})


@app.route('/api/stats/table', methods=['GET'])
def get_stats_table():
    """获取统计表格路径"""
    try:
        stats_file = os.path.join(app.config['OUTPUT_FOLDER'], "音频统计表.xlsx")
        if os.path.exists(stats_file):
            return jsonify({'success': True, 'file': stats_file, 'exists': True})
        else:
            return jsonify({'success': True, 'file': stats_file, 'exists': False})

    except Exception as e:
        return jsonify({'success': False, 'error': str(e)})


# ==================== Clash 代理管理 API ====================

@app.route('/api/clash/connect', methods=['POST'])
def connect_clash():
    """连接 Clash API"""
    try:
        data = request.get_json()
        proxy_port = int(data.get('proxy_port', 7897))
        api_port = int(data.get('api_port', 9097))
        secret = data.get('secret', '')

        manager = init_clash_proxy(
            proxy_port=proxy_port,
            api_port=api_port,
            secret=secret
        )

        if manager and manager.enabled:
            return jsonify({
                'success': True,
                'message': f'已连接 Clash，共 {len(manager.nodes)} 个节点',
                'stats': manager.get_stats()
            })
        else:
            return jsonify({
                'success': False,
                'error': '连接 Clash 失败，请检查 Clash 是否运行且 external-controller 已配置'
            })

    except Exception as e:
        return jsonify({'success': False, 'error': str(e)})


@app.route('/api/clash/status', methods=['GET'])
def get_clash_status():
    """获取 Clash 状态"""
    try:
        manager = get_clash_manager()
        if manager:
            return jsonify({
                'success': True,
                'stats': manager.get_stats()
            })
        else:
            return jsonify({
                'success': True,
                'stats': {'enabled': False, 'message': 'Clash 未连接'}
            })

    except Exception as e:
        return jsonify({'success': False, 'error': str(e)})


@app.route('/api/clash/switch', methods=['POST'])
def switch_clash_node():
    """切换 Clash 节点"""
    try:
        data = request.get_json()
        node_name = data.get('node', None)

        manager = get_clash_manager()
        if not manager or not manager.enabled:
            return jsonify({'success': False, 'error': 'Clash 未连接'})

        if node_name:
            success = manager.switch_node(node_name)
        else:
            success = manager.switch_next()

        if success:
            return jsonify({
                'success': True,
                'message': f'已切换到节点: {manager.current_node}',
                'current_node': manager.current_node
            })
        else:
            return jsonify({'success': False, 'error': '切换节点失败'})

    except Exception as e:
        return jsonify({'success': False, 'error': str(e)})


@app.route('/api/clash/nodes', methods=['GET'])
def get_clash_nodes():
    """获取 Clash 节点列表"""
    try:
        manager = get_clash_manager()
        if not manager or not manager.enabled:
            return jsonify({'success': False, 'error': 'Clash 未连接'})

        return jsonify({
            'success': True,
            'nodes': manager.nodes,
            'current': manager.current_node,
            'selector': manager.selector_name
        })

    except Exception as e:
        return jsonify({'success': False, 'error': str(e)})


@app.route('/api/clash/delay', methods=['POST'])
def test_clash_node_delay():
    """测试节点延迟"""
    try:
        data = request.get_json()
        node_name = data.get('node', None)

        manager = get_clash_manager()
        if not manager or not manager.enabled:
            return jsonify({'success': False, 'error': 'Clash 未连接'})

        delay = manager.test_node_delay(node_name)

        if delay >= 0:
            return jsonify({
                'success': True,
                'node': node_name or manager.current_node,
                'delay': delay
            })
        else:
            return jsonify({
                'success': False,
                'error': '节点超时或不可用'
            })

    except Exception as e:
        return jsonify({'success': False, 'error': str(e)})


@app.route('/api/clash/strategy', methods=['POST'])
def set_clash_strategy():
    """设置 Clash 切换策略"""
    try:
        data = request.get_json()
        strategy = data.get('strategy', 'round_robin')

        manager = get_clash_manager()
        if not manager or not manager.enabled:
            return jsonify({'success': False, 'error': 'Clash 未连接'})

        if strategy not in ['round_robin', 'random']:
            return jsonify({'success': False, 'error': '无效的策略，可选: round_robin, random'})

        manager.set_strategy(strategy)

        return jsonify({
            'success': True,
            'message': f'切换策略已设置为: {strategy}'
        })

    except Exception as e:
        return jsonify({'success': False, 'error': str(e)})


if __name__ == '__main__':
    import sys

    # 默认端口
    port = 5000

    # 从命令行参数获取端口
    if len(sys.argv) > 1:
        try:
            port = int(sys.argv[1])
        except ValueError:
            print(f"无效的端口号: {sys.argv[1]}, 使用默认端口 5000")

    # 启动时自动加载 AList 配置
    init_alist_from_config()

    print(f"\n{'='*60}")
    print(f"Microsoft Edge TTS Web 服务")
    print(f"{'='*60}")
    print(f"访问地址: http://localhost:{port}")
    print(f"上传目录: {os.path.abspath(app.config['UPLOAD_FOLDER'])}")
    print(f"输出目录: {os.path.abspath(app.config['OUTPUT_FOLDER'])}")
    print(f"{'='*60}\n")

    app.run(host='0.0.0.0', port=port, debug=True, threaded=True)
