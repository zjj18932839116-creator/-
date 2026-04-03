#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
音频统计模块
支持音频时长统计、历史记录、Excel表格生成
"""

import os
import json
from pathlib import Path
from datetime import datetime
from openpyxl import Workbook, load_workbook
from openpyxl.styles import Font, Alignment, PatternFill
import logging

logger = logging.getLogger(__name__)


def get_audio_duration(file_path):
    """
    获取音频文件的时长（秒）
    支持多种音频格式：mp3, wav, flac, m4a, aac, ogg, opus等
    """
    try:
        # 尝试使用 mutagen 库
        from mutagen import File
        audio = File(file_path)
        if audio is not None and hasattr(audio.info, 'length'):
            return audio.info.length
    except ImportError:
        pass
    except Exception as e:
        logger.warning(f"无法读取音频时长 {file_path}: {e}")
        return 0

    try:
        # 备用方案：使用 tinytag 库
        from tinytag import TinyTag
        tag = TinyTag.get(file_path)
        if tag.duration:
            return tag.duration
    except ImportError:
        pass
    except Exception as e:
        logger.warning(f"无法读取音频时长 {file_path}: {e}")
        return 0

    # 如果两个库都不可用，使用pydub
    try:
        from pydub import AudioSegment
        audio = AudioSegment.from_file(file_path)
        return len(audio) / 1000.0  # 转换为秒
    except Exception as e:
        logger.warning(f"无法读取音频时长 {file_path}: {e}")
        return 0


def format_duration(seconds):
    """
    将秒数格式化为 XXh YYm ZZs 格式
    """
    if seconds == 0:
        return "0s"

    hours = int(seconds // 3600)
    minutes = int((seconds % 3600) // 60)
    secs = int(seconds % 60)

    parts = []
    if hours > 0:
        parts.append(f"{hours}h")
    if minutes > 0:
        parts.append(f"{minutes}m")
    if secs > 0 or not parts:
        parts.append(f"{secs}s")

    return " ".join(parts)


def calculate_folder_stats(folder_path):
    """
    计算文件夹的音频统计信息

    Args:
        folder_path: 文件夹路径

    Returns:
        dict: {'file_count': int, 'total_duration': float, 'formatted_duration': str}
    """
    audio_extensions = {
        '.mp3', '.wav', '.flac', '.m4a', '.aac',
        '.ogg', '.opus', '.wma', '.ape', '.aiff'
    }

    file_count = 0
    total_duration = 0.0

    if not os.path.exists(folder_path):
        logger.warning(f"文件夹不存在: {folder_path}")
        return {'file_count': 0, 'total_duration': 0.0, 'formatted_duration': '0s'}

    # 遍历文件夹中的所有文件
    for filename in os.listdir(folder_path):
        filepath = os.path.join(folder_path, filename)

        # 检查是否为音频文件
        if os.path.isfile(filepath) and Path(filename).suffix.lower() in audio_extensions:
            file_count += 1
            duration = get_audio_duration(filepath)
            total_duration += duration

    return {
        'file_count': file_count,
        'total_duration': total_duration,
        'formatted_duration': format_duration(total_duration)
    }


def append_to_stats_table(book_name, file_count, total_duration, output_dir, stats_file="音频统计表.xlsx"):
    """
    追加统计信息到Excel表格（带自动编号）

    Args:
        book_name: 书名
        file_count: 文件数
        total_duration: 总时长（秒）
        output_dir: 输出目录
        stats_file: 统计文件名

    Returns:
        bool: 是否成功
    """
    try:
        stats_path = os.path.join(output_dir, stats_file)

        # 检查文件是否存在
        if os.path.exists(stats_path):
            # 加载现有工作簿
            wb = load_workbook(stats_path)
            ws = wb.active
            current_row = ws.max_row + 1
            # 计算编号（跳过表头）
            serial_number = current_row - 1
        else:
            # 创建新工作簿
            wb = Workbook()
            ws = wb.active
            ws.title = "音频统计"

            # 设置表头
            headers = ["编号", "书名", "文件数", "总时长(秒)", "格式化时长", "统计时间"]
            ws.append(headers)

            # 设置表头样式
            header_fill = PatternFill(start_color="4472C4", end_color="4472C4", fill_type="solid")
            header_font = Font(bold=True, color="FFFFFF", size=12)

            for cell in ws[1]:
                cell.fill = header_fill
                cell.font = header_font
                cell.alignment = Alignment(horizontal="center", vertical="center")

            current_row = 2
            serial_number = 1

        # 获取当前时间
        current_time = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

        # 格式化时长
        formatted_time = format_duration(total_duration)

        # 添加数据行
        ws.append([serial_number, book_name, file_count, round(total_duration, 2), formatted_time, current_time])

        # 自动调整列宽
        for column in ws.columns:
            max_length = 0
            column_letter = column[0].column_letter
            for cell in column:
                try:
                    if len(str(cell.value)) > max_length:
                        max_length = len(str(cell.value))
                except:
                    pass
            adjusted_width = min(max_length + 2, 50)
            ws.column_dimensions[column_letter].width = adjusted_width

        # 保存文件
        wb.save(stats_path)
        logger.info(f"✓ 统计已追加到表格: {stats_path}")
        return True

    except Exception as e:
        logger.error(f"✗ 保存统计表格失败: {e}")
        import traceback
        traceback.print_exc()
        return False


def load_cumulative_stats(stats_file):
    """
    读取累计统计数据

    Returns:
        dict: 累计统计信息
    """
    if not os.path.exists(stats_file):
        return {
            'cumulative_seconds': 0,
            'cumulative_files': 0,
            'book_count': 0
        }

    try:
        with open(stats_file, 'r', encoding='utf-8') as f:
            data = json.load(f)
            return data
    except Exception as e:
        logger.warning(f"读取累计统计文件失败: {e}")
        return {
            'cumulative_seconds': 0,
            'cumulative_files': 0,
            'book_count': 0
        }


def save_cumulative_stats(stats_file, total_seconds, total_files, book_count):
    """
    保存累计统计数据

    Args:
        stats_file: 统计文件路径
        total_seconds: 累计秒数
        total_files: 累计文件数
        book_count: 书籍数量
    """
    try:
        # 读取旧数据（如果存在）
        old_data = load_cumulative_stats(stats_file)

        data = {
            'cumulative_seconds': total_seconds,
            'cumulative_files': total_files,
            'book_count': book_count,
            'last_updated': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
            'formatted_duration': format_duration(total_seconds),
            'scan_count': old_data.get('scan_count', 0) + 1
        }

        with open(stats_file, 'w', encoding='utf-8') as f:
            json.dump(data, f, ensure_ascii=False, indent=2)

        logger.info(f"✓ 累计统计已保存")

    except Exception as e:
        logger.warning(f"保存累计统计文件失败: {e}")


def update_stats_after_conversion(book_name, folder_path, output_dir):
    """
    音频转换完成后更新统计信息

    Args:
        book_name: 书名
        folder_path: 音频文件夹路径
        output_dir: 输出目录

    Returns:
        dict: 统计信息
    """
    try:
        # 计算文件夹统计
        stats = calculate_folder_stats(folder_path)

        if stats['file_count'] == 0:
            logger.warning(f"没有找到音频文件: {folder_path}")
            return None

        # 追加到Excel表格
        append_to_stats_table(
            book_name=book_name,
            file_count=stats['file_count'],
            total_duration=stats['total_duration'],
            output_dir=output_dir
        )

        # 更新累计统计
        cumulative_file = os.path.join(output_dir, "累计统计.json")
        old_cumulative = load_cumulative_stats(cumulative_file)

        new_cumulative_seconds = old_cumulative['cumulative_seconds'] + stats['total_duration']
        new_cumulative_files = old_cumulative['cumulative_files'] + stats['file_count']
        new_book_count = old_cumulative['book_count'] + 1

        save_cumulative_stats(
            stats_file=cumulative_file,
            total_seconds=new_cumulative_seconds,
            total_files=new_cumulative_files,
            book_count=new_book_count
        )

        logger.info(f"=" * 60)
        logger.info(f"【统计信息】")
        logger.info(f"书名: {book_name}")
        logger.info(f"文件数: {stats['file_count']}")
        logger.info(f"总时长: {stats['formatted_duration']} ({stats['total_duration']:.2f}秒)")
        logger.info(f"-" * 60)
        logger.info(f"【累计统计】")
        logger.info(f"已转换书籍: {new_book_count}")
        logger.info(f"累计文件: {new_cumulative_files}")
        logger.info(f"累计时长: {format_duration(new_cumulative_seconds)}")
        logger.info(f"=" * 60)

        return {
            'book_name': book_name,
            'file_count': stats['file_count'],
            'total_duration': stats['total_duration'],
            'formatted_duration': stats['formatted_duration'],
            'cumulative_books': new_book_count,
            'cumulative_files': new_cumulative_files,
            'cumulative_duration': new_cumulative_seconds,
            'cumulative_formatted': format_duration(new_cumulative_seconds)
        }

    except Exception as e:
        logger.error(f"更新统计信息失败: {e}")
        import traceback
        traceback.print_exc()
        return None


if __name__ == "__main__":
    # 测试代码
    print("音频统计模块")
    print("请配合主程序使用")
