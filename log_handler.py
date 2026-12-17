"""日志大小上限处理：达到设定大小自动清理旧日志，只保留最新部分。

行为（运行日志 app.log / 扫描日志 scanner.log 共用）：
- 每次写入前检查当前文件大小；写入后将超过上限时，先把文件截到
  上限的一半（保留最新尾部、丢弃最旧部分，并对齐到行首不留半行），
  再继续写当前这条，因此文件大小始终不超过上限（单条日志本身超过
  上限的极端情况除外，此时仍完整写入该条）。
- 不生成 .1/.2 轮转备份；启动/应用新上限时顺带删除旧版 Rotating
  留下的 .1~.3 备份，避免它们长期占盘。
- 截断在 handler 自身的锁内完成并重新打开文件句柄，不会删掉正在
  写的句柄导致后续写入失败；配置页改上限保存后立即生效（文件已
  超限会马上截到一半）。
"""
import logging
import os
import tempfile


class TrimmingFileHandler(logging.FileHandler):
    """带大小上限的文件日志 handler：超限自动删旧、保留最新一半。"""

    def __init__(self, filename, max_bytes, encoding='utf-8'):
        self.max_bytes = max(1024, int(max_bytes))
        super().__init__(filename, mode='a', encoding=encoding, delay=False)
        self._remove_stale_backups()
        # 启动时若已有日志已超上限（如刚调小上限后重启），立即清理
        with self.lock:
            self._trim_if_needed()

    # ── 内部 ──────────────────────────────────────────────
    def _remove_stale_backups(self):
        for i in (1, 2, 3):
            try:
                os.remove(f'{self.baseFilename}.{i}')
            except OSError:
                pass

    def _current_size(self):
        try:
            if self.stream is not None:
                return os.fstat(self.stream.fileno()).st_size
        except (OSError, ValueError):
            pass
        try:
            return os.path.getsize(self.baseFilename)
        except OSError:
            return 0

    def _trim_if_needed(self, incoming=0):
        """大小（含即将写入的 incoming 字节）超过上限时，保留最新一半。

        调用方须已持有 self.lock（emit 经 Handler.handle 进入时已持锁）。
        """
        size = self._current_size()
        if size + incoming <= self.max_bytes or size == 0:
            return
        keep = max(1024, self.max_bytes // 2)
        keep = min(keep, size)
        try:
            with open(self.baseFilename, 'rb') as f:
                f.seek(size - keep)
                tail = f.read()
        except OSError:
            return
        # 对齐行首：丢掉被截断的半行（找不到换行则整段保留）
        nl = tail.find(b'\n')
        if 0 <= nl < len(tail) - 1:
            tail = tail[nl + 1:]
        # 关旧句柄 -> 原子替换为截断后内容 -> 重开追加句柄，
        # 全程在锁内，其它线程的日志写入会排队等这次清理完成。
        try:
            if self.stream is not None:
                self.stream.flush()
                self.stream.close()
                self.stream = None
            directory = os.path.dirname(os.path.abspath(self.baseFilename))
            fd, tmp = tempfile.mkstemp(dir=directory, prefix='.log-trim-')
            try:
                with os.fdopen(fd, 'wb') as f:
                    f.write(tail)
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(tmp, self.baseFilename)
            except BaseException:
                try:
                    os.unlink(tmp)
                except OSError:
                    pass
                raise
        except OSError:
            pass
        finally:
            if self.stream is None:
                try:
                    self.stream = self._open()
                except OSError:
                    self.stream = None

    # ── 对外 ──────────────────────────────────────────────
    def set_max_bytes(self, max_bytes):
        """更新上限并立即清理已超限部分（配置保存后调用，无需重启）。"""
        with self.lock:
            self.max_bytes = max(1024, int(max_bytes))
            self._remove_stale_backups()
            self._trim_if_needed()

    def emit(self, record):
        try:
            msg = self.format(record)
            data = msg + self.terminator
            incoming = len(data.encode(self.encoding or 'utf-8', 'replace'))
            if self.stream is None:
                self.stream = self._open()
            self._trim_if_needed(incoming=incoming)
            if self.stream is None:  # 清理后重开失败时再试一次
                self.stream = self._open()
            self.stream.write(data)
            self.flush()
        except Exception:
            self.handleError(record)


def apply_log_limit(logger, filename, max_bytes, formatter=None):
    """确保 logger 上有指向 filename 的 TrimmingFileHandler 并应用上限。

    已有同文件 handler（新版或旧版 Rotating）则复用/替换并更新上限；
    返回 handler，文件不可写时返回 None（不阻断启动）。
    """
    target = os.path.abspath(filename)
    for h in list(logger.handlers):
        base = getattr(h, 'baseFilename', None)
        if base and os.path.abspath(base) == target:
            if isinstance(h, TrimmingFileHandler):
                h.set_max_bytes(max_bytes)
                return h
            # 旧版 RotatingFileHandler：换成带上限清理的新 handler
            logger.removeHandler(h)
            try:
                h.close()
            except Exception:
                pass
            break
    try:
        os.makedirs(os.path.dirname(target) or '.', exist_ok=True)
        handler = TrimmingFileHandler(target, max_bytes, encoding='utf-8')
    except OSError:
        return None
    if formatter is not None:
        handler.setFormatter(formatter)
    logger.addHandler(handler)
    return handler
