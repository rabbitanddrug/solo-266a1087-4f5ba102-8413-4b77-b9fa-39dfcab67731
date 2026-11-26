"""镜像卷核心逻辑：两份定长块文件 + 崩溃可恢复的写入/补写。

一致性协议
- primary.bin / secondary.bin 各由 BLOCK_COUNT 个 BLOCK_SIZE 字节的定长块组成。
- 每个块维护单调递增的写入序号 seq；副盘是否追平看 pending 集合是否为空。
- 主盘写入使用随 meta.json 原子提交的 redo 事务（write_txns）：
  先持久化新序号、内容哈希和完整块内容，再写主盘。因此即使进程在写主盘时
  退出，重启也能用同一条事务把同一次写入重做一次，而不会再次增加序号。
- 对旧版本留下的“主盘已有新内容、meta 仍是旧序号”的状态，启动时会核对内容
  哈希/副盘并原子地补记一次；重复恢复不会重复计号。
- 写入永远先落主盘并确认；副盘在线时由后台线程按 pending 中的块补写。
  慢写等待放在锁外，期间主盘同一块仍可继续确认新写入。
- 只有副盘在线且 pending 为空（完全追平）时才允许从副盘读块。
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import threading
import time

BLOCK_COUNT = 16
BLOCK_SIZE = 64
MAX_LOGS = 300
META_VERSION = 2


class MirrorError(Exception):
    """业务错误，Flask 层统一转成 400。"""


class MirrorVolume:
    # 测试中可能不调用旧实例的 shutdown() 就直接 new 一个同目录对象来模拟重启。
    # 按真实目录替换旧实例，避免旧后台线程用内存状态覆盖新实例恢复出的 meta。
    _active_instances: dict[str, "MirrorVolume"] = {}
    _active_instances_lock = threading.RLock()

    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        self._instance_key = os.path.realpath(data_dir)
        os.makedirs(data_dir, exist_ok=True)
        self.primary_path = os.path.join(data_dir, "primary.bin")
        self.secondary_path = os.path.join(data_dir, "secondary.bin")
        self.meta_path = os.path.join(data_dir, "meta.json")

        # 必须在替换同目录旧实例前取样：旧实例 shutdown 可能推进 current_block
        # 并再次写 meta，从而覆盖旧写入顺序留下的 mtime 证据。
        try:
            self._pre_restart_meta_mtime_ns = os.stat(self.meta_path).st_mtime_ns
        except OSError:
            self._pre_restart_meta_mtime_ns = None

        with self._active_instances_lock:
            previous = self._active_instances.get(self._instance_key)
        if previous is not None and previous is not self:
            previous.shutdown()

        self._lock = threading.RLock()
        # 有新待补块 / 重接时唤醒工作线程
        self._wake = threading.Event()
        # 断开副盘时中断正在进行的慢写等待
        self._abort = threading.Event()
        self._stop = threading.Event()

        ready = (
            os.path.exists(self.primary_path)
            and os.path.exists(self.secondary_path)
            and os.path.exists(self.meta_path)
            and os.path.getsize(self.primary_path) == BLOCK_COUNT * BLOCK_SIZE
            and os.path.getsize(self.secondary_path) == BLOCK_COUNT * BLOCK_SIZE
        )
        if not ready:
            self._format()
            self._log("初始化：两块盘已格式化为一致状态")
        else:
            self._load_meta()
            recovered = self._recover_after_crash()
            if recovered:
                self._log(f"启动：崩溃恢复完成，修正 {recovered} 个块的事务/记账状态")
            self._log("启动：加载已有镜像卷状态")

        self._worker = threading.Thread(target=self._sync_loop, name="resync", daemon=True)
        self._worker.start()
        if self._secondary_online and self._pending:
            self._wake.set()

        with self._active_instances_lock:
            self._active_instances[self._instance_key] = self

    # ---------- 持久化 ----------

    def _format(self) -> None:
        init_hashes: list[str] = []
        with open(self.primary_path, "wb") as fp, open(self.secondary_path, "wb") as fs:
            for i in range(BLOCK_COUNT):
                payload = f"[init] block {i}".encode("utf-8")
                block = payload.ljust(BLOCK_SIZE, b"\x00")
                fp.write(block)
                fs.write(block)
                init_hashes.append(self._hash_block(block))
            fp.flush()
            fs.flush()
            os.fsync(fp.fileno())
            os.fsync(fs.fileno())

        self._meta_version = META_VERSION
        self._seqs = [0] * BLOCK_COUNT
        self._pending: set[int] = set()
        self._secondary_online = True
        self._delay_ms = 0
        self._current_block = -1
        self._logs: list[dict] = []
        self._block_hashes = init_hashes
        self._hashes_persisted = True
        self._write_txns: dict[int, dict] = {}
        self._persist_locked()
        self._fsync_directory()

    def _persist_locked(self) -> None:
        meta = {
            "version": META_VERSION,
            "seqs": self._seqs,
            "pending": sorted(self._pending),
            "secondary_online": self._secondary_online,
            "delay_ms": self._delay_ms,
            # 运行态字段，保留是为了兼容旧页面/旧工具；启动时会重置为 -1。
            "current_block": self._current_block,
            "logs": self._logs,
            "block_hashes": self._block_hashes,
            "write_txns": {str(i): txn for i, txn in sorted(self._write_txns.items())},
        }
        tmp = self.meta_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(meta, f, ensure_ascii=False, indent=2)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.meta_path)
        self._fsync_directory()

    def _fsync_directory(self) -> None:
        """让 meta.json 的 rename 在异常退出/断电边界也尽量持久。"""
        flags = os.O_RDONLY
        if hasattr(os, "O_DIRECTORY"):
            flags |= os.O_DIRECTORY
        try:
            fd = os.open(self.data_dir, flags)
        except OSError:
            return
        try:
            os.fsync(fd)
        except OSError:
            pass
        finally:
            os.close(fd)

    def _load_meta(self) -> None:
        if self._pre_restart_meta_mtime_ns is None:
            try:
                self._pre_restart_meta_mtime_ns = os.stat(self.meta_path).st_mtime_ns
            except OSError:
                self._pre_restart_meta_mtime_ns = None
        with open(self.meta_path, encoding="utf-8") as f:
            meta = json.load(f)

        seqs = list(meta.get("seqs", []))
        if len(seqs) < BLOCK_COUNT:
            seqs.extend([0] * (BLOCK_COUNT - len(seqs)))
        self._seqs = [max(0, int(x)) for x in seqs[:BLOCK_COUNT]]

        self._pending = set()
        for value in meta.get("pending", []):
            try:
                index = int(value)
            except (TypeError, ValueError):
                continue
            if 0 <= index < BLOCK_COUNT:
                self._pending.add(index)

        self._secondary_online = bool(meta.get("secondary_online", True))
        try:
            self._delay_ms = max(0, min(60000, int(meta.get("delay_ms", 0))))
        except (TypeError, ValueError):
            self._delay_ms = 0
        # 旧进程已经消失，meta 中的 current_block 不可能仍是真实运行状态。
        self._current_block = -1
        self._logs = list(meta.get("logs", []))
        self._meta_version = int(meta.get("version", 1))

        raw_hashes = meta.get("block_hashes")
        if (
            self._meta_version >= META_VERSION
            and isinstance(raw_hashes, list)
            and len(raw_hashes) == BLOCK_COUNT
        ):
            self._block_hashes = [str(x) if x else "" for x in raw_hashes]
            self._hashes_persisted = True
        else:
            self._block_hashes = [""] * BLOCK_COUNT
            self._hashes_persisted = False

        self._write_txns = {}
        raw_txns = meta.get("write_txns", {})
        items = raw_txns.items() if isinstance(raw_txns, dict) else []
        for raw_index, txn in items:
            try:
                index = int(raw_index)
            except (TypeError, ValueError):
                continue
            if not (0 <= index < BLOCK_COUNT) or not isinstance(txn, dict):
                continue
            try:
                seq = int(txn["seq"])
                block_b64 = str(txn["block_b64"])
                # 提前校验；非法事务不应在恢复时才意外失败。
                block = base64.b64decode(block_b64, validate=True)
            except (KeyError, TypeError, ValueError):
                continue
            if seq >= 1 and len(block) == BLOCK_SIZE:
                self._write_txns[index] = {"seq": seq, "block_b64": block_b64}

    def _log(self, msg: str) -> None:
        with self._lock:
            self._logs.append({"t": time.strftime("%H:%M:%S"), "msg": msg})
            if len(self._logs) > MAX_LOGS:
                self._logs = self._logs[-MAX_LOGS:]
            self._persist_locked()

    # ---------- 恢复 ----------

    @staticmethod
    def _hash_block(block: bytes) -> str:
        return hashlib.sha256(block).hexdigest()

    def _primary_is_newer_than_old_meta(self, index: int) -> bool:
        """旧版本写入顺序是“主盘 fsync -> meta 原子替换”。

        因而干净退出时主盘 mtime 不会严格晚于最后一份旧 meta；严格更晚通常意味着
        主盘写入后、记账前进程退出。仅用于没有 block_hashes 的 v1 meta 迁移。
        """
        meta_mtime = getattr(self, "_pre_restart_meta_mtime_ns", None)
        if meta_mtime is None:
            return False
        try:
            primary_mtime = os.stat(self.primary_path).st_mtime_ns
        except OSError:
            return False
        return primary_mtime > meta_mtime

    def _recover_after_crash(self) -> int:
        """重做已提交意图，并把无主磁盘内容补记为恰好一个版本。

        所有序号/哈希/pending 修改尽量在同一个 meta.json 原子替换中生效。
        若恢复过程中再次退出：
        - write_txns 仍在时，用其中固定 seq 重做，不会执行 +1；
        - 普通孤儿块尚未写 meta 时，下次仍从旧 seq 补记一次；
        - 已写 meta 后，内容哈希匹配，不会再次补记。
        """
        recovered = 0
        with self._lock:
            # 1) 先重放 meta 中已经提交的 redo 事务。
            for index in sorted(list(self._write_txns)):
                txn = self._write_txns[index]
                seq = int(txn["seq"])
                try:
                    block = base64.b64decode(txn["block_b64"], validate=True)
                except (TypeError, ValueError):
                    continue
                if len(block) != BLOCK_SIZE:
                    continue

                if self._seqs[index] < seq:
                    # 稳定的事务号；这里不是“再写一次所以再 +1”。
                    self._seqs[index] = seq
                    recovered += 1

                if self._seqs[index] == seq:
                    self._write_file(self.primary_path, index, block)
                    self._block_hashes[index] = self._hash_block(block)
                    self._pending.add(index)
                    self._write_txns.pop(index, None)
                    recovered += 1
                elif self._seqs[index] > seq:
                    # 已有更新的版本，旧事务只能是残留记录。
                    self._write_txns.pop(index, None)
                    recovered += 1

            # 2) 核对主盘实际内容。
            for index in range(BLOCK_COUNT):
                raw = self._read_file(self.primary_path, index)
                digest = self._hash_block(raw)

                if self._hashes_persisted and self._block_hashes[index] == digest:
                    continue

                if not self._hashes_persisted:
                    # 从旧版本 meta 迁移。pending 中的主盘内容通常是旧 meta 已确认
                    # 的最新版本，直接建立哈希基线并保留 pending。
                    # 但旧实现“先写主盘、后记账”可能在已 pending 的块上再留一个
                    # 未记账孤儿；若主盘严格晚于最后一次 meta，按一次新写入补记。
                    if index in self._pending and not self._primary_is_newer_than_old_meta(index):
                        self._block_hashes[index] = digest
                        recovered += 1
                        continue

                    # 对旧版本“先写盘后记账”造成的追平块失配，副盘保留着写入前
                    # 内容。若两盘相同则只需补哈希；若不同，则把当前主盘内容认定
                    # 为那次未确认写入的完整生效版本，恰好补一个序号。
                    try:
                        secondary_raw = self._read_file(self.secondary_path, index)
                    except MirrorError:
                        secondary_raw = None
                    if secondary_raw == raw:
                        self._block_hashes[index] = digest
                        recovered += 1
                        continue

                old_seq = self._seqs[index]
                self._seqs[index] = old_seq + 1
                self._pending.add(index)
                self._block_hashes[index] = digest
                recovered += 1

            # 3) 最后核对“未记账但主/副已经失配”的块。正常原子 meta 不会留下
            # 这种状态；这里保证网页状态和读接口看到的恢复结果一定保守且一致。
            for index in range(BLOCK_COUNT):
                if index in self._pending:
                    continue
                primary_raw = self._read_file(self.primary_path, index)
                try:
                    secondary_raw = self._read_file(self.secondary_path, index)
                except MirrorError:
                    continue
                if primary_raw != secondary_raw:
                    self._pending.add(index)
                    self._block_hashes[index] = self._hash_block(primary_raw)
                    recovered += 1

            self._hashes_persisted = True
            if recovered or self._current_block != -1:
                self._current_block = -1
                self._persist_locked()
        return recovered

    # ---------- 块读写基础 ----------

    @staticmethod
    def _validate_index(index: int) -> None:
        if not isinstance(index, int) or isinstance(index, bool) or index < 0 or index >= BLOCK_COUNT:
            raise MirrorError(f"块号必须在 0..{BLOCK_COUNT - 1} 之间")

    @staticmethod
    def _encode(data: str) -> bytes:
        if data is None:
            raise MirrorError("缺少 data 字段")
        raw = str(data).encode("utf-8")
        if len(raw) > BLOCK_SIZE:
            raise MirrorError(f"内容超过块大小 {BLOCK_SIZE} 字节（当前 {len(raw)} 字节）")
        return raw.ljust(BLOCK_SIZE, b"\x00")

    @staticmethod
    def _decode(raw: bytes) -> str:
        return raw.rstrip(b"\x00").decode("utf-8", errors="replace")

    def _read_file(self, path: str, index: int) -> bytes:
        with open(path, "rb") as f:
            f.seek(index * BLOCK_SIZE)
            chunks: list[bytes] = []
            remaining = BLOCK_SIZE
            while remaining:
                chunk = f.read(remaining)
                if not chunk:
                    raise MirrorError("块文件损坏：读取长度不足")
                chunks.append(chunk)
                remaining -= len(chunk)
        return b"".join(chunks)

    def _write_file(self, path: str, index: int, block: bytes) -> None:
        with open(path, "r+b") as f:
            f.seek(index * BLOCK_SIZE)
            view = memoryview(block)
            while view:
                written = f.write(view)
                if written is None or written <= 0:
                    raise OSError("short write")
                view = view[written:]
            f.flush()
            os.fsync(f.fileno())

    # ---------- 对外操作 ----------

    def write_primary(self, index: int, data: str) -> dict:
        """写主盘并立即确认；副盘补写由后台线程完成。"""
        self._validate_index(index)
        block = self._encode(data)
        digest = self._hash_block(block)
        with self._lock:
            seq = self._seqs[index] + 1
            self._seqs[index] = seq
            self._pending.add(index)
            self._block_hashes[index] = digest
            # 这条事务和新 seq/pending 在同一个原子 meta 中落盘。
            self._write_txns[index] = {
                "seq": seq,
                "block_b64": base64.b64encode(block).decode("ascii"),
            }
            self._persist_locked()

            try:
                self._write_file(self.primary_path, index, block)
            except OSError as exc:
                # 同进程内立即幂等重试一次；仍失败则保留事务，重启可 redo。
                try:
                    self._write_file(self.primary_path, index, block)
                except OSError:
                    raise MirrorError(f"主盘写入失败，事务 {seq} 已保留待恢复：{exc}") from exc

            # 主盘内容已经 fsync，事务可以删除；删除结果也原子持久化。
            self._write_txns.pop(index, None)
            self._persist_locked()
            online = self._secondary_online

        self._log(
            f"主盘确认写入块 {index}（序号 {seq}）：{self._preview(data)}"
            + ("" if online else "；副盘离线，仅记账待补")
        )
        self._wake.set()
        return {"index": index, "seq": seq, "confirmed_on": "primary"}

    def read_block(self, index: int, target: str) -> dict:
        self._validate_index(index)
        if target not in ("primary", "secondary"):
            raise MirrorError("target 只能是 primary 或 secondary")
        with self._lock:
            online = self._secondary_online
            if target == "secondary":
                if not online:
                    raise MirrorError("副盘已断开，无法读取")
                if self._pending:
                    raise MirrorError(
                        f"副盘尚未追平（还有 {len(self._pending)} 个待补块），拒绝读取"
                    )
                primary_raw = self._read_file(self.primary_path, index)
                raw = self._read_file(self.secondary_path, index)
                if raw != primary_raw:
                    # 最后防线：任何未记账失配都不能作为“已追平”读出。
                    self._pending.add(index)
                    self._block_hashes[index] = self._hash_block(primary_raw)
                    self._persist_locked()
                    self._wake.set()
                    raise MirrorError("副盘数据尚未追平，已重新记入待补，拒绝读取")
                source = "secondary"
            else:
                raw = self._read_file(self.primary_path, index)
                source = "primary"
            seq = self._seqs[index]
        return {"index": index, "source": source, "seq": seq, "data": self._decode(raw)}

    def disconnect_secondary(self) -> dict:
        with self._lock:
            if not self._secondary_online:
                raise MirrorError("副盘当前已是断开状态")
            self._secondary_online = False
            self._current_block = -1
            self._persist_locked()
        self._log("副盘已断开：主盘继续正常读写，漏写块计入待补集合")
        # 中断正在进行的慢写等待
        self._abort.set()
        self._wake.set()
        return {"secondary_online": False}

    def reconnect_secondary(self) -> dict:
        with self._lock:
            if self._secondary_online:
                raise MirrorError("副盘当前已在线")
            self._secondary_online = True
            self._persist_locked()
            n_pending = len(self._pending)
        self._log(
            f"副盘已重接：开始在线补写，待补 {n_pending} 块（只补漏写的块）"
        )
        self._abort.clear()
        self._wake.set()
        return {"secondary_online": True, "pending": n_pending}

    def set_delay(self, delay_ms: int) -> dict:
        if not isinstance(delay_ms, int) or isinstance(delay_ms, bool) or delay_ms < 0 or delay_ms > 60000:
            raise MirrorError("delay_ms 必须是 0..60000 之间的整数（毫秒）")
        with self._lock:
            self._delay_ms = delay_ms
            self._persist_locked()
        self._log(f"补写速度调整：每块慢写 {delay_ms} ms")
        return {"delay_ms": delay_ms}

    def reset(self) -> dict:
        self._stop.set()
        self._abort.set()
        self._wake.set()
        self._worker.join(timeout=2)
        with self._lock:
            self._stop.clear()
            self._abort.clear()
            self._wake.clear()
            self._format()
            self._log("演练已重置：两盘恢复一致初始状态")
            self._worker = threading.Thread(target=self._sync_loop, name="resync", daemon=True)
            self._worker.start()
        return {"reset": True}

    def shutdown(self) -> None:
        self._stop.set()
        self._abort.set()
        self._wake.set()
        worker = getattr(self, "_worker", None)
        if worker is not None and worker is not threading.current_thread():
            worker.join(timeout=2)
        with self._active_instances_lock:
            if self._active_instances.get(getattr(self, "_instance_key", "")) is self:
                self._active_instances.pop(self._instance_key, None)

    # ---------- 状态快照 ----------

    def state(self) -> dict:
        with self._lock:
            blocks = []
            audit_changed = False
            for i in range(BLOCK_COUNT):
                p_raw = self._read_file(self.primary_path, i)
                if self._secondary_online:
                    s_raw = self._read_file(self.secondary_path, i)
                    if i not in self._pending and s_raw != p_raw:
                        self._pending.add(i)
                        self._block_hashes[i] = self._hash_block(p_raw)
                        audit_changed = True
                    secondary = self._decode(s_raw)
                else:
                    secondary = None
                blocks.append(
                    {
                        "index": i,
                        "seq": self._seqs[i],
                        "primary": self._decode(p_raw),
                        "secondary": secondary,
                        "pending": i in self._pending,
                        "syncing": i == self._current_block,
                    }
                )
            if audit_changed:
                self._persist_locked()
                self._wake.set()
            return {
                "block_count": BLOCK_COUNT,
                "block_size": BLOCK_SIZE,
                "secondary_online": self._secondary_online,
                "delay_ms": self._delay_ms,
                "current_block": self._current_block,
                "pending": sorted(self._pending),
                "caught_up": self._secondary_online and not self._pending,
                "blocks": blocks,
                "logs": list(self._logs[-80:]),
            }

    # ---------- 后台补写线程 ----------

    def _sync_loop(self) -> None:
        while not self._stop.is_set():
            # 空闲等待：重接、新写入、断开都会唤醒
            self._wake.wait(timeout=5.0)
            self._wake.clear()
            while not self._stop.is_set():
                with self._lock:
                    candidates = self._pending.difference(self._write_txns.keys())
                    if not self._secondary_online or not candidates:
                        self._current_block = -1
                        self._persist_locked()
                        break
                    index = min(candidates)
                    self._current_block = index
                    seq_at_start = self._seqs[index]
                    delay = self._delay_ms / 1000.0
                    self._abort.clear()
                    self._persist_locked()

                # 慢写等待放在锁外：期间主盘同一块的新写入不受阻塞
                if delay > 0 and self._abort.wait(delay):
                    with self._lock:
                        if self._stop.is_set():
                            return
                        self._current_block = -1
                        self._persist_locked()
                    self._log(f"块 {index} 补写中途被断开打断，保留待补状态")
                    break

                with self._lock:
                    if self._stop.is_set():
                        return
                    if not self._secondary_online:
                        self._current_block = -1
                        self._persist_locked()
                        break
                    if index not in self._pending or index in self._write_txns:
                        self._current_block = -1
                        self._persist_locked()
                        continue
                    if self._seqs[index] != seq_at_start:
                        # 慢写期间主盘又确认了同一块的新写入：保留 pending，下轮补最新内容
                        self._current_block = -1
                        self._persist_locked()
                        self._log(
                            f"块 {index} 在慢写期间收到更新的主盘写入，下一轮按最新内容补写"
                        )
                        continue
                    raw = self._read_file(self.primary_path, index)
                    secondary_raw = self._read_file(self.secondary_path, index)
                    # 崩溃可能发生在“副盘已写完、pending 尚未删除”之后。
                    # 内容已到位时只完成记账，不重复写块。
                    if secondary_raw != raw:
                        self._write_file(self.secondary_path, index, raw)
                    self._pending.discard(index)
                    self._current_block = -1
                    self._persist_locked()
                self._log(f"副盘补写完成：块 {index}（序号 {seq_at_start}）")

    @staticmethod
    def _preview(data) -> str:
        text = str(data).replace("\n", "\\n")
        return text if len(text) <= 24 else text[:24] + "…"
