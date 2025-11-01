import requests
import websockets
import asyncio
import struct
from PIL import Image
import uuid
from typing import Optional, Tuple, List, Dict
from websockets import State
import time
import random

# -------------------------- 常量定义 --------------------------
BASE_URL = "paintboard.luogu.me"  
GET_TOKEN_URL = f"https://{BASE_URL}/api/auth/gettoken"
WS_URL = f"wss://{BASE_URL}/api/paintboard/ws"
GET_BOARD_URL = f"https://{BASE_URL}/api/paintboard/getboard"

# 操作码定义
OP_S2C_HEARTBEAT = 0xFC    # 服务端心跳请求
OP_S2C_PAINT_MSG = 0xFA    # 他人绘画消息
OP_S2C_PAINT_RESULT = 0xFF # 绘画结果响应

OP_C2S_HEARTBEAT = 0xFB    # 客户端心跳响应
OP_C2S_PAINT = 0xFE        # 绘画操作

PICTURE_PATH = "frog.jpg"  # 图片路径

START_X, START_Y = 550 , 0  # 绘制起始坐标

#配置账号信息
accounts = [(1269324, "ah6mfO2P"),
                (847749, "s6IFPTlx"),
                (1394200, "bbDRdzvf")]

# 绘画结果状态码
PAINT_STATUS = {
    0xEF: "成功",
    0xEE: "冷却中",
    0xED: "Token无效",
    0xEC: "请求格式错误",
    0xEB: "无权限",
    0xEA: "服务器错误"
}

# 全局限制（根据 README 调整）
MAX_PACKETS_PER_SECOND = 128  # 每秒最多128个包
SEND_INTERVAL = 1.0 / MAX_PACKETS_PER_SECOND

# 数据包大小限制
MAX_PACKET_SIZE = 32 * 1024  # 32KB

# 全局ID分配器
class GlobalIDAllocator:
    def __init__(self):
        self.current_id = 0
        self.lock = asyncio.Lock()
    
    async def get_next_id(self) -> int:
        async with self.lock:
            self.current_id = (self.current_id + 1) % 4294967296  # Uint32最大值
            return self.current_id

global_id_allocator = GlobalIDAllocator()

# 任务队列
task_queue = asyncio.Queue()
maintain_queue = asyncio.Queue()

# 全局状态
drawing_completed = asyncio.Event()

# 进度统计
class ProgressTracker:
    def __init__(self):
        self.total_tasks = 0
        self.completed_tasks = 0
        self.skipped_tasks = 0  # 跳过的任务数
        self.lock = asyncio.Lock()
        self.start_time = time.time()
        self.last_print_time = 0
        self.print_interval = 5  # 每5秒打印一次进度
    
    async def task_completed(self):
        async with self.lock:
            self.completed_tasks += 1
    
    async def task_skipped(self):
        async with self.lock:
            self.skipped_tasks += 1
    
    async def get_progress(self) -> Tuple[int, int, int, float]:
        async with self.lock:
            if self.total_tasks == 0:
                return 0, 0, 0, 0.0
            progress = ((self.completed_tasks + self.skipped_tasks) / self.total_tasks) * 100
            return self.completed_tasks, self.skipped_tasks, self.total_tasks, progress
    
    async def should_print_progress(self) -> bool:
        current_time = time.time()
        if current_time - self.last_print_time >= self.print_interval:
            self.last_print_time = current_time
            return True
        return False

progress_tracker = ProgressTracker()

# -------------------------- 画板状态管理 --------------------------
class BoardState:
    def __init__(self):
        self.board_data = None
        self.last_update = 0
        self.update_interval = 30  # 30秒更新一次
        self.lock = asyncio.Lock()
    
    async def get_current_board(self) -> Optional[bytes]:
        """获取当前画板状态"""
        async with self.lock:
            current_time = time.time()
            
            # 如果数据太旧或不存在，则更新
            if self.board_data is None or current_time - self.last_update > self.update_interval:
                await self._update_board()
            
            return self.board_data
    
    async def _update_board(self):
        """更新画板状态"""
        try:
            response = requests.get(GET_BOARD_URL, timeout=10)
            response.raise_for_status()
            self.board_data = response.content
            self.last_update = time.time()
            print("✅ 画板状态已更新")
            return True
        except Exception as e:
            print(f"❌ 获取画板状态失败: {str(e)}")
            return False
    
    def get_pixel_color(self, x: int, y: int) -> Optional[Tuple[int, int, int]]:
        """获取指定坐标的像素颜色"""
        if self.board_data is None or len(self.board_data) < 1000 * 600 * 3:
            return None
        
        if not (0 <= x < 1000 and 0 <= y < 600):
            return None
        
        # 计算在字节数组中的位置
        index = y * 1000 * 3 + x * 3
        if index + 2 >= len(self.board_data):
            return None
        
        r = self.board_data[index]
        g = self.board_data[index + 1]
        b = self.board_data[index + 2]
        
        return (r, g, b)
    
    async def check_pixel_needs_paint(self, x: int, y: int, target_r: int, target_g: int, target_b: int) -> bool:
        """检查像素是否需要绘制（当前颜色与目标颜色不同）"""
        current_color = self.get_pixel_color(x, y)
        if current_color is None:
            return True  # 如果无法获取当前颜色，默认需要绘制
        
        current_r, current_g, current_b = current_color
        return current_r != target_r or current_g != target_g or current_b != target_b

board_state = BoardState()

# -------------------------- 工具函数 --------------------------
def uint_to_bytes(value: int, byte_length: int) -> bytes:
    """将整数转换为指定长度的小端序字节流"""
    if byte_length == 2:
        return struct.pack("<H", value)  # Uint16
    elif byte_length == 3:
        return bytes([value & 0xFF, (value >> 8) & 0xFF, (value >> 16) & 0xFF])  # Uint24
    elif byte_length == 4:
        return struct.pack("<I", value)  # Uint32
    else:
        raise ValueError(f"不支持的字节长度: {byte_length}")

def uuid_to_bytes(token: str) -> bytes:
    """将UUID格式的Token转换为16字节流"""
    return uuid.UUID(token).bytes

# -------------------------- Token获取 --------------------------
def get_paint_token(uid: int, access_key: str) -> Optional[str]:
    """获取绘画所需的Token"""
    try:
        response = requests.post(
            GET_TOKEN_URL,
            json={"uid": uid, "access_key": access_key},
            headers={"Content-Type": "application/json"},
            timeout=10
        )
        response.raise_for_status()
        result = response.json()
        
        if "data" in result:
            data = result["data"]
            if data.get("errorType"):
                print(f"获取Token失败: {data['errorType']}")
                return None
            return data.get("token")
        return None
    except Exception as e:
        print(f"获取Token时出错: {str(e)}")
        return None

# -------------------------- 图像处理（支持自定义尺寸） --------------------------
def read_image_original_size(image_path: str) -> Tuple[Optional[List[List[Dict]]], bool]:
    """
    读取图片并保持原始尺寸，返回像素数据
    :param image_path: 图片路径
    :return: (像素数据, 是否成功)，像素数据格式：[height][width] 二维列表，每个元素为{r, g, b}
    """
    try:
        with Image.open(image_path) as img:
            # 获取原始尺寸
            original_width, original_height = img.size
            print(f"图片原始尺寸: {original_width}x{original_height}")
            
            # 校验尺寸是否符合画板最大限制（1000x600）
            if not (0 < original_width <= 1000 and 0 < original_height <= 600):
                print(f"图片尺寸({original_width}x{original_height})超出画板限制（最大1000x600）")
                return None, False

            # 转换为RGB模式（去除Alpha透明通道，避免像素颜色异常）
            img_rgb = img.convert("RGB")
            
            # 按原始尺寸读取像素数据（逐行逐列，确保数据完整性）
            pixels = []
            for y in range(original_height):
                row = []
                for x in range(original_width):
                    r, g, b = img_rgb.getpixel((x, y))
                    row.append({"r": r, "g": g, "b": b})
                pixels.append(row)
            
            print(f"成功读取图片：尺寸{original_width}x{original_height}，总像素{original_width*original_height}个")
            return pixels, True
    except FileNotFoundError:
        print(f"图片文件未找到：{image_path}")
        return None, False
    except Exception as e:
        print(f"读取图片时出错: {str(e)}")
        return None, False

# -------------------------- 任务定义 --------------------------
class PaintTask:
    def __init__(self, x: int, y: int, r: int, g: int, b: int, token_index: int = 0):
        self.x = x
        self.y = y
        self.r = r
        self.g = g
        self.b = b
        self.token_index = token_index  # 使用哪个token

class MaintainTask:
    def __init__(self, x: int, y: int, r: int, g: int, b: int):
        self.x = x
        self.y = y
        self.r = r
        self.g = g
        self.b = b

# -------------------------- WebSocket客户端基类 --------------------------
class BasePaintboardClient:
    def __init__(self, uid: int, token: str, access_key: str, client_type: str = "base"):
        self.access_key = access_key
        self.uid = uid
        self.token = token
        self.client_type = client_type
        self.ws: Optional[websockets.WebSocketClientProtocol] = None
        self.connected = False
        self.send_lock = asyncio.Lock()
        self.message_handler_task = None
        self.packet_counter = 0
        self.last_send_time = 0
        self.reconnect_attempts = 0
        self.max_reconnect_attempts = 5

    async def connect(self) -> bool:
        """建立WebSocket连接"""
        try:
            self.ws = await websockets.connect(WS_URL)
            self.connected = True
            self.reconnect_attempts = 0
            print(f"{self.client_type} WebSocket连接成功 (UID:{self.uid})")
            
            # 启动消息处理任务
            self.message_handler_task = asyncio.create_task(self._handle_messages())
            
            return True
        except websockets.exceptions.WebSocketException as e:
            print(f"{self.client_type} WebSocket连接失败: {str(e)}")
            return False
        except Exception as e:
            print(f"{self.client_type} 连接异常: {str(e)}")
            return False

    async def ensure_connection(self) -> bool:
        """确保连接有效，如果断开则尝试重连"""
        if self.connected and self.ws and self.ws.state == State.OPEN:
            return True
        
        if self.reconnect_attempts >= self.max_reconnect_attempts:
            print(f"{self.client_type} 达到最大重连次数，放弃连接")
            return False
        
        self.connected = False
        if self.message_handler_task:
            self.message_handler_task.cancel()
        
        if self.ws:
            await self.ws.close()
        
        self.reconnect_attempts += 1
        print(f"{self.client_type} 尝试重连 ({self.reconnect_attempts}/{self.max_reconnect_attempts})")
        await asyncio.sleep(2)
        
        return await self.connect()

    async def _handle_messages(self):
        """持续处理服务端消息（心跳、绘画结果等）"""
        while self.connected:
            try:
                if not await self.ensure_connection():
                    break
                    
                message = await self.ws.recv()
                if isinstance(message, bytes):
                    await self._parse_message(message)
            except websockets.exceptions.ConnectionClosed as e:
                print(f"{self.client_type} WebSocket连接已关闭：代码{e.code}，原因{e.reason}")
                self.connected = False
            except asyncio.CancelledError:
                break
            except asyncio.TimeoutError:
                continue
            except Exception as e:
                print(f"{self.client_type} 处理消息异常: {str(e)}")
                self.connected = False

    async def _parse_message(self, data: bytes):
        """解析服务端二进制消息 - 工作客户端只处理心跳"""
        offset = 0
        total_len = len(data)
    
        while offset < total_len:
            op = data[offset]
            offset += 1

            # 处理心跳请求（必须响应）
            if op == OP_S2C_HEARTBEAT:
                if await self.ensure_connection():
                    await self.ws.send(bytes([OP_C2S_HEARTBEAT]))
                continue
        
            # 对于其他所有消息，跳过相应长度的数据但不处理
            elif op == OP_S2C_PAINT_RESULT:
                if offset + 5 <= total_len:
                    offset += 5  # 跳过绘画结果数据
                continue
            
            elif op == OP_S2C_PAINT_MSG:
                if offset + 6 <= total_len:
                    offset += 7  # 跳过他人绘画消息数据
                continue
            
            # 真正的未知操作码
            else:
                break

    async def close(self):
        """关闭连接"""
        self.connected = False
        if self.message_handler_task:
            self.message_handler_task.cancel()
            try:
                await self.message_handler_task
            except asyncio.CancelledError:
                pass
        if self.ws:
            await self.ws.close()
        print(f"{self.client_type} 已关闭，总共发送了 {self.packet_counter} 个数据包")

# -------------------------- 工作客户端 --------------------------
class MultiTokenWorkerClient(BasePaintboardClient):
    def __init__(self, uid: int, token: str, access_key: str, all_tokens: List[Tuple[int, str, str]]):
        super().__init__(uid, token, access_key, "工作客户端")
        self.all_tokens = all_tokens  # 所有可用的token信息 [(uid, access_key, token), ...]
        self.packet_queue = bytearray()
        self.last_paint_time = 0
        self.token_cooldowns = {}  # 每个token的最后使用时间
        for i in range(len(all_tokens)):
            self.token_cooldowns[i] = 0
        self.position_output_enabled = True  # 启用位置输出
        self.color_check_enabled = True  # 启用颜色检查

    async def _parse_message(self, data: bytes):
        """解析服务端二进制消息 - 工作客户端只处理绘画结果和心跳"""
        offset = 0
        total_len = len(data)
        
        while offset < total_len:
            op = data[offset]
            offset += 1

            # 处理心跳请求
            if op == OP_S2C_HEARTBEAT:
                if await self.ensure_connection():
                    await self.ws.send(bytes([OP_C2S_HEARTBEAT]))
                continue

            # 处理绘画结果
            elif op == OP_S2C_PAINT_RESULT:
                if offset + 5 > total_len:
                    print("绘画结果数据不完整，跳过")
                    break
                paint_id = struct.unpack("<I", data[offset:offset+4])[0]
                status = data[offset+4]
                offset += 5
                status_msg = PAINT_STATUS.get(status, f"未知状态码{status}")
                print(f"{self.client_type}绘画结果 [ID:{paint_id}]: {status_msg}")
                # 如果是冷却状态，增加等待时间
                if status == 0xEE:
                    print(f"{self.client_type}检测到冷却状态，增加等待时间")
                    await asyncio.sleep(10)
                continue

            # 未知操作码
            else:
                break

    async def _send_packet_batch(self):
        """发送数据包批次，确保不超过32KB限制"""
        if not self.packet_queue:
            return
        
        # 如果队列大小超过32KB，需要分割
        while len(self.packet_queue) > MAX_PACKET_SIZE:
            chunk = self.packet_queue[:MAX_PACKET_SIZE]
            self.packet_queue = self.packet_queue[MAX_PACKET_SIZE:]
            await self._send_single_packet(chunk)
        
        # 发送剩余数据
        if self.packet_queue:
            await self._send_single_packet(self.packet_queue)
            self.packet_queue = bytearray()

    async def _send_single_packet(self, data: bytes):
        """发送单个数据包"""
        if not await self.ensure_connection():
            return False
        
        try:
            # 控制发送速率
            current_time = time.time()
            elapsed = current_time - self.last_send_time
            if elapsed < SEND_INTERVAL:
                await asyncio.sleep(SEND_INTERVAL - elapsed)
            
            # 发送数据
            async with self.send_lock:
                await self.ws.send(data)
                packet_count = len(data) // 29
                self.packet_counter += packet_count
                print(f"{self.client_type}发送粘包数据: {len(data)} 字节，包含 {packet_count} 个绘画指令")
                self.last_send_time = time.time()
                return True
        except Exception as e:
            print(f"{self.client_type}发送数据包失败: {str(e)}")
            self.connected = False
            return False

    def get_available_token_index(self) -> int:
        """获取可用的token索引（考虑冷却时间）"""
        current_time = time.time()
        available_tokens = []
        
        for token_index, last_used in self.token_cooldowns.items():
            if current_time - last_used >= 4.0:  # 4秒冷却
                available_tokens.append(token_index)
        
        if available_tokens:
            return random.choice(available_tokens)
        else:
            # 所有token都在冷却中，返回冷却时间最短的
            min_cooldown = float('inf')
            best_token = 0
            for token_index, last_used in self.token_cooldowns.items():
                cooldown_remaining = 4.0 - (current_time - last_used)
                if cooldown_remaining < min_cooldown:
                    min_cooldown = cooldown_remaining
                    best_token = token_index
            return best_token

    async def paint_pixel(self, x: int, y: int, r: int, g: int, b: int, token_index: int) -> Optional[int]:
        """发送单个像素的绘画请求"""
        if not await self.ensure_connection():
            print(f"{self.client_type}未连接到服务器，无法发送绘画请求")
            return None
        
        # 校验坐标范围
        if not (0 <= x < 1000 and 0 <= y < 600):
            print(f"坐标({x}, {y})超出画板范围，跳过")
            return None
        
        # 校验颜色值
        if not (0 <= r <= 255 and 0 <= g <= 255 and 0 <= b <= 255):
            print(f"颜色值({r},{g},{b})无效，跳过")
            return None

        # 颜色检查：如果当前颜色已经是目标颜色，则跳过
        if self.color_check_enabled:
            needs_paint = await board_state.check_pixel_needs_paint(x, y, r, g, b)
            if not needs_paint:
                print(f"⏭️  跳过绘制: 位置({x}, {y}) 颜色已正确 (RGB({r}, {g}, {b}))")
                await progress_tracker.task_skipped()
                return None

        # 检查token冷却时间
        current_time = time.time()
        time_since_last_paint = current_time - self.token_cooldowns[token_index]
        if time_since_last_paint < 4.0:
            wait_time = 4.0 - time_since_last_paint
            print(f"Token {token_index} 冷却中，等待 {wait_time:.2f} 秒")
            await asyncio.sleep(wait_time)

        # 获取全局唯一绘画识别码
        current_id = await global_id_allocator.get_next_id()

        # 获取对应token的信息
        token_uid, _, token_str = self.all_tokens[token_index]

        # 构建绘画数据包
        packet = bytearray()
        packet.append(OP_C2S_PAINT)
        packet.extend(uint_to_bytes(x, 2))
        packet.extend(uint_to_bytes(y, 2))
        packet.extend([r, g, b])
        packet.extend(uint_to_bytes(token_uid, 3))
        packet.extend(uuid_to_bytes(token_str))
        packet.extend(uint_to_bytes(current_id, 4))

        # 输出绘制位置信息
        if self.position_output_enabled:
            print(f"🎨 绘制位置: ({x}, {y}) - 颜色: RGB({r}, {g}, {b}) - Token: {token_index}")

        # 加入发送队列
        async with self.send_lock:
            self.packet_queue.extend(packet)
        
        # 更新token最后使用时间
        self.token_cooldowns[token_index] = time.time()
        
        # 检查是否需要发送数据包
        if len(self.packet_queue) >= 29:
            await self._send_packet_batch()
        
        # 更新进度
        await progress_tracker.task_completed()
        
        return current_id

    async def worker(self):
        """工作协程：从任务队列获取任务并执行"""
        if not await self.connect():
            return

        try:
            await asyncio.sleep(1)
            
            # 进度打印任务
            async def progress_printer():
                while self.connected and not drawing_completed.is_set():
                    if await progress_tracker.should_print_progress():
                        completed, skipped, total, progress = await progress_tracker.get_progress()
                        elapsed_time = time.time() - progress_tracker.start_time
                        processed = completed + skipped
                        
                        if processed > 0:
                            estimated_total_time = (elapsed_time / processed) * total
                            remaining_time = estimated_total_time - elapsed_time
                            efficiency = (completed / elapsed_time) * 60 if elapsed_time > 0 else 0
                            
                            print(f"📊 绘制进度: {processed}/{total} ({progress:.1f}%) | "
                                  f"完成: {completed} | 跳过: {skipped} | "
                                  f"效率: {efficiency:.1f}像素/分钟 | "
                                  f"预计剩余: {remaining_time:.1f}秒"
                                  f"/{remaining_time/60:.1f}分钟")
                        else:
                            print(f"📊 绘制进度: {processed}/{total} ({progress:.1f}%) | "
                                  f"完成: {completed} | 跳过: {skipped}")
                    await asyncio.sleep(1)
            
            # 启动进度打印任务
            progress_task = asyncio.create_task(progress_printer())
            
            while self.connected and not drawing_completed.is_set():
                try:
                    task = await asyncio.wait_for(task_queue.get(), timeout=1.0)
                    if isinstance(task, PaintTask):
                        await self.paint_pixel(task.x, task.y, task.r, task.g, task.b, task.token_index)
                    task_queue.task_done()
                except asyncio.TimeoutError:
                    if not await self.ensure_connection():
                        break
                    continue
                except Exception as e:
                    print(f"{self.client_type}处理绘制任务异常: {str(e)}")
            
            # 取消进度打印任务
            progress_task.cancel()
                    
            # 绘制完成后转为维护模式
            if drawing_completed.is_set():
                print(f"{self.client_type}转为维护模式")
                await self.maintainer()
                    
        finally:
            await self.close()

    async def maintainer(self):
        """维护模式：监听并修复被修改的像素"""
        print(f"{self.client_type}开始维护模式")
        
        while self.connected:
            try:
                task = await asyncio.wait_for(maintain_queue.get(), timeout=1.0)
                if isinstance(task, MaintainTask):
                    # 获取该位置应该的颜色
                    if hasattr(self, 'pixels_map') and (task.x, task.y) in self.pixels_map:
                        expected_r, expected_g, expected_b = self.pixels_map[(task.x, task.y)]
                        
                        # 检查颜色是否被修改（需要修复）
                        if (expected_r != task.r or 
                            expected_g != task.g or 
                            expected_b != task.b):
                            
                            print(f"🔧 {self.client_type}检测到像素被修改: ({task.x},{task.y}) "
                                  f"{task.r},{task.g},{task.b} -> "
                                  f"{expected_r},{expected_g},{expected_b}")
                            
                            # 使用可用的token重新绘制正确的颜色
                            token_index = self.get_available_token_index()
                            success = await self.paint_pixel(task.x, task.y, 
                                                            expected_r, expected_g, expected_b, token_index)
                            if success:
                                print(f"✅ {self.client_type}已修复像素 ({task.x},{task.y})")
                            else:
                                print(f"❌ {self.client_type}修复像素失败 ({task.x},{task.y})")
                maintain_queue.task_done()
            except asyncio.TimeoutError:
                if not await self.ensure_connection():
                    break
                continue
            except Exception as e:
                print(f"{self.client_type}处理维护任务异常: {str(e)}")

    def set_pixels_map(self, pixels_map: Dict[Tuple[int, int], Tuple[int, int, int]]):
        """设置像素映射"""
        self.pixels_map = pixels_map

# -------------------------- 维护客户端 --------------------------
class MaintainerClient(BasePaintboardClient):
    def __init__(self, uid: int, token: str, access_key: str):
        super().__init__(uid, token, access_key, "维护客户端")
        self.last_paint_time = 0

    async def _parse_message(self, data: bytes):
        """解析服务端二进制消息 - 维护客户端处理所有消息类型"""
        offset = 0
        total_len = len(data)
        
        while offset < total_len:
            op = data[offset]
            offset += 1

            # 处理心跳请求
            if op == OP_S2C_HEARTBEAT:
                if await self.ensure_connection():
                    await self.ws.send(bytes([OP_C2S_HEARTBEAT]))
                continue

            # 处理绘画结果
            elif op == OP_S2C_PAINT_RESULT:
                if offset + 5 > total_len:
                    break
                paint_id = struct.unpack("<I", data[offset:offset+4])[0]
                status = data[offset+4]
                offset += 5
                status_msg = PAINT_STATUS.get(status, f"未知状态码{status}")
                print(f"维护客户端绘画结果 [ID:{paint_id}]: {status_msg}")
                if status == 0xEE:
                    print(f"维护客户端检测到冷却状态，增加等待时间")
                    await asyncio.sleep(10)
                continue

            # 处理他人绘画消息（主要功能）
            elif op == OP_S2C_PAINT_MSG:
                if offset + 6 > total_len:
                    break
                x = struct.unpack("<H", data[offset:offset+2])[0]
                y = struct.unpack("<H", data[offset+2:offset+4])[0]
                r = data[offset+4]
                g = data[offset+5]
                b = data[offset+6]
                offset += 7
                
                # 输出检测到的他人绘制位置
                print(f"👀 检测到他人绘制: 位置({x}, {y}) - 颜色: RGB({r}, {g}, {b})")
                
                # 将他人修改的像素信息加入维护队列
                await maintain_queue.put(MaintainTask(x, y, r, g, b))
                continue

            # 未知操作码
            else:
                print(f"维护客户端收到未知操作码: {op}，跳过")
                break

    async def maintainer(self, pixels_map: Dict[Tuple[int, int], Tuple[int, int, int]], 
                        start_x: int, start_y: int, width: int, height: int):
        """维护协程：从维护队列获取任务并执行"""
        if not await self.connect():
            return

        try:
            await asyncio.sleep(1)
            
            print(f"维护客户端开始监听区域 ({start_x},{start_y}) 到 ({start_x+width-1},{start_y+height-1})")
            
            while self.connected:
                try:
                    task = await asyncio.wait_for(maintain_queue.get(), timeout=1.0)
                    if isinstance(task, MaintainTask):
                        # 检查是否在监控区域内
                        if (start_x <= task.x < start_x + width and 
                            start_y <= task.y < start_y + height):
                            
                            # 获取该位置应该的颜色
                            if (task.x, task.y) in pixels_map:
                                expected_r, expected_g, expected_b = pixels_map[(task.x, task.y)]
                                
                                # 检查颜色是否被修改
                                if (expected_r != task.r or 
                                    expected_g != task.g or 
                                    expected_b != task.b):
                                    
                                    print(f"🔧 维护客户端检测到像素被修改: ({task.x},{task.y}) "
                                          f"{task.r},{task.g},{task.b} -> "
                                          f"{expected_r},{expected_g},{expected_b}")
                                    
                                    # 将修复任务加入维护队列，由工作客户端处理
                                    await maintain_queue.put(MaintainTask(task.x, task.y, expected_r, expected_g, expected_b))
                    maintain_queue.task_done()
                except asyncio.TimeoutError:
                    if not await self.ensure_connection():
                        break
                    continue
                except Exception as e:
                    print(f"维护客户端处理维护任务异常: {str(e)}")
                    
        finally:
            await self.close()

# -------------------------- 任务分配函数 --------------------------
async def populate_task_queue_interleaved(pixels: List[List[Dict]], start_x: int, start_y: int, 
                                        num_tokens: int, ignore_white: bool = False):
    """将图像像素交错分配到任务队列中，确保每个token都有任务"""
    total_tasks = 0
    target_height = len(pixels)
    if target_height == 0:
        return
    
    target_width = len(pixels[0])
    
    print(f"交错任务分配: 尺寸{target_width}x{target_height} 使用 {num_tokens} 个token")
    
    # 交错分配像素给不同的token
    for y in range(target_height):
        for x in range(target_width):
            pixel = pixels[y][x]
            if ignore_white and pixel["r"] == 255 and pixel["g"] == 255 and pixel["b"] == 255:
                continue
            
            # 使用简单的交错算法：根据像素位置决定使用哪个token
            token_index = (x + y) % num_tokens
            
            await task_queue.put(
                PaintTask(start_x + x, start_y + y, pixel["r"], pixel["g"], pixel["b"], token_index)
            )
            total_tasks += 1
    
    # 设置总任务数
    progress_tracker.total_tasks = total_tasks
    
    print(f"任务队列填充完成，共添加 {total_tasks} 个任务，使用 {num_tokens} 个token交错分配")
    print(f"绘制区域: ({start_x}, {start_y}) 到 ({start_x + target_width - 1}, {start_y + target_height - 1})")
    print(f"图片尺寸: {target_width} x {target_height} 像素")

def create_pixels_map(pixels: List[List[Dict]], start_x: int, start_y: int) -> Dict[Tuple[int, int], Tuple[int, int, int]]:
    """创建像素位置到颜色的映射"""
    pixels_map = {}
    target_height = len(pixels)
    if target_height == 0:
        return pixels_map
    target_width = len(pixels[0])
    
    for y in range(target_height):
        for x in range(target_width):
            pixels_map[(start_x + x, start_y + y)] = (pixels[y][x]["r"], pixels[y][x]["g"], pixels[y][x]["b"])
    
    return pixels_map

async def check_drawing_completion(check_interval: int = 10):
    """检查绘制任务是否完成"""
    while True:
        if task_queue.empty():
            print("🎉 所有绘制任务已完成，切换到维护模式")
            drawing_completed.set()
            break
        
        await asyncio.sleep(check_interval)

async def main():
    """
    使用1个工作客户端，多token粘包发送，像素交错分配
    """
    
    # 1. 获取账号信息
    valid_tokens = []
    for uid, access_key in accounts:
        print(f"正在获取账号 {uid} 的Token...")
        token = get_paint_token(uid, access_key)
        if token:
            valid_tokens.append((uid, access_key, token))
            print(f"账号 {uid} Token获取成功")
        else:
            print(f"账号 {uid} Token获取失败")
    
    if len(valid_tokens) < 1:
        print(f"没有可用账号")
        return
    
    print(f"共有 {len(valid_tokens)} 个可用token")
    
    # 2. 读取图片
    print("正在读取图片...")
    pixels, success = read_image_original_size(PICTURE_PATH)
    if not success or not pixels:
        print("图片处理失败，程序退出")
        return
    
    # 3. 初始化画板状态
    print("正在初始化画板状态...")
    await board_state.get_current_board()
    
    # 4. 填充任务队列（交错分配）
    await populate_task_queue_interleaved(pixels, START_X, START_Y, len(valid_tokens), ignore_white=True)
    
    # 5. 创建多token工作客户端（使用第一个token建立连接）
    worker_uid, worker_access_key, worker_token = valid_tokens[0]
    worker_client = MultiTokenWorkerClient(worker_uid, worker_token, worker_access_key, valid_tokens)
    
    # 6. 创建像素映射并设置给工作客户端
    pixels_map = create_pixels_map(pixels, START_X, START_Y)
    worker_client.set_pixels_map(pixels_map)
    
    # 7. 启动工作客户端和完成检查任务
    print("工作客户端已启动，开始绘制...")
    print("=" * 50)
    
    try:
        # 同时运行工作器和完成检查器
        await asyncio.gather(
            worker_client.worker(),
            check_drawing_completion(),
            return_exceptions=True
        )
    except KeyboardInterrupt:
        print("程序被用户中断")
    except Exception as e:
        print(f"程序运行异常: {str(e)}")
    finally:
        # 确保客户端正确关闭
        print("正在关闭客户端...")
        await worker_client.close()
        print("客户端已关闭")

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("程序被用户中断")
    except Exception as e:
        print(f"程序运行异常: {str(e)}")