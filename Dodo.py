import asyncio
import websockets
import json
import logging
from datetime import datetime
from typing import Set
import uuid

# إعداد نظام التسجيل
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('websocket_log.txt'),
        logging.StreamHandler()
    ]
)

logger = logging.getLogger(__name__)

class WebSocketLogger:
    def __init__(self):
        self.clients: Set[websockets.WebSocketServerProtocol] = set()
        self.connection_log = []
    
    async def log_event(self, event_type: str, client_id: str, data: dict = None):
        """تسجيل أي حدث يحدث"""
        timestamp = datetime.now().isoformat()
        log_entry = {
            'timestamp': timestamp,
            'event_type': event_type,
            'client_id': client_id,
            'data': data or {}
        }
        
        # حفظ في الذاكرة
        self.connection_log.append(log_entry)
        
        # حفظ في ملف JSON
        with open('websocket_events.json', 'a') as f:
            f.write(json.dumps(log_entry) + '\n')
        
        # طباعة في الـ Console
        logger.info(f"{event_type} - Client: {client_id}")
        if data:
            logger.info(f"Data: {data}")
    
    async def register(self, websocket: websockets.WebSocketServerProtocol):
        """تسجيل عميل جديد"""
        client_id = str(uuid.uuid4())[:8]
        self.clients.add(websocket)
        
        # تسجيل الحدث
        await self.log_event('CONNECTION_ESTABLISHED', client_id, {
            'remote_address': websocket.remote_address,
            'client_count': len(self.clients)
        })
        
        return client_id
    
    async def unregister(self, websocket: websockets.WebSocketServerProtocol, client_id: str):
        """إلغاء تسجيل عميل"""
        self.clients.remove(websocket)
        await self.log_event('CONNECTION_CLOSED', client_id, {
            'remaining_clients': len(self.clients)
        })
    
    async def handle_message(self, client_id: str, message: str):
        """معالجة الرسائل الواردة"""
        try:
            # محاولة تحليل JSON إذا كان موجوداً
            try:
                data = json.loads(message)
                message_type = 'JSON'
            except:
                data = {'raw_message': message}
                message_type = 'TEXT'
            
            # تسجيل الرسالة
            await self.log_event('MESSAGE_RECEIVED', client_id, {
                'message_type': message_type,
                'content': data,
                'length': len(message)
            })
            
            # الرد التلقائي (اختياري)
            response = {
                'status': 'received',
                'client_id': client_id,
                'timestamp': datetime.now().isoformat(),
                'your_message': data
            }
            
            return json.dumps(response)
            
        except Exception as e:
            await self.log_event('ERROR', client_id, {
                'error': str(e),
                'message': message
            })
            return json.dumps({'error': str(e)})
    
    async def handler(self, websocket: websockets.WebSocketServerProtocol):
        """المعالج الرئيسي للاتصالات"""
        client_id = await self.register(websocket)
        
        try:
            # إرسال رسالة ترحيب
            welcome_msg = {
                'type': 'welcome',
                'client_id': client_id,
                'message': 'تم الاتصال بنجاح. جميع الأحداث مسجلة.',
                'timestamp': datetime.now().isoformat()
            }
            await websocket.send(json.dumps(welcome_msg))
            
            await self.log_event('WELCOME_SENT', client_id, welcome_msg)
            
            # الاستماع للرسائل
            async for message in websocket:
                response = await self.handle_message(client_id, message)
                
                if response:
                    await websocket.send(response)
                    await self.log_event('RESPONSE_SENT', client_id, {
                        'response': json.loads(response)
                    })
        
        except websockets.exceptions.ConnectionClosed:
            await self.log_event('CONNECTION_LOST', client_id)
        
        finally:
            await self.unregister(websocket, client_id)
    
    async def broadcast(self, message: str):
        """إرسال رسالة لجميع العملاء المتصلين"""
        if self.clients:
            await asyncio.gather(
                *[client.send(message) for client in self.clients]
            )
            await self.log_event('BROADCAST_SENT', 'SERVER', {
                'message': message,
                'recipients': len(self.clients)
            })

# إنشاء مثيل من المسجل
logger_instance = WebSocketLogger()

async def main():
    """الدالة الرئيسية لتشغيل السيرفر"""
    server = await websockets.serve(
        logger_instance.handler,
        "localhost",  # العنوان
        8765,         # البورت
        ping_interval=20,
        ping_timeout=40
    )
    
    logger.info(f"🚀 WebSocket Server running on ws://localhost:8765")
    logger.info(f"📝 Logging to: websocket_log.txt and websocket_events.json")
    
    # حفظ معلومات التشغيل
    startup_info = {
        'start_time': datetime.now().isoformat(),
        'host': 'localhost',
        'port': 8765,
        'status': 'RUNNING'
    }
    
    with open('server_info.json', 'w') as f:
        json.dump(startup_info, f, indent=2)
    
    await server.wait_closed()

async def admin_monitor():
    """وظيفة مراقبة للمسؤول لعرض الإحصائيات"""
    while True:
        await asyncio.sleep(30)  # كل 30 ثانية
        stats = {
            'timestamp': datetime.now().isoformat(),
            'connected_clients': len(logger_instance.clients),
            'total_events': len(logger_instance.connection_log),
            'active_connections': [str(client.remote_address) for client in logger_instance.clients]
        }
        
        logger.info(f"📊 Statistics: {stats}")
        
        # حفظ الإحصائيات في ملف منفصل
        with open('server_stats.json', 'a') as f:
            f.write(json.dumps(stats) + '\n')

if __name__ == "__main__":
    try:
        # تشغيل السيرفر ووظيفة المراقبة معاً
        loop = asyncio.get_event_loop()
        tasks = [
            loop.create_task(main()),
            loop.create_task(admin_monitor())
        ]
        loop.run_until_complete(asyncio.gather(*tasks))
    except KeyboardInterrupt:
        logger.info("🛑 Server stopped by user")
        # حفظ حالة الإغلاق
        shutdown_info = {
            'shutdown_time': datetime.now().isoformat(),
            'final_client_count': len(logger_instance.clients),
            'total_events_logged': len(logger_instance.connection_log)
        }
        with open('shutdown_info.json', 'w') as f:
            json.dump(shutdown_info, f, indent=2)
