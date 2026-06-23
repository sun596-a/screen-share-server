import asyncio
import json
import uuid
from datetime import datetime
from typing import Dict
import websockets
from websockets.server import serve

class Room:
    def __init__(self, room_id, creator, room_name=""):
        self.id = room_id
        self.creator = creator
        self.name = room_name or f"房间_{room_id}"
        self.host = creator
        self.participants = {}
        self.is_sharing = False
        
    def to_dict(self):
        return {
            "id": self.id,
            "name": self.name,
            "host_name": self.participants.get(self.host, {}).get("name", self.host),
            "participant_count": len(self.participants),
            "is_sharing": self.is_sharing,
        }

class SignalingServer:
    def __init__(self):
        self.rooms = {}
        self.connections = {}
        self.user_rooms = {}
        self.user_names = {}
        
    async def handle(self, websocket):
        user_id = str(uuid.uuid4())[:8]
        self.connections[user_id] = websocket
        self.user_names[user_id] = f"用户_{user_id}"
        
        try:
            await websocket.send(json.dumps({
                "type": "welcome",
                "user_id": user_id,
                "user_name": self.user_names[user_id]
            }))
            await self.broadcast_rooms()
            
            async for message in websocket:
                try:
                    data = json.loads(message)
                    msg_type = data.get("type")
                    
                    if msg_type == "set_name":
                        self.user_names[user_id] = data.get("name", self.user_names[user_id])
                        
                    elif msg_type == "create_room":
                        room_id = str(uuid.uuid4())[:6]
                        room_name = data.get("room_name", f"房间_{room_id}")
                        room = Room(room_id, user_id, room_name)
                        room.participants[user_id] = {"name": self.user_names[user_id], "role": "host"}
                        self.rooms[room_id] = room
                        self.user_rooms[user_id] = room_id
                        await websocket.send(json.dumps({
                            "type": "room_created",
                            "room_id": room_id,
                            "room": room.to_dict()
                        }))
                        await self.broadcast_rooms()
                        
                    elif msg_type == "join_room":
                        room_id = data.get("room_id")
                        if room_id in self.rooms:
                            room = self.rooms[room_id]
                            room.participants[user_id] = {"name": self.user_names[user_id], "role": "member"}
                            self.user_rooms[user_id] = room_id
                            await websocket.send(json.dumps({
                                "type": "room_joined",
                                "room_id": room_id,
                                "room": room.to_dict()
                            }))
                            if room.host in self.connections:
                                await self.connections[room.host].send(json.dumps({
                                    "type": "user_joined",
                                    "user_name": self.user_names[user_id]
                                }))
                            await self.broadcast_rooms()
                        else:
                            await websocket.send(json.dumps({"type": "error", "message": "房间不存在"}))
                            
                    elif msg_type == "leave_room":
                        room_id = self.user_rooms.pop(user_id, None)
                        if room_id and room_id in self.rooms:
                            room = self.rooms[room_id]
                            room.participants.pop(user_id, None)
                            if not room.participants:
                                del self.rooms[room_id]
                            elif room.host == user_id:
                                room.host = list(room.participants.keys())[0]
                                room.participants[room.host]["role"] = "host"
                                if room.host in self.connections:
                                    await self.connections[room.host].send(json.dumps({"type": "became_host"}))
                            await self.broadcast_rooms()
                            
                    elif msg_type == "start_sharing":
                        room_id = self.user_rooms.get(user_id)
                        if room_id and room_id in self.rooms:
                            self.rooms[room_id].is_sharing = True
                            for uid in self.rooms[room_id].participants:
                                if uid != user_id and uid in self.connections:
                                    await self.connections[uid].send(json.dumps({"type": "sharing_started"}))
                            await self.broadcast_rooms()
                            
                    elif msg_type == "stop_sharing":
                        room_id = self.user_rooms.get(user_id)
                        if room_id and room_id in self.rooms:
                            self.rooms[room_id].is_sharing = False
                            for uid in self.rooms[room_id].participants:
                                if uid != user_id and uid in self.connections:
                                    await self.connections[uid].send(json.dumps({"type": "sharing_stopped"}))
                            await self.broadcast_rooms()
                            
                    elif msg_type == "get_rooms":
                        await self.broadcast_rooms()
                        
                    elif msg_type == "video_frame":
                        room_id = self.user_rooms.get(user_id)
                        if room_id and room_id in self.rooms:
                            frame_data = data.get("data", "")
                            for uid in self.rooms[room_id].participants:
                                if uid != user_id and uid in self.connections:
                                    try:
                                        await self.connections[uid].send(json.dumps({
                                            "type": "video_frame",
                                            "data": frame_data
                                        }))
                                    except:
                                        pass
                except:
                    pass
        except:
            pass
        finally:
            self.connections.pop(user_id, None)
            room_id = self.user_rooms.pop(user_id, None)
            if room_id and room_id in self.rooms:
                self.rooms[room_id].participants.pop(user_id, None)
                if not self.rooms[room_id].participants:
                    del self.rooms[room_id]
            await self.broadcast_rooms()
            
    async def broadcast_rooms(self):
        rooms = [r.to_dict() for r in self.rooms.values() if r.participants]
        msg = json.dumps({"type": "rooms_list", "rooms": rooms})
        for ws in list(self.connections.values()):
            try:
                await ws.send(msg)
            except:
                pass

async def main():
    server = SignalingServer()
    port = int(os.environ.get("PORT", 8765))
    async with serve(server.handle, "0.0.0.0", port):
        print(f"服务器运行在端口 {port}")
        await asyncio.Future()

if __name__ == "__main__":
    import os
    asyncio.run(main())
