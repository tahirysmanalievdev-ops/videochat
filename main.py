"""
Real-Time Chat + Video Calling - Complete Backend
Flask with Server-Sent Events (SSE)
"""

from flask import Flask, render_template, request, send_from_directory, jsonify, Response
import os
import uuid
import random
import json
import time
from datetime import datetime
import queue
import threading

app = Flask(__name__)
app.config['SECRET_KEY'] = 'your-secret-key-here'
app.config['UPLOAD_FOLDER'] = 'uploads'
app.config['MAX_CONTENT_LENGTH'] = 50 * 1024 * 1024

# Storage
# Structure: {user_id: {'username': str, 'avatar': str, 'queue': Queue}}
connected_users = {}  
lock = threading.Lock()

ALLOWED_EXTENSIONS = {'png', 'jpg', 'jpeg', 'gif', 'webp', 'mp4', 'webm', 'mov'}

def allowed_file(filename):
    return '.' in filename and filename.rsplit('.', 1)[1].lower() in ALLOWED_EXTENSIONS

def generate_username():
    adjectives = ['Swift', 'Brave', 'Clever', 'Quiet', 'Noble']
    nouns = ['Wolf', 'Eagle', 'Tiger', 'Phoenix', 'Dragon']
    return f"{random.choice(adjectives)}{random.choice(nouns)}{random.randint(10, 99)}"

def broadcast_message(message, exclude_user_id=None):
    with lock:
        for user_id, user_data in list(connected_users.items()):
            if exclude_user_id and user_id == exclude_user_id:
                continue
            try:
                user_data['queue'].put(message, block=False)
            except:
                pass

def send_to_user(user_id, message):
    with lock:
        if user_id in connected_users:
            try:
                connected_users[user_id]['queue'].put(message, block=False)
                return True
            except:
                pass
    return False

def get_user_list():
    with lock:
        return [
            {
                'user_id': uid, 
                'username': udata['username'], 
                'avatar': udata.get('avatar')
            } 
            for uid, udata in connected_users.items()
        ]

@app.route('/')
def index():
    return render_template('claude.html')

@app.route('/uploads/<filename>')
def uploaded_file(filename):
    return send_from_directory(app.config['UPLOAD_FOLDER'], filename)

@app.route('/upload', methods=['POST'])
def upload_file():
    if 'file' not in request.files: return jsonify({'error': 'No file'}), 400
    file = request.files['file']
    if not file: return jsonify({'error': 'No file'}), 400
    
    if allowed_file(file.filename):
        ext = file.filename.rsplit('.', 1)[1].lower()
        filename = f"{uuid.uuid4()}.{ext}"
        file.save(os.path.join(app.config['UPLOAD_FOLDER'], filename))
        return jsonify({'url': f"/uploads/{filename}"}), 200
    return jsonify({'error': 'Invalid type'}), 400

@app.route('/api/connect', methods=['POST'])
def connect():
    try:
        user_id = str(uuid.uuid4())
        
        # Handle Form Data (Username + Avatar File)
        username = request.form.get('username')
        if not username:
            username = generate_username()
            
        avatar_url = None
        if 'avatar' in request.files:
            file = request.files['avatar']
            if file and allowed_file(file.filename):
                ext = file.filename.rsplit('.', 1)[1].lower()
                filename = f"avatar_{user_id}.{ext}"
                file.save(os.path.join(app.config['UPLOAD_FOLDER'], filename))
                avatar_url = f"/uploads/{filename}"
        
        # Default avatar if none uploaded
        if not avatar_url:
            avatar_url = f"https://ui-avatars.com/api/?name={username}&background=random&color=fff&size=128"

        with lock:
            connected_users[user_id] = {
                'username': username,
                'avatar': avatar_url,
                'queue': queue.Queue()
            }

        return jsonify({'user_id': user_id, 'username': username, 'avatar': avatar_url})

    except Exception as e:
        print("CONNECT ERROR:", e)
        return jsonify({'error': str(e)}), 500

@app.route('/api/events/<user_id>')
def events(user_id):
    def event_stream():
        with lock:
            if user_id not in connected_users: return
            user_queue = connected_users[user_id]['queue']
            username = connected_users[user_id]['username']
            avatar = connected_users[user_id]['avatar']
        
        yield f"data: {json.dumps({'type': 'connected'})}\n\n"
        
        # Send user list to new user
        yield f"data: {json.dumps({'type': 'user_list', 'users': get_user_list()})}\n\n"

        # Broadcast join
        broadcast_message({
            'type': 'user_joined',
            'user_id': user_id,
            'username': username,
            'avatar': avatar,
            'message': f"{username} joined the chat"
        }, exclude_user_id=user_id)

        # Broadcast list update
        broadcast_message({'type': 'user_list', 'users': get_user_list()})
        
        try:
            while True:
                with lock:
                    if user_id not in connected_users: break
                try:
                    message = user_queue.get(timeout=30)
                    yield f"data: {json.dumps(message)}\n\n"
                except queue.Empty:
                    yield f"data: {json.dumps({'type': 'keepalive'})}\n\n"
        except GeneratorExit:
            with lock:
                if user_id in connected_users:
                    del connected_users[user_id]
                    broadcast_message({'type': 'user_left', 'username': username, 'message': f"{username} left"})
                    broadcast_message({'type': 'user_list', 'users': get_user_list()})
    
    return Response(event_stream(), mimetype='text/event-stream')

@app.route('/api/message', methods=['POST'])
def send_message():
    data = request.json
    user_id = data.get('user_id')
    msg_type = data.get('type')
    
    with lock:
        if user_id not in connected_users: return jsonify({'error': 'User not found'}), 404
        user_info = connected_users[user_id]
        username = user_info['username']
        avatar = user_info['avatar']

    # Common fields for messages
    base_msg = {
        'from_user_id': user_id,
        'username': username,
        'avatar': avatar,
        'timestamp': datetime.now().isoformat()
    }
    
    if msg_type == 'global_message':
        payload = {**base_msg, 'type': 'global_message', 'message': data.get('message', ''), 'media_url': data.get('media_url')}
        broadcast_message(payload)
        
    elif msg_type == 'private_message':
        payload = {**base_msg, 'type': 'private_message', 'to_user_id': data.get('to_user_id'), 'message': data.get('message', ''), 'media_url': data.get('media_url')}
        send_to_user(data.get('to_user_id'), payload)
        send_to_user(user_id, payload)
    
    # WebRTC Signaling
    elif msg_type in ['webrtc_offer', 'webrtc_answer', 'webrtc_ice_candidate', 'call_rejected', 'end_call']:
        payload = {**base_msg, **data} # Pass through all WebRTC data
        send_to_user(data.get('to_user_id'), payload)

    # New: Media State Update (Camera on/off)
    elif msg_type == 'media_update':
        payload = {
            'type': 'media_update',
            'from_user_id': user_id,
            'video_enabled': data.get('video_enabled', True),
            'audio_enabled': data.get('audio_enabled', True)
        }
        send_to_user(data.get('to_user_id'), payload)
    
    return jsonify({'success': True})

if __name__ == '__main__':
    os.makedirs(app.config['UPLOAD_FOLDER'], exist_ok=True)
    print("🚀 Server started on http://localhost:5000")
    app.run(host='0.0.0.0', port=5000, debug=True, threaded=True)