from flask import Flask, render_template, request, jsonify
import requests
import json
import os
from datetime import datetime, timedelta
import threading
import re
import sqlite3
from apscheduler.schedulers.background import BackgroundScheduler
from contextlib import contextmanager
from multiprocessing import shared_memory
import pickle
import fcntl

app = Flask(__name__)

API_URL = "https://i.sjtu.edu.cn/cjlrjg/cjlrjg_cxCjlrjg.html?doType=query&xnm=2025&xqm=3&queryModel.showCount=5000"
LOCAL_DATA_FILE = "course_data.json"
DATABASE_FILE = "tracking.db"
CACHE_LOCK_FILE = "/tmp/grade_tracker_cache.lock"
SHARED_MEMORY_NAME = "grade_tracker_cache"
SHARED_MEMORY_SIZE = 10 * 1024 * 1024  # 10MB

# 系统状态
system_status = {
    'is_running': False,
    'lock': threading.Lock()
}

# ==================== Shared Memory Cache Functions ====================

def cleanup_shared_memory():
    """彻底销毁共享内存"""
    try:
        shm = shared_memory.SharedMemory(name=SHARED_MEMORY_NAME)
        shm.close()
        shm.unlink()
        print(f"[{datetime.now()}] Shared memory '{SHARED_MEMORY_NAME}' unlinked successfully.")
    except FileNotFoundError:
        pass
    except Exception as e:
        print(f"Error during shm cleanup: {e}")

def get_or_create_shared_memory():
    """Get existing or create new shared memory segment"""
    try:
        # Try to open existing shared memory
        shm = shared_memory.SharedMemory(name=SHARED_MEMORY_NAME)
        return shm
    except FileNotFoundError:
        # Create new shared memory if it doesn't exist
        shm = shared_memory.SharedMemory(name=SHARED_MEMORY_NAME, create=True, size=SHARED_MEMORY_SIZE)
        # Initialize with empty cache
        empty_cache = {'ungraded_data': None, 'timestamp': None}
        data = pickle.dumps(empty_cache)
        size_bytes = len(data).to_bytes(4, byteorder='big')
        shm.buf[:4] = size_bytes
        shm.buf[4:4+len(data)] = data
        return shm

@contextmanager
def cache_lock():
    """Context manager for cache file lock"""
    lock_file = open(CACHE_LOCK_FILE, 'w')
    try:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
        yield
    finally:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
        lock_file.close()

def write_cache(ungraded_data, timestamp):
    """Write cache data to shared memory"""
    cache_data = {
        'ungraded_data': ungraded_data,
        'timestamp': timestamp
    }

    with cache_lock():
        shm = get_or_create_shared_memory()
        try:
            data = pickle.dumps(cache_data)
            if len(data) > SHARED_MEMORY_SIZE - 4:
                print(f"Warning: Cache data too large ({len(data)} bytes), truncating...")
                # Fallback: store minimal data
                minimal_cache = {
                    'ungraded_data': {'items': []},
                    'timestamp': timestamp
                }
                data = pickle.dumps(minimal_cache)

            size_bytes = len(data).to_bytes(4, byteorder='big')
            shm.buf[:4] = size_bytes
            shm.buf[4:4+len(data)] = data
        finally:
            shm.close()

def read_cache():
    """Read cache data from shared memory"""
    with cache_lock():
        try:
            shm = get_or_create_shared_memory()
            try:
                size = int.from_bytes(bytes(shm.buf[:4]), byteorder='big')
                if size == 0 or size > SHARED_MEMORY_SIZE:
                    return {'ungraded_data': None, 'timestamp': None}

                data = bytes(shm.buf[4:4+size])
                cache_data = pickle.loads(data)
                return cache_data
            finally:
                shm.close()
        except Exception as e:
            print(f"Error reading cache: {e}")
            return {'ungraded_data': None, 'timestamp': None}

# ==================== Database Functions ====================

@contextmanager
def get_db():
    """Database connection context manager"""
    conn = sqlite3.connect(DATABASE_FILE)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
    finally:
        conn.close()

def init_database():
    """Initialize database tables"""
    with get_db() as conn:
        cursor = conn.cursor()

        # Status transitions table
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS status_transitions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                course_id TEXT NOT NULL,
                course_name TEXT,
                teacher TEXT,
                previous_status TEXT,
                current_status TEXT NOT NULL,
                timestamp DATETIME NOT NULL,
                UNIQUE(course_id, timestamp)
            )
        ''')

        # Historical trend data table
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS trend_data (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp DATETIME NOT NULL,
                pending_count INTEGER NOT NULL,
                entered_count INTEGER NOT NULL
            )
        ''')

        # Create indexes for faster queries
        cursor.execute('''
            CREATE INDEX IF NOT EXISTS idx_course_id
            ON status_transitions(course_id)
        ''')

        cursor.execute('''
            CREATE INDEX IF NOT EXISTS idx_timestamp
            ON trend_data(timestamp)
        ''')

        conn.commit()

def record_status_transition(course_id, course_name, teacher, previous_status, current_status):
    """Record a status transition to the database"""
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute('''
            INSERT OR IGNORE INTO status_transitions
            (course_id, course_name, teacher, previous_status, current_status, timestamp)
            VALUES (?, ?, ?, ?, ?, ?)
        ''', (course_id, course_name, teacher, previous_status, current_status, datetime.now()))
        conn.commit()

def record_trend_data(pending_count, entered_count):
    """Record trend data to the database"""
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute('''
            INSERT INTO trend_data (timestamp, pending_count, entered_count)
            VALUES (?, ?, ?)
        ''', (datetime.now(), pending_count, entered_count))
        conn.commit()

def get_course_entry_timestamp(course_id):
    """Get the timestamp when a course was entered"""
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute('''
            SELECT timestamp, course_name, teacher
            FROM status_transitions
            WHERE course_id = ? AND current_status = 'graded'
            ORDER BY timestamp ASC
            LIMIT 1
        ''', (course_id,))
        row = cursor.fetchone()
        if row:
            return {
                'course_id': course_id,
                'timestamp': row['timestamp'],
                'course_name': row['course_name'],
                'teacher': row['teacher']
            }
        return None

def get_trend_data(hours=24):
    """Get trend data for the last N hours"""
    with get_db() as conn:
        cursor = conn.cursor()
        since = datetime.now() - timedelta(hours=hours)
        cursor.execute('''
            SELECT timestamp, pending_count, entered_count
            FROM trend_data
            WHERE timestamp >= ?
            ORDER BY timestamp ASC
        ''', (since,))
        return [dict(row) for row in cursor.fetchall()]

# ==================== Helper Functions ====================

def load_local_courses():
    """Load local course data from JSON file"""
    try:
        if os.path.exists(LOCAL_DATA_FILE):
            with open(LOCAL_DATA_FILE, 'r', encoding='utf-8') as f:
                data = json.load(f)
                return data.get('items', [])
        return []
    except Exception as e:
        print(f"Error loading local data: {e}")
        return []

def extract_class_id(code):
    """Extract class ID from course code"""
    if not code:
        return ""

    code = re.sub(r'\(教学班\).*$', '', code).strip()
    match = re.search(r'\([\d-]+\)-[A-Z]+\d+[A-Z]*\d*-\d+', code.upper())

    if match:
        return match.group(0)

    return code.strip()

def fetch_ungraded_courses():
    """Fetch ungraded courses from external API"""
    try:
        response = requests.get(API_URL, timeout=10)
        response.raise_for_status()
        data = response.json()
        return data
    except Exception as e:
        print(f"Error fetching ungraded courses: {e}")
        return {"items": []}

def create_ungraded_set(ungraded_items):
    """Create a set of ungraded course IDs"""
    ungraded_set = set()
    for item in ungraded_items:
        code = extract_class_id(item.get('kh', ''))
        if code:
            ungraded_set.add(code)
    return ungraded_set

# ==================== Background Polling Task ====================

def background_poll_task():
    """Background task that polls the API every 30 seconds"""
    with system_status['lock']:
        if system_status['is_running']:
            return  # Already running, skip this execution
        system_status['is_running'] = True

    try:
        print(f"[{datetime.now()}] Starting background poll...")

        # Fetch ungraded courses from API
        ungraded_data = fetch_ungraded_courses()
        ungraded_items = ungraded_data.get('items', [])

        if not ungraded_items:
            print(f"[{datetime.now()}] Warning: API returned empty list. Skipping this poll to prevent false positives.")
            return
        ungraded_set = create_ungraded_set(ungraded_items)

        # Update cache in shared memory
        write_cache(ungraded_data, datetime.now())

        # Load local courses
        local_items = load_local_courses()

        # Track status changes
        entered_count = 0
        for item in local_items:
            item_class_id = extract_class_id(item.get('jxbmc', ''))
            if not item_class_id:
                continue

            is_ungraded = item_class_id in ungraded_set
            current_status = 'ungraded' if is_ungraded else 'graded'

            if current_status == 'graded':
                entered_count += 1
                # Check if this is a new transition from ungraded to graded
                # We only record if we haven't recorded this transition before
                existing = get_course_entry_timestamp(item_class_id)
                if existing is None:
                    # This is the first time we see it as graded, record it
                    record_status_transition(
                        course_id=item_class_id,
                        course_name=item.get('kcmc', ''),
                        teacher=(item.get('jsxx') or item.get('rkjs', '')).split('/')[1]
                               if (item.get('jsxx') or item.get('rkjs', '')) and '/' in (item.get('jsxx') or item.get('rkjs', ''))
                               else (item.get('jsxx') or item.get('rkjs', '')),
                        previous_status='ungraded',
                        current_status='graded'
                    )

        # Record trend data
        pending_count = len(ungraded_set)
        record_trend_data(pending_count, entered_count)

        print(f"[{datetime.now()}] Background poll completed. Pending: {pending_count}, Entered: {entered_count}")

    except Exception as e:
        print(f"Error in background poll: {e}")
    finally:
        with system_status['lock']:
            system_status['is_running'] = False

# ==================== API Endpoints ====================

@app.route('/')
def index():
    """Render the main page"""
    return render_template('index.html')

@app.route('/api/courses', methods=['GET'])
def get_courses():
    """Get course list with filtering and pagination"""
    # Load local course data
    local_items = load_local_courses()

    # Get cached ungraded data from shared memory
    cache_data = read_cache()
    ungraded_data = cache_data.get('ungraded_data')
    if ungraded_data is None:
        ungraded_data = {"items": []}

    ungraded_items = ungraded_data.get('items', [])
    ungraded_set = create_ungraded_set(ungraded_items)

    # Get filter parameters
    grade = request.args.get('grade', '').strip()
    course_code = request.args.get('course_code', '').strip()
    teacher = request.args.get('teacher', '').strip()
    course_name = request.args.get('course_name', '').strip()
    department = request.args.get('department', '').strip()
    status = request.args.get('status', '').strip()

    # Get pagination parameters
    page = int(request.args.get('page', 1))
    page_size = int(request.args.get('page_size', 25))

    # Filter logic
    filtered_items = []
    for item in local_items:
        # Grade filter
        if grade and grade not in str(item.get('nj', '')):
            continue

        # Course code filter
        if course_code:
            item_code = item.get('jxbmc', '') or item.get('kcdm', '')
            if course_code.upper() not in item_code.upper():
                continue

        # Teacher filter
        if teacher:
            teacher_info = item.get('jsxx', '') or item.get('rkjs', '')
            if teacher not in teacher_info:
                continue

        # Course name filter
        if course_name and course_name not in item.get('kcmc', ''):
            continue

        # Department filter
        if department and department not in item.get('kkbm', ''):
            continue

        # Check grading status
        item_class_id = extract_class_id(item.get('jxbmc', ''))
        is_ungraded = item_class_id in ungraded_set

        # Status filter
        if status:
            if status == 'ungraded' and not is_ungraded:
                continue
            if status == 'graded' and is_ungraded:
                continue

        # Add status marker
        item_copy = item.copy()
        item_copy['grading_status'] = 'ungraded' if is_ungraded else 'graded'
        item_copy['course_id'] = item_class_id
        filtered_items.append(item_copy)

    # Calculate pagination
    total = len(filtered_items)
    total_pages = (total + page_size - 1) // page_size if total > 0 else 1
    start = (page - 1) * page_size
    end = start + page_size

    return jsonify({
        'total': total,
        'page': page,
        'page_size': page_size,
        'total_pages': total_pages,
        'items': filtered_items[start:end],
        'ungraded_count': len(ungraded_set)
    })

@app.route('/api/course/<path:course_id>/timestamp', methods=['GET'])
def get_course_timestamp(course_id):
    """Get the entry timestamp for a specific course"""
    timestamp_data = get_course_entry_timestamp(course_id)
    if timestamp_data:
        return jsonify(timestamp_data)
    else:
        return jsonify({'error': 'No entry timestamp found for this course'}), 404

@app.route('/api/trends', methods=['GET'])
def get_trends():
    """Get historical trend data"""
    hours = int(request.args.get('hours', 24))
    trend_data = get_trend_data(hours)
    return jsonify({
        'trends': trend_data,
        'hours': hours
    })

@app.route('/api/system/status', methods=['GET'])
def get_system_status():
    """Get system status and metadata"""
    cache_data = read_cache()
    timestamp = cache_data.get('timestamp')
    last_update = timestamp
    next_update = last_update + timedelta(seconds=30) if last_update else None

    now = datetime.now()

    response = {
        'current_time': now.isoformat(),
        'last_update': last_update.isoformat() if last_update else None,
        'next_update': next_update.isoformat() if next_update else None,
        'seconds_since_update': int((now - last_update).total_seconds()) if last_update else None,
        'seconds_until_next': int((next_update - now).total_seconds()) if next_update else None
    }

    return jsonify(response)

# ==================== Initialization ====================

def initialize_app():
    """Initialize the application"""
    print("Initializing database...")
    init_database()

    # Check if we should start the scheduler
    # Only start scheduler in one worker using a lock file
    import fcntl
    lock_file_path = "/tmp/grade_tracker_scheduler.lock"

    try:
        lock_file = open(lock_file_path, 'w')
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)

        print("Starting background scheduler in this worker...")
        scheduler = BackgroundScheduler()
        scheduler.add_job(
            func=background_poll_task,
            trigger='interval',
            seconds=30,
            id='poll_task',
            name='Poll external API every 30 seconds',
            replace_existing=True
        )
        scheduler.start()

        # Run the first poll immediately
        print("Running initial poll...")
        background_poll_task()

        print("Scheduler started successfully in this worker!")

        # Keep the lock file open to maintain the lock
        import atexit
        atexit.register(lambda: fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN))
        atexit.register(cleanup_shared_memory)

    except IOError:
        print("Scheduler already running in another worker, skipping...")

    print("Application initialized successfully!")

# Initialize database and scheduler when module is loaded
# This ensures it works with both gunicorn and direct execution
initialize_app()

# ==================== Main ====================

if __name__ == '__main__':
    try:
        app.run(host='127.0.0.1', port=5000, debug=True, use_reloader=False)
    except (KeyboardInterrupt, SystemExit):
        print("Shutting down...")
