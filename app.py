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

API_URL = "https://i.sjtu.edu.cn/cjlrjg/cjlrjg_cxCjlrjg.html?doType=query&xnm=2025&xqm=12&queryModel.showCount=5000"
LOCAL_DATA_FILE = "course_data.json"
DATABASE_FILE = "tracking.db"
CACHE_LOCK_FILE = "/tmp/grade_tracker_cache.lock"
SHARED_MEMORY_NAME = "grade_tracker_cache"
SHARED_MEMORY_SIZE = 10 * 1024 * 1024  # 10MB
GRADED_CONFIRMATION_POLLS = 3
SUSPICIOUS_DROP_RATIO = 0.5
SUSPICIOUS_DROP_MIN_DELTA = 50
SUSPICIOUS_DROP_CONFIRM_POLLS = 3

# 系统状态
system_status = {
    'is_running': False,
    'suspicious_drop_count': 0,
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

        # Current observed status for each course. A course is only given a
        # known entry timestamp after it was previously observed as ungraded.
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS course_status (
                course_id TEXT PRIMARY KEY,
                course_name TEXT,
                teacher TEXT,
                current_status TEXT NOT NULL,
                entry_timestamp DATETIME,
                entry_timestamp_known INTEGER NOT NULL DEFAULT 0,
                candidate_graded_count INTEGER NOT NULL DEFAULT 0,
                first_seen_at DATETIME NOT NULL,
                last_observed_at DATETIME NOT NULL,
                last_seen_ungraded_at DATETIME,
                last_seen_graded_at DATETIME,
                updated_at DATETIME NOT NULL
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

        cursor.execute('''
            CREATE INDEX IF NOT EXISTS idx_course_status_current_status
            ON course_status(current_status)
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

def get_all_course_statuses():
    """Get current observed status records keyed by course_id"""
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute('SELECT * FROM course_status')
        return {row['course_id']: dict(row) for row in cursor.fetchall()}

def get_course_entry_timestamp(course_id):
    """Get the timestamp when a course was entered"""
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute('''
            SELECT course_id, entry_timestamp, entry_timestamp_known, course_name,
                   teacher, current_status, last_seen_graded_at
            FROM course_status
            WHERE course_id = ?
        ''', (course_id,))
        row = cursor.fetchone()
        if not row or row['current_status'] != 'graded':
            return None

        return {
            'course_id': row['course_id'],
            'timestamp': row['entry_timestamp'],
            'timestamp_known': bool(row['entry_timestamp_known']),
            'course_name': row['course_name'],
            'teacher': row['teacher'],
            'status': row['current_status'],
            'observed_at': row['last_seen_graded_at']
        }

def update_course_observations(local_items, ungraded_set):
    """Update durable course status from one trusted poll result."""
    now = datetime.now()
    statuses = get_all_course_statuses()
    entered_count = 0
    confirmed_new_entries = 0
    retracted_count = 0

    with get_db() as conn:
        cursor = conn.cursor()

        for item in local_items:
            course_id = extract_class_id(item.get('jxbmc', ''))
            if not course_id:
                continue

            course_name = item.get('kcmc', '')
            teacher_info = item.get('jsxx') or item.get('rkjs', '')
            teacher = (
                teacher_info.split('/')[1]
                if teacher_info and '/' in teacher_info
                else teacher_info
            )
            previous = statuses.get(course_id)
            observed_ungraded = course_id in ungraded_set

            if previous is None:
                status = 'ungraded' if observed_ungraded else 'graded'
                candidate_graded_count = 0 if observed_ungraded else GRADED_CONFIRMATION_POLLS
                last_seen_ungraded_at = now if observed_ungraded else None
                last_seen_graded_at = None if observed_ungraded else now

                cursor.execute('''
                    INSERT INTO course_status (
                        course_id, course_name, teacher, current_status,
                        entry_timestamp, entry_timestamp_known,
                        candidate_graded_count, first_seen_at, last_observed_at,
                        last_seen_ungraded_at, last_seen_graded_at, updated_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ''', (
                    course_id, course_name, teacher, status, None, 0,
                    candidate_graded_count, now, now,
                    last_seen_ungraded_at, last_seen_graded_at, now
                ))

                if status == 'graded':
                    entered_count += 1
                continue

            previous_status = previous['current_status']

            if observed_ungraded:
                if previous_status == 'graded':
                    retracted_count += 1
                    cursor.execute('''
                        INSERT OR IGNORE INTO status_transitions
                        (course_id, course_name, teacher, previous_status, current_status, timestamp)
                        VALUES (?, ?, ?, ?, ?, ?)
                    ''', (course_id, course_name, teacher, 'graded', 'ungraded', now))

                cursor.execute('''
                    UPDATE course_status
                    SET course_name = ?, teacher = ?, current_status = 'ungraded',
                        entry_timestamp = NULL, entry_timestamp_known = 0,
                        candidate_graded_count = 0,
                        last_observed_at = ?, last_seen_ungraded_at = ?,
                        updated_at = ?
                    WHERE course_id = ?
                ''', (course_name, teacher, now, now, now, course_id))
                continue

            candidate_graded_count = int(previous['candidate_graded_count'] or 0) + 1
            if previous_status == 'ungraded' and candidate_graded_count >= GRADED_CONFIRMATION_POLLS:
                entered_count += 1
                confirmed_new_entries += 1
                cursor.execute('''
                    INSERT OR IGNORE INTO status_transitions
                    (course_id, course_name, teacher, previous_status, current_status, timestamp)
                    VALUES (?, ?, ?, ?, ?, ?)
                ''', (course_id, course_name, teacher, 'ungraded', 'graded', now))
                cursor.execute('''
                    UPDATE course_status
                    SET course_name = ?, teacher = ?, current_status = 'graded',
                        entry_timestamp = ?, entry_timestamp_known = 1,
                        candidate_graded_count = ?,
                        last_observed_at = ?, last_seen_graded_at = ?,
                        updated_at = ?
                    WHERE course_id = ?
                ''', (
                    course_name, teacher, now, candidate_graded_count,
                    now, now, now, course_id
                ))
            else:
                if previous_status == 'graded':
                    entered_count += 1

                cursor.execute('''
                    UPDATE course_status
                    SET course_name = ?, teacher = ?,
                        candidate_graded_count = ?,
                        last_observed_at = ?, last_seen_graded_at = ?,
                        updated_at = ?
                    WHERE course_id = ?
                ''', (
                    course_name, teacher, candidate_graded_count,
                    now, now, now, course_id
                ))

        conn.commit()

    return {
        'entered_count': entered_count,
        'confirmed_new_entries': confirmed_new_entries,
        'retracted_count': retracted_count
    }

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

def extract_teacher_names(item):
    """Extract readable teacher names from course metadata."""
    teacher_info = item.get('jsxx') or item.get('rkjs') or ''
    if not teacher_info:
        return []

    names = []
    for part in teacher_info.split(';'):
        fields = [field.strip() for field in part.split('/') if field.strip()]
        if len(fields) >= 2:
            names.append(fields[1])
        elif part.strip():
            names.append(part.strip())
    return names

def get_item_grading_status(item, course_statuses, cache_ready, ungraded_set):
    """Resolve grading status for one teaching class."""
    class_id = extract_class_id(item.get('jxbmc', ''))
    known_status = course_statuses.get(class_id)
    if known_status:
        grading_status = known_status['current_status']
    elif cache_ready:
        grading_status = 'ungraded' if class_id in ungraded_set else 'unknown'
    else:
        grading_status = 'unknown'

    return class_id, known_status, grading_status

def calculate_overall_status(status_counts):
    """Calculate course-level status from teaching-class status counts."""
    graded_count = status_counts.get('graded', 0)
    ungraded_count = status_counts.get('ungraded', 0)
    unknown_count = status_counts.get('unknown', 0)

    if graded_count > 0 and ungraded_count == 0 and unknown_count == 0:
        return 'graded'
    if ungraded_count > 0 and graded_count == 0 and unknown_count == 0:
        return 'ungraded'
    if unknown_count > 0 and graded_count == 0 and ungraded_count == 0:
        return 'unknown'
    return 'partial'

def aggregate_courses_by_code(items, course_statuses, cache_ready, ungraded_set):
    """Aggregate teaching-class rows into course-code rows for display."""
    grouped = {}

    for item in items:
        class_id, known_status, grading_status = get_item_grading_status(
            item, course_statuses, cache_ready, ungraded_set
        )
        course_code = (item.get('kcdm') or class_id or item.get('jxbmc') or '').strip()
        if not course_code:
            continue

        if course_code not in grouped:
            grouped[course_code] = {
                'course_code': course_code,
                'course_name': item.get('kcmc', ''),
                'departments': set(),
                'grades': set(),
                'credits': set(),
                'teachers': set(),
                'class_count': 0,
                'graded_count': 0,
                'ungraded_count': 0,
                'unknown_count': 0,
                'total_students': 0,
                'classes': []
            }

        course = grouped[course_code]
        course['class_count'] += 1
        course[f'{grading_status}_count'] += 1

        if item.get('kkbm'):
            course['departments'].add(str(item.get('kkbm')))
        if item.get('nj'):
            course['grades'].add(str(item.get('nj')))
        if item.get('xf'):
            course['credits'].add(str(item.get('xf')))
        for teacher_name in extract_teacher_names(item):
            course['teachers'].add(teacher_name)

        try:
            course['total_students'] += int(item.get('xkrs') or 0)
        except (TypeError, ValueError):
            pass

        class_item = item.copy()
        class_item['course_id'] = class_id
        class_item['grading_status'] = grading_status
        class_item['teachers'] = extract_teacher_names(item)
        if known_status:
            class_item['entry_timestamp_known'] = bool(known_status['entry_timestamp_known'])
        course['classes'].append(class_item)

    aggregated_items = []
    for course in grouped.values():
        course['overall_status'] = calculate_overall_status({
            'graded': course['graded_count'],
            'ungraded': course['ungraded_count'],
            'unknown': course['unknown_count']
        })
        course['teachers'] = sorted(course['teachers'])
        course['departments'] = sorted(course['departments'])
        course['grades'] = sorted(course['grades'])
        course['credits'] = sorted(course['credits'])
        course['classes'].sort(key=lambda class_item: class_item.get('jxbmc', ''))
        aggregated_items.append(course)

    aggregated_items.sort(key=lambda course: course['course_code'])
    return aggregated_items

def should_accept_poll_result(new_ungraded_count):
    """Reject likely partial API responses before they affect status tracking."""
    cache_data = read_cache()
    previous_data = cache_data.get('ungraded_data')
    if previous_data is None:
        return True

    previous_count = len(create_ungraded_set(previous_data.get('items', [])))
    drop = previous_count - new_ungraded_count
    suspicious = (
        previous_count > 0 and
        drop >= SUSPICIOUS_DROP_MIN_DELTA and
        new_ungraded_count < previous_count * SUSPICIOUS_DROP_RATIO
    )

    if not suspicious:
        system_status['suspicious_drop_count'] = 0
        return True

    system_status['suspicious_drop_count'] += 1
    if system_status['suspicious_drop_count'] >= SUSPICIOUS_DROP_CONFIRM_POLLS:
        print(
            f"[{datetime.now()}] Accepting large pending-count drop after "
            f"{system_status['suspicious_drop_count']} repeated polls: "
            f"{previous_count} -> {new_ungraded_count}"
        )
        system_status['suspicious_drop_count'] = 0
        return True

    print(
        f"[{datetime.now()}] Suspicious pending-count drop skipped: "
        f"{previous_count} -> {new_ungraded_count} "
        f"({system_status['suspicious_drop_count']}/{SUSPICIOUS_DROP_CONFIRM_POLLS})"
    )
    return False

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
        if not should_accept_poll_result(len(ungraded_set)):
            return

        # Update cache in shared memory
        write_cache(ungraded_data, datetime.now())

        # Load local courses
        local_items = load_local_courses()

        observation_stats = update_course_observations(local_items, ungraded_set)
        entered_count = observation_stats['entered_count']

        # Record trend data
        pending_count = len(ungraded_set)
        record_trend_data(pending_count, entered_count)

        print(
            f"[{datetime.now()}] Background poll completed. "
            f"Pending: {pending_count}, Entered: {entered_count}, "
            f"Confirmed new entries: {observation_stats['confirmed_new_entries']}, "
            f"Retracted: {observation_stats['retracted_count']}"
        )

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
    cache_ready = ungraded_data is not None
    ungraded_items = ungraded_data.get('items', []) if cache_ready else []
    ungraded_set = create_ungraded_set(ungraded_items)
    course_statuses = get_all_course_statuses()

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

    # Filter teaching-class rows first, then aggregate them by course code.
    filtered_class_items = []
    for item in local_items:
        # Grade filter
        if grade and grade not in str(item.get('nj', '')):
            continue

        # Course code filter
        if course_code:
            item_code = ' '.join([
                str(item.get('kcdm', '')),
                str(item.get('jxbmc', ''))
            ])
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

        filtered_class_items.append(item)

    aggregated_items = aggregate_courses_by_code(
        filtered_class_items, course_statuses, cache_ready, ungraded_set
    )

    if status:
        status_filtered_items = []
        for item in aggregated_items:
            overall_status = item['overall_status']
            # "未录入" at course level means there is still work left, so it
            # includes partially-entered courses.
            if status == 'ungraded' and overall_status not in ('ungraded', 'partial'):
                continue
            if status == 'graded' and overall_status != 'graded':
                continue
            status_filtered_items.append(item)
        aggregated_items = status_filtered_items

    course_ungraded_count = None
    if cache_ready:
        all_aggregated_items = aggregate_courses_by_code(
            local_items, course_statuses, cache_ready, ungraded_set
        )
        course_ungraded_count = sum(
            1 for item in all_aggregated_items
            if item['overall_status'] in ('ungraded', 'partial')
        )

    # Calculate pagination
    total = len(aggregated_items)
    total_pages = (total + page_size - 1) // page_size if total > 0 else 1
    start = (page - 1) * page_size
    end = start + page_size

    return jsonify({
        'total': total,
        'page': page,
        'page_size': page_size,
        'total_pages': total_pages,
        'items': aggregated_items[start:end],
        'ungraded_count': course_ungraded_count,
        'class_ungraded_count': len(ungraded_set) if cache_ready else None,
        'cache_ready': cache_ready,
        'aggregation': 'course_code'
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
