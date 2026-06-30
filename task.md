## Improve the Grade Entry Status project

**Current Project Context:**
I have an existing Grade Entry Status Tracking system built with **Python Flask** (Backend) and a basic HTML/JS frontend.

* **Current Logic:** The system polls an external API to check if courses are "Entered" or "Pending."
* **Current State:** It works but relies on on-demand updates, which causes latency and lacks historical data tracking.

**Task:** Help me refactor the architecture and implement the following 5 improvements:

### 1. Status Transition Tracking (Timestamping)

Currently, we only see the real-time status. I need to implement logic to **detect and record the exact timestamp** when a course changes from "Pending" to "Entered."

* If a course is already "Entered" at the first check, ignore it.
* This data must be persisted (e.g., SQLite or a JSON file) and exposed via an API.

### 2. Optimized Polling & Caching Logic

Instead of updating the cache when a user visits, move to a **proactive background task**:

* Implement a background worker (e.g., using `APScheduler` or a simple threading loop) to poll the external API every **30 seconds**.
* The worker should fetch the list of "Pending" courses and update the local cache/database.
* This is intended to reduce user-facing latency and support Feature 1.

### 3. Historical Trend Data

Since we are now polling periodically, I want to record the **total count of "Pending" courses** over time.

* Save the count and timestamp at each polling interval.
* Create an endpoint (e.g., `/api/trends`) that returns this time-series data for visualization.

### 4. Frontend Enhancements (UI/UX)

Modify the frontend to accommodate the new data:

* **On-demand Details:** For each course, add a way to view its "Entry Timestamp." To save resources, do not fetch this for all items at once; fetch it only when the user interacts (e.g., a tooltip or click).
* **Sync Status:** Display "Last Updated: X seconds ago" and "Next Update in: Y seconds."
* **Data Visualization:** Integrate a chart (e.g., Chart.js or ECharts) to visualize the downward trend of "Pending" courses over time.

### 5. Architectural Refactoring (Decoupling)

The current backend has all logic under a single route. I need to **decouple the API endpoints** to improve maintainability:

* Separate the concerns: `Status Check`, `Historical Trends`, and `System Metadata` should have their own RESTful endpoints.
* Ensure the frontend uses these specific endpoints for cleaner data fetching.

**Output Requirements:**
Just modify or write code in this project, no need to test or write document.