| Luồng giao tiếp | Giao thức | Topic | Endpoint | Chức năng |
| ----------------| --------- | ----- | ----------------- | -----------|
| Node → Pi | MQTT (Local) | local/node/+/heartbeat | Báo trạng thái sống/chết của Node|
| Node → Pi | MQTT (Local) | local/node/+/data | Gửi dữ liệu JSON (nhiệt độ, độ ẩm...).|
| Pi → Node | MQTT (Local) | local/pi/+/control | "Điều khiển thiết bị (bơm, chế độ...)." |
| Pi → Server | REST API | POST api/pi/heartbeat | Báo Server là Pi còn sống |
| Pi → Server | REST API | POST api/data/sync | Đẩy dữ liệu từ SQLite lên Server Cloud.|
| Pi → Server | REST API | POST api/data/realtime | Luồng Real-time (1 phút) |
| Pi → Server | REST API | POST api/data/analytics | Luồng Analytics & AI (15 phút) |
| Server → Pi | MQTT (Cloud) | server/pi/+/control | Server ra lệnh cho Pi (ví dụ: đổi cấu hình)|
| Server → Pi | MQTT (Cloud) | server/pi/+/notify | Server gửi thông báo cho pi như có phiên bản cập nhập |


flutter giao tiếp server : sẽ cập nhập thêm

/api/nodes/list/   --flutter lấy danh sách các nodes

/api/pi/control/   --fultter điều khiển pi

---

1. Tầng Danh mục (Registry)

CREATE TABLE IF NOT EXISTS node_types (
    type_id TEXT PRIMARY KEY,        -- VD: 'FARM_TYPE'
    description TEXT
);

CREATE TABLE IF NOT EXISTS raspberry_pi (
    pi_id TEXT PRIMARY KEY,
    location TEXT,
    status INTEGER DEFAULT 0,
    last_seen DATETIME DEFAULT CURRENT_TIMESTAMP
);


CREATE TABLE IF NOT EXISTS nodes (
    client_id TEXT PRIMARY KEY,
    node_type TEXT NOT NULL,         
    pi_id TEXT,
    status INTEGER DEFAULT 0,
    last_seen DATETIME DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (node_type) REFERENCES node_types(type_id),
    FOREIGN KEY (pi_id) REFERENCES raspberry_pi(pi_id)
);

2. Tầng Tài sản (Asset Management - BƠM)

CREATE TABLE IF NOT EXISTS farm_pumps (
    pump_id TEXT PRIMARY KEY,        -- Định danh duy nhất của bơm
    node_id TEXT,                    -- Thuộc Node nào quản lý
    pump_name TEXT,                  -- Tên gợi nhớ (Bơm Khu A, Bơm trung tâm...)
    
    -- Thông số hoạt động & Giám sát
    current_status INTEGER DEFAULT 0, -- 0: OFF, 1: ON (Trạng thái thực tế)
    health_status TEXT DEFAULT 'GOOD',-- GOOD, WARNING, ERROR
    total_runtime_s INTEGER DEFAULT 0,-- Tổng thời gian đã chạy (Giây)
    last_start_at DATETIME,           -- Thời điểm bật gần nhất
    
    FOREIGN KEY (node_id) REFERENCES nodes(client_id)
);


3. Tầng Dữ liệu cảm biến (Raw Data - Theo Type)

CREATE TABLE IF NOT EXISTS data_farm_type (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    node_id TEXT,
    temp REAL,
    humi REAL,
    soil_moisture REAL,
    is_synced INTEGER DEFAULT 0,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (node_id) REFERENCES nodes(client_id)
);



4. Tầng Tri thức AI (Knowledge Layer)

CREATE TABLE IF NOT EXISTS ai_model_config (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    target_node_type TEXT NOT NULL,  -- 'FARM_TYPE', 'MOTOR_TYPE'
    version TEXT NOT NULL,           -- '1.0.0', '1.0.1', '2.0.0'
    model_path TEXT NOT NULL,        -- Ví dụ: '/home/pi/models/FARM_TYPE_v1.0.0.joblib'
    is_active INTEGER DEFAULT 0,     -- Chỉ 1 version duy nhất được set là 1
    updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (target_node_type) REFERENCES node_types(type_id),
    -- Đảm bảo không có 2 bản ghi trùng cả Type và Version
    UNIQUE(target_node_type, version) 
);



CREATE TABLE IF NOT EXISTS ai_farm_analysis_logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    node_id TEXT,
    
    -- Dữ liệu Snapshot đầu vào
    input_temp REAL, 
    input_humi REAL, 
    input_soil REAL, 
    input_week INTEGER,
    
    -- Kết quả dự báo
    predict_status INTEGER,      -- 1 (Tưới) / 0 (Không)
    predict_duration INTEGER,    -- Phút
    confidence REAL,             
    
    -- QUẢN LÝ THỜI GIAN (Trọng tâm)
    prediction_time DATETIME,    -- Thời điểm AI thực thi (truyền từ Python vào)
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP, -- Thời điểm lưu vào DB Pi
    
    is_synced INTEGER DEFAULT 0, 
    FOREIGN KEY (node_id) REFERENCES nodes(client_id)
);


5. Tầng Nhật ký vận hành (Event Logs)

CREATE TABLE IF NOT EXISTS pump_event_logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    pump_id TEXT,
    event_type TEXT,                 -- 'START', 'STOP'
    triggered_by TEXT,               -- 'AI_AUTO', 'MANUAL_APP'
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (pump_id) REFERENCES farm_pumps(pump_id)
);



CREATE TABLE IF NOT EXISTS communication_flows (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    flow_name TEXT UNIQUE, 
    protocol TEXT,
    topic_pattern TEXT,
    endpoint_url TEXT,
    description TEXT
);


INSERT INTO communication_flows (flow_name, protocol, topic_pattern, endpoint_url, description) VALUES 
('NODE_HEARTBEAT', 'MQTT', 'local/node/+/heartbeat', NULL, 'Nhận Heartbeat từ Node'),
('NODE_DATA', 'MQTT', 'local/node/+/data', NULL, 'Nhận dữ liệu cảm biến từ Node'),
('PI_CONTROL_NODE', 'MQTT', 'local/pi/+/control', NULL, 'Pi điều khiển Node'),
('PI_HEARTBEAT_SERVER', 'REST', NULL, 'api/pi/heartbeat', 'Pi báo danh với Server'),
('PI_SYNC_DATA', 'REST', NULL, 'api/data/sync', 'Đồng bộ dữ liệu từ SQLite lên Cloud'),
('PI_REALTIME_SERVER', 'REST', NULL, 'api/data/realtime', 'Đẩy dữ sổ 1 phút lên Server'),
('PI_ANALYTICS_SERVER', 'REST', NULL, 'api/data/analytics', 'Đẩy log AI 15 phút lên Server'),
('SERVER_CONTROL_PI', 'MQTT', 'server/pi/+/control', NULL, 'Server ra lệnh cho Pi'),
('SERVER_NOTIFY_PI', 'MQTT', 'server/pi/+/notify', NULL, 'Server gửi thông báo cho Pi');





CREATE TABLE IF NOT EXISTS system_configs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    config_key TEXT UNIQUE,     -- Tên cấu hình
    config_value TEXT,          -- Giá trị
    unit TEXT,                  -- Đơn vị (giây, phút, %, ...)
    description TEXT
);


INSERT INTO system_configs (config_key, config_value, unit, description) VALUES 
('SERVER_BASE_URL', 'http://daklak-iot-server.com', 'URL', 'Địa chỉ máy chủ Django'),
('MQTT_LOCAL_BROKER', '127.0.0.1', 'IP', 'Địa chỉ MQTT Broker tại biên'),
('HEARTBEAT_INTERVAL', '30', 's', 'Chu kỳ báo danh Pi-Server'),
('SYNC_BATCH_SIZE', '50', 'records', 'Số bản ghi gửi mỗi lần đồng bộ'),
('AI_INFERENCE_INTERVAL', '15', 'min', 'Chu kỳ chạy mô hình AI'),
('LOG_RETENTION_DAYS', '7', 'days', 'Thời gian lưu trữ log cục bộ trước khi xóa');



CREATE TABLE IF NOT EXISTS security_secrets (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    category TEXT NOT NULL,      -- Phân loại: LOCAL_BROKER, CLOUD_BROKER, API_SERVER, SYSTEM
    secret_key TEXT UNIQUE,      -- Tên định danh (VD: MQTT_USER)
    secret_value TEXT,           -- Giá trị mật khẩu/token
    is_encrypted INTEGER DEFAULT 0, -- 0: chưa mã hóa (dùng cho Lab), 1: đã mã hóa
    description TEXT,            -- Chú thích chức năng
    updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
);