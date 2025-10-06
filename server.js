const express = require('express');
const mysql = require('mysql2');
const mqtt = require('mqtt');
const http = require('http');
const socketIO = require('socket.io');
const cors = require('cors');

const app = express();
const server = http.createServer(app);
const io = socketIO(server, {
  cors: {
    origin: "*",
    methods: ["GET", "POST"]
  }
});

app.use(cors());
app.use(express.json());
app.use(express.static('public'));

// Konfigurasi MySQL
const db = mysql.createConnection({
  host: 'localhost',
  user: 'root',
  password: 'aldory',
  database: 'iot_monitoring'
});

db.connect((err) => {
  if (err) {
    console.error('Error connecting to MySQL:', err);
    return;
  }
  console.log('Connected to MySQL database');
});

// Konfigurasi MQTT dengan WebSocket
const mqttClient = mqtt.connect('ws://192.168.130.146:9001', {
  username: 'AdminMQTT',
  password: 'qwe123',
  clientId: 'NodeServer_' + Math.random().toString(16).substr(2, 8)
});

mqttClient.on('connect', () => {
  console.log('Connected to MQTT broker via WebSocket');
  console.log('Broker: ws://192.168.130.146:9001');
  console.log('Username: AdminMQTT');
  
  mqttClient.subscribe('sensor/dht22', (err) => {
    if (!err) {
      console.log('Subscribed to sensor/dht22');
    } else {
      console.error('Subscribe error:', err);
    }
  });
  
  mqttClient.subscribe('relay/status', (err) => {
    if (!err) {
      console.log('Subscribed to relay/status');
    } else {
      console.error('Subscribe error:', err);
    }
  });
});

mqttClient.on('error', (err) => {
  console.error('MQTT Connection error:', err);
});

mqttClient.on('offline', () => {
  console.log('MQTT Client offline');
});

mqttClient.on('reconnect', () => {
  console.log('MQTT Client reconnecting...');
});

// Handle data dari sensor
mqttClient.on('message', (topic, message) => {
  console.log(`Message received on ${topic}:`, message.toString());
  
  if (topic === 'sensor/dht22') {
    try {
      const data = JSON.parse(message.toString());
      const { temperature, humidity } = data;
      
      // Simpan ke MySQL
      const query = 'INSERT INTO sensor_data (temperature, humidity) VALUES (?, ?)';
      db.query(query, [temperature, humidity], (err, result) => {
        if (err) {
          console.error('Error inserting data:', err);
          return;
        }
        console.log('Data saved to MySQL - Temp:', temperature, '°C, Humidity:', humidity, '%');
      });
      
      // Kirim ke semua client yang terhubung via WebSocket
      io.emit('sensor_data', { temperature, humidity, timestamp: new Date() });
      
    } catch (error) {
      console.error('Error parsing sensor data:', error);
    }
  }
  
  if (topic === 'relay/status') {
    const status = message.toString();
    console.log('Relay status changed to:', status);
    io.emit('relay_status', { status });
  }
});

// API untuk kontrol relay
app.post('/api/relay', (req, res) => {
  const { action } = req.body;
  console.log('Relay control request:', action);
  
  if (action === 'ON' || action === 'OFF') {
    mqttClient.publish('relay/control', action, (err) => {
      if (err) {
        console.error('Error publishing to MQTT:', err);
        res.status(500).json({ success: false, message: 'MQTT publish error' });
      } else {
        console.log('Published to relay/control:', action);
        res.json({ success: true, message: `Relay ${action}` });
      }
    });
  } else {
    res.status(400).json({ success: false, message: 'Invalid action' });
  }
});

// API untuk mendapatkan data historis
app.get('/api/history', (req, res) => {
  const { period, interval } = req.query;
  
  let timeCondition = '';
  let groupBy = '';
  
  switch(period) {
    case '1min':
      timeCondition = 'timestamp >= DATE_SUB(NOW(), INTERVAL 1 MINUTE)';
      groupBy = 'timestamp';
      break;
    case '1hour':
      timeCondition = 'timestamp >= DATE_SUB(NOW(), INTERVAL 1 HOUR)';
      groupBy = interval === '1sec' ? 'timestamp' : 
                interval === '1min' ? 'DATE_FORMAT(timestamp, "%Y-%m-%d %H:%i:00")' :
                'DATE_FORMAT(timestamp, "%Y-%m-%d %H:00:00")';
      break;
    case '1day':
      timeCondition = 'timestamp >= DATE_SUB(NOW(), INTERVAL 1 DAY)';
      groupBy = interval === '1min' ? 'DATE_FORMAT(timestamp, "%Y-%m-%d %H:%i:00")' :
                'DATE_FORMAT(timestamp, "%Y-%m-%d %H:00:00")';
      break;
    case '7days':
      timeCondition = 'timestamp >= DATE_SUB(NOW(), INTERVAL 7 DAY)';
      groupBy = 'DATE_FORMAT(timestamp, "%Y-%m-%d %H:00:00")';
      break;
    default:
      timeCondition = 'timestamp >= DATE_SUB(NOW(), INTERVAL 1 HOUR)';
      groupBy = 'DATE_FORMAT(timestamp, "%Y-%m-%d %H:%i:00")';
  }
  
  const query = `
    SELECT 
      AVG(temperature) as temperature,
      AVG(humidity) as humidity,
      ${groupBy} as timestamp
    FROM sensor_data
    WHERE ${timeCondition}
    GROUP BY ${groupBy}
    ORDER BY timestamp ASC
    LIMIT 1000
  `;
  
  db.query(query, (err, results) => {
    if (err) {
      console.error('Error fetching history:', err);
      res.status(500).json({ success: false, message: 'Database error' });
      return;
    }
    console.log(`History data fetched: ${results.length} records`);
    res.json({ success: true, data: results });
  });
});

// API untuk data terbaru
app.get('/api/latest', (req, res) => {
  const query = 'SELECT * FROM sensor_data ORDER BY timestamp DESC LIMIT 1';
  db.query(query, (err, results) => {
    if (err) {
      res.status(500).json({ success: false, message: 'Database error' });
      return;
    }
    res.json({ success: true, data: results[0] || {} });
  });
});

// Socket.IO connection
io.on('connection', (socket) => {
  console.log('Client connected:', socket.id);
  
  socket.on('disconnect', () => {
    console.log('Client disconnected:', socket.id);
  });
});

const PORT = 3000;
server.listen(PORT, () => {
  console.log(`Server running on http://localhost:${PORT}`);
  console.log('WebSocket server ready for dashboard connections');
});