const express = require('express');
const router = express.Router();
const producer = require('../services/producer');
const consumer = require('../services/consumer');

// Initialize Producer
router.post('/producer/init', async (req, res) => {
  try {
    const { brokers, topic, messagesPerSecond } = req.body;
    const result = await producer.initialize(brokers, topic, messagesPerSecond);
    res.json(result);
  } catch (error) {
    res.status(500).json({ success: false, error: error.message });
  }
});

// Start Producer
router.post('/producer/start', async (req, res) => {
  try {
    const result = await producer.start();
    res.json(result);
  } catch (error) {
    res.status(500).json({ success: false, error: error.message });
  }
});

// Stop Producer
router.post('/producer/stop', async (req, res) => {
  try {
    const result = await producer.stop();
    res.json(result);
  } catch (error) {
    res.status(500).json({ success: false, error: error.message });
  }
});

// Disconnect Producer
router.post('/producer/disconnect', async (req, res) => {
  try {
    const result = await producer.disconnect();
    res.json(result);
  } catch (error) {
    res.status(500).json({ success: false, error: error.message });
  }
});

// Get Producer Stats
router.get('/producer/stats', (req, res) => {
  try {
    const stats = producer.getStats();
    res.json(stats);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// Initialize Consumer
router.post('/consumer/init', async (req, res) => {
  try {
    const { brokers, topic, groupId } = req.body;
    const result = await consumer.initialize(brokers, topic, groupId);
    res.json(result);
  } catch (error) {
    res.status(500).json({ success: false, error: error.message });
  }
});

// Start Consumer
router.post('/consumer/start', async (req, res) => {
  try {
    const result = await consumer.start();
    res.json(result);
  } catch (error) {
    res.status(500).json({ success: false, error: error.message });
  }
});

// Stop Consumer
router.post('/consumer/stop', async (req, res) => {
  try {
    const result = await consumer.stop();
    res.json(result);
  } catch (error) {
    res.status(500).json({ success: false, error: error.message });
  }
});

// Disconnect Consumer
router.post('/consumer/disconnect', async (req, res) => {
  try {
    const result = await consumer.disconnect();
    res.json(result);
  } catch (error) {
    res.status(500).json({ success: false, error: error.message });
  }
});

// Get Consumer Stats
router.get('/consumer/stats', (req, res) => {
  try {
    const stats = consumer.getStats();
    res.json(stats);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

module.exports = router;

